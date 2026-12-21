/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/journal.hh"

#include <boost/lexical_cast.hpp>

#include <seastar/core/coroutine.hh>

#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/system_keyspace.hh"
#include "mutation/canonical_mutation.hh"
#include "mutation/mutation.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "service/raft/raft_group0_client.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "utils/log.hh"

namespace ingest {

static logging::logger jlog("ingest_journal");

static constexpr std::array state_names = {"queued", "running", "done", "failed", "cancelled"};

std::string_view to_string(load_state s) {
    return state_names.at(size_t(s));
}

static load_state parse_state(std::string_view s) {
    const auto it = std::ranges::find(state_names, s);
    if (it == state_names.end()) {
        throw std::runtime_error(fmt::format("unknown state of a load: {}", s));
    }
    return load_state(it - state_names.begin());
}

using text_map = std::unordered_map<sstring, sstring>;

static const data_type& options_type() {
    static thread_local const data_type type = map_type_impl::get_instance(utf8_type, utf8_type, false);
    return type;
}

static const data_type& files_type() {
    static thread_local const data_type type = list_type_impl::get_instance(utf8_type, false);
    return type;
}

static data_value write_files(const std::vector<sstring>& files, bool printable) {
    std::vector<data_value> values;
    for (const auto& f : files) {
        values.emplace_back(printable ? printable_name(f) : f);
    }
    return make_list_value(files_type(), std::move(values));
}

static data_value write_options(const load_job& job) {
    const auto& o = job.options;
    auto format = [&] () -> sstring {
        switch (o.format) {
        case file_format::by_name: return "";
        case file_format::csv: return "csv";
        case file_format::json: return "json";
        case file_format::parquet: return "parquet";
        }
        return "";
    };
    const std::map<sstring, sstring> options{
        {"format", format()},
        {"delimiter", o.delimiter ? sstring(1, o.delimiter) : sstring()},
        {"strategy", o.strategy == sort_strategy::runs ? "runs" : "spill"},
        {"buffer_memory", to_sstring(o.buffer_memory)},
        {"bucket_size", to_sstring(o.bucket_size)},
        {"spill_dir", o.spill_dir},
        {"compress_spill", o.compress_spill ? "true" : "false"},
        {"max_rejected_rows", to_sstring(o.max_rejected_rows)},
        {"nulls", o.delete_nulls ? "delete" : "keep"},
        {"import", job.restricted ? "true" : "false"},
        {"endpoint", o.endpoint},
    };
    map_type_impl::native_type values;
    for (const auto& [k, v] : options) {
        values.emplace_back(data_value(k), data_value(v));
    }
    return make_map_value(options_type(), std::move(values));
}

static void read_options(const text_map& options, load_job& job) {
    auto& o = job.options;
    if (const auto& f = options.at("format"); !f.empty()) {
        o.format = parse_format(f);
    }
    if (const auto& d = options.at("delimiter"); !d.empty()) {
        o.delimiter = parse_delimiter(d);
    }
    o.strategy = options.at("strategy") == "runs" ? sort_strategy::runs : sort_strategy::spill;
    o.buffer_memory = boost::lexical_cast<uint64_t>(options.at("buffer_memory"));
    o.bucket_size = boost::lexical_cast<uint64_t>(options.at("bucket_size"));
    o.spill_dir = options.at("spill_dir");
    o.compress_spill = options.at("compress_spill") == "true";
    o.max_rejected_rows = boost::lexical_cast<uint64_t>(options.at("max_rejected_rows"));
    o.delete_nulls = parse_delete_nulls(options.at("nulls"));
    job.restricted = options.at("import") == "true";
    o.endpoint = options.at("endpoint");
}

future<> journal::write(std::vector<statement> statements, std::string_view description) {
    static thread_local timeout_config timeouts = [] {
        const auto t = std::chrono::seconds(10);
        return timeout_config{t, t, t, t, t, t, t};
    }();
    static thread_local ::service::client_state cs(::service::client_state::internal_tag{}, timeouts);
    static thread_local ::service::query_state qs(cs, empty_service_permit());

    for (int retries = 10;; --retries) {
        auto guard = co_await _group0.start_operation(_as, ::service::raft_timeout{});
        utils::chunked_vector<canonical_mutation> mutations;
        for (const auto& s : statements) {
            std::vector<data_value_or_unset> values(s.values.begin(), s.values.end());
            for (auto& m : co_await _qp.get_mutations_internal(s.text, qs, guard.write_timestamp(), std::move(values))) {
                mutations.emplace_back(m);
            }
        }
        auto command = _group0.prepare_command(::service::write_mutations{std::move(mutations)}, guard, description);
        try {
            co_await _group0.add_entry(std::move(command), std::move(guard), _as, ::service::raft_timeout{});
            co_return;
        } catch (const ::service::group0_concurrent_modification&) {
            if (!retries) {
                throw;
            }
            jlog.debug("retrying \"{}\"", description);
        }
    }
}

static sstring update(std::string_view assignments) {
    return seastar::format("UPDATE {}.{} SET {} WHERE id = ?", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS, assignments);
}

future<> journal::add(const load_job& job, std::vector<tasks::task_id> to_forget) {
    std::vector<statement> statements;
    for (auto id : to_forget) {
        statements.push_back({seastar::format("DELETE FROM {}.{} WHERE id = ?", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS), {id.uuid()}});
    }
    statements.push_back({
        update("host_id = ?, table_id = ?, keyspace_name = ?, table_name = ?, source = ?, files = ?, file_index = ?, options = ?, state = ?, created_at = ?, attempts = ?, username = ?, client_address = ?"),
        {job.host.uuid(), job.options.table.uuid(), job.keyspace, job.table, job.options.path, write_files(job.files, false), int32_t(0), write_options(job),
            sstring(to_string(job.state)), job.created_at, job.attempts, job.requester.username, job.requester.client, job.id.uuid()},
    });
    return write(std::move(statements), "queue an import");
}

future<> journal::update_run(const load_job& job) {
    return write({{update("state = ?, started_at = ?, attempts = ?"),
        {sstring(to_string(job.state)), job.started_at, job.attempts, job.id.uuid()}}}, "run an import");
}

future<> journal::add_session(const load_job& job, ::service::session_id session) {
    return write({{update("session = ?"), {session.uuid(), job.id.uuid()}}}, "begin an attempt of an import");
}

future<> journal::add_checkpoint(const load_job& job) {
    const auto& c = job.checkpoint;
    return write({{update("write_timestamp = ?, deletion_time = ?, file_size = ?, file_version = ?"),
        {int64_t(c.timestamp), int64_t(c.deletion_time.time_since_epoch().count()), int64_t(c.file.size), c.file.tag, job.id.uuid()}}},
        "begin an import");
}

future<> journal::next_file(const load_job& job) {
    return write({
        {update("file_index = ?, file_size = null, file_version = null, rows_read = ?, rows_rejected = ?, attempts = ?"),
            {int32_t(job.checkpoint.file_index), int64_t(job.rows), int64_t(job.rejected), int32_t(0), job.id.uuid()}},
        {seastar::format("DELETE FROM {}.{} WHERE id = ? AND loaded_last_token >= ?", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS),
            {job.id.uuid(), std::numeric_limits<int64_t>::min()}},
    }, "import the next file");
}

future<> journal::add_loaded(tasks::task_id id, utils::chunked_vector<token_span> spans) {
    // Keeps the group 0 commands small.
    constexpr size_t batch = 1000;
    for (size_t i = 0; i < spans.size(); i += batch) {
        std::vector<statement> statements;
        statements.push_back({update("attempts = ?"), {int32_t(0), id.uuid()}});
        for (size_t j = i; j < std::min(i + batch, spans.size()); ++j) {
            statements.push_back({
                seastar::format("INSERT INTO {}.{} (id, loaded_last_token, loaded_first_token) VALUES (?, ?, ?)", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS),
                {id.uuid(), spans[j].last, spans[j].first},
            });
        }
        co_await write(std::move(statements), "record imported tablets");
    }
}

future<> journal::cancel(const std::vector<tasks::task_id>& ids, sstring why) {
    std::vector<statement> statements;
    for (const auto& id : ids) {
        statements.push_back({update("cancel_reason = ?"), {why, id.uuid()}});
    }
    return write(std::move(statements), "cancel imports");
}

future<> journal::end(const load_job& job) {
    return write({
        {update("files = ?, state = ?, ended_at = ?, rows_read = ?, rows_rejected = ?, error = ?, statistics = ?"),
            // A secret in the query of a URL is no longer needed.
            {write_files(job.files, true), sstring(to_string(job.state)), job.ended_at, int64_t(job.rows), int64_t(job.rejected), job.error, job.statistics, job.id.uuid()}},
        {seastar::format("DELETE FROM {}.{} WHERE id = ? AND loaded_last_token >= ?", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS),
            {job.id.uuid(), std::numeric_limits<int64_t>::min()}},
    }, "end an import");
}

future<std::vector<load_job>> journal::read() {
    const auto rows = co_await _qp.execute_internal(
            seastar::format("SELECT * FROM {}.{}", db::system_keyspace::NAME, db::system_keyspace::INGEST_JOBS), cql3::query_processor::cache_internal::yes);
    std::vector<load_job> jobs;
    for (const auto& row : *rows) {
        const tasks::task_id id(row.get_as<utils::UUID>("id"));
        if (jobs.empty() || jobs.back().id != id) {
            if (!row.has("state") || !row.has("options") || !row.has("host_id")) {
                // A load that ended and was forgotten as it was cancelled leaves only the reason.
                if (row.has("state") || !row.has("cancel_reason")) {
                    jlog.warn("ignoring the incomplete record of load {}", id);
                }
                continue;
            }
            load_job job{.id = id};
            try {
                read_options(row.get_map<sstring, sstring>("options"), job);
                job.state = parse_state(row.get_as<sstring>("state"));
            } catch (...) {
                jlog.error("ignoring the record of load {}: {}", id, std::current_exception());
                continue;
            }
            job.host = locator::host_id(row.get_as<utils::UUID>("host_id"));
            job.keyspace = row.get_as<sstring>("keyspace_name");
            job.table = row.get_as<sstring>("table_name");
            job.options.table = table_id(row.get_as<utils::UUID>("table_id"));
            job.options.path = row.get_as<sstring>("source");
            if (row.has("files")) {
                job.files = row.get_list<sstring>("files");
            }
            if (job.files.empty()) {
                job.files.push_back(job.options.path);
            }
            job.created_at = row.get_as<db_clock::time_point>("created_at");
            job.started_at = row.get_or<db_clock::time_point>("started_at", {});
            job.ended_at = row.get_or<db_clock::time_point>("ended_at", {});
            job.attempts = row.get_or<int32_t>("attempts", 0);
            job.requester = {row.get_or<sstring>("username", ""), row.get_or<net::inet_address>("client_address", {})};
            job.checkpoint = load_checkpoint{
                .timestamp = row.get_or<int64_t>("write_timestamp", 0),
                .deletion_time = gc_clock::time_point(gc_clock::duration(row.get_or<int64_t>("deletion_time", 0))),
                .file_index = uint32_t(row.get_or<int32_t>("file_index", 0)),
                .file_started = row.has("file_size"),
                .file = {uint64_t(row.get_or<int64_t>("file_size", 0)), row.get_or<sstring>("file_version", "")},
            };
            job.rows = row.get_or<int64_t>("rows_read", 0);
            job.rejected = row.get_or<int64_t>("rows_rejected", 0);
            job.error = row.get_or<sstring>("error", "");
            job.cancel_reason = row.get_or<sstring>("cancel_reason", "");
            job.statistics = row.get_or<sstring>("statistics", "");
            jobs.push_back(std::move(job));
        }
        if (row.has("loaded_first_token")) {
            jobs.back().checkpoint.loaded.push_back({row.get_as<int64_t>("loaded_first_token"), row.get_as<int64_t>("loaded_last_token")});
        }
    }
    co_return jobs;
}

} // namespace ingest
