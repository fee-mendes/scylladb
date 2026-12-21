/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/service.hh"

#include <fmt/ranges.h>

#include "ingest/source.hh"

#include <filesystem>
#include <set>
#include <unordered_set>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/util/defer.hh>

#include "db/config.hh"
#include "audit/audit.hh"
#include "audit/audit_info.hh"
#include "gms/feature_service.hh"
#include "locator/token_metadata.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

#include "gms/gossiper.hh"
#include "idl/ingest.dist.hh"
#include "message/messaging_service.hh"
#include "service/raft/raft_group0_client.hh"
#include "service/storage_service.hh"

namespace ingest {

static logging::logger slog("ingest_service");

// A load that makes the node crash must not do so forever.
static constexpr int max_attempts = 5;
static constexpr auto keep_ended_for = std::chrono::days(7);
static constexpr size_t max_error_size = 1000;
// Of a load. Their names are in group 0.
static constexpr size_t max_files = 10000;

// Adds an entry for an event of a load to the audit log. Statements are there already.
static future<> audit_event(const load_job& job, sstring event, rjson::value details, bool error) {
    const auto info = audit::create_audit_info(audit::statement_category::ADMIN, job.keyspace, job.table);
    if (!info) {
        co_return;
    }
    rjson::add(details, "task_id", rjson::from_string(fmt::to_string(job.id)));
    rjson::add(details, "source", rjson::from_string(printable_name(job.options.path)));
    info->set_query_string(sstring(rjson::print(details)), event);
    co_await audit::inspect_event(*info, job.requester.username, socket_address(job.requester.client, 0), error);
}

// Records the tablets in the background, about once per second. After a crash,
// those that were not recorded yet are loaded again.
class service::run_journal : public load_journal {
    journal& _journal;
    load_job& _job;
    utils::chunked_vector<token_span> _pending;
    condition_variable _cv;
    abort_source _stopping;
    future<> _writer;

    future<> write() {
        while (true) {
            co_await _cv.wait([this] { return !_pending.empty() || _stopping.abort_requested(); });
            if (_pending.empty()) {
                co_return;
            }
            try {
                co_await _journal.add_loaded(_job.id, std::exchange(_pending, {}));
            } catch (...) {
                slog.warn("Could not record the progress of load {}: {}", _job.id, std::current_exception());
            }
            try {
                co_await sleep_abortable(std::chrono::seconds(1), _stopping);
            } catch (const sleep_aborted&) {
            }
        }
    }
public:
    run_journal(journal& j, load_job& job) : _journal(j), _job(job), _writer(write()) {}

    virtual future<> started(load_checkpoint checkpoint) override {
        _job.checkpoint = std::move(checkpoint);
        return _journal.add_checkpoint(_job);
    }

    virtual future<> begins(::service::session_id session) override {
        return _journal.add_session(_job, session);
    }

    virtual void loaded(token_span span) override {
        // For the next attempt, if this one is interrupted.
        _job.checkpoint.loaded.push_back(span);
        _pending.push_back(span);
        _cv.signal();
    }

    future<> stop(bool keep_pending) {
        if (!keep_pending) {
            _pending.clear();
        }
        _stopping.request_abort();
        _cv.broadcast();
        return std::move(_writer);
    }
};

service::service(sharded<replica::database>& db, tasks::task_manager& tm, cql3::query_processor& qp, ::service::raft_group0_client& group0, gms::feature_service& features,
        sharded<netw::messaging_service>& ms, sharded<::service::storage_service>& ss, gms::gossiper& gossiper)
    : _db(db)
    , _features(features)
    , _ms(ms)
    , _ss(ss)
    , _gossiper(gossiper)
    , _group0(group0)
    , _worker(db, ms, qp)
    , _module(make_shared<task_manager_module>(tm))
    , _journal(qp, group0)
{
    tm.register_module("ingest", _module);
    register_metrics();
    ser::ingest_rpc_verbs::register_ingest_cancel(&_ms.local(), [this] (utils::UUID job, sstring why) {
        return container().invoke_on(0, [job, why = std::move(why)] (service& s) { s.cancel_here(tasks::task_id(job), why); });
    });
    ser::ingest_rpc_verbs::register_ingest_hold_tombstones(&_ms.local(), [this] (utils::UUID job, utils::UUID table) {
        return container().invoke_on(0, [job, table] (service& s) { return s.hold_tombstones(tasks::task_id(job), table_id(table)); });
    });
}

void service::register_metrics() {
    namespace sm = seastar::metrics;
    _metrics.add_group("ingest", {
        sm::make_counter("rows", [] { return local_counters().rows; },
                sm::description("Rows of files that loads read on this shard and did not reject")),
        sm::make_counter("rejected_rows", [] { return local_counters().rejected; },
                sm::description("Rows of files that loads rejected on this shard")),
        sm::make_counter("sstables", [] { return local_counters().sstables; },
                sm::description("SSTables that loads wrote on this shard")),
        sm::make_counter("sstable_bytes", [] { return local_counters().sstable_bytes; },
                sm::description("Bytes of the SSTables that loads wrote on this shard")),
        sm::make_counter("spilled_bytes", [] { return local_counters().spilled_bytes; },
                sm::description("Bytes of sorted rows that loads wrote to temporary files on this shard")),
        sm::make_counter("sent_row_bytes", [] { return local_counters().sent_row_bytes; },
                sm::description("Bytes of rows that loads sent from this shard to the replica that writes their SSTables")),
        sm::make_counter("sent_sstable_bytes", [] { return local_counters().sent_file_bytes; },
                sm::description("Bytes of SSTables that loads copied from this shard to other replicas")),
        sm::make_gauge("memory_budget_bytes", [] { return local_memory_usage().budget; },
                sm::description("Memory that loads may use on this shard, as import_memory_fraction sets")),
        sm::make_gauge("memory_used_bytes", [] { return local_memory_usage().used; },
                sm::description("Memory that loads use on this shard")),
        sm::make_gauge("memory_peak_bytes", [] { return local_memory_usage().peak; },
                sm::description("The most memory that loads used on this shard since the node started")),
    });
    if (this_shard_id() != 0) {
        return;
    }
    static const sm::label state("state");
    auto loads = [this] (load_state s) {
        return [this, s] { return std::ranges::count_if(_loads, [s] (const auto& info) { return info->job.state == s; }); };
    };
    auto ended = [this] (load_state s) {
        return [this, s] { return _ended[size_t(s)]; };
    };
    _metrics.add_group("ingest", {
        sm::make_gauge("loads", loads(load_state::queued), sm::description("Loads of this node by state: queued or running"), {state("queued")}),
        sm::make_gauge("loads", loads(load_state::running), sm::description("Loads of this node by state: queued or running"), {state("running")}),
        sm::make_counter("loads_ended", ended(load_state::done), sm::description("Loads of this node that ended, by state: done, failed or cancelled"), {state("done")}),
        sm::make_counter("loads_ended", ended(load_state::failed), sm::description("Loads of this node that ended, by state: done, failed or cancelled"), {state("failed")}),
        sm::make_counter("loads_ended", ended(load_state::cancelled), sm::description("Loads of this node that ended, by state: done, failed or cancelled"), {state("cancelled")}),
        sm::make_counter("files", [this] { return _files_loaded; }, sm::description("Files that loads of this node loaded completely")),
        sm::make_counter("input_bytes", [this] { return _input_bytes; }, sm::description("Bytes of the files that loads of this node loaded completely")),
        sm::make_counter("retries", [this] { return _retries; }, sm::description("Times that a load of this node was interrupted, by a node that went down or a change of the topology coordinator, and started again")),
        sm::make_gauge("progress", [this] {
            for (const auto& info : _loads) {
                if (info->job.state == load_state::running && info->progress) {
                    return info->progress->percent();
                }
            }
            return 0.0;
        }, sm::description("Percentage of the work that is done of the load that this node runs, or 0")),
    });
}

future<> service::drain() {
    if (std::exchange(_drained, true)) {
        co_return;
    }
    if (!stopping()) {
        _module->abort_source().request_abort();
    }
    co_await _runs.close();
    // After the loads that this node leads, as these end in order.
    co_await _worker.drain();
}

future<> service::stop() {
    co_await drain();
    _stop_releasing.request_abort();
    co_await std::exchange(_releasing, make_ready_future<>());
    _journal.abort();
    co_await _worker.stop();
    co_await _module->stop();
    _tombstone_holds.clear();
}

void service::forget_expired() {
    std::erase_if(_loads, [&tasks = _module->get_local_tasks()] (const lw_shared_ptr<load_info>& l) { return !tasks.contains(l->job.id); });
}

future<> service::start(scheduling_group sg) {
    co_await load_worker::set_group(sg);
    for (const auto& job : co_await _journal.read()) {
        if (!job.ended() && _db.local().column_family_exists(job.options.table)) {
            co_await hold_tombstones(job.id, job.options.table);
        }
    }
    _releasing = release_tombstones_of_ended();
}

future<> service::hold_tombstones(tasks::task_id id, table_id table_id) {
    const auto units = co_await get_units(_holding, 1);
    if (_tombstone_holds.contains(id)) {
        co_return;
    }
    if (!_db.local().column_family_exists(table_id)) {
        throw std::runtime_error("the table was dropped");
    }
    auto table = co_await replica::get_table_on_all_shards(_db, table_id);
    co_await smp::invoke_on_all([&table] { table->hold_tombstone_gc(); });
    _tombstone_holds.emplace(id, std::move(table));
}

future<> service::release_tombstones(tasks::task_id id) {
    const auto units = co_await get_units(_holding, 1);
    if (auto hold = _tombstone_holds.extract(id)) {
        co_await smp::invoke_on_all([&table = hold.mapped()] { table->release_tombstone_gc(); });
    }
}

// Other nodes don't tell when their loads end, as they could fail to.
future<> service::release_tombstones_of_ended() {
    while (!_stop_releasing.abort_requested()) {
        try {
            // The topology is not known before.
            if (_accepting && !_tombstone_holds.empty()) {
                std::unordered_set<tasks::task_id> unfinished;
                // Before reading the journal, as a hold is taken after the load is in it.
                auto held = _tombstone_holds | std::views::keys | std::ranges::to<std::vector>();
                for (const auto& job : co_await _journal.read()) {
                    // A node that was removed won't continue its loads.
                    if (!job.ended() && _db.local().get_token_metadata().get_topology().has_node(job.host)) {
                        unfinished.insert(job.id);
                    }
                }
                for (auto id : held) {
                    if (!unfinished.contains(id)) {
                        co_await release_tombstones(id);
                    }
                }
            }
        } catch (...) {
            slog.warn("Could not check which loads have ended: {}", std::current_exception());
        }
        try {
            co_await sleep_abortable(std::chrono::seconds(5), _stop_releasing);
        } catch (const sleep_aborted&) {
        }
    }
}

future<> service::hold_tombstones_on_all_nodes(const load_job& job, abort_source& as) {
    // Then all of them know the load, and will keep the tombstones after a restart too.
    co_await _group0.send_group0_read_barrier_to_live_members();
    const auto nodes = _gossiper.get_live_members();
    co_await coroutine::parallel_for_each(nodes, [&] (locator::host_id node) -> future<> {
        try {
            co_await ser::ingest_rpc_verbs::send_ingest_hold_tombstones(&_ms.local(), node, job.id.uuid(), job.options.table.uuid());
        } catch (...) {
            throw load_interrupted(fmt::format("node {} can't take part: {}", node, std::current_exception()));
        }
    });
    as.check();
}

future<> service::resume() {
    const auto me = _db.local().get_token_metadata().get_topology().my_host_id();
    auto jobs = co_await _journal.read();
    std::erase_if(jobs, [me] (const load_job& job) { return job.ended() || job.host != me; });
    std::ranges::sort(jobs, {}, &load_job::created_at);
    for (auto& job : jobs) {
        slog.info("Continuing load {} of {} into {}.{}", job.id, printable_name(job.options.path), job.keyspace, job.table);
        co_await start_task(make_lw_shared<load_info>(load_info{.job = std::move(job), .progress = load_progress()}));
    }
    _accepting = true;
}

future<tasks::task_id> service::start_load(ingest_options opts, requester who) {
    return container().invoke_on(0, [opts = std::move(opts), who = std::move(who)] (service& s) mutable -> future<tasks::task_id> {
        const auto schema = s._db.local().find_schema(opts.table);
        load_job job{.keyspace = schema->ks_name(), .table = schema->cf_name(), .options = opts, .requester = who};
        auto details = rjson::empty_object();
        auto added = co_await coroutine::as_future(s.add_load(std::move(opts), std::move(who), false));
        if (added.failed()) {
            const auto ex = added.get_exception();
            rjson::add(details, "error", rjson::from_string(fmt::format("{}", ex)));
            co_await audit_event(job, "ImportRequest", std::move(details), true);
            std::rethrow_exception(ex);
        }
        job.id = added.get();
        co_await audit_event(job, "ImportRequest", std::move(details), false);
        co_return job.id;
    });
}

future<tasks::task_id> service::start_import(ingest_options opts, requester who) {
    return container().invoke_on(0, [opts = std::move(opts), who = std::move(who)] (service& s) mutable {
        return s.add_load(std::move(opts), std::move(who), true);
    });
}

future<tasks::task_id> service::add_load(ingest_options opts, requester who, bool restricted) {
    const auto holder = _runs.hold();
    if (!_accepting) {
        throw std::invalid_argument("files can't be loaded yet, the node is starting");
    }
    if (!_features.bulk_ingest) {
        throw std::invalid_argument("files can't be loaded until all nodes of the cluster are upgraded");
    }
    if (opts.files.empty()) {
        opts.files.push_back(std::move(opts.path));
    }
    auto files = co_await resolve_files(opts.files, opts, restricted);
    auto first = opts;
    first.path = files.front();
    first.files.clear();
    const auto s = co_await check_file(_db, std::move(first));
    if (opts.files.size() == 1 && !has_wildcards(opts.files.front())) {
        opts.path = printable_name(files.front());
    } else {
        opts.path = fmt::to_string(fmt::join(opts.files | std::views::transform([] (const sstring& n) { return printable_name(n); }), ", "));
    }
    opts.files.clear();
    const auto& topology = _db.local().get_token_metadata().get_topology();
    auto info = make_lw_shared<load_info>(load_info{
        .job = load_job{
            .id = tasks::task_id::create_random_id(),
            .host = topology.my_host_id(),
            .keyspace = s->ks_name(),
            .table = s->cf_name(),
            .options = std::move(opts),
            .files = std::move(files),
            .requester = std::move(who),
            .restricted = restricted,
        },
        .progress = load_progress(),
    });
    const auto id = info->job.id;

    const auto units = co_await get_units(_adding, 1);
    auto now = db_clock::now();
    std::vector<tasks::task_id> to_forget;
    for (const auto& job : co_await _journal.read()) {
        // The loads of this node are continued in this order.
        if (job.host == info->job.host) {
            now = std::max(now, job.created_at + std::chrono::milliseconds(1));
        }
        if ((job.ended() && job.ended_at + keep_ended_for < now) || !_db.local().get_token_metadata().get_topology().has_node(job.host)) {
            to_forget.push_back(job.id);
        }
    }
    info->job.created_at = now;
    co_await _journal.add(info->job, std::move(to_forget));
    co_await start_task(info);
    co_return id;
}

future<> service::start_task(lw_shared_ptr<load_info> info) {
    const auto& job = info->job;
    tasks::task_manager::task_builder builder(_module, "import", job.id);
    builder.set_scope("node")
            .set_keyspace(job.keyspace)
            .set_table(job.table)
            .set_entity(printable_name(job.options.path))
            .set_progress_units("percent")
            .set_is_abortable(tasks::is_abortable::yes)
            .set_is_internal(tasks::is_internal::no)
            .set_is_user_task(tasks::is_user_task::yes)
            .set_progress_fn([info] (const tasks::task_manager::task::impl&) {
                return make_ready_future<tasks::task_manager::task::progress>(tasks::task_manager::task::progress{
                    .completed = info->progress->percent(),
                    .total = 100,
                });
            });
    co_await std::move(builder).build([this, info] (tasks::task_manager::task::impl& self) {
        return run(info, self.get_abort_source());
    });
    forget_expired();
    _loads.push_back(info);
}

future<> service::run(lw_shared_ptr<load_info> info, abort_source& as) {
    const auto holder = _runs.hold();
    auto& job = info->job;
    auto& progress = *info->progress;
    bool cancelled = false;
    auto on_abort = [&] () noexcept { cancelled = !stopping(); };
    auto subscription = as.subscribe(on_abort);
    if (!subscription) {
        on_abort();
    }
    _aborts[job.id] = &as;
    const auto unset_abort = defer([this, id = job.id] () noexcept { _aborts.erase(id); });

    std::exception_ptr ex;
    sstring statistics;
    try {
        const auto units = co_await get_units(_running, 1, as);
        // Cancelled while its node was down.
        if (!job.cancel_reason.empty()) {
            throw std::runtime_error(fmt::format("the load was cancelled: {}", job.cancel_reason));
        }
        if (job.attempts >= max_attempts) {
            throw std::runtime_error(fmt::format("gave up, because the node crashed {} times in a row during this load", job.attempts));
        }
        const bool resumed = job.state == load_state::running;
        ++job.attempts;
        job.state = load_state::running;
        if (!resumed) {
            job.started_at = db_clock::now();
        }
        co_await _journal.update_run(job);
        if (resumed) {
            co_await utils::get_local_injector().inject("ingest_resume", utils::wait_for_message(std::chrono::minutes(2), &as));
        }
        statistics = co_await run_attempts(job, progress, as);
        progress.finished = true;
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex && stopping() && !cancelled) {
        slog.info("Interrupted load {} of {} into {}.{}. It continues after the restart", job.id, printable_name(job.options.path), job.keyspace, job.table);
        if (job.state == load_state::running && job.attempts) {
            // This was not a crash.
            --job.attempts;
            try {
                co_await _journal.update_run(job);
            } catch (...) {
                slog.warn("Could not record the interruption of load {}: {}", job.id, std::current_exception());
            }
        }
        std::rethrow_exception(ex);
    }

    // What else ended the load. It may have failed for that too, for another reason.
    sstring why;
    if (ex) {
        if (!job.cancel_reason.empty()) {
            why = job.cancel_reason;
        } else if (!_db.local().column_family_exists(job.options.table)) {
            why = "the table was dropped";
        } else if (!cancelled) {
            try {
                // The node of a TRUNCATE may not have reached this one.
                for (const auto& j : co_await _journal.read()) {
                    if (j.id == job.id) {
                        why = j.cancel_reason;
                    }
                }
            } catch (...) {
            }
        }
        if (!why.empty()) {
            cancelled = true;
        }
    }

    // The task manager fails a task that is aborted before it returns, also when the load
    // is complete by then. Such a load ends as cancelled, with all its rows, so that both agree.
    auto aborted_late = [&] { return !ex && as.abort_requested() && !stopping(); };
    if (aborted_late()) {
        ex = std::make_exception_ptr(abort_requested_exception());
        cancelled = true;
    }

    // Users see the end only once it is recorded, as the load would run again if the
    // node crashed before.
    auto ended = job;
    ended.state = !ex ? load_state::done : cancelled ? load_state::cancelled : load_state::failed;
    ++_ended[size_t(ended.state)];
    ended.statistics = std::move(statistics);
    ended.ended_at = db_clock::now();
    ended.rows = progress.rows;
    ended.rejected = progress.rejected;
    if (ex) {
        ended.error = why.empty() ? seastar::format("{}", ex) : why;
        slog.warn("Loading {} into {}.{} {}: {}", printable_name(job.options.path), job.keyspace, job.table, to_string(ended.state), ended.error);
        if (ended.error.size() > max_error_size) {
            ended.error.resize(max_error_size);
        }
    }
    // First, as it would be lost if the node crashed in between. Instead, there can be
    // two entries.
    auto details = rjson::empty_object();
    rjson::add(details, "state", rjson::from_string(to_string(ended.state)));
    rjson::add(details, "rows", rjson::value(int64_t(ended.rows)));
    rjson::add(details, "rejected_rows", rjson::value(int64_t(ended.rejected)));
    if (ex) {
        rjson::add(details, "error", rjson::from_string(ended.error));
    }
    co_await audit_event(ended, "ImportEnded", std::move(details), ended.state == load_state::failed);
    co_await record_end(ended);
    job = std::move(ended);
    co_await release_tombstones(job.id);
    if (aborted_late()) {
        ex = std::make_exception_ptr(abort_requested_exception());
        --_ended[size_t(load_state::done)];
        ++_ended[size_t(load_state::cancelled)];
        job.state = load_state::cancelled;
        job.error = seastar::format("{}", ex);
        slog.warn("Loading {} into {}.{} cancelled after it completed: {}", printable_name(job.options.path), job.keyspace, job.table, job.error);
        co_await record_end(job);
    }
    if (ex) {
        std::rethrow_exception(ex);
    }
}

// Loads the files one after another, from the one the checkpoint names.
future<sstring> service::run_attempts(load_job& job, load_progress& progress, abort_source& as) {
    progress.files = job.files.size();
    progress.files_done = job.checkpoint.file_index;
    progress.rows_before = progress.rows = job.rows;
    progress.rejected_before = progress.rejected = job.rejected;
    const auto started = db_clock::now();
    auto statistics = rjson::empty_array();
    sstring last;
    for (;;) {
        const auto index = job.checkpoint.file_index;
        auto opts = job.options;
        opts.path = job.files.at(index);
        opts.task = job.id.uuid();
        opts.file_index = index;
        // What the files before left.
        opts.max_rejected_rows -= std::min(opts.max_rejected_rows, job.rejected);
        if (job.restricted) {
            // The directory, the setting or the file may have changed since.
            opts.path = co_await check_import_path(opts.path);
        }
        last = co_await run_file(job, std::move(opts), progress, as);
        ++_files_loaded;
        try {
            _input_bytes += rjson::get<uint64_t>(rjson::parse(last), "input_bytes");
        } catch (...) {
            slog.warn("no input_bytes in the statistics of load {}: {}", job.id, std::current_exception());
        }
        if (job.files.size() > 1) {
            auto file = rjson::parse(last);
            rjson::add(file, "file", rjson::from_string(printable_name(job.files[index])));
            rjson::push_back(statistics, std::move(file));
        }
        if (index + 1 == job.files.size()) {
            break;
        }
        progress.end_file();
        job.rows = progress.rows;
        job.rejected = progress.rejected;
        job.checkpoint = load_checkpoint{
            .timestamp = job.checkpoint.timestamp,
            .deletion_time = job.checkpoint.deletion_time,
            .file_index = index + 1,
        };
        co_await _journal.next_file(job);
    }
    if (job.files.size() == 1) {
        co_return last;
    }
    // The files that were loaded before a restart are not in the list.
    auto all = rjson::empty_object();
    rjson::add(all, "seconds", rjson::value(std::chrono::duration<double>(db_clock::now() - started).count()));
    rjson::add(all, "files", rjson::value(int64_t(job.files.size())));
    rjson::add(all, "rows", rjson::value(int64_t(progress.rows)));
    rjson::add(all, "rejected", rjson::value(int64_t(progress.rejected)));
    rjson::add(all, "per_file", std::move(statistics));
    co_return rjson::print(all);
}

// Repeats the work that was lost with a node.
future<sstring> service::run_file(load_job& job, ingest_options opts, load_progress& progress, abort_source& as) {
    for (int interruptions = 0;;) {
        const auto loaded_before = job.checkpoint.loaded.size();
        sstring why;
        run_journal j(_journal, job);
        auto attempt = co_await coroutine::as_future(hold_tombstones_on_all_nodes(job, as).then([&] {
            return _worker.ingest_file(_ss, _gossiper, opts, job.checkpoint, j, progress, as);
        }));
        std::exception_ptr ex;
        if (attempt.failed()) {
            ex = attempt.get_exception();
            try {
                std::rethrow_exception(ex);
            } catch (const load_interrupted& e) {
                if (job.checkpoint.loaded.size() > loaded_before) {
                    interruptions = 0;
                }
                if (!as.abort_requested() && ++interruptions < max_attempts) {
                    why = e.what();
                }
            } catch (...) {
            }
        }
        co_await j.stop(stopping() || !why.empty());
        if (!ex) {
            co_return attempt.get();
        }
        if (why.empty()) {
            std::rethrow_exception(ex);
        }
        slog.warn("Load {} of {} into {}.{} was interrupted: {}. Trying again", job.id, printable_name(job.options.path), job.keyspace, job.table, why);
        ++_retries;
        co_await sleep_abortable(std::chrono::seconds(1 << interruptions), as);
    }
}

void service::cancel_here(tasks::task_id id, sstring why) {
    if (utils::get_local_injector().is_enabled("ingest_ignore_cancel")) {
        return;
    }
    const auto as = _aborts.find(id);
    if (as == _aborts.end()) {
        return;
    }
    for (const auto& l : _loads) {
        if (l->job.id == id) {
            slog.info("Cancelling load {} of {} into {}.{}: {}", id, printable_name(l->job.options.path), l->job.keyspace, l->job.table, why);
            l->job.cancel_reason = why;
        }
    }
    as->second->request_abort();
}

future<> service::cancel_loads_into(table_id table, sstring why) {
    return container().invoke_on(0, [table, why = std::move(why)] (service& s) -> future<> {
        // Until the cluster is upgraded nobody loads files, and the journal may be unknown to some nodes.
        if (!s._features.bulk_ingest) {
            co_return;
        }
        const auto holder = s._runs.hold();
        std::vector<load_job> jobs;
        for (auto& job : co_await s._journal.read()) {
            if (!job.ended() && job.options.table == table) {
                jobs.push_back(std::move(job));
            }
        }
        if (jobs.empty()) {
            co_return;
        }
        // First the journal, which no node can miss: a load that is not stopped now
        // refuses its next tablets, or doesn't run after a restart.
        co_await s._journal.cancel(jobs | std::views::transform(&load_job::id) | std::ranges::to<std::vector>(), why);
        const auto me = s._db.local().get_token_metadata().get_topology().my_host_id();
        co_await coroutine::parallel_for_each(jobs, [&] (const load_job& job) -> future<> {
            if (job.host == me) {
                s.cancel_here(job.id, why);
                co_return;
            }
            try {
                co_await ser::ingest_rpc_verbs::send_ingest_cancel(&s._ms.local(), job.host, job.id.uuid(), why);
            } catch (...) {
                slog.info("Could not reach node {} to cancel load {}, it stops later: {}", job.host, job.id, std::current_exception());
            }
        });
    });
}

future<> service::record_end(const load_job& job) {
    for (int retries = 5;; --retries) {
        try {
            co_await _journal.end(job);
            co_return;
        } catch (...) {
            if (!retries || stopping()) {
                slog.error("Could not record the end of load {}. It will run again when the node restarts: {}", job.id, std::current_exception());
                co_return;
            }
        }
        co_await sleep(std::chrono::seconds(1));
    }
}

future<std::vector<load_info>> service::loads() {
    return container().invoke_on(0, [] (service& s) -> future<std::vector<load_info>> {
        std::vector<load_info> out;
        for (auto& job : co_await s._journal.read()) {
            out.push_back({.job = std::move(job)});
        }
        s.forget_expired();
        for (const auto& l : s._loads) {
            const auto it = std::ranges::find(out, l->job.id, [] (const load_info& i) { return i.job.id; });
            if (it != out.end()) {
                *it = *l;
            }
        }
        co_return out;
    });
}

future<std::vector<sstring>> service::list_local(sstring pattern, bool restricted) const {
    namespace fs = std::filesystem;
    const fs::path p{std::string(pattern)};
    const auto dir = p.parent_path();
    const auto leaf = p.filename().native();
    if (has_wildcards(dir.native())) {
        throw std::invalid_argument(fmt::format("{}: only the name of the file can have wildcards, not its directory", pattern));
    }
    fs::path where = dir;
    if (restricted) {
        where = fs::path(std::string(co_await check_import_path(dir.empty() ? sstring(".") : sstring(dir.native()), directory_entry_type::directory)));
    } else if (!p.is_absolute()) {
        throw std::invalid_argument(fmt::format("{} is not an absolute path", pattern));
    }
    std::vector<sstring> found;
    // Not lister::scan_dir: its errors count as failures of the disk, which stop the node.
    std::exception_ptr ex;
    try {
        auto d = co_await open_directory(where.native());
        try {
            co_await d.list_directory([&] (directory_entry e) {
                // Links stay, to be refused where they must be. A missing type is found later.
                if (e.type != directory_entry_type::directory && matches(leaf, e.name)) {
                    if (found.size() == max_files) {
                        throw std::invalid_argument(fmt::format("{} names more than {} files", pattern, max_files));
                    }
                    found.push_back((dir / std::string(e.name)).native());
                }
                return make_ready_future<>();
            }).done();
        } catch (...) {
            ex = std::current_exception();
        }
        co_await d.close();
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        try {
            std::rethrow_exception(ex);
        } catch (const std::system_error& e) {
            throw std::invalid_argument(fmt::format("cannot list {}: {}", dir.native(), e.code().message()));
        }
    }
    co_return found;
}

future<std::vector<sstring>> service::resolve_files(const std::vector<sstring>& names, const ingest_options& opts, bool restricted) const {
    // In the order of the request, and the matches of a wildcard in the order of their
    // names. A file that comes again is loaded at its first place only.
    std::vector<sstring> files;
    // Local files are the same if they are the same inode, whatever the path.
    std::set<std::pair<uint64_t, uint64_t>> seen_local;
    std::unordered_set<sstring> seen_remote;
    abort_source as;
    auto add = [&] (sstring name) -> future<> {
        if (is_url(name)) {
            if (seen_remote.insert(name).second) {
                files.push_back(std::move(name));
            }
            co_return;
        }
        stat_data st;
        try {
            st = co_await file_stat(name);
        } catch (const std::system_error& e) {
            throw std::invalid_argument(fmt::format("cannot read {}: {}", name, e.code().message()));
        }
        if (seen_local.emplace(st.device_id, st.inode_number).second) {
            files.push_back(std::move(name));
        }
    };
    for (const auto& name : names) {
        if (!has_wildcards(name)) {
            co_await add(restricted ? co_await check_import_path(name) : name);
        } else {
            std::vector<sstring> found;
            if (is_url(name)) {
                if (restricted) {
                    // Lists nothing that isn't allowed, as the names would show.
                    co_await check_import_path(sstring(std::string_view(name).substr(0, std::string_view(name).find_first_of("*?[\\"))));
                }
                found = co_await list_objects(_db.local(), name, opts.endpoint, max_files, as);
            } else {
                found = co_await list_local(name, restricted);
            }
            if (found.empty()) {
                throw std::invalid_argument(fmt::format("no file matches {}", printable_name(name)));
            }
            std::ranges::sort(found);
            for (auto& f : found) {
                co_await add(restricted ? co_await check_import_path(std::move(f)) : std::move(f));
            }
        }
        if (files.size() > max_files) {
            throw std::invalid_argument(fmt::format("a load can have at most {} files", max_files));
        }
    }
    co_return files;
}

future<sstring> service::check_import_path(sstring name, directory_entry_type expected) const {
    if (is_url(name)) {
        if (!is_allowed_url(_db.local().get_config().import_url_prefixes(), name)) {
            throw std::invalid_argument(fmt::format("import_url_prefixes in scylla.yaml doesn't allow {}", printable_name(name)));
        }
        co_return name;
    }
    namespace fs = std::filesystem;
    const fs::path root(std::string(_db.local().get_config().import_directory()));
    if (root.empty()) {
        throw std::invalid_argument("importing files is disabled: import_directory is not set in scylla.yaml");
    }
    const auto base = (root / "").lexically_normal();
    const auto path = (base / std::string(name)).lexically_normal();
    const auto inside = path.lexically_relative(base);
    if (inside.empty() || (inside == "." && expected != directory_entry_type::directory) || (inside != "." && *inside.begin() == "..")) {
        throw std::invalid_argument(fmt::format("{} is not in the import directory", name));
    }
    // A link could lead out of the directory.
    auto at = base;
    std::optional<directory_entry_type> type;
    for (const auto& part : inside) {
        at /= part;
        try {
            type = (co_await file_stat(at.native(), follow_symlink::no)).type;
        } catch (const std::system_error& e) {
            throw std::invalid_argument(fmt::format("cannot read {}: {}", name, e.code().message()));
        }
        if (type == directory_entry_type::link) {
            throw std::invalid_argument(fmt::format("{} is, or is behind, a symbolic link", name));
        }
    }
    if (type && type != expected) {
        throw std::invalid_argument(expected == directory_entry_type::regular ? fmt::format("{} is not a regular file", name) : fmt::format("{} is not a directory", name));
    }
    co_return path.native();
}

} // namespace ingest
