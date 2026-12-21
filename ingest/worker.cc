/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/worker.hh"

#include <algorithm>
#include <optional>
#include <ranges>
#include <set>

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "cdc/cdc_options.hh"
#include "cql3/query_processor.hh"
#include "gms/gossiper.hh"
#include "idl/ingest.dist.hh"
#include "ingest/ingest_job.hh"
#include "locator/token_metadata.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "service/storage_service.hh"
#include "streaming/stream_blob.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

namespace ingest {

static logging::logger wlog("ingest_worker");

using verbs = ser::ingest_rpc_verbs;

// The table can be dropped at any time. find_column_family() regards that as an internal error.
static lw_shared_ptr<replica::table> find_table(replica::database& db, table_id id) {
    if (!db.column_family_exists(id)) {
        throw std::runtime_error("the table was dropped");
    }
    return db.find_column_family(id).shared_from_this();
}

static void check_table(const replica::table& t) {
    const auto& s = *t.schema();
    if (!t.uses_tablets()) {
        throw std::invalid_argument("files can only be loaded into tables that use tablets");
    }
    if (t.uses_strong_consistency()) {
        throw std::invalid_argument("files can't be loaded into strongly consistent tables");
    }
    if (t.uses_logstor()) {
        throw std::invalid_argument("files can't be loaded into tables with the storage engine logstor");
    }
    if (s.is_counter() || s.cdc_options().enabled() || !t.views().empty() || s.static_columns_count() || s.default_time_to_live().count()) {
        throw std::invalid_argument("files can't be loaded into tables with counters, CDC, views, static columns or a default TTL");
    }
}

static void check_columns(const std::vector<sstring>& header, const schema& s) {
    std::set<sstring> seen;
    for (const auto& name : header) {
        if (!s.get_column_definition(to_bytes(name))) {
            throw std::invalid_argument(seastar::format("the table has no column {}", name));
        }
        if (!seen.insert(name).second) {
            throw std::invalid_argument(seastar::format("the file has two columns {}", name));
        }
    }
    for (const auto& c : s.all_columns()) {
        if (c.is_primary_key() && !seen.contains(c.name_as_text())) {
            throw std::invalid_argument(seastar::format("the file has no primary key column {}", c.name_as_text()));
        }
    }
}

static file_version version_of(const struct stat& st) {
    const auto& modified = st.st_mtim;
    return {uint64_t(st.st_size), to_sstring(int64_t(modified.tv_sec) * 1'000'000'000 + modified.tv_nsec)};
}

// Reads the header of the file and checks that it fits the table.
static future<std::pair<ingest_plan, file_version>> make_plan(replica::database& db, const file_request& request) {
    static constexpr size_t max_header = 1 << 20;
    const auto table = find_table(db, request.table);
    check_table(*table);
    ingest_plan plan{
        .leader = db.get_token_metadata().get_topology().my_host_id(),
        .table = request.table,
        .schema_version = table->schema()->version(),
        .task = request.task,
        .max_rejected_rows = request.options.max_rejected_rows,
        .path = request.path,
        .delimiter = uint8_t(request.options.delimiter),
        .delete_nulls = request.options.delete_nulls,
    };
    file_version version;
    temporary_buffer<char> start;
    try {
        co_await with_file(open_file_dma(request.path, open_flags::ro), coroutine::lambda([&] (file& f) -> future<> {
            version = version_of(co_await f.stat());
            start = co_await f.dma_read<char>(0, max_header);
        }));
    } catch (const std::system_error& e) {
        throw std::invalid_argument(seastar::format("cannot read {}: {}", request.path, e.code().message()));
    }
    plan.file_size = version.size;

    std::string_view text(start.get(), start.size());
    if (text.starts_with("\xef\xbb\xbf")) { // byte order mark
        text.remove_prefix(3);
        plan.data_start = 3;
    }
    const auto end = text.find('\n');
    if (end == text.npos) {
        throw std::invalid_argument(seastar::format("no header line in the first megabyte of {}", request.path));
    }
    plan.data_start += end + 1;
    text = text.substr(0, end);
    if (text.ends_with('\r')) {
        text.remove_suffix(1);
    }
    for (const auto part : std::views::split(text, request.options.delimiter)) {
        std::string_view name(part.begin(), part.end());
        if (name.size() >= 2 && name.front() == '"' && name.back() == '"') {
            name = name.substr(1, name.size() - 2);
        }
        plan.header.emplace_back(name);
    }
    check_columns(plan.header, *table->schema());
    co_return std::pair(std::move(plan), std::move(version));
}

future<> check_file(replica::database& db, file_request request) {
    co_await make_plan(db, request);
}

// Whether the cause is the cluster and not the load.
static bool is_interruption(const std::exception_ptr& ex) {
    try {
        std::rethrow_exception(ex);
    } catch (const load_interrupted&) {
        return true;
    } catch (const rpc::closed_error&) {
        return true;
    } catch (const rpc::canceled_error&) {
        return true;
    } catch (const gate_closed_exception&) {
        return true;
    } catch (const abort_requested_exception&) {
        return true;
    } catch (...) {
        return false;
    }
}

// How long to wait for a replica that is down.
static std::chrono::milliseconds replica_timeout() {
    const auto ms = utils::get_local_injector().inject_parameter<uint32_t>("ingest_replica_timeout_ms");
    return ms ? std::chrono::milliseconds(*ms) : std::chrono::minutes(10);
}

// The nodes with replicas of the table, once all are up, and this one.
static future<std::vector<locator::host_id>> live_replicas(replica::database& db, gms::gossiper& gossiper, table_id table, abort_source& as) {
    const auto deadline = lowres_clock::now() + replica_timeout();
    while (true) {
        find_table(db, table);
        std::optional<locator::host_id> down;
        const auto& tm = db.get_token_metadata();
        std::set<locator::host_id> hosts{tm.get_topology().my_host_id()};
        const auto& tmap = tm.tablets().get_tablet_map(table);
        for (auto id : tmap.tablet_ids()) {
            for (const auto& r : tmap.get_tablet_info(id).replicas) {
                if (hosts.insert(r.host).second && !gossiper.is_alive(r.host)) {
                    down = r.host;
                }
            }
        }
        if (!down) {
            co_return std::vector(hosts.begin(), hosts.end());
        }
        if (lowres_clock::now() > deadline) {
            throw std::runtime_error(seastar::format("node {}, which has replicas of the table, is down", *down));
        }
        co_await sleep_abortable(std::chrono::milliseconds(500), as);
    }
}

// A load that this node leads.
struct load_worker::lead {
    load_progress& progress;
    load_journal& journal;
    shared_promise<> ended;
};

// The part of a load that one node does.
class load_worker::node_load {
    sharded<ingest_job> _job;
    load_worker& _worker;
    const ::service::session_id _session;
    gate _calls;
    bool _started = false;
    bool _streams = false;
    std::optional<shared_future<>> _ended;

    future<> do_end() {
        // Those steps that have ended already don't mind.
        if (_started) {
            co_await _job.invoke_on_all([] (ingest_job& j) { j.abort(std::make_exception_ptr(load_interrupted("the load has ended"))); });
        }
        co_await input_done();
        co_await _calls.close();
        co_await _job.stop();
        if (_streams) {
            co_await streaming::mark_tablet_stream_done(streaming::file_stream_id(_session.uuid()));
        }
    }

    // Exceptions would lose their type on the way to the leader.
    future<node_result> run(noncopyable_function<future<>()> step) {
        const auto holder = _calls.hold();
        auto done = co_await coroutine::as_future(futurize_invoke(step));
        if (done.failed()) {
            const auto ex = done.get_exception();
            co_return node_result{.failed = true, .interrupted = is_interruption(ex), .error = seastar::format("{}", ex)};
        }
        co_return node_result{
            .stats = co_await _job.map_reduce0(std::mem_fn(&ingest_job::stats), ingest_stats(), [] (ingest_stats a, const ingest_stats& b) { return a += b; }),
        };
    }

public:
    node_load(load_worker& worker, ::service::session_id session) : _worker(worker), _session(session) {}

    // See the functions of ingest_job.
    future<node_result> prepare(ingest_plan plan) {
        return run([this, plan = std::move(plan)] () -> future<> {
            // Lets the other replicas send sstables to this one.
            co_await streaming::mark_tablet_stream_start(streaming::file_stream_id(_session.uuid()));
            _streams = true;
            co_await _job.start(std::ref(_worker._db), std::ref(_worker._ms), sharded_parameter([&qp = _worker._qp] { return std::ref(qp.local()); }),
                    _worker._sg, plan);
            _started = true;
            co_await _job.invoke_on_all(&ingest_job::prepare);
        });
    }

    future<node_result> build() {
        return run([this] { return _job.invoke_on_all(&ingest_job::build); });
    }

    future<> read(load_progress& progress) {
        const auto holder = _calls.hold();
        _job.local().report_to(progress);
        co_await _job.invoke_on_all(&ingest_job::parse);
    }

    future<> input_done() {
        if (_started) {
            co_await _job.invoke_on_all(&ingest_job::finish_input);
        }
    }

    // Makes the other calls fail if they still run, and waits for them. Can be called more
    // than once.
    future<> end() {
        if (!_ended) {
            _ended.emplace(do_end());
        }
        return _ended->get_future();
    }
};

// Runs the steps of a load on all its nodes. The first failure ends it on all of them.
class load_worker::node_group {
    netw::messaging_service& _ms;
    const utils::UUID _session;
    const std::vector<locator::host_id> _hosts;
    std::exception_ptr _error;
    gate _aborts;

    future<> fail(std::exception_ptr ex) {
        if (!_error) {
            _error = ex;
            co_await end_all();
        } else if (is_interruption(_error) && !is_interruption(ex)) {
            // A node that fails also interrupts those that send rows to it, and they may
            // be faster to say so.
            _error = ex;
        }
    }

    future<> end_all() {
        co_await coroutine::parallel_for_each(_hosts, [&] (locator::host_id h) -> future<> {
            try {
                co_await verbs::send_ingest_end(&_ms, h, _session);
            } catch (...) {
                // It notices when the session is closed.
                wlog.debug("could not end load {} on {}: {}", _session, h, std::current_exception());
            }
        });
    }

public:
    node_group(netw::messaging_service& ms, utils::UUID session, std::vector<locator::host_id> hosts)
        : _ms(ms), _session(session), _hosts(std::move(hosts))
    {}

    // Returns the sum of the statistics. Never fails, see check().
    future<ingest_stats> on_all(noncopyable_function<future<node_result>(locator::host_id)> step) {
        ingest_stats sum;
        co_await coroutine::parallel_for_each(_hosts, [&] (locator::host_id h) {
            return on(h, [&step, &sum, h] () -> future<> {
                const auto result = co_await step(h);
                if (result.interrupted) {
                    throw load_interrupted(result.error);
                }
                if (result.failed) {
                    throw std::runtime_error(result.error);
                }
                sum += result.stats;
            });
        });
        co_return sum;
    }

    future<> on(locator::host_id h, noncopyable_function<future<>()> step) {
        std::exception_ptr ex;
        try {
            co_await step();
        } catch (const rpc::closed_error&) {
            ex = std::make_exception_ptr(load_interrupted(seastar::format("lost the connection to node {}", h)));
        } catch (const rpc::remote_verb_error& e) {
            // The steps return their own failures.
            ex = std::make_exception_ptr(load_interrupted(e.what()));
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex) {
            co_await fail(ex);
        }
    }

    void abort(std::exception_ptr ex) noexcept {
        // Waited for in end().
        (void)with_gate(_aborts, [this, ex] { return fail(ex); }).handle_exception([] (std::exception_ptr) {});
    }

    size_t size() const { return _hosts.size(); }
    bool failed() const { return bool(_error); }

    void check() const {
        if (_error) {
            std::rethrow_exception(_error);
        }
    }

    // To be called in any case.
    future<> end() {
        co_await _aborts.close();
        co_await end_all();
    }
};

load_worker::load_worker(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, sharded<cql3::query_processor>& qp, scheduling_group sg)
    : _db(db)
    , _ms(ms)
    , _qp(qp)
    , _sg(sg)
{}

load_worker::~load_worker() = default;

lw_shared_ptr<load_worker::node_load> load_worker::find_node(::service::session_id session) {
    const auto it = _nodes.find(session);
    if (it == _nodes.end()) {
        throw load_interrupted("the load is no longer running");
    }
    return it->second;
}

future<node_result> load_worker::prepare(ingest_plan plan) {
    const auto holder = _background.hold();
    const auto session = ::service::session_id(plan.session);
    // Fails if the cluster has ended the load by now.
    const auto guard = ::service::topology_guard(session);
    const auto node = make_lw_shared<node_load>(*this, session);
    if (!_nodes.emplace(session, node).second) {
        throw std::runtime_error("the load is already running");
    }
    // The leader may never call again.
    (void)with_gate(_background, [this, session] { return end_with_session(session); });
    co_return co_await node->prepare(std::move(plan));
}

future<node_result> load_worker::build(::service::session_id session) {
    const auto node = find_node(session);
    co_return co_await node->build();
}

future<> load_worker::input_done(::service::session_id session) {
    const auto node = find_node(session);
    co_await node->input_done();
}

future<> load_worker::end(::service::session_id session) {
    const auto it = _nodes.find(session);
    if (it != _nodes.end()) {
        const auto node = it->second;
        co_await node->end();
        _nodes.erase(session);
    }
}

// Cleans up if the session ends before the leader says that the load did.
future<> load_worker::end_with_session(::service::session_id session) {
    while (!_draining && _nodes.contains(session)) {
        bool open = true;
        try {
            ::service::topology_guard guard(session);
            guard.check();
        } catch (...) {
            open = false;
        }
        if (!open) {
            co_await end(session);
            co_return;
        }
        co_await seastar::sleep(std::chrono::seconds(1));
    }
}

void load_worker::tablets_finished(::service::session_id session, finished_tablets tablets) {
    const auto it = _leading.find(session);
    if (it == _leading.end()) {
        throw load_interrupted("the load is no longer running");
    }
    it->second->progress.tablets_done += tablets.count;
    if (tablets.has_rows) {
        it->second->journal.loaded({tablets.first_token, tablets.last_token});
    }
}

future<> load_worker::wait(::service::session_id session) {
    // The load may have ended before the topology coordinator asks, or the node restarted.
    // Either way the tablets can be released.
    const auto it = _leading.find(session);
    return it == _leading.end() ? make_ready_future<>() : it->second->ended.get_shared_future();
}

future<> load_worker::drain() {
    if (std::exchange(_draining, true)) {
        co_return;
    }
    while (!_nodes.empty()) {
        co_await end(_nodes.begin()->first);
    }
    co_await _background.close();
}

future<sstring> load_worker::ingest_file(sharded<::service::storage_service>& ss, gms::gossiper& gossiper, file_request request, load_checkpoint checkpoint,
        load_journal& journal, load_progress& progress, abort_source& as) {
    const auto started = lowres_clock::now();
    progress.start_file();

    auto [plan, version] = co_await make_plan(_db.local(), request);
    if (checkpoint.file_started && version != checkpoint.file) {
        throw std::runtime_error(seastar::format("{} was changed after the load had started", request.path));
    }
    co_await live_replicas(_db.local(), gossiper, request.table, as);

    plan.session = utils::UUID_gen::get_time_UUID();
    plan.file_index = checkpoint.file_index;
    for (const auto& span : checkpoint.loaded) {
        plan.loaded_first.push_back(span.first);
        plan.loaded_last.push_back(span.last);
    }
    const auto session = ::service::session_id(plan.session);
    const auto me = plan.leader;
    std::optional<node_group> nodes;
    ingest_stats stats;
    std::exception_ptr ex;
    const auto leading = make_lw_shared<lead>(progress, journal);
    _leading.emplace(session, leading);
    try {
        // From here on, no tablet of the table moves, splits, merges or is repaired until the
        // attempt ends.
        co_await journal.begins(session);
        co_await ss.local().hold_tablets_for_ingest(request.table, session, as);
        auto hosts = co_await live_replicas(_db.local(), gossiper, request.table, as);
        if (!checkpoint.file_started) {
            if (!checkpoint.timestamp) {
                // Writes made from now on are newer than all files of the load.
                checkpoint.timestamp = api::new_timestamp();
                checkpoint.deletion_time = gc_clock::now();
            }
            checkpoint.file = version;
            checkpoint.file_started = true;
            co_await journal.started(checkpoint);
        }
        plan.timestamp = checkpoint.timestamp + checkpoint.file_index;
        plan.deletion_time = checkpoint.deletion_time.time_since_epoch().count();
        co_await utils::get_local_injector().inject("ingest_after_timestamp", utils::wait_for_message(std::chrono::minutes(2), &as));
        // A waiter sees all messages that were sent, so each file of a load has its own.
        co_await utils::get_local_injector().inject(seastar::format("ingest_after_timestamp_of_file_{}", checkpoint.file_index),
                utils::wait_for_message(std::chrono::minutes(2), &as));
        as.check();
        find_table(_db.local(), request.table);
        plan.tablets = _db.local().get_token_metadata().tablets().get_tablet_map(request.table).tablet_count();
        progress.tablets = plan.tablets;
        // Each of the fibers that build sstables holds about two buckets at a time.
        const uint64_t bucket_size = std::clamp<uint64_t>(memory_budget::local().total() / 8, 1 << 20, 64 << 20);
        plan.buckets_per_tablet = std::max<uint64_t>(1, plan.file_size / bucket_size / plan.tablets);

        nodes.emplace(_ms.local(), plan.session, std::move(hosts));
        auto* const ms = &_ms.local();
        const auto subscription = as.subscribe([&] () noexcept { nodes->abort(as.abort_requested_exception_ptr()); });
        as.check();

        co_await nodes->on_all([&] (locator::host_id h) { return verbs::send_ingest_prepare(ms, h, plan); });
        if (!nodes->failed()) {
            auto built = nodes->on_all([&] (locator::host_id h) { return verbs::send_ingest_build(ms, h, plan.session); });
            co_await nodes->on(me, [&] () -> future<> {
                const auto node = find_node(session);
                co_await node->read(progress);
                // Parts of two versions may have been read.
                const auto now = co_await with_file(open_file_dma(request.path, open_flags::ro), [] (file& f) { return f.stat(); });
                if (version_of(now) != version) {
                    throw std::runtime_error(seastar::format("{} was changed during the load", request.path));
                }
            });
            co_await nodes->on_all([&] (locator::host_id h) {
                return verbs::send_ingest_input_done(ms, h, plan.session).then([] { return node_result(); });
            });
            stats = co_await std::move(built);
        }
        as.check();
        nodes->check();
    } catch (...) {
        ex = std::current_exception();
    }
    if (nodes) {
        co_await nodes->end();
    }
    // The topology coordinator can free the tablets now.
    leading->ended.set_value();
    _leading.erase(session);
    if (ex) {
        if (is_interruption(ex) && !as.abort_requested()) {
            throw load_interrupted(seastar::format("{}", ex));
        }
        std::rethrow_exception(ex);
    }

    auto result = rjson::empty_object();
    auto add = [&] (std::string_view name, uint64_t value) { rjson::add_with_string_name(result, name, rjson::value(value)); };
    rjson::add(result, "seconds", rjson::value(std::chrono::duration<double>(lowres_clock::now() - started).count()));
    add("input_bytes", version.size);
    add("rows", stats.rows);
    add("rejected", stats.rejected);
    add("sstables", stats.sstables);
    add("sstable_bytes", stats.sstable_bytes);
    add("spilled_bytes", stats.spilled_bytes);
    add("buckets_per_tablet", plan.buckets_per_tablet);
    add("tablets", plan.tablets);
    // By the attempts before
    add("loaded_before", checkpoint.loaded.size());
    add("nodes", nodes->size());
    auto text = rjson::print(result);
    wlog.info("Loaded {}: {}", request.path, text);
    co_return sstring(text);
}

} // namespace ingest
