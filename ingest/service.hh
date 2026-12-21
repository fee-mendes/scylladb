/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <unordered_map>
#include <vector>

#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_ptr.hh>

#include "ingest/journal.hh"
#include "ingest/load.hh"
#include "ingest/worker.hh"
#include "replica/global_table_ptr.hh"
#include "tasks/task_manager.hh"

namespace gms {
class feature_service;
class gossiper;
}

namespace ingest {

/// What IMPORT asks for.
struct import_request {
    table_id table;
    /// Relative to import_directory, or else must lead into it. The last part of a path may
    /// have the wildcards *, ? and [...].
    std::vector<sstring> files;
    load_options options;
};

struct load_info {
    load_job job;
    /// Only of the loads that this node has run since it started.
    std::optional<load_progress> progress;
};

/// Runs loads as tasks of the task manager, which can report on, wait for and
/// abort them.
///
/// A load that was accepted is in the journal. If the node stops or crashes
/// before the load ends, it continues after the restart, with the same task id
/// and write timestamp, so it can repeat work without changing the result.
///
/// The loads of a node run one at a time, in the order they were requested,
/// because each is free to use all memory meant for loading. Everything but the
/// work itself is on shard 0.
class service : public seastar::peering_sharded_service<service> {
    class task_manager_module : public tasks::task_manager::module {
    public:
        explicit task_manager_module(tasks::task_manager& tm) noexcept : module(tm, "ingest") {}
    };
    class run_journal;

    sharded<replica::database>& _db;
    gms::feature_service& _features;
    sharded<netw::messaging_service>& _ms;
    sharded<::service::storage_service>& _ss;
    gms::gossiper& _gossiper;
    ::service::raft_group0_client& _group0;
    const scheduling_group _sg;
    load_worker _worker;
    shared_ptr<task_manager_module> _module;
    journal _journal;
    bool _accepting = false;
    bool _drained = false;
    // Keeps the order of the loads in the journal and in the queue the same.
    semaphore _adding{1};
    semaphore _running{1};
    gate _runs;
    // In the order of the requests. Those whose task is gone are forgotten.
    std::vector<lw_shared_ptr<load_info>> _loads;
    // Of the loads that run or wait to.
    std::unordered_map<tasks::task_id, abort_source*> _aborts;
    // Of the unfinished loads of all nodes, see start().
    std::unordered_map<tasks::task_id, replica::global_table_ptr> _tombstone_holds;
    semaphore _holding{1};
    abort_source _stop_releasing;
    future<> _releasing = make_ready_future<>();

    void register_verbs();
    future<> start_task(lw_shared_ptr<load_info> info);
    future<> run(lw_shared_ptr<load_info> info, abort_source& as);
    future<sstring> run_attempts(load_job& job, load_progress& progress, abort_source& as);
    future<sstring> run_file(load_job& job, file_request request, load_progress& progress, abort_source& as);
    future<std::vector<sstring>> resolve_files(const std::vector<sstring>& names) const;
    future<std::vector<sstring>> list_files(sstring pattern) const;
    future<> record_end(const load_job& job);
    void cancel_here(tasks::task_id id, sstring why);
    future<> hold_tombstones(tasks::task_id id, table_id table);
    future<> hold_tombstones_on_all_nodes(const load_job& job, abort_source& as);
    future<> release_tombstones(tasks::task_id id);
    future<> release_tombstones_of_ended();
    future<tasks::task_id> add_load(import_request request, requester who);
    future<sstring> check_import_path(sstring path, directory_entry_type type = directory_entry_type::regular) const;
    void forget_expired();
    // True from the moment the node is asked to stop, which is before drain().
    bool stopping() const { return _module->abort_source().abort_requested(); }
public:
    service(sharded<replica::database>& db, tasks::task_manager& tm, cql3::query_processor& qp, ::service::raft_group0_client& group0, gms::feature_service& features,
            sharded<netw::messaging_service>& ms, sharded<::service::storage_service>& ss, gms::gossiper& gossiper, scheduling_group sg);

    /// Interrupts the loads, to continue after the restart. Group 0 must still work.
    future<> drain();
    future<> stop();

    /// Keeps the tombstones of the tables with unfinished loads, of any node. To be
    /// called on shard 0, before any compaction of them.
    ///
    /// The rows that still have to be loaded are older than what was deleted since
    /// the load began. So no node may drop such a tombstone before the load has ended,
    /// also between two attempts.
    future<> start();
    /// Continues the unfinished loads, and starts to accept new ones.
    future<> resume();

    /// Starts a load and returns the id of its task. Fails at once, with
    /// std::invalid_argument, if a file can't be found or the first one doesn't fit the
    /// table.
    ///
    /// The files are loaded in the order of the request, and the matches of a wildcard in the
    /// order of the bytes of their names. A file that comes again, by another name too, is
    /// loaded at its first place only. All rows of a file have the same timestamp, and those
    /// of later files are newer.
    ///
    /// Leaves it to the caller to audit the request. How the load ended goes to the audit log.
    future<tasks::task_id> start_import(import_request request, requester who);

    /// The loads of all nodes.
    future<std::vector<load_info>> loads();

    /// Stops the unfinished loads into the table, those that wait too, on all nodes,
    /// for why. They end as cancelled, and attach nothing more: a load whose tablets are
    /// in the transition already lets them go soon. For TRUNCATE, before it is requested.
    future<> cancel_loads_into(table_id table, sstring why);
};

} // namespace ingest
