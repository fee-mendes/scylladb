/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_map>

#include <seastar/core/abort_source.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_ptr.hh>

#include "ingest/load.hh"
#include "ingest/messages.hh"
#include "utils/UUID.hh"

namespace cql3 {
class query_processor;
}

namespace gms {
class gossiper;
}

namespace netw {
class messaging_service;
}

namespace replica {
class database;
}

namespace service {
class storage_service;
}

namespace ingest {

/// One file of a load.
struct file_request {
    table_id table;
    /// Full
    sstring path;
    load_options options;
    /// Of the load. Rejected rows are recorded under it.
    utils::UUID task;
};

/// Reads the header of a file. Throws std::invalid_argument if the file or the table can't be
/// used, or don't fit each other.
future<> check_file(replica::database& db, file_request request);

/// Does the work of the loads: those that this node leads, and its part of those that others
/// lead. On shard 0.
///
/// The leader reads the file from its disk. All tablets of the table stay in the `ingest`
/// transition while a file is loaded, and all work is done under its session, so the topology
/// coordinator can stop it on all nodes.
class load_worker {
    class node_load;
    class node_group;
    struct lead;

    sharded<replica::database>& _db;
    sharded<netw::messaging_service>& _ms;
    sharded<cql3::query_processor>& _qp;
    const scheduling_group _sg;

    std::unordered_map<::service::session_id, lw_shared_ptr<lead>> _leading;
    // The loads that this node takes part in, for any leader.
    std::unordered_map<::service::session_id, lw_shared_ptr<node_load>> _nodes;
    bool _draining = false;
    gate _background;

    lw_shared_ptr<node_load> find_node(::service::session_id session);
    future<> end_with_session(::service::session_id session);
public:
    load_worker(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, sharded<cql3::query_processor>& qp, scheduling_group sg);
    ~load_worker();

    /// Leads the load of a file. Returns statistics as JSON.
    ///
    /// Throws load_interrupted if it can be repeated. The checkpoint is what the journal got
    /// from the attempts before, or empty.
    future<sstring> ingest_file(sharded<::service::storage_service>& ss, gms::gossiper& gossiper, file_request request, load_checkpoint checkpoint,
            load_journal& journal, load_progress& progress, abort_source& as);

    /// The verbs from the leader of a load. See ingest_job.
    future<node_result> prepare(ingest_plan plan);
    future<node_result> build(::service::session_id session);
    future<> input_done(::service::session_id session);
    future<> end(::service::session_id session);

    /// The verbs to the leader of a load.
    void tablets_finished(::service::session_id session, finished_tablets tablets);
    /// Resolves when the load has ended, or if this node doesn't lead it any more.
    future<> wait(::service::session_id session);

    /// Ends the work for other nodes. Those loads that this node leads must have ended.
    future<> drain();
};

} // namespace ingest
