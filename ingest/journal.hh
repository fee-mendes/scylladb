/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <string_view>
#include <vector>

#include <seastar/core/abort_source.hh>

#include "db_clock.hh"
#include "ingest/bulk_ingest.hh"
#include <seastar/net/inet_address.hh>

#include "locator/host_id.hh"
#include "tasks/types.hh"
#include "types/types.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class raft_group0_client;
}

namespace ingest {

/// Who asked for a load. The REST API knows no users.
struct requester {
    sstring username;
    net::inet_address client;
};

enum class load_state { queued, running, done, failed, cancelled };

std::string_view to_string(load_state);

struct load_job {
    tasks::task_id id;
    /// The node that leads the load.
    locator::host_id host;
    sstring keyspace;
    sstring table;
    /// options.path is the source as people see it, without secrets.
    ingest_options options;
    /// In the order in which they are loaded. The URLs may hold secrets until the load ends.
    std::vector<sstring> files;
    ingest::requester requester;
    /// The file must be in import_directory.
    bool restricted = false;
    load_state state = load_state::queued;
    db_clock::time_point created_at;
    db_clock::time_point started_at;
    db_clock::time_point ended_at;
    /// How many times in a row the load was running when the node crashed, without
    /// finishing a tablet. Includes the current run.
    int32_t attempts = 0;
    load_checkpoint checkpoint;
    uint64_t rows = 0;
    uint64_t rejected = 0;
    sstring error;
    /// Set when the load must stop, like after TRUNCATE.
    sstring cancel_reason;
    /// JSON, once the load is done.
    sstring statistics;

    bool ended() const { return state != load_state::queued && state != load_state::running; }
};

/// The loads of the cluster, in the group 0 table system.ingest_jobs. It holds
/// what it takes to continue a load after a crash, but no row data.
///
/// When the future of a write resolves, the change survives a crash. To be used
/// on shard 0.
class journal {
    cql3::query_processor& _qp;
    ::service::raft_group0_client& _group0;
    abort_source _as;

    struct statement {
        sstring text;
        std::vector<data_value> values;
    };
    future<> write(std::vector<statement> statements, std::string_view description);
public:
    journal(cql3::query_processor& qp, ::service::raft_group0_client& group0) : _qp(qp), _group0(group0) {}

    /// Makes running and later writes fail.
    void abort() noexcept { _as.request_abort(); }

    /// What this node knows. Works before the node joined group 0.
    future<std::vector<load_job>> read();

    future<> add(const load_job& job, std::vector<tasks::task_id> to_forget);
    /// Records state, started_at and attempts.
    future<> update_run(const load_job& job);
    /// An attempt begins. The topology coordinator finds the leader by the session.
    future<> add_session(const load_job& job, ::service::session_id session);
    future<> add_checkpoint(const load_job& job);
    /// The file at job.checkpoint.file_index is next, and the earlier ones are done with
    /// job.rows and job.rejected. Also resets the attempts.
    future<> next_file(const load_job& job);
    /// Also resets the attempts.
    future<> add_loaded(tasks::task_id id, utils::chunked_vector<token_span> spans);
    /// The loads must stop and attach nothing more. See system_keyspace::get_ingest_cancel_reason().
    future<> cancel(const std::vector<tasks::task_id>& ids, sstring why);
    /// Records how the load ended, and drops its checkpoint.
    future<> end(const load_job& job);
};

} // namespace ingest
