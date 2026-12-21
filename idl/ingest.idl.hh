/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/messages.hh"

#include "idl/uuid.idl.hh"

namespace ingest {

struct ingest_plan {
    utils::UUID session;
    locator::host_id leader;
    ::table_id table;
    table_schema_version schema_version;
    uint64_t tablets;
    uint64_t buckets_per_tablet;
    int64_t timestamp;
    int64_t deletion_time;
    std::vector<int64_t> loaded_first;
    std::vector<int64_t> loaded_last;
    utils::UUID task;
    uint32_t file_index;
    uint64_t max_rejected_rows;
    sstring path;
    uint8_t delimiter;
    bool delete_nulls;
    uint64_t file_size;
    uint64_t data_start;
    std::vector<sstring> header;
};

struct ingest_stats {
    uint64_t rows;
    uint64_t rejected;
    uint64_t sstables;
    uint64_t sstable_bytes;
    uint64_t spilled_bytes;
};

struct node_result {
    bool failed;
    bool interrupted;
    sstring error;
    ingest::ingest_stats stats;
};

struct finished_tablets {
    uint64_t count;
    bool has_rows;
    int64_t first_token;
    int64_t last_token;
};

}

// From the leader of a load to all nodes of the cluster.
verb ingest_hold_tombstones (utils::UUID job, utils::UUID table);
// From the node of a TRUNCATE to the leader of a load into the table.
verb ingest_cancel (utils::UUID job, sstring why);

// From the leader of a load to all nodes with replicas of the table, in this order.
verb ingest_prepare (ingest::ingest_plan plan) -> ingest::node_result;
verb ingest_build (utils::UUID session) -> ingest::node_result;
verb ingest_input_done (utils::UUID session);
verb ingest_end (utils::UUID session);

// Rows of the file, from the leader to the shard that builds the sstable of their tablet.
verb [[cancellable]] ingest_rows (utils::UUID session, uint32_t shard, temporary_buffer<char> rows);

// To the leader, from the shards that build sstables.
verb [[cancellable]] ingest_tablets_finished (utils::UUID session, ingest::finished_tablets tablets);

// From the topology coordinator to the leader. Resolves when the load has ended.
verb [[cancellable]] ingest_wait (utils::UUID session);
