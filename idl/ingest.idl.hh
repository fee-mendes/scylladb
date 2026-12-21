/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/messages.hh"

#include "idl/uuid.idl.hh"

namespace ingest {

struct node_plan {
    utils::UUID session;
    utils::UUID leader;
    utils::UUID table;
    utils::UUID schema_version;
    uint64_t tablets;
    uint64_t shards;
    bool reads;
    sstring path;
    sstring endpoint;
    uint8_t format;
    uint8_t delimiter;
    uint8_t strategy;
    uint64_t buffer_memory;
    uint64_t bucket_size;
    sstring spill_dir;
    bool compress_spill;
    uint64_t max_rejected_rows;
    bool delete_nulls;
    uint64_t file_size;
    sstring file_tag;
    int64_t timestamp;
    int64_t deletion_time;
    std::vector<int64_t> loaded_first;
    std::vector<int64_t> loaded_last;
    uint64_t buckets_per_tablet;
    uint64_t chunk_size;
    utils::UUID task;
    uint32_t file_index;
};

struct ingest_stats {
    uint64_t rows;
    uint64_t rejected;
    uint64_t merged;
    uint64_t buffered_bytes;
    uint64_t spilled_bytes;
    uint64_t sstables;
    uint64_t sstable_bytes;
    uint64_t sent_row_bytes;
    uint64_t sent_file_bytes;
    uint64_t parse_ns;
    uint64_t sort_ns;
};

struct node_result {
    bool failed;
    bool interrupted;
    sstring error;
    ingest::ingest_stats stats;
};

struct split_state {
    bool in_string;
    int64_t depth;
};

struct split_change {
    bool odd_quotes;
    int64_t depth_change;
    int64_t depth_change_in_string;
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

// From the leader to the nodes that take part, in this order.
verb ingest_prepare (ingest::node_plan plan) -> ingest::node_result;
verb ingest_build (utils::UUID session) -> ingest::node_result;
verb ingest_read (utils::UUID session) -> ingest::node_result;
verb ingest_input_done (utils::UUID session);
verb ingest_abort (utils::UUID session, sstring why, bool interrupted);
verb ingest_end (utils::UUID session);

// Between the nodes that take part.
verb [[cancellable]] ingest_rows (utils::UUID session, uint32_t shard, temporary_buffer<char> rows);

// To the leader.
verb [[cancellable]] ingest_claim_split (utils::UUID session, bool finished, uint64_t rows, uint64_t rejected) -> std::optional<uint64_t>;
verb [[cancellable]] ingest_resolve_state (utils::UUID session, uint64_t split, ingest::split_change change) -> ingest::split_state;
verb [[cancellable]] ingest_fail_splits (utils::UUID session, sstring why);
verb [[cancellable]] ingest_tablets_finished (utils::UUID session, ingest::finished_tablets tablets);

// From the topology coordinator to the leader. Resolves when the tablets are free again.
verb [[cancellable]] ingest_wait (utils::UUID session);
