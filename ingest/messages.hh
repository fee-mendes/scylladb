/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <seastar/core/sstring.hh>

#include "seastarx.hh"
#include "utils/UUID.hh"

/// What the nodes of a load tell each other.
namespace ingest {

/// All that a node needs to take part in a load.
struct node_plan {
    /// Of the tablet transitions that the load runs under. Identifies the attempt.
    utils::UUID session;
    /// The host that coordinates the load.
    utils::UUID leader;
    utils::UUID table;
    utils::UUID schema_version;
    uint64_t tablets = 0;
    /// Of all nodes.
    uint64_t shards = 0;
    /// Whether the node reads a part of the file. All build sstables.
    bool reads = false;
    sstring path;
    sstring endpoint;
    uint8_t format = 0;
    uint8_t delimiter = 0;
    uint8_t strategy = 0;
    uint64_t buffer_memory = 0;
    uint64_t bucket_size = 0;
    sstring spill_dir;
    bool compress_spill = false;
    uint64_t max_rejected_rows = 0;
    bool delete_nulls = false;
    uint64_t file_size = 0;
    sstring file_tag;
    int64_t timestamp = 0;
    int64_t deletion_time = 0;
    std::vector<int64_t> loaded_first;
    std::vector<int64_t> loaded_last;
    uint64_t buckets_per_tablet = 1;
    uint64_t chunk_size = 0;
    utils::UUID task;
    /// Of the file in the list of the load
    uint32_t file_index = 0;
};

struct ingest_stats {
    uint64_t rows = 0;
    uint64_t rejected = 0;
    uint64_t merged = 0;
    uint64_t buffered_bytes = 0;
    uint64_t spilled_bytes = 0;
    uint64_t sstables = 0;
    uint64_t sstable_bytes = 0;
    /// Rows and files sent to other nodes.
    uint64_t sent_row_bytes = 0;
    uint64_t sent_file_bytes = 0;
    uint64_t parse_ns = 0;
    uint64_t sort_ns = 0;

    ingest_stats& operator+=(const ingest_stats& o) {
        rows += o.rows;
        rejected += o.rejected;
        merged += o.merged;
        buffered_bytes += o.buffered_bytes;
        spilled_bytes += o.spilled_bytes;
        sstables += o.sstables;
        sstable_bytes += o.sstable_bytes;
        sent_row_bytes += o.sent_row_bytes;
        sent_file_bytes += o.sent_file_bytes;
        parse_ns += o.parse_ns;
        sort_ns += o.sort_ns;
        return *this;
    }
};

/// How a step of a load ended on a node.
struct node_result {
    bool failed = false;
    /// Not because of the file or the table, but because a node was lost or the tablets
    /// were taken away. Another attempt may succeed.
    bool interrupted = false;
    sstring error;
    ingest_stats stats;
};

/// See json::state and json::summary.
struct split_state {
    bool in_string = false;
    int64_t depth = 0;
};

struct split_change {
    bool odd_quotes = false;
    int64_t depth_change = 0;
    int64_t depth_change_in_string = 0;
};

/// Tablets that a node has finished. Those without new rows are only counted.
struct finished_tablets {
    uint64_t count = 0;
    bool has_rows = false;
    int64_t first_token = 0;
    int64_t last_token = 0;
};

} // namespace ingest
