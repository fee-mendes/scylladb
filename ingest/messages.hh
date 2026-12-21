/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <vector>

#include <seastar/core/sstring.hh>

#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/UUID.hh"

/// What the nodes of a load tell each other.
namespace ingest {

/// Everything that all shards of all nodes agree on before the load starts.
struct ingest_plan {
    /// Of the tablet transitions that the load runs under. Identifies the attempt.
    utils::UUID session;
    /// The node that coordinates the load, and has the file.
    locator::host_id leader;
    ::table_id table;
    table_schema_version schema_version;
    uint64_t tablets = 0;
    /// The rows of a tablet are spilled and sorted in this many parts, by token.
    uint64_t buckets_per_tablet = 1;
    /// Of all rows
    int64_t timestamp = 0;
    /// Of the values that nulls delete, in seconds
    int64_t deletion_time = 0;
    /// The tokens of the rows that an earlier attempt has loaded
    std::vector<int64_t> loaded_first;
    std::vector<int64_t> loaded_last;
    /// Only the leader needs the rest.
    /// Of the load. Rejected rows are recorded under it.
    utils::UUID task;
    /// Of the file in the list of the load
    uint32_t file_index = 0;
    uint64_t max_rejected_rows = 0;
    sstring path;
    uint8_t delimiter = ',';
    bool delete_nulls = false;
    uint64_t file_size = 0;
    /// Where the first row is, after the header line
    uint64_t data_start = 0;
    /// The names of the columns
    std::vector<sstring> header;
};

struct ingest_stats {
    uint64_t rows = 0;
    uint64_t rejected = 0;
    uint64_t sstables = 0;
    uint64_t sstable_bytes = 0;
    /// Written to temporary files, to be sorted later.
    uint64_t spilled_bytes = 0;

    ingest_stats& operator+=(const ingest_stats& o) {
        rows += o.rows;
        rejected += o.rejected;
        sstables += o.sstables;
        sstable_bytes += o.sstable_bytes;
        spilled_bytes += o.spilled_bytes;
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

/// Tablets that a shard has finished. Those without new rows are only counted.
struct finished_tablets {
    uint64_t count = 0;
    bool has_rows = false;
    int64_t first_token = 0;
    int64_t last_token = 0;
};

} // namespace ingest
