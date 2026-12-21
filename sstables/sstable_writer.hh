/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <span>
#include <seastar/core/smp.hh>
#include "gc_clock.hh"
#include "schema/schema_fwd.hh"
#include "mutation/mutation_fragment.hh"
#include "mutation/mutation_fragment_v2.hh"

struct encoding_stats;

namespace sstables {

class sstable;
struct sstable_writer_config;

/// A clustering row with a live row marker, in serialized form. The marker and all
/// cells, live or deleted, have the same timestamp and don't expire.
///
/// Lets a producer that already holds serialized values write them without
/// building a clustering_row.
struct live_row_view {
    struct cell {
        enum class state : uint8_t { missing, live, deleted };
        state is = state::missing;
        /// Of a live cell.
        bytes_view value;
    };
    /// The full clustering key, in the form of clustering_key_prefix::representation().
    bytes_view clustering_key;
    api::timestamp_type timestamp;
    /// Of the deleted cells.
    gc_clock::time_point deletion_time;
    /// The cell of each regular column, by column id.
    std::span<const cell> cells;
};

class sstable_writer {
public:
    class writer_impl;
private:
    std::unique_ptr<writer_impl> _impl;
public:
    sstable_writer(sstable& sst, const schema& s, uint64_t estimated_partitions,
            const sstable_writer_config&, encoding_stats enc_stats,
            shard_id shard = this_shard_id());

    sstable_writer(sstable_writer&& o);
    sstable_writer& operator=(sstable_writer&& o);

    ~sstable_writer();

    void consume_new_partition(const dht::decorated_key& dk);
    void consume(tombstone t);
    stop_iteration consume(static_row&& sr);
    stop_iteration consume(clustering_row&& cr);
    /// Writes the same bytes as consume(clustering_row&&) does for an equal row.
    /// The table must not have static columns or non-atomic columns, nor be a
    /// compact or a counter table. The partition must not have range tombstones.
    stop_iteration consume(const live_row_view& r);
    stop_iteration consume(range_tombstone_change&& rtc);
    stop_iteration consume_end_of_partition();
    void consume_end_of_stream();
    void set_repaired_at(int64_t repaired_at);
    uint64_t data_file_position_for_tests() const;
};

} // namespace sstables

