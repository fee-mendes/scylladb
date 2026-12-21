/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <vector>

#include <seastar/core/temporary_buffer.hh>

#include "bytes.hh"
#include "gc_clock.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/bit_cast.hh"

namespace sstables {
class sstable_writer;
}

/// The rows of a load between the file and the sstable.
namespace ingest {

// A chunk holds whole rows. The first 8 bytes are the number of bytes in use,
// including those 8.
using chunk = temporary_buffer<char>;
static constexpr size_t chunk_header = 8;

inline uint64_t chunk_used(const chunk& c) {
    return read_unaligned<uint64_t>(c.get());
}

inline void set_chunk_used(chunk& c, uint64_t used) {
    write_unaligned<uint64_t>(c.get_write(), used);
}

// Layout of a buffered row: the header, the partition key and the clustering
// key in their compound form, then for each regular column in schema order a
// 32-bit length (or no_cell, or deleted_cell) and the serialized value. Rows are padded to
// 8 bytes.
static constexpr int32_t no_cell = -1;
static constexpr int32_t deleted_cell = -2;

struct row_header {
    uint32_t size;
    uint16_t pk_size;
    uint16_t ck_size;
    uint64_t token;
    uint64_t ck_prefix;
};
static_assert(sizeof(row_header) == 24);

struct row_ref {
    uint64_t token;
    uint64_t ck_prefix;
    const char* row;

    const row_header& header() const { return *reinterpret_cast<const row_header*>(row); }
    bytes_view pk() const { return bytes_view(reinterpret_cast<const int8_t*>(row + sizeof(row_header)), header().pk_size); }
    bytes_view ck() const { return bytes_view(reinterpret_cast<const int8_t*>(row + sizeof(row_header) + header().pk_size), header().ck_size); }
    const char* cells() const { return row + sizeof(row_header) + header().pk_size + header().ck_size; }
};

/// Sorts the rows and writes them, all with the same timestamp. Rows with the same key are
/// merged. Must run in a seastar::thread.
void write_rows(sstables::sstable_writer& wr, const schema& s, const std::vector<chunk>& chunks,
        api::timestamp_type timestamp, gc_clock::time_point deletion_time);

} // namespace ingest
