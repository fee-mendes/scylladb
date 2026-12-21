/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <functional>
#include <span>
#include <string_view>
#include <vector>

#include "ingest/parquet.hh"

namespace ingest::parquet { class nested_reader; }

/// Checks of the parsers in ingest/ on arbitrary input. They throw if a parser
/// gets something wrong, and expect a sanitizer to find everything else. Both
/// the fuzzers in test/fuzz and unit tests use them.
namespace ingest_checks {

struct parquet_page {
    ingest::parquet::page_header header;
    std::vector<char> data; // uncompressed
};

/// The pages of a column chunk, up to `max_size` bytes of them.
std::vector<parquet_page> read_pages(std::string_view file, const ingest::parquet::column_chunk& chunk, size_t max_size);

/// Calls f() for the rows of a nested column, at most `max_rows`, given the
/// pages of all leaves of the schema. Reads up to `batch` rows at a time.
void read_nested(const std::vector<std::span<const parquet_page>>& leaves, ingest::parquet::nested_reader& reader, uint32_t batch, uint64_t max_rows,
        const std::function<void(const ingest::parquet::cell&)>& f);

/// Decodes every column of a Parquet file as every type it can be loaded into.
void check_parquet(std::string_view file);

/// Compares the JSON parser with RapidJSON on text that starts with an object,
/// and the search for split boundaries with a simple state machine.
void check_json(std::string_view text);

} // namespace ingest_checks
