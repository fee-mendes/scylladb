/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>

#include <seastar/net/byteorder.hh>

#include "seastarx.hh"
#include "types/types.hh"

class column_definition;

/// Conversion of text to serialized CQL values.
namespace ingest {

struct column_target {
    abstract_type::kind kind;
    /// Not reversed
    data_type type;
    bool reversed;
    /// The index in the rows of the file, -1 if the file lacks the column
    int field;
    const column_definition* def = nullptr;
};

template <typename T>
inline void write_be_int(char*& out, T v) {
    v = net::hton(v);
    std::memcpy(out, &v, sizeof(v));
    out += sizeof(v);
}

/// Whether the values of the type are written as JSON, as in INSERT JSON: collections, tuples,
/// user-defined types and vectors. convert() doesn't support them.
bool is_nested(const abstract_type& type);

/// Returns the serialized form of a value of a nested type, or nullopt if the text isn't one.
std::optional<bytes> convert_nested(const abstract_type& type, std::string_view s);

/// Appends the serialized form of `s` to `out`. Returns false if it isn't a valid value of
/// the column. Never writes more than max(s.size(), 16) bytes.
bool convert(const column_target& c, std::string_view s, char*& out);

/// An integer that orders like the first clustering component whenever two of them differ,
/// or 0 for types that have no cheap one. Takes the serialized value.
uint64_t order_prefix(const column_target& c, const char* p, size_t n);

} // namespace ingest
