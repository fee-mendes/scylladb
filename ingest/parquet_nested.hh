/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <compare>
#include <cstdint>
#include <deque>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "ingest/parquet.hh"

/// Parquet stores a nested column as one column for each leaf of its type. A
/// leaf has an entry for each value, and for each null or empty list that takes
/// the place of values. Two numbers tell where an entry belongs. The definition
/// level says how much of the path to the leaf is there. The repetition level
/// says which list the entry continues, or is 0 if it starts a new row.
///
/// This puts the rows back together, as serialized CQL values.
namespace ingest::parquet {

/// The type that a value is loaded as.
struct cql_shape {
    enum class kind { scalar, list, set, map, tuple, user, vector };
    kind type = kind::scalar;

    // Of a scalar
    target to = target::unsupported;
    column_decoder::text_parser parse_text;

    // The element; the key and the value; or the fields
    std::vector<cql_shape> children;
    std::vector<std::string> field_names; // of a user-defined type

    uint32_t dimension = 0; // of a vector
    uint32_t fixed_size = 0; // of the elements of a vector, 0 if it varies
    // Orders serialized elements of a set, or keys of a map.
    std::function<std::strong_ordering(std::string_view, std::string_view)> compare;
};

/// Collects the entries of one leaf until they make up whole rows.
///
/// To get more rows when rows() is 0: while the decoder has no remaining
/// values, call detach(), and pass it the next page, or call finish() if there
/// is none. Then call fill().
class leaf_reader {
    static constexpr uint32_t min_entries = 32 << 10;

    column_decoder _decoder;
    uint64_t _skip;
    bool _skipping = true; // until the first row that is wanted
    bool _started = false;
    bool _finished = false;
    std::vector<uint8_t> _repetition;
    std::vector<uint8_t> _definition;
    std::vector<cell> _values; // only of the entries that have one
    struct position {
        uint32_t entry;
        uint32_t value;
    };
    std::vector<position> _rows; // where each starts
    size_t _next_row = 0;
    // The values of a row whose end isn't known yet
    std::vector<char> _kept;

    friend class nested_reader;
public:
    /// Leaves out the first `skip` rows.
    leaf_reader(column_info column, target to, column_decoder::text_parser parse_text, uint64_t skip);

    column_decoder& decoder() { return _decoder; }
    uint32_t rows() const;
    bool finished() const { return _finished; }
    /// Whether all rows of a page are to be left out. If so, takes note of it.
    bool skip_page(const page_header& header);
    void detach();
    void fill();
    void finish() { _finished = true; }
};

class nested_reader {
public:
    /// Throws if the column can't be loaded as `shape`.
    nested_reader(const schema_node& column, const cql_shape& shape, uint64_t skip);

    std::deque<leaf_reader>& leaves() { return _leaves; }
    /// The number of rows that all leaves have.
    uint32_t rows() const;
    /// Assembles the next `n` rows, at most rows(). The cells are valid until
    /// the next call.
    void read(uint32_t n, cell* out);

private:
    struct node {
        cql_shape::kind type = cql_shape::kind::scalar;
        bool absent = false; // a field that the file doesn't have
        uint8_t definition = 0; // of a value that isn't null
        uint8_t element_definition = 0; // of a list that isn't empty
        uint8_t element_repetition = 0; // of elements after the first
        uint32_t first_leaf = 0;
        uint32_t end_leaf = 0;
        uint32_t dimension = 0;
        uint32_t fixed_size = 0;
        std::function<std::strong_ordering(std::string_view, std::string_view)> compare;
        std::vector<node> children;
    };
    struct cursor {
        uint32_t entry;
        uint32_t value;
        uint32_t end;
    };
    struct piece {
        size_t pos;
        uint32_t key_size;
        uint32_t size; // with the lengths
    };
    enum class result { value, null, invalid };

    std::string _column;
    uint64_t _skip;
    std::deque<leaf_reader> _leaves;
    node _root;
    std::vector<cursor> _cursors;
    std::vector<char> _out;
    size_t _used = 0;
    std::vector<char> _sorted;
    std::vector<piece> _pieces;

    node build(const schema_node& n, const cql_shape& t);
    node build_value(const schema_node& n, const cql_shape& t);
    error mismatch(const char* why) const;

    char* grow(size_t n);
    void append(const void* data, size_t n);
    void put_length(size_t at, uint32_t n);
    uint8_t definition(uint32_t leaf) const;
    void pass_one(const node& n);
    bool continues(const node& n) const;
    result assemble(const node& n);
    result assemble_list(const node& n);
    result assemble_element(const node& n);
    bool assemble_fixed(const node& n, uint32_t& count, bool& valid);
    void sort_pieces(const node& n, size_t first, size_t start, uint32_t& count);
};

} // namespace ingest::parquet
