/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/parquet_nested.hh"

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>

namespace ingest::parquet {

static constexpr size_t max_row_entries = 64 << 20;
static constexpr size_t max_value_size = std::numeric_limits<int32_t>::max();

leaf_reader::leaf_reader(column_info column, target to, column_decoder::text_parser parse_text, uint64_t skip)
    : _decoder(std::move(column), to, std::move(parse_text))
    , _skip(skip)
{}

uint32_t leaf_reader::rows() const {
    // The last row goes on until the next one starts.
    const size_t known = _rows.size() - _next_row;
    return known - (known && !_finished);
}

bool leaf_reader::skip_page(const page_header& h) {
    // Only pages of version 2 have a number of rows, and always start with a
    // new row.
    if (!_skipping || h.type != page_header::kind::data_v2 || h.rows > _skip) {
        return false;
    }
    _skip -= h.rows;
    _started = true;
    return true;
}

// Drops the rows that were read. The page may go away, so the values of an
// incomplete row need a copy.
void leaf_reader::detach() {
    if (_next_row == _rows.size()) {
        _repetition.clear();
        _definition.clear();
        _values.clear();
        _rows.clear();
        _next_row = 0;
        return;
    }
    const auto from = _rows[_next_row];
    size_t total = 0;
    for (size_t i = from.value; i < _values.size(); ++i) {
        total += std::max(_values[i].size, 0);
    }
    std::vector<char> kept(total);
    char* to = kept.data();
    for (size_t i = from.value; i < _values.size(); ++i) {
        auto& v = _values[i];
        if (v.size > 0) {
            std::memcpy(to, v.data, v.size);
            v.data = to;
            to += v.size;
        }
    }
    _kept = std::move(kept);
    _repetition.erase(_repetition.begin(), _repetition.begin() + from.entry);
    _definition.erase(_definition.begin(), _definition.begin() + from.entry);
    _values.erase(_values.begin(), _values.begin() + from.value);
    _rows.erase(_rows.begin(), _rows.begin() + _next_row);
    for (auto& r : _rows) {
        r.entry -= from.entry;
        r.value -= from.value;
    }
    _next_row = 0;
}

void leaf_reader::fill() {
    detach();
    const size_t old = _repetition.size();
    if (old > max_row_entries) {
        throw error("a row of the Parquet file has too many values");
    }
    // Growing with the size of the row keeps the copying in detach() linear.
    const uint32_t n = std::min<size_t>(_decoder.remaining(), std::max<size_t>(min_entries, old));
    _repetition.resize(old + n);
    _definition.resize(old + n);
    uint8_t* const rep = _repetition.data() + old;
    uint8_t* const def = _definition.data() + old;
    uint32_t values = _decoder.read_levels(n, rep, def);
    const uint8_t max = _decoder.column().max_definition;

    if (n && !_started && rep[0]) {
        throw error("malformed Parquet page: the first row has no start");
    }
    _started |= n > 0;

    uint32_t first = 0;
    if (_skipping) {
        uint32_t dropped = 0;
        for (; first < n; ++first) {
            if (!rep[first]) {
                if (!_skip) {
                    _skipping = false;
                    break;
                }
                --_skip;
            }
            dropped += def[first] == max;
        }
        _decoder.read_values(dropped, nullptr);
        values -= dropped;
    }
    uint32_t value = _values.size();
    _values.resize(value + values);
    _decoder.read_values(values, _values.data() + value);
    for (uint32_t i = first; i < n; ++i) {
        if (!rep[i]) {
            _rows.push_back({uint32_t(old) + i - first, value});
        }
        value += def[i] == max;
    }
    if (first) {
        // Nothing was kept, or no row would be left out.
        _repetition.erase(_repetition.begin(), _repetition.begin() + first);
        _definition.erase(_definition.begin(), _definition.begin() + first);
    }
}

error nested_reader::mismatch(const char* why) const {
    return error("column " + _column + " is nested in the Parquet file, and can't be loaded into the type of the table's column: " + why);
}

nested_reader::nested_reader(const schema_node& column, const cql_shape& shape, uint64_t skip)
    : _column(column.name)
    , _skip(skip)
    , _root(build(column, shape))
    , _cursors(_leaves.size())
{}

nested_reader::node nested_reader::build(const schema_node& n, const cql_shape& t) {
    if (n.repeats != repetition::repeated) {
        return build_value(n, t);
    }
    // A repeated field that isn't in a LIST or MAP is a list by itself. It
    // can't be null.
    if (t.type != cql_shape::kind::list && t.type != cql_shape::kind::set && t.type != cql_shape::kind::vector) {
        throw mismatch("the file has a list");
    }
    node x{.type = t.type};
    x.definition = n.max_definition - 1;
    x.element_definition = n.max_definition;
    x.element_repetition = n.max_repetition;
    x.first_leaf = _leaves.size();
    x.dimension = t.dimension;
    x.fixed_size = t.fixed_size;
    x.compare = t.compare;
    x.children.push_back(build_value(n, t.children.at(0)));
    x.end_leaf = _leaves.size();
    return x;
}

nested_reader::node nested_reader::build_value(const schema_node& n, const cql_shape& t) {
    using k = cql_shape::kind;
    node x{.type = t.type};
    x.definition = n.max_definition;
    x.first_leaf = _leaves.size();
    x.dimension = t.dimension;
    x.fixed_size = t.fixed_size;
    x.compare = t.compare;
    auto repeated_child = [&] (logical_type logical) -> const schema_node& {
        if (n.children.size() != 1 || n.children[0].repeats != repetition::repeated || (n.logical != logical && n.logical != logical_type::none)) {
            throw mismatch(logical == logical_type::map ? "the file has no map" : "the file has no list");
        }
        const auto& r = n.children[0];
        x.element_definition = r.max_definition;
        x.element_repetition = r.max_repetition;
        return r;
    };
    switch (t.type) {
    case k::scalar:
        if (!n.children.empty()) {
            throw mismatch("the file has a list, map or structure where the table has a single value");
        }
        _leaves.emplace_back(n, t.to, t.parse_text, n.max_repetition ? _skip : 0);
        break;
    case k::list:
    case k::set:
    case k::vector: {
        const auto& r = repeated_child(logical_type::list);
        // Usually the repeated field is a group that holds only the element.
        // The format lists the exceptions, which older writers used.
        const bool element_itself = r.children.size() != 1 || r.children[0].repeats == repetition::repeated
                || r.name == "array" || r.name == n.name + "_tuple";
        x.children.push_back(element_itself ? build_value(r, t.children.at(0)) : build(r.children[0], t.children.at(0)));
        break;
    }
    case k::map: {
        const auto& r = repeated_child(logical_type::map);
        if (r.children.size() != 2) {
            throw mismatch("the file has no map");
        }
        for (size_t i = 0; i < 2; ++i) {
            x.children.push_back(build(r.children[i], t.children.at(i)));
        }
        break;
    }
    case k::tuple:
    case k::user: {
        if (n.children.empty() || n.logical != logical_type::none) {
            throw mismatch("the file has no structure");
        }
        size_t found = 0;
        for (size_t i = 0; i < t.children.size(); ++i) {
            const schema_node* field = nullptr;
            if (t.type == k::tuple) {
                field = i < n.children.size() ? &n.children[i] : nullptr;
            } else {
                for (const auto& c : n.children) {
                    if (c.name == t.field_names.at(i)) {
                        if (field) {
                            throw mismatch("a structure has two fields with the same name");
                        }
                        field = &c;
                    }
                }
            }
            if (field) {
                ++found;
                x.children.push_back(build(*field, t.children[i]));
            } else {
                x.children.push_back(node{.absent = true});
            }
        }
        if (found != n.children.size()) {
            throw mismatch("a structure has a field that the type lacks");
        }
        break;
    }
    }
    x.end_leaf = _leaves.size();
    return x;
}

uint32_t nested_reader::rows() const {
    uint32_t n = std::numeric_limits<uint32_t>::max();
    for (const auto& l : _leaves) {
        n = std::min(n, l.rows());
    }
    return n;
}

char* nested_reader::grow(size_t n) {
    if (_out.size() - _used < n) {
        _out.resize(std::max(_out.size() * 2, _used + n));
    }
    char* const p = _out.data() + _used;
    _used += n;
    return p;
}

void nested_reader::append(const void* data, size_t n) {
    char* const to = grow(n);
    if (n) {
        std::memcpy(to, data, n);
    }
}

void nested_reader::put_length(size_t at, uint32_t n) {
    n = __builtin_bswap32(n);
    std::memcpy(_out.data() + at, &n, sizeof(n));
}

static error disagreement() {
    return error("malformed Parquet file: the columns of a nested value don't match");
}

uint8_t nested_reader::definition(uint32_t leaf) const {
    const auto& c = _cursors[leaf];
    if (c.entry == c.end) {
        throw disagreement();
    }
    return _leaves[leaf]._definition[c.entry];
}

// Moves past the entry that stands for a null or an empty list.
void nested_reader::pass_one(const node& n) {
    for (uint32_t i = n.first_leaf; i < n.end_leaf; ++i) {
        if (definition(i) == _leaves[i]._decoder.column().max_definition) {
            throw disagreement();
        }
        ++_cursors[i].entry;
    }
}

// Whether the list has another element.
bool nested_reader::continues(const node& n) const {
    auto level = [&] (uint32_t leaf) {
        const auto& c = _cursors[leaf];
        return c.entry == c.end ? 0 : _leaves[leaf]._repetition[c.entry];
    };
    const auto l = level(n.first_leaf);
    for (uint32_t i = n.first_leaf + 1; i < n.end_leaf; ++i) {
        if (level(i) != l) {
            throw disagreement();
        }
    }
    if (l > n.element_repetition) {
        throw disagreement();
    }
    return l == n.element_repetition;
}

// Appends the next value of `n`, unless it's null.
nested_reader::result nested_reader::assemble(const node& n) {
    using k = cql_shape::kind;
    if (n.absent) {
        return result::null;
    }
    if (definition(n.first_leaf) < n.definition) {
        pass_one(n);
        return result::null;
    }
    switch (n.type) {
    case k::scalar: {
        auto& c = _cursors[n.first_leaf];
        ++c.entry;
        const auto& v = _leaves[n.first_leaf]._values[c.value++];
        if (v.size < 0) {
            return result::invalid;
        }
        append(v.data, v.size);
        return result::value;
    }
    case k::tuple:
    case k::user:
        for (const auto& child : n.children) {
            const size_t at = _used;
            grow(4);
            const auto r = assemble(child);
            if (r == result::invalid) {
                return r;
            }
            put_length(at, r == result::null ? uint32_t(-1) : uint32_t(_used - at - 4));
        }
        return result::value;
    default:
        return assemble_list(n);
    }
}

// Appends an element with its length.
nested_reader::result nested_reader::assemble_element(const node& n) {
    const size_t at = _used;
    grow(4);
    const auto r = assemble(n);
    if (_used - at > max_value_size) {
        return result::invalid;
    }
    put_length(at, _used - at - 4);
    return r;
}

// A list of numbers is worth a short cut: an embedding has hundreds of them.
// Returns false, having done nothing, if it doesn't apply.
bool nested_reader::assemble_fixed(const node& n, uint32_t& count, bool& valid) {
    const auto& child = n.children[0];
    if ((n.type != cql_shape::kind::list && n.type != cql_shape::kind::vector) || child.type != cql_shape::kind::scalar) {
        return false;
    }
    const auto& leaf = _leaves[n.first_leaf];
    auto& c = _cursors[n.first_leaf];
    const uint8_t* const rep = leaf._repetition.data();
    const uint8_t* const def = leaf._definition.data();
    uint32_t end = c.entry + 1;
    while (end < c.end && rep[end] == n.element_repetition) {
        ++end;
    }
    const uint32_t found = end - c.entry;
    if (std::any_of(def + c.entry, def + end, [&] (uint8_t d) { return d != child.definition; })) {
        valid = false; // collections have no nulls
        return true;
    }
    const std::span<const cell> cells(leaf._values.data() + c.value, found);
    const int32_t size = cells[0].size;
    if (size <= 0 || (n.fixed_size && size != int32_t(n.fixed_size))) {
        return false;
    }
    bool same = true;
    bool adjacent = true;
    for (uint32_t i = 0; i < found; ++i) {
        same &= cells[i].size == size;
        adjacent &= cells[i].data == cells[0].data + size_t(i) * size;
    }
    if (!same || (n.type == cql_shape::kind::vector && !n.fixed_size)) {
        return false;
    }
    if (n.type == cql_shape::kind::vector) {
        char* to = grow(size_t(found) * size);
        if (adjacent) {
            std::memcpy(to, cells[0].data, size_t(found) * size);
        } else {
            for (const auto& v : cells) {
                std::memcpy(to, v.data, size);
                to += size;
            }
        }
    } else {
        char* to = grow(size_t(found) * (4 + size));
        const uint32_t length = __builtin_bswap32(size);
        for (const auto& v : cells) {
            std::memcpy(to, &length, 4);
            std::memcpy(to + 4, v.data, size);
            to += 4 + size;
        }
    }
    c.entry = end;
    c.value += found;
    count = found;
    return true;
}

nested_reader::result nested_reader::assemble_list(const node& n) {
    using k = cql_shape::kind;
    const size_t start = _used;
    const bool is_vector = n.type == k::vector;
    if (!is_vector) {
        grow(4);
    }
    uint32_t count = 0;
    bool valid = true;
    if (definition(n.first_leaf) < n.element_definition) {
        pass_one(n);
    } else if (!assemble_fixed(n, count, valid)) {
        const bool sorted = n.type == k::set || n.type == k::map;
        const size_t first_piece = _pieces.size();
        do {
            const size_t at = _used;
            if (assemble_element(n.children[0]) != result::value) {
                valid = false;
                break;
            }
            const uint32_t size = _used - at - 4;
            if (n.type == k::map && assemble_element(n.children[1]) != result::value) {
                valid = false;
                break;
            }
            if (sorted) {
                _pieces.push_back({at, size, uint32_t(_used - at)});
            } else if (is_vector && n.fixed_size) {
                if (size != n.fixed_size) {
                    valid = false;
                    break;
                }
                std::memmove(_out.data() + at, _out.data() + at + 4, size);
                _used -= 4;
            } else if (is_vector && !size) {
                // CQL has no empty elements in a vector.
                valid = false;
                break;
            } else if (is_vector) {
                // The length is a variable-length integer: the number of bits
                // set at the top is that of bytes that follow the first.
                char b[5];
                unsigned extra = 0;
                while (extra < 4 && (size >> (7 * (extra + 1)))) {
                    ++extra;
                }
                for (unsigned i = 0; i <= extra; ++i) {
                    b[extra - i] = char(uint64_t(size) >> (8 * i));
                }
                b[0] = char(uint8_t(b[0]) | uint8_t(~(0xffu >> extra)));
                if (extra == 4) {
                    grow(1);
                }
                std::memmove(_out.data() + at + extra + 1, _out.data() + at + 4, size);
                std::memcpy(_out.data() + at, b, extra + 1);
                _used = at + extra + 1 + size;
            }
            ++count;
            if (_used - start > max_value_size) {
                valid = false;
                break;
            }
        } while (continues(n));
        if (sorted) {
            if (valid) {
                sort_pieces(n, first_piece, start + 4, count);
            }
            _pieces.resize(first_piece);
        }
    }
    if (!valid || (is_vector && count != n.dimension)) {
        return result::invalid;
    }
    if (!is_vector) {
        put_length(start, count);
    }
    return result::value;
}

// Sorts the elements from `first` on, which start at `start`. Of equal ones the
// last stays, as the format asks for keys of a map.
void nested_reader::sort_pieces(const node& n, size_t first, size_t start, uint32_t& count) {
    const std::span<piece> pieces(_pieces.data() + first, _pieces.size() - first);
    auto compare = [&] (const piece& a, const piece& b) {
        return n.compare(std::string_view(_out.data() + a.pos + 4, a.key_size), std::string_view(_out.data() + b.pos + 4, b.key_size));
    };
    if (std::ranges::adjacent_find(pieces, [&] (const piece& a, const piece& b) { return compare(a, b) >= 0; }) == pieces.end()) {
        return;
    }
    std::ranges::sort(pieces, [&] (const piece& a, const piece& b) {
        const auto c = compare(a, b);
        return c != 0 ? c < 0 : a.pos < b.pos;
    });
    _sorted.resize(_used - start);
    char* to = _sorted.data();
    count = 0;
    for (size_t i = 0; i < pieces.size(); ++i) {
        if (i + 1 < pieces.size() && compare(pieces[i], pieces[i + 1]) == 0) {
            continue;
        }
        std::memcpy(to, _out.data() + pieces[i].pos, pieces[i].size);
        to += pieces[i].size;
        ++count;
    }
    _used = start + (to - _sorted.data());
    std::memcpy(_out.data() + start, _sorted.data(), to - _sorted.data());
}

void nested_reader::read(uint32_t n, cell* out) {
    if (n > rows()) {
        throw truncated_error();
    }
    _used = 0;
    for (uint32_t row = 0; row < n; ++row) {
        for (size_t i = 0; i < _leaves.size(); ++i) {
            auto& l = _leaves[i];
            const auto& from = l._rows[l._next_row++];
            const uint32_t end = l._next_row < l._rows.size() ? l._rows[l._next_row].entry : l._repetition.size();
            _cursors[i] = {from.entry, from.value, end};
        }
        const size_t at = _used;
        const auto r = assemble(_root);
        if (r == result::value && _used - at <= max_value_size) {
            for (const auto& c : _cursors) {
                if (c.entry != c.end) {
                    throw disagreement();
                }
            }
            out[row].size = int32_t(_used - at);
        } else {
            _used = at;
            out[row].size = r == result::null ? cell::null : cell::invalid;
        }
    }
    // The buffer no longer moves.
    const char* p = _out.data();
    for (uint32_t row = 0; row < n; ++row) {
        out[row].data = p;
        p += std::max(out[row].size, 0);
    }
}

} // namespace ingest::parquet
