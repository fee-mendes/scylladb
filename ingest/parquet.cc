/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/parquet.hh"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <utility>

#include <libdeflate.h>
#include <lz4.h>
#include <snappy.h>
#include <snappy-c.h>
#include <snappy-sinksource.h>
#include <zlib.h>
// For ZSTD_d_stableOutBuffer
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>

#include "utils/utf8.hh"

namespace ingest::parquet {

static_assert(std::endian::native == std::endian::little);

static constexpr uint32_t max_page_size = 256 << 20;
static constexpr size_t max_batch_bytes = 256 << 20;

template <typename T>
static T load(const char* p) {
    T v;
    std::memcpy(&v, p, sizeof(v));
    return v;
}

// The next 8 bytes, with zeros past the end.
static uint64_t load64(const char* p, const char* end) {
    if (end - p >= 8) {
        return load<uint64_t>(p);
    }
    uint64_t v = 0;
    if (p < end) {
        std::memcpy(&v, p, end - p);
    }
    return v;
}

static uint64_t read_varint(const char*& p, const char* end) {
    uint64_t v = 0;
    for (unsigned shift = 0; shift < 64; shift += 7) {
        if (p == end) {
            throw truncated_error();
        }
        const uint8_t b = *p++;
        v |= uint64_t(b & 0x7f) << shift;
        if (!(b & 0x80)) {
            return v;
        }
    }
    throw error("malformed variable-length integer");
}

static int64_t unzigzag(uint64_t v) {
    return int64_t(v >> 1) ^ -int64_t(v & 1);
}

namespace {

// Just enough of Thrift's compact protocol.
class thrift_reader {
    const char* _p;
    const char* _end;
    unsigned _depth = 0;
public:
    enum type : uint8_t { stop = 0, yes = 1, no = 2, i8 = 3, i16 = 4, i32 = 5, i64 = 6, float64 = 7, binary = 8, list = 9, set = 10, map = 11, structure = 12, uuid = 13 };

    thrift_reader(const char* p, size_t n) : _p(p), _end(p + n) {}

    const char* position() const { return _p; }

    int64_t integer(uint8_t t) {
        if (t == i8) {
            return int8_t(*take(1));
        }
        expect(t == i16 || t == i32 || t == i64);
        return unzigzag(read_varint(_p, _end));
    }
    // Non-negative and at most `max`.
    uint64_t size(uint8_t t, uint64_t max) {
        const auto v = integer(t);
        if (v < 0 || uint64_t(v) > max) {
            throw error("a size in the Parquet metadata is out of range");
        }
        return v;
    }
    bool boolean(uint8_t t) {
        expect(t == yes || t == no);
        return t == yes;
    }
    std::string_view string(uint8_t t) {
        expect(t == binary);
        const auto n = read_varint(_p, _end);
        return {take(n), n};
    }
    // Calls f(id, type) for each field. It returns false to skip the field.
    template <typename F>
    void fields(uint8_t t, F&& f) {
        expect(t == structure);
        enter();
        int16_t id = 0;
        while (true) {
            const uint8_t h = *take(1);
            if (!h) {
                break;
            }
            id = (h >> 4) ? id + (h >> 4) : int16_t(unzigzag(read_varint(_p, _end)));
            if (!f(id, uint8_t(h & 15))) {
                skip(h & 15);
            }
        }
        --_depth;
    }
    // Calls f(type) for each element.
    template <typename F>
    void elements(uint8_t t, F&& f) {
        expect(t == list || t == set);
        enter();
        const uint8_t h = *take(1);
        const uint64_t n = (h >> 4) == 15 ? read_varint(_p, _end) : h >> 4;
        for (uint64_t i = 0; i < n; ++i) {
            const uint8_t type = h & 15;
            // A boolean element has its own byte, unlike a field.
            f((type == yes || type == no) ? uint8_t(*take(1) == 1 ? yes : no) : type);
        }
        --_depth;
    }
    void skip(uint8_t t) {
        switch (t) {
        case yes:
        case no:
            return;
        case i8:
            take(1);
            return;
        case i16:
        case i32:
        case i64:
            read_varint(_p, _end);
            return;
        case float64:
            take(8);
            return;
        case uuid:
            take(16);
            return;
        case binary:
            string(t);
            return;
        case list:
        case set:
            elements(t, [this] (uint8_t e) { skip(e); });
            return;
        case map: {
            enter();
            const auto n = read_varint(_p, _end);
            if (n) {
                const uint8_t kv = *take(1);
                for (uint64_t i = 0; i < n; ++i) {
                    for (const uint8_t e : {uint8_t(kv >> 4), uint8_t(kv & 15)}) {
                        if (e == yes || e == no) {
                            take(1);
                        } else {
                            skip(e);
                        }
                    }
                }
            }
            --_depth;
            return;
        }
        case structure:
            fields(t, [] (int16_t, uint8_t) { return false; });
            return;
        default:
            expect(false);
        }
    }

private:
    const char* take(uint64_t n) {
        if (uint64_t(_end - _p) < n) {
            throw truncated_error();
        }
        return std::exchange(_p, _p + n);
    }
    void enter() {
        if (++_depth > 32) {
            throw error("the Parquet metadata is nested too deeply");
        }
    }
    static void expect(bool ok) {
        if (!ok) {
            throw error("malformed Parquet metadata");
        }
    }
};

struct schema_element {
    column_info column;
    std::optional<int> physical;
    repetition repeats = repetition::required;
    uint64_t children = 0;
};

} // anonymous namespace

static constexpr auto top = thrift_reader::structure;
static constexpr uint64_t any_size = std::numeric_limits<int64_t>::max();

static time_unit read_unit(thrift_reader& r, uint8_t t) {
    time_unit u = time_unit::ms;
    r.fields(t, [&] (int16_t id, uint8_t) {
        u = id == 1 ? time_unit::ms : id == 2 ? time_unit::us : time_unit::ns;
        return false;
    });
    return u;
}

static void read_logical_type(thrift_reader& r, uint8_t t, column_info& c) {
    r.fields(t, [&] (int16_t id, uint8_t ft) {
        switch (id) {
        case 1: // STRING
        case 4: // ENUM
        case 12: // JSON
            c.logical = logical_type::string;
            return false;
        case 2:
            c.logical = logical_type::map;
            return false;
        case 3:
            c.logical = logical_type::list;
            return false;
        case 5:
            c.logical = logical_type::decimal;
            r.fields(ft, [&] (int16_t id, uint8_t ft) {
                if (id == 1) {
                    c.scale = r.size(ft, 1000);
                    return true;
                }
                return false;
            });
            return true;
        case 6:
            c.logical = logical_type::date;
            return false;
        case 7:
        case 8:
            c.logical = id == 7 ? logical_type::time : logical_type::timestamp;
            r.fields(ft, [&] (int16_t id, uint8_t ft) {
                if (id == 2) {
                    c.unit = read_unit(r, ft);
                    return true;
                }
                return false;
            });
            return true;
        case 10:
            c.logical = logical_type::integer;
            r.fields(ft, [&] (int16_t id, uint8_t ft) {
                if (id == 2) {
                    c.is_unsigned = !r.boolean(ft);
                    return true;
                }
                return false;
            });
            return true;
        case 11: // UNKNOWN: only nulls
        case 13: // BSON
            c.logical = logical_type::none;
            return false;
        case 14:
            c.logical = logical_type::uuid;
            return false;
        default:
            c.logical = logical_type::unsupported;
            return false;
        }
    });
}

static void apply_converted_type(int type, column_info& c) {
    switch (type) {
    case 0: // UTF8
    case 4: // ENUM
    case 19: // JSON
        c.logical = logical_type::string;
        break;
    case 1: // MAP
    case 2: // MAP_KEY_VALUE
        c.logical = logical_type::map;
        break;
    case 3:
        c.logical = logical_type::list;
        break;
    case 5:
        c.logical = logical_type::decimal;
        break;
    case 6:
        c.logical = logical_type::date;
        break;
    case 7:
    case 8:
        c.logical = logical_type::time;
        c.unit = type == 7 ? time_unit::ms : time_unit::us;
        break;
    case 9:
    case 10:
        c.logical = logical_type::timestamp;
        c.unit = type == 9 ? time_unit::ms : time_unit::us;
        break;
    case 11:
    case 12:
    case 13:
    case 14:
        c.logical = logical_type::integer;
        c.is_unsigned = true;
        break;
    case 15:
    case 16:
    case 17:
    case 18:
        c.logical = logical_type::integer;
        break;
    case 20: // BSON
        break;
    default:
        c.logical = logical_type::unsupported;
    }
}

static schema_element read_schema_element(thrift_reader& r, uint8_t t) {
    schema_element e;
    std::optional<int> converted;
    bool has_logical = false;
    r.fields(t, [&] (int16_t id, uint8_t ft) {
        switch (id) {
        case 1: e.physical = r.size(ft, 7); return true;
        case 2: e.column.width = r.size(ft, 1 << 20); return true;
        case 3: e.repeats = repetition(r.size(ft, 2)); return true;
        case 4: e.column.name = r.string(ft); return true;
        case 5: e.children = r.size(ft, 1 << 20); return true;
        case 6: converted = r.size(ft, 1000); return true;
        case 7: e.column.scale = r.size(ft, 1000); return true;
        case 10: read_logical_type(r, ft, e.column); has_logical = true; return true;
        default: return false;
        }
    });
    if (!has_logical && converted) {
        apply_converted_type(*converted, e.column);
    }
    if (e.physical) {
        e.column.type = physical_type(*e.physical);
    }
    return e;
}

static column_chunk read_column_chunk(thrift_reader& r, uint8_t t, uint64_t file_size) {
    column_chunk c;
    bool found = false;
    r.fields(t, [&] (int16_t id, uint8_t ft) {
        if (id == 1) {
            throw error("Parquet files whose columns are in other files are not supported");
        }
        if (id == 8) {
            throw error("encrypted Parquet files are not supported");
        }
        if (id != 3) {
            return false;
        }
        found = true;
        uint64_t data = 0, dictionary = 0;
        r.fields(ft, [&] (int16_t id, uint8_t ft) {
            switch (id) {
            case 4: c.compression = codec(r.size(ft, 100)); return true;
            case 5: c.values = r.size(ft, any_size); return true;
            case 6: c.uncompressed_size = r.size(ft, any_size); return true;
            case 7: c.size = r.size(ft, file_size); return true;
            case 9: data = r.size(ft, file_size); return true;
            case 11: dictionary = r.size(ft, file_size); return true;
            default: return false;
            }
        });
        c.start = dictionary ? std::min(data, dictionary) : data;
        return true;
    });
    if (!found || c.start + c.size > file_size) {
        throw error("malformed Parquet metadata: a column chunk is missing or outside the file");
    }
    return c;
}

namespace {

// Turns the schema, which lists each element before its children, into trees.
struct schema_builder {
    const std::vector<schema_element>& elements;
    size_t next = 1;
    uint32_t leaves = 0;

    schema_node build(unsigned depth, unsigned definition, unsigned repeated) {
        if (next >= elements.size()) {
            throw error("malformed Parquet schema");
        }
        const auto& e = elements[next++];
        // This also keeps the levels in a byte.
        if (depth > 60) {
            throw error("the Parquet schema is nested too deeply");
        }
        schema_node n{e.column};
        n.repeats = e.repeats;
        definition += e.repeats != repetition::required;
        repeated += e.repeats == repetition::repeated;
        n.max_definition = definition;
        n.max_repetition = repeated;
        n.leaf = leaves;
        if (!e.children) {
            if (!e.physical) {
                throw error("malformed Parquet schema: a group has no columns");
            }
            ++leaves;
        }
        for (uint64_t i = 0; i < e.children; ++i) {
            n.children.push_back(build(depth + 1, definition, repeated));
        }
        return n;
    }
};

} // anonymous namespace

file_metadata parse_footer(const char* data, size_t size, uint64_t file_size) {
    thrift_reader r(data, size);
    std::vector<schema_element> schema;
    file_metadata m;
    uint64_t rows = 0;
    r.fields(top, [&] (int16_t id, uint8_t t) {
        switch (id) {
        case 2:
            r.elements(t, [&] (uint8_t t) { schema.push_back(read_schema_element(r, t)); });
            return true;
        case 4:
            r.elements(t, [&] (uint8_t t) {
                row_group g;
                r.fields(t, [&] (int16_t id, uint8_t t) {
                    if (id == 1) {
                        r.elements(t, [&] (uint8_t t) { g.columns.push_back(read_column_chunk(r, t, file_size)); });
                        return true;
                    }
                    if (id == 3) {
                        g.rows = r.size(t, uint64_t(1) << 48);
                        return true;
                    }
                    return false;
                });
                m.groups.push_back(std::move(g));
            });
            return true;
        case 8:
            throw error("encrypted Parquet files are not supported");
        default:
            return false;
        }
    });

    if (schema.empty()) {
        throw error("the Parquet file has no schema");
    }
    schema_builder builder{schema};
    for (uint64_t k = 0; k < schema.front().children; ++k) {
        m.columns.push_back(builder.build(0, 0, 0));
        auto& c = m.columns.back();
        c.nested = !c.children.empty() || c.repeats == repetition::repeated;
    }
    for (auto& g : m.groups) {
        if (g.columns.size() != builder.leaves) {
            throw error("a row group of the Parquet file lacks some columns");
        }
        g.first_row = rows;
        rows += g.rows;
    }
    return m;
}

page_header parse_page_header(const char* data, size_t size) {
    thrift_reader r(data, size);
    page_header h;
    auto enc = [&] (uint8_t t) { return encoding(r.size(t, 100)); };
    r.fields(top, [&] (int16_t id, uint8_t t) {
        switch (id) {
        case 1: {
            const auto type = r.size(t, 1000);
            h.type = type == 0 ? page_header::kind::data : type == 2 ? page_header::kind::dictionary
                    : type == 3 ? page_header::kind::data_v2 : page_header::kind::other;
            return true;
        }
        case 2: h.uncompressed_size = r.size(t, max_page_size); return true;
        case 3: h.size = r.size(t, max_page_size); return true;
        case 4: h.crc = uint32_t(r.integer(t)); return true;
        case 5:
        case 7:
            r.fields(t, [&] (int16_t id, uint8_t t) {
                switch (id) {
                case 1: h.values = r.size(t, std::numeric_limits<int32_t>::max()); return true;
                case 2: h.values_encoding = enc(t); return true;
                case 3:
                    if (t == thrift_reader::yes || t == thrift_reader::no) {
                        return false; // DictionaryPageHeader::is_sorted
                    }
                    h.definition_encoding = enc(t);
                    return true;
                case 4: h.repetition_encoding = enc(t); return true;
                default: return false;
                }
            });
            return true;
        case 8:
            r.fields(t, [&] (int16_t id, uint8_t t) {
                switch (id) {
                case 1: h.values = r.size(t, std::numeric_limits<int32_t>::max()); return true;
                case 3: h.rows = r.size(t, std::numeric_limits<int32_t>::max()); return true;
                case 4: h.values_encoding = enc(t); return true;
                case 5: h.definition_levels_size = r.size(t, max_page_size); return true;
                case 6: h.repetition_levels_size = r.size(t, max_page_size); return true;
                case 7: h.compressed = r.boolean(t); return true;
                default: return false;
                }
            });
            return true;
        default:
            return false;
        }
    });
    if (h.type != page_header::kind::data_v2) {
        h.definition_levels_size = h.repetition_levels_size = 0;
        h.compressed = true;
    }
    const uint64_t levels = uint64_t(h.definition_levels_size) + h.repetition_levels_size;
    if (levels > h.size || levels > h.uncompressed_size) {
        throw error("malformed Parquet page header");
    }
    h.header_size = r.position() - data;
    return h;
}

// How much is copied or decompressed between two calls of a pause_function. Where the
// codec only lets us choose how much it reads, the latter is for what it reads.
static constexpr size_t copy_step = 1 << 20;
static constexpr size_t output_step = 256 << 10;
static constexpr size_t input_step = 16 << 10;

static void copy(char* to, const char* from, size_t n, const pause_function& pause) {
    if (!pause) {
        std::memcpy(to, from, n);
        return;
    }
    while (n) {
        const size_t step = std::min(n, copy_step);
        std::memcpy(to, from, step);
        to += step;
        from += step;
        n -= step;
        pause();
    }
}

// Snappy asks for the input piece by piece.
class pausing_source : public snappy::Source {
    const char* _p;
    size_t _left;
    size_t _piece = 0; // what is left of the current one
    const pause_function& _pause;
public:
    pausing_source(const char* p, size_t n, const pause_function& pause) : _p(p), _left(n), _pause(pause) {}
    size_t Available() const override { return _left; }
    const char* Peek(size_t* n) override {
        if (!_piece && _left) {
            _pause();
            _piece = std::min(_left, input_step);
        }
        *n = _piece;
        return _p;
    }
    void Skip(size_t n) override {
        _p += n;
        _left -= n;
        _piece -= std::min(n, _piece);
    }
};

static bool gunzip(const char* from, size_t n, char* to, size_t expected, const pause_function& pause) {
    z_stream z{};
    if (inflateInit2(&z, 15 + 16) != Z_OK) {
        throw std::bad_alloc();
    }
    struct end { z_stream& z; ~end() { inflateEnd(&z); } } end{z};
    z.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(from));
    z.avail_in = n; // below max_page_size
    size_t done = 0;
    while (true) {
        const size_t room = std::min(expected - done, output_step);
        z.next_out = reinterpret_cast<Bytef*>(to + done);
        z.avail_out = room;
        const int r = inflate(&z, Z_NO_FLUSH);
        const size_t out = room - z.avail_out;
        done += out;
        if (r == Z_STREAM_END) {
            if (!z.avail_in) {
                return done == expected;
            }
            // There may be several members.
            if (inflateReset(&z) != Z_OK) {
                return false;
            }
        } else if (r != Z_OK) {
            // Includes Z_BUF_ERROR: it needs more input or room than there is.
            return false;
        }
        pause();
    }
}

static bool unzstd(const char* from, size_t n, char* to, size_t expected, const pause_function& pause) {
    struct deleter { void operator()(ZSTD_DCtx* d) const { ZSTD_freeDCtx(d); } };
    // Not shared, as others may decompress during a pause.
    std::unique_ptr<ZSTD_DCtx, deleter> d(ZSTD_createDCtx());
    // Without it, zstd would allocate a buffer as large as the window.
    if (!d || ZSTD_isError(ZSTD_DCtx_setParameter(d.get(), ZSTD_d_stableOutBuffer, 1))) {
        throw std::bad_alloc();
    }
    // What fits in `to` needs no more than that of the window.
    if (ZSTD_isError(ZSTD_DCtx_setParameter(d.get(), ZSTD_d_windowLogMax, ZSTD_WINDOWLOG_MAX))) {
        return false;
    }
    // A few bytes may stand for a lot of output. And if zstd sees a whole frame, it
    // decompresses it at once.
    const size_t step = std::clamp<uint64_t>(uint64_t(n) * output_step / expected, 16, input_step);
    ZSTD_outBuffer out{to, expected, 0};
    size_t left = 1;
    for (size_t at = 0; at < n;) {
        ZSTD_inBuffer in{from + at, std::min(n - at, step), 0};
        while (in.pos < in.size) {
            const size_t in_before = in.pos, out_before = out.pos;
            left = ZSTD_decompressStream(d.get(), &out, &in);
            if (ZSTD_isError(left) || (in.pos == in_before && out.pos == out_before)) {
                return false;
            }
            pause();
        }
        at += in.size;
    }
    // What was decompressed may still be in its buffers.
    while (left) {
        ZSTD_inBuffer in{from + n, 0, 0};
        const size_t before = out.pos;
        left = ZSTD_decompressStream(d.get(), &out, &in);
        if (ZSTD_isError(left) || (left && out.pos == before)) {
            return false;
        }
        pause();
    }
    return out.pos == expected;
}

// LZ4_decompress_safe() can't stop in the middle of a block, and the pages of some
// writers are one block.
static bool unlz4(const char* from, size_t n, char* to, size_t expected, const pause_function& pause) {
    if (expected <= output_step) {
        const bool ok = LZ4_decompress_safe(from, to, n, expected) == int(expected);
        pause();
        return ok;
    }
    const char* p = from;
    const char* const end = from + n;
    char* out = to;
    char* const out_end = to + expected;
    char* next_pause = to + output_step;
    auto length = [&] (size_t& l) {
        if (l != 15) {
            return true;
        }
        uint8_t b;
        do {
            if (p == end) {
                return false;
            }
            b = *p++;
            l += b;
        } while (b == 255);
        return true;
    };
    while (p != end) {
        const uint8_t token = *p++;
        size_t literals = token >> 4;
        if (!length(literals) || literals > size_t(end - p) || literals > size_t(out_end - out)) {
            return false;
        }
        if (literals <= 16 && end - p >= 16 && out_end - out >= 16) {
            std::memcpy(out, p, 16);
        } else {
            copy(out, p, literals, literals > output_step ? pause : pause_function());
        }
        p += literals;
        out += literals;
        if (p == end) {
            // The last sequence has no match.
            return out == out_end;
        }
        if (end - p < 2) {
            return false;
        }
        const size_t offset = load<uint16_t>(p);
        p += 2;
        size_t size = token & 15;
        if (!length(size)) {
            return false;
        }
        size += 4;
        if (!offset || offset > size_t(out - to) || size > size_t(out_end - out)) {
            return false;
        }
        if (offset >= 16 && size <= 32 && out_end - out >= 32) {
            std::memcpy(out, out - offset, 16);
            std::memcpy(out + 16, out - offset + 16, 16);
            out += size;
        } else {
            // The match may overlap what it produces, which repeats its first bytes.
            // Each round doubles what can be copied at once.
            const char* const match = out - offset;
            while (size) {
                const size_t step = std::min({size, size_t(out - match), output_step});
                std::memcpy(out, match, step);
                out += step;
                size -= step;
                if (out >= next_pause) {
                    pause();
                    next_pause = out + output_step;
                }
            }
        }
        if (out >= next_pause) {
            pause();
            next_pause = out + output_step;
        }
    }
    return false;
}

static bool decompress(codec c, const char* from, size_t n, char* to, size_t expected, const pause_function& pause) {
    auto lz4 = [&pause] (const char* from, size_t n, char* to, size_t expected) {
        return pause ? unlz4(from, n, to, expected, pause) : LZ4_decompress_safe(from, to, n, expected) == int(expected);
    };
    switch (c) {
    case codec::none:
        if (n != expected) {
            return false;
        }
        copy(to, from, n, pause);
        return true;
    case codec::snappy: {
        size_t len;
        if (pause) {
            pausing_source source(from, n, pause);
            return snappy_uncompressed_length(from, n, &len) == SNAPPY_OK && len == expected && snappy::RawUncompress(&source, to);
        }
        return snappy_uncompressed_length(from, n, &len) == SNAPPY_OK && len == expected
                && snappy_uncompress(from, n, to, &len) == SNAPPY_OK && len == expected;
    }
    case codec::gzip: {
        if (pause) {
            return gunzip(from, n, to, expected, pause);
        }
        struct deleter { void operator()(libdeflate_decompressor* d) const { libdeflate_free_decompressor(d); } };
        static thread_local std::unique_ptr<libdeflate_decompressor, deleter> d(libdeflate_alloc_decompressor());
        // There may be several members.
        size_t done = 0;
        while (n) {
            size_t in, out;
            if (libdeflate_gzip_decompress_ex(d.get(), from, n, to + done, expected - done, &in, &out) != LIBDEFLATE_SUCCESS) {
                return false;
            }
            from += in;
            n -= in;
            done += out;
        }
        return done == expected;
    }
    case codec::zstd: {
        if (pause) {
            return unzstd(from, n, to, expected, pause);
        }
        struct deleter { void operator()(ZSTD_DCtx* d) const { ZSTD_freeDCtx(d); } };
        static thread_local std::unique_ptr<ZSTD_DCtx, deleter> d(ZSTD_createDCtx());
        return ZSTD_decompressDCtx(d.get(), to, expected, from, n) == expected;
    }
    case codec::lz4: {
        // Hadoop puts blocks behind big-endian sizes. Other writers use a bare block.
        size_t in = 0, out = 0;
        bool ok = true;
        while (in < n) {
            if (n - in < 8) {
                ok = false;
                break;
            }
            const uint32_t raw = __builtin_bswap32(load<uint32_t>(from + in)), packed = __builtin_bswap32(load<uint32_t>(from + in + 4));
            in += 8;
            if (packed > n - in || raw > expected - out || !lz4(from + in, packed, to + out, raw)) {
                ok = false;
                break;
            }
            in += packed;
            out += raw;
        }
        if (ok && out == expected) {
            return true;
        }
        [[fallthrough]];
    }
    case codec::lz4_raw:
        return lz4(from, n, to, expected);
    default:
        throw error(c == codec::brotli ? "Brotli-compressed Parquet files are not supported" : "unsupported Parquet compression codec");
    }
}

void decompress_page(const page_header& h, codec c, const char* from, char* to, const pause_function& pause) {
    if (h.crc) {
        uint32_t crc = 0;
        for (size_t at = 0; at < h.size;) {
            const size_t step = pause ? std::min<size_t>(h.size - at, copy_step) : h.size;
            crc = libdeflate_crc32(crc, from + at, step);
            at += step;
            if (pause) {
                pause();
            }
        }
        if (crc != *h.crc) {
            throw error("a page of the Parquet file has a wrong checksum");
        }
    }
    // The levels of a version 2 page are never compressed.
    const size_t levels = h.definition_levels_size + h.repetition_levels_size;
    if (levels) {
        copy(to, from, levels, pause);
    }
    const size_t expected = h.uncompressed_size - levels;
    if (!expected) {
        return;
    }
    if (!decompress(h.compressed ? c : codec::none, from + levels, h.size - levels, to + levels, expected, pause)) {
        throw error("a page of the Parquet file can't be decompressed");
    }
}

column_decoder::rle_reader::rle_reader(const char* p, const char* end, unsigned width)
    : _p(p)
    , _end(end)
    , _width(width)
{
    if (width > 32) {
        throw error("malformed Parquet page: bit width over 32");
    }
}

void column_decoder::rle_reader::next_run() {
    const uint64_t h = read_varint(_p, _end);
    _literal = h & 1;
    if (_literal) {
        if ((h >> 1) > (uint64_t(1) << 32)) {
            throw error("malformed Parquet page: run too long");
        }
        _left = (h >> 1) * 8;
        // The last group may be cut short.
        const uint64_t n = std::min<uint64_t>((h >> 1) * _width, _end - _p);
        _bits = _p;
        _bits_end = _p += n;
        _bit = 0;
    } else {
        _left = h >> 1;
        const unsigned n = (_width + 7) / 8;
        if (unsigned(std::min<ptrdiff_t>(_end - _p, 4)) < n) {
            throw truncated_error();
        }
        _value = uint32_t(load64(_p, _p + n) & ((uint64_t(1) << _width) - 1));
        _p += n;
    }
}

void column_decoder::rle_reader::read(uint32_t* out, size_t n) {
    while (n) {
        if (!_left) {
            next_run();
            continue;
        }
        const size_t k = std::min<uint64_t>(n, _left);
        if (_literal) {
            if (_bit + k * _width > uint64_t(_bits_end - _bits) * 8) {
                throw truncated_error();
            }
            const uint64_t mask = (uint64_t(1) << _width) - 1;
            for (size_t i = 0; i < k; ++i, _bit += _width) {
                out[i] = uint32_t((load64(_bits + _bit / 8, _bits_end) >> (_bit % 8)) & mask);
            }
        } else {
            std::fill_n(out, k, _value);
        }
        out += k;
        n -= k;
        _left -= k;
    }
}

column_decoder::delta_reader::delta_reader(const char* p, const char* end, uint64_t max_values)
    : _p(p)
    , _end(end)
{
    const uint64_t block = read_varint(_p, _end);
    _minis = read_varint(_p, _end);
    _left = read_varint(_p, _end);
    _last = unzigzag(read_varint(_p, _end));
    if (!_minis || _minis > 4096 || block > (1 << 24) || block % _minis || (block / _minis) % 8 || !block || _left > max_values) {
        throw error("malformed Parquet page: bad delta header");
    }
    _per_mini = block / _minis;
    _mini = _minis;
}

void column_decoder::delta_reader::read(int64_t* out, size_t n) {
    if (n > _left) {
        throw truncated_error();
    }
    if (n && _first) {
        _first = false;
        *out++ = int64_t(_last);
        --n;
        --_left;
    }
    while (n) {
        if (!_mini_left) {
            if (_mini == _minis) {
                _min_delta = unzigzag(read_varint(_p, _end));
                if (uint64_t(_end - _p) < _minis) {
                    throw truncated_error();
                }
                _widths = _p;
                _p += _minis;
                _mini = 0;
            }
            _width = uint8_t(_widths[_mini++]);
            _mini_left = _per_mini;
            const uint64_t needed = (std::min(_per_mini, _left) * _width + 7) / 8;
            if (_width > 64 || needed > uint64_t(_end - _p)) {
                throw truncated_error();
            }
            _bits = _p;
            _bit = 0;
            _p += std::min<uint64_t>(_per_mini * _width / 8, _end - _p);
        }
        const size_t k = std::min<uint64_t>(n, _mini_left);
        const uint64_t mask = _width == 64 ? ~uint64_t(0) : (uint64_t(1) << _width) - 1;
        for (size_t i = 0; i < k; ++i, _bit += _width) {
            const unsigned shift = _bit % 8;
            const char* at = _bits + _bit / 8;
            uint64_t v = load64(at, _end) >> shift;
            if (shift + _width > 64) {
                v |= load64(at + 8, _end) << (64 - shift);
            }
            _last += _min_delta + (v & mask);
            out[i] = int64_t(_last);
        }
        out += k;
        n -= k;
        _mini_left -= k;
        _left -= k;
    }
}

static std::string describe(const column_info& c) {
    static constexpr const char* types[] = {"BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"};
    static constexpr const char* logical[] = {"", " (string)", " (decimal)", " (date)", " (time)", " (timestamp)", " (integer)", " (UUID)", " (list)", " (map)", " (unsupported annotation)"};
    if (c.nested) {
        return "nested";
    }
    return std::string(types[int(c.type)]) + logical[int(c.logical)];
}

column_decoder::column_decoder(column_info column, target to, text_parser parse_text)
    : _column(std::move(column))
    , _target(to)
    , _parse_text(std::move(parse_text))
{
    using p = physical_type;
    using l = logical_type;
    using c = conversion;
    const auto type = _column.type;
    const auto logical = _column.logical;
    auto unsupported = [&] {
        return error("column " + _column.name + " has the Parquet type " + describe(_column) + ", which can't be loaded into the type of the table's column");
    };
    if (type == p::fixed && !_column.width) {
        throw error("malformed Parquet schema: a fixed-size column has no size");
    }
    auto range = [&] <typename T> (T) {
        _min = std::numeric_limits<T>::min();
        _max = std::numeric_limits<T>::max();
        _out_width = sizeof(T);
        return c::integer;
    };
    const bool integer = (type == p::int32 || type == p::int64) && (logical == l::none || logical == l::integer);
    const bool number = integer || (logical == l::decimal && type != p::boolean && type != p::int96 && type != p::float32 && type != p::float64);
    const bool whole = integer || (number && _column.scale == 0);
    const bool bytes = type == p::byte_array || type == p::fixed;
    const bool text = type == p::byte_array && (logical == l::string || logical == l::none);

    std::optional<conversion> found;
    if (logical == l::unsupported || to == target::unsupported || _column.nested) {
        throw unsupported();
    }
    switch (to) {
    case target::tinyint: if (whole) { found = range(int8_t()); } break;
    case target::smallint: if (whole) { found = range(int16_t()); } break;
    case target::int32: if (whole) { found = range(int32_t()); } break;
    case target::bigint: if (whole) { found = range(int64_t()); } break;
    case target::varint: if (whole) { found = c::integer_to_varint; } break;
    case target::decimal: if (number) { found = c::decimal; } break;
    case target::float32:
        found = type == p::float32 ? std::optional(c::float32) : type == p::float64 ? std::optional(c::float64_to_float32)
                : number ? std::optional(c::integer_to_float32) : std::nullopt;
        break;
    case target::float64:
        found = type == p::float32 ? std::optional(c::float32_to_float64) : type == p::float64 ? std::optional(c::float64)
                : number ? std::optional(c::integer_to_float64) : std::nullopt;
        break;
    case target::boolean: if (type == p::boolean) { found = c::boolean; } break;
    case target::text: if (text) { found = c::utf8; } break;
    case target::ascii: if (text) { found = c::ascii; } break;
    case target::blob: if (bytes && (logical == l::none || logical == l::string || logical == l::uuid)) { found = c::raw; } break;
    case target::uuid:
    case target::timeuuid:
        if (type == p::fixed && _column.width == 16 && (logical == l::uuid || logical == l::none)) {
            found = to == target::uuid ? c::uuid : c::timeuuid;
        }
        break;
    case target::timestamp:
        if (type == p::int64 && (logical == l::timestamp || logical == l::none)) {
            found = c::timestamp;
        } else if (type == p::int96) {
            found = c::int96_to_timestamp;
        } else if (type == p::int32 && logical == l::date) {
            found = c::date_to_timestamp;
        }
        break;
    case target::date: if (type == p::int32 && logical == l::date) { found = c::date; } break;
    case target::time: if ((type == p::int32 || type == p::int64) && logical == l::time) { found = c::time; } break;
    case target::from_text:
    case target::unsupported:
        break;
    }
    if (logical == l::decimal && found && *found != c::decimal) {
        // Any numeric target, through convert_decimal().
        found = c::decimal;
    }
    if (!found && text) {
        found = c::parse;
    }
    if (!found) {
        throw unsupported();
    }
    _conversion = *found;
}

bool column_decoder::is_integer() const {
    return _column.type != physical_type::byte_array && _column.type != physical_type::fixed && _column.type != physical_type::int96;
}

unsigned column_decoder::value_width() const {
    switch (_column.type) {
    case physical_type::int32:
    case physical_type::float32:
        return 4;
    case physical_type::int64:
    case physical_type::float64:
        return 8;
    case physical_type::int96:
        return 12;
    case physical_type::fixed:
        return _column.width;
    default:
        return 0;
    }
}

// Values that are decoded between two calls of a pause_function.
static constexpr size_t value_step = 16 << 10;

void column_decoder::set_dictionary(const page_header& h, const char* data, const pause_function& pause) {
    if (h.values_encoding != encoding::plain && h.values_encoding != encoding::plain_dictionary) {
        throw error("unsupported encoding of a Parquet dictionary page");
    }
    if (h.values > h.uncompressed_size && h.values > 8ull * h.uncompressed_size) {
        throw truncated_error();
    }
    _p = data;
    _end = data + h.uncompressed_size;
    _position = 0;
    _dictionary_arenas.clear();
    _dictionary.resize(h.values);
    for (size_t at = 0; at < h.values;) {
        const size_t n = std::min<size_t>(h.values - at, value_step);
        const std::span<cell> cells(_dictionary.data() + at, n);
        auto& arena = _dictionary_arenas.emplace_back();
        decode_plain(n);
        if (is_integer()) {
            convert(n, cells.data(), arena);
        } else {
            // These may point into the page.
            convert(n, cells.data(), _arena);
            size_t total = 0;
            for (const auto& c : cells) {
                total += std::max(c.size, 0);
            }
            arena.resize(total);
            char* to = arena.data();
            for (auto& c : cells) {
                if (c.size > 0) {
                    std::memcpy(to, c.data, c.size);
                    c.data = to;
                    to += c.size;
                }
            }
        }
        at += n;
        if (pause) {
            pause();
        }
    }
    _remaining = 0;
}

void column_decoder::start_page(const page_header& h, const char* data, const pause_function& pause) {
    const char* p = data;
    const char* const end = data + h.uncompressed_size;
    const auto width = [] (uint8_t max) { return unsigned(std::bit_width(max)); };
    _repetition = {};
    _definition = {};
    if (h.type == page_header::kind::data_v2) {
        _repetition = rle_reader(p, p + h.repetition_levels_size, width(_column.max_repetition));
        p += h.repetition_levels_size;
        _definition = rle_reader(p, p + h.definition_levels_size, width(_column.max_definition));
        p += h.definition_levels_size;
    } else {
        auto levels = [&] (uint8_t max, encoding e, rle_reader& to) {
            if (!max) {
                return;
            }
            if (e != encoding::rle) {
                throw error("unsupported encoding of Parquet levels");
            }
            if (end - p < 4 || load<uint32_t>(p) > uint64_t(end - p - 4)) {
                throw truncated_error();
            }
            const uint32_t n = load<uint32_t>(p);
            p += 4;
            to = rle_reader(p, p + n, width(max));
            p += n;
        };
        levels(_column.max_repetition, h.repetition_encoding, _repetition);
        levels(_column.max_definition, h.definition_encoding, _definition);
    }
    _values_to_skip = 0;
    _encoding = h.values_encoding == encoding::plain_dictionary ? encoding::rle_dictionary : h.values_encoding;
    _p = p;
    _end = end;
    _position = 0;
    _remaining = h.values;

    auto lengths = [&] (std::vector<int64_t>& to) {
        delta_reader d(_p, _end, h.values);
        to.resize(d.left());
        for (size_t at = 0; at < to.size();) {
            const size_t n = std::min<size_t>(to.size() - at, value_step);
            d.read(to.data() + at, n);
            at += n;
            if (pause) {
                pause();
            }
        }
        _p = d.position();
    };
    // Nothing may refer to the previous page.
    _indexes = {};
    _deltas = {};
    _lengths.clear();
    _stream = 0;
    if (_p == _end) {
        return; // only nulls
    }
    switch (_encoding) {
    case encoding::plain:
        break;
    case encoding::rle_dictionary:
        _indexes = rle_reader(_p + 1, _end, uint8_t(*_p));
        break;
    case encoding::rle:
        if (_column.type != physical_type::boolean) {
            throw error("unsupported Parquet encoding: RLE for a type other than BOOLEAN");
        }
        if (_end - _p < 4 || load<uint32_t>(_p) > uint64_t(_end - _p - 4)) {
            throw truncated_error();
        }
        _indexes = rle_reader(_p + 4, _p + 4 + load<uint32_t>(_p), 1);
        break;
    case encoding::delta_binary_packed:
        if (_column.type != physical_type::int32 && _column.type != physical_type::int64) {
            throw error("unsupported Parquet encoding: DELTA_BINARY_PACKED for a type other than INT32 and INT64");
        }
        _deltas = delta_reader(_p, _end, h.values);
        break;
    case encoding::delta_byte_array:
    case encoding::delta_length_byte_array:
        if (is_integer() || _column.type == physical_type::int96) {
            throw error("unsupported Parquet encoding: delta strings for a numeric type");
        }
        _prefixes.clear();
        if (_encoding == encoding::delta_byte_array) {
            lengths(_prefixes);
            _previous.clear();
        }
        lengths(_lengths);
        if (_encoding == encoding::delta_byte_array && _lengths.size() != _prefixes.size()) {
            throw error("malformed Parquet page: prefixes and suffixes differ in number");
        }
        break;
    case encoding::byte_stream_split:
        if (!value_width() || (_end - _p) % value_width()) {
            throw error("malformed Parquet page: bad split streams");
        }
        _stream = (_end - _p) / value_width();
        break;
    default:
        throw error("unsupported Parquet encoding");
    }
}

// Reads `n` values to _ints or _strings.
void column_decoder::decode_plain(size_t n) {
    if (!n) {
        return;
    }
    const size_t available = _end - _p;
    if (_column.type == physical_type::byte_array) {
        _strings.resize(n);
        for (auto& s : _strings) {
            if (_end - _p < 4) {
                throw truncated_error();
            }
            const uint32_t size = load<uint32_t>(_p);
            _p += 4;
            if (size > uint64_t(_end - _p)) {
                throw truncated_error();
            }
            s = {_p, int32_t(size)};
            _p += size;
        }
        return;
    }
    if (_column.type == physical_type::boolean) {
        if (_position + n > uint64_t(available) * 8) {
            throw truncated_error();
        }
        _ints.resize(n);
        for (size_t i = 0; i < n; ++i, ++_position) {
            _ints[i] = (uint8_t(_p[_position / 8]) >> (_position % 8)) & 1;
        }
        return;
    }
    const size_t width = value_width();
    if (n > available / width) {
        throw truncated_error();
    }
    if (!is_integer()) {
        _strings.resize(n);
        for (size_t i = 0; i < n; ++i) {
            _strings[i] = {_p + i * width, int32_t(width)};
        }
    } else {
        _ints.resize(n);
        if (width == 8) {
            std::memcpy(_ints.data(), _p, n * 8);
        } else {
            for (size_t i = 0; i < n; ++i) {
                _ints[i] = load<int32_t>(_p + i * 4);
            }
        }
    }
    _p += n * width;
}

void column_decoder::decode(size_t n) {
    switch (_encoding) {
    case encoding::plain:
        decode_plain(n);
        return;
    case encoding::rle:
        _scratch.resize(n);
        _indexes.read(_scratch.data(), n);
        _ints.assign(_scratch.begin(), _scratch.end());
        return;
    case encoding::delta_binary_packed:
        _ints.resize(n);
        _deltas.read(_ints.data(), n);
        if (_column.type == physical_type::int32) {
            for (auto& v : _ints) {
                v = int32_t(v);
            }
        }
        return;
    case encoding::delta_length_byte_array:
    case encoding::delta_byte_array: {
        if (n > _lengths.size() - _position) {
            throw truncated_error();
        }
        const bool prefixed = _encoding == encoding::delta_byte_array;
        _strings.resize(n);
        if (prefixed) {
            uint64_t total = 0;
            for (size_t i = 0; i < n; ++i) {
                const auto a = _prefixes[_position + i], b = _lengths[_position + i];
                if (a < 0 || b < 0 || a > max_page_size || b > max_page_size || (total += a + b) > max_batch_bytes) {
                    throw error("malformed Parquet page: bad string length");
                }
            }
            _string_arena.resize(total);
        }
        const char* last = _previous.data();
        uint64_t last_size = _previous.size();
        char* to = _string_arena.data();
        for (size_t i = 0; i < n; ++i, ++_position) {
            const auto size = _lengths[_position];
            if (size < 0 || size > _end - _p) {
                throw truncated_error();
            }
            const char* s = _p;
            uint64_t full = size;
            if (prefixed) {
                const uint64_t prefix = _prefixes[_position];
                if (prefix > last_size) {
                    throw error("malformed Parquet page: prefix longer than the previous value");
                }
                if (prefix) {
                    std::memcpy(to, last, prefix);
                }
                if (size) {
                    std::memcpy(to + prefix, _p, size);
                }
                full += prefix;
                last = s = to;
                last_size = full;
                to += full;
            }
            if (_column.type == physical_type::fixed && full != uint64_t(_column.width)) {
                throw error("malformed Parquet page: bad size of a fixed-size value");
            }
            _strings[i] = {s, int32_t(full)};
            _p += size;
        }
        if (prefixed) {
            _previous = std::string(last, last_size);
        }
        return;
    }
    case encoding::byte_stream_split: {
        if (n > _stream - _position) {
            throw truncated_error();
        }
        const unsigned width = value_width();
        if (is_integer()) {
            _ints.resize(n);
            for (size_t i = 0; i < n; ++i) {
                uint64_t v = 0;
                for (unsigned b = 0; b < width; ++b) {
                    v |= uint64_t(uint8_t(_p[b * _stream + _position + i])) << (8 * b);
                }
                _ints[i] = width == 4 ? int64_t(int32_t(v)) : int64_t(v);
            }
        } else {
            _strings.resize(n);
            _string_arena.resize(n * width);
            for (size_t i = 0; i < n; ++i) {
                char* to = _string_arena.data() + i * width;
                for (unsigned b = 0; b < width; ++b) {
                    to[b] = _p[b * _stream + _position + i];
                }
                _strings[i] = {to, int32_t(width)};
            }
        }
        _position += n;
        return;
    }
    default:
        throw error("unsupported Parquet encoding");
    }
}

template <typename T>
static void put(char* to, T v) {
    using u = std::make_unsigned_t<T>;
    u x = u(v);
    if constexpr (sizeof(T) == 8) {
        x = __builtin_bswap64(x);
    } else if constexpr (sizeof(T) == 4) {
        x = __builtin_bswap32(x);
    } else if constexpr (sizeof(T) == 2) {
        x = __builtin_bswap16(x);
    }
    std::memcpy(to, &x, sizeof(x));
}

// Whether the first byte of a big-endian two's complement number only repeats
// the sign. Whether char is signed depends on the platform.
static bool redundant_sign(const char* p) {
    return (p[0] == 0 && int8_t(p[1]) >= 0) || (uint8_t(p[0]) == 0xff && int8_t(p[1]) < 0);
}

// The shortest big-endian two's complement form, as varint uses.
static unsigned put_varint(char* to, int64_t v) {
    char b[8];
    put(b, v);
    unsigned skip = 0;
    while (skip < 7 && redundant_sign(b + skip)) {
        ++skip;
    }
    std::memcpy(to, b + skip, 8 - skip);
    return 8 - skip;
}

static int64_t floor_div(int64_t a, int64_t b) {
    return a / b - (a % b < 0);
}

static double scaled(__int128 v, int32_t scale) {
    static constexpr double powers[] = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
    const __int128 exact = int64_t(1) << 53;
    if (v >= -exact && v <= exact && scale <= 22) {
        return double(int64_t(v)) / powers[scale];
    }
    char b[64];
    char* p = b + 48;
    char* const digits_end = p;
    unsigned __int128 u = v < 0 ? -static_cast<unsigned __int128>(v) : static_cast<unsigned __int128>(v);
    do {
        *--p = char('0' + unsigned(u % 10));
        u /= 10;
    } while (u);
    if (v < 0) {
        *--p = '-';
    }
    *digits_end = 'e';
    const auto end = std::to_chars(digits_end + 1, b + sizeof(b), -scale).ptr;
    double d = 0;
    std::from_chars(p, end, d);
    return d;
}

bool column_decoder::convert_decimal(size_t i, char*& out) const {
    char b[8];
    const char* p = b;
    size_t n;
    if (is_integer()) {
        n = put_varint(b, _ints[i]);
    } else {
        p = _strings[i].data;
        n = _strings[i].size;
        if (!n) {
            return false;
        }
        while (n > 1 && redundant_sign(p)) {
            ++p;
            --n;
        }
    }
    if (_target == target::decimal || _target == target::varint) {
        if (_target == target::decimal) {
            put(out, _column.scale);
            out += 4;
        }
        std::memcpy(out, p, n);
        out += n;
        return true;
    }
    if (n > 16) {
        return false;
    }
    unsigned __int128 u = int8_t(p[0]) < 0 ? ~static_cast<unsigned __int128>(0) : 0;
    for (size_t k = 0; k < n; ++k) {
        u = (u << 8) | uint8_t(p[k]);
    }
    const auto v = static_cast<__int128>(u);
    if (_target == target::float64) {
        put(out, std::bit_cast<uint64_t>(scaled(v, _column.scale)));
        out += 8;
        return true;
    }
    if (_target == target::float32) {
        put(out, std::bit_cast<uint32_t>(float(scaled(v, _column.scale))));
        out += 4;
        return true;
    }
    if (v < _min || v > _max) {
        return false;
    }
    put(b, int64_t(v));
    std::memcpy(out, b + 8 - _out_width, _out_width);
    out += _out_width;
    return true;
}

// Converts _ints or _strings.
void column_decoder::convert(size_t n, cell* out, std::vector<char>& arena) {
    using c = conversion;
    const bool u32 = _column.is_unsigned && _column.type == physical_type::int32;
    const bool u64 = _column.is_unsigned && _column.type == physical_type::int64;

    // Values of `width` bytes. f(value, to) returns whether the value is valid.
    auto each = [&] (unsigned width, auto&& f) {
        arena.resize(n * width);
        char* to = arena.data();
        for (size_t i = 0; i < n; ++i, to += width) {
            out[i] = {to, f(_ints[i], to) ? int32_t(width) : cell::invalid};
        }
    };
    auto integers = [&] <typename T> (T) {
        each(sizeof(T), [&] (int64_t v, char* to) {
            if (u32) {
                v = uint32_t(v);
            }
            put(to, T(v));
            return v >= _min && v <= _max && !(u64 && v < 0);
        });
    };
    // Values that take at most bound(i) bytes.
    auto variable = [&] (auto&& bound, auto&& f) {
        size_t total = 0;
        for (size_t i = 0; i < n; ++i) {
            total += bound(i);
        }
        arena.resize(total);
        char* to = arena.data();
        for (size_t i = 0; i < n; ++i) {
            char* p = to;
            const bool ok = f(i, p);
            out[i] = {to, ok ? int32_t(p - to) : cell::invalid};
            to += bound(i);
        }
    };
    auto in_place = [&] (auto&& valid) {
        for (size_t i = 0; i < n; ++i) {
            out[i] = _strings[i];
            if (!valid(_strings[i])) {
                out[i].size = cell::invalid;
            }
        }
    };
    auto unsigned_value = [&] (int64_t v) { return u32 ? int64_t(uint32_t(v)) : v; };

    switch (_conversion) {
    case c::integer:
        switch (_out_width) {
        case 1: integers(int8_t()); break;
        case 2: integers(int16_t()); break;
        case 4: integers(int32_t()); break;
        default: integers(int64_t()); break;
        }
        break;
    case c::integer_to_float32:
        each(4, [&] (int64_t v, char* to) {
            put(to, std::bit_cast<uint32_t>(u64 ? float(uint64_t(v)) : float(unsigned_value(v))));
            return true;
        });
        break;
    case c::integer_to_float64:
        each(8, [&] (int64_t v, char* to) {
            put(to, std::bit_cast<uint64_t>(u64 ? double(uint64_t(v)) : double(unsigned_value(v))));
            return true;
        });
        break;
    case c::integer_to_varint:
        variable([] (size_t) { return 9; }, [&] (size_t i, char*& p) {
            const int64_t v = unsigned_value(_ints[i]);
            if (u64 && v < 0) {
                *p = 0;
                put(p + 1, v);
                p += 9;
            } else {
                p += put_varint(p, v);
            }
            return true;
        });
        break;
    case c::boolean:
        each(1, [] (int64_t v, char* to) { *to = char(v); return true; });
        break;
    case c::float32:
        each(4, [] (int64_t v, char* to) { put(to, int32_t(v)); return true; });
        break;
    case c::float64:
        each(8, [] (int64_t v, char* to) { put(to, v); return true; });
        break;
    case c::float32_to_float64:
        each(8, [] (int64_t v, char* to) { put(to, std::bit_cast<uint64_t>(double(std::bit_cast<float>(int32_t(v))))); return true; });
        break;
    case c::float64_to_float32:
        each(4, [] (int64_t v, char* to) { put(to, std::bit_cast<uint32_t>(float(std::bit_cast<double>(v)))); return true; });
        break;
    case c::timestamp: {
        const int64_t per_ms = _column.unit == time_unit::ms ? 1 : _column.unit == time_unit::us ? 1000 : 1000000;
        each(8, [&] (int64_t v, char* to) { put(to, per_ms == 1 ? v : floor_div(v, per_ms)); return true; });
        break;
    }
    case c::date:
        each(4, [] (int64_t v, char* to) { put(to, uint32_t(v) + (uint32_t(1) << 31)); return true; });
        break;
    case c::date_to_timestamp:
        each(8, [] (int64_t v, char* to) { put(to, v * 86400000); return true; });
        break;
    case c::time: {
        const int64_t ns = _column.unit == time_unit::ms ? 1000000 : _column.unit == time_unit::us ? 1000 : 1;
        constexpr int64_t day = int64_t(86400) * 1000000000;
        each(8, [&] (int64_t v, char* to) {
            const bool ok = v >= 0 && v < day / ns;
            put(to, ok ? v * ns : 0);
            return ok;
        });
        break;
    }
    case c::decimal:
        variable([&] (size_t i) { return 12 + (is_integer() ? 0 : size_t(_strings[i].size)); }, [&] (size_t i, char*& p) { return convert_decimal(i, p); });
        break;
    case c::int96_to_timestamp:
        variable([] (size_t) { return 8; }, [&] (size_t i, char*& p) {
            // Nanoseconds of the day, then the Julian day.
            const int64_t ns = load<int64_t>(_strings[i].data);
            const int64_t day = int64_t(load<uint32_t>(_strings[i].data + 8)) - 2440588;
            put(p, day * 86400000 + floor_div(ns, 1000000));
            p += 8;
            return true;
        });
        break;
    case c::raw:
    case c::uuid:
        in_place([] (const cell&) { return true; });
        break;
    case c::timeuuid:
        in_place([] (const cell& s) { return (uint8_t(s.data[6]) >> 4) == 1; });
        break;
    case c::utf8:
        in_place([] (const cell& s) { return utils::utf8::validate(reinterpret_cast<const uint8_t*>(s.data), s.size); });
        break;
    case c::ascii:
        in_place([] (const cell& s) { return std::all_of(s.data, s.data + s.size, [] (char ch) { return uint8_t(ch) < 0x80; }); });
        break;
    case c::parse:
        variable([&] (size_t i) { return std::max<size_t>(_strings[i].size, 16); }, [&] (size_t i, char*& p) {
            return _parse_text(std::string_view(_strings[i].data, _strings[i].size), p);
        });
        break;
    }
}

// With a null `out`, moves past the values.
void column_decoder::decode_values(size_t n, cell* out) {
    if (!n) {
        return;
    }
    if (_encoding != encoding::rle_dictionary) {
        decode(n);
        if (out) {
            convert(n, out, _arena);
        }
        return;
    }
    _scratch.resize(n);
    _indexes.read(_scratch.data(), n);
    if (!out) {
        return;
    }
    const size_t size = _dictionary.size();
    for (size_t i = 0; i < n; ++i) {
        if (_scratch[i] >= size) {
            throw error("malformed Parquet page: index outside the dictionary");
        }
        out[i] = _dictionary[_scratch[i]];
    }
}

void column_decoder::read(uint32_t rows, cell* out) {
    if (rows > _remaining) {
        throw truncated_error();
    }
    _remaining -= rows;
    size_t values = rows;
    if (_column.max_definition) {
        _present.resize(rows);
        _definition.read(_present.data(), rows);
        values = 0;
        for (auto& p : _present) {
            p = p == _column.max_definition;
            values += p;
        }
    }
    decode_values(values, out);
    if (out && values < rows) {
        // Spread the values over the rows that have one.
        for (size_t i = rows; i-- > 0;) {
            out[i] = _present[i] ? out[--values] : cell{nullptr, cell::null};
        }
    }
}

uint32_t column_decoder::read_levels(uint32_t n, uint8_t* repetition, uint8_t* definition) {
    if (n > _remaining) {
        throw truncated_error();
    }
    _remaining -= n;
    _present.resize(n);
    auto read = [&] (rle_reader& from, uint8_t max, uint8_t* to) {
        if (!max) {
            std::fill_n(to, n, 0);
            return;
        }
        from.read(_present.data(), n);
        uint32_t largest = 0;
        for (uint32_t i = 0; i < n; ++i) {
            largest = std::max(largest, _present[i]);
            to[i] = uint8_t(_present[i]);
        }
        if (largest > max) {
            throw error("malformed Parquet page: level out of range");
        }
    };
    read(_repetition, _column.max_repetition, repetition);
    read(_definition, _column.max_definition, definition);
    return std::count(definition, definition + n, _column.max_definition);
}

void column_decoder::read_values(uint32_t n, cell* out) {
    if (!out) {
        _values_to_skip += n;
        return;
    }
    while (n && _values_to_skip) {
        const size_t k = std::min<uint64_t>(_values_to_skip, 8192);
        decode_values(k, nullptr);
        _values_to_skip -= k;
    }
    decode_values(n, out);
}

} // namespace ingest::parquet
