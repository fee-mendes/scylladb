/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

/// A reader for Parquet files that turns column values straight into serialized
/// CQL values. It does no I/O and never blocks: the caller hands it whole pages.
/// The input is untrusted, so anything malformed throws. See parquet_nested.hh
/// for lists, maps and structures.
namespace ingest::parquet {

struct error : std::runtime_error {
    using std::runtime_error::runtime_error;
};

/// The input ends early. More bytes may make it valid.
struct truncated_error : error {
    truncated_error() : error("the Parquet data is truncated") {}
};

enum class physical_type { boolean, int32, int64, int96, float32, float64, byte_array, fixed };
enum class logical_type { none, string, decimal, date, time, timestamp, integer, uuid, list, map, unsupported };
enum class time_unit { ms, us, ns };
enum class codec { none = 0, snappy = 1, gzip = 2, lzo = 3, brotli = 4, lz4 = 5, zstd = 6, lz4_raw = 7 };
enum class encoding {
    plain = 0,
    plain_dictionary = 2,
    rle = 3,
    bit_packed = 4,
    delta_binary_packed = 5,
    delta_length_byte_array = 6,
    delta_byte_array = 7,
    rle_dictionary = 8,
    byte_stream_split = 9,
};

struct column_info {
    std::string name;
    physical_type type = physical_type::byte_array;
    logical_type logical = logical_type::none;
    time_unit unit = time_unit::ms;
    int32_t width = 0; // of a fixed-size value
    int32_t scale = 0; // of a decimal
    bool is_unsigned = false;
    // The definition level of a value that isn't null, and the repetition level
    // of one that continues the innermost list.
    uint8_t max_definition = 0;
    uint8_t max_repetition = 0;
    // Index in row_group::columns, of the first leaf below it for a group.
    uint32_t leaf = 0;
    // Not a single value per row. Set only for a top-level column.
    bool nested = false;
};

enum class repetition { required, optional, repeated };

struct schema_node : column_info {
    repetition repeats = repetition::required;
    // Empty for a leaf
    std::vector<schema_node> children;
};

struct column_chunk {
    uint64_t start = 0;
    uint64_t size = 0;
    uint64_t uncompressed_size = 0;
    uint64_t values = 0; // including nulls
    codec compression = codec::none;
};

struct row_group {
    uint64_t first_row = 0;
    uint64_t rows = 0;
    // One for each leaf of the schema
    std::vector<column_chunk> columns;
};

struct file_metadata {
    /// Top-level columns
    std::vector<schema_node> columns;
    std::vector<row_group> groups;
};

file_metadata parse_footer(const char* data, size_t size, uint64_t file_size);

struct page_header {
    enum class kind { data, dictionary, data_v2, other };
    kind type = kind::other;
    uint32_t header_size = 0;
    uint32_t size = 0; // compressed, without the header
    uint32_t uncompressed_size = 0;
    std::optional<uint32_t> crc;
    uint32_t values = 0;
    uint32_t rows = 0; // data_v2 only
    encoding values_encoding = encoding::plain;
    encoding definition_encoding = encoding::rle;
    encoding repetition_encoding = encoding::rle;
    uint32_t definition_levels_size = 0; // data_v2 only
    uint32_t repetition_levels_size = 0; // data_v2 only
    bool compressed = true;
};

page_header parse_page_header(const char* data, size_t size);

/// Called every so often by what takes long for a large page, so that the caller may
/// do something else. Must not throw. Nothing is called if it's empty.
using pause_function = std::function<void()>;

/// Checks the CRC of a page, if it has one, and decompresses it. `to` has room
/// for header.uncompressed_size bytes. With `pause`, it works in small steps, for
/// which some codecs need slower code.
void decompress_page(const page_header& header, codec c, const char* from, char* to, const pause_function& pause = {});

/// What a value is converted to.
enum class target {
    tinyint, smallint, int32, bigint, varint, decimal, float32, float64, boolean, text, ascii, blob, uuid, timeuuid, timestamp, date, time,
    /// Any other type that can be parsed from text.
    from_text,
    unsupported,
};

/// A serialized value.
struct cell {
    static constexpr int32_t null = -1;
    static constexpr int32_t invalid = -2;
    const char* data;
    int32_t size;
};

/// Decodes the pages of one column chunk.
class column_decoder {
public:
    /// Appends the serialized form of a text value, which takes at most
    /// max(size, 16) bytes, or returns false.
    using text_parser = std::function<bool(std::string_view, char*&)>;

    /// Throws if values of the column can't be loaded as `to`.
    column_decoder(column_info column, target to, text_parser parse_text);

    /// `data` is an uncompressed page. It's needed only during the call.
    void set_dictionary(const page_header& header, const char* data, const pause_function& pause = {});
    /// `data` is an uncompressed page. It must stay valid until the next page.
    void start_page(const page_header& header, const char* data, const pause_function& pause = {});
    uint32_t remaining() const { return _remaining; }
    /// Decodes the next `rows` rows of a column that isn't repeated. The cells
    /// are valid until the next call. With a null `out`, only moves past them.
    void read(uint32_t rows, cell* out);

    /// For nested columns, the two halves of read(): first the next `n` levels
    /// of the page, then the values of those whose definition level is the
    /// maximum. Returns the number of such values.
    uint32_t read_levels(uint32_t n, uint8_t* repetition, uint8_t* definition);
    /// The cells are valid until the next call. With a null `out`, moves past
    /// the values, which costs nothing if no others of the page are read.
    void read_values(uint32_t n, cell* out);
    const column_info& column() const { return _column; }

private:
    enum class conversion {
        integer, integer_to_float32, integer_to_float64, integer_to_varint, boolean, float32, float64, float32_to_float64, float64_to_float32,
        timestamp, date, date_to_timestamp, time, decimal, int96_to_timestamp, raw, utf8, ascii, uuid, timeuuid, parse,
    };

    // A mix of run-length and bit-packed runs.
    class rle_reader {
        const char* _p = nullptr;
        const char* _end = nullptr;
        unsigned _width = 0;
        uint64_t _left = 0;
        bool _literal = false;
        uint32_t _value = 0;
        const char* _bits_end = nullptr;
        const char* _bits = nullptr;
        uint64_t _bit = 0;
    public:
        rle_reader() = default;
        rle_reader(const char* p, const char* end, unsigned width);
        void read(uint32_t* out, size_t n);
    private:
        void next_run();
    };

    class delta_reader {
        const char* _p = nullptr;
        const char* _end = nullptr;
        uint64_t _per_mini = 0;
        uint64_t _minis = 0;
        uint64_t _left = 0;
        uint64_t _last = 0;
        uint64_t _min_delta = 0;
        const char* _widths = nullptr;
        uint64_t _mini = 0;
        uint64_t _mini_left = 0;
        unsigned _width = 0;
        const char* _bits = nullptr;
        uint64_t _bit = 0;
        bool _first = true;
    public:
        delta_reader() = default;
        delta_reader(const char* p, const char* end, uint64_t max_values);
        uint64_t left() const { return _left; }
        void read(int64_t* out, size_t n);
        // The end of the encoded values, once all are read.
        const char* position() const { return _p; }
    };

    column_info _column;
    target _target;
    conversion _conversion;
    text_parser _parse_text;
    int64_t _min = 0;
    int64_t _max = 0;
    unsigned _out_width = 0;

    // What _dictionary points to
    std::vector<std::vector<char>> _dictionary_arenas;
    std::vector<cell> _dictionary;

    uint32_t _remaining = 0;
    encoding _encoding = encoding::plain;
    uint64_t _values_to_skip = 0;
    rle_reader _definition;
    rle_reader _repetition;
    rle_reader _indexes;
    delta_reader _deltas;
    const char* _p = nullptr;
    const char* _end = nullptr;
    uint64_t _position = 0; // index of the next value, for bit-packed booleans and split streams
    uint64_t _stream = 0; // length of one byte stream
    std::vector<int64_t> _lengths;
    std::vector<int64_t> _prefixes;
    std::string _previous;

    std::vector<uint32_t> _scratch;
    std::vector<uint32_t> _present;
    std::vector<int64_t> _ints;
    std::vector<cell> _strings;
    std::vector<char> _string_arena;
    std::vector<char> _arena;

    bool is_integer() const;
    void decode(size_t n);
    void decode_plain(size_t n);
    void decode_values(size_t n, cell* out);
    void convert(size_t n, cell* out, std::vector<char>& arena);
    bool convert_decimal(size_t i, char*& out) const;
    unsigned value_width() const;
};

} // namespace ingest::parquet
