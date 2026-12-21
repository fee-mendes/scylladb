/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE ingest

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include <lz4.h>
#include <snappy-c.h>
#include <zlib.h>
#include <zstd.h>

#include "ingest/address.hh"
#include "ingest/csv_scanner.hh"
#include "ingest/json_parser.hh"
#include "ingest/parquet.hh"
#include "ingest/parquet_nested.hh"
#include "test/lib/ingest_checks.hh"

namespace json = ingest::json;
namespace parquet = ingest::parquet;

static const std::filesystem::path resources = "test/resource/ingest";

static std::string read_file(const std::filesystem::path& path) {
    std::ifstream f(path, std::ios::binary);
    BOOST_REQUIRE_MESSAGE(f, "can't open " << path);
    return std::string(std::istreambuf_iterator<char>(f), {});
}

static std::vector<std::filesystem::path> parquet_files(const std::filesystem::path& directory) {
    std::vector<std::filesystem::path> files;
    for (const auto& e : std::filesystem::directory_iterator(directory)) {
        if (e.path().extension() == ".parquet") {
            files.push_back(e.path());
        }
    }
    std::ranges::sort(files);
    BOOST_REQUIRE(!files.empty());
    return files;
}

// CSV

BOOST_AUTO_TEST_CASE(test_csv_scanner) {
    const ingest::csv_scanner scanner(',');
    std::mt19937 rnd(1);
    const std::string_view alphabet = "ab,,\n\"\"x";
    for (int round = 0; round < 2000; ++round) {
        std::string text(rnd() % 300, 'a');
        for (auto& c : text) {
            c = alphabet[rnd() % alphabet.size()];
        }
        std::vector<uint32_t> expected;
        const bool start = rnd() % 2;
        bool quoted = start;
        for (size_t i = 0; i < text.size(); ++i) {
            if (text[i] == '"') {
                quoted = !quoted;
            } else if (!quoted && (text[i] == ',' || text[i] == '\n')) {
                expected.push_back(i);
            }
        }
        // In two pieces, as the state carries over.
        const size_t cut = text.empty() ? 0 : rnd() % text.size();
        std::vector<uint32_t> found(text.size());
        bool state = start;
        size_t n = scanner.index(text.data(), cut, 0, state, found.data());
        n += scanner.index(text.data() + cut, text.size() - cut, cut, state, found.data() + n);
        found.resize(n);
        BOOST_REQUIRE_EQUAL_COLLECTIONS(found.begin(), found.end(), expected.begin(), expected.end());
        BOOST_REQUIRE_EQUAL(state, quoted);
        BOOST_REQUIRE_EQUAL(scanner.odd_quotes(text.data(), text.size()), start != quoted);
    }
}

// JSON

static const std::vector<std::string> json_objects = {
    R"({})",
    R"({"a":1})",
    R"({ "a" : null , "b" : "x\né😀" , "key" : [1, {"z": [null, "]}"]}] })",
    R"({"q\"x":-1.5e3,"é":true,"unknown":false})",
    R"({"a":"a long string without any escapes in it, over sixteen bytes","b":"\\","key":"\\\""})",
    R"({"a":1,"a":2,"\"b\"":"quoted name"})",
};

BOOST_AUTO_TEST_CASE(test_json_valid_objects) {
    for (const auto& text : json_objects) {
        // Twice, as the second time the order of the keys is known.
        for (int i = 0; i < 2; ++i) {
            BOOST_REQUIRE_NO_THROW(ingest_checks::check_json(text));
        }
    }
}

BOOST_AUTO_TEST_CASE(test_json_incomplete_objects) {
    json::object_parser parser({"a", "b", "key"});
    std::array<json::value, 3> values;
    for (const auto& text : json_objects) {
        for (size_t n = 0; n < text.size(); ++n) {
            const char* p = text.data();
            const char* problem = nullptr;
            BOOST_REQUIRE(parser.parse(p, p + n, values, problem) == json::object_parser::status::incomplete);
            BOOST_REQUIRE(p == text.data());
        }
    }
}

BOOST_AUTO_TEST_CASE(test_json_malformed_objects) {
    json::object_parser parser({"a"});
    std::array<json::value, 1> values;
    for (const std::string_view text : {
            R"([1] )", R"({a:1} )", R"({"a" 1} )", R"({"a":1,} )", R"({"a":1 "b":2} )", R"({"a":01} )", R"({"a":1.} )", R"({"a":+1} )", R"({"a":1e} )",
            R"({"a":tru} )", R"({"a":[1}} )", R"({"a":{"b":1]} )", "{\"a\":\"line\nbreak\"} ", "{\"a\":\"\\\n\"} ", R"({"a":} )", R"({"a":.5} )"}) {
        const char* p = text.data();
        const char* problem = nullptr;
        BOOST_CHECK_MESSAGE(parser.parse(p, p + text.size(), values, problem) == json::object_parser::status::malformed, text);
    }
    const std::string deep = "{\"a\":" + std::string(65, '[') + std::string(65, ']') + "}";
    const char* p = deep.data();
    const char* problem = nullptr;
    BOOST_CHECK(parser.parse(p, p + deep.size(), values, problem) == json::object_parser::status::malformed);
}

BOOST_AUTO_TEST_CASE(test_json_unknown_key) {
    json::object_parser parser({"a"});
    std::array<json::value, 1> values;
    const std::string text = R"({"b":{"a":1},"a":2}{"a":3})";
    const char* p = text.data();
    const char* problem = nullptr;
    BOOST_REQUIRE(parser.parse(p, text.data() + text.size(), values, problem) == json::object_parser::status::ok);
    BOOST_REQUIRE(problem);
    BOOST_REQUIRE_EQUAL(values[0].text, "2");
    // It stops right after the object, so the next one can be read.
    problem = nullptr;
    BOOST_REQUIRE(parser.parse(p, text.data() + text.size(), values, problem) == json::object_parser::status::ok);
    BOOST_REQUIRE(!problem);
    BOOST_REQUIRE_EQUAL(values[0].text, "3");
    BOOST_REQUIRE(p == text.data() + text.size());
}

BOOST_AUTO_TEST_CASE(test_json_bad_escapes) {
    for (const std::string_view s : {"\\", "\\x", "\\u12", "\\u12g4", "\\ud800", "\\udc00", "\\ud800x", "\\ud800\\u0041"}) {
        std::string out;
        BOOST_CHECK_MESSAGE(!json::unescape(s, out), s);
    }
}

// A quick version of the fuzzer, with the same inputs each time.
BOOST_AUTO_TEST_CASE(test_json_random_changes) {
    std::mt19937 rnd(2);
    const std::string_view alphabet = "{}[]\",:\\ \n01e-.ntabu";
    for (int round = 0; round < 200'000; ++round) {
        std::string text = json_objects[rnd() % json_objects.size()];
        if (rnd() % 4 == 0) {
            text += json_objects[rnd() % json_objects.size()];
        }
        for (unsigned n = rnd() % 4; n > 0; --n) {
            const size_t at = rnd() % text.size();
            switch (rnd() % 3) {
            case 0: text[at] = alphabet[rnd() % alphabet.size()]; break;
            case 1: text.insert(at, 1 + rnd() % 70, alphabet[rnd() % alphabet.size()]); break;
            case 2: text.erase(at, 1 + rnd() % 3); break;
            }
            if (text.empty()) {
                break;
            }
        }
        // On the heap and of the exact size, so that a sanitizer sees any read past it.
        const std::vector<char> exact(text.begin(), text.end());
        try {
            ingest_checks::check_json({exact.data(), exact.size()});
        } catch (const std::logic_error& e) {
            BOOST_FAIL(e.what() << ": " << text);
        }
    }
}

// Parquet

using decoded_column = std::vector<std::optional<std::string>>;

static const std::map<std::string, parquet::target> targets = {
    {"pk", parquet::target::bigint}, {"ck", parquet::target::text}, {"i8", parquet::target::tinyint}, {"i16", parquet::target::smallint},
    {"i32", parquet::target::int32}, {"i64", parquet::target::bigint}, {"vi", parquet::target::varint}, {"f", parquet::target::float32},
    {"d", parquet::target::float64}, {"de", parquet::target::decimal}, {"b", parquet::target::boolean}, {"t", parquet::target::text},
    {"a", parquet::target::ascii}, {"bl", parquet::target::blob}, {"u", parquet::target::uuid}, {"ts", parquet::target::timestamp},
    {"dd", parquet::target::date}, {"tm", parquet::target::time}, {"ip", parquet::target::from_text},
};

static parquet::file_metadata read_metadata(const std::string& file) {
    uint32_t footer;
    BOOST_REQUIRE(file.size() > 12);
    std::memcpy(&footer, file.data() + file.size() - 8, sizeof(footer));
    return parquet::parse_footer(file.data() + file.size() - 8 - footer, footer, file.size());
}

// Reads `batch` rows at a time, and skips the first `skip` ones.
static std::map<std::string, decoded_column> decode(const std::string& file, uint32_t batch, uint64_t skip = 0) {
    const auto m = read_metadata(file);
    std::map<std::string, decoded_column> result;
    for (size_t i = 0; i < m.columns.size(); ++i) {
        const auto& info = m.columns[i];
        auto& out = result[info.name];
        uint64_t to_skip = skip;
        for (const auto& g : m.groups) {
            parquet::column_decoder decoder(info, targets.at(info.name), [] (std::string_view s, char*& to) {
                std::memcpy(to, s.data(), s.size());
                to += s.size();
                return true;
            });
            const char* p = file.data() + g.columns[info.leaf].start;
            const char* const end = p + g.columns[info.leaf].size;
            std::vector<char> page;
            std::vector<parquet::cell> cells(batch);
            while (p < end) {
                const auto h = parquet::parse_page_header(p, end - p);
                p += h.header_size;
                page.resize(h.uncompressed_size);
                parquet::decompress_page(h, g.columns[info.leaf].compression, p, page.data());
                p += h.size;
                if (h.type == parquet::page_header::kind::dictionary) {
                    decoder.set_dictionary(h, page.data());
                    continue;
                }
                decoder.start_page(h, page.data());
                while (decoder.remaining()) {
                    if (to_skip) {
                        const uint32_t n = std::min<uint64_t>({batch, decoder.remaining(), to_skip});
                        decoder.read(n, nullptr);
                        to_skip -= n;
                        continue;
                    }
                    const uint32_t n = std::min(batch, decoder.remaining());
                    decoder.read(n, cells.data());
                    for (uint32_t k = 0; k < n; ++k) {
                        BOOST_REQUIRE_NE(cells[k].size, parquet::cell::invalid);
                        out.push_back(cells[k].size == parquet::cell::null ? std::nullopt : std::optional(std::string(cells[k].data, cells[k].size)));
                    }
                }
            }
        }
    }
    return result;
}

// All files hold the same rows, whatever the encoding, codec, page version and
// physical type. test/cqlpy/test_ingest.py checks that the values are right.
BOOST_AUTO_TEST_CASE(test_parquet_variants_decode_alike) {
    const auto expected = decode(read_file(resources / "same_rows/plain.parquet"), 1000);
    BOOST_REQUIRE_EQUAL(expected.size(), targets.size());
    for (const auto& [name, column] : expected) {
        BOOST_REQUIRE_EQUAL(column.size(), 150);
    }
    for (const auto& path : parquet_files(resources / "same_rows")) {
        const auto file = read_file(path);
        for (const uint32_t batch : {1, 7, 1000}) {
            BOOST_CHECK_MESSAGE(decode(file, batch) == expected, path << " in batches of " << batch);
        }
        const auto rest = decode(file, 7, 50);
        for (const auto& [name, column] : expected) {
            BOOST_CHECK_MESSAGE(std::ranges::equal(rest.at(name), std::span(column).subspan(50)), path << " column " << name << " after a skip");
        }
    }
}

// The sign of char differs between platforms, which is easy to get wrong here.
BOOST_AUTO_TEST_CASE(test_parquet_varints) {
    const std::vector<std::string> expected = {
        {"\x00", 1}, {"\xff", 1}, {"\x7f", 1}, {"\x00\x80", 2}, {"\x80", 1}, {"\xff\x7f", 2}, {"\x00\xff", 2}, {"\x01\x00", 2}, {"\xff\x00", 2},
        {"\xfe\xff", 2}, {"\x7f\xff", 2}, {"\x00\x80\x00", 3}, {"\x80\x00", 2}, {"\xff\x7f\xff", 3},
    };
    const auto columns = decode(read_file(resources / "same_rows/plain.parquet"), 1000);
    for (size_t i = 0; i < expected.size(); ++i) {
        BOOST_CHECK_MESSAGE(columns.at("vi")[i] == expected[i], "varint " << i);
    }
}

BOOST_AUTO_TEST_CASE(test_parquet_unsupported_targets) {
    const auto m = read_metadata(read_file(resources / "same_rows/plain.parquet"));
    auto accepts = [&] (std::string_view name, parquet::target to) {
        const auto c = std::ranges::find(m.columns, name, &parquet::column_info::name);
        try {
            parquet::column_decoder(*c, to, {});
            return true;
        } catch (const parquet::error&) {
            return false;
        }
    };
    BOOST_CHECK(!accepts("i64", parquet::target::text));
    BOOST_CHECK(!accepts("d", parquet::target::int32));
    BOOST_CHECK(!accepts("de", parquet::target::bigint)); // it has a scale
    BOOST_CHECK(!accepts("ts", parquet::target::bigint));
    BOOST_CHECK(!accepts("b", parquet::target::int32));
    BOOST_CHECK(!accepts("t", parquet::target::unsupported));
    BOOST_CHECK(accepts("i64", parquet::target::tinyint)); // values are checked one by one
    BOOST_CHECK(accepts("de", parquet::target::float64));
    BOOST_CHECK(accepts("dd", parquet::target::timestamp));
    BOOST_CHECK(accepts("t", parquet::target::uuid)); // parsed as text
}

BOOST_AUTO_TEST_CASE(test_parquet_wrong_checksum) {
    auto file = read_file(resources / "checksums.parquet");
    const auto chunk = read_metadata(file).groups.at(0).columns.at(0);
    auto load_page = [&] {
        const auto h = parquet::parse_page_header(file.data() + chunk.start, chunk.size);
        BOOST_REQUIRE(h.crc);
        std::vector<char> page(h.uncompressed_size);
        parquet::decompress_page(h, chunk.compression, file.data() + chunk.start + h.header_size, page.data());
    };
    BOOST_REQUIRE_NO_THROW(load_page());
    file[chunk.start + chunk.size / 2] ^= 1;
    BOOST_REQUIRE_THROW(load_page(), parquet::error);
}

namespace {

std::string zlib_gzip(std::string_view from) {
    z_stream z{};
    BOOST_REQUIRE_EQUAL(deflateInit2(&z, 1, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY), Z_OK);
    std::string to(deflateBound(&z, from.size()) + 64, '\0');
    z.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(from.data()));
    z.avail_in = from.size();
    z.next_out = reinterpret_cast<Bytef*>(to.data());
    z.avail_out = to.size();
    BOOST_REQUIRE_EQUAL(deflate(&z, Z_FINISH), Z_STREAM_END);
    to.resize(z.total_out);
    deflateEnd(&z);
    return to;
}

std::string lz4_block(std::string_view from) {
    std::string to(LZ4_compressBound(from.size()), '\0');
    to.resize(LZ4_compress_default(from.data(), to.data(), from.size(), to.size()));
    return to;
}

std::string lz4_hadoop(std::string_view from) {
    std::string to;
    for (size_t at = 0; at < from.size();) {
        const auto part = from.substr(at, 700'000);
        const auto block = lz4_block(part);
        for (uint32_t n : {uint32_t(part.size()), uint32_t(block.size())}) {
            n = __builtin_bswap32(n);
            to.append(reinterpret_cast<const char*>(&n), 4);
        }
        to += block;
        at += part.size();
    }
    return to;
}

std::string zstd_frame(std::string_view from) {
    std::string to(ZSTD_compressBound(from.size()), '\0');
    to.resize(ZSTD_compress(to.data(), to.size(), from.data(), from.size(), 1));
    return to;
}

std::string snappy_page(std::string_view from) {
    size_t n = snappy_max_compressed_length(from.size());
    std::string to(n, '\0');
    BOOST_REQUIRE_EQUAL(snappy_compress(from.data(), from.size(), to.data(), &n), SNAPPY_OK);
    to.resize(n);
    return to;
}

parquet::page_header page_of(const std::string& compressed, size_t size) {
    parquet::page_header h;
    h.type = parquet::page_header::kind::data;
    h.size = compressed.size();
    h.uncompressed_size = size;
    return h;
}

}

// Large pages are decompressed in steps, by other code for some codecs.
BOOST_AUTO_TEST_CASE(test_parquet_decompress_in_steps) {
    using parquet::codec;
    std::mt19937 rng(7);
    std::vector<std::string> contents;
    for (size_t n : {1, 15, 1000, 70'000, 300'000, 5'000'000}) {
        contents.emplace_back(n, 'x');
        std::string random(n, 0);
        std::ranges::generate(random, [&] { return char(rng()); });
        contents.push_back(std::move(random));
        std::string text;
        while (text.size() < n) {
            // Repeats at all distances and of all lengths
            if (text.size() > 10 && rng() % 2) {
                const size_t back = 1 + rng() % std::min<size_t>(text.size() - 1, 1u << (rng() % 17));
                for (size_t k = rng() % (1u << (rng() % 12)); k; --k) {
                    text += text[text.size() - back];
                }
            } else {
                text += std::to_string(rng() % 1'000'000);
            }
        }
        text.resize(n);
        contents.push_back(std::move(text));
    }
    auto twice = [] (auto&& f) {
        return [f] (std::string_view s) { return f(s.substr(0, s.size() / 2)) + f(s.substr(s.size() / 2)); };
    };
    const std::vector<std::tuple<const char*, codec, std::function<std::string(std::string_view)>>> codecs = {
        {"none", codec::none, [] (std::string_view s) { return std::string(s); }},
        {"snappy", codec::snappy, snappy_page},
        {"gzip", codec::gzip, zlib_gzip},
        {"gzip, two members", codec::gzip, twice(zlib_gzip)},
        {"zstd", codec::zstd, zstd_frame},
        {"zstd, two frames", codec::zstd, twice(zstd_frame)},
        {"lz4", codec::lz4_raw, lz4_block},
        {"lz4 of Hadoop", codec::lz4, lz4_hadoop},
        {"lz4 without frames", codec::lz4, lz4_block},
    };
    for (const auto& [name, codec, compress] : codecs) {
        for (const auto& content : contents) {
            BOOST_TEST_CONTEXT(name << ", " << content.size() << " bytes") {
                const auto compressed = compress(content);
                const auto h = page_of(compressed, content.size());
                // No larger than the page, so that the sanitizer finds what goes past it
                auto decompress = [&] (const std::string& from, const parquet::page_header& h, const parquet::pause_function& pause) {
                    const std::vector<char> exact(from.begin(), from.end());
                    std::vector<char> to(h.uncompressed_size);
                    parquet::decompress_page(h, codec, exact.data(), to.data(), pause);
                    return std::string(to.begin(), to.end());
                };
                unsigned pauses = 0;
                BOOST_REQUIRE(decompress(compressed, h, {}) == content);
                BOOST_REQUIRE(decompress(compressed, h, [&] { ++pauses; }) == content);
                if (content.size() > 4'000'000) {
                    BOOST_REQUIRE_GE(pauses, 4);
                }
                for (const int change : {-1, 1}) {
                    if (content.size() + change) {
                        BOOST_REQUIRE_THROW(decompress(compressed, page_of(compressed, content.size() + change), [] {}), parquet::error);
                    }
                }
                for (unsigned k = 0; k < 20; ++k) {
                    const auto cut = compressed.substr(0, rng() % compressed.size());
                    BOOST_REQUIRE_THROW(decompress(cut, page_of(cut, content.size()), [] {}), parquet::error);
                    auto damaged = compressed;
                    for (unsigned changes = 1 + rng() % 3; changes; --changes) {
                        damaged[rng() % damaged.size()] = char(rng());
                    }
                    try {
                        decompress(damaged, page_of(damaged, content.size()), [] {});
                    } catch (const parquet::error&) {
                    }
                }
            }
        }
    }
}

// More values than are decoded in one step
BOOST_AUTO_TEST_CASE(test_parquet_large_dictionary) {
    static constexpr uint32_t count = 50'000;
    // Their indexes, as a single run of 16 bits each
    std::string indexes("\x10", 1);
    for (uint32_t n = count / 8 << 1 | 1; n; n >>= 7) {
        indexes += char((n & 127) | (n > 127 ? 128 : 0));
    }
    for (uint32_t i = 0; i < count; ++i) {
        const auto v = uint16_t(count - 1 - i);
        indexes.append(reinterpret_cast<const char*>(&v), 2);
    }
    for (const bool strings : {false, true}) {
        parquet::column_info info;
        info.type = strings ? parquet::physical_type::byte_array : parquet::physical_type::int32;
        std::string dictionary;
        for (uint32_t i = 0; i < count; ++i) {
            const auto s = std::to_string(i * 7);
            const uint32_t v = strings ? s.size() : i * 7;
            dictionary.append(reinterpret_cast<const char*>(&v), 4);
            dictionary += strings ? s : "";
        }
        unsigned pauses = 0;
        parquet::column_decoder decoder(info, strings ? parquet::target::blob : parquet::target::int32, {});
        auto h = page_of(dictionary, dictionary.size());
        h.type = parquet::page_header::kind::dictionary;
        h.values = count;
        decoder.set_dictionary(h, dictionary.data(), [&] { ++pauses; });
        BOOST_REQUIRE_GE(pauses, 3);
        // Nothing may point to the page
        std::ranges::fill(dictionary, '\xff');
        h = page_of(indexes, indexes.size());
        h.values = count;
        h.values_encoding = parquet::encoding::rle_dictionary;
        decoder.start_page(h, indexes.data());
        std::vector<parquet::cell> cells(1000);
        for (uint32_t done = 0; done < count; done += cells.size()) {
            decoder.read(cells.size(), cells.data());
            for (uint32_t i = 0; i < cells.size(); ++i) {
                const uint32_t v = (count - 1 - done - i) * 7, big_endian = __builtin_bswap32(v);
                const std::string expected = strings ? std::to_string(v) : std::string(reinterpret_cast<const char*>(&big_endian), 4);
                BOOST_REQUIRE_EQUAL(std::string(cells[i].data, cells[i].size), expected);
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(test_parquet_truncated_footer) {
    const auto file = read_file(resources / "same_rows/plain.parquet");
    uint32_t footer;
    std::memcpy(&footer, file.data() + file.size() - 8, sizeof(footer));
    for (uint32_t n = 0; n < footer; ++n) {
        const std::vector<char> cut(file.end() - 8 - footer, file.end() - 8 - footer + n);
        BOOST_REQUIRE_THROW(parquet::parse_footer(cut.data(), n, file.size()), parquet::error);
    }
}

// Nested columns
//
// Makes random types and values, writes them as the Parquet format says, and
// compares what the reader makes of them with a plain serializer.

namespace nested {

using parquet::cql_shape;
using parquet::repetition;
using kind = cql_shape::kind;

struct value {
    bool null = false;
    int32_t number = 0;
    std::vector<value> items; // elements, fields, or pairs of key and value
};

struct type {
    kind k = kind::scalar;
    bool optional = false;
    int definition = 0; // of a value that isn't null
    int element_definition = 0;
    int element_repetition = 0;
    std::vector<type> children; // the pair is a tuple in a map
    size_t first_leaf = 0, end_leaf = 0;
    uint32_t dimension = 0;
    bool text = false; // a string made from the number instead
};

// Of different lengths, one of them 0, in the same order as the numbers.
static std::string text_of(int32_t number) {
    return std::string((number + 3) * 25, 'a');
}

struct entry {
    int repetition, definition;
    std::optional<int32_t> number;
};

struct generator {
    std::mt19937& rnd;
    uint32_t leaves = 0;

    bool chance(unsigned percent) { return rnd() % 100 < percent; }

    // Makes a type, the schema for it, and the CQL type to load it as. The
    // levels are those of the place that it goes to.
    type make(unsigned depth, int definition, int repeated, parquet::schema_node& node, cql_shape& shape, bool may_be_null = true, bool may_be_bare = true) {
        type t;
        t.k = depth == 0 ? kind::scalar : std::array{kind::scalar, kind::list, kind::set, kind::vector, kind::map, kind::tuple, kind::user}[rnd() % 7];
        t.first_leaf = leaves;
        shape.type = t.k;
        node.name = "n" + std::to_string(rnd() % 1000);
        const bool is_list = t.k == kind::list || t.k == kind::set || t.k == kind::vector;
        const bool bare = is_list && may_be_bare && chance(20);
        t.optional = may_be_null && !bare && chance(60);
        node.repeats = t.optional ? repetition::optional : repetition::required;
        node.max_definition = t.definition = definition += t.optional;
        node.max_repetition = repeated;
        node.leaf = leaves;
        node.type = parquet::physical_type::int32;
        auto order = [] (std::string_view a, std::string_view b) {
            // Serialized numbers are big-endian. For the rest any order will do.
            if (a.size() == 4 && b.size() == 4) {
                auto number = [] (std::string_view s) { uint32_t v; std::memcpy(&v, s.data(), 4); return int32_t(__builtin_bswap32(v)); };
                return number(a) <=> number(b);
            }
            return (a.size() == 4) != (b.size() == 4) ? (a.size() == 4 ? std::strong_ordering::less : std::strong_ordering::greater) : a <=> b;
        };
        if (t.k == kind::scalar) {
            ++leaves;
            t.text = chance(40);
            shape.to = t.text ? parquet::target::text : parquet::target::int32;
            node.type = t.text ? parquet::physical_type::byte_array : parquet::physical_type::int32;
        } else if (is_list || t.k == kind::map) {
            t.element_definition = definition + 1;
            t.element_repetition = repeated + 1;
            t.dimension = shape.dimension = 2;
            shape.compare = order;
            auto set_repeated = [&] (parquet::schema_node& n) {
                n.repeats = repetition::repeated;
                n.max_definition = t.element_definition;
                n.max_repetition = t.element_repetition;
                n.leaf = t.first_leaf;
            };
            if (t.k == kind::map) {
                node.logical = chance(80) ? parquet::logical_type::map : parquet::logical_type::none;
                auto& r = node.children.emplace_back();
                r.name = "key_value";
                set_repeated(r);
                r.children.resize(2);
                shape.children.resize(2);
                type pair{.k = kind::tuple, .definition = t.element_definition};
                pair.first_leaf = leaves;
                for (int i = 0; i < 2; ++i) {
                    pair.children.push_back(make(i ? depth - 1 : std::min(depth - 1, 1u), t.element_definition, t.element_repetition, r.children[i], shape.children[i], i == 1));
                }
                pair.end_leaf = leaves;
                t.children.push_back(std::move(pair));
            } else {
                shape.children.resize(1);
                // The element may be the repeated field itself, or below it.
                // It's only known to be so if it isn't a group with one field,
                // or if the field is called "array".
                if (bare || chance(25)) {
                    parquet::schema_node element;
                    t.children.push_back(make(depth - 1, t.element_definition, t.element_repetition, element, shape.children[0], false, false));
                    set_repeated(element);
                    element.name = "array";
                    if (bare) {
                        const auto name = node.name;
                        node = element;
                        node.name = name;
                    } else {
                        node.children.push_back(element);
                    }
                } else {
                    auto& r = node.children.emplace_back();
                    set_repeated(r);
                    r.name = chance(50) ? "list" : "bag";
                    r.children.resize(1);
                    t.children.push_back(make(depth - 1, t.element_definition, t.element_repetition, r.children[0], shape.children[0], true, false));
                }
                if (!bare) {
                    node.logical = parquet::logical_type::list;
                }
                shape.fixed_size = t.k == kind::vector && t.children[0].k == kind::scalar && !t.children[0].text ? 4 : 0;
            }
        } else {
            const size_t fields = 1 + rnd() % 3;
            shape.children.resize(fields);
            node.children.resize(fields);
            for (size_t i = 0; i < fields; ++i) {
                t.children.push_back(make(depth - 1, definition, repeated, node.children[i], shape.children[i]));
                node.children[i].name = "f" + std::to_string(i);
                shape.field_names.push_back(node.children[i].name);
            }
            if (t.k == kind::user && chance(50)) {
                // A field that the file doesn't have, and another order
                shape.children.emplace_back();
                shape.field_names.push_back("other");
            }
        }
        t.end_leaf = leaves;
        return t;
    }

    value make_value(const type& t) {
        value v;
        if (t.optional && chance(25)) {
            v.null = true;
            return v;
        }
        switch (t.k) {
        case kind::scalar:
            v.number = int32_t(rnd() % 7) - 3;
            break;
        case kind::tuple:
        case kind::user:
            for (const auto& c : t.children) {
                v.items.push_back(make_value(c));
            }
            break;
        default: {
            size_t n = t.k == kind::vector && chance(90) ? t.dimension : std::array{0, 1, 2, 5}[rnd() % 4];
            for (; n; --n) {
                v.items.push_back(make_value(t.children[0]));
            }
        }
        }
        return v;
    }
};

using leaf_entries = std::vector<std::vector<entry>>;

static void shred(const type& t, const value& v, int repetition, leaf_entries& out) {
    auto nothing = [&] (int definition) {
        for (size_t i = t.first_leaf; i < t.end_leaf; ++i) {
            out[i].push_back({repetition, definition, {}});
        }
    };
    if (v.null) {
        nothing(t.definition - 1);
    } else if (t.k == kind::scalar) {
        out[t.first_leaf].push_back({repetition, t.definition, v.number});
    } else if (t.k == kind::tuple || t.k == kind::user) {
        for (size_t i = 0; i < t.children.size(); ++i) {
            shred(t.children[i], v.items[i], repetition, out);
        }
    } else if (v.items.empty()) {
        nothing(t.element_definition - 1);
    } else {
        for (size_t i = 0; i < v.items.size(); ++i) {
            shred(t.children[0], v.items[i], i ? t.element_repetition : repetition, out);
        }
    }
}

static std::string number(uint32_t v) {
    v = __builtin_bswap32(v);
    return std::string(reinterpret_cast<const char*>(&v), 4);
}

// Returns nullopt if the value isn't valid in CQL.
static std::optional<std::string> serialize(const type& t, const cql_shape& shape, const value& v) {
    auto sized = [] (const std::string& s) { return number(s.size()) + s; };
    switch (t.k) {
    case kind::scalar:
        return t.text ? text_of(v.number) : number(v.number);
    case kind::tuple:
    case kind::user: {
        std::string out;
        for (size_t i = 0; i < shape.children.size(); ++i) {
            if (i >= t.children.size() || v.items[i].null) {
                out += number(-1);
                continue;
            }
            const auto s = serialize(t.children[i], shape.children[i], v.items[i]);
            if (!s) {
                return std::nullopt;
            }
            out += sized(*s);
        }
        return out;
    }
    case kind::map: {
        std::vector<std::pair<std::string, std::string>> pairs;
        for (const auto& item : v.items) {
            const auto key = serialize(t.children[0].children[0], shape.children[0], item.items[0]);
            const auto mapped = item.items[1].null ? std::nullopt : serialize(t.children[0].children[1], shape.children[1], item.items[1]);
            if (!key || !mapped) {
                return std::nullopt;
            }
            std::erase_if(pairs, [&] (const auto& p) { return p.first == *key; });
            pairs.emplace_back(*key, *mapped);
        }
        std::ranges::sort(pairs, [&] (const auto& a, const auto& b) { return shape.compare(a.first, b.first) < 0; });
        std::string out = number(pairs.size());
        for (const auto& [key, mapped] : pairs) {
            out += sized(key) + sized(mapped);
        }
        return out;
    }
    default: {
        std::vector<std::string> elements;
        for (const auto& item : v.items) {
            const auto s = item.null ? std::nullopt : serialize(t.children[0], shape.children[0], item);
            if (!s) {
                return std::nullopt;
            }
            elements.push_back(*s);
        }
        if (t.k == kind::set) {
            std::ranges::sort(elements, [&] (const auto& a, const auto& b) { return shape.compare(a, b) < 0; });
            const auto again = std::ranges::unique(elements);
            elements.erase(again.begin(), again.end());
        }
        std::string out;
        if (t.k == kind::vector) {
            if (elements.size() != t.dimension) {
                return std::nullopt;
            }
            for (const auto& e : elements) {
                if (e.empty()) {
                    return std::nullopt;
                }
                if (!shape.fixed_size) {
                    BOOST_REQUIRE_LT(e.size(), 1 << 14);
                    if (e.size() >= 128) {
                        out += char(0x80 | (e.size() >> 8));
                    }
                    out += char(e.size());
                }
                out += e;
            }
            return out;
        }
        out = number(elements.size());
        for (const auto& e : elements) {
            out += sized(e);
        }
        return out;
    }
    }
}

// Divides the entries of a leaf into pages. Those of version 1 may start
// anywhere in a row.
static std::vector<ingest_checks::parquet_page> make_pages(const std::vector<entry>& entries, const parquet::column_info& c, std::mt19937& rnd) {
    std::vector<ingest_checks::parquet_page> pages;
    const bool v2 = rnd() % 2;
    const size_t typical = std::array{1, 3, 50, 100000}[rnd() % 4];
    for (size_t at = 0; at < entries.size();) {
        size_t end = std::min(entries.size(), at + 1 + rnd() % typical);
        while (v2 && end < entries.size() && entries[end].repetition) {
            ++end;
        }
        auto levels = [&] (int entry::* level) {
            std::string out;
            for (size_t i = at; i < end;) {
                size_t j = i;
                while (j < end && j - i < 60 && entries[j].*level == entries[i].*level) {
                    ++j;
                }
                out += char((j - i) << 1);
                out += char(entries[i].*level);
                i = j;
            }
            return out;
        };
        std::string data;
        ingest_checks::parquet_page p;
        p.header.type = v2 ? parquet::page_header::kind::data_v2 : parquet::page_header::kind::data;
        p.header.values = end - at;
        for (const auto& [level, max, size] : {std::tuple(&entry::repetition, c.max_repetition, &p.header.repetition_levels_size),
                std::tuple(&entry::definition, c.max_definition, &p.header.definition_levels_size)}) {
            if (max) {
                const auto s = levels(level);
                if (v2) {
                    *size = s.size();
                } else {
                    const uint32_t n = s.size();
                    data.append(reinterpret_cast<const char*>(&n), 4);
                }
                data += s;
            }
        }
        for (; at < end; ++at) {
            p.header.rows += v2 && !entries[at].repetition;
            if (!entries[at].number) {
                continue;
            }
            if (c.type == parquet::physical_type::byte_array) {
                const auto s = text_of(*entries[at].number);
                const uint32_t n = s.size();
                data.append(reinterpret_cast<const char*>(&n), 4);
                data += s;
            } else {
                data.append(reinterpret_cast<const char*>(&*entries[at].number), 4);
            }
        }
        p.header.uncompressed_size = data.size();
        p.data.assign(data.begin(), data.end());
        pages.push_back(std::move(p));
    }
    return pages;
}

} // namespace nested

BOOST_AUTO_TEST_CASE(test_parquet_random_nested_types) {
    std::mt19937 rnd(11);
    size_t valid = 0, nulls = 0, invalid = 0;
    for (int round = 0; round < 3000; ++round) {
        nested::generator g{rnd};
        parquet::schema_node node;
        parquet::cql_shape shape;
        nested::type t;
        do {
            g.leaves = 0;
            node = {};
            shape = {};
            t = g.make(1 + rnd() % 4, 0, 0, node, shape);
        } while (t.k == nested::kind::scalar || g.leaves > 12);

        // The reader starts after some rows, as it does for a part of a row group.
        const size_t rows = 1 + rnd() % 60;
        const size_t skip = rnd() % 2 ? rnd() % rows : 0;
        nested::leaf_entries entries(g.leaves);
        std::vector<std::pair<int32_t, std::string>> expected;
        for (size_t i = 0; i < rows; ++i) {
            const auto v = g.make_value(t);
            nested::shred(t, v, 0, entries);
            if (i >= skip) {
                const auto s = v.null ? std::nullopt : nested::serialize(t, shape, v);
                expected.emplace_back(s ? int32_t(s->size()) : v.null ? parquet::cell::null : parquet::cell::invalid, s.value_or(""));
                ++(s ? valid : v.null ? nulls : invalid);
            }
        }
        parquet::nested_reader reader(node, shape, skip);
        BOOST_REQUIRE_EQUAL(reader.leaves().size(), g.leaves);
        std::vector<std::vector<ingest_checks::parquet_page>> pages;
        for (auto& leaf : reader.leaves()) {
            auto& e = entries[pages.size()];
            if (!leaf.decoder().column().max_repetition) {
                // Without lists there is one entry per row, and the caller skips them.
                e.erase(e.begin(), e.begin() + skip);
            }
            pages.push_back(nested::make_pages(e, leaf.decoder().column(), rnd));
        }
        std::vector<std::pair<int32_t, std::string>> got;
        ingest_checks::read_nested({pages.begin(), pages.end()}, reader, 1 + rnd() % 20, rows, [&] (const parquet::cell& c) {
            got.emplace_back(c.size, c.size > 0 ? std::string(c.data, c.size) : "");
        });
        BOOST_REQUIRE_MESSAGE(got == expected, "wrong rows in round " << round);
    }
    // Make sure that there was something to see.
    BOOST_CHECK_GT(valid, 20000);
    BOOST_CHECK_GT(nulls, 2000);
    BOOST_CHECK_GT(invalid, 2000);
}

// A row may have far more values than are read at a time, over many pages.
BOOST_AUTO_TEST_CASE(test_parquet_long_lists) {
    const auto file = read_file(resources / "long_lists.parquet");
    const auto m = read_metadata(file);
    parquet::cql_shape numbers{.type = parquet::cql_shape::kind::list};
    numbers.children.push_back({.to = parquet::target::int32});
    std::vector<std::vector<ingest_checks::parquet_page>> pages;
    for (const auto& c : m.groups.at(0).columns) {
        pages.push_back(ingest_checks::read_pages(file, c, 1 << 30));
    }
    BOOST_REQUIRE_GT(pages.at(1).size(), 1);
    for (uint64_t skip = 0; skip < 6; ++skip) {
        parquet::nested_reader reader(m.columns.at(1), numbers, skip);
        uint64_t row = skip;
        ingest_checks::read_nested({pages.begin(), pages.end()}, reader, 4, 10, [&] (const parquet::cell& c) {
            std::string expected = nested::number(row * 30000);
            for (uint32_t i = 0; i < row * 30000; ++i) {
                expected += nested::number(4) + nested::number(i);
            }
            BOOST_CHECK(std::string_view(c.data, std::max(c.size, 0)) == expected);
            ++row;
        });
        BOOST_CHECK_EQUAL(row, 6);
    }
}

// A quick version of the fuzzer, with the same inputs each time.
BOOST_AUTO_TEST_CASE(test_parquet_random_changes) {
    std::mt19937 rnd(3);
    auto files = parquet_files(resources / "same_rows");
    for (auto& path : parquet_files(resources / "nested")) {
        files.push_back(std::move(path));
    }
    for (const auto& path : files) {
        const auto original = read_file(path);
        BOOST_REQUIRE_NO_THROW(ingest_checks::check_parquet(original));
        for (int round = 0; round < 40; ++round) {
            auto file = original;
            for (unsigned n = 1 + rnd() % 8; n > 0; --n) {
                // Leave the size of the footer alone, or nothing else is read.
                file[rnd() % (file.size() - 8)] = rnd() % 2 ? char(rnd()) : char(0xff);
            }
            BOOST_REQUIRE_NO_THROW(ingest_checks::check_parquet(file));
        }
    }
}

BOOST_AUTO_TEST_CASE(test_machine_addresses) {
    for (const char* a : {"127.0.0.1", "127.8.9.1", "0.0.0.0", "0.1.2.3", "169.254.169.254", "169.254.0.1", "100.100.100.200", "168.63.129.16",
            "::", "::1", "::ffff:127.0.0.1", "::ffff:169.254.169.254", "::127.0.0.1", "64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "fe80::1", "febf::1", "fd00:ec2::254"}) {
        BOOST_CHECK_MESSAGE(ingest::is_machine_address(seastar::net::inet_address(a)), a);
    }
    for (const char* a : {"10.0.0.1", "172.17.0.2", "192.168.1.1", "8.8.8.8", "128.0.0.1", "1.0.0.0", "169.253.1.1", "169.255.1.1", "100.100.100.201", "168.63.129.17",
            "::ffff:10.0.0.1", "64:ff9b::808:808", "2001:db8::1", "fec0::1", "fd00::1", "::1:0:0:0"}) {
        BOOST_CHECK_MESSAGE(!ingest::is_machine_address(seastar::net::inet_address(a)), a);
    }
}
