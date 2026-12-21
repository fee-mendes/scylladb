/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/ingest_checks.hh"

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <rapidjson/document.h>

#include "ingest/json_parser.hh"
#include "ingest/parquet.hh"
#include "ingest/parquet_nested.hh"

namespace ingest_checks {

static void require(bool ok, const char* what) {
    if (!ok) {
        throw std::logic_error(what);
    }
}

void read_nested(const std::vector<std::span<const parquet_page>>& leaves, ingest::parquet::nested_reader& reader, uint32_t batch, uint64_t max_rows,
        const std::function<void(const ingest::parquet::cell&)>& f) {
    using namespace ingest::parquet;
    std::vector<size_t> next(reader.leaves().size());
    std::vector<uint64_t> skip(next.size());
    // As a page may go away once the next one is asked for, use only one buffer.
    std::vector<std::vector<char>> pages(next.size());
    std::vector<cell> cells(batch);
    for (uint64_t done = 0; done < max_rows;) {
        for (size_t i = 0; i < next.size(); ++i) {
            auto& leaf = reader.leaves()[i];
            const auto& from = leaves.at(leaf.decoder().column().leaf);
            while (!leaf.rows()) {
                if (leaf.finished()) {
                    return;
                }
                if (!leaf.decoder().remaining()) {
                    leaf.detach();
                    if (next[i] == from.size()) {
                        leaf.finish();
                        continue;
                    }
                    const auto& p = from[next[i]++];
                    if (p.header.type != page_header::kind::dictionary && leaf.skip_page(p.header)) {
                        continue;
                    }
                    std::ranges::fill(pages[i], 'z');
                    // Of the exact size, so that a sanitizer sees any read past it.
                    pages[i] = std::vector<char>(p.data.begin(), p.data.end());
                    if (p.header.type == page_header::kind::dictionary) {
                        leaf.decoder().set_dictionary(p.header, pages[i].data());
                    } else {
                        leaf.decoder().start_page(p.header, pages[i].data());
                    }
                    continue;
                }
                leaf.fill();
            }
        }
        const uint32_t n = std::min(batch, reader.rows());
        reader.read(n, cells.data());
        for (uint32_t i = 0; i < n; ++i) {
            f(cells[i]);
        }
        done += n;
    }
}

// Decompresses a page at once and in steps, which must give the same.
static void decompress(const ingest::parquet::page_header& h, ingest::parquet::codec codec, const char* from, char* to) {
    using namespace ingest::parquet;
    std::vector<char> stepwise(h.uncompressed_size);
    bool done = true;
    try {
        decompress_page(h, codec, from, stepwise.data(), [] {});
    } catch (const error&) {
        // Damaged pages may be accepted by only one of them.
        done = false;
    }
    decompress_page(h, codec, from, to);
    if (done && !std::equal(stepwise.begin(), stepwise.end(), to)) {
        throw std::logic_error("a page differs if it's decompressed in steps");
    }
}

std::vector<parquet_page> read_pages(std::string_view file, const ingest::parquet::column_chunk& chunk, size_t max_size) {
    using namespace ingest::parquet;
    std::vector<parquet_page> pages;
    const char* p = file.data() + chunk.start;
    const char* const end = p + chunk.size;
    while (p < end) {
        parquet_page page{parse_page_header(p, end - p), {}};
        p += page.header.header_size;
        if (page.header.size > size_t(end - p)) {
            throw truncated_error();
        }
        if (page.header.uncompressed_size > max_size) {
            break;
        }
        max_size -= page.header.uncompressed_size;
        const char* const data = std::exchange(p, p + page.header.size);
        if (page.header.type != page_header::kind::other) {
            page.data.resize(page.header.uncompressed_size);
            decompress(page.header, chunk.compression, data, page.data.data());
            pages.push_back(std::move(page));
        }
    }
    return pages;
}

// Keeps the compiler from dropping reads whose only purpose is to be checked.
static volatile unsigned sink;

static void decode_column(std::string_view file, const ingest::parquet::column_info& column, const ingest::parquet::column_chunk& chunk,
        uint64_t rows, ingest::parquet::target to) {
    using namespace ingest::parquet;
    // Limits on what a small file can make the test do.
    constexpr uint64_t max_rows = 200'000;
    constexpr size_t max_page = 4 << 20;

    column_decoder decoder(column, to, [] (std::string_view s, char*& out) {
        const size_t n = std::min<size_t>(s.size(), 16);
        if (n) {
            std::memcpy(out, s.data(), n);
        }
        out += n;
        return n % 3 != 0;
    });
    const char* p = file.data() + chunk.start;
    const char* const end = p + chunk.size;
    std::unique_ptr<char[]> page;
    std::vector<cell> cells(777);
    rows = std::min(rows, max_rows);
    for (uint64_t done = 0; done < rows && p < end;) {
        const auto h = parse_page_header(p, end - p);
        p += h.header_size;
        if (h.size > size_t(end - p)) {
            throw truncated_error();
        }
        if (h.uncompressed_size > max_page) {
            return;
        }
        if (h.type != page_header::kind::other) {
            // Of the exact size, so that a sanitizer sees any read past it.
            page.reset(new char[h.uncompressed_size]);
            decompress(h, chunk.compression, p, page.get());
        }
        p += h.size;
        if (h.type == page_header::kind::dictionary) {
            decoder.set_dictionary(h, page.get());
        } else if (h.type != page_header::kind::other) {
            decoder.start_page(h, page.get());
            if (decoder.remaining() > 5) {
                decoder.read(5, nullptr);
                done += 5;
            }
            while (decoder.remaining() && done < max_rows) {
                const uint32_t n = std::min<uint32_t>(decoder.remaining(), cells.size());
                decoder.read(n, cells.data());
                done += n;
                for (uint32_t i = 0; i < n; ++i) {
                    for (int32_t k = 0; k < cells[i].size; ++k) {
                        sink = sink + cells[i].data[k];
                    }
                }
            }
        }
    }
}

// A type that takes whatever the column holds. `to` goes to all leaves, and
// `variant` picks one of the types that a list or structure can become.
static ingest::parquet::cql_shape natural_shape(const ingest::parquet::schema_node& n, ingest::parquet::target to, unsigned variant, bool element = false) {
    using namespace ingest::parquet;
    using k = cql_shape::kind;
    cql_shape x;
    auto make_list = [&] (cql_shape of) {
        x.type = variant % 3 == 0 ? k::list : variant % 3 == 1 ? k::set : k::vector;
        x.children.push_back(std::move(of));
        x.dimension = 2;
        x.fixed_size = variant % 2 ? 4 : 0;
        x.compare = [] (std::string_view a, std::string_view b) { return a <=> b; };
        return x;
    };
    if (n.repeats == repetition::repeated && !element) {
        return make_list(natural_shape(n, to, variant, true));
    }
    if (n.children.empty()) {
        x.to = to;
        x.parse_text = [] (std::string_view, char*&) { return false; };
        return x;
    }
    if (n.children.size() == 1 && n.children[0].repeats == repetition::repeated && (n.logical == logical_type::list || n.logical == logical_type::map)) {
        const auto& r = n.children[0];
        if (n.logical == logical_type::map && r.children.size() == 2) {
            x.type = k::map;
            x.compare = [] (std::string_view a, std::string_view b) { return a <=> b; };
            x.children.push_back(natural_shape(r.children[0], to, variant));
            x.children.push_back(natural_shape(r.children[1], to, variant));
            return x;
        }
        const bool only_element = r.children.size() == 1 && r.children[0].repeats != repetition::repeated && r.name != "array";
        return make_list(only_element ? natural_shape(r.children[0], to, variant) : natural_shape(r, to, variant, true));
    }
    x.type = variant % 2 ? k::user : k::tuple;
    for (const auto& c : n.children) {
        x.children.push_back(natural_shape(c, to, variant));
        x.field_names.push_back(c.name);
    }
    return x;
}

static void check_nested_column(std::string_view file, const ingest::parquet::schema_node& column, const ingest::parquet::row_group& group) {
    using namespace ingest::parquet;
    std::vector<std::vector<parquet_page>> pages(group.columns.size());
    std::vector<std::span<const parquet_page>> leaves(pages.size());
    auto load = [&] (this auto&& self, const schema_node& n) -> void {
        if (n.children.empty()) {
            try {
                pages[n.leaf] = read_pages(file, group.columns[n.leaf], 4 << 20);
            } catch (const error&) {
                // The pages before the bad one are of no use either.
            }
            leaves[n.leaf] = pages[n.leaf];
        }
        for (const auto& c : n.children) {
            self(c);
        }
    };
    load(column);
    for (const auto to : {target::int32, target::text, target::blob, target::float32, target::decimal, target::timestamp, target::from_text}) {
        for (unsigned variant = 0; variant < 6; ++variant) {
            try {
                const uint64_t skip = variant == 4 ? 3 : 0;
                nested_reader reader(column, natural_shape(column, to, variant), skip);
                read_nested(leaves, reader, variant == 5 ? 1 : 777, 100'000, [] (const cell& c) {
                    for (int32_t k = 0; k < c.size; ++k) {
                        sink = sink + c.data[k];
                    }
                });
            } catch (const error&) {
                // Refusing the input is fine.
            }
        }
    }
}

void check_parquet(std::string_view file) {
    using namespace ingest::parquet;
    if (file.size() < 12 || !file.ends_with("PAR1")) {
        return;
    }
    uint32_t footer;
    std::memcpy(&footer, file.data() + file.size() - 8, sizeof(footer));
    if (footer > file.size() - 8) {
        return;
    }
    file_metadata m;
    try {
        m = parse_footer(file.data() + file.size() - 8 - footer, footer, file.size());
    } catch (const error&) {
        return;
    }
    for (const auto& g : m.groups) {
        for (const auto& c : m.columns) {
            if (c.nested) {
                check_nested_column(file, c, g);
                continue;
            }
            for (int t = 0; t <= int(target::from_text); ++t) {
                try {
                    decode_column(file, c, g.columns[c.leaf], g.rows, target(t));
                } catch (const error&) {
                    // Refusing the input is fine.
                }
            }
        }
    }
}

static ingest::json::state simple_state(std::string_view text) {
    ingest::json::state s;
    bool escaped = false;
    for (const char c : text) {
        if (escaped) {
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else if (c == '"') {
            s.in_string = !s.in_string;
        } else if (!s.in_string) {
            s.depth += (c == '{' || c == '[') - (c == '}' || c == ']');
        }
    }
    return s;
}

// A backslash outside a string is never valid, and then the result doesn't matter.
static bool has_backslash_outside_string(std::string_view text) {
    bool in_string = false;
    for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '\\') {
            if (!in_string) {
                return true;
            }
            ++i;
        } else if (text[i] == '"') {
            in_string = !in_string;
        }
    }
    return false;
}

static void check_summaries(std::string_view text) {
    using namespace ingest::json;
    if (text.empty() || has_backslash_outside_string(text)) {
        return;
    }
    const auto expected = simple_state(text);
    const auto whole = summarize(text.data(), text.size(), false).apply({});
    require(whole.in_string == expected.in_string && whole.depth == expected.depth, "wrong state at the end of the text");

    // Any split must give the same result.
    const size_t cut = uint8_t(text[text.size() / 2]) * text.size() / 256;
    size_t backslashes = 0;
    while (backslashes < cut && text[cut - backslashes - 1] == '\\') {
        ++backslashes;
    }
    const auto first = summarize(text.data(), cut, false);
    const auto second = summarize(text.data() + cut, text.size() - cut, backslashes & 1);
    const auto joined = second.apply(first.apply({}));
    require(joined.in_string == expected.in_string && joined.depth == expected.depth, "wrong state after a split");
}

void check_json(std::string_view text) {
    using namespace ingest::json;
    check_summaries(text);

    static const std::array<std::string, 5> names = {"a", "b", "key", "q\"x", "\xc3\xa9"};
    // The parser learns the order of the keys, so keep it between calls.
    static object_parser parser(std::vector<std::string>(names.begin(), names.end()));
    std::array<value, names.size()> values;
    const char* p = text.data();
    const char* problem = nullptr;
    const auto status = parser.parse(p, text.data() + text.size(), values, problem);

    rapidjson::Document doc;
    doc.Parse<rapidjson::kParseStopWhenDoneFlag | rapidjson::kParseNanAndInfFlag | rapidjson::kParseNumbersAsStringsFlag>(text.data(), text.size());
    if (text.empty() || text[0] != '{' || doc.HasParseError() || !doc.IsObject()) {
        return;
    }
    if (status != object_parser::status::ok) {
        // RapidJSON takes any nesting and more spellings of infinity, and
        // stops at a zero byte.
        int depth = 0, deepest = 0;
        for (const char c : text) {
            depth += c == '{' || c == '[';
            deepest = std::max(deepest, depth);
        }
        require(deepest > 60 || text.contains("Inf") || text.contains("NaN") || text.contains('\0'), "valid JSON refused");
        return;
    }
    for (size_t i = 0; i < names.size(); ++i) {
        const rapidjson::Value* expected = nullptr;
        for (const auto& m : doc.GetObject()) {
            const std::string_view key(m.name.GetString(), m.name.GetStringLength());
            if (key == names[i] || key == '"' + names[i] + '"') {
                expected = &m.value; // the last one counts
            }
        }
        using kind = value::kind;
        const auto& v = values[i];
        if (!expected) {
            require(v.type == kind::missing, "value for a missing key");
        } else if (expected->IsNull()) {
            require(v.type == kind::null, "null expected");
        } else if (expected->IsBool()) {
            require(v.type == kind::boolean, "boolean expected");
        } else if (expected->IsObject() || expected->IsArray()) {
            require(v.type == kind::nested, "nested value expected");
        } else {
            require(v.type == kind::string || v.type == kind::number, "string or number expected");
            std::string got;
            if (v.escaped) {
                require(unescape(v.text, got), "valid escape sequence refused");
            } else {
                got = v.text;
            }
            require(got == std::string_view(expected->GetString(), expected->GetStringLength()), "wrong value");
        }
    }
}

} // namespace ingest_checks
