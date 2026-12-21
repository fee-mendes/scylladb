/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "ingest/simd_block.hh"

/// Parsing of rows that are JSON objects. The input is untrusted.
namespace ingest::json {

/// A position in JSON text. The depth counts open brackets.
struct state {
    bool in_string = false;
    int64_t depth = 0;
};

/// The effect of a piece of text on the state before it, which needs not be known.
struct summary {
    bool odd_quotes = false;
    int64_t depth_change = 0; // if the piece starts outside a string
    int64_t depth_change_in_string = 0; // if it starts inside one

    state apply(state s) const noexcept {
        return {s.in_string != odd_quotes, s.depth + (s.in_string ? depth_change_in_string : depth_change)};
    }
};

/// `escaped` is whether the first character follows a backslash that escapes it.
inline summary summarize(const char* data, size_t len, bool escaped) noexcept {
    summary r;
    uint64_t in_string = 0; // all ones if inside, taking the start as outside
    uint64_t carry = escaped;
    auto block = [&] (const char* p, uint64_t valid) {
        const simd_block b(p);
        uint64_t backslash = b.equal('\\') & valid;
        uint64_t escaped_chars = carry;
        carry = 0;
        backslash &= ~escaped_chars;
        while (backslash) {
            // Each step handles one backslash that is not itself escaped.
            const uint64_t bit = backslash & -backslash;
            const uint64_t next = bit << 1;
            carry = !next;
            escaped_chars |= next;
            backslash &= ~(bit | next);
        }
        const uint64_t quotes = b.equal('"') & ~escaped_chars & valid;
        const uint64_t inside = simd_block::prefix_xor(quotes) ^ in_string;
        in_string = uint64_t(int64_t(inside) >> 63);
        const uint64_t open = b.equal_folded('{') & valid, close = b.equal_folded('}') & valid;
        r.depth_change += std::popcount(open & ~inside) - std::popcount(close & ~inside);
        r.depth_change_in_string += std::popcount(open & inside) - std::popcount(close & inside);
    };
    size_t i = 0;
    for (; i + simd_block::size <= len; i += simd_block::size) {
        block(data + i, ~uint64_t(0));
    }
    if (const size_t rest = len - i) {
        char tail[simd_block::size] = {};
        std::memcpy(tail, data + i, rest);
        block(tail, (uint64_t(1) << rest) - 1);
    }
    r.odd_quotes = in_string != 0;
    return r;
}

inline bool is_space(char c) noexcept {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t';
}

/// Appends the characters that the contents of a JSON string stand for.
/// Returns false if an escape sequence is malformed.
inline bool unescape(std::string_view s, std::string& out) {
    auto hex4 = [&] (size_t at, uint32_t& v) {
        if (at + 4 > s.size()) {
            return false;
        }
        v = 0;
        for (size_t i = at; i < at + 4; ++i) {
            const char c = s[i], l = c | 0x20;
            const int d = c >= '0' && c <= '9' ? c - '0' : l >= 'a' && l <= 'f' ? l - 'a' + 10 : -1;
            if (d < 0) {
                return false;
            }
            v = v * 16 + d;
        }
        return true;
    };
    for (size_t i = 0; i < s.size();) {
        if (s[i] != '\\') {
            const size_t end = std::min(s.find('\\', i), s.size());
            out.append(s, i, end - i);
            i = end;
            continue;
        }
        if (++i == s.size()) {
            return false;
        }
        switch (s[i++]) {
        case '"': out += '"'; break;
        case '\\': out += '\\'; break;
        case '/': out += '/'; break;
        case 'b': out += '\b'; break;
        case 'f': out += '\f'; break;
        case 'n': out += '\n'; break;
        case 'r': out += '\r'; break;
        case 't': out += '\t'; break;
        case 'u': {
            uint32_t c, low;
            if (!hex4(i, c)) {
                return false;
            }
            i += 4;
            if (c >= 0xd800 && c < 0xe000) {
                if (c >= 0xdc00 || s.substr(i, 2) != "\\u" || !hex4(i + 2, low) || low < 0xdc00 || low >= 0xe000) {
                    return false; // half of a surrogate pair
                }
                i += 6;
                c = 0x10000 + ((c - 0xd800) << 10) + (low - 0xdc00);
            }
            if (c < 0x80) {
                out += char(c);
            } else if (c < 0x800) {
                out += char(0xc0 | (c >> 6));
                out += char(0x80 | (c & 0x3f));
            } else if (c < 0x10000) {
                out += char(0xe0 | (c >> 12));
                out += char(0x80 | ((c >> 6) & 0x3f));
                out += char(0x80 | (c & 0x3f));
            } else {
                out += char(0xf0 | (c >> 18));
                out += char(0x80 | ((c >> 12) & 0x3f));
                out += char(0x80 | ((c >> 6) & 0x3f));
                out += char(0x80 | (c & 0x3f));
            }
            break;
        }
        default:
            return false;
        }
    }
    return true;
}

struct value {
    enum class kind : uint8_t { missing, null, string, number, boolean, nested };
    kind type = kind::missing;
    bool escaped = false; // a string that needs unescape()
    std::string_view text; // without the quotes of a string
};

/// Finds the values of known keys in JSON objects. Rows tend to have the same
/// keys in the same order, so each key is first compared with the one that was
/// in its place in the previous row.
class object_parser {
    std::vector<std::string> _names;
    std::vector<uint32_t> _order;
    std::string _key;
public:
    enum class status { ok, incomplete, malformed };

    explicit object_parser(std::vector<std::string> names) : _names(std::move(names)) {}

    /// Parses the object at p and moves p past it. values[i] becomes the value
    /// of names[i], the last one if the key repeats. `problem` is set if the
    /// object is well formed but has an unknown key.
    status parse(const char*& p, const char* const end, std::span<value> values, const char*& problem) {
        std::fill(values.begin(), values.end(), value());
        const char* q = p;
        if (q == end) {
            return status::incomplete;
        }
        if (*q++ != '{') {
            return status::malformed;
        }
        if (!skip_space(q, end)) {
            return status::incomplete;
        }
        if (*q == '}') {
            p = q + 1;
            return status::ok;
        }
        for (size_t place = 0;; ++place) {
            uint32_t column;
            if (const auto s = parse_key(q, end, place, column); s != status::ok) {
                return s;
            }
            if (!skip_space(q, end)) {
                return status::incomplete;
            }
            if (*q++ != ':') {
                return status::malformed;
            }
            if (!skip_space(q, end)) {
                return status::incomplete;
            }
            value v;
            if (const auto s = parse_value(q, end, v); s != status::ok) {
                return s;
            }
            if (column == unknown) {
                problem = "unknown column";
            } else {
                values[column] = v;
            }
            if (!skip_space(q, end)) {
                return status::incomplete;
            }
            const char c = *q++;
            if (c == '}') {
                p = q;
                return status::ok;
            }
            if (c != ',') {
                return status::malformed;
            }
            if (!skip_space(q, end)) {
                return status::incomplete;
            }
        }
    }

private:
    static constexpr uint32_t unknown = ~uint32_t(0);

    static bool skip_space(const char*& p, const char* end) noexcept {
        while (p != end && is_space(*p)) {
            ++p;
        }
        return p != end;
    }

    // Moves p, which is after the opening quote, past the closing one.
    static status parse_string(const char*& p, const char* const end, std::string_view& text, bool& escaped) noexcept {
        const char* const start = p;
        const char* q = p;
        escaped = false;
        while (true) {
            q = find_special(q, end);
            if (q == end) {
                return status::incomplete;
            }
            if (*q == '"') {
                text = {start, size_t(q - start)};
                p = q + 1;
                return status::ok;
            }
            if (*q != '\\') {
                return status::malformed; // a control character
            }
            escaped = true;
            if (end - q < 2) {
                return status::incomplete;
            }
            if (uint8_t(q[1]) < 0x20) {
                return status::malformed;
            }
            q += 2;
        }
    }

    // The first quote, backslash or control character in [p, end).
    static const char* find_special(const char* p, const char* end) noexcept {
#if defined(__aarch64__)
        for (; end - p >= 16; p += 16) {
            const uint8x16_t v = vld1q_u8(reinterpret_cast<const uint8_t*>(p));
            const uint8x16_t m = vorrq_u8(vorrq_u8(vceqq_u8(v, vdupq_n_u8('"')), vceqq_u8(v, vdupq_n_u8('\\'))), vcltq_u8(v, vdupq_n_u8(0x20)));
            const uint64_t bits = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(m), 4)), 0);
            if (bits) {
                return p + std::countr_zero(bits) / 4;
            }
        }
#elif defined(__x86_64__)
        for (; end - p >= 16; p += 16) {
            const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
            const __m128i control = _mm_cmpeq_epi8(_mm_min_epu8(v, _mm_set1_epi8(0x1f)), v);
            const __m128i m = _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(v, _mm_set1_epi8('"')), _mm_cmpeq_epi8(v, _mm_set1_epi8('\\'))), control);
            if (const unsigned bits = _mm_movemask_epi8(m)) {
                return p + std::countr_zero(bits);
            }
        }
#endif
        while (p != end && *p != '"' && *p != '\\' && uint8_t(*p) >= 0x20) {
            ++p;
        }
        return p;
    }

    status parse_key(const char*& p, const char* const end, size_t place, uint32_t& column) {
        if (place < _order.size() && _order[place] != unknown) {
            const std::string& name = _names[_order[place]];
            const size_t n = name.size();
            if (size_t(end - p) >= n + 2 && p[0] == '"' && p[n + 1] == '"' && std::memcmp(p + 1, name.data(), n) == 0) {
                // A name that needs escapes in JSON never gets here, as
                // remember() leaves it out.
                p += n + 2;
                column = _order[place];
                return status::ok;
            }
        }
        if (*p != '"') {
            return status::malformed;
        }
        ++p;
        std::string_view text;
        bool escaped;
        if (const auto s = parse_string(p, end, text, escaped); s != status::ok) {
            return s;
        }
        if (escaped) {
            _key.clear();
            if (!unescape(text, _key)) {
                return status::malformed;
            }
            text = _key;
        }
        column = find(text);
        if (column == unknown && text.size() >= 2 && text.front() == '"' && text.back() == '"') {
            // SELECT JSON puts names with upper case letters in quotes.
            column = find(text.substr(1, text.size() - 2));
        }
        remember(place, column);
        return status::ok;
    }

    uint32_t find(std::string_view name) const noexcept {
        for (uint32_t i = 0; i < _names.size(); ++i) {
            if (_names[i] == name) {
                return i;
            }
        }
        return unknown;
    }

    void remember(size_t place, uint32_t column) {
        if (place >= _names.size()) {
            return;
        }
        if (_order.size() <= place) {
            _order.resize(place + 1, unknown);
        }
        if (column != unknown) {
            const auto& n = _names[column];
            if (find_special(n.data(), n.data() + n.size()) != n.data() + n.size()) {
                column = unknown;
            }
        }
        _order[place] = column;
    }

    static bool is_number(std::string_view s) noexcept {
        const char* p = s.data();
        const char* const end = p + s.size();
        auto digits = [&] {
            const char* const from = p;
            while (p != end && *p >= '0' && *p <= '9') {
                ++p;
            }
            return p != from;
        };
        if (p != end && *p == '-') {
            ++p;
        }
        if (p != end && *p == '0') {
            ++p;
        } else if (!digits()) {
            return false;
        }
        if (p != end && *p == '.') {
            ++p;
            if (!digits()) {
                return false;
            }
        }
        if (p != end && (*p | 0x20) == 'e') {
            ++p;
            if (p != end && (*p == '+' || *p == '-')) {
                ++p;
            }
            if (!digits()) {
                return false;
            }
        }
        return p == end;
    }

    static status parse_scalar(const char*& p, const char* const end, value& v) noexcept {
        const char* const start = p;
        while (p != end && *p != ',' && *p != '}' && *p != ']' && !is_space(*p)) {
            ++p;
        }
        if (p == end) {
            return status::incomplete;
        }
        v.text = {start, size_t(p - start)};
        if (is_number(v.text)) {
            v.type = value::kind::number;
        } else if (v.text == "null") {
            v.type = value::kind::null;
        } else if (v.text == "true" || v.text == "false") {
            v.type = value::kind::boolean;
        } else if (v.text == "NaN" || v.text == "Infinity" || v.text == "-Infinity") {
            v.type = value::kind::number; // not JSON, but common
        } else {
            return status::malformed;
        }
        return status::ok;
    }

    static status parse_value(const char*& p, const char* const end, value& v) noexcept {
        if (*p == '"') {
            ++p;
            v.type = value::kind::string;
            return parse_string(p, end, v.text, v.escaped);
        }
        if (*p != '{' && *p != '[') {
            return parse_scalar(p, end, v);
        }
        // Only the brackets, strings and scalars are checked here. A column
        // that takes nested values parses the text again.
        const char* const start = p;
        uint64_t objects = 0; // bit i is whether the bracket at depth i is a {
        unsigned depth = 0;
        do {
            const char c = *p;
            if (c == '{' || c == '[') {
                if (depth == 64) {
                    return status::malformed;
                }
                objects = (objects << 1) | (c == '{');
                ++depth;
                ++p;
            } else if (c == '}' || c == ']') {
                if ((objects & 1) != (c == '}')) {
                    return status::malformed;
                }
                objects >>= 1;
                --depth;
                ++p;
            } else if (c == '"') {
                ++p;
                std::string_view text;
                bool escaped;
                if (const auto s = parse_string(p, end, text, escaped); s != status::ok) {
                    return s;
                }
            } else if (c == ',' || c == ':' || is_space(c)) {
                ++p;
            } else {
                value ignored;
                const char* const colon = p;
                if (const auto s = parse_scalar(p, end, ignored); s != status::ok || p == colon) {
                    return s == status::ok ? status::malformed : s;
                }
            }
            if (p == end && depth) {
                return status::incomplete;
            }
        } while (depth);
        v.type = value::kind::nested;
        v.text = {start, size_t(p - start)};
        return status::ok;
    }
};

} // namespace ingest::json
