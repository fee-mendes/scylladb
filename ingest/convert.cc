/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/convert.hh"

#include <charconv>
#include <chrono>

#include "types/json_utils.hh"
#include "utils/bit_cast.hh"
#include "utils/chunked_string.hh"
#include "utils/managed_bytes.hh"
#include "utils/rjson.hh"
#include "utils/utf8.hh"

namespace ingest {

template <typename T>
static bool parse_int(std::string_view s, char*& out) {
    T v;
    if (!s.empty() && s.front() == '+') {
        s.remove_prefix(1);
    }
    auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc() || p != s.data() + s.size()) {
        return false;
    }
    write_be_int(out, v);
    return true;
}

static bool parse_digits(const char* p, unsigned n, int& v) {
    v = 0;
    for (unsigned i = 0; i < n; ++i) {
        const unsigned d = uint8_t(p[i]) - '0';
        if (d > 9) {
            return false;
        }
        v = v * 10 + d;
    }
    return true;
}

bool is_nested(const abstract_type& type) {
    using kind = abstract_type::kind;
    switch (type.get_kind()) {
    case kind::list:
    case kind::set:
    case kind::map:
    case kind::tuple:
    case kind::user:
    case kind::vector:
        return true;
    default:
        return false;
    }
}

std::optional<bytes> convert_nested(const abstract_type& type, std::string_view s) {
    try {
        auto value = from_json_object(type, rjson::parse(s));
        type.validate(value);
        return value;
    } catch (...) {
        return std::nullopt;
    }
}

// YYYY-MM-DD[(T| )HH:MM[:SS[.f]]][Z|(+|-)HH[[:]MM]], in UTC if it has no
// offset. Digits after the milliseconds are dropped. Other forms go through
// the CQL parser, which is far slower.
static bool parse_utc_timestamp(std::string_view s, int64_t& ms) {
    int y, mo, d, h = 0, mi = 0, sec = 0, milli = 0, offset = 0;
    const char* p = s.data();
    const char* const end = p + s.size();
    // Two digits after `separator`.
    auto two = [&] (char separator, int& v) {
        if (end - p < 3 || *p != separator || !parse_digits(p + 1, 2, v)) {
            return false;
        }
        p += 3;
        return true;
    };
    if (s.size() < 10 || !parse_digits(p, 4, y)) {
        return false;
    }
    p += 4;
    if (!two('-', mo) || !two('-', d)) {
        return false;
    }
    if (p != end && (*p == ' ' || *p == 'T')) {
        if (!two(*p, h) || !two(':', mi)) {
            return false;
        }
        if (p != end && *p == ':') {
            if (!two(':', sec)) {
                return false;
            }
            if (p != end && *p == '.') {
                const char* const from = ++p;
                for (int unit = 100; p != end && *p >= '0' && *p <= '9'; ++p, unit /= 10) {
                    milli += (*p - '0') * unit;
                }
                if (p == from || p - from > 9) {
                    return false;
                }
            }
        }
        if (p != end && *p == 'Z') {
            ++p;
        } else if (p != end && (*p == '+' || *p == '-')) {
            const bool negative = *p == '-';
            int oh, om = 0;
            if (!two(*p, oh)) {
                return false;
            }
            if (p != end) {
                if (*p == ':') {
                    ++p;
                }
                if (end - p != 2 || !parse_digits(p, 2, om)) {
                    return false;
                }
                p += 2;
            }
            if (oh > 18 || om > 59) {
                return false;
            }
            offset = (oh * 60 + om) * (negative ? -1 : 1);
        }
    }
    if (p != end) {
        return false;
    }
    const auto date = std::chrono::year_month_day(std::chrono::year(y), std::chrono::month(mo), std::chrono::day(d));
    if (!date.ok() || h > 23 || mi > 59 || sec > 59) {
        return false;
    }
    const int64_t days = std::chrono::sys_days(date).time_since_epoch().count();
    ms = (((days * 24 + h) * 60 + mi - offset) * 60 + sec) * 1000 + milli;
    return true;
}

static bool parse_uuid(std::string_view s, char*& out) {
    if (s.size() != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-') {
        return false;
    }
    auto nibble = [] (char c) -> int {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        c |= 0x20;
        return c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
    };
    for (size_t i = 0; i < s.size();) {
        if (s[i] == '-') {
            ++i;
            continue;
        }
        const int hi = nibble(s[i]), lo = nibble(s[i + 1]);
        if (hi < 0 || lo < 0) {
            return false;
        }
        *out++ = char((hi << 4) | lo);
        i += 2;
    }
    return true;
}

bool convert(const column_target& c, std::string_view s, char*& out) {
    using kind = abstract_type::kind;
    switch (c.kind) {
    case kind::int32:
        return parse_int<int32_t>(s, out);
    case kind::long_kind:
        return parse_int<int64_t>(s, out);
    case kind::short_kind:
        return parse_int<int16_t>(s, out);
    case kind::byte:
        return parse_int<int8_t>(s, out);
    case kind::utf8:
        if (!utils::utf8::validate(reinterpret_cast<const uint8_t*>(s.data()), s.size())) {
            return false;
        }
        std::memcpy(out, s.data(), s.size());
        out += s.size();
        return true;
    case kind::double_kind: {
        double v;
        auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
        if (ec == std::errc() && p == s.data() + s.size()) {
            write_be_int(out, std::bit_cast<uint64_t>(v));
            return true;
        }
        // from_string() accepts more, like a plus sign.
        break;
    }
    case kind::float_kind: {
        float v;
        auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
        if (ec == std::errc() && p == s.data() + s.size()) {
            write_be_int(out, std::bit_cast<uint32_t>(v));
            return true;
        }
        // from_string() accepts more, like a plus sign.
        break;
    }
    case kind::uuid:
        return parse_uuid(s, out);
    case kind::timestamp: {
        int64_t ms;
        if (parse_utc_timestamp(s, ms)) {
            write_be_int(out, ms);
            return true;
        }
        break;
    }
    default:
        break;
    }
    if (s.empty() || is_nested(*c.type)) {
        // from_string() aborts for some of the nested types. It takes an empty text as an
        // empty value, which is not useful here.
        return c.kind == kind::ascii || c.kind == kind::bytes;
    }
    try {
        const managed_bytes v = c.type->from_string(s);
        if (v.size() > std::max<size_t>(s.size(), 16)) {
            return false;
        }
        const bytes linear = to_bytes(v);
        std::memcpy(out, linear.data(), linear.size());
        out += linear.size();
        return true;
    } catch (...) {
        return false;
    }
}

uint64_t order_prefix(const column_target& c, const char* p, size_t n) {
    using kind = abstract_type::kind;
    uint64_t v = 0;
    switch (c.kind) {
    case kind::int32:
        v = uint64_t(net::ntoh(read_unaligned<uint32_t>(p)) ^ (uint32_t(1) << 31)) << 32;
        break;
    case kind::long_kind:
    case kind::timestamp:
        v = net::ntoh(read_unaligned<uint64_t>(p)) ^ (uint64_t(1) << 63);
        break;
    case kind::utf8:
    case kind::ascii:
    case kind::bytes: {
        char b[8] = {};
        std::memcpy(b, p, std::min<size_t>(n, 8));
        v = net::ntoh(read_unaligned<uint64_t>(b));
        break;
    }
    default:
        return 0;
    }
    return c.reversed ? ~v : v;
}

} // namespace ingest
