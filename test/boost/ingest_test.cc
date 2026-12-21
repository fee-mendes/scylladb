/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#define BOOST_TEST_MODULE ingest

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <random>
#include <string>
#include <vector>

#include "ingest/convert.hh"
#include "ingest/csv_scanner.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/tuple.hh"
#include "types/types.hh"
#include "types/vector.hh"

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

// The scanner and convert() have fast paths of their own, which must agree with CQL.
BOOST_AUTO_TEST_CASE(test_convert) {
    const std::vector<std::string> texts = {"", "0", "1", "-1", "+7", "127", "128", "-128", "-129", "32767", "32768", "2147483647", "2147483648",
            "9223372036854775807", "9223372036854775808", "1.5", "-0.0", "1e10", "1e400", "nan", "x", " 1", "1 ", "0x1f", "1f", "abc", "true", "FALSE",
            "2025-04-05", "2025-04-05 21:39", "2025-04-05T21:39:21.366Z", "2025-04-05 21:39:21+02:00", "1960-02-29 23:59:59.999+05", "2025-02-30",
            "2025-13-01", "21:39:21", "21:39:21.123456789", "127.0.0.1", "2001:db8::257a", "301850c5-a38f-d547-923a-736994e3bf91",
            "301850c5-a38f-1547-923a-736994e3bf91", "301850c5", "1h2m3s", "\xc3\xa9", "\xff"};
    const std::vector<data_type> types = {ascii_type, utf8_type, bytes_type, boolean_type, byte_type, short_type, int32_type, long_type, varint_type,
            decimal_type, float_type, double_type, uuid_type, timeuuid_type, timestamp_type, simple_date_type, time_type, inet_addr_type, duration_type};
    for (const auto& type : types) {
        BOOST_REQUIRE(!ingest::is_nested(*type));
        const ingest::column_target column{.kind = type->get_kind(), .type = type, .reversed = false, .field = 0};
        for (const auto& text : texts) {
            std::optional<bytes> expected;
            try {
                // from_string() makes an empty value of all types, which a file can't have.
                if (!text.empty() || type == ascii_type || type == utf8_type || type == bytes_type) {
                    expected = to_bytes(type->from_string(text));
                    type->validate(*expected);
                }
            } catch (...) {
                expected.reset();
            }
            std::vector<char> found(std::max<size_t>(text.size(), 16));
            char* end = found.data();
            const bool valid = ingest::convert(column, text, end);
            BOOST_TEST_CONTEXT(type->cql3_type_name() << " from '" << text << "'") {
                BOOST_CHECK_EQUAL(valid, expected.has_value());
                if (valid && expected) {
                    BOOST_CHECK_EQUAL(bytes(reinterpret_cast<const int8_t*>(found.data()), end - found.data()), *expected);
                }
            }
        }
    }
}

// from_string() aborts for some of these types, so none may get there.
BOOST_AUTO_TEST_CASE(test_convert_nested_types) {
    const auto list = list_type_impl::get_instance(int32_type, false);
    const auto set = set_type_impl::get_instance(utf8_type, false);
    const auto map = map_type_impl::get_instance(int32_type, utf8_type, false);
    const auto tuple = tuple_type_impl::get_instance({int32_type, utf8_type});
    const auto vector = vector_type_impl::get_instance(float_type, 3);
    auto int_value = [] (int32_t i) { return data_value(i); };
    auto check = [] (const data_type& type, std::string_view text, std::optional<bytes> expected) {
        BOOST_TEST_CONTEXT(type->name() << " from " << text) {
            BOOST_REQUIRE(ingest::is_nested(*type));
            BOOST_CHECK(ingest::convert_nested(*type, text) == expected);
            std::vector<char> buffer(16 + text.size());
            char* end = buffer.data();
            BOOST_CHECK(!ingest::convert({.kind = type->get_kind(), .type = type, .reversed = false, .field = 0}, text, end));
        }
    };
    check(list, " [1, 2]", make_list_value(list, {int_value(1), int_value(2)}).serialize_nonnull());
    check(list, "[]", make_list_value(list, {}).serialize_nonnull());
    // In the order of the type, without duplicates
    check(set, R"(["b", "a", "b"])", make_set_value(set, {data_value(sstring("a")), data_value(sstring("b"))}).serialize_nonnull());
    check(map, R"({"2": "x"})", make_map_value(map, {{int_value(2), data_value(sstring("x"))}}).serialize_nonnull());
    check(tuple, R"([1, "x"])", make_tuple_value(tuple, {int_value(1), data_value(sstring("x"))}).serialize_nonnull());
    check(vector, "[1, 2.5, 3]", make_vector_value(vector, {data_value(1.f), data_value(2.5f), data_value(3.f)}).serialize_nonnull());
    for (const auto& type : std::vector<data_type>{list, set, map, tuple, vector}) {
        for (const auto text : {"", " ", "x", "1", "[", "{", "[1", "{\"x\": 1}", "[1, 2] 3", "[[]]"}) {
            check(type, text, std::nullopt);
        }
        check(type, std::string(100000, '['), std::nullopt);
    }
}

BOOST_AUTO_TEST_CASE(test_order_prefix) {
    std::mt19937 rnd(1);
    for (const auto& type : std::vector<data_type>{int32_type, long_type, timestamp_type, utf8_type, bytes_type, uuid_type, double_type}) {
        for (const bool reversed : {false, true}) {
            const ingest::column_target column{.kind = type->get_kind(), .type = type, .reversed = reversed, .field = 0};
            std::vector<bytes> values;
            for (int i = 0; i < 200; ++i) {
                const auto fixed = type->value_length_if_fixed();
                const size_t size = fixed ? *fixed : type == uuid_type ? 16 : type == bytes_type || type == utf8_type ? rnd() % 12 : 8;
                bytes v(bytes::initialized_later(), size);
                for (auto& b : v) {
                    b = int8_t(rnd() % 4 ? rnd() % 128 : 0);
                }
                values.push_back(std::move(v));
            }
            auto prefix = [&] (const bytes& v) { return ingest::order_prefix(column, reinterpret_cast<const char*>(v.data()), v.size()); };
            for (const auto& a : values) {
                for (const auto& b : values) {
                    if (prefix(a) != prefix(b)) {
                        const auto order = reversed ? type->compare(b, a) : type->compare(a, b);
                        BOOST_REQUIRE_EQUAL(prefix(a) < prefix(b), order < 0);
                    }
                }
            }
        }
    }
}
