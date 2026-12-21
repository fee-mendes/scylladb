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

#include "ingest/csv_scanner.hh"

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
