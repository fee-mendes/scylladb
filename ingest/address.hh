/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <span>

#include <seastar/net/inet_address.hh>

namespace ingest {

/// Whether an address leads to the machine itself, or to the services that clouds
/// offer to each machine, which hand out its credentials.
///
/// Addresses of the machine's network interfaces have to be checked separately.
inline bool is_machine_address(const seastar::net::inet_address& a) {
    std::array<uint8_t, 16> b{};
    std::memcpy(b.data(), a.data(), a.size());
    auto starts = [&] (std::initializer_list<uint8_t> prefix) { return std::ranges::equal(prefix, std::span(b).first(prefix.size())); };
    auto is_v4 = [] (const uint8_t* p) {
        auto is = [p] (uint8_t w, uint8_t x, uint8_t y, uint8_t z) { return p[0] == w && p[1] == x && p[2] == y && p[3] == z; };
        return p[0] == 0 || p[0] == 127 // This host
            || (p[0] == 169 && p[1] == 254) // Link-local, with the metadata service of most clouds
            || is(100, 100, 100, 200) // Metadata service of Alibaba Cloud
            || is(168, 63, 129, 16); // Host of an Azure machine
    };
    if (a.is_ipv4()) {
        return is_v4(b.data());
    }
    const bool zeros = std::ranges::all_of(std::span(b).first(10), [] (uint8_t x) { return !x; });
    if (zeros && ((b[10] == 0xff && b[11] == 0xff) || (!b[10] && !b[11]))) {
        return is_v4(&b[12]); // An IPv4 address inside, or :: or ::1
    }
    return starts({0, 0x64, 0xff, 0x9b, 0, 0, 0, 0, 0, 0, 0, 0}) ? is_v4(&b[12]) // NAT64
        : (b[0] == 0xfe && (b[1] & 0xc0) == 0x80) // Link-local
            || starts({0xfd, 0x00, 0x0e, 0xc2}); // Metadata service of AWS
}

} // namespace ingest
