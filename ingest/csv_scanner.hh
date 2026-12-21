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

#include "ingest/simd_block.hh"

namespace ingest {

/// Finds the structural characters of CSV text, 64 bytes at a time.
///
/// A delimiter or a newline is structural only outside quotes. A doubled quote
/// inside a quoted field closes and reopens the quotes, which leaves the state
/// of the characters around it unchanged, so it needs no special case here.
class csv_scanner {
    char _delimiter;
public:
    static constexpr size_t block_size = simd_block::size;

    struct masks {
        uint64_t delimiter;
        uint64_t quote;
        uint64_t newline;
    };

    explicit csv_scanner(char delimiter) noexcept : _delimiter(delimiter) {}

    masks scan_block(const char* p) const noexcept {
        const simd_block b(p);
        return {b.equal(_delimiter), b.equal('"'), b.equal('\n')};
    }

    /// Writes the offsets of the structural characters of [data, data + len)
    /// to `out`, which must have room for len entries. Returns their number.
    /// `in_quotes` carries the state between calls.
    size_t index(const char* data, size_t len, uint32_t base, bool& in_quotes, uint32_t* out) const noexcept {
        uint32_t* const begin = out;
        uint64_t carry = in_quotes ? ~uint64_t(0) : 0;
        auto block = [&] (const char* p, uint32_t off, uint64_t valid) {
            const masks m = scan_block(p);
            const uint64_t inside = simd_block::prefix_xor(m.quote & valid) ^ carry;
            carry = uint64_t(int64_t(inside) >> 63);
            uint64_t bits = (m.delimiter | m.newline) & ~inside & valid;
            while (bits) {
                *out++ = off + uint32_t(std::countr_zero(bits));
                bits &= bits - 1;
            }
        };
        size_t i = 0;
        for (; i + block_size <= len; i += block_size) {
            block(data + i, base + uint32_t(i), ~uint64_t(0));
        }
        if (const size_t rest = len - i) {
            char tail[block_size] = {};
            std::memcpy(tail, data + i, rest);
            // The state after the tail is the state at its last valid byte.
            const masks m = scan_block(tail);
            const uint64_t valid = (uint64_t(1) << rest) - 1;
            const uint64_t inside = simd_block::prefix_xor(m.quote & valid) ^ carry;
            uint64_t bits = (m.delimiter | m.newline) & ~inside & valid;
            while (bits) {
                *out++ = base + uint32_t(i) + uint32_t(std::countr_zero(bits));
                bits &= bits - 1;
            }
            carry = ((inside >> (rest - 1)) & 1) ? ~uint64_t(0) : 0;
        }
        in_quotes = carry != 0;
        return out - begin;
    }

    /// Whether [data, data + len) holds an odd number of quotes.
    bool odd_quotes(const char* data, size_t len) const noexcept {
        uint64_t n = 0;
        size_t i = 0;
        for (; i + block_size <= len; i += block_size) {
            n += std::popcount(scan_block(data + i).quote);
        }
        for (; i < len; ++i) {
            n += data[i] == '"';
        }
        return n & 1;
    }
};

} // namespace ingest
