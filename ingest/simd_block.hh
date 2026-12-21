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

#if defined(__aarch64__)
#include <arm_neon.h>
#elif defined(__x86_64__)
#include <emmintrin.h>
#endif

namespace ingest {

/// 64 bytes of text. Bit i of each result is about byte i.
class simd_block {
public:
    static constexpr size_t size = 64;

#if defined(__aarch64__)
    explicit simd_block(const char* p) noexcept {
        for (unsigned i = 0; i < 4; ++i) {
            _v[i] = vld1q_u8(reinterpret_cast<const uint8_t*>(p) + 16 * i);
        }
    }
    uint64_t equal(char c) const noexcept {
        const uint8x16_t m = vdupq_n_u8(uint8_t(c));
        return movemask(vceqq_u8(_v[0], m), vceqq_u8(_v[1], m), vceqq_u8(_v[2], m), vceqq_u8(_v[3], m));
    }
    /// Bytes that equal c, or c without bit 0x20. c must have that bit.
    uint64_t equal_folded(char c) const noexcept {
        const uint8x16_t m = vdupq_n_u8(uint8_t(c)), b = vdupq_n_u8(0x20);
        return movemask(vceqq_u8(vorrq_u8(_v[0], b), m), vceqq_u8(vorrq_u8(_v[1], b), m), vceqq_u8(vorrq_u8(_v[2], b), m), vceqq_u8(vorrq_u8(_v[3], b), m));
    }
private:
    uint8x16_t _v[4];
    static uint64_t movemask(uint8x16_t a, uint8x16_t b, uint8x16_t c, uint8x16_t d) noexcept {
        const uint8x16_t bit = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
        const uint8x16_t ab = vpaddq_u8(vandq_u8(a, bit), vandq_u8(b, bit));
        const uint8x16_t cd = vpaddq_u8(vandq_u8(c, bit), vandq_u8(d, bit));
        const uint8x16_t abcd = vpaddq_u8(ab, cd);
        return vgetq_lane_u64(vreinterpretq_u64_u8(vpaddq_u8(abcd, abcd)), 0);
    }
#elif defined(__x86_64__)
    explicit simd_block(const char* p) noexcept {
        for (unsigned i = 0; i < 4; ++i) {
            _v[i] = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p) + i);
        }
    }
    uint64_t equal(char c) const noexcept {
        const __m128i m = _mm_set1_epi8(c);
        return mask([&] (__m128i v) { return _mm_cmpeq_epi8(v, m); });
    }
    uint64_t equal_folded(char c) const noexcept {
        const __m128i m = _mm_set1_epi8(c), b = _mm_set1_epi8(0x20);
        return mask([&] (__m128i v) { return _mm_cmpeq_epi8(_mm_or_si128(v, b), m); });
    }
private:
    __m128i _v[4];
    template <typename F>
    uint64_t mask(F&& f) const noexcept {
        uint64_t r = 0;
        for (unsigned i = 0; i < 4; ++i) {
            r |= uint64_t(uint32_t(_mm_movemask_epi8(f(_v[i])))) << (16 * i);
        }
        return r;
    }
#else
    explicit simd_block(const char* p) noexcept : _p(p) {}
    uint64_t equal(char c) const noexcept {
        uint64_t r = 0;
        for (size_t i = 0; i < size; ++i) {
            r |= uint64_t(_p[i] == c) << i;
        }
        return r;
    }
    uint64_t equal_folded(char c) const noexcept {
        uint64_t r = 0;
        for (size_t i = 0; i < size; ++i) {
            r |= uint64_t((_p[i] | 0x20) == c) << i;
        }
        return r;
    }
private:
    const char* _p;
#endif

public:
    /// Bit i of the result is the parity of bits [0, i] of x. For the quotes of
    /// a block, an opening quote counts as inside and a closing one as outside.
    static uint64_t prefix_xor(uint64_t x) noexcept {
        x ^= x << 1;
        x ^= x << 2;
        x ^= x << 4;
        x ^= x << 8;
        x ^= x << 16;
        x ^= x << 32;
        return x;
    }
};

} // namespace ingest
