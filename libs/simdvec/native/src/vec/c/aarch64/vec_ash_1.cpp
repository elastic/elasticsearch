/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// ASH FastScan kernels, "1st tier" (NEON). See org.elasticsearch.simdvec.AshFastScan for the layout.

#include <stddef.h>
#include <arm_neon.h>
#include <algorithm>
#include "vec.h"

// Scores a block of 32 vectors, in the terms of org.elasticsearch.simdvec.AshFastScan: codes holds 32 bytes per pair
// (vector i at byte i, group 2p in the low nibble, 2p+1 in the high one) and tables 32 bytes per pair (the 16 entries of
// the table of group 2p, then those of 2p+1), each entry at most 127. The two lookups of a pair are added in u8 (at most
// 254), widened into u16 accumulators, and those are flushed to u32 before they can overflow. Two sets of u16 accumulators,
// for even and odd pairs, keep the add chains independent.
EXPORT void vec_ash_fastscan_bulk(const int8_t* codes, const int8_t* tables, const int32_t pairs, const int32_t count, f32_t* results) {
    const uint8_t* c8 = (const uint8_t*)codes;
    const uint8_t* t8 = (const uint8_t*)tables;
    const uint8x16_t mask = vdupq_n_u8(0x0F);
    uint32x4_t acc32[8];
    for (int k = 0; k < 8; k++) {
        acc32[k] = vdupq_n_u32(0);
    }
    // per pair, the two sets together receive at most 254 per vector, so 256 pairs stay below 65536
    constexpr int flush_pairs = 256;

    auto pair_sum = [&](int p, uint8x16_t& r0, uint8x16_t& r1) {
        const uint8x16_t c0 = vld1q_u8(c8 + p * 32);
        const uint8x16_t c1 = vld1q_u8(c8 + p * 32 + 16);
        const uint8x16_t tl = vld1q_u8(t8 + p * 32);
        const uint8x16_t th = vld1q_u8(t8 + p * 32 + 16);
        r0 = vaddq_u8(vqtbl1q_u8(tl, vandq_u8(c0, mask)), vqtbl1q_u8(th, vshrq_n_u8(c0, 4)));
        r1 = vaddq_u8(vqtbl1q_u8(tl, vandq_u8(c1, mask)), vqtbl1q_u8(th, vshrq_n_u8(c1, 4)));
    };

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        uint16x8_t a0 = vdupq_n_u16(0), a1 = a0, a2 = a0, a3 = a0;
        uint16x8_t b0 = a0, b1 = a0, b2 = a0, b3 = a0;
        for (; p + 1 < pend; p += 2) {
            uint8x16_t r0, r1;
            pair_sum(p, r0, r1);
            a0 = vaddw_u8(a0, vget_low_u8(r0));
            a1 = vaddw_high_u8(a1, r0);
            a2 = vaddw_u8(a2, vget_low_u8(r1));
            a3 = vaddw_high_u8(a3, r1);
            pair_sum(p + 1, r0, r1);
            b0 = vaddw_u8(b0, vget_low_u8(r0));
            b1 = vaddw_high_u8(b1, r0);
            b2 = vaddw_u8(b2, vget_low_u8(r1));
            b3 = vaddw_high_u8(b3, r1);
        }
        if (p < pend) {
            uint8x16_t r0, r1;
            pair_sum(p, r0, r1);
            a0 = vaddw_u8(a0, vget_low_u8(r0));
            a1 = vaddw_high_u8(a1, r0);
            a2 = vaddw_u8(a2, vget_low_u8(r1));
            a3 = vaddw_high_u8(a3, r1);
            p++;
        }
        const uint16x8_t s0 = vaddq_u16(a0, b0), s1 = vaddq_u16(a1, b1), s2 = vaddq_u16(a2, b2), s3 = vaddq_u16(a3, b3);
        acc32[0] = vaddw_u16(acc32[0], vget_low_u16(s0));
        acc32[1] = vaddw_high_u16(acc32[1], s0);
        acc32[2] = vaddw_u16(acc32[2], vget_low_u16(s1));
        acc32[3] = vaddw_high_u16(acc32[3], s1);
        acc32[4] = vaddw_u16(acc32[4], vget_low_u16(s2));
        acc32[5] = vaddw_high_u16(acc32[5], s2);
        acc32[6] = vaddw_u16(acc32[6], vget_low_u16(s3));
        acc32[7] = vaddw_high_u16(acc32[7], s3);
    }
    if (count == 32) {
        for (int k = 0; k < 8; k++) {
            vst1q_f32(results + 4 * k, vcvtq_f32_u32(acc32[k]));
        }
    } else {
        f32_t all[32];
        for (int k = 0; k < 8; k++) {
            vst1q_f32(all + 4 * k, vcvtq_f32_u32(acc32[k]));
        }
        std::copy_n(all, count, results);
    }
}

// --- int4 rows x int8 query (see org.elasticsearch.simdvec.AshInt4Row) ---
// Each row is dims / 2 bytes: chunks of 128 dimensions where byte i holds dimension i (low nibble) and 64 + i (high
// nibble), and a final half chunk of 64 dimensions where byte i holds i and 32 + i. SDOT multiplies the nibbles, 0..15,
// with the signed query bytes and sums four products per 32-bit lane.

// Adds the dot product of the 16 row bytes at `a` with the query slices `qlo` (low nibbles) and `qhi` (high nibbles).
static inline int32x4_t d4q8_step(int32x4_t acc, const uint8_t* a, const int8_t* qlo, const int8_t* qhi) {
    const uint8x16_t x = vld1q_u8(a);
    acc = vdotq_s32(acc, vreinterpretq_s8_u8(vandq_u8(x, vdupq_n_u8(0x0F))), vld1q_s8(qlo));
    return vdotq_s32(acc, vreinterpretq_s8_u8(vshrq_n_u8(x, 4)), vld1q_s8(qhi));
}

template <int N>
static inline void d4q8_vectors(const uint8_t* const* as, const int8_t* q, const int32_t dims, int32_t* out) {
    int32x4_t acc[N];
    for (int b = 0; b < N; b++) {
        acc[b] = vdupq_n_s32(0);
    }
    int chunk = 0;
    for (; chunk + 128 <= dims; chunk += 128) {
        for (int k = 0; k < 4; k++) {
            const int8_t* qlo = q + chunk + 16 * k;
            const int8_t* qhi = qlo + 64;
            for (int b = 0; b < N; b++) {
                acc[b] = d4q8_step(acc[b], as[b] + chunk / 2 + 16 * k, qlo, qhi);
            }
        }
    }
    if (chunk < dims) {
        for (int k = 0; k < 2; k++) {
            const int8_t* qlo = q + chunk + 16 * k;
            const int8_t* qhi = qlo + 32;
            for (int b = 0; b < N; b++) {
                acc[b] = d4q8_step(acc[b], as[b] + chunk / 2 + 16 * k, qlo, qhi);
            }
        }
    }
    for (int b = 0; b < N; b++) {
        out[b] = vaddvq_s32(acc[b]);
    }
}

EXPORT void vec_ash_d4q8_bulk(const int8_t* a, const int8_t* query, const int32_t dims, const int32_t count, f32_t* results) {
    const uint8_t* base = (const uint8_t*)a;
    const int32_t pitch = dims / 2;
    int c = 0;
    // four vectors per batch share the query loads
    for (; c + 3 < count; c += 4) {
        const uint8_t* as[4] = {base + (int64_t)c * pitch, base + (int64_t)(c + 1) * pitch, base + (int64_t)(c + 2) * pitch,
                                base + (int64_t)(c + 3) * pitch};
        int32_t out[4];
        d4q8_vectors<4>(as, query, dims, out);
        for (int b = 0; b < 4; b++) {
            results[c + b] = (f32_t)out[b];
        }
    }
    for (; c < count; c++) {
        const uint8_t* as[1] = {base + (int64_t)c * pitch};
        int32_t out[1];
        d4q8_vectors<1>(as, query, dims, out);
        results[c] = (f32_t)out[0];
    }
}

EXPORT void vec_ash_d4q8_bulk_masked(
    const int8_t* a,
    const int8_t* query,
    const int32_t dims,
    const int32_t mask,
    const int32_t count,
    f32_t* results
) {
    const uint8_t* base = (const uint8_t*)a;
    const int32_t pitch = dims / 2;
    uint32_t m = count >= 32 ? (uint32_t)mask : (uint32_t)mask & ((1u << count) - 1);
    while (m != 0) {
        const int i = __builtin_ctz(m);
        m &= m - 1;
        const uint8_t* as[1] = {base + (int64_t)i * pitch};
        int32_t out[1];
        d4q8_vectors<1>(as, query, dims, out);
        results[i] = (f32_t)out[0];
    }
}
