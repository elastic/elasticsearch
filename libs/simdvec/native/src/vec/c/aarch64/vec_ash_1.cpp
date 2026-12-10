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
#include "vec_common.h"
#include "aarch64/aarch64_vec_common.h"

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
    apply_indexed<8>([&](auto K) { acc32[K] = vdupq_n_u32(0); });
    // per pair, the two sets together receive at most 254 per vector, so 256 pairs stay below 65536
    constexpr int flush_pairs = 256;

    // adds the lookups of pair p to the u16 sums in acc: vectors 0-7, 8-15, 16-23 and 24-31
    auto add_pair = [&](int p, uint16x8_t (&acc)[4]) {
        const uint8x16_t tl = vld1q_u8(t8 + p * 32);
        const uint8x16_t th = vld1q_u8(t8 + p * 32 + 16);
        apply_indexed<2>([&](auto H) {
            const uint8x16_t c = vld1q_u8(c8 + p * 32 + 16 * H);
            const uint8x16_t r = vaddq_u8(vqtbl1q_u8(tl, vandq_u8(c, mask)), vqtbl1q_u8(th, vshrq_n_u8(c, 4)));
            acc[2 * H] = vaddw_u8(acc[2 * H], vget_low_u8(r));
            acc[2 * H + 1] = vaddw_high_u8(acc[2 * H + 1], r);
        });
    };

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        uint16x8_t even[4], odd[4];
        apply_indexed<4>([&](auto K) {
            even[K] = vdupq_n_u16(0);
            odd[K] = vdupq_n_u16(0);
        });
        for (; p + 1 < pend; p += 2) {
            add_pair(p, even);
            add_pair(p + 1, odd);
        }
        if (p < pend) {
            add_pair(p, even);
            p++;
        }
        apply_indexed<4>([&](auto K) {
            const uint16x8_t s = vaddq_u16(even[K], odd[K]);
            acc32[2 * K] = vaddw_u16(acc32[2 * K], vget_low_u16(s));
            acc32[2 * K + 1] = vaddw_high_u16(acc32[2 * K + 1], s);
        });
    }
    if (count == 32) {
        apply_indexed<8>([&](auto K) { vst1q_f32(results + 4 * K, vcvtq_f32_u32(acc32[K])); });
    } else {
        f32_t all[32];
        apply_indexed<8>([&](auto K) { vst1q_f32(all + 4 * K, vcvtq_f32_u32(acc32[K])); });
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
