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
