/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// ASH FastScan kernels, "1st tier" (AVX2). See org.elasticsearch.simdvec.AshFastScan for the layout.

#include <stdint.h>
#include <immintrin.h>
#include <algorithm>
#include "vec.h"
#include "ash_corrections.h"
#include "amd64/amd64_ash_common.h"

// Scores a block of 32 vectors whose codes and tables are in the org.elasticsearch.simdvec.AshFastScan layout, 32 bytes of
// each per pair, with the accumulation of amd64_ash_common.h, flushed every 256 pairs. The raw scores of all 32 vectors are
// written to results, however many vectors the block holds.
EXPORT void vec_ash_fastscan_bulk(const int8_t* codes, const int8_t* tables, const int32_t pairs, f32_t* results) {
    const uint8_t* c8 = (const uint8_t*)codes;
    const uint8_t* t8 = (const uint8_t*)tables;
    // u32 sums of vectors 0,2..14 / 16,18..30 / 1,3..15 / 17,19..31
    __m256i acc32[4];
    apply_indexed<4>([&](auto K) { acc32[K] = _mm256_setzero_si256(); });
    constexpr int flush_pairs = 256;

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        // two sets of accumulators, for even and odd pairs, keep the add chains independent
        __m256i e0 = _mm256_setzero_si256(), o0 = e0, e1 = e0, o1 = e0;
        for (; p + 1 < pend; p += 2) {
            ash_fastscan_step(c8, t8, p, e0, o0);
            ash_fastscan_step(c8, t8, p + 1, e1, o1);
        }
        if (p < pend) {
            ash_fastscan_step(c8, t8, p, e0, o0);
            p++;
        }
        ash_fastscan_flush(acc32, _mm256_add_epi16(e0, e1), _mm256_add_epi16(o0, o1));
    }
    // interleave the even and odd vectors of each half back into vector order: unpacking gives vectors 0-3 and 8-11 of the
    // half (lo) and 4-7 and 12-15 (hi), and the lane permutes put them in order
    apply_indexed<2>([&](auto H) {
        const __m256i lo = _mm256_unpacklo_epi32(acc32[H], acc32[2 + H]);
        const __m256i hi = _mm256_unpackhi_epi32(acc32[H], acc32[2 + H]);
        _mm256_storeu_ps(results + 16 * H, _mm256_cvtepi32_ps(_mm256_permute2x128_si256(lo, hi, 0x20)));
        _mm256_storeu_ps(results + 16 * H + 8, _mm256_cvtepi32_ps(_mm256_permute2x128_si256(lo, hi, 0x31)));
    });
}

EXPORT f32_t vec_ash_apply_corrections_bulk(
    const int8_t* corrections,
    const int32_t count,
    const int32_t mask,
    const int32_t mode,
    const f32_t invQScale,
    const f32_t qOffset,
    const f32_t constantCorrection,
    const f32_t queryDotCentroid,
    const f32_t queryCentroidSqDist,
    const f32_t centroidNormSq,
    f32_t* __restrict scores
) {
    return ash_apply_corrections<8>(
        corrections, count, mask, mode, invQScale, qOffset, constantCorrection,
        queryDotCentroid, queryCentroidSqDist, centroidNormSq, scores
    );
}
