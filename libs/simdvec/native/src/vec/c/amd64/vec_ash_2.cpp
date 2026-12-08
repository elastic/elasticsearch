/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// ASH kernels, "2nd tier" (AVX-512 with VNNI). See org.elasticsearch.simdvec.AshFastScan and AshInt4Row for the layouts,
// and vec_ash_1.cpp for the tier 1 versions of the same functions.

#include <stddef.h>
#include <stdint.h>
#include <immintrin.h>
#include <algorithm>
#include "vec.h"

// FastScan over a block of 32 vectors. A 64-byte load holds two pairs of groups (lanes 0-1: pair p for vectors 0-15 and
// 16-31; lanes 2-3: pair p + 1), so the tables of the two pairs are broadcast into the matching lanes. The accumulation is the
// tier 1 one, on twice the width; lanes 0 + 2 and 1 + 3 are folded at each flush. Per two pairs a vector's even/odd byte sums
// grow by at most 2 * 254, so 128 iterations (256 pairs) keep the folded sums below 65536.
EXPORT void vec_ash_fastscan_bulk_2(const int8_t* codes, const int8_t* tables, const int32_t pairs, const int32_t count, f32_t* results) {
    const uint8_t* c8 = (const uint8_t*)codes;
    const uint8_t* t8 = (const uint8_t*)tables;
    const __m512i mask = _mm512_set1_epi8(0x0F);
    const __m256i mask256 = _mm256_set1_epi8(0x0F);
    // u32 sums of vectors 0,2..14 / 16,18..30 / 1,3..15 / 17,19..31
    __m256i acc32[4] = {_mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256()};
    constexpr int flush_pairs = 256;

    auto table512 = [&](int p, int offset) {
        const __m256i a = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + p * 32 + offset)));
        const __m256i b = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + (p + 1) * 32 + offset)));
        return _mm512_inserti64x4(_mm512_castsi256_si512(a), b, 1);
    };

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        __m512i e = _mm512_setzero_si512(), o = e;
        for (; p + 1 < pend; p += 2) {
            const __m512i c = _mm512_loadu_si512((const void*)(c8 + p * 32));
            const __m512i r = _mm512_add_epi8(
                _mm512_shuffle_epi8(table512(p, 0), _mm512_and_si512(c, mask)),
                _mm512_shuffle_epi8(table512(p, 16), _mm512_and_si512(_mm512_srli_epi16(c, 4), mask))
            );
            e = _mm512_add_epi16(e, r);
            o = _mm512_add_epi16(o, _mm512_srli_epi16(r, 8));
        }
        __m256i e256 = _mm256_add_epi16(_mm512_castsi512_si256(e), _mm512_extracti64x4_epi64(e, 1));
        __m256i o256 = _mm256_add_epi16(_mm512_castsi512_si256(o), _mm512_extracti64x4_epi64(o, 1));
        if (p < pend) {
            // an odd last pair, at tier 1 width
            const __m256i c = _mm256_loadu_si256((const __m256i*)(c8 + p * 32));
            const __m256i tl = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + p * 32)));
            const __m256i th = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + p * 32 + 16)));
            const __m256i r = _mm256_add_epi8(
                _mm256_shuffle_epi8(tl, _mm256_and_si256(c, mask256)),
                _mm256_shuffle_epi8(th, _mm256_and_si256(_mm256_srli_epi16(c, 4), mask256))
            );
            e256 = _mm256_add_epi16(e256, r);
            o256 = _mm256_add_epi16(o256, _mm256_srli_epi16(r, 8));
            p++;
        }
        const __m256i even = _mm256_sub_epi16(e256, _mm256_slli_epi16(o256, 8));
        acc32[0] = _mm256_add_epi32(acc32[0], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(even)));
        acc32[1] = _mm256_add_epi32(acc32[1], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(even, 1)));
        acc32[2] = _mm256_add_epi32(acc32[2], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(o256)));
        acc32[3] = _mm256_add_epi32(acc32[3], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(o256, 1)));
    }
    alignas(32) int32_t sums[32];
    for (int k = 0; k < 4; k++) {
        _mm256_store_si256((__m256i*)(sums + 8 * k), acc32[k]);
    }
    f32_t all[32];
    for (int k = 0; k < 8; k++) {
        all[2 * k] = (f32_t)sums[k];
        all[16 + 2 * k] = (f32_t)sums[8 + k];
        all[2 * k + 1] = (f32_t)sums[16 + k];
        all[16 + 2 * k + 1] = (f32_t)sums[24 + k];
    }
    std::copy_n(all, count, results);
}
