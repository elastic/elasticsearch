/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// The 256-bit FastScan accumulation shared by the tier 1 (vec_ash_1.cpp) and tier 2 (vec_ash_2.cpp) ASH kernels.
//
// The two table lookups of a pair are added in u8 (each entry is at most 127, so at most 254). Each u16 element k of an
// accumulator then holds vector 2k in its low byte and, shifted, vector 2k + 1; a second accumulator of the bytes shifted
// down by 8 holds vector 2k + 1 alone. Flushing separates them: the low byte sum is E - (O << 8) mod 2^16, exact while the
// true sums stay below 65536, i.e. for 256 pairs.

#ifndef AMD64_ASH_COMMON_INCLUDED
#define AMD64_ASH_COMMON_INCLUDED

#include <stdint.h>
#include <immintrin.h>
#include "vec.h"
#include "vec_common.h"
#include "amd64/amd64_vec_common.h"

// Adds the lookups of pair p, for vectors 0-15 (low lane) and 16-31 (high lane), to the u16 accumulators e and o. VPSHUFB
// looks up within each 128-bit lane, so both lanes get the same tables.
static inline void ash_fastscan_step(const uint8_t* c8, const uint8_t* t8, const int p, __m256i& e, __m256i& o) {
    const __m256i mask = _mm256_set1_epi8(0x0F);
    const __m256i c = _mm256_loadu_si256((const __m256i*)(c8 + p * 32));
    const __m256i tl = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + p * 32)));
    const __m256i th = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + p * 32 + 16)));
    const __m256i r = _mm256_add_epi8(
        _mm256_shuffle_epi8(tl, _mm256_and_si256(c, mask)),
        _mm256_shuffle_epi8(th, _mm256_and_si256(_mm256_srli_epi16(c, 4), mask))
    );
    e = _mm256_add_epi16(e, r);
    o = _mm256_add_epi16(o, _mm256_srli_epi16(r, 8));
}

// Widens the u16 sums of the accumulators e and o into the u32 sums acc32 of vectors 0,2..14 / 16,18..30 / 1,3..15 /
// 17,19..31.
static inline void ash_fastscan_flush(__m256i acc32[4], const __m256i e, const __m256i o) {
    const __m256i even = _mm256_sub_epi16(e, _mm256_slli_epi16(o, 8));
    acc32[0] = _mm256_add_epi32(acc32[0], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(even)));
    acc32[1] = _mm256_add_epi32(acc32[1], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(even, 1)));
    acc32[2] = _mm256_add_epi32(acc32[2], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(o)));
    acc32[3] = _mm256_add_epi32(acc32[3], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(o, 1)));
}

#endif
