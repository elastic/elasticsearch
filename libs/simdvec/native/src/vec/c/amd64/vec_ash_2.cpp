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

// FastScan over a block of 32 vectors. A 64-byte load holds two pairs (lanes 0-1: pair p for vectors 0-15 and
// 16-31; lanes 2-3: pair p + 1), so the tables of the two pairs are shuffled into the matching lanes. The accumulation is the
// tier 1 one, on twice the width; lanes 0 + 2 and 1 + 3 are folded at each flush. Per two pairs a vector's even/odd byte sums
// grow by at most 2 * 254, so 128 iterations (256 pairs) keep the folded sums below 65536. The raw scores of all 32 vectors
// are written to results, however many vectors the block holds.
EXPORT void vec_ash_fastscan_bulk_2(const int8_t* codes, const int8_t* tables, const int32_t pairs, f32_t* results) {
    const uint8_t* c8 = (const uint8_t*)codes;
    const uint8_t* t8 = (const uint8_t*)tables;
    const __m512i mask = _mm512_set1_epi8(0x0F);
    const __m256i mask256 = _mm256_set1_epi8(0x0F);
    // u32 sums of vectors 0,2..14 / 16,18..30 / 1,3..15 / 17,19..31
    __m256i acc32[4] = {_mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256()};
    constexpr int flush_pairs = 256;

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        __m512i e = _mm512_setzero_si512(), o = e;
        for (; p + 1 < pend; p += 2) {
            const __m512i c = _mm512_loadu_si512((const void*)(c8 + p * 32));
            // the tables of pairs p and p + 1: low table of p, high table of p, low table of p + 1, high table of p + 1
            const __m512i t = _mm512_loadu_si512((const void*)(t8 + p * 32));
            const __m512i tl = _mm512_shuffle_i32x4(t, t, _MM_SHUFFLE(2, 2, 0, 0));
            const __m512i th = _mm512_shuffle_i32x4(t, t, _MM_SHUFFLE(3, 3, 1, 1));
            const __m512i r = _mm512_add_epi8(
                _mm512_shuffle_epi8(tl, _mm512_and_si512(c, mask)),
                _mm512_shuffle_epi8(th, _mm512_and_si512(_mm512_srli_epi16(c, 4), mask))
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
    // permute the even and odd vectors back into vector order
    const __m512i evens = _mm512_inserti64x4(_mm512_castsi256_si512(acc32[0]), acc32[1], 1);
    const __m512i odds = _mm512_inserti64x4(_mm512_castsi256_si512(acc32[2]), acc32[3], 1);
    const __m512i first = _mm512_setr_epi32(0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23);
    const __m512i second = _mm512_setr_epi32(8, 24, 9, 25, 10, 26, 11, 27, 12, 28, 13, 29, 14, 30, 15, 31);
    _mm512_storeu_ps(results, _mm512_cvtepi32_ps(_mm512_permutex2var_epi32(evens, first, odds)));
    _mm512_storeu_ps(results + 16, _mm512_cvtepi32_ps(_mm512_permutex2var_epi32(evens, second, odds)));
}

// int4 rows x int8 query with VPDPBUSD: a 64-byte load is a whole chunk of 128 dimensions, its low nibbles against query
// dimensions 0-63 of the chunk and its high nibbles against 64-127; a final half chunk of 64 dimensions uses the 256-bit
// form.
template <int N>
static inline void d4q8_vectors_2(const uint8_t* const* as, const int8_t* q, const int32_t dims, int32_t* out) {
    const __m512i mask = _mm512_set1_epi8(0x0F);
    __m512i acc[N];
    for (int b = 0; b < N; b++) {
        acc[b] = _mm512_setzero_si512();
    }
    int chunk = 0;
    for (; chunk + 128 <= dims; chunk += 128) {
        const __m512i qlo = _mm512_loadu_si512((const void*)(q + chunk));
        const __m512i qhi = _mm512_loadu_si512((const void*)(q + chunk + 64));
        for (int b = 0; b < N; b++) {
            const __m512i x = _mm512_loadu_si512((const void*)(as[b] + chunk / 2));
            acc[b] = _mm512_dpbusd_epi32(acc[b], _mm512_and_si512(x, mask), qlo);
            acc[b] = _mm512_dpbusd_epi32(acc[b], _mm512_and_si512(_mm512_srli_epi16(x, 4), mask), qhi);
        }
    }
    if (chunk < dims) {
        const __m256i mask256 = _mm256_set1_epi8(0x0F);
        const __m256i qlo = _mm256_loadu_si256((const __m256i*)(q + chunk));
        const __m256i qhi = _mm256_loadu_si256((const __m256i*)(q + chunk + 32));
        for (int b = 0; b < N; b++) {
            const __m256i x = _mm256_loadu_si256((const __m256i*)(as[b] + chunk / 2));
            __m256i t = _mm256_dpbusd_epi32(_mm256_setzero_si256(), _mm256_and_si256(x, mask256), qlo);
            t = _mm256_dpbusd_epi32(t, _mm256_and_si256(_mm256_srli_epi16(x, 4), mask256), qhi);
            acc[b] = _mm512_add_epi32(acc[b], _mm512_zextsi256_si512(t));
        }
    }
    for (int b = 0; b < N; b++) {
        out[b] = _mm512_reduce_add_epi32(acc[b]);
    }
}

EXPORT void vec_ash_d4q8_bulk_2(const int8_t* a, const int8_t* query, const int32_t dims, const int32_t count, f32_t* results) {
    const uint8_t* base = (const uint8_t*)a;
    const int32_t pitch = dims / 2;
    int c = 0;
    for (; c + 3 < count; c += 4) {
        const uint8_t* as[4] = {base + (int64_t)c * pitch, base + (int64_t)(c + 1) * pitch, base + (int64_t)(c + 2) * pitch,
                                base + (int64_t)(c + 3) * pitch};
        int32_t out[4];
        d4q8_vectors_2<4>(as, query, dims, out);
        for (int b = 0; b < 4; b++) {
            results[c + b] = (f32_t)out[b];
        }
    }
    for (; c < count; c++) {
        const uint8_t* as[1] = {base + (int64_t)c * pitch};
        int32_t out[1];
        d4q8_vectors_2<1>(as, query, dims, out);
        results[c] = (f32_t)out[0];
    }
}

EXPORT void vec_ash_d4q8_bulk_masked_2(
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
        d4q8_vectors_2<1>(as, query, dims, out);
        results[i] = (f32_t)out[0];
    }
}
