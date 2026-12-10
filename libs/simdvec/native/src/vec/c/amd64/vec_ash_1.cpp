/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// ASH FastScan kernels, "1st tier" (AVX2). See org.elasticsearch.simdvec.AshFastScan for the layout.

#include <stddef.h>
#include <stdint.h>
#include <immintrin.h>
#include <algorithm>
#include "vec.h"
#include "vec_common.h"
#include "amd64/amd64_vec_common.h"

// Scores a block of 32 vectors, in the terms of org.elasticsearch.simdvec.AshFastScan: codes holds 32 bytes per pair
// (vector i at byte i, group 2p in the low nibble, 2p+1 in the high one) and tables 32 bytes per pair (the 16 entries of
// the table of group 2p, then those of 2p+1), each entry at most 127. VPSHUFB looks up within each 128-bit lane, so both
// lanes (vectors 0-15 and 16-31) get the same table. The two lookups of a pair are added in u8 (at most 254); each u16 lane
// element k then accumulates vector 2k in its low byte and, shifted, vector 2k+1, which a second accumulator of the bytes
// shifted down by 8 separates when flushing: the low byte sum is E - (O << 8) mod 2^16, exact while the true sums stay
// below 65536, i.e. for 256 pairs. The raw scores of all 32 vectors are written to results, however many vectors the block
// holds.
EXPORT void vec_ash_fastscan_bulk(const int8_t* codes, const int8_t* tables, const int32_t pairs, f32_t* results) {
    const uint8_t* c8 = (const uint8_t*)codes;
    const uint8_t* t8 = (const uint8_t*)tables;
    const __m256i mask = _mm256_set1_epi8(0x0F);
    // u32 sums of vectors 0,2..14 / 16,18..30 / 1,3..15 / 17,19..31
    __m256i acc32[4] = {_mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256(), _mm256_setzero_si256()};
    constexpr int flush_pairs = 256;

    auto step = [&](int pp, __m256i& e, __m256i& o) {
        const __m256i c = _mm256_loadu_si256((const __m256i*)(c8 + pp * 32));
        const __m256i tl = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + pp * 32)));
        const __m256i th = _mm256_broadcastsi128_si256(_mm_loadu_si128((const __m128i*)(t8 + pp * 32 + 16)));
        const __m256i r = _mm256_add_epi8(
            _mm256_shuffle_epi8(tl, _mm256_and_si256(c, mask)),
            _mm256_shuffle_epi8(th, _mm256_and_si256(_mm256_srli_epi16(c, 4), mask))
        );
        e = _mm256_add_epi16(e, r);
        o = _mm256_add_epi16(o, _mm256_srli_epi16(r, 8));
    };

    int p = 0;
    while (p < pairs) {
        const int pend = std::min(pairs, p + flush_pairs);
        __m256i e0 = _mm256_setzero_si256(), o0 = e0, e1 = e0, o1 = e0;
        for (; p + 1 < pend; p += 2) {
            step(p, e0, o0);
            step(p + 1, e1, o1);
        }
        if (p < pend) {
            step(p, e0, o0);
            p++;
        }
        const __m256i o = _mm256_add_epi16(o0, o1);
        const __m256i even = _mm256_sub_epi16(_mm256_add_epi16(e0, e1), _mm256_slli_epi16(o, 8));
        acc32[0] = _mm256_add_epi32(acc32[0], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(even)));
        acc32[1] = _mm256_add_epi32(acc32[1], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(even, 1)));
        acc32[2] = _mm256_add_epi32(acc32[2], _mm256_cvtepu16_epi32(_mm256_castsi256_si128(o)));
        acc32[3] = _mm256_add_epi32(acc32[3], _mm256_cvtepu16_epi32(_mm256_extracti128_si256(o, 1)));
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

// --- int4 rows x int8 query (see org.elasticsearch.simdvec.AshInt4Row) ---
// Each row is dims / 2 bytes: chunks of 128 dimensions where byte i holds dimension i (low nibble) and 64 + i (high
// nibble), and a final half chunk of 64 dimensions where byte i holds i and 32 + i. VPMADDUBSW multiplies the unsigned
// nibbles, 0..15, with the signed query bytes and adds pairs into i16 (at most 2 * 15 * 127, so it never saturates); the
// low and high nibble products are added in i16 too (at most 7620), then VPMADDWD widens them into i32 lanes.

static inline __m256i d4q8_step(__m256i acc, const uint8_t* a, const int8_t* qlo, const int8_t* qhi) {
    const __m256i mask = _mm256_set1_epi8(0x0F);
    const __m256i x = _mm256_loadu_si256((const __m256i*)a);
    const __m256i p = _mm256_add_epi16(
        _mm256_maddubs_epi16(_mm256_and_si256(x, mask), _mm256_loadu_si256((const __m256i*)qlo)),
        _mm256_maddubs_epi16(_mm256_and_si256(_mm256_srli_epi16(x, 4), mask), _mm256_loadu_si256((const __m256i*)qhi))
    );
    return _mm256_add_epi32(acc, _mm256_madd_epi16(p, _mm256_set1_epi16(1)));
}

static inline int32_t hsum_epi32_256(__m256i v) {
    __m128i s = _mm_add_epi32(_mm256_castsi256_si128(v), _mm256_extracti128_si256(v, 1));
    s = _mm_add_epi32(s, _mm_shuffle_epi32(s, 0x4E));
    s = _mm_add_epi32(s, _mm_shuffle_epi32(s, 0xB1));
    return _mm_cvtsi128_si32(s);
}

template <int N>
static inline void d4q8_vectors(const uint8_t* const* as, const int8_t* q, const int32_t dims, int32_t* out) {
    __m256i acc[N];
    for (int b = 0; b < N; b++) {
        acc[b] = _mm256_setzero_si256();
    }
    int chunk = 0;
    for (; chunk + 128 <= dims; chunk += 128) {
        for (int k = 0; k < 2; k++) {
            const int8_t* qlo = q + chunk + 32 * k;
            const int8_t* qhi = qlo + 64;
            for (int b = 0; b < N; b++) {
                acc[b] = d4q8_step(acc[b], as[b] + chunk / 2 + 32 * k, qlo, qhi);
            }
        }
    }
    if (chunk < dims) {
        for (int b = 0; b < N; b++) {
            acc[b] = d4q8_step(acc[b], as[b] + chunk / 2, q + chunk, q + chunk + 32);
        }
    }
    for (int b = 0; b < N; b++) {
        out[b] = hsum_epi32_256(acc[b]);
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
