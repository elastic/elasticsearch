/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// AVX-512 vectorized int4 packed-nibble vector operations.
// The "unpacked" vector has 2*packed_len bytes (high nibbles in [0..packed_len),
// low nibbles in [packed_len..2*packed_len)). The "packed" vector has packed_len
// bytes, each holding two 4-bit values.
//
// Uses VNNI vpdpbusd to accumulate directly into 32-bit lanes, with the nibbles
// (0..15) as its unsigned operand and the unpacked vector as its signed one, so the
// same kernels score both the 4-bit queries of vec_doti4 and the int8 queries of
// vec_dotd4q8_packed. Max per-lane contribution is 15*127*4 = 7620, never overflows
// int32, so no chunked 16-bit accumulator is required. The unmasked D4Q8 export
// scores four documents per batch rather than vec_doti4's two: measured faster in
// and out of cache.

#include <stddef.h>
#include <stdint.h>

#include "vec.h"
#include "vec_common.h"
#include "amd64/amd64_vec_common.h"

static inline int32_t doti4_inner_avx512(const int8_t* query, const int8_t* doc, int32_t packed_len) {
    const __m512i mask_half_byte = _mm512_set1_epi8(0x0F);
    __m512i acc_high = _mm512_setzero_si512();
    __m512i acc_low = _mm512_setzero_si512();

    constexpr int stride = sizeof(__m512i);
    const int blk = packed_len & ~(stride - 1);

    for (int i = 0; i < blk; i += stride) {
        __m512i doc_bytes = _mm512_loadu_si512((const __m512i*)(doc + i));
        __m512i doc_high = _mm512_and_si512(_mm512_srli_epi16(doc_bytes, 4), mask_half_byte);
        __m512i doc_low = _mm512_and_si512(doc_bytes, mask_half_byte);

        __m512i query_high = _mm512_loadu_si512((const __m512i*)(query + i));
        __m512i query_low = _mm512_loadu_si512((const __m512i*)(query + i + packed_len));

        acc_high = _mm512_dpbusd_epi32(acc_high, doc_high, query_high);
        acc_low = _mm512_dpbusd_epi32(acc_low, doc_low, query_low);
    }

    // Masked tail: handle remaining bytes that don't fill a full 512-bit register.
    // Masked-off lanes load as zero, contributing nothing to the dot product.
    const int rem = packed_len - blk;
    if (rem > 0) {
        __mmask64 mask = (__mmask64)((1ULL << rem) - 1);

        __m512i doc_bytes = _mm512_maskz_loadu_epi8(mask, doc + blk);
        __m512i doc_high = _mm512_and_si512(_mm512_srli_epi16(doc_bytes, 4), mask_half_byte);
        __m512i doc_low = _mm512_and_si512(doc_bytes, mask_half_byte);

        __m512i query_high = _mm512_maskz_loadu_epi8(mask, query + blk);
        __m512i query_low = _mm512_maskz_loadu_epi8(mask, query + blk + packed_len);

        acc_high = _mm512_dpbusd_epi32(acc_high, doc_high, query_high);
        acc_low = _mm512_dpbusd_epi32(acc_low, doc_low, query_low);
    }

    return _mm512_reduce_add_epi32(_mm512_add_epi32(acc_high, acc_low));
}

EXPORT int32_t vec_doti4_2(const int8_t* doc, const int8_t* query, int32_t packed_len) {
    return doti4_inner_avx512(query, doc, packed_len);
}

// `batches` is tuned per export below: BULK uses the most conservative count to
// avoid L1D set aliasing on the contiguous layout; OFFSETS and SPARSE scatter
// their streams across memory, so a higher count further hides vpdpbusd latency
// without aliasing risk.
template <
    typename TData,
    const int8_t*(*mapper)(const TData*, const int32_t, const int32_t*, const int32_t),
    int batches = 2,
    int32_t(*out_mapper)(const int32_t*, const int32_t) = compact_output
>
static inline void doti4_bulk_impl_avx512(
    const TData* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t* offsets,
    int32_t count,
    f32_t* results
) {
    const __m512i mask_half_byte = _mm512_set1_epi8(0x0F);
    constexpr int stride = sizeof(__m512i);
    static_assert(stride == CACHE_LINE_SIZE,
        "spread_prefetch_step<lines_per_iter=1> below assumes one full cache line per iter");
    const int blk = packed_len & ~(stride - 1);
    const int lines_to_fetch = packed_len / CACHE_LINE_SIZE + 1;

    const int rem = packed_len - blk;
    const __mmask64 tail_mask = rem > 0 ? (__mmask64)((1ULL << rem) - 1) : 0;

    int c = 0;

    const int8_t* current_doc_ptrs[batches];
    init_pointers<batches, TData, int8_t, mapper>(current_doc_ptrs, docs, pitch, offsets, 0, count);

    for (; c + batches - 1 < count; c += batches) {
        const int8_t* next_doc_ptrs[batches];
        const bool has_next = c + 2 * batches - 1 < count;
        if (has_next) {
            apply_indexed<batches>([&](auto I) {
                next_doc_ptrs[I] = mapper(docs, c + batches + I, offsets, pitch);
            });
            head_prefetch<batches, 1>(next_doc_ptrs);
        }

        __m512i acc_high[batches];
        __m512i acc_low[batches];
        apply_indexed<batches>([&](auto I) {
            acc_high[I] = _mm512_setzero_si512();
            acc_low[I] = _mm512_setzero_si512();
        });

        int i = 0;
        for (; i < blk; i += stride) {
            if (has_next) {
                spread_prefetch_step<batches, 1, stride>(next_doc_ptrs, i, lines_to_fetch);
            }
            __m512i query_high = _mm512_loadu_si512((const __m512i*)(query + i));
            __m512i query_low = _mm512_loadu_si512((const __m512i*)(query + i + packed_len));

            apply_indexed<batches>([&](auto I) {
                __m512i doc_bytes = _mm512_loadu_si512((const __m512i*)(current_doc_ptrs[I] + i));
                __m512i doc_high = _mm512_and_si512(_mm512_srli_epi16(doc_bytes, 4), mask_half_byte);
                __m512i doc_low = _mm512_and_si512(doc_bytes, mask_half_byte);

                acc_high[I] = _mm512_dpbusd_epi32(acc_high[I], doc_high, query_high);
                acc_low[I] = _mm512_dpbusd_epi32(acc_low[I], doc_low, query_low);
            });
        }

        if (tail_mask) {
            __m512i query_high = _mm512_maskz_loadu_epi8(tail_mask, query + blk);
            __m512i query_low = _mm512_maskz_loadu_epi8(tail_mask, query + blk + packed_len);

            apply_indexed<batches>([&](auto I) {
                __m512i doc_bytes = _mm512_maskz_loadu_epi8(tail_mask, current_doc_ptrs[I] + blk);
                __m512i doc_high = _mm512_and_si512(_mm512_srli_epi16(doc_bytes, 4), mask_half_byte);
                __m512i doc_low = _mm512_and_si512(doc_bytes, mask_half_byte);

                acc_high[I] = _mm512_dpbusd_epi32(acc_high[I], doc_high, query_high);
                acc_low[I] = _mm512_dpbusd_epi32(acc_low[I], doc_low, query_low);
            });
        }

        apply_indexed<batches>([&](auto I) {
            results[out_mapper(offsets, c + I)] = (f32_t)_mm512_reduce_add_epi32(_mm512_add_epi32(acc_high[I], acc_low[I]));
        });

        if (has_next) {
            std::copy_n(next_doc_ptrs, batches, current_doc_ptrs);
        }
    }

    for (; c < count; c++) {
        const int8_t* doc = mapper(docs, c, offsets, pitch);
        results[out_mapper(offsets, c)] = (f32_t)doti4_inner_avx512(query, doc, packed_len);
    }
}

EXPORT void vec_doti4_bulk_2(const int8_t* docs, const int8_t* query, int32_t packed_len, int32_t count, f32_t* results) {
    doti4_bulk_impl_avx512<int8_t, sequential_mapper, 2>(docs, query, packed_len, packed_len, NULL, count, results);
}

EXPORT void vec_doti4_bulk_masked_2(
    const int8_t* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t mask,
    int32_t count,
    f32_t* results
) {
    const int32_t block_mask = clamp_mask(mask, count);
    doti4_bulk_impl_avx512<int8_t, masked_mapper, 4, masked_output>(
        docs, query, packed_len, pitch, &block_mask, __builtin_popcount((uint32_t)block_mask), results);
}

EXPORT void vec_dotd4q8_packed_bulk_2(const int8_t* docs, const int8_t* query, int32_t packed_len, int32_t count, f32_t* results) {
    doti4_bulk_impl_avx512<int8_t, sequential_mapper, 4>(docs, query, packed_len, packed_len, NULL, count, results);
}

EXPORT void vec_dotd4q8_packed_bulk_masked_2(
    const int8_t* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t mask,
    int32_t count,
    f32_t* results
) {
    const int32_t block_mask = clamp_mask(mask, count);
    doti4_bulk_impl_avx512<int8_t, masked_mapper, 4, masked_output>(
        docs, query, packed_len, pitch, &block_mask, __builtin_popcount((uint32_t)block_mask), results);
}

EXPORT void vec_doti4_bulk_sparse_2(
    const void* const* addresses,
    const int8_t* query,
    int32_t packed_len,
    int32_t count,
    f32_t* results
) {
    doti4_bulk_impl_avx512<const int8_t*, sparse_mapper, 4>(
        (const int8_t* const*)addresses, query, packed_len, 0, NULL, count, results);
}
