/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// AVX2-vectorized int4 packed-nibble vector operations.
// The "unpacked" vector has 2*packed_len bytes (high nibbles in [0..packed_len),
// low nibbles in [packed_len..2*packed_len)). The "packed" vector has packed_len
// bytes, each holding two 4-bit values.
//
// The unpacked vector is read as signed bytes, so the same kernels score both the
// 4-bit queries of vec_doti4 and the int8 queries of vec_dotd4q8_packed. Only how
// long the 16-bit accumulators may run before widening differs, see I16_STEPS_*.
// The D4Q8 exports score four documents per batch rather than two: measured faster
// in and out of cache, except for masks selecting only a few documents of a block
// out of cache.

#include <stddef.h>
#include <stdint.h>
#include <algorithm>
#include "vec.h"
#include "vec_common.h"
#include "amd64/amd64_vec_common.h"

// maddubs with int4 values produces at most 15*15+15*15 = 450 per 16-bit lane.
// Safe to accumulate floor(32767/450) = 72 iterations before signed 16-bit overflow.
constexpr int I16_STEPS_Q4 = 64;
// With an int8 query a lane gets at most 2*15*127 = 3810 in magnitude per iteration: 8 iterations.
constexpr int I16_STEPS_Q8 = 8;

template <int i16_steps>
static inline int32_t doti4_inner(const int8_t* query, const int8_t* doc, int32_t packed_len) {
    const __m256i mask_half_byte = _mm256_set1_epi8(0x0F);
    const __m256i ones = _mm256_set1_epi16(1);
    __m256i acc = _mm256_setzero_si256();

    constexpr int stride = sizeof(__m256i);
    const int blk = packed_len & ~(stride - 1);

    constexpr int chunk = i16_steps * stride;

    int i = 0;
    while (i < blk) {
        __m256i acc_high16 = _mm256_setzero_si256();
        __m256i acc_low16 = _mm256_setzero_si256();
        const int end = std::min(i + chunk, blk);

        for (; i < end; i += stride) {
            __m256i doc_bytes = _mm256_loadu_si256((const __m256i*)(doc + i));

            // Extract nibbles at 256-bit width.
            // _mm256_srli_epi16 shifts 16-bit lanes; the 0x0F mask cleans cross-byte leakage.
            __m256i doc_high = _mm256_and_si256(_mm256_srli_epi16(doc_bytes, 4), mask_half_byte);
            __m256i doc_low = _mm256_and_si256(doc_bytes, mask_half_byte);

            __m256i query_high = _mm256_loadu_si256((const __m256i*)(query + i));
            __m256i query_low = _mm256_loadu_si256((const __m256i*)(query + i + packed_len));

            // _mm256_maddubs_epi16 multiplies unsigned*signed byte pairs (nibbles * query) and
            // horizontally adds adjacent products into 16-bit results. Accumulate in 16-bit;
            // widen to 32-bit after the chunk.
            acc_high16 = _mm256_add_epi16(acc_high16, _mm256_maddubs_epi16(doc_high, query_high));
            acc_low16 = _mm256_add_epi16(acc_low16, _mm256_maddubs_epi16(doc_low, query_low));
        }

        // Widen 16→32 bit: _mm256_madd_epi16 with ones horizontally adds pairs of
        // signed 16-bit values into 32-bit results, then accumulate into the 32-bit total.
        acc = _mm256_add_epi32(acc, _mm256_madd_epi16(ones, acc_high16));
        acc = _mm256_add_epi32(acc, _mm256_madd_epi16(ones, acc_low16));
    }

    int32_t total = mm256_reduce_epi32<_mm_add_epi32>(acc);

    for (int i = blk; i < packed_len; i++) {
        uint8_t doc_byte = (uint8_t)doc[i];
        total += (doc_byte >> 4) * query[i];
        total += (doc_byte & 0x0F) * query[i + packed_len];
    }
    return total;
}

EXPORT int32_t vec_doti4(const int8_t* doc, const int8_t* query, int32_t packed_len) {
    return doti4_inner<I16_STEPS_Q4>(query, doc, packed_len);
}

template <
    typename TData,
    const int8_t*(*mapper)(const TData*, const int32_t, const int32_t*, const int32_t),
    int batches = 2,
    int32_t(*out_mapper)(const int32_t*, const int32_t) = compact_output,
    int i16_steps = I16_STEPS_Q4>
static inline void doti4_bulk_impl(
    const TData* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t* offsets,
    int32_t count,
    f32_t* results
) {
    const __m256i mask_half_byte = _mm256_set1_epi8(0x0F);
    const __m256i ones = _mm256_set1_epi16(1);
    constexpr int stride = sizeof(__m256i);
    const int blk = packed_len & ~(stride - 1);
    constexpr int chunk = i16_steps * stride;
    const int lines_to_fetch = packed_len / CACHE_LINE_SIZE + 1;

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

        __m256i acc32[batches];
        apply_indexed<batches>([&](auto I) {
            acc32[I] = _mm256_setzero_si256();
        });

        int i = 0;
        while (i < blk) {
            __m256i acc_high16[batches];
            __m256i acc_low16[batches];
            apply_indexed<batches>([&](auto I) {
                acc_high16[I] = _mm256_setzero_si256();
                acc_low16[I] = _mm256_setzero_si256();
            });

            const int end = std::min(i + chunk, blk);

            for (; i < end; i += stride) {
                if (has_next) {
                    spread_prefetch_step<batches, 1, stride>(next_doc_ptrs, i, lines_to_fetch);
                }
                __m256i query_high = _mm256_loadu_si256((const __m256i*)(query + i));
                __m256i query_low = _mm256_loadu_si256((const __m256i*)(query + i + packed_len));

                apply_indexed<batches>([&](auto I) {
                    __m256i doc_bytes = _mm256_loadu_si256((const __m256i*)(current_doc_ptrs[I] + i));
                    __m256i doc_high = _mm256_and_si256(_mm256_srli_epi16(doc_bytes, 4), mask_half_byte);
                    __m256i doc_low = _mm256_and_si256(doc_bytes, mask_half_byte);

                    acc_high16[I] = _mm256_add_epi16(acc_high16[I], _mm256_maddubs_epi16(doc_high, query_high));
                    acc_low16[I] = _mm256_add_epi16(acc_low16[I], _mm256_maddubs_epi16(doc_low, query_low));
                });
            }

            apply_indexed<batches>([&](auto I) {
                acc32[I] = _mm256_add_epi32(acc32[I], _mm256_madd_epi16(ones, acc_high16[I]));
                acc32[I] = _mm256_add_epi32(acc32[I], _mm256_madd_epi16(ones, acc_low16[I]));
            });
        }

        int32_t res[batches];
        apply_indexed<batches>([&](auto I) {
            res[I] = mm256_reduce_epi32<_mm_add_epi32>(acc32[I]);
        });

        for (; i < packed_len; i++) {
            int8_t query_high_val = query[i];
            int8_t query_low_val = query[i + packed_len];
            apply_indexed<batches>([&](auto I) {
                uint8_t doc_byte = (uint8_t)current_doc_ptrs[I][i];
                res[I] += (doc_byte >> 4) * query_high_val;
                res[I] += (doc_byte & 0x0F) * query_low_val;
            });
        }

        apply_indexed<batches>([&](auto I) {
            results[out_mapper(offsets, c + I)] = (f32_t)res[I];
        });
        if (has_next) {
            std::copy_n(next_doc_ptrs, batches, current_doc_ptrs);
        }
    }

    for (; c < count; c++) {
        const int8_t* doc = mapper(docs, c, offsets, pitch);
        results[out_mapper(offsets, c)] = (f32_t)doti4_inner<i16_steps>(query, doc, packed_len);
    }
}

EXPORT void vec_doti4_bulk(const int8_t* docs, const int8_t* query, int32_t packed_len, int32_t count, f32_t* results) {
    doti4_bulk_impl<int8_t, sequential_mapper>(docs, query, packed_len, packed_len, NULL, count, results);
}

EXPORT void vec_doti4_bulk_masked(
    const int8_t* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t mask,
    int32_t count,
    f32_t* results
) {
    const int32_t block_mask = clamp_mask(mask, count);
    doti4_bulk_impl<int8_t, masked_mapper, 2, masked_output>(
        docs, query, packed_len, pitch, &block_mask, __builtin_popcount((uint32_t)block_mask), results);
}

EXPORT void vec_dotd4q8_packed_bulk(const int8_t* docs, const int8_t* query, int32_t packed_len, int32_t count, f32_t* results) {
    doti4_bulk_impl<int8_t, sequential_mapper, 4, compact_output, I16_STEPS_Q8>(
        docs, query, packed_len, packed_len, NULL, count, results);
}

EXPORT void vec_dotd4q8_packed_bulk_masked(
    const int8_t* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t mask,
    int32_t count,
    f32_t* results
) {
    const int32_t block_mask = clamp_mask(mask, count);
    doti4_bulk_impl<int8_t, masked_mapper, 4, masked_output, I16_STEPS_Q8>(
        docs, query, packed_len, pitch, &block_mask, __builtin_popcount((uint32_t)block_mask), results);
}

EXPORT void vec_doti4_bulk_sparse(
    const void* const* addresses,
    const int8_t* query,
    int32_t packed_len,
    int32_t count,
    f32_t* results
) {
    doti4_bulk_impl<const int8_t*, sparse_mapper>((const int8_t* const*)addresses, query, packed_len, 0, NULL, count, results);
}
