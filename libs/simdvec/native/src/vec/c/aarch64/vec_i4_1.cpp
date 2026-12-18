/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// NEON-vectorized int4 packed-nibble vector operations.
// The "unpacked" vector has 2*packed_len bytes (high nibbles in [0..packed_len),
// low nibbles in [packed_len..2*packed_len)). The "packed" vector has packed_len
// bytes, each holding two 4-bit values.
//
// The unpacked vector is read as signed bytes, so the same kernels score both the
// 4-bit queries of vec_doti4 and the int8 queries of vec_dotd4q8_packed: SDOT
// multiplies the unsigned nibbles (0..15, which fit in a signed byte) with the
// query bytes into 32-bit lanes, which never overflow.

#include <stddef.h>
#include <arm_neon.h>
#include <algorithm>
#include "vec.h"
#include "vec_common.h"
#include "aarch64/aarch64_vec_common.h"

static inline int32_t doti4_inner(const int8_t* query, const int8_t* doc, int32_t packed_len) {
    const uint8x16_t mask_half_byte = vdupq_n_u8(0x0F);
    int32x4_t acc_high = vdupq_n_s32(0);
    int32x4_t acc_low = vdupq_n_s32(0);

    constexpr int stride = sizeof(uint8x16_t);
    const int blk = packed_len & ~(stride - 1);

    for (int i = 0; i < blk; i += stride) {
        uint8x16_t doc_bytes = vld1q_u8((const uint8_t*)(doc + i));
        int8x16_t doc_high = vreinterpretq_s8_u8(vshrq_n_u8(doc_bytes, 4));
        int8x16_t doc_low = vreinterpretq_s8_u8(vandq_u8(doc_bytes, mask_half_byte));

        int8x16_t query_high = vld1q_s8(query + i);
        int8x16_t query_low = vld1q_s8(query + i + packed_len);

        // vdotq_s32 multiplies groups of 4 signed 8-bit values and accumulates
        // directly into 32-bit lanes
        acc_high = vdotq_s32(acc_high, doc_high, query_high);
        acc_low = vdotq_s32(acc_low, doc_low, query_low);
    }

    int32_t total = vaddvq_s32(vaddq_s32(acc_high, acc_low));

    for (int i = blk; i < packed_len; i++) {
        uint8_t doc_byte = (uint8_t)doc[i];
        total += (doc_byte >> 4) * query[i];
        total += (doc_byte & 0x0F) * query[i + packed_len];
    }
    return total;
}

EXPORT int32_t vec_doti4(const int8_t* doc, const int8_t* query, int32_t packed_len) {
    return doti4_inner(query, doc, packed_len);
}

template <
    typename TData,
    const int8_t*(*mapper)(const TData*, const int32_t, const int32_t*, const int32_t),
    int batches = 4,
    int32_t(*out_mapper)(const int32_t*, const int32_t) = compact_output>
static inline void doti4_bulk_impl(
    const TData* docs,
    const int8_t* query,
    int32_t packed_len,
    int32_t pitch,
    const int32_t* offsets,
    int32_t count,
    f32_t* results
) {
    const uint8x16_t mask_half_byte = vdupq_n_u8(0x0F);
    constexpr int stride = sizeof(uint8x16_t);
    const int blk = packed_len & ~(stride - 1);

    int c = 0;

    for (; c + batches - 1 < count; c += batches) {
        const int8_t* doc_ptrs[batches];
        int32x4_t acc_high[batches];
        int32x4_t acc_low[batches];

        apply_indexed<batches>([&](auto I) {
            doc_ptrs[I] = mapper(docs, c + I, offsets, pitch);
            acc_high[I] = vdupq_n_s32(0);
            acc_low[I] = vdupq_n_s32(0);
        });

        int i = 0;
        for (; i < blk; i += stride) {
            int8x16_t query_high = vld1q_s8(query + i);
            int8x16_t query_low = vld1q_s8(query + i + packed_len);

            apply_indexed<batches>([&](auto I) {
                uint8x16_t doc_bytes = vld1q_u8((const uint8_t*)(doc_ptrs[I] + i));
                int8x16_t doc_high = vreinterpretq_s8_u8(vshrq_n_u8(doc_bytes, 4));
                int8x16_t doc_low = vreinterpretq_s8_u8(vandq_u8(doc_bytes, mask_half_byte));

                acc_high[I] = vdotq_s32(acc_high[I], doc_high, query_high);
                acc_low[I] = vdotq_s32(acc_low[I], doc_low, query_low);
            });
        }

        int32_t res[batches];
        apply_indexed<batches>([&](auto I) {
            res[I] = vaddvq_s32(vaddq_s32(acc_high[I], acc_low[I]));
        });

        for (; i < packed_len; i++) {
            int8_t query_high_val = query[i];
            int8_t query_low_val = query[i + packed_len];
            apply_indexed<batches>([&](auto I) {
                uint8_t doc_byte = (uint8_t)doc_ptrs[I][i];
                res[I] += (doc_byte >> 4) * query_high_val;
                res[I] += (doc_byte & 0x0F) * query_low_val;
            });
        }

        apply_indexed<batches>([&](auto I) {
            results[out_mapper(offsets, c + I)] = (f32_t)res[I];
        });
    }

    for (; c < count; c++) {
        const int8_t* doc = mapper(docs, c, offsets, pitch);
        results[out_mapper(offsets, c)] = (f32_t)doti4_inner(query, doc, packed_len);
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
    doti4_bulk_impl<int8_t, masked_mapper, 4, masked_output>(
        docs, query, packed_len, pitch, &block_mask, __builtin_popcount((uint32_t)block_mask), results);
}

EXPORT void vec_dotd4q8_packed_bulk(const int8_t* docs, const int8_t* query, int32_t packed_len, int32_t count, f32_t* results) {
    doti4_bulk_impl<int8_t, sequential_mapper>(docs, query, packed_len, packed_len, NULL, count, results);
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
    doti4_bulk_impl<int8_t, masked_mapper, 4, masked_output>(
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
