/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

#ifndef ASH_CORRECTIONS_H
#define ASH_CORRECTIONS_H

#include <cassert>
#include <limits>
#include "vec.h"
#include "vec_common.h"

// AshPostingsListWriter stores five unaligned, big-endian columns. All libvec targets are little-endian.
template<typename T>
static inline T ash_read(const int8_t* corrections, int index) {
    const uint32_t value = load_bytes<4>(corrections + index * sizeof(uint32_t));
    return __builtin_bit_cast(T, __builtin_bswap32(value));
}

// Keep the per-lane maxima independent so the compiler can vectorize the full 32-document block.
// Short blocks use their own column stride. Filtered blocks only read and update selected scores.
template<int lanes>
static inline f32_t ash_apply_corrections(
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
    auto apply = [&](auto convert) {
        auto correct = [&](int i) {
            const f32_t scale = ash_read<f32_t>(corrections, i);
            const f32_t offset = ash_read<f32_t>(corrections, count + i);
            const f32_t docSum = ash_read<int32_t>(corrections, 2 * count + i);
            const f32_t centered = __builtin_fmaf(invQScale, scores[i], __builtin_fmaf(qOffset, docSum, -constantCorrection));
            const f32_t dot = __builtin_fmaf(centered, scale, queryDotCentroid + offset);
            const f32_t score = convert(dot, i);
            scores[i] = score;
            return score;
        };

        f32_t maximum = -std::numeric_limits<f32_t>::infinity();
        if (count == 32 && mask == -1) {
            f32_t maxima[lanes];
            std::fill_n(maxima, lanes, maximum);
            for (int base = 0; base < 32; base += lanes) {
                for (int i = 0; i < lanes; ++i) {
                    maxima[i] = std::max(maxima[i], correct(base + i));
                }
            }
            for (f32_t value : maxima) {
                maximum = std::max(maximum, value);
            }
            return maximum;
        }
        for (uint32_t m = clamp_mask(mask, count); m != 0; m &= m - 1) {
            maximum = std::max(maximum, correct(__builtin_ctz(m)));
        }
        return maximum;
    };

    // Modes match AshScoreCorrections.Native. Preserve Lucene's normalization and the Java FMA order.
    switch (mode) {
        case 0: // dot product and cosine
            return apply([](f32_t dot, int) { return std::max((1.0f + dot) * 0.5f, 0.0f); });
        case 1: // maximum inner product
            return apply([](f32_t dot, int) { return dot < 0.0f ? 1.0f / (1.0f - dot) : dot + 1.0f; });
        case 2: // euclidean
            return apply([&](f32_t dot, int i) {
                const f32_t docCentroidDot = ash_read<f32_t>(corrections, 3 * count + i);
                const f32_t docCentroidSqDist = ash_read<f32_t>(corrections, 4 * count + i);
                const f32_t dist = queryCentroidSqDist + docCentroidSqDist - 2.0f * (dot - docCentroidDot - queryDotCentroid + centroidNormSq);
                return 1.0f / (1.0f + std::max(dist, 0.0f));
            });
        default:
            assert(false && "Unknown ASH similarity");
            return std::numeric_limits<f32_t>::quiet_NaN();
    }
}

#endif // ASH_CORRECTIONS_H
