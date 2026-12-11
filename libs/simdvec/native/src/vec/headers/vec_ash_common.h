/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

// The bulk loop of the ASH int4 row kernels (see org.elasticsearch.simdvec.AshInt4Row), shared by every architecture.
// Include it after the architecture's vec_common header, which defines mask_select for the masked mappers.

#ifndef VEC_ASH_COMMON_INCLUDED
#define VEC_ASH_COMMON_INCLUDED

#include <stdint.h>
#include "vec.h"
#include "vec_common.h"

// Scores `count` int4 rows against an int8 query of `dims` bytes: the i-th row, at mapper(rows, i, offsets, pitch), into
// results[out_mapper(offsets, i)]. Kernel::score<N> scores N rows at once; batches of four share the query loads.
template <
    typename Kernel,
    const uint8_t*(*mapper)(const uint8_t*, const int32_t, const int32_t*, const int32_t),
    int32_t(*out_mapper)(const int32_t*, const int32_t) = compact_output
>
static inline void ash_d4q8_bulk(
    const uint8_t* rows,
    const int8_t* query,
    const int32_t dims,
    const int32_t pitch,
    const int32_t* offsets,
    const int32_t count,
    f32_t* results
) {
    constexpr int batches = 4;
    // plain loops over the batch: with apply_indexed here, clang scored NEON rows half as fast
    int c = 0;
    for (; c + batches <= count; c += batches) {
        const uint8_t* batch[batches];
        for (int b = 0; b < batches; b++) {
            batch[b] = mapper(rows, c + b, offsets, pitch);
        }
        int32_t sums[batches];
        Kernel::template score<batches>(batch, query, dims, sums);
        for (int b = 0; b < batches; b++) {
            results[out_mapper(offsets, c + b)] = (f32_t)sums[b];
        }
    }
    for (; c < count; c++) {
        const uint8_t* batch[1] = {mapper(rows, c, offsets, pitch)};
        int32_t sums[1];
        Kernel::template score<1>(batch, query, dims, sums);
        results[out_mapper(offsets, c)] = (f32_t)sums[0];
    }
}

#endif
