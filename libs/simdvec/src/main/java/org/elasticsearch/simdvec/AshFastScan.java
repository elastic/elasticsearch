/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

/**
 * FastScan encoding and scoring of 1 and 2 bit ASH document codes ({@link AshInt4Row} holds 4 bit ones): a query is turned
 * into small per-query lookup tables, and a block of up to {@link #BLOCK_SIZE} documents is scored by table lookups
 * ({@code pshufb} on x86, {@code tbl} on ARM). The query keeps about 7 bits of precision per table entry; the scoring cost
 * does not depend on that precision.
 *
 * <h2>Groups and tables</h2>
 * The projected dimensions of a vector are split into consecutive 4-bit groups of
 * {@code dimsPerGroup = 4 / bitsPerDim} dimensions: group {@code m} holds dimensions
 * {@code m * dimsPerGroup .. (m + 1) * dimsPerGroup - 1}, dimension {@code s} of the group in bits {@code s * bitsPerDim}
 * of its 4-bit value. The number of groups is rounded up to an even number, padding with groups that are always 0 (and so
 * are the trailing dimensions of a partial group).
 * <p>
 * For a projected query {@code q}, group {@code m} has a table of 16 entries: entry {@code e} approximates
 * {@code sum_s q[m * dimsPerGroup + s] * (level_s(e) - center)}, the contribution of the group to
 * {@code <q, code - center>} when its 4-bit value is {@code e}, where {@code center = (2^bitsPerDim - 1) / 2} centers the
 * unsigned levels. Entries are quantized to {@code [0, }{@link #MAX_ENTRY}{@code ]} with a per-group minimum and one scale
 * per query, so the integer sum of the looked-up entries {@code raw} of a document gives
 * {@code <q, code - center> ~= raw * scale + bias}, see {@link AshPreparedQuery}. The tables of two consecutive groups
 * ({@code 2p}, {@code 2p + 1}) are stored next to each other, 32 bytes per pair.
 *
 * <h2>Document layout</h2>
 * Documents are stored in blocks of up to {@link #BLOCK_SIZE} vectors, pair by pair: for each pair of groups {@code p}, one
 * byte per vector of the block, in vector order, holding group {@code 2p} in its low nibble and group {@code 2p + 1} in its
 * high nibble. A block of {@code n} vectors is therefore {@code n * pairs} bytes, the same as storing the vectors one after
 * the other, and the layout does not depend on the CPU it is scored on. The last block of a posting list is usually not
 * full: it is stored with a stride of its own size rather than padded to {@link #BLOCK_SIZE}, which saves the codes of up to
 * 31 vectors per posting list, at the cost of having to score it with the count it was packed with.
 */
public final class AshFastScan {

    /** Documents per block, the number of vectors a kernel scores at once. */
    public static final int BLOCK_SIZE = 32;

    /** Bits of a group, the unit a table lookup covers. */
    public static final int GROUP_BITS = 4;

    /** Entries of a group's table, one per value of the group. */
    public static final int TABLE_ENTRIES = 1 << GROUP_BITS;

    /**
     * Largest table entry. Seven bits let the kernels add the entries of a pair of groups in a byte before widening them,
     * at a precision loss well below that of the document codes.
     */
    public static final int MAX_ENTRY = 127;

    /** Bytes of tables per pair of groups. */
    public static final int TABLE_BYTES_PER_PAIR = 2 * TABLE_ENTRIES;

    private AshFastScan() {}

    /** Number of pairs of 4-bit groups of a vector, which is also its size in bytes. */
    public static int pairs(int nDims, int bitsPerDim) {
        checkBits(bitsPerDim);
        return computePairs(nDims, bitsPerDim);
    }

    private static int computePairs(int nDims, int bitsPerDim) {
        int groups = (nDims * bitsPerDim + GROUP_BITS - 1) / GROUP_BITS;
        return (groups + 1) / 2;
    }

    /**
     * Packs the codes of a block of vectors into {@code out}, in the layout of the class documentation.
     * <p>
     * As in the BBQ packing of {@link ESVectorUtil#pack1BitValues} and {@link ESVectorUtil#pack2BitValues}, several levels
     * share a byte. Here a byte holds two 4-bit groups of one vector, and the bytes of the block's vectors are interleaved
     * pair by pair, so that a kernel reads the same pair of groups of every vector of the block at once.
     *
     * @param levels the unsigned levels of the vectors, each in {@code [0, 2^bitsPerDim)}: one byte per dimension,
     *               {@code nDims} per vector, vector after vector
     * @param count the number of vectors in the block, at most {@link #BLOCK_SIZE}
     * @param nDims the number of dimensions of each vector
     * @param bitsPerDim the bits of each level, 1 or 2
     * @param out receives the {@code count * pairs(nDims, bitsPerDim)} bytes of the block
     */
    public static void packBlock(byte[] levels, int count, int nDims, int bitsPerDim, byte[] out) {
        checkBits(bitsPerDim);
        if (count < 1 || count > BLOCK_SIZE) {
            throw new IllegalArgumentException("block of " + count + " vectors, must be in [1, " + BLOCK_SIZE + "]");
        }
        final int pairs = computePairs(nDims, bitsPerDim);
        final int dimsPerGroup = GROUP_BITS / bitsPerDim;
        for (int i = 0; i < count; i++) {
            final int base = i * nDims;
            for (int p = 0; p < pairs; p++) {
                // pair p holds groups 2p (low nibble) and 2p + 1 (high nibble); its bytes for the block's vectors are
                // stored together, vector i at p * count + i
                int lo = group(levels, base, nDims, 2 * p * dimsPerGroup, dimsPerGroup, bitsPerDim);
                int hi = group(levels, base, nDims, (2 * p + 1) * dimsPerGroup, dimsPerGroup, bitsPerDim);
                out[p * count + i] = (byte) (lo | (hi << GROUP_BITS));
            }
        }
    }

    /**
     * The 4-bit value of the group starting at dimension {@code firstDim}, with dimension {@code s} of the group in bits
     * {@code s * bitsPerDim}.
     */
    private static int group(byte[] levels, int base, int nDims, int firstDim, int dimsPerGroup, int bitsPerDim) {
        int v = 0;
        // dimensions past nDims (padding of the last group) are left at 0
        for (int s = 0; s < dimsPerGroup && firstDim + s < nDims; s++) {
            int level = levels[base + firstDim + s] & 0xFF;
            assert level < 1 << bitsPerDim : "level " + level + " does not fit in " + bitsPerDim + " bits";
            v |= level << (s * bitsPerDim);
        }
        return v;
    }

    /**
     * Builds the lookup tables for the projected query {@code q} of {@code nDims} dimensions, see the class documentation.
     * The prepared query's scale is the inverse of the scale the entries were quantized with.
     */
    public static AshPreparedQuery buildQuery(float[] q, int nDims, int bitsPerDim) {
        checkBits(bitsPerDim);
        final int dimsPerGroup = GROUP_BITS / bitsPerDim;
        final int mask = (1 << bitsPerDim) - 1;
        final float center = mask / 2.0f;
        final int groups = 2 * computePairs(nDims, bitsPerDim);
        final float[] tables = new float[groups * TABLE_ENTRIES];
        final float[] mins = new float[groups];
        float maxSpan = 0;
        // first the exact tables: entry e of group m is the group's contribution to <q, code - center> when the group's
        // 4-bit value is e, the sum over its dimensions s of q times the centered level that e holds in bits s * bitsPerDim
        for (int m = 0; m < groups; m++) {
            float min = Float.POSITIVE_INFINITY;
            float max = Float.NEGATIVE_INFINITY;
            for (int e = 0; e < TABLE_ENTRIES; e++) {
                float value = 0;
                for (int s = 0; s < dimsPerGroup; s++) {
                    int dim = m * dimsPerGroup + s;
                    if (dim < nDims) {
                        value = Math.fma(q[dim], ((e >>> (s * bitsPerDim)) & mask) - center, value);
                    }
                }
                tables[m * TABLE_ENTRIES + e] = value;
                min = Math.min(min, value);
                max = Math.max(max, value);
            }
            mins[m] = min;
            maxSpan = Math.max(maxSpan, max - min);
        }
        // then quantize every table relative to its own minimum, with one scale for all of them so that entries of different
        // groups add up; the minimums, which every code adds once per group, add up to the bias
        final float tableScale = maxSpan > 0 ? MAX_ENTRY / maxSpan : 1f;
        final byte[] quantized = new byte[groups * TABLE_ENTRIES];
        double bias = 0;
        for (int m = 0; m < groups; m++) {
            bias += mins[m];
            for (int e = 0; e < TABLE_ENTRIES; e++) {
                int v = Math.round(tableScale * (tables[m * TABLE_ENTRIES + e] - mins[m]));
                quantized[m * TABLE_ENTRIES + e] = (byte) Math.clamp(v, 0, MAX_ENTRY);
            }
        }
        return new AshPreparedQuery(new ScoringQuery(quantized), 1f / tableScale, (float) bias);
    }

    private static void checkBits(int bitsPerDim) {
        if (bitsPerDim != 1 && bitsPerDim != 2) {
            throw new IllegalArgumentException("FastScan needs 1 or 2 bits per dimension, got " + bitsPerDim);
        }
    }
}
