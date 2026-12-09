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
 * into small per-query lookup tables, and a block of up to {@link #BLOCK_SIZE} vectors is scored by table lookups
 * ({@code pshufb} on x86, {@code tbl} on ARM). The query keeps about 7 bits of precision per table entry; the scoring cost
 * does not depend on that precision.
 *
 * <h2>Terms</h2>
 * <ul>
 *   <li><b>level</b>: the quantized value of one dimension, an unsigned integer in {@code [0, 2^bitsPerDim)}.</li>
 *   <li><b>code</b>: the packed bytes that store the levels of a vector.</li>
 *   <li><b>group</b>: the levels of the {@code dimsPerGroup = 4 / bitsPerDim} consecutive dimensions that fill one nibble
 *       of a code. Group {@code m} holds dimensions {@code m * dimsPerGroup} to {@code (m + 1) * dimsPerGroup - 1}, the
 *       level of dimension {@code s} of the group in bits {@code s * bitsPerDim} of the nibble.</li>
 *   <li><b>pair</b>: groups {@code 2p} and {@code 2p + 1}, which make byte {@code p} of a code, group {@code 2p} in the low
 *       nibble. A code is {@link #pairs} bytes.</li>
 *   <li><b>block</b>: up to {@link #BLOCK_SIZE} vectors whose codes are interleaved pair by pair.</li>
 *   <li><b>table</b>: the 16 entries the query has for a group. Entry {@code e} is the group's contribution to the dot
 *       product when the group's nibble is {@code e}.</li>
 *   <li><b>raw score</b>: the integer sum of the table entries a vector's nibbles select, which {@link AshPreparedQuery}
 *       maps to the dot product.</li>
 * </ul>
 * The number of groups is rounded up to an even number, padding with groups whose nibble is always 0, as are the bits of the
 * missing dimensions of a partial group.
 *
 * <h2>Document layout</h2>
 * A block of {@code n} vectors stores pair {@code 0} of every vector, in vector order, then pair {@code 1} of every
 * vector, and so on: byte {@code p} of vector {@code i}'s code is at {@code p * n + i}. A block is therefore
 * {@code n * pairs} bytes, the same as its codes one after the other, and the layout does not depend on the CPU it is
 * scored on. The last block of a posting list is usually not full: it is stored with a stride of its own size rather than
 * padded to {@link #BLOCK_SIZE}, which saves the codes of up to 31 vectors per posting list, at the cost of having to score
 * it with the count it was packed with.
 * <p>
 * For example, with 2 bits per dimension and 8 dimensions:
 * <pre>
 * levels         3  0 |  1  2 |  2  1 |  0  3
 * group nibbles     3 |     9 |     6 |    12    (level of dimension 2m in bits 0-1, of 2m + 1 in bits 2-3)
 * code           0x93 (pair 0: nibbles 3, 9), 0xC6 (pair 1: nibbles 6, 12)
 * block of 3     v0 pair 0, v1 pair 0, v2 pair 0, v0 pair 1, v1 pair 1, v2 pair 1
 * raw score      T0[3] + T1[9] + T2[6] + T3[12], where Tm is the table of group m
 * </pre>
 *
 * <h2>Tables</h2>
 * For a projected query {@code q}, entry {@code e} of the table of group {@code m} approximates
 * {@code sum_s q[m * dimsPerGroup + s] * (level_s(e) - center)}, where {@code level_s(e)} is the level of dimension
 * {@code s} of the group in nibble {@code e} and {@code center = (2^bitsPerDim - 1) / 2} centers the levels. Entries are
 * quantized to {@code [0, }{@link #MAX_ENTRY}{@code ]} with a per-group minimum and one scale per query, so the raw score
 * {@code raw} of a vector gives {@code <q, levels - center> ~= raw * scale + bias}, see {@link AshPreparedQuery}. The
 * tables of a pair are stored next to each other, group {@code 2p} first, 32 bytes per pair.
 */
public final class AshFastScan {

    /** Vectors per block, the number a kernel scores at once. */
    public static final int BLOCK_SIZE = 32;

    /** Bits of a group: one nibble, the unit a table lookup covers. */
    public static final int GROUP_BITS = 4;

    /** Entries of a group's table, one per value of its nibble. */
    public static final int TABLE_ENTRIES = 1 << GROUP_BITS;

    /**
     * Largest table entry. Seven bits let the kernels add the two entries of a pair in a byte before widening them,
     * at a precision loss well below that of the document codes.
     */
    public static final int MAX_ENTRY = 127;

    /** Bytes of tables per pair. */
    public static final int TABLE_BYTES_PER_PAIR = 2 * TABLE_ENTRIES;

    private AshFastScan() {}

    /** Number of pairs of a vector, which is also the size of its code in bytes. */
    public static int pairs(int nDims, int bitsPerDim) {
        checkBits(bitsPerDim);
        return computePairs(nDims, bitsPerDim);
    }

    private static int computePairs(int nDims, int bitsPerDim) {
        int groups = (nDims * bitsPerDim + GROUP_BITS - 1) / GROUP_BITS;
        return (groups + 1) / 2;
    }

    /**
     * Packs the levels of a block of vectors into their codes in {@code out}, interleaved as in the class documentation.
     * <p>
     * As in the BBQ packing of {@link ESVectorUtil#pack1BitValues} and {@link ESVectorUtil#pack2BitValues}, several levels
     * share a byte. Here a byte is a pair of one vector, and the codes of the block's vectors are interleaved pair by pair,
     * so that a kernel reads the same pair of every vector of the block at once.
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
     * The nibble of the group starting at dimension {@code firstDim}, with the level of dimension {@code s} of the group in
     * bits {@code s * bitsPerDim}.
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
        // first the exact tables: entry e of group m is the group's contribution to <q, levels - center> when the group's
        // nibble is e, the sum over its dimensions s of q times the centered level that nibble e holds in bits s * bitsPerDim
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
        // groups add up; the minimums, which every raw score includes once per group, add up to the bias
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
