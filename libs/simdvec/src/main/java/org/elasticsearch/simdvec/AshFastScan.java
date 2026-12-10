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
 * ({@code pshufb} on x86, {@code tbl} on ARM).
 *
 * <h2>Principles</h2>
 * The key principle here is to <em>pre-calculate</em> all possible dot product values of a document with a specific query
 * vector; this means the actual dot-product calculation is a series of simple table lookups that can use specific SIMD instructions.
 * <p>
 * The basics: dot-product is adding together the product of each consecutive dimension of the query and document dimensions:<br/>
 * {@code q0*d0 + q1*d1 + q2*d2 + q3*d3 + ...}<br/>
 * ASH has already spherical-quantized the document vectors to a small number of bits - this implementation
 * works with 1 or 2 bit quantization.
 * <p>
 * The input to this algorithm is the ASH projected query as <em>floats</em>.
 * The documents that will be scored against it are <em>1 or 2 bits</em>,
 * representing the spherically quantized values shifted by +0.5 or +1.5 to get the values all positive (the level).
 * <p>
 * To compute this naively, the dot product is {@code float0*(level0 - center) + float1*(level1 - center) + ...}.
 * Notice, however, that the total number of bit configurations for each dimension is actually very small -
 * each {@code bitsN} value is only 1 or 2 bits, and so each multiplication will only have either 2 (1 bit)
 * or 4 (2 bit) possible results.
 * If we were to concatenate groups of bit dimensions together into a 4-bit nibble, there's only 16 possible outcomes
 * of that subsection of the calculation. That's small enough to do a table lookup on.
 *
 * <h2>The tables</h2>
 * Each set of 4 (1-bit) or 2 (2-bit) consecutive dimensions are concatenated together into a group of 4 bits.
 * Each of the 16 possible bit patterns is used to pre-calculate the dot-product subsection result for that bit pattern,
 * based on the float query values, and recorded for each group. For example, for 1-bit document vectors,
 * where each bit represents either -0.5 or +0.5:
 *
 * <h3>Group 0</h3>
 * <ul>
 *     <li>{@code 0000 -> float0*-0.5 + float1*-0.5 + float2*-0.5 + float3*-0.5}</li>
 *     <li>{@code 0001 -> float0*+0.5 + float1*-0.5 + float2*-0.5 + float3*-0.5}</li>
 *     <li>{@code 0010 -> float0*-0.5 + float1*+0.5 + float2*-0.5 + float3*-0.5}</li>
 *     <li>{@code 0011 -> float0*+0.5 + float1*+0.5 + float2*-0.5 + float3*-0.5}</li>
 *     <li>...</li>
 *     <li>{@code 1101 -> float0*+0.5 + float1*-0.5 + float2*+0.5 + float3*+0.5}</li>
 *     <li>...</li>
 *     <li>{@code 1111 -> float0*+0.5 + float1*+0.5 + float2*+0.5 + float3*+0.5}</li>
 * </ul>
 * <h3>Group 1</h3>
 * <ul>
 *     <li>...</li>
 *     <li>{@code 1001 -> float4*+0.5 + float5*-0.5 + float6*-0.5 + float7*+0.5}</li>
 *     <li>...</li>
 * </ul>
 *
 * This could be stored directly on-disk simply as an array of floats. However...
 *
 * <h2>Table quantization</h2>
 * The SIMD table lookup commands operate on 16-byte registers. So, rather than storing the group tables as floats,
 * we quantize the values to 7 bits first (so adding results from a pair together doesn't overflow a byte).
 * To keep the math at the end consistent, the tables are quantized <em>across the whole query:</em>
 * <ol>
 *     <li>Each group has a <em>bias</em> added to make every value positive, based on the lowest value in that group's table.</li>
 *     <li>
 *         The values are scaled to uint7 values using the <em>maximum single group span across all groups</em>.
 *         This is the <em>tableScale</em>.
 *     </li>
 * </ol>
 *
 * The group biases are then negated and summed together to produce an overall bias, meaning the final ASH score can be calculated as
 * <p>
 * {@code int raw = tbl0[bits0-3] + tbl1[bits4-7] + tbl2[bits8-11] + ...}<br/>
 * {@code float score = raw / tableScale + bias}.
 * <p>
 * This score is then used as the ASH code score for the vector.
 *
 * <h2>Storage</h2>
 * To aid with group lookup, the document bits need to be stored in a format that corresponds with the group format,
 * allowing for fast sequential bulk scoring.
 * <ul>
 *     <li>Each group is 4 document bits (either 4 or 2 document dimensions)</li>
 *     <li>The document bits for consecutive pairs of groups are concatenated together into a single byte</li>
 *     <li>Any remaining tail bits are set to zero</li>
 *     <li>The pairs for a block of 32 document vectors (or whatever is left in the tail) are striped and concatenated.</li>
 * </ul>
 * The SIMD operations can then load 16 bytes into a single register, split them into 2 sets of nibbles, and do a single table lookup
 * on each set of nibbles at once - each nibble is part of the same group, with the same lookup table.
 *
 * <h2>Terms</h2>
 * The terms used in this class and others are:
 * <ul>
 *   <li><b>level</b>: the quantized value of one dimension, either 1 or 2 bits.</li>
 *   <li><b>code</b>: the packed bytes that store a subsection of the levels of a vector.</li>
 *   <li><b>group</b>: the levels of the {@code dimsPerGroup = 4 / bitsPerDim} consecutive dimensions that fill one nibble
 *       of a code. Group {@code m} holds dimensions {@code m * dimsPerGroup} to {@code (m + 1) * dimsPerGroup - 1}; the
 *       level of dimension {@code s} of the group is in bits {@code s * bitsPerDim} of the nibble.</li>
 *   <li><b>pair</b>: groups {@code 2p} and {@code 2p + 1}, which make byte {@code p} of a code, group {@code 2p} in the low
 *       nibble. A code is {@link #pairs} bytes.</li>
 *   <li><b>block</b>: up to {@link #BLOCK_SIZE} vectors whose codes are interleaved pair by pair.</li>
 *   <li><b>table</b>: the 16 entries the query has for a group. Entry at index {@code e} is the group's contribution to the dot
 *       product when the group's nibble is {@code e}.</li>
 *   <li><b>raw score</b>: the integer sum of the table entries a vector's nibbles select, which {@link AshPreparedQuery} then
 *       maps to the dot product.</li>
 * </ul>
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
        // round up to a whole number of bytes (extra bits will be left as zero)
        int groups = (nDims * bitsPerDim + GROUP_BITS - 1) / GROUP_BITS;
        return (groups + 1) / 2;
    }

    /**
     * Packs the levels of a block of vectors into their codes in {@code out}.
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
            assert level < (1 << bitsPerDim) : "level " + level + " does not fit in " + bitsPerDim + " bits";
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
        // contains the tables for all the groups, concatenated together
        final float[] tables = new float[groups * TABLE_ENTRIES];
        // the minimum value of each group
        final float[] mins = new float[groups];
        // the maximum group span across all groups
        float maxSpan = 0;
        // first the exact tables: entry e of group m is the group's contribution to <q, levels - center> when the group's
        // nibble is e, the sum over its dimensions s of q times the centered level that nibble e holds in bits s * bitsPerDim
        for (int m = 0; m < groups; m++) {
            float min = Float.POSITIVE_INFINITY;
            float max = Float.NEGATIVE_INFINITY;
            // pre-calculate the result for each table entry e
            // =sum{floatN * (level - center)}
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
        final byte[] quantizedTables = new byte[groups * TABLE_ENTRIES];
        double bias = 0;
        for (int m = 0; m < groups; m++) {
            bias += mins[m];
            for (int e = 0; e < TABLE_ENTRIES; e++) {
                int v = Math.round(tableScale * (tables[m * TABLE_ENTRIES + e] - mins[m]));
                quantizedTables[m * TABLE_ENTRIES + e] = (byte) Math.clamp(v, 0, MAX_ENTRY);
            }
        }
        return new AshPreparedQuery(new ScoringQuery(quantizedTables), 1f / tableScale, (float) bias);
    }

    private static void checkBits(int bitsPerDim) {
        if (bitsPerDim != 1 && bitsPerDim != 2) {
            throw new IllegalArgumentException("FastScan needs 1 or 2 bits per dimension, got " + bitsPerDim);
        }
    }
}
