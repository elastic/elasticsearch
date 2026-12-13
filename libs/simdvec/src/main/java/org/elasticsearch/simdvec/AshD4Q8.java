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
 * Encoding and scoring of 4-bit ASH document codes against a symmetric int8 query, D4Q8, with dot-product instructions
 * ({@code SDOT} on ARM, {@code VPMADDUBSW} / {@code VPDPBUSD} on x86). With one dimension per nibble, an
 * {@link AshFastScan} group would hold a single level, and its table lookup would only replace a multiply, which these
 * instructions do faster.
 *
 * <h2>Terms</h2>
 * Levels, codes, nibbles and raw scores are as in {@link AshFastScan}, except that a level here has 4 bits. A <b>row</b> is
 * the code of one vector, {@link #rowBytes} bytes.
 *
 * <h2>Document layout</h2>
 * Rows are stored one after the other, in the packed-nibble layout of
 * {@link ES940OSQVectorsScorer.QuantEncoding#D4Q4_PACKED} (and of Lucene's int4 vectors): the levels of a vector, padded
 * with zeros to a multiple of {@link #PAD_DIMS} dimensions, are split into two halves, and byte {@code i} of the row holds
 * dimension {@code i} in its high nibble and dimension {@code paddedDims / 2 + i} in its low nibble.
 *
 * <h2>Query</h2>
 * The projected query is quantized symmetrically, {@code q[j] ~= scale * q8[j]} with {@code q8} in
 * {@code [-}{@link #MAX_QUERY_VALUE}{@code , }{@link #MAX_QUERY_VALUE}{@code ]}, one byte per dimension in dimension order
 * and padded like the rows: the unpacked query of {@code D4Q4_PACKED}, with the int8 range. The kernels return the raw score
 * {@code raw = sum_j q8[j] * level[j]} of a row, so {@code <q, levels - center> ~= scale * raw - center * sum_j q[j]}, and
 * no per-document sum of levels is needed.
 */
public final class AshD4Q8 {

    /** Bits per dimension of the codes this layout holds. */
    public static final int BITS_PER_DIM = 4;

    /**
     * Dimensions are padded to a multiple of this, so that a row, and each half of the query, is a multiple of 32 bytes: no
     * kernel needs a scalar tail.
     */
    public static final int PAD_DIMS = 64;

    /** Largest magnitude of a quantized query value, symmetric so that zero stays exact. */
    public static final int MAX_QUERY_VALUE = 127;

    private static final int MAX_LEVEL = (1 << BITS_PER_DIM) - 1;

    private static final float CENTER = MAX_LEVEL / 2f;

    private AshD4Q8() {}

    /** Dimensions after padding to a multiple of {@link #PAD_DIMS}. */
    public static int paddedDims(int nDims) {
        return (nDims + PAD_DIMS - 1) / PAD_DIMS * PAD_DIMS;
    }

    /** Bytes per row. */
    public static int rowBytes(int nDims) {
        return paddedDims(nDims) / 2;
    }

    /**
     * Packs the {@code nDims} levels of one vector, from {@code levels[offset]}, into its row at {@code out[outOffset ..]}.
     * This is the packing of {@code OffHeapQuantizedByteVectorValues.compressBytes}, which simdvec cannot use, without its
     * padded copy of the levels.
     */
    public static void packRow(byte[] levels, int offset, int nDims, byte[] out, int outOffset) {
        int half = rowBytes(nDims);
        // byte i: dimension i in the high nibble, half + i in the low nibble
        for (int i = 0; i < half; i++) {
            int hi = level(levels, offset, nDims, i);
            int lo = level(levels, offset, nDims, half + i);
            out[outOffset + i] = (byte) ((hi << BITS_PER_DIM) | lo);
        }
    }

    private static int level(byte[] levels, int offset, int nDims, int dim) {
        if (dim >= nDims) {
            return 0;
        }
        int level = levels[offset + dim] & 0xFF;
        assert level <= MAX_LEVEL : "level " + level + " does not fit in " + BITS_PER_DIM + " bits";
        return level;
    }

    /** Quantizes the projected query {@code q} of {@code nDims} dimensions, see the class documentation. */
    public static AshPreparedQuery buildQuery(float[] q, int nDims) {
        assert q.length >= nDims : "query of " + q.length + " dimensions for " + nDims;
        float maxAbs = 0;
        double sum = 0;
        for (int j = 0; j < nDims; j++) {
            maxAbs = Math.max(maxAbs, Math.abs(q[j]));
            sum += q[j];
        }
        // symmetric quantization: the largest magnitude maps to MAX_QUERY_VALUE, so zero stays zero
        float scale = maxAbs > 0 ? maxAbs / MAX_QUERY_VALUE : 1f;
        byte[] q8 = new byte[paddedDims(nDims)];
        for (int j = 0; j < nDims; j++) {
            // the clamp only matters when the scale is subnormal: it loses precision, so the quotient can exceed
            // MAX_QUERY_VALUE, or it underflows to 0 and the quotient is infinite
            q8[j] = (byte) Math.clamp(Math.round(q[j] / scale), -MAX_QUERY_VALUE, MAX_QUERY_VALUE);
        }
        // the kernels multiply unsigned levels; subtracting CENTER * sum(q) once centers them for every document
        return new AshPreparedQuery(new ScoringQuery(q8), scale, (float) (-CENTER * sum));
    }
}
