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
 * Encoding and scoring of 4-bit ASH document codes as rows of nibbles, scored against a symmetric int8 query with
 * dot-product instructions ({@code SDOT} on ARM, {@code VPMADDUBSW} / {@code VPDPBUSD} on x86). With one dimension per
 * nibble, an {@link AshFastScan} group would hold a single level, and its table lookup would only replace a multiply, which
 * these instructions do faster.
 *
 * <h2>Terms</h2>
 * Levels, codes, nibbles and raw scores are as in {@link AshFastScan}, except that a level here has 4 bits. In addition:
 * <ul>
 *   <li><b>row</b>: the code of one vector, {@link #rowBytes} bytes, one nibble per dimension.</li>
 *   <li><b>chunk</b>: {@link #CHUNK_DIMS} consecutive dimensions of a row, the 64 bytes of one load. A row ends in a full
 *       chunk or in a half chunk of {@link #PAD_DIMS} dimensions.</li>
 * </ul>
 *
 * <h2>Document layout</h2>
 * Rows are stored one after the other: the levels of the vector, padded with zeros to a multiple of {@link #PAD_DIMS}, in
 * chunks, where byte {@code i} of a chunk holds dimension {@code i} of the chunk in its low nibble and dimension
 * {@code CHUNK_DIMS / 2 + i} in its high nibble. In a final half chunk, byte {@code i} holds dimensions {@code i} and
 * {@code PAD_DIMS / 2 + i}, see {@link #chunkHalf}.
 * <p>
 * This is not the packed-nibble layout of Lucene's int4 vectors, which pairs dimension {@code i} with {@code dims / 2 + i}
 * across the whole vector, high nibble first. Its kernels score an unsigned 4-bit query, which cannot hold this layout's
 * signed int8 one, so they could not be shared in any case. Chunking keeps the dimensions of each 64-byte load together:
 * a load lines up with one contiguous range of the query, so a row and the query are both read front to back, and the
 * leading bytes of a row hold its leading dimensions.
 *
 * <h2>Query</h2>
 * The projected query is quantized symmetrically, {@code q[j] ~= scale * q8[j]} with {@code q8} in
 * {@code [-}{@link #MAX_QUERY_VALUE}{@code , }{@link #MAX_QUERY_VALUE}{@code ]}, in dimension order and padded like the
 * rows. The kernels return the raw score {@code raw = sum_j q8[j] * level[j]} of a row, so
 * {@code <q, levels - center> ~= scale * raw - center * sum_j q[j]}, and no per-document sum of levels is needed.
 */
public final class AshInt4Row {

    /** Bits per dimension of the codes this layout holds. */
    public static final int BITS_PER_DIM = 4;

    /** Dimensions of a chunk, the nibbles of a 64-byte load. */
    public static final int CHUNK_DIMS = 128;

    /** Dimensions are padded to a multiple of this, so that a row ends in a full chunk or a half one. */
    public static final int PAD_DIMS = CHUNK_DIMS / 2;

    /** Largest magnitude of a quantized query value, symmetric so that zero stays exact. */
    public static final int MAX_QUERY_VALUE = 127;

    private static final int MAX_LEVEL = (1 << BITS_PER_DIM) - 1;

    private static final float CENTER = MAX_LEVEL / 2f;

    private AshInt4Row() {}

    /** Dimensions after padding to a multiple of {@link #PAD_DIMS}. */
    public static int paddedDims(int nDims) {
        return (nDims + PAD_DIMS - 1) / PAD_DIMS * PAD_DIMS;
    }

    /** Bytes per row. */
    public static int rowBytes(int nDims) {
        return paddedDims(nDims) / 2;
    }

    /**
     * Dimensions in each nibble half of the chunk that starts at dimension {@code chunkStart} of a row of {@code paddedDims}
     * dimensions: byte {@code i} of the chunk holds dimensions {@code chunkStart + i} and {@code chunkStart + half + i}.
     */
    public static int chunkHalf(int paddedDims, int chunkStart) {
        return Math.min(CHUNK_DIMS, paddedDims - chunkStart) / 2;
    }

    /** Packs the {@code nDims} levels of one vector, from {@code levels[offset]}, into its row at {@code out[outOffset ..]}. */
    public static void packRow(byte[] levels, int offset, int nDims, byte[] out, int outOffset) {
        int padded = paddedDims(nDims);
        for (int chunk = 0; chunk < padded; chunk += CHUNK_DIMS) {
            int half = chunkHalf(padded, chunk);
            // byte i of the chunk: dimension chunk + i in the low nibble, chunk + half + i in the high nibble
            for (int i = 0; i < half; i++) {
                int lo = level(levels, offset, nDims, chunk + i);
                int hi = level(levels, offset, nDims, chunk + half + i);
                out[outOffset + chunk / 2 + i] = (byte) (lo | (hi << BITS_PER_DIM));
            }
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
            q8[j] = (byte) Math.clamp(Math.round(q[j] / scale), -MAX_QUERY_VALUE, MAX_QUERY_VALUE);
        }
        // the kernels multiply unsigned levels; subtracting CENTER * sum(q) once centers them for every document
        return new AshPreparedQuery(new ScoringQuery(q8), scale, (float) (-CENTER * sum));
    }
}
