/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.store.IndexInput;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.AshPreparedQuery;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * The layout ASH document codes are written in, which follows from their bits per dimension: 1 and 2 bit codes are in the
 * {@link AshFastScan} layout, scored with lookup tables, and 4 bit codes in the {@link AshD4Q8} layout, scored against an
 * int8 query. The writer packs codes and the reader prepares queries and scorers through the same layout, so the two always
 * agree on it. The layouts are also the single list of the bits per dimension ASH supports.
 */
public enum AshCodeLayout {
    FASTSCAN_1_BIT(1) {
        @Override
        int codeBytes(int nDims) {
            return AshFastScan.pairs(nDims, bitsPerDim());
        }

        @Override
        void packBlock(byte[] levels, int count, int nDims, byte[] out) {
            AshFastScan.packBlock(levels, count, nDims, bitsPerDim(), out);
        }

        @Override
        AshPreparedQuery prepareQuery(float[] q, int nDims) {
            return AshFastScan.buildQuery(q, nDims, bitsPerDim());
        }

        @Override
        AshBlockScorer scorer(IndexInput input, int nDims) throws IOException {
            return ESVectorUtil.getAshFastScanScorer(input, nDims, bitsPerDim());
        }
    },
    FASTSCAN_2_BIT(2) {
        @Override
        int codeBytes(int nDims) {
            return AshFastScan.pairs(nDims, bitsPerDim());
        }

        @Override
        void packBlock(byte[] levels, int count, int nDims, byte[] out) {
            AshFastScan.packBlock(levels, count, nDims, bitsPerDim(), out);
        }

        @Override
        AshPreparedQuery prepareQuery(float[] q, int nDims) {
            return AshFastScan.buildQuery(q, nDims, bitsPerDim());
        }

        @Override
        AshBlockScorer scorer(IndexInput input, int nDims) throws IOException {
            return ESVectorUtil.getAshFastScanScorer(input, nDims, bitsPerDim());
        }
    },
    D4Q8(AshD4Q8.BITS_PER_DIM) {
        @Override
        int codeBytes(int nDims) {
            return AshD4Q8.rowBytes(nDims);
        }

        @Override
        void packBlock(byte[] levels, int count, int nDims, byte[] out) {
            int rowBytes = AshD4Q8.rowBytes(nDims);
            for (int i = 0; i < count; i++) {
                AshD4Q8.packRow(levels, i * nDims, nDims, out, i * rowBytes);
            }
        }

        @Override
        AshPreparedQuery prepareQuery(float[] q, int nDims) {
            return AshD4Q8.buildQuery(q, nDims);
        }

        @Override
        AshBlockScorer scorer(IndexInput input, int nDims) throws IOException {
            return ESVectorUtil.getAshD4Q8Scorer(input, nDims);
        }
    };

    private final int bitsPerDim;

    AshCodeLayout(int bitsPerDim) {
        this.bitsPerDim = bitsPerDim;
    }

    /**
     * Returns the layout of codes with {@code bitsPerDim} bits per dimension.
     * @throws IllegalArgumentException if ASH does not support {@code bitsPerDim}
     */
    public static AshCodeLayout forBits(int bitsPerDim) {
        for (AshCodeLayout layout : values()) {
            if (layout.bitsPerDim == bitsPerDim) {
                return layout;
            }
        }
        throw new IllegalArgumentException("ASH bits per dimension must be one of " + supportedBits() + ", got " + bitsPerDim);
    }

    /** Returns whether ASH supports {@code bitsPerDim} bits per dimension. */
    public static boolean isSupported(int bitsPerDim) {
        return Arrays.stream(values()).anyMatch(layout -> layout.bitsPerDim == bitsPerDim);
    }

    /** The supported bits per dimension, for error messages. */
    public static List<Integer> supportedBits() {
        return Arrays.stream(values()).map(AshCodeLayout::bitsPerDim).toList();
    }

    /** Bits per dimension of the codes in this layout. */
    public int bitsPerDim() {
        return bitsPerDim;
    }

    /** Bytes of codes per vector of {@code nDims} projected dimensions. */
    abstract int codeBytes(int nDims);

    /**
     * Packs a block of {@code count} vectors, given as unsigned levels ({@code count * nDims} of them, vector after vector),
     * into {@code out[0 .. count * codeBytes(nDims))}.
     */
    abstract void packBlock(byte[] levels, int count, int nDims, byte[] out);

    /** Prepares the projected query {@code q} of {@code nDims} dimensions for scoring codes in this layout. */
    abstract AshPreparedQuery prepareQuery(float[] q, int nDims);

    /** Returns a scorer for codes in this layout, read from {@code input}. */
    abstract AshBlockScorer scorer(IndexInput input, int nDims) throws IOException;
}
