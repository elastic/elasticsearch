/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;

import java.util.Locale;

/**
 * Extracts sort keys for top-n from their {@link IntBlock}s.
 * This class is generated. Edit {@code X-KeyExtractor.java.st} instead.
 */
abstract class KeyExtractorForInt implements KeyExtractor {
    static KeyExtractorForInt extractorFor(TopNEncoder encoder, boolean ascending, byte nul, byte nonNul, IntBlock block) {
        IntVector v = block.asVector();
        if (v != null) {
            return new KeyExtractorForInt.FromVector(encoder, nul, nonNul, v);
        }
        if (ascending) {
            return block.mvSortedAscending()
                ? new KeyExtractorForInt.MinFromAscendingBlock(encoder, nul, nonNul, block)
                : new KeyExtractorForInt.MinFromUnorderedBlock(encoder, nul, nonNul, block);
        }
        return block.mvSortedAscending()
            ? new KeyExtractorForInt.MaxFromAscendingBlock(encoder, nul, nonNul, block)
            : new KeyExtractorForInt.MaxFromUnorderedBlock(encoder, nul, nonNul, block);
    }

    private final TopNEncoder encoder;
    private final byte nul;
    private final byte nonNul;

    KeyExtractorForInt(TopNEncoder encoder, byte nul, byte nonNul) {
        this.encoder = encoder;
        this.nul = nul;
        this.nonNul = nonNul;
    }

    protected final void nonNul(BreakingBytesRefBuilder key, int value) {
        key.append(nonNul);
        encoder.encodeInt(value, key);
    }

    protected final void nul(BreakingBytesRefBuilder key) {
        key.append(nul);
    }

    /**
     * Writes the smallest, or with {@code max} the largest, of the values at {@code position}, skipping its {@code null}
     * elements as {@code MV_MIN} and {@code MV_MAX} do, or {@code null} when it holds only {@code null} elements. Only
     * a block holding {@code null} elements comes here, and such a block is always unordered.
     */
    protected final void writeKeySkippingNullElements(BreakingBytesRefBuilder key, IntBlock block, int position, boolean max) {
        int start = block.getFirstValueIndex(position);
        int end = start + block.getValueCount(position);
        boolean seen = false;
        int best = 0;
        for (int i = start; i < end; i++) {
            if (block.isNullElement(i)) {
                continue;
            }
            int v = block.getInt(i);
            best = seen ? (max ? Math.max(best, v) : Math.min(best, v)) : v;
            seen = true;
        }
        if (seen) {
            nonNul(key, best);
        } else {
            nul(key);
        }
    }

    @Override
    public final String toString() {
        return String.format(Locale.ROOT, "KeyExtractorForInt%s(%s, %s)", getClass().getSimpleName(), nul, nonNul);
    }

    static class FromVector extends KeyExtractorForInt {
        private final IntVector vector;

        FromVector(TopNEncoder encoder, byte nul, byte nonNul, IntVector vector) {
            super(encoder, nul, nonNul);
            this.vector = vector;
        }

        @Override
        public void writeKey(BreakingBytesRefBuilder key, int position) {
            nonNul(key, vector.getInt(position));
        }
    }

    static class MinFromAscendingBlock extends KeyExtractorForInt {
        private final IntBlock block;

        MinFromAscendingBlock(TopNEncoder encoder, byte nul, byte nonNul, IntBlock block) {
            super(encoder, nul, nonNul);
            this.block = block;
        }

        @Override
        public void writeKey(BreakingBytesRefBuilder key, int position) {
            if (block.isNull(position)) {
                nul(key);
                return;
            }
            nonNul(key, block.getInt(block.getFirstValueIndex(position)));
        }
    }

    static class MaxFromAscendingBlock extends KeyExtractorForInt {
        private final IntBlock block;

        MaxFromAscendingBlock(TopNEncoder encoder, byte nul, byte nonNul, IntBlock block) {
            super(encoder, nul, nonNul);
            this.block = block;
        }

        @Override
        public void writeKey(BreakingBytesRefBuilder key, int position) {
            if (block.isNull(position)) {
                nul(key);
                return;
            }
            nonNul(key, block.getInt(block.getFirstValueIndex(position) + block.getValueCount(position) - 1));
        }
    }

    static class MinFromUnorderedBlock extends KeyExtractorForInt {
        private final IntBlock block;
        /** Whether {@link #block} may hold {@code null} elements, asked once: a block without them runs unchanged. */
        private final boolean nullElements;

        MinFromUnorderedBlock(TopNEncoder encoder, byte nul, byte nonNul, IntBlock block) {
            super(encoder, nul, nonNul);
            this.block = block;
            this.nullElements = block.mayHaveNullElements();
        }

        @Override
        public void writeKey(BreakingBytesRefBuilder key, int position) {
            int size = block.getValueCount(position);
            if (size == 0) {
                nul(key);
                return;
            }
            if (nullElements) {
                writeKeySkippingNullElements(key, block, position, false);
                return;
            }
            int start = block.getFirstValueIndex(position);
            int end = start + size;
            int min = block.getInt(start);
            for (int i = start + 1; i < end; i++) {
                min = Math.min(min, block.getInt(i));
            }
            nonNul(key, min);
        }
    }

    static class MaxFromUnorderedBlock extends KeyExtractorForInt {
        private final IntBlock block;
        /** Whether {@link #block} may hold {@code null} elements, asked once: a block without them runs unchanged. */
        private final boolean nullElements;

        MaxFromUnorderedBlock(TopNEncoder encoder, byte nul, byte nonNul, IntBlock block) {
            super(encoder, nul, nonNul);
            this.block = block;
            this.nullElements = block.mayHaveNullElements();
        }

        @Override
        public void writeKey(BreakingBytesRefBuilder key, int position) {
            int size = block.getValueCount(position);
            if (size == 0) {
                nul(key);
                return;
            }
            if (nullElements) {
                writeKeySkippingNullElements(key, block, position, true);
                return;
            }
            int start = block.getFirstValueIndex(position);
            int end = start + size;
            int max = block.getInt(start);
            for (int i = start + 1; i < end; i++) {
                max = Math.max(max, block.getInt(i));
            }
            nonNul(key, max);
        }
    }
}
