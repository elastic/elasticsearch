/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.expression;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

/**
 * Hands its reader the result of another evaluator with every {@code null} element removed. Used explicitly by a reader
 * whose own definition skips nulls, such as the multivalue functions that mirror aggregations; nothing applies it by
 * default. A block without {@code null} elements is passed through as it is, at the cost of one field check per block,
 * and the wrapper prints as the evaluator it wraps.
 */
public final class NullFreeEvaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(NullFreeEvaluator.class);

    /** Wraps {@code inner} unless it is already wrapped. */
    public static ExpressionEvaluator.Factory wrap(ExpressionEvaluator.Factory inner) {
        return inner instanceof Factory ? inner : new Factory(inner);
    }

    /**
     * {@code block} without its {@code null} elements. Takes ownership of {@code block}: returns it unchanged when it
     * has none, and otherwise releases it and returns a new block.
     */
    public static Block strip(Block block) {
        if (block.mayHaveNullElements() == false) {
            return block;
        }
        try (block) {
            return block.withoutNullElements();
        }
    }

    private record Factory(ExpressionEvaluator.Factory inner) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new NullFreeEvaluator(inner.get(context));
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return inner.eagerEvalSafeInLazy();
        }

        @Override
        public String toString() {
            return inner.toString();
        }
    }

    private final ExpressionEvaluator inner;

    private NullFreeEvaluator(ExpressionEvaluator inner) {
        this.inner = inner;
    }

    @Override
    public Block eval(Page page) {
        return strip(inner.eval(page));
    }

    @Override
    public long baseRamBytesUsed() {
        return BASE_RAM_BYTES_USED + inner.baseRamBytesUsed();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(inner);
    }

    @Override
    public String toString() {
        return inner.toString();
    }
}
