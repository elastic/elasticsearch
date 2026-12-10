/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasables;

/**
 * Evaluates a {@link NestedPredicate} with two nested queries and without reading the children: {@code true} where the parent
 * has a {@code true} child, else {@code null} where it has a child the predicate is {@code null} for, else {@code false}.
 */
final class NestedPredicateLuceneEvaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(NestedPredicateLuceneEvaluator.class);

    private final BlockFactory blockFactory;
    private final ExpressionEvaluator matching;
    private final ExpressionEvaluator unknown;

    NestedPredicateLuceneEvaluator(BlockFactory blockFactory, ExpressionEvaluator matching, ExpressionEvaluator unknown) {
        this.blockFactory = blockFactory;
        this.matching = matching;
        this.unknown = unknown;
    }

    @Override
    public Block eval(Page page) {
        try (
            BooleanBlock matches = (BooleanBlock) matching.eval(page);
            BooleanBlock unknowns = (BooleanBlock) unknown.eval(page);
            BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(page.getPositionCount())
        ) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                if (matches.getBoolean(matches.getFirstValueIndex(p))) {
                    builder.appendBoolean(true);
                } else if (unknowns.getBoolean(unknowns.getFirstValueIndex(p))) {
                    builder.appendNull();
                } else {
                    builder.appendBoolean(false);
                }
            }
            return builder.build();
        }
    }

    @Override
    public long baseRamBytesUsed() {
        return BASE_RAM_BYTES_USED + matching.baseRamBytesUsed() + unknown.baseRamBytesUsed();
    }

    @Override
    public void close() {
        Releasables.close(matching, unknown);
    }
}
