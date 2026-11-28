/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.predicate;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Iterator;

/**
 * Prototype of {@code NESTED_ANY} over a stream of child batches. The child predicate runs on each batch's own positions,
 * so both sides of a conjunction see the same child. Parents become false only once the stream is exhausted.
 * <p>
 * Production reads children through {@code NestedChildren} and reduces them in {@code NestedPredicateEvaluator}. This
 * class records that shape for a source that does not yet have its own page.
 */
public final class NestedAnyPlan {
    private NestedAnyPlan() {}

    /**
     * One true or false position per parent. The caller closes the block. The stream is closed when it is
     * {@link Releasable}.
     */
    public static BooleanBlock evaluate(
        BlockFactory factory,
        int parentCount,
        Iterator<? extends ChildBatch> children,
        RowPredicate childPredicate
    ) {
        AnyReduction reduction = new AnyReduction(factory, parentCount);
        try {
            while (children.hasNext()) {
                ChildBatch batch = children.next();
                int[] selection = batch.candidates();
                try (BooleanBlock result = childPredicate.evaluate(batch, selection)) {
                    reduction.add(batch, selection, result);
                }
            }
            return reduction.seal();
        } finally {
            if (children instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
        }
    }
}
