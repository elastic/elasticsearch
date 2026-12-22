/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

/**
 * Evaluates a {@link NestedPredicate} for each parent of a page by reading the parent's nested objects through
 * {@link ChildPages}, running the body over each of them, and reducing the results per parent with {@link NestedAnyFold}, the
 * reduction the dataset readers share. A parent stops being read once a page of its children has matched it.
 */
final class NestedPredicateEvaluator implements ExpressionEvaluator {
    private final DriverContext context;
    private final ChildPages children;
    private final ExpressionEvaluator predicate;
    private final int[] fieldChannels;

    NestedPredicateEvaluator(DriverContext context, ChildPages children, ExpressionEvaluator predicate, int[] fieldChannels) {
        this.context = context;
        this.children = children;
        this.predicate = predicate;
        this.fieldChannels = fieldChannels;
    }

    @Override
    public Block eval(Page page) {
        NestedAnyFold fold = new NestedAnyFold(context.blockFactory(), page.getPositionCount());
        children.read(page, fold::needsMoreElements, loaded -> accept(fold, loaded));
        return fold.build();
    }

    private void accept(NestedAnyFold fold, Page loaded) {
        IntVector parents = loaded.<IntBlock>getBlock(0).asVector();
        if (parents == null) {
            throw new IllegalStateException("NESTED_ANY expected one parent position per child");
        }
        Page fields = loaded.projectBlocks(fieldChannels);
        try {
            fold.add(predicate, fields, parents);
        } finally {
            fields.releaseBlocks();
        }
    }

    @Override
    public long baseRamBytesUsed() {
        return predicate.baseRamBytesUsed();
    }

    @Override
    public void close() {
        Releasables.close(predicate, children);
    }
}
