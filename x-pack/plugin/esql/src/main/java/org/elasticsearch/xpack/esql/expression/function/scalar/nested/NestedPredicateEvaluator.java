/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

/**
 * Evaluates a {@link NestedPredicate} for each parent of a page by reading the parent's child documents through
 * {@link NestedChildren}, running the body over each child, and reducing the results per parent with {@link NestedAnyFold}, the
 * reduction the dataset readers share. A parent stops being read once a page of its children has matched it.
 */
final class NestedPredicateEvaluator implements ExpressionEvaluator {
    private final DriverContext context;
    private final NestedChildren children;
    private final ExpressionEvaluator predicate;
    private final int[] fieldChannels;

    NestedPredicateEvaluator(DriverContext context, NestedChildren children, ExpressionEvaluator predicate, int[] fieldChannels) {
        this.context = context;
        this.children = children;
        this.predicate = predicate;
        this.fieldChannels = fieldChannels;
    }

    @Override
    public Block eval(Page page) {
        DocVector docs = docs(page);
        NestedAnyFold fold = new NestedAnyFold(context.blockFactory(), docs.getPositionCount());
        children.read(docs, position -> true, fold::needsMoreElements, loaded -> accept(fold, loaded));
        return fold.build();
    }

    private void accept(NestedAnyFold fold, Page loaded) {
        IntVector parents = loaded.<IntBlock>getBlock(0).asVector();
        if (parents == null) {
            throw new IllegalStateException("NESTED_ANY expected one parent position per child");
        }
        if (fieldChannels.length == 0) {
            fold.add(predicate, new Page(parents.getPositionCount()), parents);
            return;
        }
        Page fields = loaded.projectBlocks(fieldChannels);
        try {
            fold.add(predicate, fields, parents);
        } finally {
            fields.releaseBlocks();
        }
    }

    private static DocVector docs(Page page) {
        for (int i = 0; i < page.getBlockCount(); i++) {
            if (page.getBlock(i) instanceof DocBlock doc) {
                return doc.asVector();
            }
        }
        throw new IllegalStateException("NESTED_ANY needs the parent documents, which this page does not carry");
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
