/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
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
 * {@link NestedChildren}, running the body over each child, and reducing the results per parent with three-valued OR: {@code true}
 * when a child is, else {@code null} when a child's result is {@code null} or multivalued, else {@code false}, which a parent
 * without children is too. A parent stops being read once a page of its children has matched it.
 */
public final class NestedPredicateEvaluator implements ExpressionEvaluator {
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
        boolean[] matched = new boolean[docs.getPositionCount()];
        boolean[] unknown = new boolean[docs.getPositionCount()];
        children.read(docs, position -> true, position -> matched[position] == false, loaded -> accept(loaded, matched, unknown));
        BooleanBlock.Builder builder = context.blockFactory().newBooleanBlockBuilder(matched.length);
        Block result = null;
        try {
            for (int position = 0; position < matched.length; position++) {
                if (matched[position]) {
                    builder.appendBoolean(true);
                } else if (unknown[position]) {
                    builder.appendNull();
                } else {
                    builder.appendBoolean(false);
                }
            }
            result = builder.build();
            return result;
        } finally {
            if (result == null) {
                builder.close();
            }
        }
    }

    private void accept(Page loaded, boolean[] matched, boolean[] unknown) {
        IntVector parents = loaded.<IntBlock>getBlock(0).asVector();
        if (parents == null) {
            throw new IllegalStateException("NESTED_ANY expected one parent position per child");
        }
        if (fieldChannels.length == 0) {
            Block constant = predicate.eval(new Page(1));
            try {
                for (int c = 0; c < parents.getPositionCount(); c++) {
                    record(constant, 0, parents.getInt(c), matched, unknown);
                }
            } finally {
                constant.close();
            }
            return;
        }
        Page fields = loaded.projectBlocks(fieldChannels);
        Block values = null;
        try {
            values = predicate.eval(fields);
            for (int c = 0; c < values.getPositionCount(); c++) {
                record(values, c, parents.getInt(c), matched, unknown);
            }
        } finally {
            if (values != null) {
                values.close();
            }
            fields.releaseBlocks();
        }
    }

    /**
     * Folds the body's result for one child into the answer of its parent, so that every reader of children reduces them alike.
     * A null or multivalued result is unknown, as it is for the boolean operators.
     */
    public static void record(Block values, int child, int parent, boolean[] matched, boolean[] unknown) {
        if (values.getValueCount(child) != 1) {
            unknown[parent] = true;
        } else if (Boolean.TRUE.equals(BlockUtils.toJavaObject(values, child))) {
            matched[parent] = true;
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
