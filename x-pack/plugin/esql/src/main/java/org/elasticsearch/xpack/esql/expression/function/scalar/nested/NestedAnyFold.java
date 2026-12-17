/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;

/**
 * The reduction a {@code NESTED_ANY} makes over the results its body gives for the elements of a row: three-valued OR, where an
 * element whose result is {@code null} or multivalued is unknown, so a row is {@code true} when an element is, else {@code null}
 * when one is unknown, else {@code false}, which a row without elements is too. It holds the definition of those semantics for
 * both the index path, which reads the elements as child documents, and the dataset readers, which decode them per batch.
 * <p>
 * One instance reduces one batch and is not thread safe, as the evaluators it runs are not. It keeps two {@code boolean[]} of
 * the batch's row count, which are not accounted on the breaker, so a caller that picks the batch size picks that cost too.
 */
public final class NestedAnyFold {
    private final BlockFactory blockFactory;
    private final boolean[] matched;
    private final boolean[] unknown;

    /**
     * Reduces one batch of rows whose elements are decoded together and laid out in row order, as a dataset reader gives them.
     * Counts rather than offsets, because a reader counts the elements of a row as it decodes them. A row with no elements, which
     * a null list is, takes a count of {@code 0}. The caller keeps {@code elements} and releases it, and releases the block this
     * gives back.
     *
     * @param blockFactory the factory of the driver the batch is reduced on
     * @param body the predicate over one element, reading {@code elements} by channel
     * @param elements one block per element field, with one position per element of the batch, or no block for a body that reads
     *                 no field, in which case the body is evaluated once
     * @param elementsPerRow the number of elements of each row of the batch, summing to the positions of {@code elements}
     */
    public static BooleanBlock fold(BlockFactory blockFactory, ExpressionEvaluator body, Page elements, int[] elementsPerRow) {
        NestedAnyFold fold = new NestedAnyFold(blockFactory, elementsPerRow.length);
        fold.add(body, elements, elementsPerRow);
        return fold.build();
    }

    NestedAnyFold(BlockFactory blockFactory, int rows) {
        this.blockFactory = blockFactory;
        this.matched = new boolean[rows];
        this.unknown = new boolean[rows];
    }

    /** Whether another element can still change the result of {@code row}, which the index path stops reading children at. */
    boolean needsMoreElements(int row) {
        return matched[row] == false;
    }

    /**
     * Reduces the elements of {@code elements} onto the rows {@code rows} gives one position of per element. A body that reads
     * no field takes a page of no block, whose positions are not read.
     */
    void add(ExpressionEvaluator body, Page elements, IntVector rows) {
        assert elements.getBlockCount() == 0 || elements.getPositionCount() == rows.getPositionCount()
            : "NESTED_ANY got [" + elements.getPositionCount() + "] elements for [" + rows.getPositionCount() + "] rows";
        if (elements.getBlockCount() == 0) {
            try (Block constant = body.eval(new Page(1))) {
                for (int element = 0; element < rows.getPositionCount(); element++) {
                    record(constant, 0, rows.getInt(element));
                }
            }
            return;
        }
        try (Block values = body.eval(elements)) {
            for (int element = 0; element < values.getPositionCount(); element++) {
                record(values, element, rows.getInt(element));
            }
        }
    }

    private void add(ExpressionEvaluator body, Page elements, int[] elementsPerRow) {
        int total = 0;
        for (int row = 0; row < elementsPerRow.length; row++) {
            if (elementsPerRow[row] < 0) {
                throw new IllegalArgumentException("NESTED_ANY got [" + elementsPerRow[row] + "] elements for row [" + row + "]");
            }
            total += elementsPerRow[row];
        }
        if (total != elements.getPositionCount()) {
            throw new IllegalArgumentException(
                "NESTED_ANY got [" + elements.getPositionCount() + "] elements for rows holding [" + total + "]"
            );
        }
        if (total == 0) {
            return;
        }
        if (elements.getBlockCount() == 0) {
            try (Block constant = body.eval(new Page(1))) {
                for (int row = 0; row < elementsPerRow.length; row++) {
                    if (elementsPerRow[row] > 0) {
                        record(constant, 0, row);
                    }
                }
            }
            return;
        }
        try (Block values = body.eval(elements)) {
            int element = 0;
            for (int row = 0; row < elementsPerRow.length; row++) {
                for (int i = 0; i < elementsPerRow[row]; i++) {
                    record(values, element++, row);
                }
            }
        }
    }

    /** A null or multivalued result is unknown, as it is for the boolean operators. */
    private void record(Block values, int element, int row) {
        if (values.getValueCount(element) != 1) {
            unknown[row] = true;
        } else if (Boolean.TRUE.equals(BlockUtils.toJavaObject(values, element))) {
            matched[row] = true;
        }
    }

    /** One position per row, {@code null} where the row is unknown. */
    BooleanBlock build() {
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(matched.length)) {
            for (int row = 0; row < matched.length; row++) {
                if (matched[row]) {
                    builder.appendBoolean(true);
                } else if (unknown[row]) {
                    builder.appendNull();
                } else {
                    builder.appendBoolean(false);
                }
            }
            return builder.build();
        }
    }
}
