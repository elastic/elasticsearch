/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** A source that is not Lucene: a window is a range of rows of an in-memory table of int columns, and a position is a row. */
final class RowTable implements BatchColumns {
    record RowWindow(int from, int to) implements Window {}

    record Load(String field, List<Integer> rows) {}

    private final BlockFactory factory;
    private final Map<String, int[]> columns;
    final List<Load> loads = new ArrayList<>();
    int closes;

    RowTable(BlockFactory factory, Map<String, int[]> columns) {
        this.factory = factory;
        this.columns = columns;
    }

    @Override
    public Block load(String field, Window window, int[] positions) {
        int[] values = columns.get(field);
        loads.add(new Load(field, Arrays.stream(positions).boxed().toList()));
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(positions.length)) {
            for (int position : positions) {
                builder.appendInt(values[position]);
            }
            return builder.build();
        }
    }

    List<List<Integer>> loadsOf(String field) {
        return loads.stream().filter(load -> load.field().equals(field)).map(Load::rows).toList();
    }

    @Override
    public void close() {
        closes++;
    }

    /** {@code column > threshold} when {@code greater}, {@code column < threshold} otherwise, over the first block of the page. */
    static ExpressionEvaluator compare(BlockFactory factory, boolean greater, int threshold) {
        return new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                IntBlock values = page.getBlock(0);
                try (BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(page.getPositionCount())) {
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        int value = values.getInt(values.getFirstValueIndex(position));
                        builder.appendBoolean(greater ? value > threshold : value < threshold);
                    }
                    return builder.build();
                }
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
    }
}
