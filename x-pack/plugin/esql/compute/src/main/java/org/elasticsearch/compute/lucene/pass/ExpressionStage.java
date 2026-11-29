/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * An ordinary {@link ExpressionEvaluator} used as a node of the tree. It loads only the columns it reads, and only for
 * the docs still in play, evaluates them as one page, and keeps the docs whose result is a single true value. A false,
 * null or multivalued result rejects the doc, as in {@link org.elasticsearch.compute.operator.FilterOperator}. Closing
 * the node closes the evaluator.
 */
public final class ExpressionStage implements PassStage {
    private final ExpressionEvaluator evaluator;
    private final List<String> fields;
    private int[] kept = new int[0];

    public ExpressionStage(ExpressionEvaluator evaluator, List<String> fields) {
        this.evaluator = evaluator;
        this.fields = List.copyOf(fields);
    }

    @Override
    public void run(Batch batch) throws IOException {
        Selection selection = batch.selection();
        int count = selection.count();
        if (count == 0) {
            return;
        }
        Block[] blocks = new Block[fields.size()];
        boolean loaded = false;
        try {
            for (int i = 0; i < blocks.length; i++) {
                blocks[i] = batch.column(fields.get(i));
            }
            loaded = true;
        } finally {
            if (loaded == false) {
                Releasables.closeWhileHandlingException(blocks);
            }
        }
        try (Page page = new Page(count, blocks); BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
            BooleanVector vector = result.asVector();
            if (vector != null && vector.isConstant()) {
                if (vector.getBoolean(0) == false) {
                    selection.narrowTo(new int[0]);
                }
                return;
            }
            if (kept.length < count) {
                kept = new int[count];
            }
            int passing = 0;
            if (vector != null) {
                for (int i = 0; i < count; i++) {
                    if (vector.getBoolean(i)) {
                        kept[passing++] = i;
                    }
                }
            } else {
                for (int i = 0; i < count; i++) {
                    if (passes(result, i)) {
                        kept[passing++] = i;
                    }
                }
            }
            if (passing < count) {
                selection.narrowTo(Arrays.copyOf(kept, passing));
            }
        }
    }

    private static boolean passes(BooleanBlock result, int position) {
        return result.isNull(position) == false
            && result.getValueCount(position) == 1
            && result.getBoolean(result.getFirstValueIndex(position));
    }

    @Override
    public void close() {
        evaluator.close();
    }
}
