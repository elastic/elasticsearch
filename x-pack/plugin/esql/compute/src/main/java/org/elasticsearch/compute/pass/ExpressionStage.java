/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.pass;

import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.FilterOperator;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * An ordinary {@link ExpressionEvaluator} used as a stage of the pass. It loads only the columns it reads, and only for
 * the positions still in play, evaluates them as one page, and keeps the positions whose result is a single true value. A false,
 * null or multivalued result rejects the position, as in {@link org.elasticsearch.compute.operator.FilterOperator}. Closing
 * the stage closes the evaluator.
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
        try (Page page = new Page(count, batch.columns(fields)); BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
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
            int passing = FilterOperator.singleTrue(result, kept);
            if (passing < count) {
                selection.narrowTo(Arrays.copyOf(kept, passing));
            }
        }
    }

    @Override
    public void close() {
        evaluator.close();
    }
}
