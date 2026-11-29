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
 * An ordinary {@link ExpressionEvaluator} used as a stage of the pass. It loads only the columns it reads, and only for
 * the docs still in play, evaluates them as one page, and keeps the docs whose result is a single true value. A false,
 * null or multivalued result rejects the doc, as in {@link org.elasticsearch.compute.operator.FilterOperator}. Closing
 * the stage closes the evaluator. An evaluator that reads the index itself, such as the Lucene query of a full-text function, also
 * gets the doc ids of the docs in play, as the last block of the page.
 * <p>
 * {@link #keepingUnknown} keeps the docs whose result is anything but a single false instead, so a stage that needs to know whether
 * any doc is true or unknown can tell them from the docs that are definitely false.
 */
public final class ExpressionStage implements PassStage {
    private final ExpressionEvaluator evaluator;
    private final List<String> fields;
    private final boolean readsDocs;
    private final boolean keepUnknown;
    private int[] kept = new int[0];

    public ExpressionStage(ExpressionEvaluator evaluator, List<String> fields) {
        this(evaluator, fields, false);
    }

    public ExpressionStage(ExpressionEvaluator evaluator, List<String> fields, boolean readsDocs) {
        this(evaluator, fields, readsDocs, false);
    }

    private ExpressionStage(ExpressionEvaluator evaluator, List<String> fields, boolean readsDocs, boolean keepUnknown) {
        this.evaluator = evaluator;
        this.fields = List.copyOf(fields);
        this.readsDocs = readsDocs;
        this.keepUnknown = keepUnknown;
    }

    /** A stage that keeps every doc whose result is true, null or multivalued, and rejects only a single false. */
    public static ExpressionStage keepingUnknown(ExpressionEvaluator evaluator, List<String> fields) {
        return new ExpressionStage(evaluator, fields, false, true);
    }

    @Override
    public void run(Batch batch) throws IOException {
        Selection selection = batch.selection();
        int count = selection.count();
        if (count == 0) {
            return;
        }
        try (Page page = new Page(count, columns(batch)); BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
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
                    if (passes(result, i, keepUnknown)) {
                        kept[passing++] = i;
                    }
                }
            }
            if (passing < count) {
                selection.narrowTo(Arrays.copyOf(kept, passing));
            }
        }
    }

    private Block[] columns(Batch batch) throws IOException {
        Block[] columns = batch.columns(fields);
        if (readsDocs == false) {
            return columns;
        }
        Block[] withDocs = Arrays.copyOf(columns, columns.length + 1);
        boolean built = false;
        try {
            withDocs[columns.length] = batch.docs();
            built = true;
            return withDocs;
        } finally {
            if (built == false) {
                Releasables.closeWhileHandlingException(columns);
            }
        }
    }

    private static boolean passes(BooleanBlock result, int position, boolean keepUnknown) {
        if (result.isNull(position) || result.getValueCount(position) != 1) {
            return keepUnknown;
        }
        return result.getBoolean(result.getFirstValueIndex(position));
    }

    @Override
    public void close() {
        evaluator.close();
    }
}
