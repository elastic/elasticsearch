/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The pass one driver runs over one segment: the root {@link PassStage}, where its columns come from, and the columns it hands on
 * with the docs that pass. Lucene matches the docs, so the root holds only the stages that narrow them: {@link PassBatches} puts the
 * source's own query in front of it. The first window creates the {@link Batch} the stages work on, and closing the pass closes the
 * root stage and the column source.
 */
public final class SourcePass implements Releasable {
    private final PassStage root;
    private final DocColumns source;
    private final List<String> carriedFields;
    private final List<ElementType> carriedTypes;
    private final List<ComputedColumn> computed;
    private final List<ElementType> outputTypes;
    private Batch batch;

    /**
     * A column the pass computes for the docs that passed: {@code evaluator} runs over the columns {@code fields}, in that order, and
     * returns a block of {@code type}. Closing the pass closes the evaluator.
     */
    public record ComputedColumn(ExpressionEvaluator evaluator, List<String> fields, ElementType type) {
        public ComputedColumn {
            fields = List.copyOf(fields);
        }
    }

    public SourcePass(PassStage root, DocColumns source, List<String> carriedFields, List<ElementType> carriedTypes) {
        this(root, source, carriedFields, carriedTypes, List.of());
    }

    public SourcePass(
        PassStage root,
        DocColumns source,
        List<String> carriedFields,
        List<ElementType> carriedTypes,
        List<ComputedColumn> computed
    ) {
        if (carriedFields.size() != carriedTypes.size()) {
            throw new IllegalArgumentException("a type is needed for each carried field");
        }
        this.root = root;
        this.source = source;
        this.carriedFields = List.copyOf(carriedFields);
        this.carriedTypes = List.copyOf(carriedTypes);
        this.computed = List.copyOf(computed);
        List<ElementType> outputs = new ArrayList<>(carriedTypes);
        for (ComputedColumn column : computed) {
            outputs.add(column.type());
        }
        this.outputTypes = List.copyOf(outputs);
    }

    /** A pass that hands on no columns. */
    public static SourcePass of(PassStage root, DocColumns source) {
        return new SourcePass(root, source, List.of(), List.of());
    }

    /** A pass whose stages read no columns. */
    public static SourcePass of(PassStage root) {
        return of(root, (field, leaf, docs) -> { throw new IllegalStateException("the pass has no columns to read [" + field + "]"); });
    }

    public PassStage root() {
        return root;
    }

    public boolean carries() {
        return outputTypes.isEmpty() == false;
    }

    /**
     * The element type of each column the pass hands on, in the order the blocks of the pages appear after the doc block: the
     * carried columns, then the computed ones.
     */
    public List<ElementType> carriedTypes() {
        return outputTypes;
    }

    /** The batch the stages work on, created for windows of up to {@code windowSize} docs the first time it is asked for. */
    public Batch batch(int windowSize) {
        if (batch == null) {
            batch = new Batch(windowSize, source);
        }
        return batch;
    }

    /**
     * One block per carried column and then one per computed column, for the docs of {@code batch} that passed. A computed column
     * reads the columns it needs through the batch, so a field the stages or a carried column already loaded is not loaded again.
     * The caller closes the blocks.
     */
    public Block[] carry(Batch batch) throws IOException {
        Block[] blocks = new Block[outputTypes.size()];
        boolean loaded = false;
        try {
            for (int i = 0; i < carriedFields.size(); i++) {
                blocks[i] = batch.column(carriedFields.get(i));
            }
            int count = batch.selection().count();
            for (int i = 0; i < computed.size(); i++) {
                ComputedColumn column = computed.get(i);
                try (Page page = new Page(count, batch.columns(column.fields()))) {
                    blocks[carriedFields.size() + i] = column.evaluator().eval(page);
                }
            }
            loaded = true;
            return blocks;
        } finally {
            if (loaded == false) {
                Releasables.closeWhileHandlingException(blocks);
            }
        }
    }

    @Override
    public void close() {
        List<Releasable> toClose = new ArrayList<>();
        toClose.add(root);
        for (ComputedColumn column : computed) {
            toClose.add(column.evaluator());
        }
        toClose.add(batch == null ? source : batch);
        Releasables.close(toClose);
    }
}
