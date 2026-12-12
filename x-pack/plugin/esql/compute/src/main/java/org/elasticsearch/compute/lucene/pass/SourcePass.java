/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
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
    private Batch batch;

    public SourcePass(PassStage root, DocColumns source, List<String> carriedFields, List<ElementType> carriedTypes) {
        if (carriedFields.size() != carriedTypes.size()) {
            throw new IllegalArgumentException("a type is needed for each carried field");
        }
        this.root = root;
        this.source = source;
        this.carriedFields = List.copyOf(carriedFields);
        this.carriedTypes = List.copyOf(carriedTypes);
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
        return carriedTypes.isEmpty() == false;
    }

    /** The element type of each carried column, in the order the blocks of the pages appear after the doc block. */
    public List<ElementType> carriedTypes() {
        return carriedTypes;
    }

    /** The batch the stages work on, created for windows of up to {@code windowSize} docs the first time it is asked for. */
    public Batch batch(int windowSize) {
        if (batch == null) {
            batch = new Batch(windowSize, source);
        }
        return batch;
    }

    /** One block per carried column, for the docs of {@code batch} that passed. The caller closes the blocks. */
    public Block[] carry(Batch batch) throws IOException {
        Block[] blocks = new Block[carriedFields.size()];
        boolean loaded = false;
        try {
            for (int i = 0; i < carriedFields.size(); i++) {
                blocks[i] = batch.column(carriedFields.get(i));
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
        Releasables.close(root, batch == null ? source : batch);
    }
}
