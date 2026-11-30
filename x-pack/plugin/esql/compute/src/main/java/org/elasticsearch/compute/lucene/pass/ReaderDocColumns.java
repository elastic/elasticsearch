/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.pass.BatchColumns;
import org.elasticsearch.compute.pass.ExpressionStage;
import org.elasticsearch.compute.pass.Window;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Loads columns for one shard through the operators a field extraction uses, so a field is read by the same block
 * loaders whether a plan extracts it after the source or an {@link ExpressionStage} reads it inside the source. Each
 * field has its own operator, built for the driver that owns this object the first time the field is loaded. The
 * operators must hand back every loaded page at once, as a {@code ValuesSourceReaderOperator} built with an unbounded
 * jumbo size does.
 */
public final class ReaderDocColumns implements BatchColumns {
    private final DriverContext driverContext;
    private final int shard;
    private final Map<String, Operator.OperatorFactory> factories;
    private final Map<String, Operator> readers = new HashMap<>();

    public ReaderDocColumns(DriverContext driverContext, int shard, Map<String, Operator.OperatorFactory> factories) {
        this.driverContext = driverContext;
        this.shard = shard;
        this.factories = Map.copyOf(factories);
    }

    @Override
    public Block load(String field, Window window, int[] docs) throws IOException {
        LeafReaderContext leaf = ((DocWindow) window).leaf();
        Operator.OperatorFactory factory = factories.get(field);
        if (factory == null) {
            throw new IllegalArgumentException("no reader for field [" + field + "]");
        }
        Operator reader = readers.computeIfAbsent(field, ignored -> factory.get(driverContext));
        reader.addInput(docPage(leaf, docs));
        Page loaded = reader.getOutput();
        if (loaded == null) {
            throw new IllegalStateException("the reader of field [" + field + "] returned no page");
        }
        try {
            Block column = loaded.getBlock(loaded.getBlockCount() - 1);
            column.incRef();
            return column;
        } finally {
            loaded.releaseBlocks();
        }
    }

    private Page docPage(LeafReaderContext leaf, int[] docs) {
        BlockFactory blockFactory = driverContext.blockFactory();
        int count = docs.length;
        IntVector shards = null;
        IntVector segments = null;
        IntVector docVector = null;
        boolean built = false;
        try {
            shards = blockFactory.newConstantIntVector(shard, count);
            segments = blockFactory.newConstantIntVector(leaf.ord, count);
            docVector = blockFactory.newIntArrayVector(docs.clone(), count);
            Page page = new Page(
                new DocVector(
                    AlwaysReferencedIndexedByShardId.INSTANCE,
                    shards,
                    segments,
                    docVector,
                    DocVector.config().singleSegmentNonDecreasing(true)
                ).asBlock()
            );
            built = true;
            return page;
        } finally {
            if (built == false) {
                Releasables.closeWhileHandlingException(shards, segments, docVector);
            }
        }
    }

    @Override
    public void close() {
        Releasables.close(readers.values());
    }
}
