/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.pass.PassBatches;
import org.elasticsearch.compute.lucene.pass.PassSource;
import org.elasticsearch.compute.lucene.pass.Selection;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * A source that aggregates what it reads. It runs a pass that carries or computes columns, and for each batch of docs that passed,
 * the columns of those docs go straight into an aggregation, as the page the source would have emitted without the doc ids. It emits
 * what the aggregation emits: for an ungrouped aggregation one page, its result, when the slices are exhausted or it is told to
 * finish, and for a grouping one the pages it emits periodically and then its result. The output is the one a source followed by
 * the same aggregation gives; the rows never leave the operator.
 */
public class LuceneAggregatingOperator extends LuceneOperator {
    public static class Factory extends LuceneSourceOperator.Factory {
        private final Operator.OperatorFactory aggregation;
        @Nullable
        private PassSource passSource;

        /**
         * @param aggregation the aggregation the columns go into. The channels of its aggregators index the columns of the pass in
         *                    the order the pass hands them on, the carried ones and then the computed ones, with no doc column
         */
        public Factory(
            IndexedByShardId<? extends ShardContext> shardContexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            LongSupplier directoryBytesRead,
            int minDocsPerSlice,
            QueryWarnings singleValueQueryWarnings,
            Operator.OperatorFactory aggregation
        ) {
            super(
                shardContexts,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                docThresholdForAutoStrategy,
                taskConcurrency,
                1,
                NO_LIMIT,
                false,
                directoryBytesRead,
                minDocsPerSlice,
                singleValueQueryWarnings
            );
            this.aggregation = aggregation;
        }

        /** The pass the operators of this factory run. Called once, before the factory builds an operator. */
        public Factory runPass(PassSource passSource) {
            this.passSource = passSource;
            return this;
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            if (passSource == null) {
                throw new IllegalStateException("an aggregating source needs a pass to run");
            }
            LuceneAggregatingOperator operator = new LuceneAggregatingOperator(
                refCounteds,
                driverContext,
                sliceQueue,
                directoryBytesRead,
                singleValueQueryWarnings,
                aggregation.get(driverContext)
            );
            operator.runPass(passSource);
            return operator;
        }

        @Override
        public String describe() {
            return "LuceneAggregatingOperator[dataPartitioning = " + dataPartitioning + ", aggregation = " + aggregation.describe() + "]";
        }
    }

    /**
     * The most doc ids scored in one call, so the driver can check for cancellation and refresh its status between calls, and the
     * columns that wait for the aggregation stay bounded.
     */
    private static final int NUM_DOCS_INTERVAL = 1 << 12;

    private final Operator aggregation;
    private final PassBatches.Sink sink = this::addBatch;
    private boolean aggregationFinished;

    private LuceneAggregatingOperator(
        IndexedByShardId<? extends RefCounted> shardRefCounters,
        DriverContext driverContext,
        LuceneSliceQueue sliceQueue,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings,
        Operator aggregation
    ) {
        super(shardRefCounters, driverContext, Integer.MAX_VALUE, sliceQueue, directoryBytesRead, singleValueQueryWarnings, false);
        this.aggregation = aggregation;
    }

    @Override
    public boolean isFinished() {
        return aggregationFinished && aggregation.isFinished();
    }

    @Override
    public void finish() {
        doneCollecting = true;
    }

    @Override
    protected Page getCheckedOutput() throws IOException {
        long start = System.nanoTime();
        try {
            // A grouping aggregation can emit while it still reads, and the pages it has not emitted must leave before it takes more input.
            Page output = aggregation.getOutput();
            if (output != null || aggregationFinished) {
                return output;
            }
            LuceneScorer scorer = getCurrentOrLoadNextScorer();
            if (scorer != null) {
                aggregate(scorer);
                return null;
            }
            if (doneCollecting) {
                aggregationFinished = true;
                aggregation.finish();
                return aggregation.getOutput();
            }
            return null;
        } finally {
            processingNanos += System.nanoTime() - start;
        }
    }

    private void aggregate(LuceneScorer scorer) throws IOException {
        scorer.scorePassRange(scorer.leafReaderContext().reader().getLiveDocs(), NUM_DOCS_INTERVAL, null, sink);
    }

    private boolean addBatch(Selection passing, @Nullable Block[] carried) {
        assert aggregation.needsInput() : "the aggregation has output to emit";
        Block[] blocks = carried == null ? new Block[0] : carried;
        Page page;
        try {
            page = new Page(passing.count(), blocks);
        } catch (RuntimeException e) {
            Releasables.closeWhileHandlingException(blocks);
            throw e;
        }
        aggregation.addInput(page);
        return aggregation.needsInput();
    }

    @Override
    protected void additionalClose() {
        aggregation.close();
    }

    @Override
    protected void describe(StringBuilder sb) {
        sb.append(", aggregation=").append(aggregation);
    }
}
