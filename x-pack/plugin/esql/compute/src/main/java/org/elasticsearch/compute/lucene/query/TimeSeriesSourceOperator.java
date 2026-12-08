/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.search.LeafCollector;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Limiter;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Extension of {@link LuceneSourceOperator} for time-series aggregation that inserts metadata blocks,
 * such as slice index and future max timestamp, to allow downstream operators to optimize processing.
 * <p>
 * With {@code newestDocPerTsid}, it emits only the newest matching document of each time series, or of each time bucket of each
 * time series, in a segment; see
 * {@link NewestDocPerTsidCollector}.
 */
public final class TimeSeriesSourceOperator extends LuceneSourceOperator {
    private static final int MAX_TARGET_PAGE_SIZE = 2048;
    private static final int CHUNK_SIZE = 128;

    public static final class Factory extends LuceneSourceOperator.Factory {
        private final boolean newestDocPerTsid;
        @Nullable
        private final Rounding.Prepared newestDocPerTimeBucket;

        public Factory(
            IndexedByShardId<? extends ShardContext> contexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            LongSupplier directoryBytesRead,
            QueryWarnings singleValueQueryWarnings
        ) {
            this(
                contexts,
                queryFunction,
                dataPartitioning,
                docThresholdForAutoStrategy,
                taskConcurrency,
                maxPageSize,
                limit,
                directoryBytesRead,
                singleValueQueryWarnings,
                false,
                null
            );
        }

        /**
         * @param newestDocPerTsid emit only the newest matching document of each time series. Only correct if the consumers need
         *                         nothing else, and nothing between this source and them drops documents.
         * @param newestDocPerTimeBucket with {@code newestDocPerTsid}, rounds timestamps down to the start of their time bucket, to
         *                               emit the newest matching document of each bucket of each series instead; {@code null} for
         *                               no buckets. It must never round up.
         */
        public Factory(
            IndexedByShardId<? extends ShardContext> contexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            LongSupplier directoryBytesRead,
            QueryWarnings singleValueQueryWarnings,
            boolean newestDocPerTsid,
            @Nullable Rounding.Prepared newestDocPerTimeBucket
        ) {
            super(
                contexts,
                queryFunction,
                dataPartitioning(dataPartitioning),
                partitioningStrategy(contexts),
                docThresholdForAutoStrategy,
                taskConcurrency,
                maxPageSize,
                limit,
                false,
                directoryBytesRead,
                LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                singleValueQueryWarnings
            );
            assert newestDocPerTimeBucket == null || newestDocPerTsid : "time buckets only apply to the newest document per series";
            this.newestDocPerTsid = newestDocPerTsid;
            this.newestDocPerTimeBucket = newestDocPerTimeBucket;
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new TimeSeriesSourceOperator(
                refCounteds,
                driverContext,
                maxPageSize,
                sliceQueue,
                limit,
                limiter,
                directoryBytesRead,
                singleValueQueryWarnings,
                newestDocPerTsid,
                newestDocPerTimeBucket
            );
        }

        @Override
        public String describe() {
            return "TimeSeriesSourceOperator[maxPageSize = "
                + maxPageSize
                + ", limit = "
                + limit
                + (newestDocPerTsid ? ", newestDocPerTsid" : "")
                + (newestDocPerTimeBucket != null ? ", newestDocPerTimeBucket" : "")
                + "]";
        }
    }

    private final boolean newestDocPerTsid;
    @Nullable
    private final Rounding.Prepared newestDocPerTimeBucket;
    private NewestDocPerTsidCollector newestDocPerTsidCollector;

    public TimeSeriesSourceOperator(
        IndexedByShardId<? extends RefCounted> shardContextCounters,
        DriverContext driverContext,
        int maxPageSize,
        LuceneSliceQueue sliceQueue,
        int limit,
        Limiter limiter,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings,
        boolean newestDocPerTsid,
        @Nullable Rounding.Prepared newestDocPerTimeBucket
    ) {
        super(
            shardContextCounters,
            driverContext,
            maxPageSize,
            sliceQueue,
            limit,
            limiter,
            false,
            directoryBytesRead,
            singleValueQueryWarnings,
            null,
            true
        );
        this.newestDocPerTsid = newestDocPerTsid;
        this.newestDocPerTimeBucket = newestDocPerTimeBucket;
    }

    @Override
    LeafCollector leafCollector(LuceneScorer scorer) throws IOException {
        if (newestDocPerTsid == false) {
            return super.leafCollector(scorer);
        }
        if (newestDocPerTsidCollector == null) {
            newestDocPerTsidCollector = new NewestDocPerTsidCollector(super.leafCollector(scorer), newestDocPerTimeBucket);
        }
        newestDocPerTsidCollector.setLeaf(scorer, scorer.leafReaderContext());
        return newestDocPerTsidCollector;
    }

    @Override
    protected int numMetadataBlocks() {
        // See EsQueryExec#TIME_SERIES_SOURCE_FIELDS
        return 2;
    }

    @Override
    protected void buildMetadataBlocks(Block[] blocks, int offset, int currentPagePos) {
        blocks[offset] = blockFactory.newConstantIntVector(currentSlice.slicePosition(), currentPagePos).asBlock();
        blocks[offset + 1] = blockFactory.newConstantLongVector(Long.MAX_VALUE, currentPagePos).asBlock();
    }

    /**
     * For time-series queries, try to use a page size that is a multiple of CHUNK_SIZE (see NUMERIC_BLOCK_SIZE in the tsdb codec)
     * to enable bulk loading of numeric or tsid fields. Avoid pages that are too large, as this can disable bulk loading if there are
     * holes in the doc IDs and disable constant block optimizations. Therefore, we cap the page size at 2048, which balances the
     * overhead per page with the benefits of bulk loading and constant blocks.
     */
    public static int pageSize(long estimateRowSizeInBytes, long maxPageSizeInBytes) {
        long chunkSizeInBytes = CHUNK_SIZE * estimateRowSizeInBytes;
        long numChunks = Math.ceilDiv(maxPageSizeInBytes, chunkSizeInBytes);
        long pageSize = Math.clamp(numChunks * CHUNK_SIZE, CHUNK_SIZE, MAX_TARGET_PAGE_SIZE);
        return Math.toIntExact(pageSize);
    }

    private static DataPartitioning dataPartitioning(DataPartitioning dataPartitioning) {
        if (dataPartitioning == DataPartitioning.SHARD) {
            return DataPartitioning.SHARD;
        }
        // Time-series can't run with segment or doc partitioning, so use auto
        // to resolve to either shard or time-series partitioning.
        return DataPartitioning.AUTO;
    }

    private static DataPartitioning.AutoStrategy partitioningStrategy(IndexedByShardId<? extends ShardContext> contexts) {
        for (ShardContext ctx : contexts.iterable()) {
            if (ctx.canPartitionByTsidPrefix() == false) {
                return limit -> (shardCtx, q) -> LuceneSliceQueue.PartitioningStrategy.SHARD;
            }
        }
        return limit -> (shardCtx, q) -> LuceneSliceQueue.PartitioningStrategy.TIME_SERIES;
    }
}
