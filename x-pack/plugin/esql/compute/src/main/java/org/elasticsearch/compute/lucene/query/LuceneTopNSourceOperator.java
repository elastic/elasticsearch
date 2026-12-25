/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FilterLeafCollector;
import org.apache.lucene.search.FilterScorable;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.IntToDoubleFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Source operator that builds Pages out of the output of a TopFieldCollector (aka TopN).
 * <p>
 *     Makes {@link Page}s of the shape {@code (docBlock)} or {@code (docBlock, score)}.
 *     Lucene loads the sort keys, but we don't read them from lucene. Yet. We should.
 * </p>
 */
public final class LuceneTopNSourceOperator extends LuceneOperator {

    /**
     * {@link DataPartitioning#AUTO} strategy for a field-sorted TopN. {@link LuceneSliceQueue.PartitioningStrategy#DOC}
     * parallelizes a scan-dominant TopN across sub-segment slices, but for a sort that Lucene can short-circuit
     * sub-segment slicing only adds overhead, so we keep {@link LuceneSliceQueue.PartitioningStrategy#SEGMENT} when:
     * <ul>
     *   <li>sorting by {@code _score} ({@code needsScore}) — out of scope for DOC for now;</li>
     *   <li>the primary sort field has a points index (numeric/date/ip): the sort prunes via the BKD tree,
     *       e.g. a data stream sorted by {@code @timestamp};</li>
     *   <li>the query sort is congruent with the index sort: Lucene early-terminates per segment;</li>
     *   <li>the filter contains a costly-to-build clause (point range, multi-term): sub-segment DOC slices would each
     *       pay the full-segment scorer-build cost (BKD/automaton iterate in value order);</li>
     *   <li>the query is cheap enough that DOC's per-slice overhead isn't worth it
     *       ({@code cost < minCostForDoc}).</li>
     * </ul>
     * Otherwise (e.g. sorting on a keyword or a doc-values-only field with a scan-heavy {@code WHERE}) the sort
     * is a full scan and DOC parallelizes it.
     */
    public static DataPartitioning.AutoStrategy autoStrategy(List<SortBuilder<?>> sorts, boolean needsScore, long minCostForDoc) {
        if (needsScore || sorts.isEmpty() || sorts.get(0) instanceof FieldSortBuilder == false) {
            return unusedLimit -> (ctx, query) -> LuceneSliceQueue.PartitioningStrategy.SEGMENT;
        }
        String primarySortField = ((FieldSortBuilder) sorts.get(0)).getFieldName();
        return unusedLimit -> (ctx, query) -> pickStrategy(ctx, query, primarySortField, sorts, minCostForDoc);
    }

    // Visible for testing.
    static LuceneSliceQueue.PartitioningStrategy pickStrategy(
        ShardContext ctx,
        Query query,
        String primarySortField,
        List<SortBuilder<?>> sorts,
        long minCostForDoc
    ) {
        try {
            List<LeafReaderContext> leaves = ctx.searcher().getIndexReader().leaves();
            // Primary sort field has a points index -> the sort prunes via the points tree; DOC breaks it.
            for (LeafReaderContext leaf : leaves) {
                FieldInfo fieldInfo = leaf.reader().getFieldInfos().fieldInfo(primarySortField);
                if (fieldInfo != null && fieldInfo.getPointDimensionCount() > 0) {
                    return LuceneSliceQueue.PartitioningStrategy.SEGMENT;
                }
            }
            // Sort congruent with the index sort -> Lucene early-terminates per segment.
            if (leaves.isEmpty() == false) {
                Sort indexSort = leaves.get(0).reader().getMetaData().sort();
                if (indexSort != null) {
                    Optional<SortAndFormats> searchSort = ctx.buildSort(sorts);
                    if (searchSort.isPresent() && Lucene.canEarlyTerminate(searchSort.get().sort, indexSort)) {
                        return LuceneSliceQueue.PartitioningStrategy.SEGMENT;
                    }
                }
            }
            // Past the sort short-circuits, share the AUTO decision with the source and count operators: a field sort must
            // examine every matching doc (no early termination), so a costly clause -> SEGMENT and a cheap query -> SEGMENT
            // (below the threshold DOC's per-slice overhead isn't amortized); otherwise the sort is a full scan -> DOC.
            return LuceneSourceOperator.Factory.autoPartitioning(
                ctx,
                query,
                LuceneSliceQueue.PartitioningStrategy.DOC, // matchAll: a field sort must scan every doc
                minCostForDoc,
                LuceneSliceQueue.PartitioningStrategy.SEGMENT // cheap / empty
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static class Factory extends LuceneOperator.Factory {
        private final IndexedByShardId<? extends ShardContext> contexts;
        private final int maxPageSize;
        private final List<SortBuilder<?>> sorts;
        private final long estimatedPerRowSortSize;
        final PerShardCollectorProvider perShardCollectorProvider;
        @Nullable
        private final SharedSortBound sortBound;
        private final boolean keepSortTies;

        public Factory(
            IndexedByShardId<? extends ShardContext> contexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            List<SortBuilder<?>> sorts,
            long estimatedPerRowSortSize,
            boolean needsScore,
            LongSupplier directoryBytesRead,
            QueryWarnings singleValueQueryWarnings
        ) {
            this(
                contexts,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                taskConcurrency,
                maxPageSize,
                limit,
                sorts,
                estimatedPerRowSortSize,
                needsScore,
                directoryBytesRead,
                singleValueQueryWarnings,
                null
            );
        }

        /**
         * @param sortBound the bound shared by the operators of the request, used when the first sort key is a field, or {@code null}
         */
        public Factory(
            IndexedByShardId<? extends ShardContext> contexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            List<SortBuilder<?>> sorts,
            long estimatedPerRowSortSize,
            boolean needsScore,
            LongSupplier directoryBytesRead,
            QueryWarnings singleValueQueryWarnings,
            @Nullable SharedSortBound sortBound
        ) {
            this(
                contexts,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                taskConcurrency,
                maxPageSize,
                limit,
                sorts,
                estimatedPerRowSortSize,
                needsScore,
                directoryBytesRead,
                singleValueQueryWarnings,
                sortBound,
                false
            );
        }

        /**
         * @param sortBound the bound shared by the operators of the request, used when the first sort key is a field, or {@code null}
         * @param keepSortTies whether the operators also emit the documents that tie with the last of their top N on all of
         *                     {@code sorts}, so they emit more than {@code limit} rows. It is for the sorts that are a prefix of
         *                     the sort keys of a top N that runs after the source: that one needs every document that could
         *                     make its top N once its other keys order the ties. See {@link TopFieldWithTiesCollector}.
         */
        public Factory(
            IndexedByShardId<? extends ShardContext> contexts,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            DataPartitioning.AutoStrategy autoStrategy,
            int taskConcurrency,
            int maxPageSize,
            int limit,
            List<SortBuilder<?>> sorts,
            long estimatedPerRowSortSize,
            boolean needsScore,
            LongSupplier directoryBytesRead,
            QueryWarnings singleValueQueryWarnings,
            @Nullable SharedSortBound sortBound,
            boolean keepSortTies
        ) {
            super(
                contexts,
                queryFunction,
                dataPartitioning,
                autoStrategy.pickStrategy(limit),
                LuceneOperator.SMALL_INDEX_BOUNDARY,
                taskConcurrency,
                limit,
                needsScore,
                scoreModeFunction(sorts, needsScore, keepSortTies),
                directoryBytesRead,
                LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                singleValueQueryWarnings
            );
            this.contexts = contexts;
            this.maxPageSize = maxPageSize;
            this.sorts = sorts;
            this.estimatedPerRowSortSize = estimatedPerRowSortSize;

            // Create provider once - will be shared across all operators
            this.perShardCollectorProvider = new PerShardCollectorProvider(limit, needsScore, sorts, keepSortTies);
            this.sortBound = sortBound;
            this.keepSortTies = keepSortTies;
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new LuceneTopNSourceOperator(
                contexts,
                driverContext,
                maxPageSize,
                sorts,
                estimatedPerRowSortSize,
                limit,
                sliceQueue,
                needsScore,
                perShardCollectorProvider,
                directoryBytesRead,
                singleValueQueryWarnings,
                sortBound
            );
        }

        public int maxPageSize() {
            return maxPageSize;
        }

        @Override
        public String describe() {
            String notPrettySorts = sorts.stream().map(Strings::toString).collect(Collectors.joining(","));
            return "LuceneTopNSourceOperator[dataPartitioning = "
                + dataPartitioning
                + ", maxPageSize = "
                + maxPageSize
                + ", limit = "
                + limit
                + ", needsScore = "
                + needsScore
                + ", sorts = ["
                + notPrettySorts
                + "]"
                + (keepSortTies ? ", keepSortTies = true" : "")
                + "]";
        }
    }

    // We use the same value as the INITIAL_INTERVAL from CancellableBulkScorer
    private static final int NUM_DOCS_INTERVAL = 1 << 12;

    private final DriverContext driverContext;
    private final List<SortBuilder<?>> sorts;
    private final long estimatedPerRowSortSize;
    private final int limit;
    private final boolean needsScore;
    final PerShardCollectorProvider perShardCollectorProvider;

    /**
     * Collected docs. {@code null} until we're ready to {@link #emit()}.
     */
    private ScoreDoc[] topDocs;

    /**
     * The offset in {@link #topDocs} of the next page.
     */
    private int offset = 0;

    private PerShardCollector perShardCollector;

    /**
     * The field of the first sort key, which skips the shards and segments that can't beat the bound, or {@code null}.
     */
    @Nullable
    private final String boundField;
    private final boolean boundAscending;
    private final boolean boundMissingFirst;
    @Nullable
    private final SharedSortBound sortBound;
    private boolean skipCurrentShard;

    /**
     * The resolution of the sort field in the current shard, or {@code null} if the operator doesn't share the bound with
     * it. Only date fields share it.
     */
    @Nullable
    private DateFieldMapper.Resolution boundResolution;
    /**
     * The segment whose point value range is cached in {@link #boundLeafRange}.
     */
    private LeafReaderContext boundLeaf;
    @Nullable
    private long[] boundLeafRange;
    @Nullable
    private BlockSkipper blockSkipper;

    public LuceneTopNSourceOperator(
        IndexedByShardId<? extends ShardContext> contexts,
        DriverContext driverContext,
        int maxPageSize,
        List<SortBuilder<?>> sorts,
        long estimatedPerRowSortSize,
        int limit,
        LuceneSliceQueue sliceQueue,
        boolean needsScore,
        PerShardCollectorProvider perShardCollectorProvider,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings
    ) {
        this(
            contexts,
            driverContext,
            maxPageSize,
            sorts,
            estimatedPerRowSortSize,
            limit,
            sliceQueue,
            needsScore,
            perShardCollectorProvider,
            directoryBytesRead,
            singleValueQueryWarnings,
            null
        );
    }

    public LuceneTopNSourceOperator(
        IndexedByShardId<? extends ShardContext> contexts,
        DriverContext driverContext,
        int maxPageSize,
        List<SortBuilder<?>> sorts,
        long estimatedPerRowSortSize,
        int limit,
        LuceneSliceQueue sliceQueue,
        boolean needsScore,
        PerShardCollectorProvider perShardCollectorProvider,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings,
        @Nullable SharedSortBound sortBound
    ) {
        super(contexts, driverContext, maxPageSize, sliceQueue, directoryBytesRead, singleValueQueryWarnings, false);
        this.driverContext = driverContext;
        this.sorts = sorts;
        this.estimatedPerRowSortSize = estimatedPerRowSortSize;
        this.limit = limit;
        this.needsScore = needsScore;
        this.perShardCollectorProvider = perShardCollectorProvider;
        // The other sort keys only order the rows that tie on the first one, so the bound only needs the first key
        if (sortBound != null
            && sortBound.sharedWith(sorts.size())
            && sorts.getFirst() instanceof FieldSortBuilder field
            && (field.missing() == null || "_last".equals(field.missing()) || "_first".equals(field.missing()))) {
            this.boundField = field.getFieldName();
            this.boundAscending = field.order() == SortOrder.ASC;
            this.boundMissingFirst = "_first".equals(field.missing());
            this.sortBound = sortBound;
        } else {
            this.boundField = null;
            this.boundAscending = false;
            this.boundMissingFirst = false;
            this.sortBound = null;
        }
        driverContext.breaker().addEstimateBytesAndMaybeBreak(reserveSize(), "esql lucene topn");
    }

    @Override
    public boolean isFinished() {
        return doneCollecting && isEmitting() == false;
    }

    @Override
    public void finish() {
        doneCollecting = true;
        topDocs = null;
        assert isFinished();
    }

    @Override
    public Page getCheckedOutput() throws IOException {
        if (isFinished()) {
            return null;
        }
        long start = System.nanoTime();
        try {
            if (isEmitting()) {
                return emit();
            } else {
                return collect();
            }
        } finally {
            processingNanos += System.nanoTime() - start;
        }
    }

    private Page collect() throws IOException {
        assert doneCollecting == false;
        long start = System.nanoTime();

        var scorer = getCurrentOrLoadNextScorer();

        while (scorer != null) {
            if (scorer.tags().isEmpty() == false) {
                throw new UnsupportedOperationException("tags not supported by " + getClass());
            }
            if (perShardCollector != null && perShardCollector.tieCount() >= maxPageSize) {
                /*
                 * Send a page of ties on now so we never hold more than a page of them plus what one scored range adds. The
                 * scorer still belongs to the shard of the collector here: when the shard changes we emit everything
                 * that was collected before we come back.
                 */
                assert perShardCollector.shardContext.index() == scorer.shardContext().index();
                return emitTies();
            }

            try {
                if (perShardCollector == null || perShardCollector.shardContext.index() != scorer.shardContext().index()) {
                    boundResolution = sortBound == null ? null : resolution(scorer.shardContext());
                    perShardCollector = perShardCollectorProvider.newPerShardCollector(
                        scorer.shardContext(),
                        boundResolution != null,
                        LuceneSourceOperator.Factory.unwrapQuery(scorer.weight().getQuery()) instanceof MatchAllDocsQuery
                    );
                    skipCurrentShard = cannotBeatBound(scorer.shardContext());
                }
                Long bound = skipCurrentShard || boundResolution == null
                    ? null
                    : sortBound.bound(boundField, boundAscending, boundResolution);
                if (skipCurrentShard || canSkipPointSegment(scorer.shardContext(), scorer.leafReaderContext(), bound)) {
                    scorer.markAsDone();
                } else {
                    int numDocs = skipBlocks(scorer, bound);
                    if (scorer.isDone() == false) {
                        var leafCollector = perShardCollector.getLeafCollector(scorer.leafReaderContext());
                        scorer.scoreNextRange(leafCollector, scorer.leafReaderContext().reader().getLiveDocs(), numDocs);
                        offerBottom(perShardCollector);
                    }
                }
            } catch (CollectionTerminatedException cte) {
                // Lucene terminated early the collection (doing topN for an index that's sorted and the topN uses the same sorting)
                scorer.markAsDone();
            }

            // check if the query has been cancelled.
            driverContext.checkForEarlyTermination();

            if (scorer.isDone()) {
                blockSkipper = null;
                var nextScorer = getCurrentOrLoadNextScorer();
                if (nextScorer != null && nextScorer.shardContext().index() != scorer.shardContext().index()) {
                    startEmitting();
                    return emit();
                }
                scorer = nextScorer;
            }

            // When it takes a long time to start emitting pages we need to return back to the driver so we can update its status.
            // Even if this should almost never happen, we want to update the driver status even when a query runs "forever".
            // But not once the last slice is done: getCurrentOrLoadNextScorer() has then set doneCollecting, which makes isFinished()
            // true while nothing is emitting, so returning here would drop everything that was collected without an error.
            if (doneCollecting == false && System.nanoTime() - start > Driver.DEFAULT_STATUS_INTERVAL.getNanos()) {
                return null;
            }
        }

        doneCollecting = true;
        startEmitting();
        return emit();
    }

    private boolean isEmitting() {
        return topDocs != null;
    }

    private void startEmitting() {
        assert isEmitting() == false : "offset=" + offset + " score_docs=" + Arrays.toString(topDocs);
        offset = 0;
        if (perShardCollector != null) {
            /*
             * Important note for anyone who looks at this and has bright ideas:
             * There *is* a method in lucene to return topDocs with an offset
             * and a limit. So you'd *think* you can scroll the top docs there.
             * But you can't. It's expressly forbidden to call any of the `topDocs`
             * methods more than once. You *must* call `topDocs` once and use the
             * array.
             */
            topDocs = perShardCollector.collector.topDocs().scoreDocs;
            offerBound(perShardCollector.shardContext);
            if (topDocs.length == limit) {
                perShardCollector.offerLowestScore(topDocs[limit - 1]);
            }
        } else {
            topDocs = new ScoreDoc[0];
        }
    }

    private void stopEmitting() {
        topDocs = null;
    }

    private Page emit() {
        if (offset >= topDocs.length) {
            stopEmitting();
            return null;
        }
        int size = Math.min(maxPageSize, topDocs.length - offset);
        int start = offset;
        offset += size;
        Page page = buildPage(size, i -> topDocs[start + i].doc, needsScore ? i -> getScore(topDocs[start + i]) : null);
        // Null the top docs so they can be GCed early, just in case.
        Arrays.fill(topDocs, start, offset, null);
        return page;
    }

    /**
     * Emits the documents that tie with the last of the top N collected so far. They aren't kept until the shard is done
     * because there can be as many as the shard has documents.
     */
    private Page emitTies() {
        assert needsScore == false : "ties aren't kept with scores";
        ShardContext shardContext = perShardCollector.shardContext;
        List<LeafReaderContext> leafContexts = shardContext.searcher().getLeafContexts();
        /*
         * Send the ties of one segment at a time, like LuceneSourceOperator does with the documents it scans. Readers of
         * the page load fields much faster from a single segment, and faster again when the doc ids don't decrease, which
         * they rarely do here because ties are buffered in the order they are collected.
         */
        LeafReaderContext leaf = leafContexts.get(ReaderUtil.subIndex(perShardCollector.lastTie(), leafContexts));
        int[] ties = perShardCollector.drainTies(maxPageSize, leaf.docBase, leaf.docBase + leaf.reader().maxDoc());
        IntVector shard = null;
        IntVector segment = null;
        IntVector docs = null;
        Page page = null;
        try (IntVector.Builder docsBuilder = blockFactory.newIntVectorFixedBuilder(ties.length)) {
            for (int tie : ties) {
                docsBuilder.appendInt(tie - leaf.docBase);
            }
            int shardId = shardContext.index();
            shardRowsEmitted[shardId] += ties.length;
            shard = blockFactory.newConstantIntVector(shardId, ties.length);
            segment = blockFactory.newConstantIntVector(leaf.ord, ties.length);
            docs = docsBuilder.build();
            page = new Page(ties.length, new DocVector(refCounteds, shard, segment, docs, DocVector.config()).asBlock());
        } finally {
            if (page == null) {
                Releasables.closeExpectNoException(shard, segment, docs);
            }
        }
        return page;
    }

    /**
     * Builds a page of documents of the shard of the {@link #perShardCollector}.
     *
     * @param doc the doc id in the shard of each position
     * @param score the score of each position, or {@code null} if the page has no scores
     */
    private Page buildPage(int size, IntUnaryOperator doc, @Nullable IntToDoubleFunction score) {
        IntVector shard = null;
        IntVector segments = null;
        IntVector docs = null;
        DocBlock docBlock = null;
        DoubleBlock scores = null;
        Page page = null;
        try (
            IntVector.Builder currentSegmentBuilder = blockFactory.newIntVectorFixedBuilder(size);
            IntVector.Builder currentDocsBuilder = blockFactory.newIntVectorFixedBuilder(size);
            DoubleVector.Builder currentScoresBuilder = score == null ? null : blockFactory.newDoubleVectorFixedBuilder(size);
        ) {
            ShardContext shardContext = perShardCollector.shardContext;
            List<LeafReaderContext> leafContexts = shardContext.searcher().getLeafContexts();
            for (int i = 0; i < size; i++) {
                int shardDoc = doc.applyAsInt(i);
                int segment = ReaderUtil.subIndex(shardDoc, leafContexts);
                currentSegmentBuilder.appendInt(segment);
                currentDocsBuilder.appendInt(shardDoc - leafContexts.get(segment).docBase); // the offset inside the segment
                if (currentScoresBuilder != null) {
                    currentScoresBuilder.appendDouble(score.applyAsDouble(i));
                }
            }

            int shardId = shardContext.index();
            shardRowsEmitted[shardId] += size;
            shard = blockFactory.newConstantIntVector(shardId, size);
            segments = currentSegmentBuilder.build();
            docs = currentDocsBuilder.build();
            docBlock = new DocVector(refCounteds, shard, segments, docs, DocVector.config()).asBlock();
            shard = null;
            segments = null;
            docs = null;
            if (currentScoresBuilder == null) {
                page = new Page(size, docBlock);
            } else {
                scores = currentScoresBuilder.build().asBlock();
                page = new Page(size, docBlock, scores);
            }
        } finally {
            if (page == null) {
                Releasables.closeExpectNoException(shard, segments, docs, docBlock, scores);
            }
        }
        return page;
    }

    private float getScore(ScoreDoc scoreDoc) {
        if (scoreDoc instanceof FieldDoc fieldDoc) {
            if (Float.isNaN(fieldDoc.score)) {
                if (sorts != null) {
                    return (Float) fieldDoc.fields[sorts.size() + 1];
                } else {
                    return (Float) fieldDoc.fields[0];
                }
            } else {
                return fieldDoc.score;
            }
        } else {
            return scoreDoc.score;
        }
    }

    @Override
    protected void describe(StringBuilder sb) {
        sb.append(", limit = ").append(limit);
        sb.append(", needsScore = ").append(needsScore);
        String notPrettySorts = sorts.stream().map(Strings::toString).collect(Collectors.joining(","));
        sb.append(", sorts = [").append(notPrettySorts).append("]");
        if (perShardCollectorProvider.keepTies) {
            sb.append(", keepSortTies = true");
        }
    }

    @Override
    protected void additionalClose() {
        blockSkipper = null;
        Releasables.close(() -> driverContext.breaker().addWithoutBreaking(-reserveSize()));
    }

    /**
     * Offers the first sort key of the last row of a full top N to the shared bound.
     */
    private void offerBound(ShardContext shardContext) {
        if (sortBound == null || topDocs.length < limit || topDocs.length == 0) {
            return;
        }
        DateFieldMapper.Resolution resolution = resolution(shardContext);
        // Documents without a value sort with the extreme values, which aren't a bound
        if (resolution != null
            && topDocs[topDocs.length - 1] instanceof FieldDoc last
            && last.fields[0] instanceof Long value
            && value != Long.MIN_VALUE
            && value != Long.MAX_VALUE) {
            sortBound.offer(boundField, boundAscending, resolution, value);
        }
    }

    /**
     * Offers the first sort key of the bottom of the collector's queue, once it is full, to the shared bound. The rows of
     * the queue only get better, so the bound holds for the top N the operator emits.
     */
    private void offerBottom(PerShardCollector collector) {
        // Documents without a value sort with the extreme values, which aren't a bound
        if (collector.bottomValue() instanceof Long value && value != Long.MIN_VALUE && value != Long.MAX_VALUE) {
            sortBound.offer(boundField, boundAscending, boundResolution, value);
        }
    }

    /**
     * Uses points to prune a whole segment. Segments with a doc values skipper are pruned by {@link #skipBlocks}.
     */
    private boolean canSkipPointSegment(ShardContext shardContext, LeafReaderContext leaf, @Nullable Long bound) throws IOException {
        if (bound == null) {
            return false;
        }
        if (boundLeaf != leaf) {
            DateFieldMapper.DateFieldType fieldType = (DateFieldMapper.DateFieldType) shardContext.fieldType(boundField);
            boundLeaf = leaf;
            boundLeafRange = fieldType.indexType().hasPoints() ? valueRange(fieldType, leaf.reader()) : null;
        }
        return boundLeafRange != null && SharedSortBound.canSkip(boundAscending, boundLeafRange[0], boundLeafRange[1], bound);
    }

    /**
     * Whether no value of the sort field in the shard can beat the shared bound.
     */
    private boolean cannotBeatBound(ShardContext shardContext) throws IOException {
        if (boundResolution == null) {
            return false;
        }
        DateFieldMapper.DateFieldType fieldType = (DateFieldMapper.DateFieldType) shardContext.fieldType(boundField);
        long[] range = valueRange(fieldType, shardContext.searcher().getIndexReader());
        return range != null && sortBound.canSkip(boundField, boundAscending, boundResolution, range[0], range[1]);
    }

    /**
     * The smallest and largest value of the sort field in {@code reader}, or {@code null} if documents without a value
     * could beat a bound or the range is unknown.
     */
    @Nullable
    private long[] valueRange(DateFieldMapper.DateFieldType fieldType, IndexReader reader) throws IOException {
        // An alias resolves to the field that holds the statistics
        String name = fieldType.name();
        long min;
        long max;
        if (fieldType.indexType().hasPoints()) {
            // Documents without a value beat any bound when they sort first
            if (boundMissingFirst && PointValues.getDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            byte[] minPacked = PointValues.getMinPackedValue(reader, name);
            byte[] maxPacked = PointValues.getMaxPackedValue(reader, name);
            // Without points, no document has a value
            min = minPacked == null ? Long.MAX_VALUE : LongPoint.decodeDimension(minPacked, 0);
            max = maxPacked == null ? Long.MIN_VALUE : LongPoint.decodeDimension(maxPacked, 0);
        } else if (fieldType.indexType().hasDocValuesSkipper()) {
            if (boundMissingFirst && DocValuesSkipper.globalDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            // Unknown bounds come back as the widest range
            min = DocValuesSkipper.globalMinValue(reader, name);
            max = DocValuesSkipper.globalMaxValue(reader, name);
        } else {
            return null;
        }
        return new long[] { min, max };
    }

    @Nullable
    private DateFieldMapper.Resolution resolution(ShardContext shardContext) {
        return shardContext.fieldType(boundField) instanceof DateFieldMapper.DateFieldType date ? date.resolution() : null;
    }

    private long reserveSize() {
        long perRowSize = FIELD_DOC_SIZE + estimatedPerRowSortSize;
        long size = limit * perRowSize;
        if (perShardCollectorProvider.keepTies) {
            // The buffer of ties is drained once it holds a page, and one scored range can add NUM_DOCS_INTERVAL to it. A
            // tie is its doc id while it is buffered, and a FieldDoc if it is still there when the top N is emitted.
            size += (long) (maxPageSize + NUM_DOCS_INTERVAL) * (Integer.BYTES + FIELD_DOC_SIZE);
        }
        return size;
    }

    private int skipBlocks(LuceneScorer scorer, @Nullable Long bound) throws IOException {
        if (bound == null) {
            return NUM_DOCS_INTERVAL;
        }
        if (blockSkipper == null || blockSkipper.matches(scorer) == false) {
            String field = scorer.shardContext().fieldType(boundField).name();
            if (boundMissingFirst == false && scorer.leafReaderContext().reader().getFieldInfos().fieldInfo(field) == null) {
                // All documents in the segment sort behind the bound.
                scorer.markAsDone();
                return 0;
            }
            blockSkipper = new BlockSkipper(scorer, field, boundMissingFirst);
        }
        return blockSkipper.skip(boundAscending ? Long.MIN_VALUE : bound, boundAscending ? bound : Long.MAX_VALUE, NUM_DOCS_INTERVAL);
    }

    private static final class BlockSkipper {
        private final LuceneScorer scorer;
        private final Thread thread = Thread.currentThread();
        @Nullable
        private final DocValuesSkipper skipper;

        BlockSkipper(LuceneScorer scorer, String field, boolean missingFirst) throws IOException {
            this.scorer = scorer;
            LeafReader reader = scorer.leafReaderContext().reader();
            var newSkipper = reader.getDocValuesSkipper(field);
            if (newSkipper == null || missingFirst && newSkipper.docCount() != reader.maxDoc()) {
                this.skipper = null;
            } else {
                this.skipper = newSkipper;
            }
        }

        boolean matches(LuceneScorer scorer) {
            return this.scorer == scorer && thread == Thread.currentThread();
        }

        /**
         * Advances the scorer to the next block that may contain a value in the inclusive range.
         * Returns the number of documents to score, capped at {@code numDocs}, or zero if no block remains.
         * If block skipping is unavailable, returns {@code numDocs}.
         */
        int skip(long minValue, long maxValue, int numDocs) throws IOException {
            if (skipper == null) {
                return numDocs;
            }
            if (skipper.minValue() > maxValue || skipper.maxValue() < minValue) {
                scorer.markAsDone();
                return 0;
            }
            if (scorer.position() > skipper.maxDocID(0)) {
                skipper.advance(scorer.position());
            }
            skipper.advance(minValue, maxValue);
            int firstDoc = skipper.minDocID(0);
            if (firstDoc == DocIdSetIterator.NO_MORE_DOCS) {
                scorer.markAsDone();
                return 0;
            }
            scorer.skipTo(firstDoc);
            return Math.min(numDocs, skipper.maxDocID(0) - scorer.position() + 1);
        }
    }

    static class PerShardCollector {
        /**
         * A collector reads the shared bound when it gets a scorer and every 1024 documents it collects. Lucene's collectors
         * use the same interval for the score they share.
         */
        private static final int SHARED_SCORE_INTERVAL_MASK = 0x3ff;

        private final ShardContext shardContext;
        final TopDocsCollector<?> collector;
        /**
         * The bound shared with the other collectors, or {@code null} if this collector doesn't skip by score.
         */
        @Nullable
        private final SharedScoreBound sharedScoreBound;

        private int leafIndex;
        private LeafCollector leafCollector;
        private Thread currentThread;

        /**
         * Remembers the bottom of the collector's queue, or {@code null} if the collector doesn't share it.
         */
        @Nullable
        private final BottomTracker bottomTracker;

        PerShardCollector(
            ShardContext shardContext,
            TopDocsCollector<?> collector,
            @Nullable SharedScoreBound sharedScoreBound,
            @Nullable BottomTracker bottomTracker
        ) {
            this.shardContext = shardContext;
            this.collector = collector;
            this.sharedScoreBound = sharedScoreBound;
            this.bottomTracker = bottomTracker;
        }

        /**
         * The number of documents the collector buffers because they tie with the last of its top N. Always {@code 0}
         * for a collector that doesn't keep ties.
         */
        int tieCount() {
            return collector instanceof TopFieldWithTiesCollector withTies ? withTies.tieCount() : 0;
        }

        /**
         * Removes up to {@code max} of the most recently buffered ties whose doc ids in the shard are in
         * {@code [minDoc, maxDoc)} and returns those doc ids.
         */
        int[] drainTies(int max, int minDoc, int maxDoc) {
            return ((TopFieldWithTiesCollector) collector).drainTies(max, minDoc, maxDoc);
        }

        /**
         * The doc id in the shard of the tie that {@link #drainTies} removes first.
         */
        int lastTie() {
            return ((TopFieldWithTiesCollector) collector).lastTie();
        }

        /**
         * The first sort key of the least competitive row of a full queue, or {@code null} while the queue isn't full.
         */
        @Nullable
        Object bottomValue() {
            return bottomTracker == null ? null : bottomTracker.bottomValue();
        }

        /**
         * Offers the score of the last row of a full top N. A Lucene collector with a full top N has not always set a
         * minimum competitive score: one that sorts by more keys than the score only sets it when it collects a competitive
         * document afterwards, and one that sorts by the score alone only once it has collected more documents than fit.
         */
        void offerLowestScore(ScoreDoc last) {
            if (sharedScoreBound != null) {
                // The score is the first sort key of every collector that shares the bound
                sharedScoreBound.offer(last instanceof FieldDoc fieldDoc ? (Float) fieldDoc.fields[0] : last.score);
            }
        }

        LeafCollector getLeafCollector(LeafReaderContext leafReaderContext) throws IOException {
            if (currentThread != Thread.currentThread() || leafIndex != leafReaderContext.ord) {
                leafCollector = collector.getLeafCollector(leafReaderContext);
                if (sharedScoreBound != null) {
                    leafCollector = new SharingLeafCollector(leafCollector, sharedScoreBound);
                }
                leafIndex = leafReaderContext.ord;
                currentThread = Thread.currentThread();
            }
            return leafCollector;
        }

        /**
         * Sits between a Lucene top N collector and its scorer. The minimum competitive score the collector sets is offered
         * to the shared bound, and the shared bound is set on the scorer.
         */
        private static class SharingLeafCollector extends FilterLeafCollector {
            private final SharedScoreBound shared;
            private SharingScorable scorer;
            private int collected;

            SharingLeafCollector(LeafCollector in, SharedScoreBound shared) {
                super(in);
                this.shared = shared;
            }

            @Override
            public void setScorer(Scorable scorer) throws IOException {
                // The operator scores a segment in several ranges. Some bulk scorers hand over the same scorer for each range
                // and some a new one, and the wrapper of a new one doesn't know the last score set.
                if (this.scorer == null || this.scorer.wraps(scorer) == false) {
                    this.scorer = new SharingScorable(scorer, shared);
                }
                // The shared bound is at least every score set on a scorer of this segment before. Setting it before the
                // collector sees the scorer means the collector can't set a lower one.
                this.scorer.setSharedScore();
                in.setScorer(this.scorer);
            }

            @Override
            public void collect(int doc) throws IOException {
                if ((++collected & SHARED_SCORE_INTERVAL_MASK) == 0) {
                    scorer.setSharedScore();
                }
                in.collect(doc);
            }

            @Override
            public DocIdSetIterator competitiveIterator() throws IOException {
                return in.competitiveIterator();
            }
        }

        private static class SharingScorable extends FilterScorable {
            private final SharedScoreBound shared;
            /**
             * The last score set on the scorer. The collector can set a lower one, because it doesn't know the shared bound.
             * That one must not reach the scorer.
             */
            private float minCompetitiveScore;

            SharingScorable(Scorable in, SharedScoreBound shared) {
                super(in);
                this.shared = shared;
            }

            boolean wraps(Scorable scorer) {
                return in == scorer;
            }

            @Override
            public void setMinCompetitiveScore(float minScore) throws IOException {
                shared.offer(minScore);
                raise(minScore);
            }

            void setSharedScore() throws IOException {
                raise(shared.get());
            }

            private void raise(float minScore) throws IOException {
                if (minScore > minCompetitiveScore) {
                    minCompetitiveScore = minScore;
                    in.setMinCompetitiveScore(minScore);
                }
            }
        }
    }

    private static Function<ShardContext, ScoreMode> scoreModeFunction(
        List<SortBuilder<?>> sorts,
        boolean needsScore,
        boolean keepSortTies
    ) {
        return ctx -> {
            try {
                // we create a collector with a limit of 1 to determine the appropriate score mode to use.
                PerShardCollectorProvider tempProvider = new PerShardCollectorProvider(1, needsScore, sorts, keepSortTies);
                return tempProvider.newPerShardCollector(ctx).collector.scoreMode();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        };
    }

    private static final int FIELD_DOC_SIZE = Math.toIntExact(RamUsageEstimator.shallowSizeOf(FieldDoc.class));

    /**
     * Creates the top N collectors of the operators of a {@link Factory}, one per driver and shard.
     * <p>
     *     A collector whose sort starts with {@code _score} descending skips documents by score, and Lucene gives it
     *     {@link ScoreMode#TOP_SCORES}. Those collectors share a {@link SharedScoreBound}: a driver skips the documents
     *     that score below a top N another driver has already filled, in any shard.
     * </p>
     * <p>
     *     For {@code SORT _score DESC} alone a collector sets the next float above the lowest score of its top N, so the
     *     other collectors also skip the documents that tie with that score. Which of the tied documents are returned is
     *     not defined. With more sort keys a collector sets the lowest score itself, so ties are still collected and
     *     ordered by the other keys.
     * </p>
     * <p>
     *     A collector whose sort starts with a date field can remember the bottom of its queue with a {@link BottomTracker}.
     *     The operator shares it through the {@link SharedSortBound} of the request, so a driver stops reading a segment
     *     that can't beat the full queue of another driver. Each driver of a SEGMENT partitioned shard otherwise fills its
     *     own queue from the segments it reads, even when the newest segment holds the whole top N.
     * </p>
     */
    static class PerShardCollectorProvider {
        private final int limit;
        private final boolean needsScore;
        private final List<SortBuilder<?>> sorts;
        /**
         * Whether the collectors also keep the documents that tie with the last of their top N.
         */
        final boolean keepTies;
        final SharedScoreBound sharedScoreBound = new SharedScoreBound();

        PerShardCollectorProvider(int limit, boolean needsScore, List<SortBuilder<?>> sorts) {
            this(limit, needsScore, sorts, false);
        }

        PerShardCollectorProvider(int limit, boolean needsScore, List<SortBuilder<?>> sorts, boolean keepTies) {
            if (keepTies && needsScore) {
                // The score would have to be a sort key to be collected, and no two documents tie on a sort with the doc id
                throw new IllegalArgumentException("can't keep the ties of a top N that needs scores");
            }
            this.limit = limit;
            this.needsScore = needsScore;
            this.sorts = sorts;
            this.keepTies = keepTies;
        }

        private TopDocsCollector<?> newTopDocsCollector(Sort sort) {
            if (keepTies) {
                return new TopFieldWithTiesCollector(sort, limit);
            }
            if (needsScore) {
                if (Sort.RELEVANCE.equals(sort)) {
                    // SORT _score DESC, use top score collector
                    return new TopScoreDocCollectorManager(limit, null, 0).newCollector();
                } else {
                    // Add doc and score to sort
                    var l = new ArrayList<>(Arrays.asList(sort.getSort()));
                    l.add(SortField.FIELD_DOC);
                    l.add(SortField.FIELD_SCORE);
                    sort = new Sort(l.toArray(SortField[]::new));
                }
            }
            return new TopFieldCollectorManager(sort, limit, null, 0).newCollector();
        }

        PerShardCollector newPerShardCollector(ShardContext context) throws IOException {
            return newPerShardCollector(context, false);
        }

        /**
         * @param shareBottom whether the operator shares the bottom of the collector's queue while it collects, so the
         *                    collector remembers it when it can
         */
        PerShardCollector newPerShardCollector(ShardContext context, boolean shareBottom) throws IOException {
            return newPerShardCollector(context, shareBottom, false);
        }

        /**
         * @param matchesAllDocs whether the query matches every document, which lets the sort read only the end of a segment
         */
        PerShardCollector newPerShardCollector(ShardContext context, boolean shareBottom, boolean matchesAllDocs) throws IOException {
            Optional<SortAndFormats> sortAndFormats = context.buildSort(this.sorts, matchesAllDocs);
            if (sortAndFormats.isEmpty()) {
                throw new IllegalStateException("sorts must not be disabled in TopN");
            }

            Sort sort = sortAndFormats.get().sort;
            BottomTracker bottomTracker = null;
            if (shareBottom && BottomTracker.canTrack(sort, indexSort(context))) {
                bottomTracker = new BottomTracker(sort.getSort()[0]);
                sort = bottomTracker.track(sort);
            }
            TopDocsCollector<?> collector = newTopDocsCollector(sort);
            // TOP_SCORES is the score mode of the collectors that set a minimum competitive score on their scorer
            boolean skipsByScore = collector.scoreMode() == ScoreMode.TOP_SCORES;
            return new PerShardCollector(context, collector, skipsByScore ? sharedScoreBound : null, bottomTracker);
        }

        @Nullable
        private static Sort indexSort(ShardContext context) {
            List<LeafReaderContext> leaves = context.searcher().getIndexReader().leaves();
            return leaves.isEmpty() ? null : leaves.getFirst().reader().getMetaData().sort();
        }
    }
}
