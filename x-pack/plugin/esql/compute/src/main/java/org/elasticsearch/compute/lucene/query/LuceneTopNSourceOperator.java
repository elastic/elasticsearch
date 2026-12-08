/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FilterLeafCollector;
import org.apache.lucene.search.FilterScorable;
import org.apache.lucene.search.LeafCollector;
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
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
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
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Source operator that builds Pages out of the output of a TopFieldCollector (aka TopN).
 * <p>
 *     Makes {@link Page}s of the shape {@code (docBlock)} or {@code (docBlock, score)}, followed by a block for each
 *     {@link SortValueColumn}. Lucene loads the sort keys to sort the documents. The operator copies the ones the plan
 *     asks for into blocks, so the plan doesn't load those fields again.
 * </p>
 */
public final class LuceneTopNSourceOperator extends LuceneOperator {

    /**
     * A sort key whose values the operator copies from the collector into a block of its pages.
     * <p>
     *     The collector keeps one value per document: the smallest for an ascending sort and the largest for a descending
     *     one. That is the value of the field only when the field holds at most one value per document, so the planner
     *     asks for a column only then. A document without a value sorts with the missing value Elasticsearch picks for
     *     the field and the order, like {@link Long#MIN_VALUE}, or {@code 0} for {@code date_nanos}. A field can hold that
     *     value too, so the operator reads the doc values of the documents that have it.
     * </p>
     *
     * @param sortIndex   the position of the key in the sorts
     * @param elementType the type of the block, {@link ElementType#LONG} or {@link ElementType#INT}
     */
    public record SortValueColumn(int sortIndex, ElementType elementType) {
        public SortValueColumn {
            if (elementType != ElementType.LONG && elementType != ElementType.INT) {
                throw new IllegalArgumentException("can't read sort values into blocks of type [" + elementType + "]");
            }
        }
    }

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
        private final List<SortValueColumn> sortValueColumns;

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
                null,
                List.of()
            );
        }

        /**
         * @param sortBound        the bound shared by the operators of the request, used when the first sort key is a field,
         *                         or {@code null}
         * @param sortValueColumns the sort keys whose values the pages carry after the doc block and the scores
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
            List<SortValueColumn> sortValueColumns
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
                scoreModeFunction(sorts, needsScore),
                directoryBytesRead,
                LuceneSliceQueue.MIN_DOCS_PER_SLICE,
                singleValueQueryWarnings
            );
            this.contexts = contexts;
            this.maxPageSize = maxPageSize;
            this.sorts = sorts;
            this.estimatedPerRowSortSize = estimatedPerRowSortSize;

            // Create provider once - will be shared across all operators
            this.perShardCollectorProvider = new PerShardCollectorProvider(limit, needsScore, sorts);
            this.sortBound = sortBound;
            for (SortValueColumn column : sortValueColumns) {
                SortBuilder<?> sort = sorts.get(column.sortIndex());
                boolean readable = sort instanceof FieldSortBuilder field && missingSortsAtTheEnds(field);
                if (readable == false) {
                    throw new IllegalArgumentException("can't read the values of sort [" + sort + "]");
                }
            }
            this.sortValueColumns = List.copyOf(sortValueColumns);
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
                sortBound,
                sortValueColumns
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
                + describeSortValueColumns(sortValueColumns)
                + "]";
        }
    }

    /**
     * Whether a document without a value of the field sorts first or last, with a missing value Elasticsearch picks, rather
     * than with a value the request picked. Only then the operator can tell the documents without a value cheaply.
     */
    private static boolean missingSortsAtTheEnds(FieldSortBuilder field) {
        return field.missing() == null || "_last".equals(field.missing()) || "_first".equals(field.missing());
    }

    private static String describeSortValueColumns(List<SortValueColumn> sortValueColumns) {
        // Only the plans that read sort values name them, which keeps the description of the others unchanged
        return sortValueColumns.isEmpty() ? "" : ", sortValueColumns = " + sortValueColumns;
    }

    // We use the same value as the INITIAL_INTERVAL from CancellableBulkScorer
    private static final int NUM_DOCS_INTERVAL = 1 << 12;

    private final DriverContext driverContext;
    private final List<SortBuilder<?>> sorts;
    private final long estimatedPerRowSortSize;
    private final int limit;
    private final boolean needsScore;
    final PerShardCollectorProvider perShardCollectorProvider;
    private final List<SortValueColumn> sortValueColumns;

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
            null,
            List.of()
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
        @Nullable SharedSortBound sortBound,
        List<SortValueColumn> sortValueColumns
    ) {
        super(contexts, driverContext, maxPageSize, sliceQueue, directoryBytesRead, singleValueQueryWarnings, false);
        this.driverContext = driverContext;
        this.sorts = sorts;
        this.estimatedPerRowSortSize = estimatedPerRowSortSize;
        this.limit = limit;
        this.needsScore = needsScore;
        this.perShardCollectorProvider = perShardCollectorProvider;
        this.sortValueColumns = sortValueColumns;
        // The other sort keys only order the rows that tie on the first one, so the bound only needs the first key
        if (sortBound != null
            && sortBound.sharedWith(sorts.size())
            && sorts.getFirst() instanceof FieldSortBuilder field
            && missingSortsAtTheEnds(field)) {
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

            try {
                if (perShardCollector == null || perShardCollector.shardContext.index() != scorer.shardContext().index()) {
                    boundResolution = sortBound == null ? null : resolution(scorer.shardContext());
                    perShardCollector = perShardCollectorProvider.newPerShardCollector(scorer.shardContext(), boundResolution != null);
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

    private Page emit() throws IOException {
        if (offset >= topDocs.length) {
            stopEmitting();
            return null;
        }
        int size = Math.min(maxPageSize, topDocs.length - offset);
        IntVector shard = null;
        IntVector segments = null;
        IntVector docs = null;
        DocBlock docBlock = null;
        DoubleBlock scores = null;
        Block[] sortValues = new Block[sortValueColumns.size()];
        Page page = null;
        try (
            IntVector.Builder currentSegmentBuilder = blockFactory.newIntVectorFixedBuilder(size);
            IntVector.Builder currentDocsBuilder = blockFactory.newIntVectorFixedBuilder(size);
            DoubleVector.Builder currentScoresBuilder = scoreVectorOrNull(size);
        ) {
            int start = offset;
            offset += size;
            ShardContext shardContext = perShardCollector.shardContext;
            List<LeafReaderContext> leafContexts = shardContext.searcher().getLeafContexts();
            for (int c = 0; c < sortValues.length; c++) {
                sortValues[c] = sortValueBlock(sortValueColumns.get(c), start, offset, shardContext, leafContexts);
                valuesLoaded += sortValues[c].getTotalValueCount();
            }
            for (int i = start; i < offset; i++) {
                int doc = topDocs[i].doc;
                int segment = ReaderUtil.subIndex(doc, leafContexts);
                currentSegmentBuilder.appendInt(segment);
                currentDocsBuilder.appendInt(doc - leafContexts.get(segment).docBase); // the offset inside the segment
                if (currentScoresBuilder != null) {
                    float score = getScore(topDocs[i]);
                    currentScoresBuilder.appendDouble(score);
                }
                // Null the top doc so it can be GCed early, just in case.
                topDocs[i] = null;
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
            if (currentScoresBuilder != null) {
                scores = currentScoresBuilder.build().asBlock();
            }
            Block[] blocks = new Block[1 + (scores == null ? 0 : 1) + sortValues.length];
            int channel = 0;
            blocks[channel++] = docBlock;
            if (scores != null) {
                blocks[channel++] = scores;
            }
            System.arraycopy(sortValues, 0, blocks, channel, sortValues.length);
            page = new Page(size, blocks);
        } finally {
            if (page == null) {
                Releasables.closeExpectNoException(shard, segments, docs, docBlock, scores);
                Releasables.closeExpectNoException(sortValues);
            }
        }
        return page;
    }

    /**
     * Copies the values of a sort key of the documents {@code [start, end)} of {@link #topDocs} into a block.
     */
    private Block sortValueBlock(SortValueColumn column, int start, int end, ShardContext shardContext, List<LeafReaderContext> leaves)
        throws IOException {
        FieldSortBuilder sort = (FieldSortBuilder) sorts.get(column.sortIndex());
        Object missing = missingSortValue(perShardCollector.sort.getSort()[column.sortIndex()], sort);
        try (Block.Builder builder = column.elementType().newBlockBuilder(end - start, blockFactory)) {
            for (int i = start; i < end; i++) {
                FieldDoc doc = (FieldDoc) topDocs[i];
                Object value = doc.fields[column.sortIndex()];
                if (value == null || (value.equals(missing) && hasValue(shardContext, sort.getFieldName(), doc.doc, leaves) == false)) {
                    builder.appendNull();
                    continue;
                }
                switch (column.elementType()) {
                    case LONG -> ((LongBlock.Builder) builder).appendLong(((Number) value).longValue());
                    // Indices created before 8.19 and in 9.0 sort integer fields as longs
                    case INT -> ((IntBlock.Builder) builder).appendInt(Math.toIntExact(((Number) value).longValue()));
                    default -> throw new IllegalStateException("unexpected element type [" + column.elementType() + "]");
                }
            }
            return builder.build();
        }
    }

    /**
     * The sort value the collector gives the documents without a value. Elasticsearch picks it by the type of the field,
     * the order and the {@code missing} of the request: the smallest or the largest {@code long} or {@code int}, but
     * {@code 0} rather than the smallest {@code long} for {@code date_nanos}. So this asks the comparator of the shard.
     *
     * @param sortField the sort field the shard built for {@code sort}, before any wrapping
     */
    private static Object missingSortValue(SortField sortField, FieldSortBuilder sort) {
        if (sortField.getComparatorSource() instanceof IndexFieldData.XFieldComparatorSource source) {
            return source.missingObject(sort.missing(), sortField.getReverse());
        }
        // A native sort field, like the long sort of the integer fields of older indices, holds its missing value
        return sortField.getMissingValue();
    }

    /**
     * Whether a document has a value of a field. The doc values only need checking for the rare documents whose sort value
     * is the missing value, so this reads them without reusing anything.
     */
    private static boolean hasValue(ShardContext shardContext, String field, int doc, List<LeafReaderContext> leaves) throws IOException {
        MappedFieldType fieldType = shardContext.fieldType(field);
        if (fieldType == null) {
            // The shard doesn't map the field and sorts it as missing
            return false;
        }
        LeafReaderContext leaf = leaves.get(ReaderUtil.subIndex(doc, leaves));
        SortedNumericDocValues values = DocValues.getSortedNumeric(leaf.reader(), fieldType.name());
        return values.advanceExact(doc - leaf.docBase);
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

    private DoubleVector.Builder scoreVectorOrNull(int size) {
        if (needsScore) {
            return blockFactory.newDoubleVectorFixedBuilder(size);
        } else {
            return null;
        }
    }

    @Override
    protected void describe(StringBuilder sb) {
        sb.append(", limit = ").append(limit);
        sb.append(", needsScore = ").append(needsScore);
        String notPrettySorts = sorts.stream().map(Strings::toString).collect(Collectors.joining(","));
        sb.append(", sorts = [").append(notPrettySorts).append("]");
        sb.append(describeSortValueColumns(sortValueColumns));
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
        return limit * perRowSize;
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
        /**
         * The sort the shard built for the request, before a {@link BottomTracker} wraps its first key. Its comparators
         * pick the sort values of the documents without a value.
         */
        final Sort sort;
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
            Sort sort,
            TopDocsCollector<?> collector,
            @Nullable SharedScoreBound sharedScoreBound,
            @Nullable BottomTracker bottomTracker
        ) {
            this.shardContext = shardContext;
            this.sort = sort;
            this.collector = collector;
            this.sharedScoreBound = sharedScoreBound;
            this.bottomTracker = bottomTracker;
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

    private static Function<ShardContext, ScoreMode> scoreModeFunction(List<SortBuilder<?>> sorts, boolean needsScore) {
        return ctx -> {
            try {
                // we create a collector with a limit of 1 to determine the appropriate score mode to use.
                PerShardCollectorProvider tempProvider = new PerShardCollectorProvider(1, needsScore, sorts);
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
        final SharedScoreBound sharedScoreBound = new SharedScoreBound();

        PerShardCollectorProvider(int limit, boolean needsScore, List<SortBuilder<?>> sorts) {
            this.limit = limit;
            this.needsScore = needsScore;
            this.sorts = sorts;
        }

        private TopDocsCollector<?> newTopDocsCollector(Sort sort) {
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
            Optional<SortAndFormats> sortAndFormats = context.buildSort(this.sorts);
            if (sortAndFormats.isEmpty()) {
                throw new IllegalStateException("sorts must not be disabled in TopN");
            }

            Sort shardSort = sortAndFormats.get().sort;
            Sort sort = shardSort;
            BottomTracker bottomTracker = null;
            if (shareBottom && BottomTracker.canTrack(sort, indexSort(context))) {
                bottomTracker = new BottomTracker(sort.getSort()[0]);
                sort = bottomTracker.track(sort);
            }
            TopDocsCollector<?> collector = newTopDocsCollector(sort);
            // TOP_SCORES is the score mode of the collectors that set a minimum competitive score on their scorer
            boolean skipsByScore = collector.scoreMode() == ScoreMode.TOP_SCORES;
            return new PerShardCollector(context, shardSort, collector, skipsByScore ? sharedScoreBound : null, bottomTracker);
        }

        @Nullable
        private static Sort indexSort(ShardContext context) {
            List<LeafReaderContext> leaves = context.searcher().getIndexReader().leaves();
            return leaves.isEmpty() ? null : leaves.getFirst().reader().getMetaData().sort();
        }
    }
}
