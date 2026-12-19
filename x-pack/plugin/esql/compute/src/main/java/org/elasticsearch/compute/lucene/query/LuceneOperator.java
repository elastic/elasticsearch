/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.PartialLeafReaderContext;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.pass.PassBatches;
import org.elasticsearch.compute.lucene.pass.PassProfile;
import org.elasticsearch.compute.lucene.pass.PassSource;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.Warnings;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.internal.LeafExecutionScope;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public abstract class LuceneOperator extends SourceOperator {
    private static final Logger logger = LogManager.getLogger(LuceneOperator.class);

    public static final int NO_LIMIT = Integer.MAX_VALUE;

    /**
     * {@link DataPartitioning#AUTO} resolves to {@link LuceneSliceQueue.PartitioningStrategy#SHARD} for indices
     * with fewer than this many documents.
     */
    public static final int SMALL_INDEX_BOUNDARY = LuceneSliceQueue.MAX_DOCS_PER_SLICE;

    protected final IndexedByShardId<? extends RefCounted> refCounteds;
    protected final BlockFactory blockFactory;
    protected final DriverContext driverContext;
    private final QueryWarnings singleValueQueryWarnings;

    /**
     * {@link Warnings} for each {@link Query} that needs one. These exist per {@link Driver}.
     */
    private final IdentityHashMap<Query, Warnings> queryWarnings = new IdentityHashMap<>();

    /**
     * Count of the number of slices processed.
     */
    int processedSlices;
    final int maxPageSize;
    private final LuceneSliceQueue sliceQueue;

    private final Set<String> processedQueries = new TreeSet<>();
    /**
     * The queries already rendered into {@link #processedQueries}, by identity. One weight, so one query, serves every leaf of
     * a shard, and rendering a large query can cost more than scoring a small leaf, so each query is rendered once.
     */
    private final Set<Query> renderedQueries = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<String> processedShards = new TreeSet<>();

    protected LuceneSlice currentSlice;
    private int sliceIndex;

    private LuceneScorer currentScorer;

    @Nullable
    private PassSource passSource;
    @Nullable
    private PassProfile passProfile;

    long processingNanos;
    int pagesEmitted;
    boolean doneCollecting;
    /**
     * Count of rows this operator has emitted.
     */
    long rowsEmitted;

    /**
     * Bytes read from Lucene directory I/O while this operator was active on the driver thread.
     */
    long totalBytesRead;

    /**
     * Time spent per shard since the last {@link #shardLoadDelta(long)} call.
     * Indexed by {@link ShardContext#index()}.
     */
    final long[] shardProcessNanos;
    final long[] shardRowsEmitted;

    /**
     * Start time for the current shard timing interval (System.nanoTime()).
     * -1 means "not currently timing".
     */
    private long shardClockStartNanos = -1;

    /**
     * Shard index currently being timed, or -1 if not timing.
     */
    private int shardClockShardIndex = -1;

    private IsBlockedResult blocked = Operator.NOT_BLOCKED;

    private final LongSupplier directoryBytesRead;
    private final ScorerPool scorerPool;

    protected LuceneOperator(
        IndexedByShardId<? extends RefCounted> refCounteds,
        DriverContext driverContext,
        int maxPageSize,
        LuceneSliceQueue sliceQueue,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings,
        boolean reuseScorers
    ) {
        this.directoryBytesRead = directoryBytesRead;
        this.refCounteds = refCounteds;
        refCounteds.iterable().forEach(RefCounted::mustIncRef);
        this.driverContext = driverContext;
        this.blockFactory = driverContext.blockFactory();
        this.maxPageSize = maxPageSize;
        this.sliceQueue = sliceQueue;
        sliceQueue.addReader();
        this.singleValueQueryWarnings = singleValueQueryWarnings;

        this.shardProcessNanos = new long[sliceQueue.maxShardIndex() + 1];
        this.shardRowsEmitted = new long[shardProcessNanos.length];
        this.scorerPool = new ScorerPool(reuseScorers);
    }

    public abstract static class Factory implements SourceOperator.SourceOperatorFactory {
        protected final DataPartitioning dataPartitioning;
        protected final int taskConcurrency;
        protected final int limit;
        protected final boolean needsScore;
        protected final LuceneSliceQueue sliceQueue;
        protected final LongSupplier directoryBytesRead;
        protected final QueryWarnings singleValueQueryWarnings;

        /**
         * Build the factory.
         *
         * @param needsScore Whether the score is needed.
         */
        protected Factory(
            IndexedByShardId<? extends ShardContext> contextsByShardId,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            BiFunction<ShardContext, Query, LuceneSliceQueue.PartitioningStrategy> autoStrategy,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int limit,
            boolean needsScore,
            Function<ShardContext, ScoreMode> scoreModeFunction,
            LongSupplier directoryBytesRead,
            int minDocsPerSlice,
            QueryWarnings singleValueQueryWarnings
        ) {
            this(
                contextsByShardId,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                docThresholdForAutoStrategy,
                taskConcurrency,
                limit,
                needsScore,
                scoreModeFunction,
                directoryBytesRead,
                minDocsPerSlice,
                LuceneSliceQueue.LeafSplitGuard.NEVER,
                singleValueQueryWarnings
            );
        }

        protected Factory(
            IndexedByShardId<? extends ShardContext> contextsByShardId,
            Function<ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
            DataPartitioning dataPartitioning,
            BiFunction<ShardContext, Query, LuceneSliceQueue.PartitioningStrategy> autoStrategy,
            int docThresholdForAutoStrategy,
            int taskConcurrency,
            int limit,
            boolean needsScore,
            Function<ShardContext, ScoreMode> scoreModeFunction,
            LongSupplier directoryBytesRead,
            int minDocsPerSlice,
            LuceneSliceQueue.LeafSplitGuard leafSplitGuard,
            QueryWarnings singleValueQueryWarnings
        ) {
            this.directoryBytesRead = directoryBytesRead;
            this.singleValueQueryWarnings = singleValueQueryWarnings;
            this.limit = limit;
            this.dataPartitioning = dataPartitioning;
            this.sliceQueue = LuceneSliceQueue.create(
                contextsByShardId,
                queryFunction,
                dataPartitioning,
                autoStrategy,
                docThresholdForAutoStrategy,
                taskConcurrency,
                scoreModeFunction,
                leafSplitGuard,
                minDocsPerSlice,
                singleValueQueryWarnings
            );
            this.taskConcurrency = Math.min(sliceQueue.totalSlices(), taskConcurrency);
            this.needsScore = needsScore;
        }

        public final int taskConcurrency() {
            return taskConcurrency;
        }

        public final int limit() {
            return limit;
        }
    }

    @Override
    public final Page getOutput() {
        long bytesSnapshot = directoryBytesRead.getAsLong();
        try (Releasable ignored = singleValueQueryWarnings.bind(driverContext, queryWarnings)) {
            try {
                Page page = getCheckedOutput();
                if (page != null) {
                    pagesEmitted++;
                    rowsEmitted += page.getPositionCount();
                }
                stopShardClock(System.nanoTime());
                return page;
            } catch (IOException ioe) {
                throw new UncheckedIOException(ioe);
            }
        } finally {
            recordBytesRead(bytesSnapshot);
        }
    }

    private void recordBytesRead(long bytesSnapshot) {
        long current = directoryBytesRead.getAsLong();
        if (current >= bytesSnapshot) {
            totalBytesRead += current - bytesSnapshot;
        }
    }

    /** Makes the scorers of this operator run a pass over the docs their query matches. */
    final void runPass(PassSource passSource) {
        this.passSource = passSource;
        this.passProfile = new PassProfile();
    }

    protected abstract Page getCheckedOutput() throws IOException;

    @Override
    public final void close() {
        if (currentSlice != null) {
            sliceQueue.finished(currentSlice);
            currentSlice = null;
        }
        sliceQueue.removeReader();
        if (currentScorer != null) {
            currentScorer.releaseExecutionMemory();
        }
        scorerPool.releaseAllScorers();
        refCounteds.iterable().forEach(RefCounted::decRef);
        additionalClose();
    }

    protected void additionalClose() { /* Override this method to add any additional cleanup logic if needed */ }

    LuceneScorer getCurrentOrLoadNextScorer() {
        if (doneCollecting) {
            return null;
        }
        for (;;) {
            SubscribableListener<Void> sliceBlocked = null;
            while (currentScorer == null || currentScorer.isDone()) {
                if (currentSlice == null || sliceIndex >= currentSlice.numLeaves()) {
                    sliceIndex = 0;
                    currentSlice = sliceQueue.nextSlice(currentSlice);
                    if (currentSlice == null) {
                        if (currentScorer != null) {
                            currentScorer.releaseExecutionMemory();
                        }
                        scorerPool.releaseAllScorers();
                        doneCollecting = true;
                        return null;
                    }
                    processedSlices++;
                    processedShards.add(currentSlice.shardContext().shardIdentifier());
                }
                final PartialLeafReaderContext partialLeaf = currentSlice.getLeaf(sliceIndex++);
                logger.trace("Starting {}", partialLeaf);
                final LeafReaderContext leaf = partialLeaf.leafReaderContext();
                if (currentScorer == null // First time
                    || currentScorer.leafReaderContext() != leaf // Moved to a new leaf
                    || currentScorer.weight != currentSlice.weight() // Moved to a new query
                ) {
                    final Weight weight = currentSlice.weight();
                    if (renderedQueries.add(weight.getQuery())) {
                        processedQueries.add(Status.queryString(weight.getQuery()));
                    }
                    if (passSource != null) {
                        processedQueries.add("SourcePass[" + passSource.description() + "]");
                    }
                    scorerPool.releaseScorer(currentScorer);
                    currentScorer = scorerPool.getScorer(currentSlice.shardContext(), weight, partialLeaf);
                    if (currentScorer == null) {
                        currentScorer = new LuceneScorer(
                            driverContext,
                            passSource,
                            passProfile,
                            currentSlice.shardContext(),
                            weight,
                            currentSlice.tags(),
                            leaf
                        );
                        sliceBlocked = currentSlice.leafBlockedOnCaching(currentScorer.leafReaderContext());
                        if (sliceBlocked == null || sliceBlocked.isDone()) {
                            currentScorer.reinitialize();
                        }
                    }
                }
                assert currentScorer.maxPosition <= partialLeaf.maxDoc() : currentScorer.maxPosition + ">" + partialLeaf.maxDoc();
                currentScorer.maxPosition = partialLeaf.maxDoc();
                currentScorer.position = Math.max(currentScorer.position, partialLeaf.minDoc());
            }
            if (sliceBlocked != null && sliceBlocked.isDone() == false) {
                blocked = new IsBlockedResult(sliceBlocked, "segment is being cached");
                currentScorer.executingThread = null; // force to use the cached iterator next time
                return null;
            }
            if (Thread.currentThread() != currentScorer.executingThread) {
                currentScorer.reinitialize();
                if (currentScorer.isDone()) {
                    continue; // bulk scorer can become null after reinitialize
                }
            }
            maybeStartShardClock(currentScorer);
            return currentScorer;
        }
    }

    protected LuceneSliceQueue getSliceQueue() {
        return sliceQueue;
    }

    /**
     * Visible for testing only: the per-driver query warnings map, so tests can assert that two
     * {@link LuceneOperator}s scanning the same shared query node end up with distinct
     * {@link Warnings} instances for it.
     */
    Map<Query, Warnings> singleValueQueryWarnings() {
        return queryWarnings;
    }

    @Override
    protected List<ShardLoad> shardLoadDelta(long now) {
        stopShardClock(now);
        var ret = IntStream.range(0, shardRowsEmitted.length)
            .filter(index -> shardProcessNanos[index] > 0 || shardRowsEmitted[index] > 0)
            .mapToObj(index -> new ShardLoad(sliceQueue.shardContext(index), shardProcessNanos[index], shardRowsEmitted[index]))
            .toList();

        Arrays.fill(shardRowsEmitted, 0);
        Arrays.fill(shardProcessNanos, 0);
        return ret;
    }

    private void maybeStartShardClock(LuceneScorer scorer) {
        final int newShardIndex = scorer.shardContext().index();
        if (shardClockStartNanos == -1L) {
            // first timing interval since last loop
            shardClockShardIndex = newShardIndex;
            shardClockStartNanos = System.nanoTime();
            return;
        }

        if (newShardIndex != shardClockShardIndex) {
            // shard changed: record previous shard time and start timing the new shard
            long now = System.nanoTime();
            recordShardTimeUntil(shardClockShardIndex, shardClockStartNanos, now);
            shardClockShardIndex = newShardIndex;
            shardClockStartNanos = now;
        }
        // else: same shard, keep clock running
    }

    /**
     * Stop timing (record up to now), but keep accumulated totals (no clearing).
     * Useful when collection is finished.
     */
    private void stopShardClock(long now) {
        if (shardClockStartNanos != -1L) {
            recordShardTimeUntil(shardClockShardIndex, shardClockStartNanos, now);
            shardClockStartNanos = -1;
        }
    }

    private void recordShardTimeUntil(int shardIndex, long shardStartNanos, long nowNanos) {
        assert shardStartNanos >= 0L && shardIndex >= 0;
        long delta = nowNanos - shardStartNanos;
        if (delta > 0L) {
            shardProcessNanos[shardIndex] += delta;
        }
    }

    @Override
    public IsBlockedResult isBlocked() {
        if (blocked.listener().isDone()) {
            blocked = NOT_BLOCKED;
        }
        return blocked;
    }

    static final class ScorerPool {
        record Key(LeafReaderContext leafContext, Weight weight) {

        }

        final boolean reuseScorers;
        int lastShard = -1;
        final Map<Key, LuceneScorer> scorers;

        ScorerPool(boolean reuseScorers) {
            this.reuseScorers = reuseScorers;
            this.scorers = new HashMap<>();
        }

        void releaseScorer(LuceneScorer scorer) {
            if (reuseScorers && scorer != null) {
                LeafReaderContext ctx = scorer.leafReaderContext;
                if (scorer.maxPosition < ctx.reader().maxDoc()) {
                    LuceneScorer prev = scorers.put(new Key(ctx, scorer.weight), scorer);
                    if (prev != null) {
                        assert false : "already have a scorer for " + ctx;
                        prev.releaseExecutionMemory();
                    }
                    return;
                }
            }
            if (scorer != null) {
                scorer.releaseExecutionMemory();
            }
        }

        LuceneScorer getScorer(ShardContext shardContext, Weight weight, PartialLeafReaderContext partialLeaf) {
            if (reuseScorers) {
                final int shardIndex = shardContext.index();
                if (lastShard == shardIndex) {
                    LuceneScorer scorer = scorers.remove(new Key(partialLeaf.leafReaderContext(), weight));
                    if (scorer != null && scorer.maxPosition > partialLeaf.minDoc()) {
                        scorer.releaseExecutionMemory();
                        return null;
                    }
                    return scorer;
                } else {
                    lastShard = shardIndex;
                    releaseAllScorers();
                }
            }
            return null;
        }

        void releaseAllScorers() {
            scorers.values().forEach(LuceneScorer::releaseExecutionMemory);
            scorers.clear();
        }
    }

    /**
     * Wraps a {@link BulkScorer} with shard information
     */
    static final class LuceneScorer {
        private static final BulkScorer NOT_INITIALIZED_BULK_SCORER = new BulkScorer() {
            @Override
            public int score(LeafCollector collector, Bits acceptDocs, int min, int max) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long cost() {
                throw new UnsupportedOperationException();
            }
        };

        private final ShardContext shardContext;
        private final Weight weight;
        private final LeafReaderContext leafReaderContext;
        private final List<Object> tags;
        private final LeafExecutionScope executionScope = new LeafExecutionScope();
        private final DriverContext driverContext;
        @Nullable
        private final PassSource passSource;
        @Nullable
        private final PassProfile passProfile;
        @Nullable
        private PassBatches passBatches;

        private BulkScorer bulkScorer;
        private int position;
        private int maxPosition;
        private Thread executingThread;

        LuceneScorer(
            DriverContext driverContext,
            @Nullable PassSource passSource,
            @Nullable PassProfile passProfile,
            ShardContext shardContext,
            Weight weight,
            List<Object> tags,
            LeafReaderContext leafReaderContext
        ) {
            this.driverContext = driverContext;
            this.passSource = passSource;
            this.passProfile = passProfile;
            this.shardContext = shardContext;
            this.weight = weight;
            this.tags = tags;
            this.leafReaderContext = leafReaderContext;
            this.bulkScorer = NOT_INITIALIZED_BULK_SCORER;
        }

        private void reinitialize() {
            this.executingThread = Thread.currentThread();
            // the previous bulk scorer, if any, is dropped here
            executionScope.release();
            Releasables.close(passBatches);
            passBatches = null;
            try {
                if (passSource == null) {
                    this.bulkScorer = executionScope.capture(() -> weight.bulkScorer(leafReaderContext));
                } else {
                    passBatches = executionScope.capture(this::newPassBatches);
                    this.bulkScorer = NOT_INITIALIZED_BULK_SCORER;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private PassBatches newPassBatches() throws IOException {
            PassBatches batches = new PassBatches(
                weight,
                passSource.builder().build(driverContext, shardContext.index()),
                passSource.windowSize(),
                passProfile
            );
            try {
                batches.prepare(leafReaderContext);
                return batches;
            } catch (IOException | RuntimeException e) {
                Releasables.closeWhileHandlingException(batches);
                throw e;
            }
        }

        /**
         * Releases the execution memory that building the bulk scorer charged to the request circuit breaker, and the pass that
         * reads the native scorers.
         */
        void releaseExecutionMemory() {
            executionScope.release();
            Releasables.close(passBatches);
            passBatches = null;
        }

        @Nullable
        PassBatches passBatches() {
            return passBatches;
        }

        void scorePassRange(Bits acceptDocs, int numDocs, @Nullable DocIdSetIterator competitive, PassBatches.Sink sink)
            throws IOException {
            assert isDone() == false : "scorer is exhausted";
            numDocs = Math.min(maxPosition - position, numDocs);
            assert numDocs > 0 : "scorer was exhausted";
            position = passBatches.run(
                leafReaderContext,
                acceptDocs,
                position,
                Math.min(maxPosition, position + numDocs),
                competitive,
                sink
            );
        }

        void scoreNextRange(LeafCollector collector, Bits acceptDocs, int numDocs) throws IOException {
            assert isDone() == false : "scorer is exhausted";
            // avoid overflow and limit the range
            numDocs = Math.min(maxPosition - position, numDocs);
            assert numDocs > 0 : "scorer was exhausted";
            position = bulkScorer.score(collector, acceptDocs, position, Math.min(maxPosition, position + numDocs));
        }

        LeafReaderContext leafReaderContext() {
            return leafReaderContext;
        }

        boolean isDone() {
            return bulkScorer == null || position >= maxPosition;
        }

        /**
         * Returns {@code true} when this scorer's current slice spans the entire leaf
         * (i.e., {@code [0, maxDoc)}). Sub-segment slices produced by
         * {@link LuceneSliceQueue.PartitioningStrategy#DOC} return {@code false}.
         *
         * <p>Used by callers that have leaf-wide shortcuts (e.g.
         * {@link org.apache.lucene.search.Weight#count}) which must be suppressed when
         * the driver only owns a sub-range — otherwise sibling DOC-partitioned drivers
         * on the same leaf would each apply the same leaf-total and over-count.
         */
        boolean coversFullLeaf() {
            return coversFullLeaf(position, maxPosition, leafReaderContext.reader().maxDoc());
        }

        /**
         * Package-visible for testing. {@code maxPosition} may be {@link Integer#MAX_VALUE} for
         * whole-leaf partitions (Lucene's
         * {@code IndexSearcher.LeafReaderContextPartition.createForEntireSegment} uses that as the
         * open-ended upper bound), so the comparison uses {@code >=} rather than {@code ==}.
         */
        static boolean coversFullLeaf(int position, int maxPosition, int leafMaxDoc) {
            return position == 0 && maxPosition >= leafMaxDoc;
        }

        void markAsDone() {
            position = DocIdSetIterator.NO_MORE_DOCS;
        }

        /**
         * Skips the documents up to {@code docId}
         */
        void skipTo(int docId) {
            position = Math.max(position, docId);
        }

        ShardContext shardContext() {
            return shardContext;
        }

        Weight weight() {
            return weight;
        }

        int position() {
            return position;
        }

        /**
         * Tags to add to the data returned by this query.
         */
        List<Object> tags() {
            return tags;
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(this.getClass().getSimpleName()).append("[");
        sb.append("shards = ")
            .append(sliceQueue.partitioningStrategies().keySet().stream().sorted().collect(Collectors.joining(",", "[", "]")));
        sb.append(", maxPageSize = ").append(maxPageSize);
        describe(sb);
        sb.append("]");
        return sb.toString();
    }

    protected abstract void describe(StringBuilder sb);

    @Nullable
    protected MinCompetitiveQuery.Status minCompetitiveStatus() {
        return null;
    }

    @Override
    public Operator.Status status() {
        return new Status(this);
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "lucene_source",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(
            Status.class,
            (builder, status, params) -> status.writeProfile(builder, params)
        )
            .required("processed_slices", ProfileSchema.integer())
            .required("processed_queries", ProfileSchema.array(ProfileSchema.string()))
            .required("processed_shards", ProfileSchema.array(ProfileSchema.string()))
            .required("process_nanos", ProfileSchema.integer())
            .optional("process_time", ProfileSchema.string())
            .required("slice_index", ProfileSchema.integer())
            .required("total_slices", ProfileSchema.integer())
            .required("pages_emitted", ProfileSchema.integer())
            .required("slice_min", ProfileSchema.integer())
            .required("slice_max", ProfileSchema.integer())
            .required("current", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .required("bytes_read", ProfileSchema.integer())
            .required("partitioning_strategies", ProfileSchema.dynamicObject(ProfileSchema.string()))
            .optional("min_competitive", MinCompetitiveQuery.Status.PROFILE_SCHEMA.schema())
            .optional("source_pass", PassProfile.Status.PROFILE_SCHEMA.schema())
            .build();

        private static final TransportVersion ESQL_REPORT_SHARD_PARTITIONING = TransportVersion.fromName("esql_report_shard_partitioning");
        private static final TransportVersion ESQL_LUCENE_OPERATOR_BYTES_READ = TransportVersion.fromName(
            "esql_lucene_operator_bytes_read"
        );
        private static final TransportVersion ESQL_LUCENE_OPERATOR_MIN_COMPETITIVE = TransportVersion.fromName(
            "esql_lucene_operator_min_competitive"
        );
        private static final TransportVersion ESQL_LUCENE_OPERATOR_SOURCE_PASS = TransportVersion.fromName(
            "esql_lucene_operator_source_pass"
        );

        private final int processedSlices;
        private final List<String> processedQueries;
        private final List<String> processedShards;
        private final long processNanos;
        private final int totalSlices;
        private final int pagesEmitted;
        private final int sliceIndex;
        private final int sliceMin;
        private final int sliceMax;
        private final int current;
        private final long rowsEmitted;
        private final long bytesRead;
        private final Map<String, LuceneSliceQueue.PartitioningStrategy> partitioningStrategies;
        @Nullable
        private final MinCompetitiveQuery.Status minCompetitive;
        @Nullable
        private final PassProfile.Status sourcePass;

        public static final int QUERY_STRING_TRUNCATION = 500;

        private static String queryString(Query query) {
            String queryString = query.toString();
            if (queryString.length() > QUERY_STRING_TRUNCATION) {
                return queryString.substring(0, QUERY_STRING_TRUNCATION)
                    + "...("
                    + (queryString.length() - QUERY_STRING_TRUNCATION)
                    + " more characters["
                    + queryString.hashCode()
                    + "])";
            }
            return queryString;
        }

        protected Status(LuceneOperator operator) {
            processedSlices = operator.processedSlices;
            processedQueries = List.copyOf(operator.processedQueries);
            processNanos = operator.processingNanos;
            processedShards = List.copyOf(operator.processedShards);
            sliceIndex = operator.sliceIndex;
            totalSlices = operator.sliceQueue.totalSlices();
            LuceneSlice slice = operator.currentSlice;
            if (slice != null && sliceIndex < slice.numLeaves()) {
                PartialLeafReaderContext leaf = slice.getLeaf(sliceIndex);
                sliceMin = leaf.minDoc();
                sliceMax = leaf.maxDoc();
            } else {
                sliceMin = 0;
                sliceMax = 0;
            }
            LuceneScorer scorer = operator.currentScorer;
            if (scorer == null) {
                current = 0;
            } else {
                current = scorer.position;
            }
            pagesEmitted = operator.pagesEmitted;
            rowsEmitted = operator.rowsEmitted;
            bytesRead = operator.totalBytesRead;
            partitioningStrategies = operator.sliceQueue.partitioningStrategies();
            minCompetitive = operator.minCompetitiveStatus();
            sourcePass = operator.passProfile == null ? null : operator.passProfile.status();
        }

        Status(
            int processedSlices,
            List<String> processedQueries,
            List<String> processedShards,
            long processNanos,
            int sliceIndex,
            int totalSlices,
            int pagesEmitted,
            int sliceMin,
            int sliceMax,
            int current,
            long rowsEmitted,
            long bytesRead,
            Map<String, LuceneSliceQueue.PartitioningStrategy> partitioningStrategies,
            @Nullable MinCompetitiveQuery.Status minCompetitive,
            @Nullable PassProfile.Status sourcePass
        ) {
            this.processedSlices = processedSlices;
            this.processedQueries = processedQueries;
            this.processedShards = processedShards;
            this.processNanos = processNanos;
            this.sliceIndex = sliceIndex;
            this.totalSlices = totalSlices;
            this.pagesEmitted = pagesEmitted;
            this.sliceMin = sliceMin;
            this.sliceMax = sliceMax;
            this.current = current;
            this.rowsEmitted = rowsEmitted;
            this.bytesRead = bytesRead;
            this.partitioningStrategies = partitioningStrategies;
            this.minCompetitive = minCompetitive;
            this.sourcePass = sourcePass;
        }

        Status(StreamInput in) throws IOException {
            processedSlices = in.readVInt();
            processedQueries = in.readCollectionAsImmutableList(StreamInput::readString);
            processedShards = in.readCollectionAsImmutableList(StreamInput::readString);
            processNanos = in.readVLong();
            sliceIndex = in.readVInt();
            totalSlices = in.readVInt();
            pagesEmitted = in.readVInt();
            sliceMin = in.readVInt();
            sliceMax = in.readVInt();
            current = in.readVInt();
            rowsEmitted = in.readVLong();
            bytesRead = serializeBytesRead(in.getTransportVersion()) ? in.readVLong() : 0;
            partitioningStrategies = serializeShardPartitioning(in.getTransportVersion())
                ? in.readMap(LuceneSliceQueue.PartitioningStrategy::readFrom)
                : Map.of();
            minCompetitive = serializeMinCompetitive(in.getTransportVersion())
                ? in.readOptionalWriteable(MinCompetitiveQuery.Status::readFrom)
                : null;
            sourcePass = serializeSourcePass(in.getTransportVersion()) ? in.readOptionalWriteable(PassProfile.Status::readFrom) : null;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(processedSlices);
            out.writeCollection(processedQueries, StreamOutput::writeString);
            out.writeCollection(processedShards, StreamOutput::writeString);
            out.writeVLong(processNanos);
            out.writeVInt(sliceIndex);
            out.writeVInt(totalSlices);
            out.writeVInt(pagesEmitted);
            out.writeVInt(sliceMin);
            out.writeVInt(sliceMax);
            out.writeVInt(current);
            out.writeVLong(rowsEmitted);
            if (serializeBytesRead(out.getTransportVersion())) {
                out.writeVLong(bytesRead);
            }
            if (serializeShardPartitioning(out.getTransportVersion())) {
                out.writeMap(partitioningStrategies, StreamOutput::writeString, StreamOutput::writeWriteable);
            }
            if (serializeMinCompetitive(out.getTransportVersion())) {
                out.writeOptionalWriteable(minCompetitive);
            }
            if (serializeSourcePass(out.getTransportVersion())) {
                out.writeOptionalWriteable(sourcePass);
            }
        }

        private static boolean serializeMinCompetitive(TransportVersion version) {
            return version.supports(ESQL_LUCENE_OPERATOR_MIN_COMPETITIVE);
        }

        private static boolean serializeSourcePass(TransportVersion version) {
            return version.supports(ESQL_LUCENE_OPERATOR_SOURCE_PASS);
        }

        private static boolean serializeShardPartitioning(TransportVersion version) {
            return version.supports(ESQL_REPORT_SHARD_PARTITIONING);
        }

        private static boolean serializeBytesRead(TransportVersion version) {
            return version.supports(ESQL_LUCENE_OPERATOR_BYTES_READ);
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        public int processedSlices() {
            return processedSlices;
        }

        public List<String> processedQueries() {
            return processedQueries;
        }

        public List<String> processedShards() {
            return processedShards;
        }

        public long processNanos() {
            return processNanos;
        }

        public int sliceIndex() {
            return sliceIndex;
        }

        public int totalSlices() {
            return totalSlices;
        }

        public int pagesEmitted() {
            return pagesEmitted;
        }

        public int sliceMin() {
            return sliceMin;
        }

        public int sliceMax() {
            return sliceMax;
        }

        public int current() {
            return current;
        }

        @Override
        public long rowsEmitted() {
            return rowsEmitted;
        }

        @Override
        public long bytesRead() {
            return bytesRead;
        }

        public Map<String, LuceneSliceQueue.PartitioningStrategy> partitioningStrategies() {
            return partitioningStrategies;
        }

        @Nullable
        public MinCompetitiveQuery.Status minCompetitive() {
            return minCompetitive;
        }

        /** What the source pass of the operator did, or {@code null} when it runs none. */
        @Nullable
        public PassProfile.Status sourcePass() {
            return sourcePass;
        }

        @Override
        public long documentsFound() {
            return rowsEmitted;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        private XContentBuilder writeProfile(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            toXContentFields(builder, params);
            return builder.endObject();
        }

        protected void toXContentFields(XContentBuilder builder, Params params) throws IOException {
            builder.field("processed_slices", processedSlices);
            builder.field("processed_queries", processedQueries);
            builder.field("processed_shards", processedShards);
            builder.field("process_nanos", processNanos);
            if (builder.humanReadable()) {
                builder.field("process_time", TimeValue.timeValueNanos(processNanos));
            }
            builder.field("slice_index", sliceIndex);
            builder.field("total_slices", totalSlices);
            builder.field("pages_emitted", pagesEmitted);
            builder.field("slice_min", sliceMin);
            builder.field("slice_max", sliceMax);
            builder.field("current", current);
            builder.field("rows_emitted", rowsEmitted);
            builder.field("bytes_read", bytesRead);
            builder.field("partitioning_strategies", new TreeMap<>(this.partitioningStrategies));
            if (minCompetitive != null) {
                builder.field("min_competitive", minCompetitive);
            }
            if (sourcePass != null) {
                builder.field("source_pass", sourcePass);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return processedSlices == status.processedSlices
                && processedQueries.equals(status.processedQueries)
                && processedShards.equals(status.processedShards)
                && processNanos == status.processNanos
                && sliceIndex == status.sliceIndex
                && totalSlices == status.totalSlices
                && pagesEmitted == status.pagesEmitted
                && sliceMin == status.sliceMin
                && sliceMax == status.sliceMax
                && current == status.current
                && rowsEmitted == status.rowsEmitted
                && bytesRead == status.bytesRead
                && partitioningStrategies.equals(status.partitioningStrategies)
                && Objects.equals(minCompetitive, status.minCompetitive)
                && Objects.equals(sourcePass, status.sourcePass);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                processedSlices,
                sliceIndex,
                totalSlices,
                pagesEmitted,
                sliceMin,
                sliceMax,
                current,
                rowsEmitted,
                bytesRead,
                partitioningStrategies,
                minCompetitive,
                sourcePass
            );
        }

        @Override
        public String toString() {
            return Strings.toString(this);
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }
    }
}
