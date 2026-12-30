/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.internal;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.util.Bits;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.lucene.search.BitsIterator;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.search.dfs.AggregatedDfs;
import org.elasticsearch.search.profile.Timer;
import org.elasticsearch.search.profile.query.ProfileWeight;
import org.elasticsearch.search.profile.query.QueryProfileBreakdown;
import org.elasticsearch.search.profile.query.QueryProfiler;
import org.elasticsearch.search.profile.query.QueryTimingType;
import org.elasticsearch.search.scheduling.QueryLoad;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

/**
 * Context-aware extension of {@link IndexSearcher}.
 */
public class ContextIndexSearcher extends IndexSearcher implements Releasable {
    private static final MatchNoDocsQuery REWRITE_TIMEOUT = new MatchNoDocsQuery("rewrite timed out");

    /**
     * The interval at which we check for search cancellation when we cannot use
     * a {@link CancellableBulkScorer}. See {@link #intersectScorerAndBitSet}.
     */
    private static final int CHECK_CANCELLED_SCORER_INTERVAL = 1 << 11;

    // make sure each slice has at least 10% of the documents as a way to limit memory usage and
    // to keep the error margin of terms aggregation low
    static final double MINIMUM_DOCS_PERCENT_PER_SLICE = 0.1;

    private AggregatedDfs aggregatedDfs;
    private QueryProfiler profiler;

    /** Shared with the searchers derived by {@link #withQueryCache}; only the searcher that created it sets the breaker and closes it. */
    private final ExecutionAccounting executionAccounting;
    private final boolean ownsExecutionAccounting;

    private final MutableQueryTimeout cancellable;
    @Nullable
    private ShardSearchStats shardSearchStats;
    private boolean windowed;

    private final boolean hasExecutor;
    private final int maximumNumberOfSlices;
    // don't create slices with less than this number of docs
    private final int minimumDocsPerSlice;

    private volatile boolean timeExceeded = false;

    /** constructor for non-concurrent search */
    @SuppressWarnings("this-escape")
    public ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        boolean wrapWithExitableDirectoryReader
    ) throws IOException {
        this(reader, similarity, queryCache, queryCachingPolicy, new MutableQueryTimeout(), wrapWithExitableDirectoryReader, null, -1, -1);
    }

    /** constructor for concurrent search */
    @SuppressWarnings("this-escape")
    public ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        boolean wrapWithExitableDirectoryReader,
        Executor executor,
        int maximumNumberOfSlices,
        int minimumDocsPerSlice
    ) throws IOException {
        this(
            reader,
            similarity,
            queryCache,
            queryCachingPolicy,
            new MutableQueryTimeout(),
            wrapWithExitableDirectoryReader,
            executor,
            maximumNumberOfSlices,
            minimumDocsPerSlice
        );
    }

    ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        MutableQueryTimeout cancellable,
        boolean wrapWithExitableDirectoryReader,
        Executor executor,
        int maximumNumberOfSlices,
        int minimumDocsPerSlice
    ) throws IOException {
        this(
            reader,
            similarity,
            queryCache,
            queryCachingPolicy,
            cancellable,
            wrapWithExitableDirectoryReader,
            executor,
            maximumNumberOfSlices,
            minimumDocsPerSlice,
            null
        );
    }

    @SuppressWarnings("this-escape")
    private ContextIndexSearcher(
        IndexReader reader,
        Similarity similarity,
        QueryCache queryCache,
        QueryCachingPolicy queryCachingPolicy,
        MutableQueryTimeout cancellable,
        boolean wrapWithExitableDirectoryReader,
        Executor executor,
        int maximumNumberOfSlices,
        int minimumDocsPerSlice,
        @Nullable ExecutionAccounting sharedExecutionAccounting
    ) throws IOException {
        super(wrapWithExitableDirectoryReader ? new ExitableDirectoryReader((DirectoryReader) reader, cancellable) : reader, executor);
        this.hasExecutor = executor != null;
        setSimilarity(similarity);
        setQueryCache(queryCache);
        setQueryCachingPolicy(queryCachingPolicy);
        this.cancellable = cancellable;
        this.minimumDocsPerSlice = minimumDocsPerSlice;
        this.maximumNumberOfSlices = maximumNumberOfSlices;
        this.ownsExecutionAccounting = sharedExecutionAccounting == null;
        this.executionAccounting = ownsExecutionAccounting ? new ExecutionAccounting(getLeafContexts().size()) : sharedExecutionAccounting;
    }

    /**
     * Whether an executor was provided at construction time or not. This indicates whether operations that support concurrency
     * may be executed concurrently. It is not straightforward to deduct this from {@link #getTaskExecutor()} because {@link IndexSearcher}
     * creates a {@link org.apache.lucene.search.TaskExecutor} anyways.
     */
    public boolean hasExecutor() {
        return hasExecutor;
    }

    @Override
    protected LeafSlice[] slices(List<LeafReaderContext> leaves) {
        // we offload to the executor unconditionally, including requests that don't support concurrency
        LeafSlice[] leafSlices = computeSlices(getLeafContexts(), maximumNumberOfSlices, minimumDocsPerSlice);
        assert leafSlices.length <= maximumNumberOfSlices : "more slices created than the maximum allowed";
        return leafSlices;
    }

    public void setProfiler(QueryProfiler profiler) {
        this.profiler = profiler;
    }

    public void setCircuitBreaker(@Nullable CircuitBreaker circuitBreaker) {
        if (ownsExecutionAccounting == false) {
            throw new IllegalStateException("a searcher derived with withQueryCache uses the circuit breaker of the searcher it came from");
        }
        executionAccounting.setBreaker(circuitBreaker);
    }

    /**
     * The request circuit breaker for {@code searcher}, or {@code null} when it is not a {@link ContextIndexSearcher} or has no breaker
     * configured (e.g. percolator or tests). Meant to be called from {@code Query#createWeight} to capture the breaker for later checks.
     */
    @Nullable
    public static CircuitBreaker circuitBreakerOrNull(IndexSearcher searcher) {
        return searcher instanceof ContextIndexSearcher cis ? cis.executionAccounting.breaker() : null;
    }

    /**
     * Charges the request circuit breaker of {@code searcher} for the execution memory a weight's scorers allocate on a leaf, released
     * when the leaf is done (see {@link #chargeLeaf}). Charges nothing when {@code searcher} is not a {@link ContextIndexSearcher} or
     * has no breaker configured. Meant to be called from {@code Query#createWeight} by a query that learns what it allocates only while
     * scoring. Every wrapper passes the searcher on to its child's {@code createWeight}, so this reaches the query however it is
     * wrapped, which the charges this searcher applies itself do not.
     */
    public static LeafCharger getLeafCharger(IndexSearcher searcher) {
        if (searcher instanceof ContextIndexSearcher cis && cis.executionAccounting.breaker() != null) {
            // Created before any leaf is entered, so that each leaf is released when it is done rather than on close.
            cis.executionAccounting.ensureCreated();
            return cis::chargeLeaf;
        }
        return LeafCharger.NONE;
    }

    /** Charges execution memory to a leaf; see {@link #getLeafCharger}. */
    @FunctionalInterface
    public interface LeafCharger {
        LeafCharger NONE = (ctx, bytes, label) -> {};

        /** Reserves {@code bytes} more for {@code ctx} under {@code label}. May trip the breaker, in which case nothing is reserved. */
        void charge(LeafReaderContext ctx, long bytes, String label);

        /** Reserves {@code source.bytesToCharge()} more for {@code ctx} under {@code label}. */
        default void charge(LeafReaderContext ctx, BytesChargeable source, String label) {
            charge(ctx, source.bytesToCharge(), label);
        }
    }

    /**
     * Returns a searcher over the same reader that uses {@code queryCache} and shares this searcher's request circuit breaker and
     * execution accounting. The execution memory its weights charge is released when this searcher is closed.
     */
    public ContextIndexSearcher withQueryCache(QueryCache queryCache) throws IOException {
        return new ContextIndexSearcher(
            getIndexReader(),
            getSimilarity(),
            queryCache,
            getQueryCachingPolicy(),
            new MutableQueryTimeout(),
            false,
            null,
            -1,
            -1,
            executionAccounting
        );
    }

    /**
     * Add a {@link Runnable} that will be run on a regular basis while accessing documents in the
     * DirectoryReader but also while collecting them and check for query cancellation or timeout.
     */
    public void addQueryCancellation(Runnable action) {
        this.cancellable.add(action);
    }

    /**
     * Runs all registered cancellation/timeout checks; throws when one fires (e.g.
     * {@link TimeExceededException}, {@link org.elasticsearch.tasks.TaskCancelledException}).
     * No-op if none registered.
     */
    public void checkCancelled() {
        this.cancellable.checkCancelled();
    }

    /**
     * Remove a {@link Runnable} that checks for query cancellation or timeout
     * which is called while accessing documents in the DirectoryReader but also while collecting them.
     */
    public void removeQueryCancellation(Runnable action) {
        this.cancellable.remove(action);
    }

    @Override
    public void close() {
        // clear the list of cancellables when closing the owning search context, since the ExitableDirectoryReader might be cached (for
        // instance in fielddata cache).
        // A cancellable can contain an indirect reference to the search context, which potentially retains a significant amount
        // of memory.
        this.cancellable.clear();

        if (ownsExecutionAccounting) {
            executionAccounting.close();
        }
    }

    // clear all registered cancellation callbacks to prevent them from leaking into other phases
    public void clearQueryCancellations() {
        this.cancellable.clear();
    }

    public boolean hasCancellations() {
        return this.cancellable.isEnabled();
    }

    public void setAggregatedDfs(AggregatedDfs aggregatedDfs) {
        this.aggregatedDfs = aggregatedDfs;
    }

    @Override
    public Query rewrite(Query original) throws IOException {
        Timer rewriteTimer = null;
        if (profiler != null) {
            rewriteTimer = profiler.startRewriteTime();
        }

        /**
         * We override rewrite because this is where the superclass checks the max clause count.
         * Overriding allows us to customize this limit and take full control by using our own
         * visitor to ensure the query does not exceed our allowed limits.
         */
        try {
            Query query = original;
            for (Query rewrittenQuery = query.rewrite(this); rewrittenQuery != query; rewrittenQuery = query.rewrite(this)) {
                query = rewrittenQuery;
            }
            verifyQueryLimit(query);
            return query;
        } catch (TimeExceededException e) {
            timeExceeded = true;
            return REWRITE_TIMEOUT;
        } catch (TooManyClauses e) {
            throw new IllegalArgumentException("Query rewrite failed: too many clauses", e);
        } finally {
            if (profiler != null) {
                profiler.stopAndAddRewriteTime(rewriteTimer);
            }
        }
    }

    @Override
    public Weight createWeight(Query query, ScoreMode scoreMode, float boost) throws IOException {
        if (profiler != null) {
            // createWeight() is called for each query in the tree, so we tell the queryProfiler
            // each invocation so that it can build an internal representation of the query
            // tree
            QueryProfileBreakdown profile = profiler.getQueryBreakdown(query);
            Timer timer = profile.getNewTimer(QueryTimingType.CREATE_WEIGHT);
            timer.start();
            final Weight innerWeight;
            try {
                innerWeight = query.createWeight(this, scoreMode, boost);
            } finally {
                timer.stop();
                profiler.pollLastElement();
            }
            return chargingExecutionMemory(query, new ProfileWeight(query, innerWeight, profile));
        }
        // The charging weight sits below the query cache, so a leaf served from the cache is not charged.
        final Weight weight = chargingExecutionMemory(query, query.createWeight(this, scoreMode, boost));
        final QueryCache queryCache = getQueryCache();
        if (scoreMode.needsScores() == false && queryCache != null) {
            return queryCache.doCache(chargingCachePopulation(weight), getQueryCachingPolicy());
        }
        return weight;
    }

    /**
     * Wraps {@code weight} so that the query cache, when it decides to build an entry for a leaf, reserves the entry's heap on
     * the request circuit breaker and leaves the leaf uncached if the breaker refuses. See {@link QueryCacheBreakerWeight}.
     */
    private Weight chargingCachePopulation(Weight weight) {
        if (executionAccounting.breaker() == null) {
            return weight;
        }
        executionAccounting.ensureCreated();
        return new QueryCacheBreakerWeight(this, weight);
    }

    /** Wraps {@code weight} so that the memory {@code query} allocates to score a leaf is charged to the request circuit breaker. */
    private Weight chargingExecutionMemory(Query query, Weight weight) {
        if (executionAccounting.breaker() == null) {
            return weight;
        }
        final ExecutionCharge charge = ExecutionCharge.forQuery(query);
        if (charge == null) {
            return weight;
        }
        executionAccounting.ensureCreated();
        return new ExecutionBreakerWeight(this, weight, charge);
    }

    /**
     * Reserves {@code bytes} of execution memory on the request circuit breaker under {@code label}, attributed to
     * {@code ctx}'s leaf (or to the {@link LeafExecutionScope} bound to the calling thread, if any). The memory is
     * released when {@link #searchLeaf} finishes collecting the leaf, when the owning scope is dropped, or at the
     * latest when this searcher closes. May trip the breaker; in that case nothing is recorded. No-op when no
     * circuit breaker is configured (see {@link #setCircuitBreaker}), so callers that need accounting without one
     * must use their own fallback.
     */
    public void chargeLeaf(LeafReaderContext ctx, long bytes, String label) {
        executionAccounting.charge(ctx, bytes, label);
    }

    /**
     * Like {@link #chargeLeaf}, for a caller that learns later how much of the reservation it keeps.
     *
     * @return settles the reservation once the caller knows what it keeps: given the bytes actually retained, releases what was
     *         charged beyond them. Never raises the charge. Call at most once. {@code null} when nothing was charged.
     */
    @Nullable
    LongConsumer reserveLeaf(LeafReaderContext ctx, long bytes, String label) {
        return executionAccounting.reserve(ctx, bytes, label);
    }

    /** Test-only */
    boolean hasLeafExecutionAccounting() {
        return executionAccounting.hasLeafAccounting();
    }

    /**
     * Each computed slice contains at least 10% of the total data in the leaves with a
     * minimum given by the <code>minDocsPerSlice</code> parameter and the final number
     * of {@link LeafSlice} will be equal or lower than the max number of slices.
     */
    public static LeafSlice[] computeSlices(List<LeafReaderContext> leaves, int maxSliceNum, int minDocsPerSlice) {
        if (maxSliceNum < 1) {
            throw new IllegalArgumentException("maxSliceNum must be >= 1 (got " + maxSliceNum + ")");
        }
        if (maxSliceNum == 1) {
            return new LeafSlice[] {
                new LeafSlice(
                    new ArrayList<>(
                        leaves.stream()
                            .map(LeafReaderContextPartition::createForEntireSegment)
                            .collect(Collectors.toCollection(ArrayList::new))
                    )
                ) };
        }
        // total number of documents to be searched
        final int numDocs = leaves.stream().mapToInt(l -> l.reader().maxDoc()).sum();
        // percentage of documents per slice, minimum 10%
        final double percentageDocsPerThread = Math.max(MINIMUM_DOCS_PERCENT_PER_SLICE, 1.0 / maxSliceNum);
        // compute slices
        return computeSlices(leaves, Math.max(minDocsPerSlice, (int) (percentageDocsPerThread * numDocs)));
    }

    private static LeafSlice[] computeSlices(List<LeafReaderContext> leaves, int minDocsPerSlice) {
        // Make a copy so we can sort:
        List<LeafReaderContext> sortedLeaves = new ArrayList<>(leaves);
        // Sort by maxDoc, descending:
        sortedLeaves.sort((c1, c2) -> Integer.compare(c2.reader().maxDoc(), c1.reader().maxDoc()));
        // we add the groups on a priority queue, so we can add orphan leafs to the smallest group
        final PriorityQueue<List<LeafReaderContext>> queue = new PriorityQueue<>(
            (c1, c2) -> Integer.compare(sumMaxDocValues(c1), sumMaxDocValues(c2))
        );
        long docSum = 0;
        List<LeafReaderContext> group = new ArrayList<>();
        for (LeafReaderContext ctx : sortedLeaves) {
            group.add(ctx);
            docSum += ctx.reader().maxDoc();
            if (docSum > minDocsPerSlice) {
                queue.add(group);
                group = new ArrayList<>();
                docSum = 0;
            }
        }

        if (group.size() > 0) {
            if (queue.size() == 0) {
                queue.add(group);
            } else {
                for (LeafReaderContext context : group) {
                    final List<LeafReaderContext> head = queue.poll();
                    head.add(context);
                    queue.add(head);
                }
            }
        }

        final LeafSlice[] slices = new LeafSlice[queue.size()];
        int upto = 0;
        for (List<LeafReaderContext> currentLeaf : queue) {
            // LeafSlice ctor reorders leaves so that leaves within a slice preserve the order they had within the IndexReader.
            // This is important given how Elasticsearch sorts leaves by descending @timestamp to get better query performance.
            slices[upto++] = new LeafSlice(
                currentLeaf.stream()
                    .map(LeafReaderContextPartition::createForEntireSegment)
                    .collect(Collectors.toCollection(ArrayList::new))
            );
        }

        return slices;
    }

    private static int sumMaxDocValues(List<LeafReaderContext> l) {
        int sum = 0;
        for (LeafReaderContext lr : l) {
            sum += lr.reader().maxDoc();
        }
        return sum;
    }

    /**
     * Not supported.
     *
     * @deprecated Use {@link #search(Query, CollectorManager)} instead.
     */
    @Deprecated
    @Override
    public final void search(Query query, Collector collector) {
        throw new UnsupportedOperationException("use search(Query, CollectorManager) instead");
    }

    @Override
    public <C extends Collector, T> T search(Query query, CollectorManager<C, T> collectorManager) throws IOException {
        final C firstCollector = collectorManager.newCollector();
        // Take advantage of the few extra rewrite rules of ConstantScoreQuery when score are not needed.
        query = firstCollector.scoreMode().needsScores() ? rewrite(query) : rewrite(new ConstantScoreQuery(query));
        final Weight weight;
        try {
            weight = createWeight(query, firstCollector.scoreMode(), 1);
        } catch (@SuppressWarnings("unused") TimeExceededException e) {
            timeExceeded = true;
            doAggregationPostCollection(firstCollector);
            return collectorManager.reduce(Collections.singletonList(firstCollector));
        }
        return search(weight, collectorManager, firstCollector);
    }

    /**
     * Same implementation as the default one in Lucene, with an additional call to postCollection in cased there are no segments.
     * The rest is a plain copy from Lucene.
     */
    private <C extends Collector, T> T search(Weight weight, CollectorManager<C, T> collectorManager, C firstCollector) throws IOException {
        LeafSlice[] leafSlices = getSlices();
        if (leafSlices.length == 0) {
            assert leafContexts.isEmpty();
            doAggregationPostCollection(firstCollector);
            return collectorManager.reduce(Collections.singletonList(firstCollector));
        } else {
            final List<C> collectors = new ArrayList<>(leafSlices.length);
            collectors.add(firstCollector);
            final ScoreMode scoreMode = firstCollector.scoreMode();
            for (int i = 1; i < leafSlices.length; ++i) {
                final C collector = collectorManager.newCollector();
                collectors.add(collector);
                if (scoreMode != collector.scoreMode()) {
                    throw new IllegalStateException("CollectorManager does not always produce collectors with the same score mode");
                }
            }
            final List<Callable<C>> listTasks = new ArrayList<>(leafSlices.length);
            for (int i = 0; i < leafSlices.length; ++i) {
                final LeafReaderContextPartition[] leaves = leafSlices[i].partitions;
                final C collector = collectors.get(i);
                listTasks.add(() -> {
                    search(leaves, weight, collector);
                    return collector;
                });
            }
            List<C> collectedCollectors = getTaskExecutor().invokeAll(listTasks);
            return collectorManager.reduce(collectedCollectors);
        }
    }

    private static final ThreadLocal<Boolean> timeoutOverwrites = ThreadLocal.withInitial(() -> false);

    /**
     * Similar to the lucene implementation, with the following changes made:
     * 1) postCollection is performed after each segment is collected. This is needed for aggregations, performed by search threads
     * so it can be parallelized. Also, it needs to happen in the same thread where doc_values are read, as it consumes them and Lucene
     * does not allow consuming them from a different thread.
     * 2) handles the ES TimeExceededException
     */
    @Override
    public void search(LeafReaderContextPartition[] leaves, Weight weight, Collector collector) throws IOException {
        boolean success = false;
        try {
            searchTimedByWindow(leaves, weight, collector);
            success = true;
        } catch (@SuppressWarnings("unused") TimeExceededException e) {
            timeExceeded = true;
        } finally {
            // Only run post collection if we have timeout or if the search was successful
            // otherwise the state of the aggregation might be undefined and running post collection
            // might result in an exception
            if (success || timeExceeded) {
                try {
                    // Search phase has finished, no longer need to check for timeout
                    // otherwise the aggregation post-collection phase might get cancelled.
                    assert timeoutOverwrites.get() == false;
                    timeoutOverwrites.set(true);
                    doAggregationPostCollection(collector);
                } finally {
                    assert timeoutOverwrites.get();
                    timeoutOverwrites.set(false);
                }
            }
        }
    }

    private void doAggregationPostCollection(Collector collector) throws IOException {
        if (collector instanceof TwoPhaseCollector twoPhaseCollector) {
            twoPhaseCollector.doPostCollection();
        }
    }

    /**  If the search has timed out following Elasticsearch custom implementation */
    public boolean timeExceeded() {
        return timeExceeded;
    }

    public void throwTimeExceededException() {
        if (timeoutOverwrites.get() == false) {
            throw new TimeExceededException();
        }
    }

    /**
     * Exception thrown whenever a search timeout occurs. May be thrown by {@link ContextIndexSearcher} or {@link ExitableDirectoryReader}.
     */
    public static final class TimeExceededException extends RuntimeException {
        // This exception should never be re-thrown, but we fill in the stacktrace to be able to trace where it does not get properly caught

        /**
         * Created via {@link #throwTimeExceededException()}
         */
        private TimeExceededException() {}
    }

    /**
     * Sets the stats of the shard, which the time spent on the segments of each window is charged to, if the shard has windows.
     */
    public void setShardSearchStats(ShardSearchStats shardSearchStats) {
        this.shardSearchStats = shardSearchStats;
        this.windowed = shardSearchStats != null && shardSearchStats.windowCount() > 0;
    }

    /**
     * The run of consecutive segments in one window that the thread of a slice is reading, which is charged to the window when
     * the run ends.
     */
    private static final class WindowRun {
        private final ContextIndexSearcher searcher;
        private int window = -1;
        private long start;

        WindowRun(ContextIndexSearcher searcher) {
            this.searcher = searcher;
        }

        void enter(int window) {
            if (window != this.window) {
                end();
                this.window = window;
                start = TaskLoadAttribution.startPart();
            }
        }

        void end() {
            if (window >= 0) {
                // the window's time is charged to the pool's task, which charges the rest of the task as usual
                TaskLoadAttribution.Target target = searcher.shardSearchStats.windowTarget(window);
                QueryLoad.Charging running = QueryLoad.Charging.running();
                long now = System.nanoTime();
                TaskLoadAttribution.charge(running == null ? target : running.load().charging(target), now - start, now);
                window = -1;
            }
        }
    }

    private static final ThreadLocal<WindowRun> windowRun = new ThreadLocal<>();

    private void searchTimedByWindow(LeafReaderContextPartition[] leaves, Weight weight, Collector collector) throws IOException {
        if (windowed == false || TaskLoadAttribution.chargedByPool() == false) {
            super.search(leaves, weight, collector);
            return;
        }
        WindowRun outer = windowRun.get();
        WindowRun run = new WindowRun(this);
        windowRun.set(run);
        try {
            super.search(leaves, weight, collector);
        } finally {
            try {
                run.end();
            } finally {
                if (outer == null) {
                    windowRun.remove();
                } else {
                    windowRun.set(outer);
                }
            }
        }
    }

    @Override
    protected void searchLeaf(LeafReaderContext ctx, int minDocId, int maxDocId, Weight weight, Collector collector) throws IOException {
        cancellable.checkCancelled();
        if (windowed) {
            WindowRun run = windowRun.get();
            if (run != null && run.searcher == this) {
                run.enter(shardSearchStats.windowOf(ctx));
            }
        }
        searchLeafInternal(ctx, minDocId, maxDocId, weight, collector);
    }

    private void searchLeafInternal(LeafReaderContext ctx, int minDocId, int maxDocId, Weight weight, Collector collector)
        throws IOException {
        try (Releasable ignored = executionAccounting.enterLeaf(ctx)) {
            final LeafCollector leafCollector;
            try {
                leafCollector = collector.getLeafCollector(ctx);
            } catch (CollectionTerminatedException e) {
                // there is no doc of interest in this reader context
                // continue with the following leaf
                // We don't need to finish leaf collector as collection was terminated before it was created
                return;
            }
            Bits liveDocs = ctx.reader().getLiveDocs();
            int numDocs = ctx.reader().numDocs();
            // This threshold comes from the previous heuristic that checked whether the BitSet was a SparseFixedBitSet, which uses this
            // threshold at creation time. But a higher threshold would likely perform better?
            int threshold = ctx.reader().maxDoc() >> 7;
            if (numDocs >= threshold) {
                BulkScorer bulkScorer = weight.bulkScorer(ctx);
                if (bulkScorer != null) {
                    if (cancellable.isEnabled()) {
                        bulkScorer = new CancellableBulkScorer(bulkScorer, cancellable::checkCancelled);
                    }
                    try {
                        bulkScorer.score(leafCollector, liveDocs, minDocId, maxDocId);
                    } catch (CollectionTerminatedException e) {
                        // collection was terminated prematurely
                        // continue with the following leaf
                    }
                }
            } else {
                // if the role query result set is sparse then we should use the SparseFixedBitSet for advancing:
                Scorer scorer = weight.scorer(ctx);
                if (scorer != null) {
                    try {
                        intersectScorerAndBitSet(
                            scorer,
                            liveDocs,
                            leafCollector,
                            this.cancellable.isEnabled() ? cancellable::checkCancelled : () -> {}
                        );
                    } catch (CollectionTerminatedException e) {
                        // collection was terminated prematurely
                        // continue with the following leaf
                    }
                }
            }
            // Finish the leaf collection in preparation for the next.
            // This includes any collection that was terminated early via `CollectionTerminatedException`
            leafCollector.finish();
        }
    }

    static void intersectScorerAndBitSet(Scorer scorer, Bits acceptDocs, LeafCollector collector, Runnable checkCancelled)
        throws IOException {
        collector.setScorer(scorer);
        DocIdSetIterator iterator = ConjunctionUtils.intersectIterators(Arrays.asList(new BitsIterator(acceptDocs), scorer.iterator()));
        int seen = 0;
        checkCancelled.run();
        for (int docId = iterator.nextDoc(); docId < DocIdSetIterator.NO_MORE_DOCS; docId = iterator.nextDoc()) {
            if (++seen % CHECK_CANCELLED_SCORER_INTERVAL == 0) {
                checkCancelled.run();
            }
            collector.collect(docId);
        }
        checkCancelled.run();
    }

    @Override
    public TermStatistics termStatistics(Term term, int docFreq, long totalTermFreq) throws IOException {
        TermStatistics termStatistics = termStatisticsFromDfs(term);

        if (termStatistics == null) {
            // we don't have stats for this - dfs might be disabled pr this might be a must_not clauses etc.
            // that doesn't allow extract terms on the query
            return super.termStatistics(term, docFreq, totalTermFreq);
        }
        return termStatistics;
    }

    @Override
    public CollectionStatistics collectionStatistics(String field) throws IOException {
        if (aggregatedDfs == null) {
            // we are either executing the dfs phase or the search_type doesn't include the dfs phase.
            return super.collectionStatistics(field);
        }
        CollectionStatistics collectionStatistics = aggregatedDfs.fieldStatistics().get(field);
        if (collectionStatistics == null) {
            // we don't have stats for this - this might be a must_not clauses etc. that doesn't allow extract terms on the query
            return super.collectionStatistics(field);
        }
        return collectionStatistics;
    }

    public long docFreq(Term term, long docFreq) throws IOException {
        TermStatistics termStatistics = termStatisticsFromDfs(term);

        if (termStatistics == null) {
            return docFreq;
        }
        return termStatistics.docFreq();
    }

    public long totalTermFreq(Term term, long totalTermFreq) throws IOException {
        TermStatistics termStatistics = termStatisticsFromDfs(term);

        if (termStatistics == null) {
            return totalTermFreq;
        }
        return termStatistics.totalTermFreq();
    }

    private TermStatistics termStatisticsFromDfs(Term term) {
        if (aggregatedDfs == null) {
            // we are either executing the dfs phase or the search_type doesn't include the dfs phase.
            return null;
        }

        return aggregatedDfs.termStatistics().get(term);
    }

    public DirectoryReader getDirectoryReader() {
        final IndexReader reader = getIndexReader();
        assert reader instanceof DirectoryReader : "expected an instance of DirectoryReader, got " + reader.getClass();
        return (DirectoryReader) reader;
    }

    private static class MutableQueryTimeout implements ExitableDirectoryReader.QueryCancellation {
        private final List<Runnable> runnables = new ArrayList<>();

        private void add(Runnable action) {
            Objects.requireNonNull(action, "cancellation runnable should not be null");
            assert runnables.contains(action) == false : "Cancellation runnable already added";
            runnables.add(action);
        }

        private void remove(Runnable action) {
            runnables.remove(action);
        }

        @Override
        public void checkCancelled() {
            for (Runnable timeout : runnables) {
                timeout.run();
            }
        }

        @Override
        public boolean isEnabled() {
            return runnables.isEmpty() == false;
        }

        public void clear() {
            runnables.clear();
        }
    }

    /**
     * Verifies that the given query does not exceed the maximum allowed clause count.
     * Traverses the query upfront to estimate its total cost and fails fast by throwing
     * {@link TooManyNestedClauses} if the limit is exceeded.
     */
    private static void verifyQueryLimit(Query query) {
        final int maxClauseCount = getMaxClauseCount();
        query.visit(new MaxClauseCountQueryVisitor(maxClauseCount));
    }
}
