/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.SearchPhaseController.TopDocsStats;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.DelayableWriteable;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.rank.context.QueryPhaseRankCoordinatorContext;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.search.scheduling.QueryLoad;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.action.search.SearchPhaseController.getTopDocsSize;
import static org.elasticsearch.action.search.SearchPhaseController.mergeTopDocs;
import static org.elasticsearch.action.search.SearchPhaseController.setShardIndex;

/**
 * A {@link ArraySearchPhaseResults} implementation that incrementally reduces aggregation results
 * as shard results are consumed.
 * This implementation adds the memory that it used to save and reduce the results of shard aggregations
 * in the {@link CircuitBreaker#REQUEST} circuit breaker. Before any partial or final reduce, the memory
 * needed to reduce the aggregations is estimated and a {@link CircuitBreakingException} is thrown if it
 * exceeds the maximum memory allowed in this breaker.
 */
public class QueryPhaseResultConsumer extends ArraySearchPhaseResults<SearchPhaseResult> {
    private static final Logger logger = LogManager.getLogger(QueryPhaseResultConsumer.class);

    private final Executor executor;
    /** Where the time spent merging results is charged, or {@code null}. */
    private volatile QueryLoad.Charging mergeLoad;
    /** Where the time spent merging results is charged when {@link #mergeLoad} is not set, or {@code null}. */
    private volatile CoordinatorQueryLoad coordinatorLoad;
    /** Charges a merge of shard results to the indices of those results, when {@link #coordinatorLoad} is set. */
    private volatile TaskLoadAttribution.Target coordinatorMerge;
    /** The results merged from each index, counted while {@link #coordinatorLoad} is set. */
    private final Map<Index, LongAdder> resultsMerged = new ConcurrentHashMap<>();
    /** Whether results of shards, rather than partial results of data nodes, were consumed. */
    private volatile boolean shardResultsConsumed;
    /** The docs each shard matched, recorded as its result is merged and only while {@link #mergeLoad} is set. */
    private final Map<ShardId, Long> docsMatched = new ConcurrentHashMap<>();
    /** Whether a shard did not count the docs it matched, so that every shard counts as one result instead. */
    private volatile boolean docsMatchedUnknown;
    private final CircuitBreaker circuitBreaker;
    private final SearchProgressListener progressListener;
    private final AggregationReduceContext.Builder aggReduceContextBuilder;
    private final QueryPhaseRankCoordinatorContext queryPhaseRankCoordinatorContext;

    private final int topNSize;
    private final boolean hasTopDocs;
    private final boolean hasAggs;
    private final boolean performFinalReduce;
    /**
     * Pooled {@link SearchHits} created by top_hits during partial and final reductions. This list is shared with the
     * {@link SearchPhaseController.ReducedQueryPhase}, which drains it when it builds the search response (so ownership moves
     * to the response). Whatever is still in the list when this consumer is closed was never handed to a response, for example
     * because the search failed after the reduce, so {@link #doClose()} releases it. All access after the reduce must
     * synchronize on the list itself.
     */
    private final List<SearchHits> topHitsToRelease;

    private final Consumer<Exception> onPartialMergeFailure;

    private final int batchReduceSize;
    private List<QuerySearchResult> buffer = new ArrayList<>();
    private List<SearchShard> emptyResults = new ArrayList<>();
    // the memory that is accounted in the circuit breaker for this consumer
    private volatile long circuitBreakerBytes;
    // the memory that is currently used in the buffer
    private volatile long aggsCurrentBufferSize;
    private volatile long maxAggsCurrentBufferSize = 0;

    private final ArrayDeque<MergeTask> queue = new ArrayDeque<>();
    private final AtomicReference<MergeTask> runningTask = new AtomicReference<>();
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    final TopDocsStats topDocsStats;
    private volatile MergeResult mergeResult;
    private volatile boolean hasPartialReduce;
    // Note: at this time, numReducePhases does not count reductions that occur on the data node as part of batched query execution.
    private volatile int numReducePhases;

    /**
     * Creates a {@link QueryPhaseResultConsumer} that incrementally reduces aggregation results as shard results are consumed.
     */
    public QueryPhaseResultConsumer(
        SearchRequest request,
        Executor executor,
        CircuitBreaker circuitBreaker,
        SearchPhaseController controller,
        Supplier<Boolean> isCanceled,
        SearchProgressListener progressListener,
        int expectedResultSize,
        Consumer<Exception> onPartialMergeFailure
    ) {
        super(expectedResultSize);
        this.executor = executor;
        this.circuitBreaker = circuitBreaker;
        this.progressListener = progressListener;
        this.topNSize = getTopDocsSize(request);
        this.performFinalReduce = request.isFinalReduce();
        this.onPartialMergeFailure = onPartialMergeFailure;

        SearchSourceBuilder source = request.source();
        int size = source == null || source.size() == -1 ? SearchService.DEFAULT_SIZE : source.size();
        int from = source == null || source.from() == -1 ? SearchService.DEFAULT_FROM : source.from();
        this.queryPhaseRankCoordinatorContext = source == null || source.rankBuilder() == null
            ? null
            : source.rankBuilder().buildQueryPhaseCoordinatorContext(size, from);
        this.hasTopDocs = (source == null || size != 0) && queryPhaseRankCoordinatorContext == null;
        this.hasAggs = source != null && source.aggregations() != null;
        this.topHitsToRelease = hasAggs ? new ArrayList<>() : null;
        this.aggReduceContextBuilder = hasAggs ? controller.getReduceContext(isCanceled, source.aggregations()) : null;
        batchReduceSize = (hasAggs || hasTopDocs) ? Math.min(request.getBatchedReduceSize(), expectedResultSize) : expectedResultSize;
        topDocsStats = new TopDocsStats(request.resolveTrackTotalHitsUpTo());
    }

    /**
     * Charges the time spent merging results to {@code mergeLoad}.
     */
    public void mergeLoad(QueryLoad.Charging mergeLoad) {
        this.mergeLoad = mergeLoad;
    }

    /**
     * Charges the time spent merging results on the coordinator to the indices of the search.
     */
    public void coordinatorLoad(CoordinatorQueryLoad coordinatorLoad) {
        this.coordinatorLoad = coordinatorLoad;
        this.coordinatorMerge = coordinatorLoad.mergeOf(index -> {
            LongAdder merged = resultsMerged.get(index);
            return merged == null ? 0L : merged.sum();
        });
    }

    /**
     * The total hits of the result of {@code shardId}, or {@code 0} before it is merged. Once a shard did not count its hits,
     * every merged shard counts as {@code 1}.
     */
    public long docsMatched(ShardId shardId) {
        Long docs = docsMatched.get(shardId);
        if (docs == null) {
            return 0L;
        }
        return docsMatchedUnknown ? 1L : docs;
    }

    /**
     * Where the time spent merging results is charged, or {@code null} when it is not charged.
     */
    @Nullable
    QueryLoad.Charging mergeLoad() {
        return mergeLoad;
    }

    /**
     * Transfers query-phase aggregation breaker accounting to a multi-search coordinator.
     * Bytes remain charged on the breaker until {@link TransportMultiSearchAction} releases them.
     *
     * @return bytes to attach to the {@link SearchResponse}; zero when there is nothing to transfer
     */
    synchronized long transferAggregationBreakerBytesForMultiSearch() {
        long bytes = circuitBreakerBytes;
        circuitBreakerBytes = 0;
        return bytes;
    }

    /**
     * Moves the charge for the reduced aggregations to {@code response}, which holds them, so it is released with the response and
     * not when this consumer is closed. Does nothing if there is no charge.
     */
    synchronized void transferAggregationChargeTo(SearchResponse response) {
        // Under the lock like every write to circuitBreakerBytes, so the bytes are released once, here or in doClose.
        long bytes = circuitBreakerBytes;
        if (bytes == 0) {
            return;
        }
        response.adoptAggregationCharge(releaseCharge(circuitBreaker, bytes));
        circuitBreakerBytes = 0;
    }

    /**
     * Releases {@code bytes} from {@code breaker} when closed. Static, so the response that holds it doesn't keep this consumer and its
     * last partial merge result alive.
     */
    private static Releasable releaseCharge(CircuitBreaker breaker, long bytes) {
        return Releasables.assertOnce(() -> breaker.addWithoutBreaking(-bytes));
    }

    @Override
    protected synchronized void doClose() {
        assert assertFailureAndBreakerConsistent();
        releaseBuffer();
        if (topHitsToRelease != null) {
            synchronized (topHitsToRelease) {
                for (SearchHits h : topHitsToRelease) {
                    h.decRef();
                }
                topHitsToRelease.clear();
            }
        }
        circuitBreaker.addWithoutBreaking(-circuitBreakerBytes);
        circuitBreakerBytes = 0;

        if (hasPendingMerges()) {
            // This is a theoretically unreachable exception.
            throw new IllegalStateException("Attempted to close with partial reduce in-flight");
        }
    }

    private boolean assertFailureAndBreakerConsistent() {
        boolean hasFailure = failure.get() != null;
        if (hasFailure) {
            assert circuitBreakerBytes == 0;
        } else {
            assert circuitBreakerBytes >= 0;
        }
        return true;
    }

    @Override
    public void consumeResult(SearchPhaseResult result, Runnable next) {
        super.consumeResult(result, () -> {});
        QuerySearchResult querySearchResult = result.queryResult();
        progressListener.notifyQueryResult(querySearchResult.getShardIndex(), querySearchResult);
        consume(querySearchResult, next);
    }

    /**
     * Records the results a merge takes in, which weigh what the merge is charged.
     */
    private void merged(List<QuerySearchResult> results) {
        if (mergeLoad == null && coordinatorLoad == null) {
            return;
        }
        for (QuerySearchResult result : results) {
            SearchShardTarget target = result.getSearchShardTarget();
            if (target == null) {
                continue;
            }
            if (mergeLoad != null) {
                TotalHits totalHits = result.getTotalHits();
                if (totalHits != null) {
                    if (totalHits.value() == 0 && totalHits.relation() == TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO) {
                        // the shard ran with hit counting disabled
                        docsMatchedUnknown = true;
                    }
                    docsMatched.put(target.getShardId(), totalHits.value());
                }
            }
            if (coordinatorLoad != null) {
                resultsMerged.computeIfAbsent(target.getShardId().getIndex(), ignored -> new LongAdder()).increment();
            }
        }
    }

    private final ArrayDeque<Tuple<TopDocsStats, MergeResult>> batchedResults = new ArrayDeque<>();

    /**
     * Unlinks partial merge results from this instance and returns them as a partial merge result to be sent to the coordinating node.
     *
     * @return the partial MergeResult for all shards queried on this data node.
     */
    MergeResult consumePartialMergeResultDataNode() {
        var mergeResult = this.mergeResult;
        this.mergeResult = null;
        assert runningTask.get() == null;
        final List<QuerySearchResult> buffer;
        synchronized (this) {
            buffer = this.buffer;
        }
        if (buffer != null && buffer.isEmpty() == false) {
            this.buffer = null;
            buffer.sort(RESULT_COMPARATOR);
            mergeResult = partialReduce(buffer, emptyResults, topDocsStats, mergeResult, 0);
            emptyResults = null;
        }
        return mergeResult;
    }

    void addBatchedPartialResult(TopDocsStats topDocsStats, MergeResult mergeResult) {
        synchronized (batchedResults) {
            // close() raises the flag before releaseBuffer() drains this list under the same lock
            if (isClosed()) {
                releaseBatchedAggs(mergeResult.reducedAggs());
                return;
            }
            batchedResults.add(new Tuple<>(topDocsStats, mergeResult));
        }
    }

    @Override
    public SearchPhaseController.ReducedQueryPhase reduce() throws Exception {
        if (hasPendingMerges()) {
            throw new AssertionError("partial reduce in-flight");
        }
        Exception f = failure.get();
        if (f != null) {
            throw f;
        }
        List<QuerySearchResult> buffer;
        synchronized (this) {
            // final reduce, we're done with the buffer so we just null it out and continue with a local variable to
            // save field references. The synchronized block is never contended but needed to have a memory barrier and sync buffer's
            // contents with all the previous writers to it
            buffer = this.buffer;
            buffer = buffer == null ? Collections.emptyList() : buffer;
            this.buffer = null;
        }
        // ensure consistent ordering
        buffer.sort(RESULT_COMPARATOR);
        merged(buffer);
        final TopDocsStats topDocsStats = this.topDocsStats;
        var mergeResult = this.mergeResult;
        final ArrayDeque<Tuple<TopDocsStats, MergeResult>> batchedResults;
        synchronized (this.batchedResults) {
            batchedResults = this.batchedResults;
        }
        final int resultSize = buffer.size() + (mergeResult == null ? 0 : 1) + batchedResults.size();
        final List<TopDocs> topDocsList = hasTopDocs ? new ArrayList<>(resultSize) : null;
        final Deque<DelayableWriteable<InternalAggregations>> localAggsList = hasAggs
            ? new ArrayDeque<>(mergeResult != null ? 1 : 0)
            : null;
        final Deque<DelayableWriteable<InternalAggregations>> remoteAggsList = hasAggs ? new ArrayDeque<>(batchedResults.size()) : null;

        SearchPhaseController.ReducedQueryPhase reducePhase;
        long breakerSize = circuitBreakerBytes;
        final InternalAggregations aggs;
        try {
            // consume partial merge result from the un-batched execution path that is used for BwC, shard-level retries, and shard level
            // execution for shards on the coordinating node itself
            if (mergeResult != null) {
                // Already charged: the partial merge that produced it swapped its estimate for this size.
                consumePartialMergeResult(mergeResult, topDocsList, localAggsList);
            }
            Tuple<TopDocsStats, MergeResult> batchedResult;
            while ((batchedResult = batchedResults.poll()) != null) {
                topDocsStats.add(batchedResult.v1());
                consumePartialMergeResult(batchedResult.v2(), topDocsList, remoteAggsList);
                // Add the estimate of the agg size
                breakerSize = addEstimateAndMaybeBreak(batchedResult.v2().estimatedSize);
            }
            for (QuerySearchResult result : buffer) {
                topDocsStats.add(result.topDocs(), result.searchTimedOut(), result.terminatedEarly());
                if (topDocsList != null) {
                    TopDocsAndMaxScore topDocs = result.consumeTopDocs();
                    setShardIndex(topDocs.topDocs, result.getShardIndex());
                    topDocsList.add(topDocs.topDocs);
                }
            }
            if (hasAggs) {
                // Add an estimate of the final reduce size
                breakerSize = addEstimateAndMaybeBreak(estimateRamBytesUsedForReduce(circuitBreakerBytes));
                AggregationReduceContext aggReduceContext = performFinalReduce
                    ? aggReduceContextBuilder.forFinalReduction(topHitsToRelease)
                    : aggReduceContextBuilder.forPartialReduction(topHitsToRelease);
                // a merge result without aggregations (its shards all failed or were skipped) adds nothing to the lists,
                // so it neither marks the reduce as batched nor counts toward aggsCount
                aggReduceContext.setHasBatchedResult(remoteAggsList.isEmpty() == false);
                final int aggsCount = buffer.size() + localAggsList.size() + remoteAggsList.size();
                aggs = aggregate(buffer.iterator(), localAggsList.iterator(), remoteAggsList.iterator(), aggsCount, aggReduceContext);
            } else {
                aggs = null;
            }
            reducePhase = SearchPhaseController.reducedQueryPhase(
                results.asList(),
                aggs,
                topDocsList == null ? Collections.emptyList() : topDocsList,
                topDocsStats,
                numReducePhases,
                false,
                queryPhaseRankCoordinatorContext,
                topHitsToRelease
            );
            buffer = null;
        } finally {
            if (buffer != null) {
                releaseAggs(buffer);
            }
            if (localAggsList != null) {
                Releasables.close(localAggsList);
            }
            if (remoteAggsList != null) {
                Releasables.close(remoteAggsList);
            }
        }
        if (hasAggs
            // reduced aggregations can be null if all shards failed
            && aggs != null) {

            // Replace the estimate with the heap of the reduced result, which the response holds until it is released.
            // That heap can be well above the charge held so far, so a growing charge is checked and this search fails
            // if it goes over the limit, not the next one.
            long finalSize = reducePhase.aggregations().estimateHeapBytes() - breakerSize;
            if (finalSize > 0) {
                addEstimateAndMaybeBreak(finalSize);
            } else {
                addWithoutBreaking(finalSize);
            }
            logger.trace("aggs final reduction [{}] max [{}]", aggsCurrentBufferSize, maxAggsCurrentBufferSize);
        }
        if (progressListener != SearchProgressListener.NOOP) {
            progressListener.notifyFinalReduce(
                SearchProgressListener.buildSearchShards(results.asList()),
                reducePhase.totalHits(),
                reducePhase.aggregations(),
                reducePhase.numReducePhases()
            );
        }
        return reducePhase;
    }

    private static void consumePartialMergeResult(
        MergeResult partialResult,
        List<TopDocs> topDocsList,
        Collection<DelayableWriteable<InternalAggregations>> aggsList
    ) {
        if (topDocsList != null) {
            addTopDocsToList(partialResult, topDocsList);
        }
        if (aggsList != null) {
            addAggsToList(partialResult, aggsList);
        }
    }

    private static void addTopDocsToList(MergeResult partialResult, List<TopDocs> topDocsList) {
        if (partialResult.reducedTopDocs != null) {
            topDocsList.add(partialResult.reducedTopDocs);
        }
    }

    private static void addAggsToList(MergeResult partialResult, Collection<DelayableWriteable<InternalAggregations>> aggsList) {
        var aggs = partialResult.reducedAggs;
        if (aggs != null) {
            aggsList.add(aggs);
        }
    }

    private static final Comparator<QuerySearchResult> RESULT_COMPARATOR = Comparator.comparingInt(QuerySearchResult::getShardIndex);

    /**
     * Called on both the coordinating- and data-node. Both types of nodes use this to partially reduce the merge result once
     * {@link #batchReduceSize} shard responses have accumulated. Data nodes also do a final partial reduce before sending query phase
     * results back to the coordinating node.
     */
    private MergeResult partialReduce(
        List<QuerySearchResult> toConsume,
        List<SearchShard> processedShards,
        TopDocsStats topDocsStats,
        @Nullable MergeResult lastMerge,
        int numReducePhases
    ) {
        // ensure consistent ordering
        toConsume.sort(RESULT_COMPARATOR);
        merged(toConsume);

        final TopDocs newTopDocs;
        final int resultSetSize = toConsume.size() + (lastMerge != null ? 1 : 0);
        List<TopDocs> topDocsList;
        if (hasTopDocs) {
            topDocsList = new ArrayList<>(resultSetSize);
            if (lastMerge != null) {
                addTopDocsToList(lastMerge, topDocsList);
            }
        } else {
            topDocsList = null;
        }
        final InternalAggregations newAggs;
        try {
            for (QuerySearchResult result : toConsume) {
                topDocsStats.add(result.topDocs(), result.searchTimedOut(), result.terminatedEarly());
                SearchShardTarget target = result.getSearchShardTarget();
                processedShards.add(new SearchShard(target.getClusterAlias(), target.getShardId()));
                if (topDocsList != null) {
                    TopDocsAndMaxScore topDocs = result.consumeTopDocs();
                    setShardIndex(topDocs.topDocs, result.getShardIndex());
                    topDocsList.add(topDocs.topDocs);
                }
            }
            // we have to merge here in the same way we collect on a shard
            newTopDocs = topDocsList == null ? null : mergeTopDocs(topDocsList, topNSize, 0);
            final boolean hasLocalPartialAggs = lastMerge != null && lastMerge.reducedAggs != null;
            Iterator<DelayableWriteable<InternalAggregations>> localPartials = hasLocalPartialAggs
                ? Iterators.single(lastMerge.reducedAggs)
                : Collections.emptyIterator();
            final int aggsCount = toConsume.size() + (hasLocalPartialAggs ? 1 : 0);
            newAggs = hasAggs
                ? aggregate(
                    toConsume.iterator(),
                    localPartials,
                    Collections.emptyIterator(),
                    aggsCount,
                    aggReduceContextBuilder.forPartialReduction(topHitsToRelease)
                )
                : null;
            for (QuerySearchResult querySearchResult : toConsume) {
                querySearchResult.markAsPartiallyReduced();
            }
            toConsume = null;
        } finally {
            releaseAggs(toConsume);
            if (lastMerge != null && lastMerge.reducedAggs() != null) {
                Releasables.close(lastMerge.reducedAggs());
            }
        }
        if (lastMerge != null) {
            processedShards.addAll(lastMerge.processedShards);
        }
        if (progressListener != SearchProgressListener.NOOP) {
            progressListener.notifyPartialReduce(processedShards, topDocsStats.getTotalHits(), newAggs, numReducePhases);
        }
        // we leave the results un-serialized because serializing is slow. We compute the uncompressed
        // serialized size as an estimate of the memory used by the newly reduced aggregations: this matches
        // the heap held by the live aggregations tree we just built (and avoids the under-counting we'd
        // get from the compressed on-the-wire size — see #147190).
        return new MergeResult(
            processedShards,
            newTopDocs,
            newAggs != null ? DelayableWriteable.referencing(newAggs) : null,
            newAggs != null ? DelayableWriteable.getUncompressedSerializedSize(newAggs) : 0
        );
    }

    /**
     * Reduces shard and partial aggregation results.
     * <p>
     * <strong>Local partial results</strong> are in-memory merges; we do not add their top_hits to the release list
     * because those refs are already registered during this same reduce via
     * {@link org.elasticsearch.search.aggregations.metrics.InternalTopHits} and
     * {@link AggregationReduceContext#transferTopHitsForRelease}. Adding them again would double-release and
     * corrupt ref counts.
     * </p>
     * <p>
     * <strong>Remote partial results</strong> are from the wire; their top_hits are added via
     * {@link AggregationReduceContext#addTopHitsFromAggregationTree} so the coordinator takes ownership for release.
     * </p>
     *
     * @param aggsCount the number of aggregations the three iterators yield together, which
     *                  {@link InternalAggregations#topLevelReduce(Iterator, int, AggregationReduceContext)} needs to be exact
     */
    private static InternalAggregations aggregate(
        Iterator<QuerySearchResult> toConsume,
        Iterator<DelayableWriteable<InternalAggregations>> localPartialResults,
        Iterator<DelayableWriteable<InternalAggregations>> remotePartialResults,
        int aggsCount,
        AggregationReduceContext reduceContext
    ) {
        try {
            Iterator<InternalAggregations> toConsumeMapped = Iterators.map(toConsume, r -> {
                try (var res = r.consumeAggs()) {
                    var serialized = res.isSerialized();
                    InternalAggregations aggs = res.expand();
                    if (serialized) {
                        InternalAggregations.addTopHitsToReleaseList(aggs, r.topHitsToReleaseCollector());
                    }
                    reduceContext.addTopHitsFromAggregationTree(aggs, true);
                    return aggs;
                }
            });
            // Caller (reduce() or partialReduce()) owns and closes local/remote refs; we only expand
            Iterator<InternalAggregations> localMapped = Iterators.map(localPartialResults, r -> r.expand());
            Iterator<InternalAggregations> remoteMapped = Iterators.map(remotePartialResults, r -> {
                InternalAggregations aggs = r.expand();
                reduceContext.addTopHitsFromAggregationTree(aggs, false);
                return aggs;
            });
            Iterator<InternalAggregations> combined = Iterators.concat(localMapped, remoteMapped, toConsumeMapped);
            return InternalAggregations.topLevelReduce(combined, aggsCount, reduceContext);
        } finally {
            toConsume.forEachRemaining(QuerySearchResult::releaseAggs);
        }
    }

    public int getNumReducePhases() {
        return numReducePhases;
    }

    private boolean hasFailure() {
        return failure.get() != null;
    }

    Exception getFailure() {
        return failure.get();
    }

    private boolean hasPendingMerges() {
        return queue.isEmpty() == false || runningTask.get() != null;
    }

    private synchronized void addWithoutBreaking(long size) {
        circuitBreaker.addWithoutBreaking(size);
        circuitBreakerBytes += size;
        maxAggsCurrentBufferSize = Math.max(maxAggsCurrentBufferSize, circuitBreakerBytes);
    }

    private synchronized long addEstimateAndMaybeBreak(long estimatedSize) {
        circuitBreaker.addEstimateBytesAndMaybeBreak(estimatedSize, "<reduce_aggs>");
        circuitBreakerBytes += estimatedSize;
        maxAggsCurrentBufferSize = Math.max(maxAggsCurrentBufferSize, circuitBreakerBytes);
        return circuitBreakerBytes;
    }

    private synchronized boolean addPartialMergeEstimate(long estimatedSize) {
        if (hasFailure()) {
            return false;
        }
        addEstimateAndMaybeBreak(estimatedSize);
        return true;
    }

    /**
     * Returns the uncompressed serialized size of the aggregation contained in the
     * provided {@link QuerySearchResult} — the size it will occupy on the heap once expanded.
     */
    private long ramBytesUsedQueryResult(QuerySearchResult result) {
        return hasAggs ? result.aggregations().getUncompressedSerializedSize() : 0;
    }

    /**
     * Returns an estimation of the size that a reduce of the provided size
     * would take on memory.
     * This size is estimated as roughly 1.5 times the size of the serialized
     * aggregations that need to be reduced.
     * This method expects an already accounted size, so only an extra 0.5x is returned.
     * This estimation can be completely off for some aggregations
     * but it is corrected with the real size after the reduce completes.
     */
    private static long estimateRamBytesUsedForReduce(long size) {
        return Math.round(0.5d * size);
    }

    private void consume(QuerySearchResult result, Runnable next) {
        if (shouldDiscard()) {
            result.consumeAll();
            next.run();
        } else if (result.isNull() || result.isPartiallyReduced()) {
            SearchShardTarget target = result.getSearchShardTarget();
            SearchShard searchShard = new SearchShard(target.getClusterAlias(), target.getShardId());
            synchronized (this) {
                emptyResults.add(searchShard);
            }
            next.run();
        } else {
            final long aggsSize = ramBytesUsedQueryResult(result);
            if (coordinatorLoad != null) {
                shardResultsConsumed = true;
            }
            boolean executeNextImmediately = true;
            boolean discarded = false;
            synchronized (this) {
                // Re-checked under the lock: doClose() is synchronized too and close() raises the closed flag before
                // calling it, so this read tells a buffer doClose() already released from one it has yet to see.
                if (shouldDiscard()) {
                    discarded = true;
                } else {
                    if (hasAggs) {
                        try {
                            addEstimateAndMaybeBreak(aggsSize);
                        } catch (Exception exc) {
                            releaseBuffer();
                            onMergeFailure(exc);
                            discarded = true;
                        }
                    }
                    if (discarded == false) {
                        var b = buffer;
                        aggsCurrentBufferSize += aggsSize;
                        // add one if a partial merge is pending
                        int size = b.size() + (hasPartialReduce ? 1 : 0);
                        if (size >= batchReduceSize) {
                            hasPartialReduce = true;
                            executeNextImmediately = false;
                            MergeTask task = new MergeTask(b, aggsCurrentBufferSize, emptyResults, next);
                            b = buffer = new ArrayList<>();
                            emptyResults = new ArrayList<>();
                            aggsCurrentBufferSize = 0;
                            queue.add(task);
                            tryExecuteNext();
                        }
                        b.add(result);
                    }
                }
            }
            if (discarded) {
                result.consumeAll();
            }
            if (executeNextImmediately) {
                next.run();
            }
        }
    }

    /**
     * Whether to discard results rather than buffer them, because a partial merge failed or because the search
     * already closed this consumer.
     */
    private boolean shouldDiscard() {
        return hasFailure() || isClosed();
    }

    private void releaseBuffer() {
        var b = buffer;
        if (b != null) {
            this.buffer = null;
            for (QuerySearchResult querySearchResult : b) {
                querySearchResult.releaseAggs();
            }
        }
        synchronized (this.batchedResults) {
            Tuple<TopDocsStats, MergeResult> batchedResult;
            while ((batchedResult = batchedResults.poll()) != null) {
                releaseBatchedAggs(batchedResult.v2().reducedAggs());
            }
        }
    }

    /**
     * Releases the aggregations of a wire-received {@link MergeResult} that will not be reduced. A serialized one frees
     * its buffer on close, but a connection older than {@code batched_query_execution_delayable_writeable} sends the
     * tree expanded and {@code readFrom} wraps it in a referencing {@link DelayableWriteable} whose close does nothing,
     * so its pooled top_hits are dropped here. Not for a {@link #partialReduce} result: {@code topHitsToRelease} owns those.
     */
    static void releaseBatchedAggs(@Nullable DelayableWriteable<InternalAggregations> reducedAggs) {
        if (reducedAggs != null && reducedAggs.isSerialized() == false) {
            List<SearchHits> topHits = new ArrayList<>();
            InternalAggregations.addTopHitsToReleaseList(reducedAggs.expand(), topHits, false);
            for (SearchHits hits : topHits) {
                hits.decRef();
            }
        }
        Releasables.close(reducedAggs);
    }

    /**
     * Records a reduction failure received from another node and completes callbacks for queued merges. A merge that is already
     * executing completes its own callback after it stops using its results.
     */
    void setFailure(Exception exc) {
        final List<MergeTask> queuedTasks = recordFailure(exc);
        if (queuedTasks != null) {
            cancelTasks(queuedTasks);
        }
    }

    private void onMergeFailure(Exception exc) {
        final List<MergeTask> queuedTasks = recordFailure(exc);
        if (queuedTasks != null) {
            try {
                onPartialMergeFailure.accept(exc);
            } finally {
                cancelTasks(queuedTasks);
            }
        }
    }

    @Nullable
    private List<MergeTask> recordFailure(Exception exc) {
        final List<MergeTask> queuedTasks;
        synchronized (this) {
            if (failure.compareAndSet(null, exc) == false) {
                assert circuitBreakerBytes == 0;
                return null;
            }
            assert circuitBreakerBytes >= 0;
            if (circuitBreakerBytes > 0) {
                // make sure that we reset the circuit breaker
                circuitBreaker.addWithoutBreaking(-circuitBreakerBytes);
                circuitBreakerBytes = 0;
            }
            queuedTasks = new ArrayList<>(queue);
            queue.clear();
            if (runningTask.get() == null) {
                releaseCurrentMergeResult();
            }
        }
        return queuedTasks;
    }

    private static void cancelTasks(List<MergeTask> tasks) {
        for (MergeTask task : tasks) {
            task.cancel();
        }
    }

    private void cancelRunningTask(MergeTask task) {
        if (runningTask.compareAndSet(task, null)) {
            task.cancel();
        }
    }

    private static void releaseMergeResult(MergeResult mergeResult) {
        if (mergeResult != null) {
            Releasables.close(mergeResult.reducedAggs());
        }
    }

    private synchronized void releaseCurrentMergeResult() {
        final MergeResult mergeResultToRelease = mergeResult;
        mergeResult = null;
        releaseMergeResult(mergeResultToRelease);
    }

    private synchronized boolean checkFailedMerge(MergeTask task, List<QuerySearchResult> toConsume) {
        if (hasFailure() == false) {
            return false;
        }
        releaseCurrentMergeResult();
        releaseAggs(toConsume);
        cancelRunningTask(task);
        return true;
    }

    private synchronized void finishMergeFailure(Exception exc, MergeTask task) {
        // Record the failure before clearing runningTask so recordFailure leaves the merge result for its current owner to release.
        onMergeFailure(exc);
        if (runningTask.compareAndSet(task, null)) {
            mergeResult = null;
            task.cancel();
        }
    }

    private void tryExecuteNext() {
        assert Thread.holdsLock(this);
        final MergeTask task;
        if (hasFailure() || runningTask.get() != null) {
            return;
        }
        task = queue.poll();
        runningTask.set(task);
        if (task == null) {
            return;
        }

        executor.execute(new AbstractRunnable() {
            @Override
            protected void doRun() {
                QueryLoad.Charging load = mergeLoad;
                if (load != null) {
                    TaskLoadAttribution.attribute(load);
                } else if (coordinatorLoad != null) {
                    // the merge of shard results is charged to the indices of those results, that of the partial results of data
                    // nodes to the indices of the search
                    if (shardResultsConsumed) {
                        TaskLoadAttribution.attribute(coordinatorMerge);
                    } else {
                        coordinatorLoad.attribute();
                    }
                }
                MergeTask mergeTask = task;
                while (mergeTask != null) {
                    List<QuerySearchResult> toConsume = mergeTask.consumeBuffer();
                    assert toConsume != null;
                    if (checkFailedMerge(mergeTask, toConsume)) {
                        return;
                    }
                    final MergeResult thisMergeResult = mergeResult;
                    long estimatedTotalSize = (thisMergeResult != null ? thisMergeResult.estimatedSize : 0) + mergeTask.aggsBufferSize;
                    try {
                        long estimatedMergeSize = estimateRamBytesUsedForReduce(estimatedTotalSize);
                        if (addPartialMergeEstimate(estimatedMergeSize) == false) {
                            checkFailedMerge(mergeTask, toConsume);
                            return;
                        }
                        estimatedTotalSize += estimatedMergeSize;
                    } catch (Exception t) {
                        QueryPhaseResultConsumer.releaseAggs(toConsume);
                        mergeResult = null;
                        releaseMergeResult(thisMergeResult);
                        finishMergeFailure(t, mergeTask);
                        return;
                    }
                    final MergeResult newMerge;
                    // partialReduce takes ownership of the preceding merge result and releases it.
                    mergeResult = null;
                    try {
                        // Safe due to single merge worker
                        ++numReducePhases;
                        newMerge = partialReduce(toConsume, mergeTask.emptyResults, topDocsStats, thisMergeResult, numReducePhases);
                    } catch (Exception t) {
                        QueryPhaseResultConsumer.releaseAggs(toConsume);
                        // partialReduce releases the preceding merge result before throwing
                        finishMergeFailure(t, mergeTask);
                        return;
                    }
                    final Runnable next;
                    synchronized (QueryPhaseResultConsumer.this) {
                        if (hasFailure()) {
                            releaseMergeResult(newMerge);
                            cancelRunningTask(mergeTask);
                            return;
                        }
                        mergeResult = newMerge;
                        if (hasAggs) {
                            // Update the circuit breaker to remove the size of the source aggregations
                            // and replace the estimation with the serialized size of the newly reduced result.
                            long newSize = mergeResult.estimatedSize - estimatedTotalSize;
                            addWithoutBreaking(newSize);
                            if (logger.isTraceEnabled()) {
                                logger.trace(
                                    "aggs partial reduction [{}->{}] max [{}]",
                                    estimatedTotalSize,
                                    mergeResult.estimatedSize,
                                    maxAggsCurrentBufferSize
                                );
                            }
                        }
                        next = mergeTask.consumeListener();
                        mergeTask = queue.poll();
                        runningTask.set(mergeTask);
                    }
                    if (load != null && mergeTask == null) {
                        // without a merge left, the shards it completes may complete the request, which then reports the merge load
                        TaskLoadAttribution.chargeSoFar(load, System.nanoTime());
                    }
                    if (next != null) {
                        next.run();
                    }
                }
            }

            @Override
            public void onFailure(Exception exc) {
                synchronized (QueryPhaseResultConsumer.this) {
                    onMergeFailure(exc);
                    MergeTask currentTask = runningTask.getAndSet(null);
                    if (currentTask != null) {
                        releaseCurrentMergeResult();
                        currentTask.cancel();
                    }
                }
            }
        });
    }

    private static void releaseAggs(@Nullable List<QuerySearchResult> toConsume) {
        if (toConsume != null) {
            for (QuerySearchResult result : toConsume) {
                result.releaseAggs();
            }
        }
    }

    /**
     * The result of a partial reduce, either built on this node or sent by a data node with the batched query phase.
     *
     * @param reducedAggs the partially reduced aggregations. Null when the request has no aggregations, or when no shard result reached
     *                    the reduce, as on a data node whose shards all failed or were skipped. A later reduce must not count such a
     *                    result, since it adds no aggregations.
     */
    record MergeResult(
        List<SearchShard> processedShards,
        @Nullable TopDocs reducedTopDocs,
        @Nullable DelayableWriteable<InternalAggregations> reducedAggs,
        long estimatedSize
    ) implements Writeable {

        private static final TransportVersion BATCHED_QUERY_EXECUTION_DELAYABLE_WRITEABLE = TransportVersion.fromName(
            "batched_query_execution_delayable_writeable"
        );

        static MergeResult readFrom(StreamInput in) throws IOException {
            return new MergeResult(List.of(), Lucene.readTopDocsIncludingShardIndex(in), in.readOptionalWriteable(i -> {
                if (i.getTransportVersion().supports(BATCHED_QUERY_EXECUTION_DELAYABLE_WRITEABLE)) {
                    return DelayableWriteable.delayed(InternalAggregations::readFrom, i);
                } else {
                    return DelayableWriteable.referencing(InternalAggregations.readFrom(i));
                }
            }), in.readVLong());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            Lucene.writeTopDocsIncludingShardIndex(out, reducedTopDocs);
            out.writeOptionalWriteable(reducedAggs == null ? null : aggsOut -> writeAggs(aggsOut, reducedAggs));
            out.writeVLong(estimatedSize);
        }

        /**
         * Writes {@code reducedAggs} to {@code out}, releasing any pooled {@link SearchHits} held by
         * top-hits aggregations after the write whenever expansion produces freshly deserialized objects.
         *
         * <p>Two paths require an explicit expand + release to avoid leaking pooled SearchHits:
         * <ul>
         *   <li><b>BATCHED, version mismatch</b>: {@link DelayableWriteable.Serialized#writeTo} would
         *       expand transiently via {@code referencing(expand()).writeTo(out)} and discard the result.
         *       We intercept by expanding here where we control the lifecycle.</li>
         *   <li><b>Pre-BATCHED</b>: receivers expect raw {@link InternalAggregations} on the wire;
         *       expansion is unavoidable. Only {@link DelayableWriteable.Serialized} produces fresh
         *       objects that need releasing; a referencing {@link DelayableWriteable} returns the live
         *       caller-owned reference and must not be released here.</li>
         * </ul>
         */
        private static void writeAggs(StreamOutput out, DelayableWriteable<InternalAggregations> reducedAggs) throws IOException {
            if (out.getTransportVersion().supports(BATCHED_QUERY_EXECUTION_DELAYABLE_WRITEABLE)) {
                if (reducedAggs instanceof DelayableWriteable.Serialized<?> s && out.getTransportVersion() != s.getSerializedAtVersion()) {
                    writeExpandedAndRelease(out, reducedAggs.expand(), true);
                } else {
                    reducedAggs.writeTo(out);
                }
            } else {
                if (reducedAggs.isSerialized()) {
                    writeExpandedAndRelease(out, reducedAggs.expand(), false);
                } else {
                    reducedAggs.expand().writeTo(out);
                }
            }
        }

        /**
         * Writes {@code expanded} and releases any pooled {@link SearchHits} held by top-hits
         * aggregations inside it after the write completes (or fails).
         *
         * @param delayableWireFormat {@code true} to write in {@link DelayableWriteable} size-prefixed
         *                            format (BATCHED path); {@code false} to write {@link InternalAggregations}
         *                            directly (pre-BATCHED path).
         */
        private static void writeExpandedAndRelease(StreamOutput out, InternalAggregations expanded, boolean delayableWireFormat)
            throws IOException {
            List<SearchHits> toRelease = new ArrayList<>();
            InternalAggregations.addTopHitsToReleaseList(expanded, toRelease, false);
            try {
                if (delayableWireFormat) {
                    DelayableWriteable.referencing(expanded).writeTo(out);
                } else {
                    expanded.writeTo(out);
                }
            } finally {
                for (SearchHits h : toRelease) {
                    h.decRef();
                }
            }
        }
    }

    private static class MergeTask {
        private final List<SearchShard> emptyResults;
        private List<QuerySearchResult> buffer;
        private final long aggsBufferSize;
        private Runnable next;

        private MergeTask(List<QuerySearchResult> buffer, long aggsBufferSize, List<SearchShard> emptyResults, Runnable next) {
            this.buffer = buffer;
            this.aggsBufferSize = aggsBufferSize;
            this.emptyResults = emptyResults;
            this.next = next;
        }

        public synchronized List<QuerySearchResult> consumeBuffer() {
            List<QuerySearchResult> toRet = buffer;
            buffer = null;
            return toRet;
        }

        public synchronized Runnable consumeListener() {
            Runnable n = next;
            next = null;
            return n;
        }

        public void cancel() {
            List<QuerySearchResult> buffer = consumeBuffer();
            if (buffer != null) {
                releaseAggs(buffer);
            }
            Runnable next = consumeListener();
            if (next != null) {
                next.run();
            }
        }
    }
}
