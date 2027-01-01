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
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopFieldDocs;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.CountDown;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ListenableFuture;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.SimpleRefCounted;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.dfs.AggregatedDfs;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.scheduling.FailedSearchLoadHeader;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.search.scheduling.SearchMemoryMetrics;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.BytesTransportResponse;
import org.elasticsearch.transport.LeakTracker;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.elasticsearch.action.search.SearchPhaseController.getTopDocsSize;

public class SearchQueryThenFetchAsyncAction extends AbstractSearchAsyncAction<SearchPhaseResult> {

    private static final Logger logger = LogManager.getLogger(SearchQueryThenFetchAsyncAction.class);

    private static final TransportVersion BATCHED_QUERY_PHASE_VERSION = TransportVersion.fromName("batched_query_phase_version");
    private static final TransportVersion BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE = TransportVersion.fromName(
        "batched_response_might_include_reduction_failure"
    );

    private final SearchProgressListener progressListener;

    // informations to track the best bottom top doc globally.
    private final int topDocsSize;
    private final int trackTotalHitsUpTo;
    private volatile BottomSortValuesCollector bottomSortCollector;
    private final Client client;
    private final boolean batchQueryPhase;
    private long phaseStartTimeNanos;

    SearchQueryThenFetchAsyncAction(
        Logger logger,
        NamedWriteableRegistry namedWriteableRegistry,
        SearchTransportService searchTransportService,
        BigArrays bigArrays,
        BiFunction<String, String, Transport.Connection> nodeIdToConnection,
        Map<String, AliasFilter> aliasFilter,
        Map<String, Float> concreteIndexBoosts,
        Executor executor,
        SearchPhaseResults<SearchPhaseResult> resultConsumer,
        CircuitBreaker circuitBreaker,
        SearchRequest request,
        ActionListener<SearchResponse> listener,
        List<SearchShardIterator> shardsIts,
        Map<String, Integer> skippedByClusterAlias,
        TransportSearchAction.SearchTimeProvider timeProvider,
        ClusterState clusterState,
        SearchTask task,
        SearchResponse.Clusters clusters,
        Client client,
        boolean batchQueryPhase,
        boolean pitRelocationEnabled,
        SearchResponseMetrics searchResponseMetrics,
        Map<String, Object> searchRequestAttributes
    ) {
        super(
            "query",
            logger,
            namedWriteableRegistry,
            searchTransportService,
            bigArrays,
            nodeIdToConnection,
            aliasFilter,
            concreteIndexBoosts,
            executor,
            request,
            listener,
            shardsIts,
            skippedByClusterAlias,
            timeProvider,
            clusterState,
            task,
            resultConsumer,
            circuitBreaker,
            request.getMaxConcurrentShardRequests(),
            clusters,
            searchResponseMetrics,
            searchRequestAttributes,
            pitRelocationEnabled
        );
        this.topDocsSize = getTopDocsSize(request);
        this.trackTotalHitsUpTo = request.resolveTrackTotalHitsUpTo();
        this.progressListener = task.getProgressListener();
        this.client = client;
        this.batchQueryPhase = batchQueryPhase;
        // don't build the SearchShard list (can be expensive) if the SearchProgressListener won't use it
        if (progressListener != SearchProgressListener.NOOP) {
            notifyListShards(progressListener, clusters, request, skippedByClusterAlias);
        }
    }

    @Override
    protected void executePhaseOnShard(
        final SearchShardIterator shardIt,
        final Transport.Connection connection,
        final SearchActionListener<SearchPhaseResult> listener
    ) {
        ShardSearchRequest request = tryRewriteWithUpdatedSortValue(
            bottomSortCollector,
            trackTotalHitsUpTo,
            super.buildShardSearchRequest(shardIt, listener.requestIndex)
        );
        // if we already received a search result we can inform the shard that it
        // can return a null response if the request rewrites to match none rather
        // than creating an empty response in the search thread pool.
        // Note that, we have to disable this shortcut for queries that create a context (scroll and search context).
        request.canReturnNullResponseIfMatchNoDocs(hasShardResponse() && request.scroll() == null);
        getSearchTransport().sendExecuteQuery(
            connection,
            request,
            getTask(),
            newShardResponseReservation(getName(), ShardResponseReservation.BREAKER_LABEL),
            listener,
            this::trackPhaseResultBytesRead,
            this::trackPhaseRequestBytesWritten
        );
    }

    @Override
    protected void onShardGroupFailure(int shardIndex, SearchShardTarget shardTarget, Exception exc) {
        progressListener.notifyQueryFailure(shardIndex, shardTarget, exc);
    }

    @Override
    protected void onShardResult(SearchPhaseResult result) {
        FetchSearchResult fetchResult = result.fetchResult();
        if (fetchResult != null) {
            // The single shard ran the fetch too. If it is on this node, it releases its charge once this returns, which can be
            // before the fetch phase reserves the hits, so take the charge over here. That relies on the query response handler
            // running on the direct executor.
            try {
                FetchSearchPhaseResults.takeOverLocalShardCharge(fetchResult, circuitBreaker());
            } catch (CircuitBreakingException e) {
                // A shard failure would retry the shard or drop its hits. The result isn't consumed, so failing the search doesn't
                // free its context.
                failOnCoordinatorTrip(getName(), e);
                releaseSearchContext(result, null);
                return;
            }
        }
        QuerySearchResult queryResult = result.queryResult();
        if (queryResult.isNull() == false
            // disable sort optims for scroll requests because they keep track of the last bottom doc locally (per shard)
            && getRequest().scroll() == null
            // top docs are already consumed if the query was cancelled or in error.
            && queryResult.hasConsumedTopDocs() == false
            && queryResult.topDocs() != null
            && queryResult.topDocs().topDocs.getClass() == TopFieldDocs.class) {
            TopFieldDocs topDocs = (TopFieldDocs) queryResult.topDocs().topDocs;
            if (bottomSortCollector == null) {
                synchronized (this) {
                    if (bottomSortCollector == null) {
                        bottomSortCollector = new BottomSortValuesCollector(topDocsSize, topDocs.fields);
                    }
                }
            }
            bottomSortCollector.consumeTopDocs(topDocs, queryResult.sortValueFormats());
        }
        super.onShardResult(result);
    }

    static SearchPhase nextPhase(
        Client client,
        AbstractSearchAsyncAction<?> context,
        SearchPhaseResults<SearchPhaseResult> queryResults,
        AggregatedDfs aggregatedDfs
    ) {
        var rankFeaturePhaseCoordCtx = RankFeaturePhase.coordinatorContext(context.getRequest().source(), client);
        if (rankFeaturePhaseCoordCtx == null) {
            return new FetchSearchPhase(queryResults, aggregatedDfs, context, null);
        }
        return new RankFeaturePhase(queryResults, aggregatedDfs, context, rankFeaturePhaseCoordCtx);
    }

    @Override
    protected SearchPhase getNextPhase() {
        return nextPhase(client, this, results, null);
    }

    /**
     * Response to a query phase request, holding per-shard results that have been partially reduced as well as
     * the partial reduce result.
     */
    public static final class NodeQueryResponse extends TransportResponse {

        private final RefCounted refCounted = LeakTracker.wrap(new SimpleRefCounted());

        private final Object[] results;
        private final Exception reductionFailure;
        private final SearchPhaseController.TopDocsStats topDocsStats;
        private QueryPhaseResultConsumer.MergeResult mergeResult;

        public NodeQueryResponse(StreamInput in) throws IOException {
            this.results = in.readArray(i -> i.readBoolean() ? new QuerySearchResult(i) : i.readException(), Object[]::new);
            if (in.getTransportVersion().supports(BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE) && in.readBoolean()) {
                this.reductionFailure = in.readException();
                this.mergeResult = null;
                this.topDocsStats = null;
            } else {
                this.reductionFailure = null;
                this.mergeResult = QueryPhaseResultConsumer.MergeResult.readFrom(in);
                this.topDocsStats = SearchPhaseController.TopDocsStats.readFrom(in);
            }
        }

        // public for tests
        public Object[] getResults() {
            return results;
        }

        Exception getReductionFailure() {
            return reductionFailure;
        }

        /**
         * Hands the merge result, and responsibility for releasing its aggregations, over to the caller.
         */
        QueryPhaseResultConsumer.MergeResult takeMergeResult() {
            final var taken = mergeResult;
            mergeResult = null;
            return taken;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(results.length);
            for (Object result : results) {
                if (result instanceof Exception e) {
                    writePerShardException(out, e);
                } else {
                    writePerShardResult(out, (QuerySearchResult) result);
                }
            }
            if (out.getTransportVersion().supports(BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE)) {
                boolean hasReductionFailure = reductionFailure != null;
                out.writeBoolean(hasReductionFailure);
                if (hasReductionFailure) {
                    out.writeException(reductionFailure);
                } else {
                    writeMergeResult(out, mergeResult, topDocsStats);
                }
            } else {
                writeMergeResult(out, mergeResult, topDocsStats);
            }
        }

        @Override
        public void incRef() {
            refCounted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return refCounted.tryIncRef();
        }

        @Override
        public boolean hasReferences() {
            return refCounted.hasReferences();
        }

        @Override
        public boolean decRef() {
            if (refCounted.decRef()) {
                for (int i = 0; i < results.length; i++) {
                    if (results[i] instanceof QuerySearchResult r) {
                        r.decRef();
                    }
                    results[i] = null;
                }
                if (mergeResult != null) {
                    QueryPhaseResultConsumer.releaseBatchedAggs(mergeResult.reducedAggs());
                    mergeResult = null;
                }
                return true;
            }
            return false;
        }

        private static void writeMergeResult(
            StreamOutput out,
            QueryPhaseResultConsumer.MergeResult mergeResult,
            SearchPhaseController.TopDocsStats topDocsStats
        ) throws IOException {
            mergeResult.writeTo(out);
            topDocsStats.writeTo(out);
        }

        private static void writePerShardException(StreamOutput o, Exception e) throws IOException {
            o.writeBoolean(false);
            o.writeException(e);
        }

        private static void writePerShardResult(StreamOutput out, SearchPhaseResult result) throws IOException {
            out.writeBoolean(true);
            result.writeTo(out);
        }
    }

    /**
     * Request for starting the query phase for multiple shards.
     */
    public static final class NodeQueryRequest extends AbstractTransportRequest implements IndicesRequest {
        // package-private for testing
        final List<ShardToQuery> shards;
        private final SearchRequest searchRequest;
        private final Map<String, AliasFilter> aliasFilters;
        private final int totalShards;
        private final long absoluteStartMillis;
        private final String localClusterAlias;
        private final boolean enableShardResultsSkipRequest;

        // package-private for testing
        NodeQueryRequest(SearchRequest searchRequest, int totalShards, long absoluteStartMillis, String localClusterAlias) {
            this.shards = new ArrayList<>();
            this.searchRequest = searchRequest;
            this.aliasFilters = new HashMap<>();
            this.totalShards = totalShards;
            this.absoluteStartMillis = absoluteStartMillis;
            this.localClusterAlias = localClusterAlias;
            // Coordinators always rebuild the ShardSearchRequest, so data nodes omit it from shard results.
            this.enableShardResultsSkipRequest = true;
        }

        private NodeQueryRequest(StreamInput in) throws IOException {
            super(in);
            this.shards = in.readCollectionAsImmutableList(ShardToQuery::readFrom);
            this.searchRequest = new SearchRequest(in);
            this.aliasFilters = in.readImmutableMap(AliasFilter::readFrom);
            this.totalShards = in.readVInt();
            this.absoluteStartMillis = in.readLong();
            this.localClusterAlias = in.readOptionalString();
            if (in.getTransportVersion().supports(ShardSearchRequest.SHARD_RESULTS_SKIP_SHARD_SEARCH_REQUEST)) {
                // Data nodes adapt their response, hence skip including the shard search request in their results whenever possible,
                // depending on the version of the coordinating node. This can't be a simple version check though, because it needs
                // to account for the cross-cluster scenario where the shard request / response is proxied via a node that supports
                // the feature back to a coordinating node that does not. The version of the channel that the data node writes the
                // response back to supports the feature, but the coordinating node that originated the request does not set the flag
                // if it is on an older version that does not support rebuilding the shard search request from its own data.
                // Batched execution requires the flag to be set to NodeQueryRequest, as the shard search requests are created on the
                // data nodes for each shard upon receiving the batch request.
                this.enableShardResultsSkipRequest = in.readBoolean();
            } else {
                this.enableShardResultsSkipRequest = false;
            }
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new SearchShardTask(id, type, action, "NodeQueryRequest", parentTaskId, headers);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeCollection(shards);
            searchRequest.writeTo(out, true);
            out.writeMap(aliasFilters, (o, v) -> v.writeTo(o));
            out.writeVInt(totalShards);
            out.writeLong(absoluteStartMillis);
            out.writeOptionalString(localClusterAlias);
            if (out.getTransportVersion().supports(ShardSearchRequest.SHARD_RESULTS_SKIP_SHARD_SEARCH_REQUEST)) {
                out.writeBoolean(enableShardResultsSkipRequest);
            }
        }

        @Override
        public String[] indices() {
            return shards.stream().flatMap(s -> Arrays.stream(s.originalIndices())).distinct().toArray(String[]::new);
        }

        @Override
        public IndicesOptions indicesOptions() {
            return searchRequest.indicesOptions();
        }
    }

    // package-private for testing
    record ShardToQuery(
        float boost,
        String[] originalIndices,
        int shardIndex,
        ShardId shardId,
        ShardSearchContextId contextId,
        SplitShardCountSummary splitShardCountSummary
    ) implements Writeable {

        static ShardToQuery readFrom(StreamInput in) throws IOException {
            return new ShardToQuery(
                in.readFloat(),
                in.readStringArray(),
                in.readVInt(),
                new ShardId(in),
                in.readOptionalWriteable(ShardSearchContextId::new),
                in.getTransportVersion().supports(ShardSearchRequest.SHARD_SEARCH_REQUEST_RESHARD_SHARD_COUNT_SUMMARY)
                    ? new SplitShardCountSummary(in)
                    : SplitShardCountSummary.UNSET
            );
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeFloat(boost);
            out.writeStringArray(originalIndices);
            out.writeVInt(shardIndex);
            shardId.writeTo(out);
            out.writeOptionalWriteable(contextId);
            if (out.getTransportVersion().supports(ShardSearchRequest.SHARD_SEARCH_REQUEST_RESHARD_SHARD_COUNT_SUMMARY)) {
                splitShardCountSummary.writeTo(out);
            }
        }
    }

    /**
     * Check if, based on already collected results, a shard search can be updated with a lower search threshold than is current set.
     * When the query executes via batched execution, data nodes this take into account the results of queries run against shards local
     * to the datanode. On the coordinating node results received from all data nodes are taken into account.
     * <p>
     * See {@link BottomSortValuesCollector} for details.
     */
    private static ShardSearchRequest tryRewriteWithUpdatedSortValue(
        BottomSortValuesCollector bottomSortCollector,
        int trackTotalHitsUpTo,
        ShardSearchRequest request
    ) {
        if (bottomSortCollector == null) {
            return request;
        }

        // disable tracking total hits if we already reached the required estimation.
        if (trackTotalHitsUpTo != SearchContext.TRACK_TOTAL_HITS_ACCURATE && bottomSortCollector.getTotalHits() > trackTotalHitsUpTo) {
            request.source(request.source().shallowCopy().trackTotalHits(false));
        }

        // set the current best bottom field doc
        if (bottomSortCollector.getBottomSortValues() != null) {
            request.setBottomSortValues(bottomSortCollector.getBottomSortValues());
        }
        return request;
    }

    private static boolean isPartOfPIT(
        SearchRequest request,
        ShardSearchContextId contextId,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        final PointInTimeBuilder pointInTimeBuilder = request.pointInTimeBuilder();
        if (pointInTimeBuilder != null) {
            try {
                return request.pointInTimeBuilder().getSearchContextId(namedWriteableRegistry).contains(contextId);
            } catch (IllegalArgumentException e) {
                // Can occur when the PIT was encoded by a coordinator running a newer version than this data node.
                // Since the PIT cannot be decoded, membership cannot be determined, so return true as the
                // conservative fallback.
                return true;
            }
        } else {
            return false;
        }
    }

    @Override
    protected void doRun(Map<SearchShardIterator, Integer> shardIndexMap) {
        if (this.batchQueryPhase == false) {
            super.doRun(shardIndexMap);
            return;
        }
        AbstractSearchAsyncAction.doCheckNoMissingShards(getName(), request, shardsIts, clusterState);
        final Map<CanMatchPreFilterSearchPhase.SendingTarget, NodeQueryRequest> perNodeQueries = new HashMap<>();
        final String localNodeId = searchTransportService.transportService().getLocalNode().getId();
        final int numberOfShardsTotal = shardsIts.size();
        for (int i = 0; i < numberOfShardsTotal; i++) {
            final SearchShardIterator shardRoutings = shardsIts.get(i);
            assert shardRoutings.skip() == false;
            assert shardIndexMap.containsKey(shardRoutings);
            int shardIndex = shardIndexMap.get(shardRoutings);
            final SearchShardTarget routing = shardRoutings.nextOrNull();
            if (routing == null) {
                failOnUnavailable(shardIndex, shardRoutings);
            } else {
                final String nodeId = routing.getNodeId();
                // local requests don't need batching as there's no network latency
                if (localNodeId.equals(nodeId)) {
                    performPhaseOnShard(shardIndex, shardRoutings, routing);
                } else {
                    var perNodeRequest = perNodeQueries.computeIfAbsent(
                        new CanMatchPreFilterSearchPhase.SendingTarget(routing.getClusterAlias(), nodeId),
                        t -> new NodeQueryRequest(request, numberOfShardsTotal, timeProvider.absoluteStartMillis(), t.clusterAlias())
                    );
                    final String indexUUID = routing.getShardId().getIndex().getUUID();
                    perNodeRequest.shards.add(
                        new ShardToQuery(
                            concreteIndexBoosts.getOrDefault(indexUUID, DEFAULT_INDEX_BOOST),
                            getOriginalIndices(shardIndex).indices(),
                            shardIndex,
                            routing.getShardId(),
                            shardRoutings.getSearchContextId(),
                            shardRoutings.getSplitShardCountSummary()
                        )
                    );
                    var filterForAlias = aliasFilter.getOrDefault(indexUUID, AliasFilter.EMPTY);
                    if (filterForAlias != AliasFilter.EMPTY) {
                        perNodeRequest.aliasFilters.putIfAbsent(indexUUID, filterForAlias);
                    }
                }
            }
        }
        perNodeQueries.forEach((routing, request) -> {
            if (request.shards.size() == 1) {
                executeAsSingleRequest(routing, request.shards.getFirst());
                return;
            }
            if (failedOnCoordinatorTrip()) {
                // A node that already answered tripped, see doPerformPhaseOnShard for why the rest aren't sent
                return;
            }
            String nodeId = routing.nodeId();
            final Transport.Connection connection;
            try {
                connection = getConnection(routing.clusterAlias(), routing.nodeId());
            } catch (Exception e) {
                onNodeQueryFailure(e, request, routing);
                return;
            }
            // must check both node and transport versions to correctly deal with BwC on proxy connections
            if (connection.getTransportVersion().supports(BATCHED_QUERY_PHASE_VERSION) == false
                || connection.getNode().getVersionInformation().nodeVersion().before(Version.V_9_1_0)) {
                executeWithoutBatching(routing, request);
                return;
            }
            final ActionListener<? super SearchPhaseResult> statsCollector = searchTransportService.newStatsCollector(connection);
            final Writeable.Reader<NodeQueryResponse> nodeQueryReader = SearchTransportService.countingReader(
                NodeQueryResponse::new,
                this::trackPhaseResultBytesRead
            );
            AbstractTransportRequest wrapper = searchTransportService.countingRequestForConnection(
                request,
                connection,
                this::trackPhaseRequestBytesWritten
            );
            final ShardResponseReservation reservation = SearchTransportService.unlessProxied(
                connection,
                newShardResponseReservation(getName(), ShardResponseReservation.BREAKER_LABEL)
            );
            searchTransportService.transportService()
                .sendChildRequest(
                    connection,
                    NODE_SEARCH_ACTION_NAME,
                    wrapper,
                    task,
                    searchTransportService.queryRequestOptions(task),
                    new TransportResponseHandler<NodeQueryResponse>() {
                        @Override
                        public NodeQueryResponse read(StreamInput in) throws IOException {
                            return nodeQueryReader.read(in);
                        }

                        @Override
                        public Executor executor() {
                            return EsExecutors.DIRECT_EXECUTOR_SERVICE;
                        }

                        @Override
                        public Releasable reserveResponseBytes(int bytes) {
                            return reservation == null ? NO_RESERVATION : reservation.reserve(bytes);
                        }

                        @Override
                        public void handleResponse(NodeQueryResponse response) {
                            getSearchTransport().takeFailedLoad(getTask());
                            if (results instanceof QueryPhaseResultConsumer queryPhaseResultConsumer) {
                                Exception reductionFailure = response.getReductionFailure();
                                if (reductionFailure != null) {
                                    queryPhaseResultConsumer.setFailure(reductionFailure);
                                } else {
                                    queryPhaseResultConsumer.addBatchedPartialResult(response.topDocsStats, response.takeMergeResult());
                                }
                            }
                            SearchPhaseResult lastResult = null;
                            for (int i = 0; i < response.results.length; i++) {
                                var s = request.shards.get(i);
                                int shardIdx = s.shardIndex;
                                final SearchShardTarget target = new SearchShardTarget(routing.nodeId(), s.shardId, routing.clusterAlias());
                                switch (response.results[i]) {
                                    case Exception e -> onShardFailure(shardIdx, target, shardIterators[shardIdx], e);
                                    case SearchPhaseResult q -> {
                                        lastResult = q;
                                        q.setShardIndex(shardIdx);
                                        q.setSearchShardTarget(target);
                                        onShardResult(q);
                                    }
                                    case null, default -> {
                                        var e = new IllegalStateException(
                                            "data node returned unexpected result for shard [" + s.shardId + "]"
                                        );
                                        logger.error(
                                            "data node produced unexpected result["
                                                + response.results[i]
                                                + "] for shard ["
                                                + s.shardId
                                                + "]",
                                            e
                                        );
                                        onShardFailure(shardIdx, target, shardIterators[shardIdx], e);
                                    }
                                }
                            }
                            if (statsCollector != null && lastResult != null) {
                                // The last result is the most likely to give us the most recent picture of queue size, as shards
                                // queries are invoked in the same order as the response's results array.
                                // The service time may vary across shards so the last result is simply an arbitrary choice.
                                statsCollector.onResponse(lastResult);
                            }
                        }

                        @Override
                        public void handleException(TransportException e) {
                            getSearchTransport().takeFailedLoad(getTask());
                            if (reservation != null && reservation.reportTrip(e)) {
                                // The search has failed. On an older node, bwcHandleException would fail it a second time.
                                return;
                            }
                            if (connection.getTransportVersion().supports(BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE) == false) {
                                bwcHandleException(e);
                                return;
                            }
                            Exception cause = (Exception) ExceptionsHelper.unwrapCause(e);
                            logger.debug("handling node search exception coming from [" + nodeId + "]", cause);
                            onNodeQueryFailure(e, request, routing);
                        }

                        /**
                         * This code is strictly for _snapshot_ backwards compatibility. The feature flag guarding batched execution
                         * was not turned on when the transport version
                         * {@link SearchQueryThenFetchAsyncAction#BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE} was introduced.
                         */
                        private void bwcHandleException(TransportException e) {
                            Exception cause = (Exception) ExceptionsHelper.unwrapCause(e);
                            logger.debug("handling node search exception coming from [" + nodeId + "]", cause);
                            if (e instanceof SendRequestTransportException || cause instanceof TaskCancelledException) {
                                // two possible special cases here where we do not want to fail the phase:
                                // failure to send out the request -> handle things the same way a shard would fail with unbatched execution
                                // as this could be a transient failure and partial results we may have are still valid
                                // cancellation of the whole batched request on the remote -> maybe we timed out or so, partial results may
                                // still be valid
                                onNodeQueryFailure(e, request, routing);
                            } else {
                                // Remote failure that wasn't due to networking or cancellation means that the data node was unable
                                // to reduce its local results. Failure to reduce always fails the phase without exception so we fail
                                // the phase here.
                                if (results instanceof QueryPhaseResultConsumer queryPhaseResultConsumer) {
                                    queryPhaseResultConsumer.setFailure(cause);
                                }
                                onPhaseFailure(getName(), "", cause);
                            }
                        }
                    }
                );
        });
    }

    private void executeWithoutBatching(CanMatchPreFilterSearchPhase.SendingTarget targetNode, NodeQueryRequest request) {
        for (ShardToQuery shard : request.shards) {
            executeAsSingleRequest(targetNode, shard);
        }
    }

    private void executeAsSingleRequest(CanMatchPreFilterSearchPhase.SendingTarget targetNode, ShardToQuery shard) {
        final int sidx = shard.shardIndex;
        this.performPhaseOnShard(
            sidx,
            shardIterators[sidx],
            new SearchShardTarget(targetNode.nodeId(), shard.shardId, targetNode.clusterAlias())
        );
    }

    private void onNodeQueryFailure(Exception e, NodeQueryRequest request, CanMatchPreFilterSearchPhase.SendingTarget target) {
        for (ShardToQuery shard : request.shards) {
            int idx = shard.shardIndex;
            onShardFailure(idx, new SearchShardTarget(target.nodeId(), shard.shardId, target.clusterAlias()), shardIterators[idx], e);
        }
    }

    public static final String NODE_SEARCH_ACTION_NAME = "indices:data/read/search[query][n]";

    static void registerNodeSearchAction(
        SearchTransportService searchTransportService,
        SearchService searchService,
        SearchPhaseController searchPhaseController,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        var transportService = searchTransportService.transportService();
        var threadPool = transportService.getThreadPool();
        final Dependencies dependencies = new Dependencies(searchService, transportService, threadPool.executor(ThreadPool.Names.SEARCH));
        // Even though not all searches run on the search pool, we use the search pool size as the upper limit of shards to execute in
        // parallel to keep the implementation simple instead of working out the exact pool(s) a query will use up-front.
        final int searchPoolMax = threadPool.info(ThreadPool.Names.SEARCH).getMax();
        transportService.registerRequestHandler(
            NODE_SEARCH_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            NodeQueryRequest::new,
            (request, channel, task) -> {
                final CancellableTask cancellableTask = (CancellableTask) task;
                final int shardCount = request.shards.size();
                int workers = Math.min(request.searchRequest.getMaxConcurrentShardRequests(), Math.min(shardCount, searchPoolMax));
                // the shards and the reduce of their results charge the query's breaker
                final QueryScheduler.QueryPart part = searchService.queryPart(task);
                final QueryPerNodeState state;
                try {
                    state = new QueryPerNodeState(
                        new QueryPhaseResultConsumer(
                            request.searchRequest,
                            dependencies.executor,
                            part.breaker(),
                            searchPhaseController,
                            cancellableTask::isCancelled,
                            SearchProgressListener.NOOP,
                            shardCount,
                            e -> {
                                if (ExceptionsHelper.unwrapCause(e) instanceof CircuitBreakingException) {
                                    logger.debug("failed to merge on data node", e);
                                } else {
                                    logger.error("failed to merge on data node", e);
                                }
                            }
                        ),
                        part,
                        request,
                        cancellableTask,
                        channel,
                        dependencies,
                        namedWriteableRegistry
                    );
                    // merging the results of the shards of the request is work for them, by the docs each matched
                    List<ShardId> shardIds = request.shards.stream().map(ShardToQuery::shardId).toList();
                    var consumer = state.queryPhaseResultConsumer;
                    consumer.mergeLoad(new QueryLoad().charging(searchService.searchLoad(shardIds, consumer::docsMatched)));
                } catch (Exception e) {
                    part.close();
                    throw e;
                }
                // TODO: log activating or otherwise limiting parallelism might be helpful here
                for (int i = 0; i < workers; i++) {
                    executeShardTasks(state);
                }
            }
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            NODE_SEARCH_ACTION_NAME,
            true,
            NodeQueryResponse::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );
    }

    private static void releaseLocalContext(
        SearchService searchService,
        NodeQueryRequest request,
        SearchPhaseResult result,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        var phaseResult = result.queryResult() != null ? result.queryResult() : result.rankFeatureResult();
        if (phaseResult != null
            && phaseResult.hasSearchContext()
            && request.searchRequest.scroll() == null
            && isPartOfPIT(request.searchRequest, phaseResult.getContextId(), namedWriteableRegistry) == false) {
            searchService.freeReaderContext(phaseResult.getContextId());
        }
    }

    /**
     * Builds a shard search request for the query phase on each data node, upon receiving
     * a {@link NodeQueryRequest} from the coordinating node.
     *
     * @param shardIndex the index of the shard that is used in the coordinator node to
     *                   tiebreak results with identical sort values
     */
    private static ShardSearchRequest buildShardSearchRequest(
        ShardId shardId,
        String clusterAlias,
        int shardIndex,
        ShardSearchContextId searchContextId,
        OriginalIndices originalIndices,
        AliasFilter aliasFilter,
        TimeValue searchContextKeepAlive,
        float indexBoost,
        SearchRequest searchRequest,
        int totalShardCount,
        long absoluteStartMillis,
        boolean hasResponse,
        SplitShardCountSummary splitShardCountSummary,
        boolean enableShardResultsSkipRequest
    ) {
        ShardSearchRequest shardRequest = new ShardSearchRequest(
            originalIndices,
            searchRequest,
            shardId,
            shardIndex,
            totalShardCount,
            aliasFilter,
            indexBoost,
            absoluteStartMillis,
            clusterAlias,
            searchContextId,
            searchContextKeepAlive,
            splitShardCountSummary,
            enableShardResultsSkipRequest
        );
        // if we already received a search result we can inform the shard that it
        // can return a null response if the request rewrites to match none rather
        // than creating an empty response in the search thread pool.
        // Note that, we have to disable this shortcut for queries that create a context (scroll and search context).
        shardRequest.canReturnNullResponseIfMatchNoDocs(hasResponse && shardRequest.scroll() == null);
        return shardRequest;
    }

    private static void executeShardTasks(QueryPerNodeState state) {
        int idx;
        final int totalShardCount = state.searchRequest.shards.size();
        while ((idx = state.currentShardIndex.getAndIncrement()) < totalShardCount) {
            final int dataNodeLocalIdx = idx;
            final ListenableFuture<Void> doneFuture = new ListenableFuture<>();
            try {
                final NodeQueryRequest nodeQueryRequest = state.searchRequest;
                final SearchRequest searchRequest = nodeQueryRequest.searchRequest;
                var pitBuilder = searchRequest.pointInTimeBuilder();
                var shardToQuery = nodeQueryRequest.shards.get(dataNodeLocalIdx);
                final var shardId = shardToQuery.shardId;
                final ShardSearchRequest shardRequest = buildShardSearchRequest(
                    shardId,
                    nodeQueryRequest.localClusterAlias,
                    shardToQuery.shardIndex,
                    shardToQuery.contextId,
                    new OriginalIndices(shardToQuery.originalIndices, nodeQueryRequest.indicesOptions()),
                    nodeQueryRequest.aliasFilters.getOrDefault(shardId.getIndex().getUUID(), AliasFilter.EMPTY),
                    pitBuilder == null ? null : pitBuilder.getKeepAlive(),
                    shardToQuery.boost,
                    searchRequest,
                    nodeQueryRequest.totalShards,
                    nodeQueryRequest.absoluteStartMillis,
                    state.hasResponse.getAcquire(),
                    shardToQuery.splitShardCountSummary,
                    nodeQueryRequest.enableShardResultsSkipRequest
                );
                // The coordinating node cancels the node-level request if it drops the response, so the contexts the shards open
                // belong to that request.
                shardRequest.setParentTask(nodeQueryRequest.getParentTask());
                shardRequest.setRequestId(nodeQueryRequest.getRequestId());
                state.dependencies.searchService.executeQueryPhase(
                    tryRewriteWithUpdatedSortValue(state.bottomSortCollector, state.trackTotalHitsUpTo, shardRequest),
                    state.task,
                    new SearchActionListener<>(
                        new SearchShardTarget(null, shardToQuery.shardId, nodeQueryRequest.localClusterAlias),
                        dataNodeLocalIdx
                    ) {
                        @Override
                        protected void innerOnResponse(SearchPhaseResult searchPhaseResult) {
                            try {
                                state.consumeResult(searchPhaseResult.queryResult());
                            } catch (Exception e) {
                                setFailure(state, dataNodeLocalIdx, e);
                            } finally {
                                doneFuture.onResponse(null);
                            }
                        }

                        private void setFailure(QueryPerNodeState state, int dataNodeLocalIdx, Exception e) {
                            state.failures.put(dataNodeLocalIdx, e);
                            state.onShardDone();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            // Note: this shard won't be retried until it returns to the coordinating node where the shard iterator lives
                            // TODO: consider alternatives that don't wait for the entire batch to complete before retrying the shard
                            setFailure(state, dataNodeLocalIdx, e);
                            doneFuture.onResponse(null);
                        }
                    },
                    state::addFailedLoad
                );
            } catch (Exception e) {
                // TODO this could be done better now, we probably should only make sure to have a single loop running at
                // minimum and ignore + requeue rejections in that case
                state.failures.put(dataNodeLocalIdx, e);
                state.onShardDone();
                continue;
            }
            if (doneFuture.isDone() == false) {
                doneFuture.addListener(ActionListener.running(() -> executeShardTasks(state)));
                break;
            }
        }
    }

    private record Dependencies(SearchService searchService, TransportService transportService, Executor executor) {}

    private static final class QueryPerNodeState {

        private static final QueryPhaseResultConsumer.MergeResult EMPTY_PARTIAL_MERGE_RESULT = new QueryPhaseResultConsumer.MergeResult(
            List.of(),
            null,
            null,
            0L
        );

        private final AtomicInteger currentShardIndex = new AtomicInteger();
        private final QueryPhaseResultConsumer queryPhaseResultConsumer;
        private final QueryScheduler.QueryPart part;
        private final NodeQueryRequest searchRequest;
        private final CancellableTask task;
        private final ConcurrentHashMap<Integer, Exception> failures = new ConcurrentHashMap<>();
        private final Dependencies dependencies;
        private final AtomicBoolean hasResponse = new AtomicBoolean(false);
        private final int trackTotalHitsUpTo;
        private final int topDocsSize;
        private final CountDown countDown;
        private final TransportChannel channel;
        private volatile BottomSortValuesCollector bottomSortCollector;
        private final NamedWriteableRegistry namedWriteableRegistry;
        /** Start of the time spent building the response that isn't charged yet. */
        private long mergeStartNanos;
        /** The load of the shards that failed, which their failures cannot carry. */
        private final AtomicReference<SearchLoadMetrics> failedLoad = new AtomicReference<>(SearchLoadMetrics.EMPTY);

        private QueryPerNodeState(
            QueryPhaseResultConsumer queryPhaseResultConsumer,
            QueryScheduler.QueryPart part,
            NodeQueryRequest searchRequest,
            CancellableTask task,
            TransportChannel channel,
            Dependencies dependencies,
            NamedWriteableRegistry namedWriteableRegistry
        ) {
            this.queryPhaseResultConsumer = queryPhaseResultConsumer;
            this.part = part;
            this.searchRequest = searchRequest;
            this.trackTotalHitsUpTo = searchRequest.searchRequest.resolveTrackTotalHitsUpTo();
            this.topDocsSize = getTopDocsSize(searchRequest.searchRequest);
            this.task = task;
            this.countDown = new CountDown(queryPhaseResultConsumer.getNumShards());
            this.channel = channel;
            this.dependencies = dependencies;
            this.namedWriteableRegistry = namedWriteableRegistry;
        }

        void addFailedLoad(SearchLoadMetrics load) {
            failedLoad.accumulateAndGet(load, SearchLoadMetrics::merge);
        }

        void onShardDone() {
            if (countDown.countDown() == false) {
                return;
            }
            // sent with the response or the failure from this thread
            FailedSearchLoadHeader.write(dependencies.transportService.getThreadPool().getThreadContext(), failedLoad.get());
            ActionListener<BytesTransportResponse> channelListener = ActionListener.releaseBefore(
                part,
                new ChannelActionListener<>(channel)
            );
            final BytesTransportResponse response;
            mergeStartNanos = TaskLoadAttribution.startPart();
            try {
                response = buildResponse();
            } catch (Exception e) {
                try {
                    releaseAllResultsContexts();
                } catch (Exception releaseException) {
                    logger.trace("failed to release contexts after batched query response failure", releaseException);
                }
                channelListener.onFailure(e);
                return;
            } finally {
                chargeMerge();
            }
            ActionListener.respondAndRelease(channelListener, response);
        }

        /**
         * Charges building the response to the shards of the request, as it merges their results in the task of the shard that
         * completed last.
         */
        private void chargeMerge() {
            QueryLoad.Charging mergeLoad = queryPhaseResultConsumer.mergeLoad();
            if (mergeLoad != null) {
                long finishNanos = System.nanoTime();
                TaskLoadAttribution.charge(mergeLoad, finishNanos - mergeStartNanos, finishNanos);
                mergeStartNanos = finishNanos;
            }
        }

        /**
         * Charges merging the shard results so far and returns its load and the peak memory of the query on this node,
         * reported with one of them.
         */
        private DirectoryMetrics chargeMergeSoFar() {
            DirectoryMetrics memory = SearchMemoryMetrics.directoryMetricsOf(part);
            QueryLoad.Charging mergeLoad = queryPhaseResultConsumer.mergeLoad();
            if (mergeLoad != null) {
                chargeMerge();
                return memory.merge(SearchLoadMetrics.directoryMetricsOf(mergeLoad.load()));
            }
            return memory;
        }

        private BytesTransportResponse buildResponse() throws Exception {
            if (channel.getVersion().supports(BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE) == false) {
                return bwcBuildResponse();
            }
            RecyclerBytesStreamOutput out = null;
            boolean success = false;
            try (queryPhaseResultConsumer) {
                // Inside the try, so a trip on the first page still closes the consumer.
                out = newResponseStream();
                Exception reductionFailure = queryPhaseResultConsumer.getFailure();
                if (reductionFailure == null) {
                    writeSuccessfulResponse(out);
                } else {
                    writeReductionFailureResponse(out, reductionFailure);
                }
                success = true;
            } finally {
                if (success == false && out != null) {
                    out.close();
                }
            }
            return new BytesTransportResponse(out.moveToBytesReference(), out.getTransportVersion());
        }

        /** The response can be large, so its bytes stay charged to the request breaker until the network write completes. */
        private RecyclerBytesStreamOutput newResponseStream() {
            RecyclerBytesStreamOutput out = dependencies.transportService.newNetworkBytesStream(
                dependencies.searchService.getCircuitBreaker()
            );
            out.setTransportVersion(channel.getVersion());
            return out;
        }

        // Writes the "successful" response (see NodeQueryResponse for the corresponding read logic)
        private void writeSuccessfulResponse(RecyclerBytesStreamOutput out) throws IOException {
            final QueryPhaseResultConsumer.MergeResult mergeResult;
            try {
                mergeResult = Objects.requireNonNullElse(
                    queryPhaseResultConsumer.consumePartialMergeResultDataNode(),
                    EMPTY_PARTIAL_MERGE_RESULT
                );
            } catch (Exception e) {
                writeReductionFailureResponse(out, e);
                return;
            }
            // translate shard indices to those on the coordinator so that it can interpret the merge result without adjustments,
            // also collect the set of indices that may be part of a subsequent fetch operation here so that we can release all other
            // indices without a roundtrip to the coordinating node
            final BitSet relevantShardIndices = new BitSet(searchRequest.shards.size());
            if (mergeResult.reducedTopDocs() != null) {
                for (ScoreDoc scoreDoc : mergeResult.reducedTopDocs().scoreDocs) {
                    final int localIndex = scoreDoc.shardIndex;
                    scoreDoc.shardIndex = searchRequest.shards.get(localIndex).shardIndex;
                    relevantShardIndices.set(localIndex);
                }
            }
            final int resultCount = queryPhaseResultConsumer.getNumShards();
            DirectoryMetrics mergeMetrics = chargeMergeSoFar();
            out.writeVInt(resultCount);
            for (int i = 0; i < resultCount; i++) {
                var result = queryPhaseResultConsumer.results.get(i);
                if (result == null) {
                    NodeQueryResponse.writePerShardException(out, shardFailureOrUnknown(i));
                } else {
                    // a null result is written without its metrics
                    if (mergeMetrics.isEmpty() == false && result.queryResult().isNull() == false) {
                        result.setDirectoryMetrics(result.getDirectoryMetrics().merge(mergeMetrics));
                        mergeMetrics = DirectoryMetrics.EMPTY;
                    }
                    // free context id and remove it from the result right away in case we don't need it anymore
                    maybeFreeContext(result, relevantShardIndices, namedWriteableRegistry);
                    NodeQueryResponse.writePerShardResult(out, result);
                }
            }
            out.writeBoolean(false); // does not have a reduction failure
            NodeQueryResponse.writeMergeResult(out, mergeResult, queryPhaseResultConsumer.topDocsStats);
        }

        // Writes the "reduction failure" response (see NodeQueryResponse for the corresponding read logic)
        private void writeReductionFailureResponse(RecyclerBytesStreamOutput out, Exception reductionFailure) throws IOException {
            final int resultCount = queryPhaseResultConsumer.getNumShards();
            out.writeVInt(resultCount);
            for (int i = 0; i < resultCount; i++) {
                var result = queryPhaseResultConsumer.results.get(i);
                if (result == null) {
                    NodeQueryResponse.writePerShardException(out, shardFailureOrUnknown(i));
                } else {
                    NodeQueryResponse.writePerShardResult(out, result);
                }
            }
            out.writeBoolean(true); // does have a reduction failure
            out.writeException(reductionFailure);
            releaseAllResultsContexts();
        }

        private Exception shardFailureOrUnknown(int localIndex) {
            Exception failure = failures.remove(localIndex);
            if (failure == null) {
                logger.error("data node produced null failure for shard [{}]", localIndex);
                failure = new IllegalStateException(
                    "shard [" + searchRequest.shards.get(localIndex).shardId + "] neither succeeded nor failed"
                );
            }
            return failure;
        }

        /**
         * This code is strictly for _snapshot_ backwards compatibility. The feature flag guarding batched execution
         * was not turned on when the transport version
         * {@link SearchQueryThenFetchAsyncAction#BATCHED_RESPONSE_MIGHT_INCLUDE_REDUCTION_FAILURE} was introduced.
         * <p>
         * Any exception thrown here propagates to the wrapper in {@link #onShardDone()}, which is
         * responsible for releasing all result contexts and responding to the channel with an error.
         */
        private BytesTransportResponse bwcBuildResponse() throws Exception {
            RecyclerBytesStreamOutput out = null;
            boolean success = false;
            try (queryPhaseResultConsumer) {
                var failure = queryPhaseResultConsumer.getFailure();
                if (failure != null) {
                    throw failure;
                }
                final QueryPhaseResultConsumer.MergeResult mergeResult = Objects.requireNonNullElse(
                    queryPhaseResultConsumer.consumePartialMergeResultDataNode(),
                    EMPTY_PARTIAL_MERGE_RESULT
                );
                // translate shard indices to those on the coordinator so that it can interpret the merge result without adjustments,
                // also collect the set of indices that may be part of a subsequent fetch operation here so that we can release all other
                // indices without a roundtrip to the coordinating node
                final BitSet relevantShardIndices = new BitSet(searchRequest.shards.size());
                if (mergeResult.reducedTopDocs() != null) {
                    for (ScoreDoc scoreDoc : mergeResult.reducedTopDocs().scoreDocs) {
                        final int localIndex = scoreDoc.shardIndex;
                        scoreDoc.shardIndex = searchRequest.shards.get(localIndex).shardIndex;
                        relevantShardIndices.set(localIndex);
                    }
                }
                final int resultCount = queryPhaseResultConsumer.getNumShards();
                out = newResponseStream();
                out.writeVInt(resultCount);
                for (int i = 0; i < resultCount; i++) {
                    var result = queryPhaseResultConsumer.results.get(i);
                    if (result == null) {
                        NodeQueryResponse.writePerShardException(out, failures.remove(i));
                    } else {
                        // free context id and remove it from the result right away in case we don't need it anymore
                        maybeFreeContext(result, relevantShardIndices, namedWriteableRegistry);
                        NodeQueryResponse.writePerShardResult(out, result);
                    }
                }
                NodeQueryResponse.writeMergeResult(out, mergeResult, queryPhaseResultConsumer.topDocsStats);
                success = true;
            } finally {
                if (success == false && out != null) {
                    out.close();
                }
            }
            return new BytesTransportResponse(out.moveToBytesReference(), out.getTransportVersion());
        }

        private void maybeFreeContext(
            SearchPhaseResult result,
            BitSet relevantShardIndices,
            NamedWriteableRegistry namedWriteableRegistry
        ) {
            if (result instanceof QuerySearchResult q
                && q.getContextId() != null
                && relevantShardIndices.get(q.getShardIndex()) == false
                && q.hasSuggestHits() == false
                && q.getRankShardResult() == null
                && searchRequest.searchRequest.scroll() == null
                && isPartOfPIT(searchRequest.searchRequest, q.getContextId(), namedWriteableRegistry) == false) {
                if (dependencies.searchService.freeReaderContext(q.getContextId())) {
                    q.clearContextId();
                }
            }
        }

        private void releaseAllResultsContexts() {
            queryPhaseResultConsumer.getSuccessfulResults()
                .forEach(
                    searchPhaseResult -> releaseLocalContext(
                        dependencies.searchService,
                        searchRequest,
                        searchPhaseResult,
                        namedWriteableRegistry
                    )
                );
        }

        void consumeResult(QuerySearchResult queryResult) {
            // no need for any cache effects when we're already flipped to ture => plain read + set-release
            hasResponse.compareAndExchangeRelease(false, true);
            // TODO: dry up the bottom sort collector with the coordinator side logic in the top-level class here
            if (queryResult.isNull() == false
                // disable sort optims for scroll requests because they keep track of the last bottom doc locally (per shard)
                && searchRequest.searchRequest.scroll() == null
                // top docs are already consumed if the query was cancelled or in error.
                && queryResult.hasConsumedTopDocs() == false
                && queryResult.topDocs() != null
                && queryResult.topDocs().topDocs.getClass() == TopFieldDocs.class) {
                TopFieldDocs topDocs = (TopFieldDocs) queryResult.topDocs().topDocs;
                var bottomSortCollector = this.bottomSortCollector;
                if (bottomSortCollector == null) {
                    synchronized (this) {
                        bottomSortCollector = this.bottomSortCollector;
                        if (bottomSortCollector == null) {
                            bottomSortCollector = this.bottomSortCollector = new BottomSortValuesCollector(topDocsSize, topDocs.fields);
                        }
                    }
                }
                bottomSortCollector.consumeTopDocs(topDocs, queryResult.sortValueFormats());
            }
            queryPhaseResultConsumer.consumeResult(queryResult, this::onShardDone);
        }
    }
}
