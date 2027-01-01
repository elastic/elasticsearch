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
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.get.TransportGetTaskAction;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.dfs.DfsSearchResult;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.QueryFetchSearchResult;
import org.elasticsearch.search.fetch.ScrollQueryFetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchRequest;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.fetch.chunk.FetchPhaseResponseChunk;
import org.elasticsearch.search.fetch.chunk.TransportFetchPhaseCoordinationAction;
import org.elasticsearch.search.fetch.chunk.TransportFetchPhaseResponseChunkAction;
import org.elasticsearch.search.internal.InternalScrollSearchRequest;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.ScrollQuerySearchResult;
import org.elasticsearch.search.rank.feature.RankFeatureResult;
import org.elasticsearch.search.rank.feature.RankFeatureShardRequest;
import org.elasticsearch.search.scheduling.FailedSearchLoadHeader;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.BytesTransportRequest;
import org.elasticsearch.transport.BytesTransportResponse;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TaskTransportChannel;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

import static org.elasticsearch.search.fetch.chunk.TransportFetchPhaseCoordinationAction.CHUNKED_FETCH_DOC_ID_ORDER;

/**
 * An encapsulation of {@link SearchService} operations exposed through
 * transport.
 */
public class SearchTransportService {

    public static final String FREE_CONTEXT_SCROLL_ACTION_NAME = "indices:data/read/search[free_context/scroll]";
    public static final String FREE_CONTEXT_ACTION_NAME = "indices:data/read/search[free_context]";
    public static final String MARK_CONTEXT_RELOCATING_ACTION_NAME = "indices:data/read/search[mark_context_relocating]";
    public static final String RENEW_CONTEXTS_ACTION_NAME = "indices:data/read/search[renew_contexts]";
    public static final String CLEAR_SCROLL_CONTEXTS_ACTION_NAME = "indices:data/read/search[clear_scroll_contexts]";

    /**
     * Part of DFS_QUERY_THEN_FETCH, which fetches distributed term frequencies and executes KNN.
     */
    public static final String DFS_ACTION_NAME = "indices:data/read/search[phase/dfs]";
    public static final String QUERY_ACTION_NAME = "indices:data/read/search[phase/query]";

    /**
     * Part of DFS_QUERY_THEN_FETCH, which fetches distributed term frequencies and executes KNN.
     */
    public static final String QUERY_ID_ACTION_NAME = "indices:data/read/search[phase/query/id]";
    public static final String QUERY_SCROLL_ACTION_NAME = "indices:data/read/search[phase/query/scroll]";
    public static final String QUERY_FETCH_SCROLL_ACTION_NAME = "indices:data/read/search[phase/query+fetch/scroll]";
    public static final String FETCH_ID_SCROLL_ACTION_NAME = "indices:data/read/search[phase/fetch/id/scroll]";
    public static final String FETCH_ID_ACTION_NAME = "indices:data/read/search[phase/fetch/id]";

    public static final String RANK_FEATURE_SHARD_ACTION_NAME = "indices:data/read/search[phase/rank/feature]";

    /**
     * The Can-Match phase. It is executed to pre-filter shards that a search request hits. It rewrites the query on
     * the shard and checks whether the result of the rewrite matches no documents, in which case the shard can be
     * filtered out.
     */
    public static final String QUERY_CAN_MATCH_NODE_NAME = "indices:data/read/search[can_match][n]";

    private static final Logger logger = LogManager.getLogger(SearchTransportService.class);

    private final TransportService transportService;
    private final NodeClient client;
    private final BiFunction<
        Transport.Connection,
        ActionListener<? super SearchPhaseResult>,
        ActionListener<? super SearchPhaseResult>> responseWrapper;
    private SearchService searchService;
    private TransportRequestOptions chargedRequestOptions = TransportRequestOptions.EMPTY;
    private final Map<String, Long> clientConnections = ConcurrentCollections.newConcurrentMapWithAggressiveConcurrency();

    public SearchTransportService(
        TransportService transportService,
        NodeClient client,
        BiFunction<
            Transport.Connection,
            ActionListener<? super SearchPhaseResult>,
            ActionListener<? super SearchPhaseResult>> responseWrapper
    ) {
        this.transportService = transportService;
        this.client = client;
        this.responseWrapper = responseWrapper;
    }

    public void setSearchService(SearchService searchService) {
        this.searchService = searchService;
        this.chargedRequestOptions = TransportRequestOptions.of(null, TransportRequestOptions.Type.REG, searchService.getCircuitBreaker());
    }

    /**
     * Options for a request that carries the query of the search of {@code task} to another node. A query whose lookups resolved
     * values holds a copy of them for every clause that uses them, so such a request can be large, and the copy is gone once the
     * request is sent. A search that resolved lookup values charges the request breaker for the serialized request until it is written,
     * see {@link TransportRequestOptions#circuitBreaker()}. Any other search charges nothing.
     */
    TransportRequestOptions queryRequestOptions(@Nullable SearchTask task) {
        return task != null && task.chargeQueryRequestsWhileSent() ? chargedRequestOptions : TransportRequestOptions.EMPTY;
    }

    public TransportService transportService() {
        return transportService;
    }

    public void sendFreeContext(
        Transport.Connection connection,
        ShardSearchContextId contextId,
        ActionListener<SearchFreeContextResponse> listener
    ) {
        transportService.sendRequest(
            connection,
            FREE_CONTEXT_SCROLL_ACTION_NAME,
            new ScrollFreeContextRequest(contextId),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(listener, SearchFreeContextResponse::readFrom, TransportResponseHandler.TRANSPORT_WORKER)
        );
    }

    /**
     * Sends a request to {@code connection} to mark the PIT reader context identified by
     * {@code contextId} as relocating. The receiving node will call
     * {@link org.elasticsearch.search.SearchService#markContextAsRelocating} so the context
     * drains gracefully via the Reaper rather than being closed immediately.
     */
    public void sendMarkContextAsRelocating(
        Transport.Connection connection,
        ShardSearchContextId contextId,
        ActionListener<SearchFreeContextResponse> listener
    ) {
        transportService.sendRequest(
            connection,
            MARK_CONTEXT_RELOCATING_ACTION_NAME,
            new ScrollFreeContextRequest(contextId),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(listener, SearchFreeContextResponse::readFrom, TransportResponseHandler.TRANSPORT_WORKER)
        );
    }

    /**
     * Renews point in time readers of a node, see {@link SearchService#renewPointInTimeReader}. The listener gets how many
     * were renewed.
     */
    void sendRenewContexts(
        Transport.Connection connection,
        Map<ShardId, ShardSearchContextId> readers,
        TimeValue keepAlive,
        Task task,
        ActionListener<Integer> listener
    ) {
        transportService.sendChildRequest(
            connection,
            RENEW_CONTEXTS_ACTION_NAME,
            new RenewContextsRequest(readers, keepAlive),
            task,
            new ActionListenerResponseHandler<>(
                listener.map(RenewContextsResponse::renewed),
                RenewContextsResponse::new,
                TransportResponseHandler.TRANSPORT_WORKER
            )
        );
    }

    public void sendCanMatch(
        Transport.Connection connection,
        final CanMatchNodeRequest request,
        SearchTask task,
        final ActionListener<CanMatchNodeResponse> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {
        transportService.sendChildRequest(
            connection,
            QUERY_CAN_MATCH_NODE_NAME,
            countingRequestForConnection(request, connection, requestBytesConsumer),
            task,
            queryRequestOptions(task),
            new ActionListenerResponseHandler<>(
                listener,
                countingReader(CanMatchNodeResponse::new, resultBytesConsumer),
                TransportResponseHandler.TRANSPORT_WORKER
            )
        );
    }

    public void sendClearAllScrollContexts(Transport.Connection connection, final ActionListener<TransportResponse> listener) {
        transportService.sendRequest(
            connection,
            CLEAR_SCROLL_CONTEXTS_ACTION_NAME,
            new ClearScrollContextsRequest(),
            TransportRequestOptions.EMPTY,
            new ActionListenerResponseHandler<>(listener, in -> ActionResponse.Empty.INSTANCE, TransportResponseHandler.TRANSPORT_WORKER)
        );
    }

    public void sendExecuteDfs(
        Transport.Connection connection,
        final ShardSearchRequest request,
        SearchTask task,
        ShardResponseReservation reservation,
        final ActionListener<DfsSearchResult> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {
        transportService.sendChildRequest(
            connection,
            DFS_ACTION_NAME,
            countingRequestForConnection(request, connection, requestBytesConsumer),
            task,
            queryRequestOptions(task),
            new ConnectionCountingHandler<>(
                task,
                listener,
                countingReader(DfsSearchResult::new, resultBytesConsumer),
                connection,
                unlessProxied(connection, reservation)
            )
        );
    }

    public void sendExecuteQuery(
        Transport.Connection connection,
        final ShardSearchRequest request,
        SearchTask task,
        ShardResponseReservation reservation,
        final ActionListener<SearchPhaseResult> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {

        // Set coordinator node so data node can detect chunked fetch scenarios
        if (request.getCoordinatingNode() == null) {
            request.setCoordinatingNode(transportService.getLocalNode());
        }

        // we optimize this and expect a QueryFetchSearchResult if we only have a single shard in the search request
        // this used to be the QUERY_AND_FETCH which doesn't exist anymore.
        final boolean fetchDocuments = request.numberOfShards() == 1
            && (request.source() == null || request.source().rankBuilder() == null);
        Writeable.Reader<SearchPhaseResult> reader = fetchDocuments ? QueryFetchSearchResult::new : in -> new QuerySearchResult(in, true);

        final ActionListener<? super SearchPhaseResult> handler = responseWrapper.apply(connection, listener);
        transportService.sendChildRequest(
            connection,
            QUERY_ACTION_NAME,
            countingRequestForConnection(request, connection, requestBytesConsumer),
            task,
            queryRequestOptions(task),
            new ConnectionCountingHandler<>(
                task,
                handler,
                countingReader(reader, resultBytesConsumer),
                connection,
                unlessProxied(connection, reservation)
            )
        );
    }

    /**
     * Returns {@code reservation}, or {@code null} to charge nothing while the response arrives if {@code connection} goes through a
     * gateway node. It's for responses that name a reader context the coordinator doesn't know yet. A trip drops such a response unread,
     * and the data node frees the context on the {@code cancel_child} that follows only if it names the request's parent task. Through a
     * gateway that parent is the gateway's proxy task, so the context would wait for the reaper.
     */
    @Nullable
    static ShardResponseReservation unlessProxied(Transport.Connection connection, ShardResponseReservation reservation) {
        return TransportService.unwrapConnection(connection) == connection ? reservation : null;
    }

    ActionListener<? super SearchPhaseResult> newStatsCollector(Transport.Connection connection) {
        if (responseWrapper == null) {
            return null;
        }
        return responseWrapper.apply(connection, ActionListener.noop());
    }

    public void sendExecuteQuery(
        Transport.Connection connection,
        final QuerySearchRequest request,
        SearchTask task,
        ShardResponseReservation reservation,
        final ActionListener<SearchPhaseResult> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {
        final ActionListener<? super SearchPhaseResult> handler = responseWrapper != null
            ? responseWrapper.apply(connection, listener)
            : listener;
        transportService.sendChildRequest(
            connection,
            QUERY_ID_ACTION_NAME,
            countingRequestForConnection(request, connection, requestBytesConsumer),
            task,
            queryRequestOptions(task),
            new ConnectionCountingHandler<>(
                task,
                handler,
                countingReader(QuerySearchResult::new, resultBytesConsumer),
                connection,
                reservation
            )
        );
    }

    public void sendExecuteScrollQuery(
        Transport.Connection connection,
        final InternalScrollSearchRequest request,
        SearchTask task,
        final ActionListener<ScrollQuerySearchResult> listener
    ) {
        transportService.sendChildRequest(
            connection,
            QUERY_SCROLL_ACTION_NAME,
            request,
            task,
            new ConnectionCountingHandler<>(task, listener, ScrollQuerySearchResult::new, connection)
        );
    }

    public void sendExecuteRankFeature(
        Transport.Connection connection,
        final RankFeatureShardRequest request,
        SearchTask task,
        ShardResponseReservation reservation,
        final ActionListener<RankFeatureResult> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {
        transportService.sendChildRequest(
            connection,
            RANK_FEATURE_SHARD_ACTION_NAME,
            countingRequestForConnection(request, connection, requestBytesConsumer),
            task,
            queryRequestOptions(task),
            new ConnectionCountingHandler<>(
                task,
                listener,
                countingReader(RankFeatureResult::new, resultBytesConsumer),
                connection,
                reservation
            )
        );
    }

    public void sendExecuteScrollFetch(
        Transport.Connection connection,
        final InternalScrollSearchRequest request,
        SearchTask task,
        final ActionListener<ScrollQueryFetchSearchResult> listener
    ) {
        transportService.sendChildRequest(
            connection,
            QUERY_FETCH_SCROLL_ACTION_NAME,
            request,
            task,
            new ConnectionCountingHandler<>(task, listener, ScrollQueryFetchSearchResult::new, connection)
        );
    }

    /**
     * Sends a fetch request to retrieve documents from a data node.
     *
     * <p>This method decides between two fetch strategies:
     * <ul>
     *   <li><b>Chunked fetch</b>: Results are streamed back in chunks.</li>
     *   <li><b>Traditional fetch</b>: All results returned in a single response.</li>
     * </ul>
     *
     * <p>For chunked fetch, the request is routed through {@link TransportFetchPhaseCoordinationAction}
     * on the local (coordinator) node, which registers a response stream before forwarding to the data node.
     * The data node then streams chunks back via {@link TransportFetchPhaseResponseChunkAction}.
     *
     * @param connection        the transport connection to the data node
     * @param shardFetchRequest the fetch request containing doc IDs to retrieve
     * @param context           the search context for this async action
     * @param shardTarget       identifies the shard being fetched from
     * @param listener          callback for the fetch result
     * @param resultBytesConsumer     receives the decompressed byte count of the shard response
     */
    public void sendExecuteFetch(
        Transport.Connection connection,
        ShardFetchSearchRequest shardFetchRequest,
        AbstractSearchAsyncAction<?> context,
        SearchShardTarget shardTarget,
        ActionListener<FetchSearchResult> listener,
        LongConsumer resultBytesConsumer,
        LongConsumer requestBytesConsumer
    ) {
        SearchTask task = context.getTask();

        final TransportVersion dataNodeVersion = connection.getTransportVersion();
        boolean dataNodeSupports = dataNodeVersion.supports(CHUNKED_FETCH_DOC_ID_ORDER);
        boolean isCCSQuery = shardTarget.getClusterAlias() != null;
        boolean isScroll = context.getRequest().scroll() != null
            || (shardFetchRequest.getShardSearchRequest() != null && shardFetchRequest.getShardSearchRequest().scroll() != null);

        if (logger.isDebugEnabled()) {
            logger.debug(
                "FetchSearchPhase decision for shard {}: chunkEnabled={}, "
                    + "dataNodeSupports={}, dataNodeVersionId={}, CHUNKED_FETCH_DOC_ID_ORDER_id={}, "
                    + "targetNode={}, isCCSQuery={}, isScroll={}",
                shardTarget.getShardId(),
                searchService.fetchPhaseChunked(),
                dataNodeSupports,
                dataNodeVersion.id(),
                CHUNKED_FETCH_DOC_ID_ORDER.id(),
                connection.getNode(),
                isCCSQuery,
                isScroll
            );
        }

        // Determine if chunked fetch can be used for this request, checking
        // 1. Feature flag enabled
        // 2. Data node supports CHUNKED_FETCH_DOC_ID_ORDER transport version
        // 3. Not a cross-cluster search (CCS)
        // 4. Not a scroll operation
        if (searchService.fetchPhaseChunked() && dataNodeSupports && isCCSQuery == false && isScroll == false) {
            // Route through local TransportFetchPhaseCoordinationAction
            shardFetchRequest.setCoordinatingNode(context.getSearchTransport().transportService().getLocalNode());
            shardFetchRequest.setCoordinatingTaskId(task.getId());

            // Capture ThreadContext headers (security credentials etc.) to propagate
            // through the local coordination action. ThreadContext is thread-local and would be
            // lost when the coordination action executes on a different thread/executor.
            // This is required for authentication/authorization where applied.
            ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
            Map<String, String> headers = new HashMap<>(threadContext.getHeaders());

            Transport.Connection localConnection = transportService.getConnection(transportService.getLocalNode());
            // coordRequest is always routed to the local node. The consumers are carried as
            // non-serialized fields and applied inside doExecute when sending to the data node.
            var coordRequest = new TransportFetchPhaseCoordinationAction.Request(
                shardFetchRequest,
                connection.getNode(),
                headers,
                requestBytesConsumer,
                resultBytesConsumer,
                e -> context.failOnCoordinatorTrip(FetchSearchPhase.NAME, e),
                queryRequestOptions(task)
            );
            transportService.sendChildRequest(
                localConnection,
                TransportFetchPhaseCoordinationAction.TYPE.name(),
                coordRequest,
                task,
                TransportRequestOptions.EMPTY,
                new ActionListenerResponseHandler<>(
                    listener.<TransportFetchPhaseCoordinationAction.Response>map(TransportFetchPhaseCoordinationAction.Response::getResult)
                        .delegateResponse((l, e) -> {
                            takeFailedLoad(task);
                            l.onFailure(e);
                        }),
                    TransportFetchPhaseCoordinationAction.Response::new,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                )
            );
        } else {
            sendExecuteFetch(
                connection,
                FETCH_ID_ACTION_NAME,
                countingRequestForConnection(shardFetchRequest, connection, requestBytesConsumer),
                queryRequestOptions(task),
                task,
                context.newShardResponseReservation(FetchSearchPhase.NAME, ShardResponseReservation.FETCH_BREAKER_LABEL),
                listener,
                countingReader(FetchSearchResult::new, resultBytesConsumer)
            );
        }
    }

    public void sendExecuteFetchScroll(
        Transport.Connection connection,
        final ShardFetchRequest request,
        SearchTask task,
        final ActionListener<FetchSearchResult> listener
    ) {
        // Scroll reserves nothing. The data nodes have moved the cursor by then, so a client retrying the 429 of a trip would skip a page.
        sendExecuteFetch(
            connection,
            FETCH_ID_SCROLL_ACTION_NAME,
            request,
            TransportRequestOptions.EMPTY,
            task,
            null,
            listener,
            FetchSearchResult::new
        );
    }

    private void sendExecuteFetch(
        Transport.Connection connection,
        String action,
        final TransportRequest request,
        TransportRequestOptions options,
        SearchTask task,
        @Nullable ShardResponseReservation reservation,
        final ActionListener<FetchSearchResult> listener,
        Writeable.Reader<FetchSearchResult> reader
    ) {
        transportService.sendChildRequest(
            connection,
            action,
            request,
            task,
            options,
            new ConnectionCountingHandler<>(task, listener, reader, connection, reservation)
        );
    }

    /**
     * Used by {@link TransportSearchAction} to send the expand queries (field collapsing). Reserves nothing for the response, since
     * it goes to the local node and never arrives through the transport.
     */
    void sendExecuteMultiSearch(final MultiSearchRequest request, SearchTask task, final ActionListener<MultiSearchResponse> listener) {
        final Transport.Connection connection = transportService.getConnection(transportService.getLocalNode());
        transportService.sendChildRequest(
            connection,
            TransportMultiSearchAction.TYPE.name(),
            request,
            task,
            new ConnectionCountingHandler<>(null, listener, MultiSearchResponse::new, connection)
        );
    }

    public RemoteClusterService getRemoteClusterService() {
        return transportService.getRemoteClusterService();
    }

    /**
     * Return a map of nodeId to pending number of search requests.
     * This is a snapshot of the current pending search and not a live map.
     */
    public Map<String, Long> getPendingSearchRequests() {
        return new HashMap<>(clientConnections);
    }

    static class ScrollFreeContextRequest extends AbstractTransportRequest {
        private final ShardSearchContextId contextId;

        ScrollFreeContextRequest(ShardSearchContextId contextId) {
            this.contextId = Objects.requireNonNull(contextId);
        }

        ScrollFreeContextRequest(StreamInput in) throws IOException {
            super(in);
            contextId = new ShardSearchContextId(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            contextId.writeTo(out);
        }

        public ShardSearchContextId id() {
            return this.contextId;
        }

    }

    /**
     * Names the shard of each reader, as a shard search does.
     */
    static class RenewContextsRequest extends AbstractTransportRequest {
        private final Map<ShardId, ShardSearchContextId> readers;
        private final TimeValue keepAlive;

        RenewContextsRequest(Map<ShardId, ShardSearchContextId> readers, TimeValue keepAlive) {
            this.readers = readers;
            this.keepAlive = keepAlive;
        }

        RenewContextsRequest(StreamInput in) throws IOException {
            super(in);
            readers = in.readImmutableMap(ShardId::new, ShardSearchContextId::new);
            keepAlive = in.readTimeValue();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeMap(readers, StreamOutput::writeWriteable, StreamOutput::writeWriteable);
            out.writeTimeValue(keepAlive);
        }
    }

    static class RenewContextsResponse extends TransportResponse {
        private final int renewed;

        RenewContextsResponse(int renewed) {
            this.renewed = renewed;
        }

        RenewContextsResponse(StreamInput in) throws IOException {
            renewed = in.readVInt();
        }

        int renewed() {
            return renewed;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(renewed);
        }
    }

    private static class ClearScrollContextsRequest extends AbstractTransportRequest {
        ClearScrollContextsRequest() {}

        ClearScrollContextsRequest(StreamInput in) throws IOException {
            super(in);
        }
    }

    public static class SearchFreeContextResponse extends TransportResponse {

        private static final SearchFreeContextResponse FREED = new SearchFreeContextResponse(true);
        private static final SearchFreeContextResponse NOT_FREED = new SearchFreeContextResponse(false);

        private final boolean freed;

        static SearchFreeContextResponse readFrom(StreamInput in) throws IOException {
            return of(in.readBoolean());
        }

        static SearchFreeContextResponse of(boolean freed) {
            return freed ? FREED : NOT_FREED;
        }

        private SearchFreeContextResponse(boolean freed) {
            this.freed = freed;
        }

        public boolean isFreed() {
            return freed;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeBoolean(freed);
        }
    }

    public static void registerRequestHandler(
        TransportService transportService,
        SearchService searchService,
        NamedWriteableRegistry namedWriteableRegistry,
        Settings settings
    ) {
        final TransportRequestHandler<ScrollFreeContextRequest> freeContextHandler = (request, channel, task) -> {
            boolean freed = searchService.freeReaderContext(request.id());
            logger.trace("releasing search context [{}], [{}]", request.id(), freed);
            channel.sendResponse(SearchFreeContextResponse.of(freed));
        };
        final Executor freeContextExecutor = searchService.getFreeContextExecutor();
        transportService.registerRequestHandler(
            FREE_CONTEXT_SCROLL_ACTION_NAME,
            freeContextExecutor,
            ScrollFreeContextRequest::new,
            freeContextHandler
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            FREE_CONTEXT_SCROLL_ACTION_NAME,
            false,
            SearchFreeContextResponse::readFrom,
            namedWriteableRegistry
        );

        // TODO: remove this handler once the lowest compatible version stops using it
        transportService.registerRequestHandler(FREE_CONTEXT_ACTION_NAME, freeContextExecutor, in -> {
            var res = new ScrollFreeContextRequest(in);
            // this handler exists for BwC purposes only, we don't need the original indices to free the context
            OriginalIndices.readOriginalIndices(in);
            return res;
        }, freeContextHandler);
        TransportActionProxy.registerProxyAction(
            transportService,
            FREE_CONTEXT_ACTION_NAME,
            false,
            SearchFreeContextResponse::readFrom,
            namedWriteableRegistry
        );

        transportService.registerRequestHandler(
            MARK_CONTEXT_RELOCATING_ACTION_NAME,
            freeContextExecutor,
            ScrollFreeContextRequest::new,
            (request, channel, task) -> {
                boolean marked = searchService.markContextAsRelocating(request.id());
                logger.trace("marking search context [{}] as relocating, found=[{}]", request.id(), marked);
                channel.sendResponse(SearchFreeContextResponse.of(marked));
            }
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            MARK_CONTEXT_RELOCATING_ACTION_NAME,
            false,
            SearchFreeContextResponse::readFrom,
            namedWriteableRegistry
        );

        // releasing a reader can close it, so this runs where the contexts are freed
        transportService.registerRequestHandler(
            RENEW_CONTEXTS_ACTION_NAME,
            freeContextExecutor,
            RenewContextsRequest::new,
            (request, channel, task) -> {
                int renewed = 0;
                for (Map.Entry<ShardId, ShardSearchContextId> reader : request.readers.entrySet()) {
                    if (searchService.renewPointInTimeReader(reader.getKey(), reader.getValue(), request.keepAlive)) {
                        renewed++;
                    }
                }
                channel.sendResponse(new RenewContextsResponse(renewed));
            }
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            RENEW_CONTEXTS_ACTION_NAME,
            false,
            RenewContextsResponse::new,
            namedWriteableRegistry
        );

        transportService.registerRequestHandler(
            CLEAR_SCROLL_CONTEXTS_ACTION_NAME,
            freeContextExecutor,
            ClearScrollContextsRequest::new,
            (request, channel, task) -> {
                searchService.freeAllScrollContexts();
                channel.sendResponse(ActionResponse.Empty.INSTANCE);
            }
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            CLEAR_SCROLL_CONTEXTS_ACTION_NAME,
            false,
            (in) -> ActionResponse.Empty.INSTANCE,
            namedWriteableRegistry
        );

        transportService.registerRequestHandler(
            DFS_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            ShardSearchRequest::new,
            (request, channel, task) -> searchService.executeDfsPhase(
                request,
                (SearchShardTask) task,
                new ChannelActionListener<>(channel, searchService.getCircuitBreaker())
            )
        );
        // The proxies relay the responses of the shard actions below, so they charge them to the request breaker as the handlers do
        TransportActionProxy.registerProxyAction(
            transportService,
            DFS_ACTION_NAME,
            true,
            DfsSearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            QUERY_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            ShardSearchRequest::new,
            (request, channel, task) -> searchService.executeQueryPhase(
                request,
                (SearchShardTask) task,
                channelListener(transportService, channel, searchService.getCircuitBreaker())
            )
        );
        TransportActionProxy.registerProxyActionWithDynamicResponseType(
            transportService,
            QUERY_ACTION_NAME,
            true,
            (request) -> ((ShardSearchRequest) request).numberOfShards() == 1 ? QueryFetchSearchResult::new : QuerySearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            QUERY_ID_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            QuerySearchRequest::new,
            (request, channel, task) -> searchService.executeQueryPhase(
                request,
                (SearchShardTask) task,
                new ChannelActionListener<>(channel, searchService.getCircuitBreaker()),
                channel.getVersion()
            )
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            QUERY_ID_ACTION_NAME,
            true,
            QuerySearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            QUERY_SCROLL_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            InternalScrollSearchRequest::new,
            (request, channel, task) -> searchService.executeQueryPhase(
                request,
                (SearchShardTask) task,
                new ChannelActionListener<>(channel, searchService.getCircuitBreaker()),
                channel.getVersion()
            )
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            QUERY_SCROLL_ACTION_NAME,
            true,
            ScrollQuerySearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            QUERY_FETCH_SCROLL_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            InternalScrollSearchRequest::new,
            (request, channel, task) -> searchService.executeFetchPhase(
                request,
                (SearchShardTask) task,
                channelListener(transportService, channel, searchService.getCircuitBreaker())
            )
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            QUERY_FETCH_SCROLL_ACTION_NAME,
            true,
            ScrollQueryFetchSearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        final TransportRequestHandler<RankFeatureShardRequest> rankShardFeatureRequest = (request, channel, task) -> searchService
            .executeRankFeaturePhase(
                request,
                (SearchShardTask) task,
                new ChannelActionListener<>(channel, searchService.getCircuitBreaker())
            );
        transportService.registerRequestHandler(
            RANK_FEATURE_SHARD_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            RankFeatureShardRequest::new,
            rankShardFeatureRequest
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            RANK_FEATURE_SHARD_ACTION_NAME,
            true,
            RankFeatureResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        /**
         * Handler for fetch requests on the data node side.
         *
         * <p>When chunked fetch is used, creates a {@link FetchPhaseResponseChunk.Writer} that
         * sends chunks back to the coordinator via {@link TransportFetchPhaseResponseChunkAction}.
         * The writer preserves the ThreadContext to maintain security headers across async chunk sends.
         */
        final TransportRequestHandler<ShardFetchRequest> shardFetchRequestHandler = (request, channel, task) -> {
            boolean fetchPhaseChunkedEnabled = searchService.fetchPhaseChunked();
            boolean hasCoordinator = request instanceof ShardFetchSearchRequest fetchSearchReq
                && fetchSearchReq.getCoordinatingNode() != null;

            TransportVersion channelVersion = channel.getVersion();
            boolean versionSupported = channelVersion.supports(CHUNKED_FETCH_DOC_ID_ORDER);

            // Check if we can connect to the coordinator (CCS detection)
            boolean canConnectToCoordinator = false;
            boolean coordinatorSupportsChunkedFetch = false;
            if (hasCoordinator) {
                ShardFetchSearchRequest fetchSearchReq = (ShardFetchSearchRequest) request;
                DiscoveryNode coordinatorNode = fetchSearchReq.getCoordinatingNode();
                canConnectToCoordinator = transportService.nodeConnected(coordinatorNode);

                if (canConnectToCoordinator) {
                    try {
                        Transport.Connection coordConnection = transportService.getConnection(coordinatorNode);
                        coordinatorSupportsChunkedFetch = coordConnection.getTransportVersion().supports(CHUNKED_FETCH_DOC_ID_ORDER);
                    } catch (Exception e) {
                        coordinatorSupportsChunkedFetch = false;
                    }
                }
            }

            if (logger.isDebugEnabled()) {
                logger.debug(
                    "CHUNKED_FETCH decision: enabled={}, versionSupported={}, hasCoordinator={}, "
                        + "canConnectToCoordinator={}, channelVersion={}",
                    fetchPhaseChunkedEnabled,
                    versionSupported,
                    hasCoordinator,
                    canConnectToCoordinator,
                    channelVersion
                );
            }

            FetchPhaseResponseChunk.Writer chunkWriter = null;

            // Decides whether to use chunked or traditional fetch based on:
            // 1. Feature flag enabled on this node (fetchPhaseChunkedEnabled)
            // 2. Channel transport version supports chunked fetch (versionSupported)
            // 3. Request includes coordinator node info (hasCoordinator) - set by coordinator when using chunked path
            // 4. Can establish connection back to coordinator (canConnectToCoordinator) - fails for CCS scenarios
            // 5. Coordinator's connection supports chunked fetch version (coordinatorSupportsChunkedFetch)
            //
            // Double-checking here (already checked on coordinator side) ensures compatibility when
            // coordinator and data node have different feature flag states or versions.
            if (fetchPhaseChunkedEnabled && versionSupported && coordinatorSupportsChunkedFetch) {
                ShardFetchSearchRequest fetchSearchReq = (ShardFetchSearchRequest) request;
                final CircuitBreaker breaker = searchService.getCircuitBreaker();
                // A coordinator on this node reads the hits as slices of the chunk pages and charges them itself, so the pages are not
                // charged here. Each chunk is uncharged until the coordinator charges it, normally right after it is built, so at most the
                // target chunk size plus one hit per chunk. The last chunk is the exception: it waits for the shard's result before the
                // coordinator sees it, so it is charged while held.
                final boolean localCoordinator = transportService.getLocalNode().equals(fetchSearchReq.getCoordinatingNode());

                // Capture the current ThreadContext to preserve authentication headers
                final Supplier<ThreadContext.StoredContext> contextSupplier = transportService.getThreadPool()
                    .getThreadContext()
                    .newRestorableContext(true);

                // Create chunk writer that provides both sending and buffer allocation. Each chunk is sent to the coordinator's
                // TransportFetchPhaseResponseChunkAction endpoint. The coordinator accumulates chunks in a FetchPhaseResponseStream and
                // sends ACKs.
                chunkWriter = new FetchPhaseResponseChunk.Writer() {
                    @Override
                    public void writeResponseChunk(FetchPhaseResponseChunk responseChunk, ActionListener<Void> listener) {
                        ReleasableBytesReference bytesToSend = null;
                        // Restore the ThreadContext before sending the chunk
                        try (ThreadContext.StoredContext ignored = contextSupplier.get()) {
                            Transport.Connection connection = transportService.getConnection(fetchSearchReq.getCoordinatingNode());
                            bytesToSend = responseChunk.toReleasableBytesReference(fetchSearchReq.getCoordinatingTaskId());
                            BytesTransportRequest request = new BytesTransportRequest(bytesToSend, connection.getTransportVersion());

                            final ReleasableBytesReference bytesRef = bytesToSend;
                            bytesToSend = null;

                            transportService.sendChildRequest(
                                connection,
                                TransportFetchPhaseResponseChunkAction.ZERO_COPY_ACTION_NAME,
                                request,
                                task,
                                TransportRequestOptions.EMPTY,
                                new ActionListenerResponseHandler<>(
                                    ActionListener.releaseBefore(bytesRef, listener.map(r -> null)),
                                    in -> ActionResponse.Empty.INSTANCE,
                                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                                )
                            );
                        } catch (Exception e) {
                            Releasables.closeWhileHandlingException(bytesToSend);
                            listener.onFailure(e);
                        }
                    }

                    @Override
                    public RecyclerBytesStreamOutput newNetworkBytesStream() {
                        return transportService.newNetworkBytesStream(localCoordinator ? null : breaker);
                    }

                    @Override
                    public ReleasableBytesReference holdLastChunk(ReleasableBytesReference bytes) {
                        return localCoordinator ? chargeHeldChunk(bytes, breaker) : bytes;
                    }
                };
            }
            // The whole response is serialized in one piece, for a classic fetch, which every scroll takes, and for the final response
            // of a chunked one. It stays in memory until it is written, so it is charged to the request breaker until then.
            ActionListener<FetchSearchResult> responseListener = new ChannelActionListener<>(channel, searchService.getCircuitBreaker());
            // The coordinator asked for a chunked fetch but this node does a classic one. Older coordinators build the shard
            // result from lastChunkBytes only, so also serialize the hits there in the format that coordinator reads.
            if (hasCoordinator && chunkWriter == null) {
                final TransportVersion bwcVersion = channelVersion;
                responseListener = responseListener.map(result -> {
                    // The result is borrowed: the search service releases it once this listener completes, even if this throws
                    populateBwcLastChunkBytes(
                        result,
                        bwcVersion,
                        () -> transportService.newNetworkBytesStream(searchService.getCircuitBreaker())
                    );
                    return result;
                });
            }
            searchService.executeFetchPhase(request, (SearchShardTask) task, chunkWriter, responseListener);
        };

        transportService.registerRequestHandler(
            FETCH_ID_SCROLL_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            ShardFetchRequest::new,
            shardFetchRequestHandler
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            FETCH_ID_SCROLL_ACTION_NAME,
            true,
            FetchSearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            FETCH_ID_ACTION_NAME,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            true,
            true,
            ShardFetchSearchRequest::new,
            shardFetchRequestHandler
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            FETCH_ID_ACTION_NAME,
            true,
            FetchSearchResult::new,
            namedWriteableRegistry,
            searchService.getCircuitBreaker()
        );

        transportService.registerRequestHandler(
            QUERY_CAN_MATCH_NODE_NAME,
            transportService.getThreadPool().executor(ThreadPool.Names.SEARCH_COORDINATION),
            CanMatchNodeRequest::new,
            (request, channel, task) -> searchService.canMatch(request, new ChannelActionListener<>(channel))
        );
        TransportActionProxy.registerProxyAction(
            transportService,
            QUERY_CAN_MATCH_NODE_NAME,
            true,
            CanMatchNodeResponse::new,
            namedWriteableRegistry
        );
    }

    /**
     * Serializes a classic fetch's hits into lastChunkBytes for coordinators that build the shard result from those bytes only
     * and ignore FetchSearchResult.hits. Coordinators that support {@code CHUNKED_FETCH_DOC_ID_ORDER} read a vInt position before
     * each hit; older ones read the hits alone. Classic fetch returns hits in request order, so a hit's position is its index.
     *
     * <p>The bytes are a second copy of the hits, held until the result is released, whether the coordinator is on this node or on
     * another one. They are written to a stream from {@code newStream}, which is expected to charge the request breaker as it grows, so
     * that a trip stops the copy early, and the charge is released with the bytes. A trip leaves the result without them, and the stream
     * releases what it had charged.
     *
     * @param newStream creates the breaker-charged stream the hits are written to
     */
    static void populateBwcLastChunkBytes(
        FetchSearchResult result,
        TransportVersion transportVersion,
        Supplier<RecyclerBytesStreamOutput> newStream
    ) throws IOException {
        SearchHit[] hits = result.hits().getHits();
        if (hits.length == 0) {
            return;
        }
        final boolean withPositions = transportVersion.supports(CHUNKED_FETCH_DOC_ID_ORDER);
        try (RecyclerBytesStreamOutput out = newStream.get()) {
            out.setTransportVersion(transportVersion);
            for (int i = 0; i < hits.length; i++) {
                if (withPositions) {
                    out.writeVInt(i);
                }
                hits[i].writeTo(out);
            }
            result.setLastChunkSequenceStart(0);
            result.setLastChunkBytes(out.moveToBytesReference(), hits.length);
        }
    }

    /**
     * Charges a held last chunk written for a coordinator on this node until its pages are freed. The coordinator's hits keep slices of
     * the pages, so once it charges them too the chunk is counted twice until it releases them, at most one chunk per shard. A trip here
     * is a shard failure, like the other data-side fetch charges.
     */
    // package-private for testing
    static ReleasableBytesReference chargeHeldChunk(ReleasableBytesReference bytes, CircuitBreaker breaker) {
        final long size = bytes.length();
        breaker.addEstimateBytesAndMaybeBreak(size, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
        return new ReleasableBytesReference(bytes, () -> Releasables.close(bytes, () -> breaker.addWithoutBreaking(-size)));
    }

    /**
     * Returns a connection to the given node on the provided cluster. If the cluster alias is <code>null</code> the node will be resolved
     * against the local cluster.
     *
     * @param clusterAlias the cluster alias the node should be resolved against
     * @param node         the node to resolve
     * @return a connection to the given node belonging to the cluster with the provided alias.
     */
    public Transport.Connection getConnection(@Nullable String clusterAlias, DiscoveryNode node) {
        if (clusterAlias == null) {
            return transportService.getConnection(node);
        } else {
            return transportService.getRemoteClusterService().getConnection(node, clusterAlias);
        }
    }

    /**
     * Wraps {@code request} in an {@link AbstractTransportRequest} that measures serialized bytes via
     * {@link StreamOutput#position()} delta and reports them to {@code requestBytesConsumer}. For local
     * connections {@code writeTo} is never called by the transport layer, so the original request
     * is returned unwrapped — byte counting is silently skipped for same-JVM sends.
     */
    AbstractTransportRequest countingRequestForConnection(
        AbstractTransportRequest request,
        Transport.Connection connection,
        LongConsumer requestBytesConsumer
    ) {
        if (connection.getNode().equals(transportService.getLocalNode())) {
            // skip counting bytes written for local connections
            return request;
        }
        return countingRequest(request, requestBytesConsumer);
    }

    /**
     * Wraps {@code request} so that {@code requestBytesConsumer} is called with the number of bytes
     * written when {@link AbstractTransportRequest#writeTo} is invoked.
     */
    public static AbstractTransportRequest countingRequest(AbstractTransportRequest request, LongConsumer requestBytesConsumer) {
        return new AbstractTransportRequest() {
            @Override
            public void setParentTask(String parentTaskNodeId, long parentTaskId) {
                request.setParentTask(parentTaskNodeId, parentTaskId);
            }

            @Override
            public TaskId getParentTask() {
                return request.getParentTask();
            }

            @Override
            public void remoteAddress(InetSocketAddress remoteAddress) {
                request.remoteAddress(remoteAddress);
            }

            @Override
            public InetSocketAddress remoteAddress() {
                return request.remoteAddress();
            }

            @Override
            public void setRequestId(long requestId) {
                request.setRequestId(requestId);
            }

            @Override
            public long getRequestId() {
                return request.getRequestId();
            }

            @Override
            public AbstractTransportRequest copyFieldsFrom(AbstractTransportRequest other) {
                return request.copyFieldsFrom(other);
            }

            @Override
            public void writeTo(StreamOutput out) throws IOException {
                long before = out.position();
                request.writeTo(out);
                requestBytesConsumer.accept(out.position() - before);
            }
        };
    }

    /**
     * Wraps a {@link Writeable.Reader} to count the bytes read during deserialization and report them
     * to {@code resultBytesConsumer}. The consumer is called with the total bytes read once the reader returns.
     * Relies on {@link StreamInput#available()} returning the exact remaining byte count, which holds for
     * all buffered transport implementations.
     */
    public static <T> Writeable.Reader<T> countingReader(Writeable.Reader<T> reader, LongConsumer resultBytesConsumer) {
        return in -> {
            long before = in.available();
            T result = reader.read(in);
            resultBytesConsumer.accept(before - in.available());
            return result;
        };
    }

    /**
     * Takes the load of the shards that failed, see {@link FailedSearchLoadHeader}, and gives it to {@code task}. Done on the thread
     * of the failure so that the header does not reach the client.
     */
    void takeFailedLoad(@Nullable SearchTask task) {
        SearchLoadMetrics load = FailedSearchLoadHeader.take(transportService.getThreadPool().getThreadContext());
        if (task != null) {
            task.addFailedShardLoad(load);
        }
    }

    private final class ConnectionCountingHandler<Response extends TransportResponse> extends ActionListenerResponseHandler<Response> {
        private final String nodeId;
        @Nullable
        private final SearchTask task;
        @Nullable
        private final ShardResponseReservation reservation;

        ConnectionCountingHandler(
            @Nullable final SearchTask task,
            final ActionListener<? super Response> listener,
            final Writeable.Reader<Response> responseReader,
            final Transport.Connection connection
        ) {
            this(task, listener, responseReader, connection, null);
        }

        ConnectionCountingHandler(
            @Nullable final SearchTask task,
            final ActionListener<? super Response> listener,
            final Writeable.Reader<Response> responseReader,
            final Transport.Connection connection,
            @Nullable final ShardResponseReservation reservation
        ) {
            super(listener, responseReader, TransportResponseHandler.TRANSPORT_WORKER);
            this.nodeId = connection.getNode().getId();
            this.task = task;
            this.reservation = reservation;
            // Increment the number of connections for this node by one
            clientConnections.compute(nodeId, (id, conns) -> conns == null ? 1 : conns + 1);
        }

        @Override
        public Releasable reserveResponseBytes(int bytes) {
            return reservation == null ? NO_RESERVATION : reservation.reserve(bytes);
        }

        @Override
        public void handleResponse(Response response) {
            super.handleResponse(response);
            decConnectionCount();
        }

        @Override
        public void handleException(TransportException e) {
            takeFailedLoad(task);
            if (reservation != null) {
                // The listener then gets the trip too, and must not count it as a shard failure.
                reservation.reportTrip(e);
            }
            super.handleException(e);
            decConnectionCount();
        }

        // Decrement the number of connections or remove it entirely if there are no more connections
        // We need to remove the entry here so we don't leak when nodes go away forever
        private void decConnectionCount() {
            assert assertNodePresent();
            clientConnections.computeIfPresent(nodeId, (id, conns) -> conns == 1 ? null : conns - 1);
        }

        private boolean assertNodePresent() {
            var conns = clientConnections.get(nodeId);
            assert conns != null : "number of connections for " + nodeId + " is null, but should be an integer";
            assert conns >= 1 : "number of connections for " + nodeId + " should be >= 1 but was " + conns;
            // Always return true, there is additional asserting here, the boolean is just so this
            // can be skipped when assertions are not enabled
            return true;
        }
    }

    /**
     * Returns a listener that serializes responses to bytes on the network path.
     *
     * <p>On the <b>network path</b>, the response is serialized into bytes using a
     * circuit-breaker-aware stream and sent as a {@link BytesTransportResponse}.
     *
     * <p>On the <b>direct (same-node) path</b> the response is forwarded as-is.
     *
     * <p>Circuit-breaker accounting for response objects is handled by the caller.
     */
    static <T extends TransportResponse> ActionListener<T> channelListener(
        TransportService transportService,
        TransportChannel channel,
        @Nullable CircuitBreaker circuitBreaker
    ) {
        if (isDirectResponseChannel(channel)) {
            return new ChannelActionListener<>(channel);
        }
        return new NetworkPathListener<>(transportService, channel, circuitBreaker);
    }

    private static boolean isDirectResponseChannel(TransportChannel channel) {
        if (channel instanceof TaskTransportChannel ttc) {
            channel = ttc.getChannel();
        }
        return TransportService.isDirectResponseChannel(channel);
    }

    /**
     * Serializes the response into a {@link BytesTransportResponse} while keeping the breaker-accounted
     * bytes alive for the response lifecycle. Captures the transport version from the channel at
     * construction time and reuses it for serialization and the response metadata.
     */
    private static class NetworkPathListener<T extends TransportResponse> implements ActionListener<T> {
        private final TransportService transportService;
        private final TransportVersion transportVersion;
        private final ChannelActionListener<BytesTransportResponse> channelListener;
        @Nullable
        private final CircuitBreaker circuitBreaker;

        NetworkPathListener(TransportService transportService, TransportChannel channel, @Nullable CircuitBreaker circuitBreaker) {
            this.transportService = transportService;
            this.transportVersion = channel.getVersion();
            this.channelListener = new ChannelActionListener<>(channel);
            this.circuitBreaker = circuitBreaker;
        }

        @Override
        public void onResponse(T response) {
            // The bytes reference keeps breaker-accounted bytes; the stream output closes after serialization.
            final ReleasableBytesReference bytesRef;
            try (var out = transportService.newNetworkBytesStream(circuitBreaker)) {
                out.setTransportVersion(transportVersion);
                response.writeTo(out);
                bytesRef = out.moveToBytesReference();
            } catch (Exception e) {
                // Propagate to caller so wrapFailureListener in SearchService can free the reader context.
                throw ExceptionsHelper.convertToRuntime(e);
            }
            // respondAndRelease releases the bytes once the transport layer completes.
            ActionListener.respondAndRelease(channelListener, new BytesTransportResponse(bytesRef, transportVersion));
        }

        @Override
        public void onFailure(Exception e) {
            channelListener.onFailure(e);
        }
    }

    public void cancelSearchTask(SearchTask task, String reason) {
        CancelTasksRequest req = new CancelTasksRequest().setTargetTaskId(new TaskId(client.getLocalNodeId(), task.getId()))
            .setReason("Fatal failure during search: " + reason);
        // force the origin to execute the cancellation as a system user
        new OriginSettingClient(client, TransportGetTaskAction.TASKS_ORIGIN).admin().cluster().cancelTasks(req, ActionListener.noop());
    }
}
