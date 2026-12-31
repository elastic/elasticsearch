/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.action.search;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.RescoreDocIds;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.dfs.DfsSearchResult;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.QueryFetchSearchResult;
import org.elasticsearch.search.fetch.ScrollQueryFetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchRequest;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.InternalScrollSearchRequest;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.ScrollQuerySearchResult;
import org.elasticsearch.search.rank.feature.RankFeatureResult;
import org.elasticsearch.search.rank.feature.RankFeatureShardRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.BytesTransportResponse;
import org.elasticsearch.transport.RequestHandlerRegistry;
import org.elasticsearch.transport.TestProxyConnections;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.search.fetch.chunk.TransportFetchPhaseCoordinationAction.CHUNKED_FETCH_DOC_ID_ORDER;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SearchTransportServiceTests extends ESTestCase {

    /** A shard request route whose response handler reserves and reports trips. */
    private interface TripRoute {
        /**
         * Sends a request over {@code service} with a reservation against {@code breaker}, and returns what the search got told of a trip.
         */
        Supplier<Throwable> send(
            SearchTransportService service,
            Transport.Connection connection,
            CircuitBreaker breaker,
            Consumer<Exception> onFailure
        );
    }

    /**
     * The handler of every shard request route except scroll charges the response's pieces to the reservation it is given while they
     * arrive, and reports a trip to the search before failing the listener.
     */
    public void testShardResponseHandlersReserveAndReportTripWhileArriving() {
        for (Map.Entry<String, TripRoute> route : shardResponseRoutes().entrySet()) {
            CircuitBreaker breaker = newLimitedBreaker(ShardResponseReservationTests.TRIPPING_LIMIT);
            AtomicReference<TransportResponseHandler<?>> handler = new AtomicReference<>();
            SearchTransportService service = newHandlerCapturingService(handler);
            List<Exception> failures = new ArrayList<>();
            AtomicReference<Supplier<Throwable>> reportedTrip = new AtomicReference<>();
            // The listener guards on the trip, so the search must have it by the time the listener fails
            List<Throwable> reportedWhenFailed = new ArrayList<>();

            reportedTrip.set(
                route.getValue().send(service, new SearchAsyncActionTests.MockConnection(DiscoveryNodeUtils.create("node")), breaker, e -> {
                    reportedWhenFailed.add(reportedTrip.get().get());
                    failures.add(e);
                })
            );
            assertNotNull(route.getKey(), handler.get());

            Releasable piece = handler.get().reserveResponseBytes(40);
            assertThat(route.getKey(), breaker.getUsed(), equalTo(40L));
            piece.close();
            assertThat(route.getKey(), breaker.getUsed(), equalTo(0L));

            CircuitBreakingException trip = ShardResponseReservationTests.tripWhileArriving(handler.get());
            assertThat(route.getKey(), reportedTrip.get().get(), sameInstance(trip));
            assertThat(route.getKey(), reportedWhenFailed, contains(sameInstance(trip)));
            assertThat(route.getKey(), failures, hasSize(1));
            assertThat(route.getKey(), ExceptionsHelper.unwrap(failures.getFirst(), CircuitBreakingException.class), sameInstance(trip));
        }
    }

    /**
     * Through a gateway node, the routes whose response names a reader context the coordinator doesn't know yet charge nothing while it
     * arrives, since a trip would leave that context to the reaper. The other routes still charge.
     * {@link #testShardResponseHandlersReserveAndReportTripWhileArriving} is the control, over a direct connection.
     */
    public void testOnlyResponsesNamingKnownContextsChargeThroughGateway() {
        Set<String> uncharged = Set.of("dfs", "query");
        Transport.Connection gateway = new SearchAsyncActionTests.MockConnection(DiscoveryNodeUtils.create("gateway"));
        Transport.Connection proxied = TestProxyConnections.newProxyConnection(gateway, DiscoveryNodeUtils.create("node"));
        for (Map.Entry<String, TripRoute> route : shardResponseRoutes().entrySet()) {
            CircuitBreaker breaker = newLimitedBreaker(ShardResponseReservationTests.TRIPPING_LIMIT);
            AtomicReference<TransportResponseHandler<?>> handler = new AtomicReference<>();
            SearchTransportService service = newHandlerCapturingService(handler);

            route.getValue().send(service, proxied, breaker, e -> fail(route.getKey() + " must not fail"));
            assertNotNull(route.getKey(), handler.get());

            Releasable piece = handler.get().reserveResponseBytes(40);
            assertThat(route.getKey(), breaker.getUsed(), equalTo(uncharged.contains(route.getKey()) ? 0L : 40L));
            piece.close();
        }
    }

    private static Map<String, TripRoute> shardResponseRoutes() {
        // The transport is captured rather than run, so the requests are never serialized and can be mocks
        Map<String, TripRoute> routes = new LinkedHashMap<>();
        routes.put(
            "dfs",
            reserving((s, c, r, f) -> s.sendExecuteDfs(c, mock(ShardSearchRequest.class), null, r, failing(f), l -> {}, l -> {}))
        );
        routes.put(
            "query",
            reserving((s, c, r, f) -> s.sendExecuteQuery(c, mock(ShardSearchRequest.class), null, r, failing(f), l -> {}, l -> {}))
        );
        routes.put(
            "query by id",
            reserving((s, c, r, f) -> s.sendExecuteQuery(c, mock(QuerySearchRequest.class), null, r, failing(f), l -> {}, l -> {}))
        );
        routes.put(
            "rank feature",
            reserving(
                (s, c, r, f) -> s.sendExecuteRankFeature(c, mock(RankFeatureShardRequest.class), null, r, failing(f), l -> {}, l -> {})
            )
        );
        // The fetch phase builds its reservation from the search, so a trip fails the search through it
        routes.put("fetch", (service, connection, breaker, onFailure) -> {
            MockSearchPhaseContext context = new MockSearchPhaseContext(1, breaker);
            context.results.close();
            service.sendExecuteFetch(
                connection,
                mock(ShardFetchSearchRequest.class),
                context,
                new SearchShardTarget(connection.getNode().getId(), new ShardId("idx", "_na_", 0), null),
                failing(onFailure),
                l -> {},
                l -> {}
            );
            return context.phaseFailure::get;
        });

        return routes;
    }

    /** A service whose requests are captured rather than sent, so that a test can drive the handler of the last one. */
    private static SearchTransportService newHandlerCapturingService(AtomicReference<TransportResponseHandler<?>> handler) {
        return newHandlerCapturingService(handler, new AtomicReference<>(), null);
    }

    /**
     * Same as {@link #newHandlerCapturingService(AtomicReference)}, and also captures the options of the last request, with
     * {@code requestBreaker} as the request breaker of the search service.
     */
    private static SearchTransportService newHandlerCapturingService(
        AtomicReference<TransportResponseHandler<?>> handler,
        AtomicReference<TransportRequestOptions> options,
        @Nullable CircuitBreaker requestBreaker
    ) {
        var transportService = mock(TransportService.class);
        // Failed responses take the failed load header off the thread context
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(transportService.getThreadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            options.set(invocation.getArgument(4));
            handler.set(invocation.getArgument(5));
            return null;
        }).when(transportService).sendChildRequest(any(Transport.Connection.class), any(), any(), any(), any(), any());
        SearchTransportService service = new SearchTransportService(transportService, null, (connection, listener) -> listener);
        // Only asked whether fetch is chunked, and the classic fetch route is the one under test
        SearchService searchService = mock(SearchService.class);
        when(searchService.fetchPhaseChunked()).thenReturn(false);
        when(searchService.getCircuitBreaker()).thenReturn(requestBreaker);
        service.setSearchService(searchService);
        return service;
    }

    /**
     * One handler serves both fetch actions. A scroll never takes the chunked branch, so the classic branch serializes the whole shard
     * result on the network path, and that serialized response sits in the transport write queue until it is written. It must be charged
     * to the request breaker until then (#171535), as the query handlers charge theirs. So must the other shard responses that are
     * serialized the same way: the query rounds of a DFS search and of a scroll, the DFS phase itself, and the rank feature phase.
     */
    public void testShardFetchAndQueryResponsesAreChargedToRequestBreaker() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        try {
            TrackingCircuitBreaker requestBreaker = new TrackingCircuitBreaker();
            // Mocked because the handler only asks it for the breaker and the chunked flag, and to run the fetch, which here answers at
            // once
            SearchService searchService = mock(SearchService.class);
            when(searchService.fetchPhaseChunked()).thenReturn(false);
            when(searchService.getCircuitBreaker()).thenReturn(requestBreaker);
            when(searchService.getFreeContextExecutor()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
            // The results the mocked search service answers with. The real one releases them once the response is sent.
            List<TransportResponse> mockResults = new CopyOnWriteArrayList<>();
            doAnswer(invocation -> {
                ActionListener<FetchSearchResult> listener = invocation.getArgument(3);
                // The proxies serialize the results they relay for the caller, so the results must be complete
                FetchSearchResult fetchResult = new FetchSearchResult(
                    new ShardSearchContextId("test", 1L),
                    new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
                );
                fetchResult.shardResult(new SearchHits(new SearchHit[0], new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0F), null);
                listener.onResponse(tracked(mockResults, fetchResult));
                return null;
            }).when(searchService).executeFetchPhase(any(ShardFetchRequest.class), any(), any(), any());
            doAnswer(invocation -> {
                ActionListener<QuerySearchResult> listener = invocation.getArgument(2);
                listener.onResponse(tracked(mockResults, new QuerySearchResult()));
                return null;
            }).when(searchService).executeQueryPhase(any(QuerySearchRequest.class), any(), any(), any());
            doAnswer(invocation -> {
                ActionListener<ScrollQuerySearchResult> listener = invocation.getArgument(2);
                listener.onResponse(
                    tracked(
                        mockResults,
                        new ScrollQuerySearchResult(
                            new QuerySearchResult(),
                            new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
                        )
                    )
                );
                return null;
            }).when(searchService).executeQueryPhase(any(InternalScrollSearchRequest.class), any(), any(), any());
            ShardSearchContextId dfsContextId = new ShardSearchContextId("test", 1L);
            SearchShardTarget shardTarget = new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null);
            ShardSearchRequest shardSearchRequest = new ShardSearchRequest(shardTarget.getShardId(), 0L, AliasFilter.EMPTY);
            doAnswer(invocation -> {
                ActionListener<SearchPhaseResult> listener = invocation.getArgument(2);
                listener.onResponse(
                    tracked(
                        mockResults,
                        new DfsSearchResult(dfsContextId, shardTarget, shardSearchRequest).termsStatistics(
                            new Term[0],
                            new TermStatistics[0]
                        ).fieldStatistics(Map.of()).knnResults(List.of())
                    )
                );
                return null;
            }).when(searchService).executeDfsPhase(any(), any(), any());
            doAnswer(invocation -> {
                ActionListener<SearchPhaseResult> listener = invocation.getArgument(2);
                listener.onResponse(tracked(mockResults, new QuerySearchResult()));
                return null;
            }).when(searchService).executeQueryPhase(any(ShardSearchRequest.class), any(), any());
            doAnswer(invocation -> {
                ActionListener<ScrollQueryFetchSearchResult> listener = invocation.getArgument(2);
                FetchSearchResult fetchResult = new FetchSearchResult(dfsContextId, shardTarget);
                fetchResult.shardResult(new SearchHits(new SearchHit[0], new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0F), null);
                listener.onResponse(
                    tracked(
                        mockResults,
                        new ScrollQueryFetchSearchResult(new QueryFetchSearchResult(new QuerySearchResult(), fetchResult), shardTarget)
                    )
                );
                return null;
            }).when(searchService).executeFetchPhase(any(InternalScrollSearchRequest.class), any(), any());
            doAnswer(invocation -> {
                ActionListener<RankFeatureResult> listener = invocation.getArgument(2);
                listener.onResponse(tracked(mockResults, new RankFeatureResult(dfsContextId, shardTarget, shardSearchRequest)));
                return null;
            }).when(searchService).executeRankFeaturePhase(any(), any(), any());
            SearchTransportService.registerRequestHandler(
                transportService,
                searchService,
                new NamedWriteableRegistry(List.of()),
                Settings.EMPTY
            );

            ShardSearchContextId contextId = new ShardSearchContextId("test", 1L);
            Map<String, TransportRequest> requests = Map.of(
                SearchTransportService.FETCH_ID_ACTION_NAME,
                new ShardFetchSearchRequest(
                    new OriginalIndices(new String[] { "idx" }, IndicesOptions.strictExpandOpen()),
                    contextId,
                    null,
                    List.of(0),
                    null,
                    null,
                    RescoreDocIds.EMPTY,
                    null
                ),
                SearchTransportService.FETCH_ID_SCROLL_ACTION_NAME,
                new ShardFetchRequest(contextId, List.of(0), null),
                // Mocked because the handler only passes it on to the mocked search service. It creates its real task, as the proxy checks
                // that the task of the proxy and that of the proxied request agree on being cancellable.
                SearchTransportService.QUERY_ID_ACTION_NAME,
                queryRequestCreatingItsRealTask(),
                SearchTransportService.QUERY_SCROLL_ACTION_NAME,
                new InternalScrollSearchRequest(new SearchScrollRequest(), contextId),
                SearchTransportService.QUERY_FETCH_SCROLL_ACTION_NAME,
                new InternalScrollSearchRequest(new SearchScrollRequest(), contextId),
                SearchTransportService.QUERY_ACTION_NAME,
                shardSearchRequest,
                SearchTransportService.DFS_ACTION_NAME,
                shardSearchRequest,
                SearchTransportService.RANK_FEATURE_SHARD_ACTION_NAME,
                new RankFeatureShardRequest(
                    new OriginalIndices(new String[] { "idx" }, IndicesOptions.strictExpandOpen()),
                    contextId,
                    shardSearchRequest,
                    List.of(0)
                )
            );
            // These two serialize their result into a stream that charges the breaker themselves, when it goes to a network caller, so
            // they do not send it with the breaker. Only their proxies are checked below.
            Set<String> handlersChargingThroughTheirOwnStream = Set.of(
                SearchTransportService.QUERY_FETCH_SCROLL_ACTION_NAME,
                SearchTransportService.QUERY_ACTION_NAME
            );
            for (var entry : requests.entrySet()) {
                String action = entry.getKey();
                if (handlersChargingThroughTheirOwnStream.contains(action)) {
                    continue;
                }
                BreakerCapturingChannel channel = new BreakerCapturingChannel(action, true);
                @SuppressWarnings("unchecked") // the registry of this action takes this request type
                var registry = (RequestHandlerRegistry<TransportRequest>) transportService.getRequestHandler(action);
                registry.getHandler()
                    .messageReceived(
                        entry.getValue(),
                        channel,
                        new SearchShardTask(1, "transport", action, "", TaskId.EMPTY_TASK_ID, Map.of())
                    );

                assertTrue("[" + action + "] must have answered", channel.sent.get());
                assertSame(
                    "[" + action + "] must charge its serialized response to the request breaker",
                    requestBreaker,
                    channel.responseBreaker.get()
                );
            }

            // A gateway relays these responses from a remote cluster, holding each as the shard did, so its proxy must charge them too.
            // The proxy forwards to this node, which answers with the handler above, so that the response is relayed without a network.
            transportService.start();
            transportService.acceptIncomingRequests();
            mockResults.clear();
            for (var entry : requests.entrySet()) {
                String action = entry.getKey();
                // The proxy releases the copy of the response that it sends, so the channel it sends to must not
                BreakerCapturingChannel channel = new BreakerCapturingChannel(action, false);
                requestBreaker.reset();
                @SuppressWarnings("unchecked") // the proxy registry of this action takes the proxy request type
                var proxyRegistry = (RequestHandlerRegistry<TransportRequest>) transportService.getRequestHandler(
                    TransportActionProxy.getProxyAction(action)
                );
                proxyRegistry.getHandler()
                    .messageReceived(
                        TransportActionProxy.wrapRequest(transportService.getLocalNode(), entry.getValue()),
                        channel,
                        new SearchShardTask(1, "transport", action, "", TaskId.EMPTY_TASK_ID, Map.of())
                    );

                assertTrue("the proxy of [" + action + "] must have relayed the response", channel.sent.get());
                assertThat(
                    "the proxy of [" + action + "] must charge the relayed response to the request breaker",
                    requestBreaker.peak(),
                    greaterThan(0L)
                );
                assertEquals("the proxy of [" + action + "] must give back what it charged", 0L, requestBreaker.getUsed());
                mockResults.forEach(TransportResponse::decRef);
                mockResults.clear();
            }
        } finally {
            transportService.close();
            terminate(threadPool);
        }
    }

    private static QuerySearchRequest queryRequestCreatingItsRealTask() {
        QuerySearchRequest request = mock(QuerySearchRequest.class);
        when(request.createTask(anyLong(), anyString(), anyString(), any(), any())).thenCallRealMethod();
        // the task manager registers the task of a request through this overload, which delegates to the one above
        when(request.createTask(any(TaskId.class), anyString(), anyString(), any(), any())).thenCallRealMethod();
        when(request.getParentTask()).thenReturn(TaskId.EMPTY_TASK_ID);
        return request;
    }

    private static <T extends TransportResponse> T tracked(List<TransportResponse> results, T result) {
        results.add(result);
        return result;
    }

    /**
     * Records the breaker a response is sent with. If {@code releasesResponses} it also releases the response, which stands in for the
     * caller of the handler, since the search service is mocked and does not release the results it answers with.
     */
    private static class BreakerCapturingChannel implements TransportChannel {
        private final String action;
        private final boolean releasesResponses;
        final AtomicBoolean sent = new AtomicBoolean();
        final AtomicReference<CircuitBreaker> responseBreaker = new AtomicReference<>();

        BreakerCapturingChannel(String action, boolean releasesResponses) {
            this.action = action;
            this.releasesResponses = releasesResponses;
        }

        @Override
        public String getProfileName() {
            return "test";
        }

        @Override
        public void sendResponse(TransportResponse response) {
            sendResponse(response, null);
        }

        @Override
        public void sendResponse(TransportResponse response, CircuitBreaker circuitBreaker) {
            sent.set(true);
            responseBreaker.set(circuitBreaker);
            // A handler that serializes the result itself, as a response to a network caller, releases the copy it sends
            if (releasesResponses && response instanceof BytesTransportResponse == false) {
                response.decRef();
            }
        }

        @Override
        public void sendResponse(Exception exception) {
            throw new AssertionError("[" + action + "] must not fail", exception);
        }
    }

    /**
     * When a coordinator asked for a chunked fetch but this node does a classic one, the hits are serialized a second time and that copy
     * is charged to the request breaker. If the charge trips, the shard result is never sent and the failure goes back to the coordinator.
     * The search service owns the result's reference, so the handler must not release it as well.
     */
    public void testBreakerTripChargingBwcLastChunkFailsWithoutDoubleRelease() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        ShardSearchContextId contextId = new ShardSearchContextId("test", 1L);
        FetchSearchResult result = new FetchSearchResult(
            contextId,
            new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
        );
        // A breaker with no room trips on the first page the copy of the hits is written to
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(0L);
        try {
            SearchHit[] hits = new SearchHit[] { new SearchHit(0, "doc-0") };
            result.shardResult(new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), Float.NaN), null);
            // Mocked because the handler only asks it for the breaker and the chunked flag, and to run the fetch, which here answers at
            // once
            SearchService searchService = mock(SearchService.class);
            when(searchService.fetchPhaseChunked()).thenReturn(false);
            when(searchService.getCircuitBreaker()).thenReturn(breaker);
            when(searchService.getFreeContextExecutor()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
            doAnswer(invocation -> {
                ActionListener<FetchSearchResult> listener = invocation.getArgument(3);
                // As SearchService does: the result is borrowed by the handler and released by the service once the listener completes
                ActionListener.releaseAfter(listener, result::decRef).onResponse(result);
                return null;
            }).when(searchService).executeFetchPhase(any(ShardFetchRequest.class), any(), any(), any());
            SearchTransportService.registerRequestHandler(
                transportService,
                searchService,
                new NamedWriteableRegistry(List.of()),
                Settings.EMPTY
            );

            // The coordinator is not connected, so the fetch is classic and answers it in the older format
            ShardFetchSearchRequest request = new ShardFetchSearchRequest(
                new OriginalIndices(new String[] { "idx" }, IndicesOptions.strictExpandOpen()),
                contextId,
                null,
                List.of(0),
                null,
                null,
                RescoreDocIds.EMPTY,
                null
            );
            request.setCoordinatingNode(DiscoveryNodeUtils.create("coordinator"));
            AtomicReference<Exception> failure = new AtomicReference<>();
            TransportChannel channel = new TransportChannel() {
                @Override
                public String getProfileName() {
                    return "test";
                }

                @Override
                public void sendResponse(TransportResponse response) {
                    throw new AssertionError("the shard result must not be sent when the charge trips");
                }

                @Override
                public void sendResponse(Exception exception) {
                    failure.set(exception);
                }
            };
            @SuppressWarnings("unchecked") // the registry of this action takes this request type
            var registry = (RequestHandlerRegistry<ShardFetchSearchRequest>) transportService.getRequestHandler(
                SearchTransportService.FETCH_ID_ACTION_NAME
            );
            registry.getHandler()
                .messageReceived(
                    request,
                    channel,
                    new SearchShardTask(1, "transport", SearchTransportService.FETCH_ID_ACTION_NAME, "", TaskId.EMPTY_TASK_ID, Map.of())
                );

            assertThat(failure.get(), instanceOf(CircuitBreakingException.class));
            assertThat("the copy must not leave anything charged", breaker.getUsed(), equalTo(0L));
            // Released once, by the search service; a second release by the handler would fail the ref count
            assertFalse("the shard result must be released", result.hasReferences());
        } finally {
            if (result.hasReferences()) {
                result.decRef();
            }
            transportService.close();
            terminate(threadPool);
        }
    }

    /**
     * The requests that carry the query of a search hold a copy of the values that its lookups resolved, once for every clause that
     * uses them. A search that resolved lookup values charges them to the request breaker until they are written, and any other search
     * charges nothing for them. A scroll fetch carries no query and is never charged.
     */
    public void testQueryRequestsAreChargedWhileSentOnlyForSearchesThatResolvedLookups() {
        CircuitBreaker requestBreaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        Transport.Connection connection = new SearchAsyncActionTests.MockConnection(DiscoveryNodeUtils.create("node"));
        AtomicReference<TransportRequestOptions> options = new AtomicReference<>();
        SearchTransportService service = newHandlerCapturingService(new AtomicReference<>(), options, requestBreaker);

        Map<String, Consumer<SearchTask>> sends = new LinkedHashMap<>();
        sends.put(
            "can match",
            task -> service.sendCanMatch(connection, mock(CanMatchNodeRequest.class), task, ActionListener.noop(), l -> {}, l -> {})
        );
        sends.put(
            "dfs",
            task -> service.sendExecuteDfs(connection, mock(ShardSearchRequest.class), task, null, ActionListener.noop(), l -> {}, l -> {})
        );
        sends.put(
            "query",
            task -> service.sendExecuteQuery(
                connection,
                mock(ShardSearchRequest.class),
                task,
                null,
                ActionListener.noop(),
                l -> {},
                l -> {}
            )
        );
        sends.put(
            "query by id",
            task -> service.sendExecuteQuery(
                connection,
                mock(QuerySearchRequest.class),
                task,
                null,
                ActionListener.noop(),
                l -> {},
                l -> {}
            )
        );
        sends.put(
            "rank feature",
            task -> service.sendExecuteRankFeature(
                connection,
                mock(RankFeatureShardRequest.class),
                task,
                null,
                ActionListener.noop(),
                l -> {},
                l -> {}
            )
        );
        for (Map.Entry<String, Consumer<SearchTask>> send : sends.entrySet()) {
            SearchTask task = new SearchTask(0, "n/a", "n/a", () -> "test", null, Map.of());
            send.getValue().accept(task);
            assertThat(send.getKey(), options.get(), sameInstance(TransportRequestOptions.EMPTY));
            send.getValue().accept(null);
            assertThat(send.getKey(), options.get(), sameInstance(TransportRequestOptions.EMPTY));

            task.setChargeQueryRequestsWhileSent();
            send.getValue().accept(task);
            assertThat(send.getKey(), options.get().circuitBreaker(), sameInstance(requestBreaker));
        }

        // The fetch phase takes the task from the search
        MockSearchPhaseContext context = new MockSearchPhaseContext(1, newLimitedBreaker(ShardResponseReservationTests.TRIPPING_LIMIT));
        context.results.close();
        Runnable fetch = () -> service.sendExecuteFetch(
            connection,
            mock(ShardFetchSearchRequest.class),
            context,
            new SearchShardTarget(connection.getNode().getId(), new ShardId("idx", "_na_", 0), null),
            ActionListener.noop(),
            l -> {},
            l -> {}
        );
        fetch.run();
        assertThat("fetch", options.get(), sameInstance(TransportRequestOptions.EMPTY));
        context.getTask().setChargeQueryRequestsWhileSent();
        fetch.run();
        assertThat("fetch", options.get().circuitBreaker(), sameInstance(requestBreaker));

        service.sendExecuteFetchScroll(connection, mock(ShardFetchRequest.class), context.getTask(), ActionListener.noop());
        assertThat("scroll fetch", options.get(), sameInstance(TransportRequestOptions.EMPTY));
    }

    /** A route that is handed its reservation, which reports trips to a list. */
    private interface ReservingRoute {
        void send(
            SearchTransportService service,
            Transport.Connection connection,
            ShardResponseReservation reservation,
            Consumer<Exception> onFailure
        );
    }

    private static TripRoute reserving(ReservingRoute route) {
        return (service, connection, breaker, onFailure) -> {
            List<Exception> trips = new ArrayList<>();
            route.send(
                service,
                connection,
                new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, trips::add),
                onFailure
            );
            return () -> trips.isEmpty() ? null : trips.getFirst();
        };
    }

    private static <T> ActionListener<T> failing(Consumer<Exception> onFailure) {
        return ActionListener.wrap(r -> fail("the response must be rejected"), onFailure::accept);
    }

    /** A held last chunk stays charged while the coordinator keeps slices of it, and the charge goes with its pages. */
    public void testChargeHeldChunkLastsUntilThePagesAreFreed() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        AtomicBoolean pagesFreed = new AtomicBoolean();
        int length = randomIntBetween(1, 100_000);
        ReleasableBytesReference pages = new ReleasableBytesReference(new BytesArray(randomByteArrayOfLength(length)), () -> {
            pagesFreed.set(true);
        });

        ReleasableBytesReference held = SearchTransportService.chargeHeldChunk(pages, breaker);
        assertThat(breaker.getUsed(), equalTo((long) length));

        ReleasableBytesReference coordinatorSlice = held.retainedSlice(0, length);
        held.close();
        assertThat("the coordinator still holds the pages", breaker.getUsed(), equalTo((long) length));
        assertFalse(pagesFreed.get());

        coordinatorSlice.close();
        assertTrue(pagesFreed.get());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** A held last chunk that does not fit trips the breaker and leaves its pages to the caller, which closes them with the chunk. */
    public void testChargeHeldChunkTrips() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofKb(1));
        AtomicBoolean pagesFreed = new AtomicBoolean();
        ReleasableBytesReference pages = new ReleasableBytesReference(
            new BytesArray(randomByteArrayOfLength(4096)),
            () -> { pagesFreed.set(true); }
        );

        expectThrows(CircuitBreakingException.class, () -> SearchTransportService.chargeHeldChunk(pages, breaker));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertFalse(pagesFreed.get());

        pages.close();
        assertTrue(pagesFreed.get());
    }

    /**
     * Verifies that {@link SearchTransportService#countingRequest} and
     * {@link SearchTransportService#countingReader} report the same byte count for an identical payload,
     * ensuring that the send-side and receive-side accounting are consistent.
     */
    public void testRequestAndReaderBytesAgree() throws IOException {
        int intVal = randomInt();
        String strVal = randomAlphaOfLengthBetween(1, 64);
        long longVal = randomLong();
        boolean boolVal = randomBoolean();
        String optStr = randomBoolean() ? null : randomAlphaOfLength(10);

        AbstractTransportRequest inner = new AbstractTransportRequest() {
            @Override
            public void writeTo(StreamOutput out) throws IOException {
                out.writeInt(intVal);
                out.writeString(strVal);
                out.writeLong(longVal);
                out.writeBoolean(boolVal);
                out.writeOptionalString(optStr);
            }
        };

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());

        long[] written = new long[1];
        SearchTransportService.countingRequest(inner, b -> written[0] = b).writeTo(out);

        long[] read = new long[1];
        Writeable.Reader<String> countingReader = SearchTransportService.countingReader(in -> {
            in.readInt();
            in.readString();
            in.readLong();
            in.readBoolean();
            in.readOptionalString();
            return "ok";
        }, b -> read[0] = b);

        var streamInput = out.bytes().streamInput();
        streamInput.setTransportVersion(TransportVersion.current());
        countingReader.read(streamInput);

        assertThat(written[0], equalTo(read[0]));
        assertThat(written[0], greaterThan(0L));
    }

    /**
     * Verifies that {@link SearchTransportService#countingRequest} counts the exact number of bytes
     * written by the inner request's {@code writeTo}.
     */
    public void testCountingRequestCountsBytes() throws IOException {
        AbstractTransportRequest request = new AbstractTransportRequest() {
            @Override
            public void writeTo(StreamOutput out) throws IOException {
                out.writeInt(1);
                out.writeInt(2);
            }
        };

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());

        long[] counted = new long[1];
        SearchTransportService.countingRequest(request, b -> counted[0] = b).writeTo(out);

        // Two ints = 8 bytes
        assertThat(counted[0], equalTo(8L));
        assertThat(out.size(), equalTo(8));
    }

    public void testPopulateBwcLastChunkBytesWritesPositionsForDocIdOrderCoordinators() throws IOException {
        assertBwcLastChunkBytes(TransportVersionUtils.randomVersionSupporting(CHUNKED_FETCH_DOC_ID_ORDER), true);
    }

    public void testPopulateBwcLastChunkBytesOmitsPositionsForOlderCoordinators() throws IOException {
        assertBwcLastChunkBytes(TransportVersionUtils.randomVersionNotSupporting(CHUNKED_FETCH_DOC_ID_ORDER), false);
    }

    /**
     * The copy is charged page by page as it is written, so a breaker with room for one page trips in the middle of a hit that needs
     * more. What was charged until then is released, and the result is left without a partial copy.
     */
    public void testPopulateBwcLastChunkBytesTrippingMidwayReleasesWhatItCharged() {
        FetchSearchResult result = new FetchSearchResult(
            new ShardSearchContextId("test", 1L),
            new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
        );
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(PageCacheRecycler.BYTE_PAGE_SIZE);
        try {
            SearchHit hit = new SearchHit(0, "doc-0").sourceRef(new BytesArray(new byte[3 * PageCacheRecycler.BYTE_PAGE_SIZE]));
            SearchHit[] hits = new SearchHit[] { hit };
            result.shardResult(new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), Float.NaN), null);

            expectThrows(
                CircuitBreakingException.class,
                () -> SearchTransportService.populateBwcLastChunkBytes(
                    result,
                    TransportVersion.current(),
                    () -> new RecyclerBytesStreamOutput(BytesRefRecycler.NON_RECYCLING_INSTANCE, breaker)
                )
            );

            assertThat(
                "the first page was charged before the second tripped",
                breaker.peak(),
                equalTo((long) PageCacheRecycler.BYTE_PAGE_SIZE)
            );
            assertThat("what was charged must be released", breaker.getUsed(), equalTo(0L));
            assertNull("a partial copy must not be kept", result.getLastChunkBytes());
        } finally {
            result.decRef();
        }
    }

    private static void assertBwcLastChunkBytes(TransportVersion coordinatorVersion, boolean withPositions) throws IOException {
        FetchSearchResult result = new FetchSearchResult(
            new ShardSearchContextId("test", 1L),
            new SearchShardTarget("node", new ShardId(new Index("idx", "uuid"), 0), null)
        );
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
        try {
            SearchHit[] hits = new SearchHit[] { new SearchHit(0, "doc-0"), new SearchHit(1, "doc-1"), new SearchHit(2, "doc-2") };
            result.shardResult(new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), Float.NaN), null);

            SearchTransportService.populateBwcLastChunkBytes(
                result,
                coordinatorVersion,
                () -> new RecyclerBytesStreamOutput(BytesRefRecycler.NON_RECYCLING_INSTANCE, breaker)
            );

            // The second copy of the hits is charged, by the pages it is written to, until the result is released
            assertThat(breaker.getUsed(), greaterThanOrEqualTo((long) result.getLastChunkBytes().length()));
            assertThat(result.getLastChunkHitCount(), equalTo(hits.length));
            try (StreamInput in = result.getLastChunkBytes().streamInput()) {
                in.setTransportVersion(coordinatorVersion);
                for (int i = 0; i < hits.length; i++) {
                    if (withPositions) {
                        assertThat(in.readVInt(), equalTo(i));
                    }
                    SearchHit hit = SearchHit.readFrom(in);
                    try {
                        assertThat(hit.getId(), equalTo("doc-" + i));
                    } finally {
                        hit.decRef();
                    }
                }
                assertThat(in.available(), equalTo(0));
            }
        } finally {
            result.decRef();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
