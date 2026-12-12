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
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.rank.RankBuilder;
import org.elasticsearch.search.rank.RankDoc;
import org.elasticsearch.search.rank.context.QueryPhaseRankCoordinatorContext;
import org.elasticsearch.search.rank.context.QueryPhaseRankShardContext;
import org.elasticsearch.search.rank.context.RankFeaturePhaseRankCoordinatorContext;
import org.elasticsearch.search.rank.context.RankFeaturePhaseRankShardContext;
import org.elasticsearch.search.rank.feature.RankFeatureDoc;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalAggregationTestCase;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Characterization tests for the coordinator-side phase <em>transitions</em>: unlike the per-phase tests, which replace the transition
 * machinery with {@link MockSearchPhaseContext}, these run the real {@link AbstractSearchAsyncAction#executeNextPhase} gate and the real
 * successor construction across a whole chain. They pin down:
 * <ul>
 * <li>the order of phases in a successful query-then-fetch search, including the skipping expand and lookup-fields phases,</li>
 * <li>the choice of rank-feature vs fetch as the successor of the query phase,</li>
 * <li>the gate firing at a <em>later</em> phase (shard failures during fetch), with the exact phase name and message,</li>
 * <li>the phase-name attribution rules: a failed gate reports the current phase, a phase whose {@code run()} throws reports its own
 * name,</li>
 * <li>the zero-shard shortcut that sends an empty response without running any phase.</li>
 * </ul>
 */
public class SearchPhaseTransitionTests extends ESTestCase {

    private static final int NUM_SHARDS = 2;

    /**
     * The outcome of a full query-then-fetch chain run: every invocation of the transition gate (by current phase name), every
     * successor the gate constructed ("current->next"), and the terminal response or failure.
     */
    private record ChainOutcome(List<String> gates, List<String> transitions, SearchResponse response, Exception failure) {
        void release() {
            if (response != null) {
                response.decRef();
            }
        }
    }

    /**
     * Runs a real {@link SearchQueryThenFetchAsyncAction} against stubbed shard transports: each shard answers the query phase with one
     * top doc, and the fetch phase either answers with the matching hit or fails for the shards in {@code failingFetchShards}. Everything
     * runs synchronously on the calling thread (direct executor, synchronous transport stubs).
     */
    private ChainOutcome runQueryThenFetchChain(boolean allowPartialResults, Set<Integer> failingFetchShards) throws Exception {
        DiscoveryNode primaryNode = DiscoveryNodeUtils.create("node1");
        Map<String, Transport.Connection> lookup = new ConcurrentHashMap<>();
        lookup.put("node1", new SearchAsyncActionTests.MockConnection(primaryNode));
        List<SearchShardIterator> shardsIter = SearchAsyncActionTests.getShardsIter(
            "idx",
            new OriginalIndices(new String[] { "idx" }, SearchRequest.DEFAULT_INDICES_OPTIONS),
            NUM_SHARDS,
            false,
            primaryNode,
            null
        );
        List<QuerySearchResult> birthRefs = Collections.synchronizedList(new ArrayList<>());
        var transportService = mock(TransportService.class);
        when(transportService.getLocalNode()).thenReturn(primaryNode);
        SearchTransportService searchTransportService = new SearchTransportService(transportService, null, null) {
            @Override
            public void sendExecuteQuery(
                Transport.Connection connection,
                ShardSearchRequest request,
                SearchTask task,
                ShardResponseReservation reservation,
                ActionListener<SearchPhaseResult> listener,
                LongConsumer bytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                int shardId = request.shardId().id();
                QuerySearchResult queryResult = new QuerySearchResult(
                    new ShardSearchContextId("session", shardId),
                    new SearchShardTarget("node1", new ShardId("idx", "_na_", shardId), null),
                    null
                );
                queryResult.topDocs(
                    new TopDocsAndMaxScore(
                        new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] { new ScoreDoc(42 + shardId, 1.0F) }),
                        1.0F
                    ),
                    new DocValueFormat[0]
                );
                queryResult.from(0);
                queryResult.size(10);
                birthRefs.add(queryResult);
                listener.onResponse(queryResult);
            }

            @Override
            public void sendExecuteFetch(
                Transport.Connection connection,
                ShardFetchSearchRequest shardFetchRequest,
                AbstractSearchAsyncAction<?> context,
                SearchShardTarget shardTarget,
                ActionListener<FetchSearchResult> listener,
                LongConsumer resultBytesConsumer,
                LongConsumer requestBytesConsumer
            ) {
                int shardId = (int) shardFetchRequest.contextId().getId();
                if (failingFetchShards.contains(shardId)) {
                    listener.onFailure(new IllegalStateException("fetch failure on shard " + shardId));
                    return;
                }
                FetchSearchResult fetchResult = new FetchSearchResult();
                try {
                    fetchResult.setSearchShardTarget(shardTarget);
                    fetchResult.shardResult(
                        new SearchHits(
                            new SearchHit[] { new SearchHit(42 + shardId) },
                            new TotalHits(1, TotalHits.Relation.EQUAL_TO),
                            1.0F
                        ),
                        null
                    );
                    listener.onResponse(fetchResult);
                } finally {
                    fetchResult.decRef();
                }
            }
        };
        SearchRequest searchRequest = new SearchRequest();
        searchRequest.source(new SearchSourceBuilder().size(10));
        searchRequest.allowPartialSearchResults(allowPartialResults);
        AtomicReference<SearchResponse> responseRef = new AtomicReference<>();
        AtomicReference<Exception> failureRef = new AtomicReference<>();
        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse searchResponse) {
                searchResponse.mustIncRef();
                responseRef.set(searchResponse);
            }

            @Override
            public void onFailure(Exception e) {
                failureRef.set(e);
            }
        };
        List<String> gates = Collections.synchronizedList(new ArrayList<>());
        List<String> transitions = Collections.synchronizedList(new ArrayList<>());
        SearchPhaseController controller = new SearchPhaseController((t, r) -> InternalAggregationTestCase.emptyReduceContextBuilder());
        SearchTask task = new SearchTask(0, "n/a", "n/a", () -> "test", null, Collections.emptyMap());
        try (
            QueryPhaseResultConsumer resultConsumer = new QueryPhaseResultConsumer(
                searchRequest,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                NoopCircuitBreaker.INSTANCE,
                controller,
                task::isCancelled,
                task.getProgressListener(),
                shardsIter.size(),
                exc -> {}
            )
        ) {
            SearchQueryThenFetchAsyncAction action = new SearchQueryThenFetchAsyncAction(
                logger,
                null,
                searchTransportService,
                new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(Long.MAX_VALUE)),
                (clusterAlias, node) -> lookup.get(node),
                Collections.singletonMap("_na_", AliasFilter.EMPTY),
                Collections.emptyMap(),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                resultConsumer,
                NoopCircuitBreaker.INSTANCE,
                searchRequest,
                listener,
                shardsIter,
                Collections.emptyMap(),
                new TransportSearchAction.SearchTimeProvider(0, System.nanoTime(), System::nanoTime),
                new ClusterState.Builder(new ClusterName("test")).build(),
                task,
                SearchResponse.Clusters.EMPTY,
                null,
                false,
                false,
                new SearchResponseMetrics(TelemetryProvider.NOOP.getMeterRegistry()),
                Map.of()
            ) {
                @Override
                protected void executeNextPhase(SearchPhase currentPhase) {
                    gates.add(currentPhase.getName());
                    // delegate through a wrapper that records the successor while keeping its construction lazy
                    super.executeNextPhase(new SearchPhase(currentPhase.getName()) {
                        @Override
                        protected void run() {
                            currentPhase.run();
                        }

                        @Override
                        protected SearchPhase getNextPhase() {
                            SearchPhase nextPhase = currentPhase.getNextPhase();
                            transitions.add(getName() + "->" + nextPhase.getName());
                            return nextPhase;
                        }
                    });
                }
            };
            action.start();
        }
        // mirror the transport layer's decRef of the response after handleResponse returns
        birthRefs.forEach(QuerySearchResult::decRef);
        return new ChainOutcome(gates, transitions, responseRef.get(), failureRef.get());
    }

    /**
     * A plain query-then-fetch search runs query -> fetch -> expand -> fetch_lookup_fields, where expand (no collapse) and
     * lookup-fields (no lookup fields) skip their work but still take their place in the chain, and only the terminal phase
     * sends the response without passing the transition gate again.
     */
    public void testQueryFetchExpandLookupChain() throws Exception {
        ChainOutcome outcome = runQueryThenFetchChain(randomBoolean(), Set.of());
        try {
            assertNull(outcome.failure());
            assertThat(outcome.gates(), contains("query", "fetch", "expand"));
            assertThat(outcome.transitions(), contains("query->fetch", "fetch->expand", "expand->fetch_lookup_fields"));
            assertNotNull(outcome.response());
            assertThat(outcome.response().getSuccessfulShards(), equalTo(NUM_SHARDS));
            assertThat(outcome.response().getFailedShards(), equalTo(0));
            assertThat(outcome.response().getHits().getHits().length, equalTo(NUM_SHARDS));
        } finally {
            outcome.release();
        }
    }

    /**
     * When every shard fails in the fetch phase, the gate out of fetch reports "all shards failed" with the fetch phase's name:
     * the all-shards-failed check runs at every transition, not only after the query phase.
     */
    public void testAllShardsFailingInFetchFailsAtTheFetchGate() throws Exception {
        ChainOutcome outcome = runQueryThenFetchChain(true, Set.of(0, 1));
        try {
            assertNull(outcome.response());
            assertThat(outcome.gates(), contains("query", "fetch"));
            assertThat(outcome.transitions(), contains("query->fetch"));
            assertThat(outcome.failure(), instanceOf(SearchPhaseExecutionException.class));
            SearchPhaseExecutionException failure = (SearchPhaseExecutionException) outcome.failure();
            assertThat(failure.getPhaseName(), equalTo("fetch"));
            assertThat(failure.getMessage(), containsString("all shards failed"));
            assertThat(failure.shardFailures().size(), equalTo(NUM_SHARDS));
        } finally {
            outcome.release();
        }
    }

    /**
     * With partial results disallowed, one shard failing in the fetch phase fails the search at the fetch gate with the
     * "Partial shards failure" message, because a shard that already delivered a query result is un-counted when it later fails.
     */
    public void testPartialFetchFailureDisallowedFailsAtTheFetchGate() throws Exception {
        ChainOutcome outcome = runQueryThenFetchChain(false, Set.of(1));
        try {
            assertNull(outcome.response());
            assertThat(outcome.gates(), contains("query", "fetch"));
            assertThat(outcome.transitions(), contains("query->fetch"));
            assertThat(outcome.failure(), instanceOf(SearchPhaseExecutionException.class));
            SearchPhaseExecutionException failure = (SearchPhaseExecutionException) outcome.failure();
            assertThat(failure.getPhaseName(), equalTo("fetch"));
            assertThat(failure.getMessage(), containsString("Partial shards failure"));
            assertThat(failure.shardFailures().size(), equalTo(1));
        } finally {
            outcome.release();
        }
    }

    /**
     * With partial results allowed, one shard failing in the fetch phase still produces a response, carrying the fetch-phase
     * shard failure, and the chain runs to its end.
     */
    public void testPartialFetchFailureAllowedStillRespondsWithTheFailure() throws Exception {
        ChainOutcome outcome = runQueryThenFetchChain(true, Set.of(1));
        try {
            assertNull(outcome.failure());
            assertThat(outcome.gates(), contains("query", "fetch", "expand"));
            assertThat(outcome.transitions(), contains("query->fetch", "fetch->expand", "expand->fetch_lookup_fields"));
            assertNotNull(outcome.response());
            assertThat(outcome.response().getFailedShards(), equalTo(1));
            assertThat(outcome.response().getSuccessfulShards(), equalTo(NUM_SHARDS - 1));
        } finally {
            outcome.release();
        }
    }

    /**
     * The successor of the query phase is the rank-feature phase exactly when the request carries a rank builder with a
     * rank-feature coordinator context; otherwise it is the fetch phase. This is the only branching transition in the machine.
     */
    public void testQueryPhaseSuccessorRouting() {
        MockSearchPhaseContext context = new MockSearchPhaseContext(1);
        try {
            SearchPhase next = SearchQueryThenFetchAsyncAction.nextPhase(null, context, context.results, null);
            assertThat(next, instanceOf(FetchSearchPhase.class));
            assertThat(next.getName(), equalTo("fetch"));

            context.getRequest().source(new SearchSourceBuilder().rankBuilder(rankBuilderWithCoordinatorContext()));
            SearchPhase withRank = SearchQueryThenFetchAsyncAction.nextPhase(null, context, context.results, null);
            assertThat(withRank, instanceOf(RankFeaturePhase.class));
            assertThat(withRank.getName(), equalTo("rank-feature"));
        } finally {
            // completing the search releases what the constructed phases registered with addReleasable (the rank phase results)
            context.doneFuture.onResponse(null);
            context.results.close();
        }
    }

    /**
     * A search over zero shards short-circuits in start(): an empty response goes out and no phase ever runs.
     */
    public void testZeroShardsSendsEmptyResponseWithoutRunningAnyPhase() {
        AtomicReference<SearchResponse> responseRef = new AtomicReference<>();
        ActionListener<SearchResponse> listener = new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse searchResponse) {
                searchResponse.mustIncRef();
                responseRef.set(searchResponse);
            }

            @Override
            public void onFailure(Exception e) {
                throw new AssertionError("search should not fail", e);
            }
        };
        new SimpleTestAsyncAction(List.of(), listener, () -> fail("no phase should run with zero shards")).start();
        SearchResponse response = responseRef.get();
        try {
            assertNotNull(response);
            assertThat(response.getTotalShards(), equalTo(0));
            assertThat(response.getSuccessfulShards(), equalTo(0));
            assertThat(response.getFailedShards(), equalTo(0));
        } finally {
            response.decRef();
        }
    }

    /**
     * A next phase whose run() throws fails the search under the NEXT phase's name (the executePhase catch), while a failed
     * transition gate reports the CURRENT phase's name (covered by the fetch-gate tests above): the attribution differs on purpose.
     */
    public void testPhaseThrowingOnStartReportsItsOwnName() {
        DiscoveryNode primaryNode = DiscoveryNodeUtils.create("node1");
        List<SearchShardIterator> shardsIter = SearchAsyncActionTests.getShardsIter(
            "idx",
            new OriginalIndices(new String[] { "idx" }, SearchRequest.DEFAULT_INDICES_OPTIONS),
            1,
            false,
            primaryNode,
            null
        );
        AtomicReference<Exception> failureRef = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("should not respond"), failureRef::set);
        new SimpleTestAsyncAction(shardsIter, listener, () -> { throw new IllegalStateException("boom on phase start"); }).start();
        assertThat(failureRef.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException failure = (SearchPhaseExecutionException) failureRef.get();
        assertThat(failure.getPhaseName(), equalTo("throwing_phase"));
        assertThat(failure.getCause().getMessage(), equalTo("boom on phase start"));
    }

    /**
     * An exception thrown while BUILDING the successor (getNextPhase: for fetch, that is the reduce merge and the breaker-charge
     * adoption) escapes the transition gate to its caller, on purpose: it must NOT be converted into onPhaseFailure, which is
     * reserved for the gate's own checks and for a successor whose run() throws. A well-meaning try/catch around the successor
     * construction would change failure handling and must fail this test.
     */
    public void testExceptionFromSuccessorConstructionEscapesTheGate() {
        DiscoveryNode primaryNode = DiscoveryNodeUtils.create("node1");
        List<SearchShardIterator> shardsIter = SearchAsyncActionTests.getShardsIter(
            "idx",
            new OriginalIndices(new String[] { "idx" }, SearchRequest.DEFAULT_INDICES_OPTIONS),
            1,
            false,
            primaryNode,
            null
        );
        AtomicReference<Exception> failureRef = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("should not respond"), failureRef::set);
        SimpleTestAsyncAction action = new SimpleTestAsyncAction(shardsIter, listener, () -> fail("the successor must never run"));
        try {
            SearchPhase throwingSuccessorConstruction = new SearchPhase("supplier_throws") {
                @Override
                protected void run() {}

                @Override
                protected SearchPhase getNextPhase() {
                    throw new IllegalStateException("boom from successor construction");
                }
            };
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> action.executeNextPhase(throwingSuccessorConstruction)
            );
            assertThat(e.getMessage(), equalTo("boom from successor construction"));
            // the gate did not turn the escape into a phase failure: the search listener was never completed
            assertNull(failureRef.get());
        } finally {
            // completing the search releases what the constructor registered with addReleasable (the result consumer)
            action.doneFuture.onResponse(null);
        }
    }

    /**
     * A minimal action running the REAL transition machinery over stubbed shard requests: every shard responds successfully on the
     * calling thread, and the next phase runs the given runnable. Used where the full query-then-fetch chain is not needed.
     */
    private static class SimpleTestAsyncAction extends AbstractSearchAsyncAction<SearchPhaseResult> {
        private final Runnable nextPhaseBody;

        SimpleTestAsyncAction(List<SearchShardIterator> shardsIter, ActionListener<SearchResponse> listener, Runnable nextPhaseBody) {
            super(
                "test",
                LogManager.getLogger(SimpleTestAsyncAction.class),
                null,
                new SearchTransportService(null, null, null),
                new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(Long.MAX_VALUE)),
                (clusterAlias, node) -> null,
                Collections.singletonMap("_na_", AliasFilter.EMPTY),
                Collections.emptyMap(),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                newSearchRequest(),
                listener,
                shardsIter,
                Collections.emptyMap(),
                new TransportSearchAction.SearchTimeProvider(0, System.nanoTime(), System::nanoTime),
                ClusterState.EMPTY_STATE,
                new SearchTask(0, "n/a", "n/a", () -> "test", null, Collections.emptyMap()),
                new ArraySearchPhaseResults<>(shardsIter.size()),
                NoopCircuitBreaker.INSTANCE,
                5,
                SearchResponse.Clusters.EMPTY,
                // mocked because this action's phase names ("test", "throwing_phase") are not real metric keys
                mock(SearchResponseMetrics.class),
                Map.of(),
                false
            );
            this.nextPhaseBody = nextPhaseBody;
        }

        private static SearchRequest newSearchRequest() {
            SearchRequest request = new SearchRequest();
            request.allowPartialSearchResults(true);
            return request;
        }

        @Override
        protected void executePhaseOnShard(
            SearchShardIterator shardIt,
            Transport.Connection connection,
            SearchActionListener<SearchPhaseResult> listener
        ) {
            QuerySearchResult result = new QuerySearchResult(
                new ShardSearchContextId("session", shardIt.shardId().id()),
                new SearchShardTarget("node1", shardIt.shardId(), null),
                null
            );
            try {
                listener.onResponse(result);
            } finally {
                result.decRef();
            }
        }

        @Override
        protected SearchPhase getNextPhase() {
            return new SearchPhase("throwing_phase") {
                @Override
                protected void run() {
                    nextPhaseBody.run();
                }
            };
        }
    }

    /**
     * A rank builder whose only purpose is to make RankFeaturePhase.coordinatorContext(...) non-null, so the query phase routes to
     * the rank-feature phase. All other contexts are irrelevant to the routing decision and stay null or trivial.
     */
    private static RankBuilder rankBuilderWithCoordinatorContext() {
        return new RankBuilder(10) {
            @Override
            protected void doWriteTo(StreamOutput out) throws IOException {}

            @Override
            protected void doXContent(XContentBuilder builder, Params params) throws IOException {}

            @Override
            public boolean isCompoundBuilder() {
                return true;
            }

            @Override
            public Explanation explainHit(Explanation baseExplanation, RankDoc scoreDoc, List<String> queryNames) {
                return baseExplanation;
            }

            @Override
            public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                return null;
            }

            @Override
            public QueryPhaseRankCoordinatorContext buildQueryPhaseCoordinatorContext(int size, int from) {
                return null;
            }

            @Override
            public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                return null;
            }

            @Override
            public RankFeaturePhaseRankCoordinatorContext buildRankFeaturePhaseCoordinatorContext(int size, int from, Client client) {
                return new RankFeaturePhaseRankCoordinatorContext(size, from, rankWindowSize(), false) {
                    @Override
                    protected void computeScores(RankFeatureDoc[] featureDocs, ActionListener<float[]> scoreListener) {
                        scoreListener.onResponse(new float[featureDocs.length]);
                    }
                };
            }

            @Override
            protected boolean doEquals(RankBuilder other) {
                return other == this;
            }

            @Override
            protected int doHashCode() {
                return 0;
            }

            @Override
            public String getWriteableName() {
                return "test-rank-builder";
            }

            @Override
            public TransportVersion getMinimalSupportedVersion() {
                return TransportVersion.minimumCompatible();
            }
        };
    }
}
