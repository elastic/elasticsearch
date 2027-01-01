/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.index.store.CacheMissWaitMetrics;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.index.store.DirectoryMetricsTests;
import org.elasticsearch.index.store.StoreMetrics;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.snapshots.RestoringShardTestState;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportService;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.elasticsearch.action.search.AbstractSearchAsyncAction.ALL_SHARDS_FAILED_DUE_TO_INTERNAL_CANCEL;
import static org.elasticsearch.action.search.AbstractSearchAsyncAction.INTERNAL_PARTIAL_RESULTS_CANCEL_REASON;
import static org.elasticsearch.rest.action.search.SearchResponseMetrics.CACHE_MISS_WAIT_HISTOGRAM_NAME;
import static org.elasticsearch.rest.action.search.SearchResponseMetrics.STORE_BYTES_READ_HISTOGRAM_NAME;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class AbstractSearchAsyncActionTests extends ESTestCase {

    private final List<Tuple<String, String>> resolvedNodes = new ArrayList<>();
    private final Set<ShardSearchContextId> releasedContexts = new CopyOnWriteArraySet<>();
    private TestThreadPool threadPool;
    private TransportService mockTransportService;
    private RecordingMeterRegistry meterRegistry;
    /** The attributes the actions created by {@code createAction} record their search response metrics with. */
    private Map<String, Object> searchRequestAttributes = Map.of();
    private SearchResponseMetrics searchResponseMetrics;
    /** The cluster state the actions under test are created with; tests that need restores in it replace it. */
    private ClusterState clusterState = ClusterState.EMPTY_STATE;

    @After
    public void cleanTransportService() {
        IOUtils.closeWhileHandlingException(mockTransportService, threadPool);
    }

    private AbstractSearchAsyncAction<SearchPhaseResult> createAction(
        SearchRequest request,
        ArraySearchPhaseResults<SearchPhaseResult> results,
        ActionListener<SearchResponse> listener,
        final boolean controlled,
        final AtomicLong expected
    ) {
        return createAction(request, results, listener, controlled, expected, null, null);
    }

    private AbstractSearchAsyncAction<SearchPhaseResult> createAction(
        SearchRequest request,
        ArraySearchPhaseResults<SearchPhaseResult> results,
        ActionListener<SearchResponse> listener,
        final boolean controlled,
        final AtomicLong expected,
        Runnable onExecutePhase,
        Runnable onGroupFailure
    ) {
        return createAction(
            request,
            results,
            listener,
            controlled,
            expected,
            onExecutePhase,
            onGroupFailure,
            Collections.singletonList(
                new SearchShardIterator(null, new ShardId("index", "_na", 0), Collections.emptyList(), null, SplitShardCountSummary.UNSET)
            ),
            new SearchTask(
                randomLong(),
                randomAlphaOfLength(6),
                randomAlphaOfLength(6),
                () -> randomAlphaOfLength(6),
                TaskId.EMPTY_TASK_ID,
                Map.of()
            )
        );
    }

    private AbstractSearchAsyncAction<SearchPhaseResult> createAction(
        SearchRequest request,
        ArraySearchPhaseResults<SearchPhaseResult> results,
        ActionListener<SearchResponse> listener,
        final boolean controlled,
        final AtomicLong expected,
        Runnable onExecutePhase,
        Runnable onGroupFailure,
        final List<SearchShardIterator> shardsIterators
    ) {
        return createAction(
            request,
            results,
            listener,
            controlled,
            expected,
            onExecutePhase,
            onGroupFailure,
            shardsIterators,
            new SearchTask(
                randomLong(),
                randomAlphaOfLength(6),
                randomAlphaOfLength(6),
                () -> randomAlphaOfLength(6),
                TaskId.EMPTY_TASK_ID,
                Map.of()
            )
        );
    }

    private AbstractSearchAsyncAction<SearchPhaseResult> createAction(
        SearchRequest request,
        ArraySearchPhaseResults<SearchPhaseResult> results,
        ActionListener<SearchResponse> listener,
        final boolean controlled,
        final AtomicLong expected,
        Runnable onExecutePhase,
        Runnable onGroupFailure,
        final List<SearchShardIterator> shardsIterators,
        final SearchTask task
    ) {
        final Runnable runnable;
        final TransportSearchAction.SearchTimeProvider timeProvider;
        if (controlled) {
            runnable = () -> expected.set(randomNonNegativeLong());
            timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, expected::get);
        } else {
            runnable = () -> {
                long elapsed = spinForAtLeastNMilliseconds(randomIntBetween(1, 10));
                expected.set(elapsed);
            };
            timeProvider = new TransportSearchAction.SearchTimeProvider(0, System.nanoTime(), System::nanoTime);
        }

        BiFunction<String, String, Transport.Connection> nodeIdToConnection = (cluster, node) -> {
            resolvedNodes.add(Tuple.tuple(cluster, node));
            return null;
        };
        OriginalIndices originalIndices = new OriginalIndices(request.indices(), request.indicesOptions());

        this.threadPool = new TestThreadPool(getTestName());
        this.mockTransportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        SearchTransportService searchTransportService = new SearchTransportService(mockTransportService, null, null);

        this.meterRegistry = new RecordingMeterRegistry();
        this.searchResponseMetrics = new SearchResponseMetrics(meterRegistry);

        return new AbstractSearchAsyncAction<>(
            "query",
            logger,
            null,
            searchTransportService,
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(Long.MAX_VALUE)),
            nodeIdToConnection,
            Collections.singletonMap("foo", AliasFilter.of(new MatchAllQueryBuilder())),
            Collections.singletonMap("foo", 2.0f),
            null,
            request,
            listener,
            shardsIterators,
            Collections.emptyMap(),
            timeProvider,
            clusterState,
            task,
            results,
            NoopCircuitBreaker.INSTANCE,
            request.getMaxConcurrentShardRequests(),
            SearchResponse.Clusters.EMPTY,
            searchResponseMetrics,
            searchRequestAttributes,
            false
        ) {
            @Override
            protected SearchPhase getNextPhase() {
                return null;
            }

            @Override
            protected void executePhaseOnShard(
                final SearchShardIterator shardIt,
                final Transport.Connection shard,
                final SearchActionListener<SearchPhaseResult> listener
            ) {
                if (onExecutePhase != null) onExecutePhase.run();
            }

            @Override
            protected void onShardGroupFailure(int shardIndex, SearchShardTarget shardTarget, Exception exc) {
                if (onGroupFailure != null) onGroupFailure.run();
            }

            @Override
            long buildTookInMillis() {
                runnable.run();
                return super.buildTookInMillis();
            }

            @Override
            public void sendReleaseSearchContext(ShardSearchContextId contextId, Transport.Connection connection) {
                releasedContexts.add(contextId);
            }

            @Override
            public OriginalIndices getOriginalIndices(int shardIndex) {
                return originalIndices;
            }
        };
    }

    public void testTookWithControlledClock() {
        runTestTook(true);
    }

    public void testTookWithRealClock() {
        runTestTook(false);
    }

    private void runTestTook(final boolean controlled) {
        final AtomicLong expected = new AtomicLong();
        try (var result = new ArraySearchPhaseResults<>(10)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(new SearchRequest(), result, null, controlled, expected);
            final long actual = action.buildTookInMillis();
            if (controlled) {
                // with a controlled clock, we can assert the exact took time
                assertThat(actual, equalTo(TimeUnit.NANOSECONDS.toMillis(expected.get())));
            } else {
                // with a real clock, the best we can say is that it took as long as we spun for
                assertThat(actual, greaterThanOrEqualTo(TimeUnit.NANOSECONDS.toMillis(expected.get())));
            }
        }
    }

    public void testBuildShardSearchTransportRequest() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(randomBoolean());
        final AtomicLong expected = new AtomicLong();
        try (var result = new ArraySearchPhaseResults<>(10)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(searchRequest, result, null, false, expected);
            String clusterAlias = randomBoolean() ? null : randomAlphaOfLengthBetween(5, 10);
            SearchShardIterator iterator = new SearchShardIterator(
                clusterAlias,
                new ShardId(new Index("name", "foo"), 1),
                Collections.emptyList(),
                new OriginalIndices(new String[] { "name", "name1" }, IndicesOptions.strictExpand()),
                SplitShardCountSummary.UNSET
            );
            ShardSearchRequest shardSearchTransportRequest = action.buildShardSearchRequest(iterator, 10);
            assertEquals(IndicesOptions.strictExpand(), shardSearchTransportRequest.indicesOptions());
            assertArrayEquals(new String[] { "name", "name1" }, shardSearchTransportRequest.indices());
            assertEquals(new MatchAllQueryBuilder(), shardSearchTransportRequest.getAliasFilter().getQueryBuilder());
            assertEquals(2.0f, shardSearchTransportRequest.indexBoost(), 0.0f);
            assertArrayEquals(new String[] { "name", "name1" }, shardSearchTransportRequest.indices());
            assertEquals(clusterAlias, shardSearchTransportRequest.getClusterAlias());
        }
    }

    public void testSendSearchResponseDisallowPartialFailures() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        Set<ShardSearchContextId> requestIds = new HashSet<>();
        List<Tuple<String, String>> nodeLookups = new ArrayList<>();
        int numFailures = randomIntBetween(1, 5);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = phaseResults(requestIds, nodeLookups, numFailures);
        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(searchRequest, phaseResults, listener, false, new AtomicLong());
        for (int i = 0; i < numFailures; i++) {
            ShardId failureShardId = new ShardId("index", "index-uuid", i);
            String failureClusterAlias = randomBoolean() ? null : randomAlphaOfLengthBetween(5, 10);
            String failureNodeId = randomAlphaOfLengthBetween(5, 10);
            action.onShardFailure(
                i,
                new SearchShardTarget(failureNodeId, failureShardId, failureClusterAlias),
                new IllegalArgumentException()
            );
        }
        action.sendSearchResponse(SearchResponseSections.EMPTY_WITH_TOTAL_HITS, phaseResults.results);
        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertEquals(0, searchPhaseExecutionException.getSuppressed().length);
        assertEquals(numFailures, searchPhaseExecutionException.shardFailures().size());
        for (ShardSearchFailure shardSearchFailure : searchPhaseExecutionException.shardFailures()) {
            assertThat(shardSearchFailure.getCause(), instanceOf(IllegalArgumentException.class));
        }
        assertEquals(nodeLookups, resolvedNodes);
        assertEquals(requestIds, releasedContexts);
    }

    public void testOnPhaseFailure() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        Set<ShardSearchContextId> requestIds = new HashSet<>();
        List<Tuple<String, String>> nodeLookups = new ArrayList<>();
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = phaseResults(requestIds, nodeLookups, 0);
        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(searchRequest, phaseResults, listener, false, new AtomicLong());
        action.onPhaseFailure("test", "message", null);
        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertEquals("message", searchPhaseExecutionException.getMessage());
        assertEquals("test", searchPhaseExecutionException.getPhaseName());
        assertEquals(0, searchPhaseExecutionException.shardFailures().size());
        assertEquals(0, searchPhaseExecutionException.getSuppressed().length);
        assertEquals(nodeLookups, resolvedNodes);
        assertEquals(requestIds, releasedContexts);
    }

    public void testShardNotAvailableWithDisallowPartialFailures() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        int numShards = randomIntBetween(2, 10);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(numShards);
        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(searchRequest, phaseResults, listener, false, new AtomicLong());
        // skip one to avoid the "all shards failed" failure.
        action.onShardResult(new SearchPhaseResult() {
            @Override
            public int getShardIndex() {
                return 0;
            }

            @Override
            public SearchShardTarget getSearchShardTarget() {
                return new SearchShardTarget(null, null, null);
            }

            @Override
            public void writeTo(StreamOutput out) {

            }
        });
        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertEquals("Partial shards failure (" + (numShards - 1) + " shards unavailable)", searchPhaseExecutionException.getMessage());
        assertEquals("query", searchPhaseExecutionException.getPhaseName());
        assertEquals(0, searchPhaseExecutionException.shardFailures().size());
        assertEquals(0, searchPhaseExecutionException.getSuppressed().length);
    }

    private static SearchShardIterator noCopyIterator(String clusterAlias, ShardId shardId) {
        return new SearchShardIterator(clusterAlias, shardId, Collections.emptyList(), null, SplitShardCountSummary.UNSET);
    }

    private static SearchRequest disallowPartialResults() {
        return new SearchRequest().allowPartialSearchResults(false);
    }

    /**
     * With partial results disallowed, a search whose missing shards are all being restored by a restore that reports its shards is
     * rejected with a {@link ShardRestoringException} as the cause, so that it is a 403 rather than a 503.
     */
    public void testMissingShardsBeingRestoredAreReported() {
        final var first = RestoringShardTestState.restoringIndex(
            ClusterState.EMPTY_STATE,
            Metadata.DEFAULT_PROJECT_ID,
            "a",
            randomUUID(),
            true
        );
        final var second = RestoringShardTestState.restoringIndex(first.state(), Metadata.DEFAULT_PROJECT_ID, "b", randomUUID(), true);
        final var shardIterators = List.of(noCopyIterator(null, first.shardId()), noCopyIterator(null, second.shardId()));

        final var e = expectThrows(
            SearchPhaseExecutionException.class,
            () -> SearchPhase.doCheckNoMissingShards("query", disallowPartialResults(), shardIterators, second.state())
        );

        assertThat(e.getCause(), instanceOf(ShardRestoringException.class));
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(e.getMessage(), containsString(first.shardId().toString()));
        assertThat(e.getMessage(), containsString(second.shardId().toString()));
        // the cause is the restore of the first missing shard, the first one the message names
        assertThat(((ShardRestoringException) e.getCause()).recoveryId(), equalTo(first.restoreUuid()));
    }

    /**
     * Only the shards that have no copy to search decide the rejection: a shard that can be searched, of an index that is not being
     * restored, does not stop the restoring shard from being reported, and is not named as missing.
     */
    public void testShardsWithCopiesDoNotStopARestoringShardBeingReported() {
        final var restoring = RestoringShardTestState.restoringIndex(
            ClusterState.EMPTY_STATE,
            Metadata.DEFAULT_PROJECT_ID,
            "restoring",
            randomUUID(),
            true
        );
        final var searchable = new ShardId("searchable", randomUUID(), 0);
        final var copy = TestShardRouting.shardRoutingBuilder(searchable, "node", true, ShardRoutingState.STARTED).build();
        final var shardIterators = List.of(
            new SearchShardIterator(null, searchable, List.of(copy), null, SplitShardCountSummary.UNSET),
            noCopyIterator(null, restoring.shardId())
        );

        final var e = expectThrows(
            SearchPhaseExecutionException.class,
            () -> SearchPhase.doCheckNoMissingShards("query", disallowPartialResults(), shardIterators, restoring.state())
        );

        assertThat(e.getCause(), instanceOf(ShardRestoringException.class));
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(e.getMessage(), containsString(restoring.shardId().toString()));
        assertThat(e.getMessage(), not(containsString(searchable.toString())));
    }

    /**
     * Nothing changes from the rejection a search always got unless every one of the conditions for reporting holds.
     */
    public void testMissingShardsAreNotReportedAsRestoringUnlessAllAreReported() {
        final var restoring = RestoringShardTestState.restoringIndex(
            ClusterState.EMPTY_STATE,
            Metadata.DEFAULT_PROJECT_ID,
            "restoring",
            randomUUID(),
            true
        );
        final var notReporting = RestoringShardTestState.restoringIndex(
            restoring.state(),
            Metadata.DEFAULT_PROJECT_ID,
            "not-reporting",
            randomUUID(),
            false
        );
        final var missing = new ShardId("missing", randomUUID(), 0);
        // a remote index can share the restoring index's name, but has its own UUID
        final var remote = new ShardId(restoring.shardId().getIndexName(), randomUUID(), restoring.shardId().id());

        // the restore does not ask for its shards to be reported
        assertRejectedWith503(notReporting.state(), List.of(noCopyIterator(null, notReporting.shardId())));
        // one of the missing shards is not being restored at all
        assertRejectedWith503(notReporting.state(), List.of(noCopyIterator(null, restoring.shardId()), noCopyIterator(null, missing)));
        // one of the missing shards is being restored by a restore that does not report its shards
        assertRejectedWith503(
            notReporting.state(),
            List.of(noCopyIterator(null, restoring.shardId()), noCopyIterator(null, notReporting.shardId()))
        );
        // a shard of a remote cluster, whose restores are not in this cluster state
        assertRejectedWith503(restoring.state(), List.of(noCopyIterator(randomAlphaOfLength(5), remote)));
        // there is no cluster state to look at
        assertRejectedWith503(null, List.of(noCopyIterator(null, restoring.shardId())));
    }

    private static void assertRejectedWith503(ClusterState state, List<SearchShardIterator> shardIterators) {
        final var e = expectThrows(
            SearchPhaseExecutionException.class,
            () -> SearchPhase.doCheckNoMissingShards("query", disallowPartialResults(), shardIterators, state)
        );
        assertThat(e.getCause(), nullValue());
        assertThat(e.status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
    }

    /**
     * With partial results allowed there is no up-front rejection, so a missing shard that is being restored is recorded as a failure
     * of that shard, which keeps its status and type.
     */
    public void testMissingShardBeingRestoredFailsOnlyThatShardWithPartialResults() {
        final var restoring = RestoringShardTestState.restoringIndex(
            ClusterState.EMPTY_STATE,
            Metadata.DEFAULT_PROJECT_ID,
            "restoring",
            randomUUID(),
            true
        );
        this.clusterState = restoring.state();
        final var shardIt = noCopyIterator(null, restoring.shardId());
        final var other = noCopyIterator(null, new ShardId("other", randomUUID(), 0));
        final var searchRequest = new SearchRequest().allowPartialSearchResults(true);
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(2)) {
            final var action = createAction(
                searchRequest,
                phaseResults,
                ActionListener.wrap(r -> {}, e -> {}),
                false,
                new AtomicLong(),
                null,
                null,
                List.of(shardIt, other)
            );

            action.doRun(Map.of(shardIt, 0, other, 1));

            List<ShardSearchFailure> failures = action.buildShardFailures();
            assertThat(failures, hasSize(2));
            final var restoringFailure = failures.stream().filter(f -> f.shard().getShardId().equals(restoring.shardId())).findAny();
            assertTrue(restoringFailure.isPresent());
            assertThat(restoringFailure.get().getCause(), instanceOf(ShardRestoringException.class));
            assertThat(restoringFailure.get().status(), equalTo(RestStatus.FORBIDDEN));
            final var otherFailure = failures.stream().filter(f -> f.shard().getShardId().equals(other.shardId())).findAny();
            assertTrue(otherFailure.isPresent());
            assertThat(otherFailure.get().getCause(), instanceOf(NoShardAvailableActionException.class));
            assertThat(otherFailure.get().status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
        }
    }

    /**
     * An index-not-found failure is folded into the generic 503 failure, as it may only mean that the shard is no longer on that node,
     * unless the shard reported that the index was deleted, in which case it is kept so that the search returns a 404.
     */
    public void testOnShardFailureKeepsIndexDeletedFailure() {
        final var shardId = new ShardId("index", "_na_", 0);
        final var target = new SearchShardTarget(null, shardId, null);
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(2)) {
            final var action = createAction(
                new SearchRequest().allowPartialSearchResults(true),
                phaseResults,
                ActionListener.wrap(r -> {}, e -> {}),
                false,
                new AtomicLong()
            );
            action.onShardFailure(0, target, new IndexNotFoundException(shardId.getIndex()));
            final var deleted = new IndexNotFoundException(shardId.getIndex());
            deleted.addMetadata(SearchService.INDEX_DELETED_METADATA_KEY, "true");
            action.onShardFailure(1, target, new RemoteTransportException("remote", deleted));

            List<ShardSearchFailure> failures = action.buildShardFailures();
            assertThat(failures.get(0).getCause(), instanceOf(NoShardAvailableActionException.class));
            assertThat(failures.get(0).status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
            assertThat(ExceptionsHelper.unwrapCause(failures.get(1).getCause()), instanceOf(IndexNotFoundException.class));
            assertThat(failures.get(1).status(), equalTo(RestStatus.NOT_FOUND));
        }
    }

    /**
     * A shard-not-available failure that is not a restoring shard is still folded into the generic 503 failure, and a restoring shard's
     * failure is not, whichever way it reaches {@code onShardFailure}.
     */
    public void testOnShardFailureKeepsShardRestoringButGroupsOtherUnavailableFailures() {
        final var shardId = new ShardId("index", "_na_", 0);
        final var target = new SearchShardTarget(null, shardId, null);
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(2)) {
            final var action = createAction(
                new SearchRequest().allowPartialSearchResults(true),
                phaseResults,
                ActionListener.wrap(r -> {}, e -> {}),
                false,
                new AtomicLong()
            );
            action.onShardFailure(0, target, new ShardRestoringException("index", randomUUID()));
            action.onShardFailure(1, target, new ShardNotFoundException(shardId));

            List<ShardSearchFailure> failures = action.buildShardFailures();
            assertThat(failures.get(0).getCause(), instanceOf(ShardRestoringException.class));
            assertThat(failures.get(0).status(), equalTo(RestStatus.FORBIDDEN));
            assertThat(failures.get(1).getCause(), instanceOf(NoShardAvailableActionException.class));
            assertThat(failures.get(1).status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
        }
    }

    public void testMaybeReEncode() {
        String[] nodeIds = new String[] { "node1", "node2", "node3" };
        AtomicInteger idGenerator = new AtomicInteger(0);
        Map<ShardId, SearchContextIdForNode> originalShardIdMap = randomMap(
            10,
            20,
            () -> new Tuple<>(
                new ShardId("index", "index-uuid", idGenerator.getAndIncrement()),
                new SearchContextIdForNode(
                    null,
                    randomFrom(nodeIds),
                    new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), randomUUID())
                )
            )
        );
        PointInTimeBuilder pointInTimeBuilder = new PointInTimeBuilder(
            SearchContextId.encode(originalShardIdMap, Collections.emptyMap(), TransportVersion.current(), List.of())
        );

        final DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder();
        Arrays.stream(nodeIds).forEach(id -> nodesBuilder.add(DiscoveryNodeUtils.create(id)));
        DiscoveryNodes nodes = nodesBuilder.build();
        final Set<ShardSearchContextId> markedContexts = new CopyOnWriteArraySet<>();
        SearchTransportService searchTransportService = new SearchTransportService(mockTransportService, null, null) {

            @Override
            public void sendMarkContextAsRelocating(
                Transport.Connection connection,
                ShardSearchContextId contextId,
                ActionListener<SearchFreeContextResponse> listener
            ) {
                markedContexts.add(contextId);
            }

            @Override
            public Transport.Connection getConnection(String clusterAlias, DiscoveryNode node) {
                return new SearchAsyncActionTests.MockConnection(node);
            }
        };

        {
            // case 1, result shard ids are identical to original PIT ids
            ArrayList<SearchPhaseResult> results = new ArrayList<>();
            for (ShardId shardId : originalShardIdMap.keySet()) {
                SearchContextIdForNode searchContextIdForNode = originalShardIdMap.get(shardId);
                SearchPhaseResult result;
                SearchShardTarget shardTarget = new SearchShardTarget(
                    searchContextIdForNode.getNode(),
                    shardId,
                    searchContextIdForNode.getClusterAlias()
                );
                if (frequently()) {
                    result = new PhaseResult(searchContextIdForNode.getSearchContextId()).withShardTarget(shardTarget);
                } else {
                    result = QuerySearchResult.nullInstance();
                    result.setShardIndex(shardId.id());
                    result.setSearchShardTarget(shardTarget);
                }
                results.add(result);
            }
            BytesReference reEncodedId = AbstractSearchAsyncAction.maybeReEncodeNodeIds(
                pointInTimeBuilder,
                results,
                new NamedWriteableRegistry(ClusterModule.getNamedWriteables()),
                TransportVersionUtils.randomCompatibleVersion(),
                searchTransportService,
                nodes,
                logger
            );
            assertEquals(0, markedContexts.size());
            assertSame(reEncodedId, pointInTimeBuilder.getEncodedId());
        }
        markedContexts.clear();
        {
            // case 2, some results are from different nodes but have same context Ids
            ArrayList<SearchPhaseResult> results = new ArrayList<>();
            Set<ShardId> shardsWithSwappedNodes = new HashSet<>();
            // pick at least one shard that must swap, so the re-encoded id is guaranteed to differ from the original
            ShardId mustSwap = randomFrom(originalShardIdMap.keySet());
            for (ShardId shardId : originalShardIdMap.keySet()) {
                SearchContextIdForNode searchContextIdForNode = originalShardIdMap.get(shardId);
                // only swap node for ids there have a non-null node id, i.e. those that didn't fail when opening a PIT
                if ((shardId.equals(mustSwap) || randomBoolean()) && searchContextIdForNode.getNode() != null) {
                    // swap to a different node
                    SearchPhaseResult result;
                    SearchShardTarget otherNode = new SearchShardTarget("otherNode", shardId, searchContextIdForNode.getClusterAlias());
                    if (frequently()) {
                        result = new PhaseResult(searchContextIdForNode.getSearchContextId()).withShardTarget(otherNode);
                    } else {
                        result = QuerySearchResult.nullInstance();
                        result.setShardIndex(shardId.id());
                        result.setSearchShardTarget(otherNode);
                    }
                    results.add(result);
                    shardsWithSwappedNodes.add(shardId);
                } else {
                    results.add(
                        new PhaseResult(searchContextIdForNode.getSearchContextId()).withShardTarget(
                            new SearchShardTarget(searchContextIdForNode.getNode(), shardId, searchContextIdForNode.getClusterAlias())
                        )
                    );
                }
            }
            BytesReference reEncodedId = AbstractSearchAsyncAction.maybeReEncodeNodeIds(
                pointInTimeBuilder,
                results,
                new NamedWriteableRegistry(ClusterModule.getNamedWriteables()),
                TransportVersionUtils.randomCompatibleVersion(),
                searchTransportService,
                nodes,
                logger
            );
            assertNotSame(reEncodedId, pointInTimeBuilder.getEncodedId());
            SearchContextId reEncodedPit = SearchContextId.decode(
                new NamedWriteableRegistry(ClusterModule.getNamedWriteables()),
                reEncodedId
            );
            assertEquals(originalShardIdMap.size(), reEncodedPit.shards().size());
            for (ShardId shardId : originalShardIdMap.keySet()) {
                SearchContextIdForNode original = originalShardIdMap.get(shardId);
                SearchContextIdForNode reEncoded = reEncodedPit.shards().get(shardId);
                assertNotNull(reEncoded);
                if (shardsWithSwappedNodes.contains(shardId)) {
                    assertNotEquals(original.getNode(), reEncoded.getNode());
                    assertTrue(markedContexts.contains(reEncoded.getSearchContextId()));
                } else {
                    assertEquals(original.getNode(), reEncoded.getNode());
                    assertFalse(markedContexts.contains(reEncoded.getSearchContextId()));
                }
                assertEquals(original.getSearchContextId(), reEncoded.getSearchContextId());
            }
        }
        markedContexts.clear();
        {
            // case 3, result shard ids are identical to original PIT id but some are missing. Stay with original PIT id in this case
            ArrayList<SearchPhaseResult> results = new ArrayList<>();
            for (ShardId shardId : originalShardIdMap.keySet()) {
                SearchContextIdForNode searchContextIdForNode = originalShardIdMap.get(shardId);
                if (randomBoolean()) {
                    results.add(
                        new PhaseResult(searchContextIdForNode.getSearchContextId()).withShardTarget(
                            new SearchShardTarget(searchContextIdForNode.getNode(), shardId, searchContextIdForNode.getClusterAlias())
                        )
                    );
                }
            }
            BytesReference reEncodedId = AbstractSearchAsyncAction.maybeReEncodeNodeIds(
                pointInTimeBuilder,
                results,
                new NamedWriteableRegistry(ClusterModule.getNamedWriteables()),
                TransportVersionUtils.randomCompatibleVersion(),
                searchTransportService,
                nodes,
                logger
            );
            assertSame(reEncodedId, pointInTimeBuilder.getEncodedId());
        }
    }

    public void testNonRetriableExceptionSkipsReplicaRetry() {
        ShardId shardId = new ShardId("index", "_na_", 0);
        SearchShardIterator shardIt = new SearchShardIterator(
            null,
            shardId,
            List.of("node1", "node2"),
            null,
            null,
            null,
            false,
            false,
            SplitShardCountSummary.UNSET
        );
        SearchShardTarget primaryTarget = shardIt.nextOrNull();

        AtomicInteger retryCount = new AtomicInteger();
        AtomicBoolean groupFailureFired = new AtomicBoolean();
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createRetryTrackingAction(
                new SearchRequest().allowPartialSearchResults(true),
                phaseResults,
                retryCount,
                groupFailureFired
            );

            action.onShardFailure(0, primaryTarget, shardIt, new QueryShardException(shardId.getIndex(), "unsupported query", null));
        }

        assertEquals("non-retriable error should not trigger a retry", 0, retryCount.get());
        assertTrue("onShardGroupFailure must fire when copies remain but exception is non-retriable", groupFailureFired.get());
    }

    public void testSearchTimeoutExceptionSkipsReplicaRetry() {
        ShardId shardId = new ShardId("index", "_na_", 0);
        SearchShardIterator shardIt = new SearchShardIterator(
            null,
            shardId,
            List.of("node1", "node2"),
            null,
            null,
            null,
            false,
            false,
            SplitShardCountSummary.UNSET
        );
        SearchShardTarget primaryTarget = shardIt.nextOrNull();

        AtomicInteger retryCount = new AtomicInteger();
        AtomicBoolean groupFailureFired = new AtomicBoolean();
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createRetryTrackingAction(
                new SearchRequest().allowPartialSearchResults(false),
                phaseResults,
                retryCount,
                groupFailureFired
            );

            action.onShardFailure(0, primaryTarget, shardIt, new SearchTimeoutException(primaryTarget, "Time exceeded"));
        }

        assertEquals("SearchTimeoutException must not trigger a replica retry even when a copy is available", 0, retryCount.get());
        assertTrue("onShardGroupFailure must fire so the timeout is surfaced to the caller", groupFailureFired.get());
    }

    public void testRetriableExceptionTriesNextCopy() {
        ShardId shardId = new ShardId("index", "_na_", 0);
        SearchShardIterator shardIt = new SearchShardIterator(
            null,
            shardId,
            List.of("node1", "node2"),
            null,
            null,
            null,
            false,
            false,
            SplitShardCountSummary.UNSET
        );
        SearchShardTarget primaryTarget = shardIt.nextOrNull();

        AtomicInteger retryCount = new AtomicInteger();
        AtomicBoolean groupFailureFired = new AtomicBoolean();
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createRetryTrackingAction(
                new SearchRequest().allowPartialSearchResults(true),
                phaseResults,
                retryCount,
                groupFailureFired
            );

            action.onShardFailure(0, primaryTarget, shardIt, new ShardNotFoundException(shardId));
        }

        assertEquals("retriable error with copies remaining should retry once", 1, retryCount.get());
        assertFalse("onShardGroupFailure must not fire when retrying", groupFailureFired.get());
    }

    public void testMissingContextIsRetriedOnlyForRetryableContextIds() {
        var retryableContextId = new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), UUIDs.randomBase64UUID());
        assertTrue("the context may exist on another copy", retriesAfterMissingContext(retryableContextId, false));
        assertFalse("there is no other copy left", retriesAfterMissingContext(retryableContextId, true));
        assertFalse("no context id", retriesAfterMissingContext(null, false));
        var nonRetryableContextId = new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong());
        assertFalse("the context cannot be rebuilt on another copy", retriesAfterMissingContext(nonRetryableContextId, false));
    }

    /**
     * Fails the first (or, with {@code failOnLastCopy}, the second and last) of two copies of a shard with a
     * {@link SearchContextMissingException} and returns whether the other copy is tried.
     */
    private boolean retriesAfterMissingContext(ShardSearchContextId contextId, boolean failOnLastCopy) {
        SearchShardIterator shardIt = new SearchShardIterator(
            null,
            new ShardId("index", "_na_", 0),
            List.of("node1", "node2"),
            null,
            contextId,
            contextId == null ? null : TimeValue.timeValueMinutes(1),
            false,
            false,
            SplitShardCountSummary.UNSET
        );
        SearchShardTarget target = shardIt.nextOrNull();
        if (failOnLastCopy) {
            target = shardIt.nextOrNull();
        }
        AtomicInteger retryCount = new AtomicInteger();
        AtomicBoolean groupFailureFired = new AtomicBoolean();
        try (ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createRetryTrackingAction(
                new SearchRequest().allowPartialSearchResults(true),
                phaseResults,
                retryCount,
                groupFailureFired
            );
            var missingContext = new SearchContextMissingException(
                new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong())
            );
            action.onShardFailure(0, target, shardIt, missingContext);
        } finally {
            // createAction starts a new thread pool and transport service on every call, and only the last ones are closed after the test
            cleanTransportService();
        }
        assertEquals("the shard fails exactly when it is not retried", retryCount.get() == 0, groupFailureFired.get());
        return retryCount.get() > 0;
    }

    public void testOnShardFailure_IgnoresInternalTaskCancelledException() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        Set<ShardSearchContextId> requestIds = new HashSet<>();
        List<Tuple<String, String>> nodeLookups = new ArrayList<>();
        int numFailures = randomIntBetween(2, 5);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = phaseResults(requestIds, nodeLookups, numFailures);
        var shardIterators = createShardIterators(numFailures);

        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
            searchRequest,
            phaseResults,
            listener,
            false,
            new AtomicLong(),
            null,
            null,
            shardIterators
        );

        // Add a non-TaskCancelledException to confirm that it is not ignored
        SearchShardIterator firstShardIterator = shardIterators.getFirst();
        var nonInternalException = new IllegalArgumentException("not cancel exception");
        action.onShardFailure(firstShardIterator.shardId().id(), firstShardIterator.nextOrNull(), firstShardIterator, nonInternalException);

        // Add failures due to internal TaskCancelledException for the rest of the shards to confirm we ignore them
        for (int i = 1; i < numFailures; i++) {
            SearchShardIterator shardIterator = shardIterators.get(i);
            action.onShardFailure(
                shardIterator.shardId().id(),
                shardIterator.nextOrNull(),
                shardIterator,
                new TaskCancelledException(INTERNAL_PARTIAL_RESULTS_CANCEL_REASON)
            );
        }

        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertThat(searchPhaseExecutionException.getSuppressed(), emptyArray());
        // Confirm that we include the non-TaskCancelledException and use the appropriate status code
        assertThat(searchPhaseExecutionException.shardFailures(), hasSize(1));
        assertThat(searchPhaseExecutionException.shardFailures().getFirst().getCause(), equalTo(nonInternalException));
        assertThat(searchPhaseExecutionException.getMessage(), containsString("Partial shards failure"));
        assertThat(searchPhaseExecutionException.status(), equalTo(ExceptionsHelper.status(nonInternalException)));
        assertEquals(nodeLookups, resolvedNodes);
        assertEquals(requestIds, releasedContexts);
    }

    public void testOnShardFailure_HandlesNonInternalTaskCancelledException() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        Set<ShardSearchContextId> requestIds = new HashSet<>();
        List<Tuple<String, String>> nodeLookups = new ArrayList<>();
        int numFailures = randomIntBetween(2, 5);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = phaseResults(requestIds, nodeLookups, numFailures);
        var shardIterators = createShardIterators(numFailures);

        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
            searchRequest,
            phaseResults,
            listener,
            false,
            new AtomicLong(),
            null,
            null,
            shardIterators
        );

        AtomicReference<TaskCancelledException> nonInternalCancel = new AtomicReference<>();
        // Add non-internal TaskCancelledExceptions. The first will trigger the internal cancel, after which all further
        // TaskCancelledExceptions will be ignored
        for (int i = 0; i < numFailures; i++) {
            TaskCancelledException anException = new TaskCancelledException("non-internal cancel " + i);
            if (i == 0) {
                nonInternalCancel.set(anException);
            }
            SearchShardIterator shardIterator = shardIterators.get(i);
            action.onShardFailure(shardIterator.shardId().id(), shardIterator.nextOrNull(), shardIterator, anException);
        }

        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertThat(searchPhaseExecutionException.getSuppressed(), emptyArray());
        // Confirm that we include only the first non-internal TaskCancelledException and use its status code
        assertThat(searchPhaseExecutionException.shardFailures(), hasSize(1));
        assertThat(searchPhaseExecutionException.shardFailures().getFirst().getCause(), equalTo(nonInternalCancel.get()));
        assertThat(searchPhaseExecutionException.getMessage(), containsString("Partial shards failure"));
        assertThat(searchPhaseExecutionException.status(), equalTo(nonInternalCancel.get().status()));
        assertEquals(nodeLookups, resolvedNodes);
        assertEquals(requestIds, releasedContexts);
    }

    public void testOnShardFailure_HandlesAllShardsFailedDueToInternalTaskCancelledException() {
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false);
        AtomicReference<Exception> exception = new AtomicReference<>();
        ActionListener<SearchResponse> listener = ActionListener.wrap(response -> fail("onResponse should not be called"), exception::set);
        Set<ShardSearchContextId> requestIds = new HashSet<>();
        List<Tuple<String, String>> nodeLookups = new ArrayList<>();
        int numFailures = randomIntBetween(1, 5);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(numFailures);
        var shardIterators = createShardIterators(numFailures);

        SearchTask task = new SearchTask(
            randomLong(),
            randomAlphaOfLength(6),
            randomAlphaOfLength(6),
            () -> randomAlphaOfLength(6),
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
            searchRequest,
            phaseResults,
            listener,
            false,
            new AtomicLong(),
            null,
            null,
            shardIterators,
            task
        );

        // Set the task cancellation reason so that all the internal TaskCancelledExceptions are ignored
        TaskCancelHelper.cancel(task, INTERNAL_PARTIAL_RESULTS_CANCEL_REASON);

        for (int i = 0; i < numFailures; i++) {
            SearchShardIterator shardIterator = shardIterators.get(i);
            action.onShardFailure(
                i,
                new SearchShardTarget(
                    shardIterator.getTargetNodeIds().getFirst(),
                    shardIterator.shardId(),
                    shardIterator.getClusterAlias()
                ),
                shardIterator,
                new TaskCancelledException(INTERNAL_PARTIAL_RESULTS_CANCEL_REASON)
            );
        }
        assertThat(exception.get(), instanceOf(SearchPhaseExecutionException.class));
        SearchPhaseExecutionException searchPhaseExecutionException = (SearchPhaseExecutionException) exception.get();
        assertThat(searchPhaseExecutionException.getSuppressed(), emptyArray());
        assertThat(searchPhaseExecutionException.shardFailures(), empty());
        // Confirm that the placeholder exception is used as the cause and that the status is INTERNAL_SERVER_ERROR
        assertThat(searchPhaseExecutionException.getCause().getMessage(), equalTo(ALL_SHARDS_FAILED_DUE_TO_INTERNAL_CANCEL));
        assertThat(searchPhaseExecutionException.getMessage(), containsString(ALL_SHARDS_FAILED_DUE_TO_INTERNAL_CANCEL));
        assertThat(searchPhaseExecutionException.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertEquals(nodeLookups, resolvedNodes);
        assertEquals(requestIds, releasedContexts);
    }

    public void testAccumulateDirectoryMetricsMergesAcrossShards() {
        int numShards = 5;
        long expectedBytesRead = 0;
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(numShards)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            assertTrue(action.getMergedDirectoryMetrics().isEmpty());
            for (int i = 0; i < numShards; i++) {
                long shardBytes = (i + 1) * 7L;
                expectedBytesRead += shardBytes;
                action.accumulateDirectoryMetrics(storeMetrics(shardBytes));
            }
            DirectoryMetrics observed = action.getMergedDirectoryMetrics();
            assertFalse(observed.isEmpty());
            assertEquals(expectedBytesRead, observed.metrics(StoreMetrics.NAME).cast(StoreMetrics.class).getBytesRead());
        }
    }

    public void testFailedSearchKeepsWhatShardsReported() {
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(3)) {
            AtomicReference<Exception> failure = new AtomicReference<>();
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.wrap(r -> fail("search should fail"), failure::set),
                false,
                new AtomicLong()
            );
            action.accumulateDirectoryMetrics(searchLoad(new SearchLoadMetrics(100, 60, 5)));
            action.accumulateDirectoryMetrics(searchLoad(new SearchLoadMetrics(50, 40, 7)));
            action.onPhaseFailure("query", "", new TaskCancelledException("cancelled"));
            assertNotNull(failure.get());
            assertEquals(
                new SearchLoadMetrics(150, 100, 12),
                action.task.directoryMetricsSoFar().metrics(SearchLoadMetrics.NAME).cast(SearchLoadMetrics.class)
            );
        }
    }

    public void testAccumulateDirectoryMetricsSkipsEmptyMetrics() {
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(3)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            for (int i = 0; i < 3; i++) {
                action.accumulateDirectoryMetrics(DirectoryMetrics.EMPTY);
            }
            assertTrue(action.getMergedDirectoryMetrics().isEmpty());
        }
    }

    public void testConcurrentDirectoryMetricsAccumulation() throws Exception {
        int numShards = randomIntBetween(10, 100);
        long perShardBytes = randomIntBetween(10, 100);
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(numShards)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            int concurrency = 4;
            CountDownLatch start = new CountDownLatch(1);
            Thread[] threads = new Thread[concurrency];
            AtomicInteger remaining = new AtomicInteger(numShards);
            for (int t = 0; t < concurrency; t++) {
                threads[t] = new Thread(() -> {
                    safeAwait(start);
                    while (remaining.getAndDecrement() > 0) {
                        action.accumulateDirectoryMetrics(storeMetrics(perShardBytes));
                    }
                });
                threads[t].start();
            }
            start.countDown();
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertEquals(
                numShards * perShardBytes,
                action.getMergedDirectoryMetrics().metrics(StoreMetrics.NAME).cast(StoreMetrics.class).getBytesRead()
            );
        }
    }

    public void testRecordStoreMetricsReportsMergedBytesRead() {
        int numShards = randomIntBetween(1, 5);
        long expectedBytesRead = 0;
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(numShards)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            for (int i = 0; i < numShards; i++) {
                long shardBytes = (i + 1) * 13L;
                expectedBytesRead += shardBytes;
                action.accumulateDirectoryMetrics(storeMetrics(shardBytes));
            }
            searchResponseMetrics.recordDirectoryMetrics(action.getMergedDirectoryMetrics(), searchRequestAttributes);
            List<Measurement> measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, STORE_BYTES_READ_HISTOGRAM_NAME);
            assertThat(measurements, hasSize(1));
            assertThat(measurements.get(0).value(), equalTo(expectedBytesRead));
        }
    }

    public void testRecordStoreMetricsSkipsEmpty() {
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            searchResponseMetrics.recordDirectoryMetrics(DirectoryMetrics.EMPTY, searchRequestAttributes);
            List<Measurement> measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, STORE_BYTES_READ_HISTOGRAM_NAME);
            assertThat(measurements, empty());
        }
    }

    public void testRecordStoreMetricsReportsCacheMissWaitInMilliseconds() {
        // 3.5 ms: a fractional millisecond must survive, a long histogram would have recorded 3
        List<Measurement> measurements = recordCacheMissWait(cacheMissWait(1, 3_500_000));
        assertThat(measurements, hasSize(1));
        assertTrue(measurements.get(0).isDouble());
        assertThat(measurements.get(0).getDouble(), equalTo(3.5));
    }

    public void testRecordStoreMetricsSkipsCacheMissWaitWhenThereWasNone() {
        // no blob store cache metric at all, as on a stateful node, and a blob store cache metric that recorded no waits
        assertThat(recordCacheMissWait(directoryMetricsOf(new DirectoryMetricsTests.Counter()), cacheMissWait(0, 0)), empty());
    }

    public void testRecordStoreMetricsRecordsCacheMissWaitOfZeroNanos() {
        List<Measurement> measurements = recordCacheMissWait(cacheMissWait(1, 0));
        assertThat(measurements, hasSize(1));
        assertThat(measurements.get(0).getDouble(), equalTo(0.0));
    }

    public void testRecordStoreMetricsRecordsCacheMissWaitWithSearchRequestAttributes() {
        // the attributes the other search response metrics carry, so the wait can be broken down the same way
        searchRequestAttributes = Map.of("query_type", "hits_only", "target", "user");
        List<Measurement> measurements = recordCacheMissWait(cacheMissWait(1, 1_000_000));
        assertThat(measurements, hasSize(1));
        assertThat(measurements.get(0).attributes(), equalTo(searchRequestAttributes));
    }

    /**
     * Runs {@link SearchResponseMetrics#recordDirectoryMetrics} once for each of {@code calls}, and returns everything recorded to the
     * cache miss wait histogram. A single action is used for all calls, because each {@code createAction} replaces the test's thread pool.
     */
    private List<Measurement> recordCacheMissWait(DirectoryMetrics... calls) {
        try (ArraySearchPhaseResults<SearchPhaseResult> results = new ArraySearchPhaseResults<>(1)) {
            AbstractSearchAsyncAction<SearchPhaseResult> action = createAction(
                new SearchRequest(),
                results,
                ActionListener.noop(),
                true,
                new AtomicLong()
            );
            for (DirectoryMetrics directoryMetrics : calls) {
                searchResponseMetrics.recordDirectoryMetrics(directoryMetrics, searchRequestAttributes);
            }
            return meterRegistry.getRecorder().getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, CACHE_MISS_WAIT_HISTOGRAM_NAME);
        }
    }

    private static DirectoryMetrics cacheMissWait(long waits, long waitNanos) {
        return directoryMetricsOf(new CacheMissWait(waits, waitNanos));
    }

    /**
     * Stands in for the blob store cache metric of the stateless plugin, which is not on the classpath of this module. It is
     * registered under the same name and implements the same interface.
     */
    private static class CacheMissWait extends DirectoryMetricsTests.Counter implements CacheMissWaitMetrics {
        private final long waits;
        private final long waitNanos;

        CacheMissWait(long waits, long waitNanos) {
            super(0);
            this.waits = waits;
            this.waitNanos = waitNanos;
        }

        @Override
        public String getWriteableName() {
            return DirectoryMetrics.BLOB_STORE_CACHE_METRICS_NAME;
        }

        @Override
        public long getWaits() {
            return waits;
        }

        @Override
        public long getWaitTime() {
            return waitNanos;
        }
    }

    private static DirectoryMetrics directoryMetricsOf(DirectoryMetricsTests.Counter metric) {
        DirectoryMetrics.Builder builder = new DirectoryMetrics.Builder();
        builder.add(metric.getWriteableName(), metric);
        return builder.build();
    }

    private static DirectoryMetrics searchLoad(SearchLoadMetrics load) {
        DirectoryMetrics.Builder builder = new DirectoryMetrics.Builder();
        builder.add(SearchLoadMetrics.NAME, load);
        return builder.build();
    }

    private static DirectoryMetrics storeMetrics(long bytesRead) {
        DirectoryMetrics.Builder builder = new DirectoryMetrics.Builder();
        builder.add(StoreMetrics.NAME, new StoreMetrics(bytesRead));
        return builder.build();
    }

    private AbstractSearchAsyncAction<SearchPhaseResult> createRetryTrackingAction(
        SearchRequest request,
        ArraySearchPhaseResults<SearchPhaseResult> results,
        AtomicInteger retryCount,
        AtomicBoolean groupFailureFired
    ) {
        return createAction(
            request,
            results,
            ActionListener.noop(),
            true,
            new AtomicLong(),
            retryCount::incrementAndGet,
            () -> groupFailureFired.set(true)
        );
    }

    private static ArraySearchPhaseResults<SearchPhaseResult> phaseResults(
        Set<ShardSearchContextId> contextIds,
        List<Tuple<String, String>> nodeLookups,
        int numFailures
    ) {
        int numResults = randomIntBetween(1, 10);
        ArraySearchPhaseResults<SearchPhaseResult> phaseResults = new ArraySearchPhaseResults<>(numResults + numFailures);

        for (int i = 0; i < numResults; i++) {
            ShardSearchContextId contextId = new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong());
            contextIds.add(contextId);
            SearchPhaseResult phaseResult = new PhaseResult(contextId);
            String resultClusterAlias = randomBoolean() ? null : randomAlphaOfLengthBetween(5, 10);
            String resultNodeId = randomAlphaOfLengthBetween(5, 10);
            ShardId resultShardId = new ShardId("index", "index-uuid", i);
            nodeLookups.add(Tuple.tuple(resultClusterAlias, resultNodeId));
            phaseResult.setSearchShardTarget(new SearchShardTarget(resultNodeId, resultShardId, resultClusterAlias));
            phaseResult.setShardIndex(i);
            phaseResults.consumeResult(phaseResult, () -> {});
        }
        return phaseResults;
    }

    private static ArrayList<SearchShardIterator> createShardIterators(int numFailures) {
        var shardIterators = new ArrayList<SearchShardIterator>();
        for (int i = 0; i < numFailures; i++) {
            ShardId shardId = new ShardId("index", "index-uuid", i);
            String clusterAlias = randomBoolean() ? null : randomAlphaOfLengthBetween(5, 10);
            SearchShardIterator shardIterator = new SearchShardIterator(
                clusterAlias,
                shardId,
                List.of("node1", "node2"),
                null,
                null,
                null,
                false,
                false,
                SplitShardCountSummary.UNSET
            );
            shardIterators.add(shardIterator);
        }
        return shardIterators;
    }

    private static final class PhaseResult extends SearchPhaseResult {
        PhaseResult(ShardSearchContextId contextId) {
            this.contextId = contextId;
        }

        PhaseResult withShardTarget(SearchShardTarget shardTarget) {
            PhaseResult phaseResult = new PhaseResult(contextId);
            phaseResult.setSearchShardTarget(shardTarget);
            return phaseResult;
        }

        @Override
        public void writeTo(StreamOutput out) {

        }
    }
}
