/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.admin.indices.validate.query.ValidateQueryAction;
import org.elasticsearch.action.admin.indices.validate.query.ValidateQueryResponse;
import org.elasticsearch.action.explain.ExplainResponse;
import org.elasticsearch.action.explain.TransportExplainAction;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchQueryThenFetchAsyncAction;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchShardsRequest;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.search.TransportSearchShardsAction;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.Compression;
import org.elasticsearch.transport.TransportMessageListener;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.TransportSettings;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * The documents that the terms lookups of a search name are fetched a few at a time, and the values read from them are charged to the
 * request breaker of the coordinating node until the search responds.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class TermsLookupReservationIT extends ESIntegTestCase {

    private static final String INDEX = "test";
    private static final String LOOKUP_INDEX = "lookups";
    // a search that looks up all of them trips a request breaker limit of 1mb before the last ones have started
    private static final int LOOKUP_DOCS = 12;
    // enough values for a few lookups to go over a request breaker limit of 1mb
    private static final int VALUES_PER_LOOKUP_DOC = 4000;
    private static final String ORIGIN_HEADER = "test-origin";
    /** The actions of the requests that send the query of a search to the data node. */
    private static final Set<String> QUERY_ACTIONS = Set.of(
        SearchTransportService.QUERY_ACTION_NAME,
        SearchQueryThenFetchAsyncAction.NODE_SEARCH_ACTION_NAME
    );

    private static final AtomicInteger fetchesRunning = new AtomicInteger();
    private static final AtomicInteger mostFetchesRunning = new AtomicInteger();
    private static final List<String> fetchOrigins = new ArrayList<>();
    private static volatile CountDownLatch fetchStarted;
    private static volatile CountDownLatch completeFetches;

    private String dataNode;
    private String coordinatingNode;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(FetchTrackingPlugin.class, MockTransportService.TestPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // The test cluster gives some nodes a noop request breaker, which charges nothing.
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
            // One search thread, so that blocking it keeps a search from running its query.
            .put("thread_pool.search.size", 1)
            // The transport charges a request for the bytes it sends, and the values of these lookups compress well, so the test cluster
            // turning compression on would shrink the requests that the tests size the breaker for.
            .put(TransportSettings.TRANSPORT_COMPRESS.getKey(), Compression.Enabled.FALSE)
            .build();
    }

    @Before
    public void resetFetchTracking() {
        fetchesRunning.set(0);
        mostFetchesRunning.set(0);
        synchronized (fetchOrigins) {
            fetchOrigins.clear();
        }
        fetchStarted = new CountDownLatch(1);
        completeFetches = new CountDownLatch(0);
    }

    /**
     * The values of the lookups are in the rewritten request for as long as the search runs, so each lookup adds its values to the
     * charge, which is kept while the query waits to run and released once the search responds. Clauses that look up the same document
     * keep its values once. Each of them writes its own copy of the values into the request for the shard, but the transport charges the
     * request only until it is sent.
     */
    public void testLookupValuesStayChargedUntilTheSearchResponds() throws Exception {
        startCluster();
        long chargedWithoutLookups = chargedWhileTheQueryWaits(QueryBuilders.termQuery("id", "id-0"));
        long chargedPerLookup = chargedWhileTheQueryWaits(lookups(1)) - chargedWithoutLookups;
        assertThat(chargedPerLookup, greaterThan(0L));

        int lookups = between(2, LOOKUP_DOCS);
        assertThat(chargedWhileTheQueryWaits(lookups(lookups)) - chargedWithoutLookups, equalTo(lookups * chargedPerLookup));

        int clauses = between(2, 2 * LOOKUP_DOCS);
        assertThat(chargedWhileTheQueryWaits(sameLookup(clauses)) - chargedWithoutLookups, equalTo(chargedPerLookup));
    }

    /**
     * The request that sends the query to the data node holds a copy of the lookup values only until it is sent, so a lookup is charged
     * the same while the query waits, however many shards of the index the data node holds.
     */
    public void testCopiesAreNotChargedOnceSent() throws Exception {
        startCluster();
        long oneShard = chargedForOneLookupOn(1);
        assertThat(oneShard, greaterThan(0L));
        assertThat(chargedForOneLookupOn(between(2, 4)), equalTo(oneShard));
    }

    /**
     * The _explain endpoint sends the query to the single shard that holds the document, so a lookup in an explain is charged for one copy
     * of its values however many shards the index has.
     */
    public void testExplainChargesForOneShardRegardlessOfIndexShardCount() throws Exception {
        startCluster();
        long twoShards = explainChargedForOneLookupOn(2);
        assertThat(twoShards, greaterThan(0L));
        assertThat(explainChargedForOneLookupOn(3), equalTo(twoShards));
    }

    /**
     * Explain, validate query and search shards also send the rewritten query on to the shards, so they keep the values of its lookups
     * charged until they respond, along with the copy of the values in the one request that each of them sends here.
     */
    public void testLookupValuesStayChargedUntilOtherApisRespond() throws Exception {
        startCluster();
        long valuesPerLookup = chargedWhileTheQueryWaits(lookups(1)) - chargedWhileTheQueryWaits(QueryBuilders.termQuery("id", "id-0"));
        assertThat(valuesPerLookup, greaterThan(0L));
        long chargedPerLookup = valuesPerLookup + copyBytes();
        int lookups = between(1, LOOKUP_DOCS);

        assertLookupsChargedWhileTheShardRequestWaits(
            TransportExplainAction.TYPE.name() + "[s]",
            lookups,
            chargedPerLookup,
            query -> client(coordinatingNode).prepareExplain(INDEX, "1").setQuery(query).execute()
        );
        assertLookupsChargedWhileTheShardRequestWaits(
            ValidateQueryAction.NAME + "[s]",
            lookups,
            chargedPerLookup,
            query -> client(coordinatingNode).admin().indices().prepareValidateQuery(INDEX).setQuery(query).execute()
        );
        assertLookupsChargedWhileTheShardRequestWaits(
            SearchTransportService.QUERY_CAN_MATCH_NODE_NAME,
            lookups,
            chargedPerLookup,
            query -> client(coordinatingNode).execute(
                TransportSearchShardsAction.TYPE,
                new SearchShardsRequest(new String[] { INDEX }, SearchRequest.DEFAULT_INDICES_OPTIONS, query, null, null, true, null)
            )
        );
    }

    /**
     * A search whose lookups resolve more values than the request breaker has room for fails with a 429 while it is rewritten, and
     * leaves nothing charged.
     */
    public void testLookupValuesOverTheRequestBreakerLimitFailTheSearch() throws Exception {
        startCluster();
        updateClusterSettings(Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "1mb"));
        try {
            CircuitBreaker breaker = requestBreaker(coordinatingNode);
            long before = breaker.getUsed();
            long tripsBefore = breaker.getTrippedCount();
            // A search with fewer lookups passes the same limit, so the trip below is not one that every search would hit
            assertHitCount(client(coordinatingNode).prepareSearch(INDEX).setQuery(lookups(2)), 1L);

            resetFetchTracking();
            Exception e = expectThrows(
                Exception.class,
                client(coordinatingNode).prepareSearch(INDEX).setQuery(lookups(LOOKUP_DOCS)).execute()::actionGet
            );
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            assertThat(breaker.getTrippedCount(), greaterThan(tripsBefore));
            assertThat("the lookups that have not started when one trips are not fetched", totalFetches(), lessThan(LOOKUP_DOCS));
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(before)));
        } finally {
            updateClusterSettings(
                Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey())
            );
        }
    }

    /**
     * Like a search, explain, validate query and search shards fail with a 429 when the lookups of their query resolve more values than
     * the request breaker has room for, and leave nothing charged. A breaker trip says nothing about the query, so validate query fails
     * rather than reporting the query as invalid.
     */
    public void testLookupValuesOverTheRequestBreakerLimitFailOtherApis() throws Exception {
        startCluster();
        updateClusterSettings(Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "1mb"));
        try {
            assertLookupsTripTheRequestBreaker(query -> client(coordinatingNode).prepareExplain(INDEX, "1").setQuery(query).execute());
            assertLookupsTripTheRequestBreaker(
                query -> client(coordinatingNode).admin().indices().prepareValidateQuery(INDEX).setQuery(query).execute()
            );
            assertLookupsTripTheRequestBreaker(
                query -> client(coordinatingNode).execute(
                    TransportSearchShardsAction.TYPE,
                    new SearchShardsRequest(new String[] { INDEX }, SearchRequest.DEFAULT_INDICES_OPTIONS, query, null, null, true, null)
                )
            );
        } finally {
            updateClusterSettings(
                Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey())
            );
        }
    }

    /**
     * Clauses that look up the same document each write a copy of its values into the request for the shard, which the transport charges
     * while it writes the request. A search whose values fit while it is rewritten, but whose request does not fit once it is written,
     * fails as a whole with a 429 rather than as failed shards, and leaves nothing charged.
     */
    public void testCopiesOverTheRequestBreakerLimitFailTheSearch() throws Exception {
        startCluster();
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long atRest = breaker.getUsed();
        long chargedForValues = chargedWhileTheQueryWaits(sameLookup(1));
        // room for the values and one copy of them, so a search with more clauses trips while its request is written
        long limit = atRest + chargedForValues + copyBytes();
        updateClusterSettings(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit + "b")
        );
        try {
            Exception e = expectThrows(
                Exception.class,
                client(coordinatingNode).prepareSearch(INDEX).setQuery(sameLookup(between(6, 12))).execute()::actionGet
            );
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            SearchPhaseExecutionException phaseFailure = (SearchPhaseExecutionException) ExceptionsHelper.unwrap(
                e,
                SearchPhaseExecutionException.class
            );
            assertThat("the copies tripped once the request was written, after the rewrite", phaseFailure, notNullValue());
            assertThat("the search fails as a whole rather than as failed shards", phaseFailure.shardFailures(), empty());
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(atRest)));
        } finally {
            updateClusterSettings(
                Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey())
            );
        }
    }

    /**
     * The fetch round sends the query to the shard again, so its request holds another copy of the lookup values, which the transport
     * charges while it writes the request. A search whose fetch request does not fit once it is written, because the room the query
     * request had is taken by then, fails as a whole with a 429 rather than as a failed shard, and leaves nothing charged.
     */
    public void testCopiesOverTheRequestBreakerLimitWhileFetchingFailTheSearch() throws Exception {
        startCluster();
        // a search of a single shard fetches in the same round as it queries, so it takes two shards to fetch in a round of its own
        String index = "fetch_target";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping("id", "type=keyword")
        );
        prepareIndex(index).setId("1").setSource("id", "id-0").get();
        refresh(index);
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long atRest = breaker.getUsed();
        long chargedForValues = chargedWhileTheQueryWaits(index, sameLookup(1));
        // room for the values and for the query request, which holds a copy of them
        long limit = atRest + chargedForValues + 8 * copyBytes();
        // taken once the query request is sent, which leaves less room than the copy that the fetch request holds
        long taken = limit - atRest - chargedForValues - copyBytes() / 2;
        updateClusterSettings(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit + "b")
        );
        boolean roomTaken = false;
        try {
            CountDownLatch blocked = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            internalCluster().getInstance(ThreadPool.class, dataNode).executor(ThreadPool.Names.SEARCH).execute(() -> {
                blocked.countDown();
                safeAwait(release, TimeValue.timeValueSeconds(30));
            });
            ActionFuture<SearchResponse> search;
            CountDownLatch querySent = new CountDownLatch(1);
            try (Releasable ignored = onRequestSent(QUERY_ACTIONS, querySent)) {
                safeAwait(blocked);
                search = client(coordinatingNode).prepareSearch(index)
                    // a can_match round would wait for the search thread that is blocked above
                    .setPreFilterShardSize(Integer.MAX_VALUE)
                    .setQuery(sameLookup(1))
                    .execute();
                safeAwait(querySent);
                breaker.addWithoutBreaking(taken);
                roomTaken = true;
            } finally {
                release.countDown();
            }
            Exception e = expectThrows(Exception.class, search::actionGet);
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            SearchPhaseExecutionException phaseFailure = (SearchPhaseExecutionException) ExceptionsHelper.unwrap(
                e,
                SearchPhaseExecutionException.class
            );
            assertThat(phaseFailure, notNullValue());
            assertThat("the copy tripped once the fetch request was written", phaseFailure.getPhaseName(), equalTo("fetch"));
            assertThat("the search fails as a whole rather than as a failed shard", phaseFailure.shardFailures(), empty());
        } finally {
            if (roomTaken) {
                breaker.addWithoutBreaking(-taken);
            }
            updateClusterSettings(
                Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey())
            );
        }
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(atRest)));
    }

    /**
     * Validate query sends the query to one shard of each index, or to every shard with all_shards, and each request holds a copy of the
     * lookup values, which stays charged until validate query responds. A validate query whose values fit while it is rewritten, but
     * whose requests do not all fit once they are written, fails as a whole with a 429 rather than as failed shards, and leaves nothing
     * charged.
     */
    public void testCopiesOverTheRequestBreakerLimitFailValidateQuery() throws Exception {
        startCluster();
        String index = "validate_target";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(4, 8))
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping("id", "type=keyword")
        );
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long atRest = breaker.getUsed();
        long chargedForValues = chargedWhileTheQueryWaits(lookups(1)) - chargedWhileTheQueryWaits(QueryBuilders.termQuery("id", "id-0"));
        // room for the values and two copies of them, so the one request of a validate query fits, while the third request of a validate
        // query on all shards trips once it is written
        long limit = atRest + chargedForValues + 2 * copyBytes() + copyBytes() / 2;
        updateClusterSettings(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit + "b")
        );
        try {
            ValidateQueryResponse oneShard = client(coordinatingNode).admin()
                .indices()
                .prepareValidateQuery(index)
                .setQuery(lookups(1))
                .get();
            assertThat(oneShard.getTotalShards(), equalTo(1));
            assertThat(oneShard.getFailedShards(), equalTo(0));
            assertTrue(oneShard.isValid());

            Exception e = expectThrows(
                Exception.class,
                client(coordinatingNode).admin()
                    .indices()
                    .prepareValidateQuery(index)
                    .setAllShards(true)
                    .setQuery(lookups(1))
                    .execute()::actionGet
            );
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(atRest)));
        } finally {
            updateClusterSettings(
                Settings.builder().putNull(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey())
            );
        }
    }

    /**
     * A search that collapses its hits runs one more search for the inner hits of each hit. The query of those searches holds the values
     * that the lookups of the first search resolved, so they charge their requests while they are sent, as the first search does. Without
     * lookups, none of these requests is charged.
     */
    public void testInnerHitsSearchesChargeTheirRequestsWhileSent() throws Exception {
        startCluster();
        assertThat(breakersOfQueryRequests(lookups(1)), everyItem(notNullValue()));
        assertThat(breakersOfQueryRequests(QueryBuilders.termQuery("id", "id-0")), everyItem(nullValue()));
    }

    /**
     * However many lookups a search holds, at most {@link QueryRewriteContext#MAX_CONCURRENT_FETCHES} documents are being fetched at any
     * time, in the thread context of the search.
     */
    public void testLookupDocumentsAreFetchedAFewAtATime() throws Exception {
        startCluster();
        assertHitCount(
            client(coordinatingNode).filterWithHeader(Map.of(ORIGIN_HEADER, "search")).prepareSearch(INDEX).setQuery(lookups(LOOKUP_DOCS)),
            1L
        );
        assertThat(mostFetchesRunning.get(), lessThanOrEqualTo(QueryRewriteContext.MAX_CONCURRENT_FETCHES));
        synchronized (fetchOrigins) {
            assertThat(fetchOrigins, hasSize(LOOKUP_DOCS));
            assertThat(fetchOrigins, everyItem(equalTo("search")));
        }
    }

    /**
     * A cancelled search fails without waiting for its lookups, and the documents of the lookups that have not run are not fetched.
     */
    public void testCancelledSearchStopsFetchingLookupDocuments() throws Exception {
        startCluster();
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();
        completeFetches = new CountDownLatch(1);
        try {
            ActionFuture<SearchResponse> search = client(coordinatingNode).prepareSearch(INDEX).setQuery(lookups(LOOKUP_DOCS)).execute();
            safeAwait(fetchStarted);
            List<TaskInfo> searchTasks = clusterAdmin().prepareListTasks().setActions(TransportSearchAction.TYPE.name()).get().getTasks();
            assertThat(searchTasks, hasSize(1));
            clusterAdmin().prepareCancelTasks().setTargetTaskId(searchTasks.get(0).taskId()).get();

            Exception e = expectThrows(Exception.class, () -> search.actionGet(SAFE_AWAIT_TIMEOUT));
            assertThat(ExceptionsHelper.unwrap(e, TaskCancelledException.class), notNullValue());
        } finally {
            completeFetches.countDown();
        }
        // the fetches that were running complete, and nothing starts the ones after them
        assertBusy(() -> {
            assertThat(fetchesRunning.get(), equalTo(0));
            assertThat(clusterAdmin().prepareListTasks().setActions(TransportGetAction.TYPE.name() + "*").get().getTasks(), empty());
        });
        assertThat(totalFetches(), lessThanOrEqualTo(QueryRewriteContext.MAX_CONCURRENT_FETCHES));
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(before)));
    }

    /**
     * Every API that rewrites a query on the coordinating node resolves its lookups, and leaves nothing charged once it has responded.
     */
    public void testApisThatRewriteQueriesResolveLookups() throws Exception {
        startCluster();
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();
        QueryBuilder query = lookups(between(1, LOOKUP_DOCS));

        assertHitCount(client(coordinatingNode).prepareSearch(INDEX).setQuery(query), 1L);
        assertHitCount(client(coordinatingNode).prepareSearch(INDEX).setSize(0).setQuery(query), 1L);

        MultiSearchResponse multiSearchResponse = client(coordinatingNode).prepareMultiSearch()
            .add(client(coordinatingNode).prepareSearch(INDEX).setQuery(query))
            .add(client(coordinatingNode).prepareSearch(INDEX).setQuery(lookups(1)))
            .get();
        try {
            for (MultiSearchResponse.Item item : multiSearchResponse) {
                assertFalse(item.isFailure());
                assertHitCount(item.getResponse(), 1L);
            }
        } finally {
            multiSearchResponse.decRef();
        }

        ExplainResponse explainResponse = client(coordinatingNode).prepareExplain(INDEX, "1").setQuery(query).get();
        assertTrue(explainResponse.isMatch());

        ValidateQueryResponse validateQueryResponse = client(coordinatingNode).admin()
            .indices()
            .prepareValidateQuery(INDEX)
            .setQuery(query)
            .setRewrite(true)
            .get();
        assertTrue(validateQueryResponse.isValid());

        assertResponse(
            client(coordinatingNode).prepareSearch(INDEX).setQuery(query).setScroll(TimeValue.timeValueMinutes(1)),
            scrollResponse -> {
                assertHitCount(scrollResponse, 1L);
                client(coordinatingNode).prepareClearScroll().addScrollId(scrollResponse.getScrollId()).get();
            }
        );

        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(before)));
    }

    /**
     * A lookup that fails the rewrite leaves nothing charged, and neither does one that finds nothing.
     */
    public void testLookupsThatResolveNothing() throws Exception {
        startCluster();
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();

        BoolQueryBuilder missingIndex = lookups(between(1, LOOKUP_DOCS)).should(
            new TermsQueryBuilder("id", new TermsLookup("missing", "0", "ids"))
        );
        Exception e = expectThrows(
            Exception.class,
            client(coordinatingNode).prepareSearch(INDEX).setQuery(missingIndex).execute()::actionGet
        );
        assertThat(ExceptionsHelper.unwrap(e, IndexNotFoundException.class), notNullValue());

        assertHitCount(
            client(coordinatingNode).prepareSearch(INDEX)
                .setQuery(new TermsQueryBuilder("id", new TermsLookup(LOOKUP_INDEX, "missing", "ids"))),
            0L
        );
        assertHitCount(
            client(coordinatingNode).prepareSearch(INDEX)
                .setQuery(new TermsQueryBuilder("id", new TermsLookup(LOOKUP_INDEX, "0", "missing"))),
            0L
        );
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(before)));
    }

    /**
     * Starts a data node with every shard and a coordinating node that holds none, so that the coordinating node fetches the lookup
     * documents and sends the shard requests over the transport layer.
     */
    private void startCluster() {
        internalCluster().startMasterOnlyNode();
        dataNode = internalCluster().startDataOnlyNode();
        coordinatingNode = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Settings oneShard = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .build();
        assertAcked(prepareCreate(INDEX).setSettings(oneShard).setMapping("id", "type=keyword"));
        assertAcked(prepareCreate(LOOKUP_INDEX).setSettings(oneShard).setMapping("ids", "type=keyword"));
        prepareIndex(INDEX).setId("1").setSource("id", "id-0").get();
        List<String> ids = IntStream.range(0, VALUES_PER_LOOKUP_DOC).mapToObj(i -> "id-" + i).toList();
        for (int i = 0; i < LOOKUP_DOCS; i++) {
            prepareIndex(LOOKUP_INDEX).setId(Integer.toString(i)).setSource("ids", ids).get();
        }
        refresh(INDEX, LOOKUP_INDEX);
        resetFetchTracking();
    }

    /**
     * A query of {@code lookups} clauses that each look up a document of their own, which all hold the same values.
     */
    private static BoolQueryBuilder lookups(int lookups) {
        BoolQueryBuilder query = new BoolQueryBuilder();
        for (int i = 0; i < lookups; i++) {
            query.should(new TermsQueryBuilder("id", new TermsLookup(LOOKUP_INDEX, Integer.toString(i), "ids")));
        }
        return query;
    }

    /**
     * A query of {@code clauses} clauses that all look up the same document.
     */
    private static BoolQueryBuilder sameLookup(int clauses) {
        BoolQueryBuilder query = new BoolQueryBuilder();
        TermsLookup lookup = new TermsLookup(LOOKUP_INDEX, "0", "ids");
        for (int i = 0; i < clauses; i++) {
            query.should(new TermsQueryBuilder("id", lookup));
        }
        return query;
    }

    private long chargedWhileTheQueryWaits(QueryBuilder query) throws Exception {
        return chargedWhileTheQueryWaits(INDEX, query);
    }

    /**
     * Runs a search of {@code query} against {@code index} and returns what the request breaker of the coordinating node holds for it once
     * the search is rewritten, its query request is sent, and the query waits to run on the data node.
     */
    private long chargedWhileTheQueryWaits(String index, QueryBuilder query) throws Exception {
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();
        long shardRequestsBefore = shardRequestsReceived();
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        internalCluster().getInstance(ThreadPool.class, dataNode).executor(ThreadPool.Names.SEARCH).execute(() -> {
            blocked.countDown();
            // Longer than the assertBusy below, so that a search that does not wait fails there
            safeAwait(release, TimeValue.timeValueSeconds(30));
        });
        ActionFuture<SearchResponse> search;
        long charged;
        CountDownLatch sent = new CountDownLatch(1);
        try (Releasable ignored = onRequestSent(QUERY_ACTIONS, sent)) {
            safeAwait(blocked);
            search = client(coordinatingNode).prepareSearch(index)
                // the test cluster can lower pre_filter_shard_size, which adds a can_match round that waits for the search thread
                .setPreFilterShardSize(Integer.MAX_VALUE)
                .setQuery(query)
                .execute();
            assertBusy(() -> assertThat(shardRequestsReceived(), greaterThan(shardRequestsBefore)));
            safeAwait(sent);
            charged = breaker.getUsed() - before;
        } finally {
            release.countDown();
        }
        assertHitCount(search, 1L);
        assertBusy(() -> assertThat("released once the search responds", breaker.getUsed(), equalTo(before)));
        return charged;
    }

    /**
     * Creates a target index of {@code shards} shards and returns what one lookup against it charges the coordinating node, beyond what
     * the same search without a lookup charges.
     */
    private long chargedForOneLookupOn(int shards) throws Exception {
        String index = "target_" + shards + "_shards";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping("id", "type=keyword")
        );
        prepareIndex(index).setId("1").setSource("id", "id-0").get();
        refresh(index);
        return chargedWhileTheQueryWaits(index, lookups(1)) - chargedWhileTheQueryWaits(index, QueryBuilders.termQuery("id", "id-0"));
    }

    /**
     * Creates a target index of {@code shards} shards and returns what one lookup in an {@code _explain} against it charges the
     * coordinating node, beyond what the same explain without a lookup charges.
     */
    private long explainChargedForOneLookupOn(int shards) throws Exception {
        String index = "explain_target_" + shards + "_shards";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shards).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            ).setMapping("id", "type=keyword")
        );
        prepareIndex(index).setId("1").setSource("id", "id-0").get();
        refresh(index);
        String shardAction = TransportExplainAction.TYPE.name() + "[s]";
        long withoutLookup = chargedWhileTheShardRequestWaits(
            shardAction,
            () -> client(coordinatingNode).prepareExplain(index, "1").setQuery(QueryBuilders.termQuery("id", "id-0")).execute()
        );
        long withLookup = chargedWhileTheShardRequestWaits(
            shardAction,
            () -> client(coordinatingNode).prepareExplain(index, "1").setQuery(lookups(1)).execute()
        );
        return withLookup - withoutLookup;
    }

    /**
     * Checks that a request that {@code send} sends for a query of {@code lookups} lookups keeps their values charged on the coordinating
     * node while the data node holds back its shard request {@code shardAction}.
     */
    private void assertLookupsChargedWhileTheShardRequestWaits(
        String shardAction,
        int lookups,
        long chargedPerLookup,
        Function<QueryBuilder, ActionFuture<?>> send
    ) throws Exception {
        long chargedWithoutLookups = chargedWhileTheShardRequestWaits(shardAction, () -> send.apply(QueryBuilders.termQuery("id", "id-0")));
        long charged = chargedWhileTheShardRequestWaits(shardAction, () -> send.apply(lookups(lookups)));
        assertThat(shardAction, charged - chargedWithoutLookups, equalTo(lookups * chargedPerLookup));
    }

    /**
     * Checks that a request that {@code send} sends for a query of two lookups fits the request breaker of the coordinating node, so the
     * limit is not one that every request trips, while one for a query that looks up every lookup document fails with a 429 and leaves
     * nothing charged.
     */
    private void assertLookupsTripTheRequestBreaker(Function<QueryBuilder, ActionFuture<?>> send) throws Exception {
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();
        safeGet(send.apply(lookups(2)));
        Exception e = expectThrows(Exception.class, send.apply(lookups(LOOKUP_DOCS))::actionGet);
        assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(before)));
    }

    /**
     * Sends a request with {@code send} and returns what the request breaker of the coordinating node holds for it once its shard request
     * {@code shardAction} is sent and while the data node holds it back. The charge is released once the request responds.
     */
    private long chargedWhileTheShardRequestWaits(String shardAction, Supplier<ActionFuture<?>> send) throws Exception {
        CircuitBreaker breaker = requestBreaker(coordinatingNode);
        long before = breaker.getUsed();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        MockTransportService dataNodeTransport = MockTransportService.getInstance(dataNode);
        dataNodeTransport.addRequestHandlingBehavior(shardAction, (handler, request, channel, task) -> {
            received.countDown();
            safeAwait(release);
            handler.messageReceived(request, channel, task);
        });
        ActionFuture<?> response;
        long charged;
        CountDownLatch sent = new CountDownLatch(1);
        try (Releasable ignored = onRequestSent(Set.of(shardAction), sent)) {
            response = send.get();
            safeAwait(received);
            safeAwait(sent);
            charged = breaker.getUsed() - before;
        } finally {
            release.countDown();
            dataNodeTransport.clearAllRules();
        }
        safeGet(response);
        assertBusy(() -> assertThat("released once the request responds", breaker.getUsed(), equalTo(before)));
        return charged;
    }

    /**
     * Counts {@code sent} down once the coordinating node has sent a request for one of {@code actions}. By then the transport has
     * released what it charged for the request while it wrote it, so only what the search keeps for longer is still charged.
     */
    private Releasable onRequestSent(Set<String> actions, CountDownLatch sent) {
        MockTransportService transport = MockTransportService.getInstance(coordinatingNode);
        TransportMessageListener listener = new TransportMessageListener() {
            @Override
            public void onRequestSent(
                DiscoveryNode node,
                long requestId,
                String action,
                TransportRequest request,
                TransportRequestOptions finalOptions,
                int networkMessageSize
            ) {
                if (actions.contains(action)) {
                    sent.countDown();
                }
            }
        };
        transport.addMessageListener(listener);
        return () -> transport.removeMessageListener(listener);
    }

    /**
     * Runs a search of {@code query} that collapses its hits and expands them with inner hits. Returns, for each request that carries the
     * query, the breaker that the coordinating node charged it to while sending it, or {@code null} if it charged nothing. There is one
     * such request for the search, and one for the search of its inner hits.
     */
    private List<CircuitBreaker> breakersOfQueryRequests(QueryBuilder query) throws Exception {
        List<CircuitBreaker> breakers = new CopyOnWriteArrayList<>();
        MockTransportService transport = MockTransportService.getInstance(coordinatingNode);
        TransportMessageListener listener = new TransportMessageListener() {
            @Override
            public void onRequestSent(
                DiscoveryNode node,
                long requestId,
                String action,
                TransportRequest request,
                TransportRequestOptions finalOptions,
                int networkMessageSize
            ) {
                if (QUERY_ACTIONS.contains(action)) {
                    breakers.add(finalOptions.circuitBreaker());
                }
            }
        };
        transport.addMessageListener(listener);
        try {
            assertHitCount(
                client(coordinatingNode).prepareSearch(INDEX)
                    .setQuery(query)
                    .setCollapse(new CollapseBuilder("id").setInnerHits(new InnerHitBuilder().setName("same_id"))),
                1L
            );
            assertBusy(() -> assertThat("the search and the search of its inner hits", breakers, hasSize(2)));
        } finally {
            transport.removeMessageListener(listener);
        }
        return breakers;
    }

    /**
     * What a copy of the values of a lookup document takes in a request that carries them.
     */
    private static long copyBytes() throws IOException {
        List<Object> values = IntStream.range(0, VALUES_PER_LOOKUP_DOC).<Object>mapToObj(i -> "id-" + i).toList();
        return TermsQueryBuilder.BinaryValues.serializedBytes(values);
    }

    private long shardRequestsReceived() {
        TransportService transportService = internalCluster().getInstance(TransportService.class, dataNode);
        return transportService.getRequestHandler(SearchQueryThenFetchAsyncAction.NODE_SEARCH_ACTION_NAME).getStats().requestCount()
            + transportService.getRequestHandler(SearchTransportService.QUERY_ACTION_NAME).getStats().requestCount();
    }

    private static int totalFetches() {
        synchronized (fetchOrigins) {
            return fetchOrigins.size();
        }
    }

    private static CircuitBreaker requestBreaker(String node) {
        return internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST);
    }

    public static class FetchTrackingPlugin extends Plugin implements ActionPlugin {
        private final SetOnce<ThreadPool> threadPool = new SetOnce<>();

        @Override
        public Collection<?> createComponents(PluginServices services) {
            threadPool.set(services.threadPool());
            return List.of();
        }

        @Override
        public List<ActionFilter> getActionFilters() {
            return List.of(new FetchTrackingFilter(threadPool));
        }
    }

    /**
     * Tracks the gets of the lookup index that run at the same time, and the {@link #ORIGIN_HEADER} of the thread context that each of
     * them runs in. A get completes once {@link #completeFetches} lets it.
     */
    private record FetchTrackingFilter(SetOnce<ThreadPool> threadPool) implements ActionFilter {
        @Override
        public int order() {
            return 0;
        }

        @Override
        public <Request extends ActionRequest, Response extends ActionResponse> void apply(
            Task task,
            String action,
            Request request,
            ActionListener<Response> listener,
            ActionFilterChain<Request, Response> chain
        ) {
            if (action.equals(TransportGetAction.TYPE.name()) == false) {
                chain.proceed(task, action, request, listener);
                return;
            }
            synchronized (fetchOrigins) {
                fetchOrigins.add(threadPool.get().getThreadContext().getHeader(ORIGIN_HEADER));
            }
            mostFetchesRunning.accumulateAndGet(fetchesRunning.incrementAndGet(), Math::max);
            fetchStarted.countDown();
            chain.proceed(task, action, request, ActionListener.runBefore(listener, () -> {
                safeAwait(completeFetches);
                fetchesRunning.decrementAndGet();
            }));
        }
    }
}
