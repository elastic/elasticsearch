/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search;

import org.apache.logging.log4j.Level;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHitCountCollectorManager;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.admin.cluster.settings.ClusterUpdateSettingsResponse;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OnlinePrewarmingService;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchPhaseController;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequest;
import org.elasticsearch.action.search.SearchShardTask;
import org.elasticsearch.action.search.SearchTask;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.Engine.SearcherSupplier;
import org.elasticsearch.index.query.InnerHitBuilder;
import org.elasticsearch.index.query.LeafQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.search.stats.SearchStats;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.SearchOperationListener;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.ExecutorSelector;
import org.elasticsearch.indices.IndicesRequestCache;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.settings.InternalOrPrivateSettingsPlugin;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.MockScriptEngine;
import org.elasticsearch.script.MockScriptPlugin;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.SearchService.ResultsType;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.MultiBucketConsumerService;
import org.elasticsearch.search.aggregations.bucket.filter.FiltersAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.global.GlobalAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.ValueType;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.dfs.AggregatedDfs;
import org.elasticsearch.search.fetch.FetchPhase;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.ShardFetchRequest;
import org.elasticsearch.search.fetch.ShardFetchSearchRequest;
import org.elasticsearch.search.fetch.subphase.FetchFieldsContext;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.NonCountingTermQuery;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.search.query.ThrowingQueryBuilder;
import org.elasticsearch.search.rank.RankBuilder;
import org.elasticsearch.search.rank.RankDoc;
import org.elasticsearch.search.rank.RankShardResult;
import org.elasticsearch.search.rank.TestRankBuilder;
import org.elasticsearch.search.rank.TestRankShardResult;
import org.elasticsearch.search.rank.context.QueryPhaseRankCoordinatorContext;
import org.elasticsearch.search.rank.context.QueryPhaseRankShardContext;
import org.elasticsearch.search.rank.context.RankFeaturePhaseRankCoordinatorContext;
import org.elasticsearch.search.rank.context.RankFeaturePhaseRankShardContext;
import org.elasticsearch.search.rank.feature.RankFeatureDoc;
import org.elasticsearch.search.rank.feature.RankFeatureResult;
import org.elasticsearch.search.rank.feature.RankFeatureShardRequest;
import org.elasticsearch.search.rank.feature.RankFeatureShardResult;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.suggest.SuggestBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.hamcrest.ElasticsearchAssertions;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.stream.Collectors.joining;
import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.DELETED;
import static org.elasticsearch.indices.cluster.IndexRemovalReason.NO_LONGER_ASSIGNED;
import static org.elasticsearch.search.SearchService.DEFAULT_SIZE;
import static org.elasticsearch.search.SearchService.QUERY_PHASE_PARALLEL_COLLECTION_ENABLED;
import static org.elasticsearch.search.SearchService.SEARCH_WORKER_THREADS_ENABLED;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.startsWith;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;

public class SearchServiceSingleNodeTests extends ESSingleNodeTestCase {

    private static final int SEARCH_POOL_SIZE = 10;

    @Override
    protected boolean resetNodeAfterTest() {
        return true;
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return pluginList(
            FailOnRewriteQueryPlugin.class,
            ParkedScrollQueryPlugin.class,
            CustomScriptPlugin.class,
            ReaderWrapperCountPlugin.class,
            InternalOrPrivateSettingsPlugin.class,
            MockSearchService.TestPlugin.class,
            ThrowingQueryPlugin.class
        );
    }

    public static class ThrowingQueryPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<QuerySpec<?>> getQueries() {
            return singletonList(new QuerySpec<>(ThrowingQueryBuilder.NAME, ThrowingQueryBuilder::new, parseContext -> {
                throw new UnsupportedOperationException("No query parser for this plugin");
            }));
        }
    }

    public static class ReaderWrapperCountPlugin extends Plugin {
        @Override
        public void onIndexModule(IndexModule indexModule) {
            indexModule.setReaderWrapper(service -> SearchServiceSingleNodeTests::apply);
        }
    }

    @Before
    public void resetCount() {
        numWrapInvocations = new AtomicInteger(0);
    }

    private static AtomicInteger numWrapInvocations = new AtomicInteger(0);

    private static DirectoryReader apply(DirectoryReader directoryReader) throws IOException {
        numWrapInvocations.incrementAndGet();
        return new FilterDirectoryReader(directoryReader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader reader) {
                return reader;
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
                return in;
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return directoryReader.getReaderCacheHelper();
            }
        };
    }

    public static class CustomScriptPlugin extends MockScriptPlugin {

        static final String DUMMY_SCRIPT = "dummyScript";

        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            return Collections.singletonMap(DUMMY_SCRIPT, vars -> "dummy");
        }

        @Override
        public void onIndexModule(IndexModule indexModule) {
            indexModule.addSearchOperationListener(new SearchOperationListener() {
                @Override
                public void onFetchPhase(SearchContext context, long tookInNanos) {
                    if ("throttled_threadpool_index".equals(context.indexShard().shardId().getIndex().getName())) {
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search_throttled]"));
                    } else {
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search]"));
                    }
                }

                @Override
                public void onQueryPhase(SearchContext context, long tookInNanos) {
                    if ("throttled_threadpool_index".equals(context.indexShard().shardId().getIndex().getName())) {
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search_throttled]"));
                    } else {
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search]"));
                    }
                }
            });
        }
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put("search.default_search_timeout", "5s")
            .put("thread_pool.search.size", SEARCH_POOL_SIZE) // customized search pool size, reconfiguring at runtime is unsupported
            .build();
    }

    public void testClearOnClose() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        assertResponse(
            client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)),
            searchResponse -> assertThat(searchResponse.getScrollId(), is(notNullValue()))
        );
        SearchService service = getInstanceFromNode(SearchService.class);

        assertEquals(1, service.getActiveContexts());
        service.doClose(); // this kills the keep-alive reaper we have to reset the node after this test
        assertEquals(0, service.getActiveContexts());
    }

    public void testClearOnStop() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        assertResponse(
            client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)),
            searchResponse -> assertThat(searchResponse.getScrollId(), is(notNullValue()))
        );
        SearchService service = getInstanceFromNode(SearchService.class);

        assertEquals(1, service.getActiveContexts());
        service.doStop();
        assertEquals(0, service.getActiveContexts());
    }

    public void testClearIndexDelete() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        assertResponse(
            client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)),
            searchResponse -> assertThat(searchResponse.getScrollId(), is(notNullValue()))
        );
        SearchService service = getInstanceFromNode(SearchService.class);

        assertEquals(1, service.getActiveContexts());
        assertAcked(indicesAdmin().prepareDelete("index"));
        awaitIndexShardCloseAsyncTasks();
        assertEquals(0, service.getActiveContexts());
    }

    /**
     * {@link SearchService#freeReaderContext} and an index removal that does not free search contexts (such as
     * {@code NO_LONGER_ASSIGNED} on relocation) must not cancel a stuck scroll fetch. The query phase frees
     * single-session readers itself, and {@link SearchService#freeAllContextsForShard} is also used when a shard
     * is reassigned.
     */
    public void testFreeReaderContextDoesNotCancelInFlightScroll() throws Exception {
        ParkedScrollQueryBuilder.reset();
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchResponse opened = client().prepareSearch("index")
            .setSize(1)
            .setScroll(TimeValue.timeValueMinutes(2))
            .setTimeout(TimeValue.timeValueMinutes(2))
            .setQuery(new ParkedScrollQueryBuilder())
            .get();
        PlainActionFuture<SearchResponse> scrollFuture = new PlainActionFuture<>();
        try {
            ParkedScrollQueryBuilder.arm.set(true);
            // The framework releases the response once the listener returns, so take our own reference to inspect it later.
            client().prepareSearchScroll(opened.getScrollId()).setScroll(TimeValue.timeValueMinutes(2)).execute(ActionListener.wrap(r -> {
                r.incRef();
                scrollFuture.onResponse(r);
            }, e -> {
                logger.warn("scroll failed", e);
                scrollFuture.onResponse(null);
            }));
            assertTrue("scroll fetch did not reach the open SearchContext", ParkedScrollQueryBuilder.parked.await(10, TimeUnit.SECONDS));

            SearchService service = getInstanceFromNode(SearchService.class);
            ShardSearchContextId contextId = new SearchScrollRequest(opened.getScrollId()).parseScrollId().getContext()[0]
                .getSearchContextId();
            assertTrue(service.freeReaderContext(contextId));
            assertScrollFetchNotCancelled("freeReaderContext cancelled an in-flight scroll fetch");

            IndicesService indicesService = getInstanceFromNode(IndicesService.class);
            service.beforeIndexRemoved(indicesService.indexServiceSafe(resolveIndex("index")), NO_LONGER_ASSIGNED);
            assertScrollFetchNotCancelled("a non-freeing index removal cancelled an in-flight scroll fetch");
        } finally {
            ParkedScrollQueryBuilder.release.set(true);
            opened.decRef();
            try {
                // Wait for the parked fetch to exit and close its SearchContext before reset() clears the flags. This must not
                // throw: that would mask an exception from the try block above and skip reset().
                if (waitUntil(scrollFuture::isDone, 10, TimeUnit.SECONDS)) {
                    SearchResponse response = scrollFuture.actionGet();
                    if (response != null) {
                        response.decRef();
                    }
                } else {
                    Thread parkedThread = ParkedScrollQueryBuilder.parkedThread;
                    logger.warn(
                        "parked scroll fetch did not exit within 10s; later tests may observe its leaked SearchContext. "
                            + "cancelled=[{}], in-flight tasks={}, parked thread stack:\n{}",
                        ParkedScrollQueryBuilder.cancelled.get(),
                        getInstanceFromNode(TransportService.class).getTaskManager().getCancellableTasks().values(),
                        parkedThread == null
                            ? "n/a"
                            : Arrays.stream(parkedThread.getStackTrace()).map(e -> "\tat " + e).collect(joining("\n"))
                    );
                }
            } finally {
                ParkedScrollQueryBuilder.reset();
            }
        }
    }

    /**
     * The parked fetch only notices cancellation when it polls (every 10ms), so an immediate check could pass even though
     * a cancellation is on its way. Give it several poll intervals to show up before concluding it was not cancelled.
     */
    private static void assertScrollFetchNotCancelled(String message) {
        assertFalse(message, waitUntil(ParkedScrollQueryBuilder.cancelled::get, 100, TimeUnit.MILLISECONDS));
    }

    /**
     * A scroll fetch holds its {@link SearchContext} until {@code executeFetchPhase} returns, and engine close waits
     * on that searcher. Deleting the index must cancel the in-flight task from {@link SearchService#beforeIndexRemoved}
     * so shard close can finish and the context is released.
     */
    public void testScrollFetchContextClosedWhenIndexRemoved() throws Exception {
        ParkedScrollQueryBuilder.reset();
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchResponse opened = client().prepareSearch("index")
            .setSize(1)
            .setScroll(TimeValue.timeValueMinutes(2))
            .setTimeout(TimeValue.timeValueMinutes(2))
            .setQuery(new ParkedScrollQueryBuilder())
            .get();
        PlainActionFuture<SearchResponse> scrollFuture = new PlainActionFuture<>();
        try {
            ParkedScrollQueryBuilder.arm.set(true);
            client().prepareSearchScroll(opened.getScrollId()).setScroll(TimeValue.timeValueMinutes(2)).execute(scrollFuture);
            assertTrue("scroll fetch did not reach the open SearchContext", ParkedScrollQueryBuilder.parked.await(10, TimeUnit.SECONDS));

            SearchService service = getInstanceFromNode(SearchService.class);
            assertEquals(1, service.getActiveContexts());
            assertFalse("scroll fetch cancelled before index deletion", ParkedScrollQueryBuilder.cancelled.get());

            assertAcked(indicesAdmin().prepareDelete("index"));
            // Delete is acked before the shard close task runs. The parked fetch polls cancellation.
            awaitIndexShardCloseAsyncTasks();
            assertBusy(
                () -> assertTrue(
                    "in-flight scroll SearchContext was not cancelled by index removal",
                    ParkedScrollQueryBuilder.cancelled.get()
                )
            );
            assertEquals(0, service.getActiveContexts());

            // The cancelled fetch must fail the scroll rather than complete it.
            final var e = expectThrows(SearchPhaseExecutionException.class, () -> scrollFuture.actionGet(10, TimeUnit.SECONDS));
            assertEquals(1, e.shardFailures().size());
            assertNotNull(ExceptionsHelper.unwrap(e.shardFailures().getFirst().getCause(), TaskCancelledException.class));
        } finally {
            ParkedScrollQueryBuilder.release.set(true);
            opened.decRef();
            ParkedScrollQueryBuilder.reset();
        }
    }

    /**
     * A scroll phase that registers after {@link SearchService#beforeIndexRemoved} has swept the readers is not seen by the
     * sweep, so it must be rejected on registration rather than left running against a reader that is being freed.
     */
    public void testScrollPhaseStartedAfterIndexRemovalSweepIsCancelled() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchResponse opened = client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(2)).get();
        try {
            SearchService service = getInstanceFromNode(SearchService.class);
            IndicesService indicesService = getInstanceFromNode(IndicesService.class);
            service.beforeIndexRemoved(indicesService.indexServiceSafe(resolveIndex("index")), DELETED);

            final var e = expectThrows(
                SearchPhaseExecutionException.class,
                () -> client().prepareSearchScroll(opened.getScrollId()).setScroll(TimeValue.timeValueMinutes(2)).get()
            );
            assertNotNull(ExceptionsHelper.unwrap(e.shardFailures().getFirst().getCause(), TaskCancelledException.class));
        } finally {
            client().prepareClearScroll().addScrollId(opened.getScrollId()).get();
            opened.decRef();
        }
    }

    public void testCloseSearchContextOnRewriteException() throws Exception {
        // if refresh happens while checking the exception, the subsequent reference count might not match, so we switch it off
        createIndex("index", Settings.builder().put("index.refresh_interval", -1).build());
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchService service = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);

        final int activeContexts = service.getActiveContexts();
        final int activeRefs = indexShard.store().refCount();
        expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch("index").setQuery(new FailOnRewriteQueryBuilder()).get()
        );
        assertEquals(activeContexts, service.getActiveContexts());
        assertEquals(activeRefs, indexShard.store().refCount());
        assertBusy(() -> assertThat(service.queryScheduler().queries(), equalTo(0)));
    }

    public void testContextLeak() throws Exception {
        createIndex("test");
        prepareIndex("test").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchService service = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("test"));
        IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true)
            .scroll(TimeValue.timeValueMinutes(1))
            .source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()).size(1));

        ShardSearchRequest shardRequest = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());

        int contextsBefore = service.getActiveContexts();

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean innerOnResponseSeen = new AtomicBoolean(false);
        AtomicBoolean innerOnFailureSeen = new AtomicBoolean(false);

        service.executeQueryPhase(shardRequest, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult result) {
                innerOnResponseSeen.set(true);
                // Simulate NetworkPathListener.onResponse throwing on serialization failure
                throw new RuntimeException("simulated NetworkPathListener serialization failure");
            }

            @Override
            public void onFailure(Exception e) {
                innerOnFailureSeen.set(true);
                latch.countDown();
            }
        });

        assertTrue("listener must complete within 30s", latch.await(30, TimeUnit.SECONDS));
        assertTrue("inner listener.onResponse must have run", innerOnResponseSeen.get());
        assertTrue("inner listener.onFailure must have run", innerOnFailureSeen.get());

        assertBusy(
            () -> assertEquals(
                "ReaderContext leaked — wrapFailureListener.processFailure was not invoked.",
                contextsBefore,
                service.getActiveContexts()
            )
        );
    }

    public void testSearchWhileIndexDeleted() throws InterruptedException {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchService service = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch startGun = new CountDownLatch(1);
        final int permitCount = 100;
        Semaphore semaphore = new Semaphore(permitCount);
        ShardRouting routing = TestShardRouting.newShardRouting(
            indexShard.shardId(),
            randomAlphaOfLength(5),
            randomBoolean(),
            ShardRoutingState.INITIALIZING
        );
        final Thread thread = new Thread(() -> {
            startGun.countDown();
            while (running.get()) {
                if (randomBoolean()) {
                    service.afterIndexRemoved(indexService.index(), indexService.getIndexSettings(), DELETED);
                } else {
                    service.beforeIndexShardCreated(routing, indexService.getIndexSettings().getSettings());
                }
                if (randomBoolean()) {
                    // here we trigger some refreshes to ensure the IR go out of scope such that we hit ACE if we access a search
                    // context in a non-sane way.
                    try {
                        semaphore.acquire();
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    prepareIndex("index").setSource("field", "value")
                        .setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.values()))
                        .execute(ActionListener.running(semaphore::release));
                }
            }
        });
        thread.start();
        startGun.await();
        try {
            final int rounds = scaledRandomIntBetween(100, 10000);
            SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
            SearchRequest scrollSearchRequest = new SearchRequest().allowPartialSearchResults(true).scroll(TimeValue.timeValueMinutes(1));
            for (int i = 0; i < rounds; i++) {
                try {
                    try {
                        PlainActionFuture<SearchPhaseResult> result = new PlainActionFuture<>();
                        final boolean useScroll = randomBoolean();
                        service.executeQueryPhase(
                            new ShardSearchRequest(
                                OriginalIndices.NONE,
                                useScroll ? scrollSearchRequest : searchRequest,
                                indexShard.shardId(),
                                0,
                                1,
                                AliasFilter.EMPTY,
                                1.0f,
                                -1,
                                null
                            ),
                            new SearchShardTask(123L, "", "", "", null, emptyMap()),
                            result.delegateFailure((l, r) -> {
                                r.incRef();
                                l.onResponse(r);
                            })
                        );
                        final SearchPhaseResult searchPhaseResult = result.get();
                        try {
                            List<Integer> intCursors = new ArrayList<>(1);
                            intCursors.add(0);
                            ShardFetchRequest req = new ShardFetchRequest(
                                searchPhaseResult.getContextId(),
                                intCursors,
                                null/* not a scroll */
                            );
                            PlainActionFuture<FetchSearchResult> listener = new PlainActionFuture<>();
                            service.executeFetchPhase(req, new SearchShardTask(123L, "", "", "", null, emptyMap()), null, listener);
                            listener.get();
                            if (useScroll) {
                                // have to free context since this test does not remove the index from IndicesService.
                                service.freeReaderContext(searchPhaseResult.getContextId());
                            }
                        } finally {
                            searchPhaseResult.decRef();
                        }
                    } catch (ExecutionException ex) {
                        assertThat(ex.getCause(), instanceOf(RuntimeException.class));
                        throw ((RuntimeException) ex.getCause());
                    }
                } catch (AlreadyClosedException ex) {
                    throw ex;
                } catch (IllegalStateException ex) {
                    assertEquals(AbstractRefCounted.ALREADY_CLOSED_MESSAGE, ex.getMessage());
                } catch (SearchContextMissingException ex) {
                    // that's fine
                }
            }
        } finally {
            running.set(false);
            thread.join();
            semaphore.acquire(permitCount);
        }

        assertEquals(0, service.getActiveContexts());

        SearchStats.Stats totalStats = indexShard.searchStats().getTotal();
        assertEquals(0, totalStats.getQueryCurrent());
        assertEquals(0, totalStats.getScrollCurrent());
        assertEquals(0, totalStats.getFetchCurrent());
    }

    public void testRankFeaturePhaseSearchPhases() throws InterruptedException, ExecutionException {
        final String indexName = "index";
        final String rankFeatureFieldName = "field";
        final String searchFieldName = "search_field";
        final String searchFieldValue = "some_value";
        final String fetchFieldName = "fetch_field";
        final String fetchFieldValue = "fetch_value";

        final int minDocs = 3;
        final int maxDocs = 10;
        int numDocs = between(minDocs, maxDocs);
        createIndex(indexName);
        // index some documents
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(indexName).setId(String.valueOf(i))
                .setSource(
                    rankFeatureFieldName,
                    "aardvark_" + i,
                    searchFieldName,
                    searchFieldValue,
                    fetchFieldName,
                    fetchFieldValue + "_" + i
                )
                .get();
        }
        indicesAdmin().prepareRefresh(indexName).get();

        final SearchService service = getInstanceFromNode(SearchService.class);

        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex(indexName));
        final IndexShard indexShard = indexService.getShard(0);
        SearchShardTask searchTask = new SearchShardTask(123L, "", "", "", null, emptyMap());

        // create a SearchRequest that will return all documents and defines a TestRankBuilder with shard-level only operations
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true)
            .source(
                new SearchSourceBuilder().query(new TermQueryBuilder(searchFieldName, searchFieldValue))
                    .size(DEFAULT_SIZE)
                    .fetchField(fetchFieldName)
                    .rankBuilder(
                        // here we override only the shard-level contexts
                        new TestRankBuilder(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {
                            @Override
                            public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                                return new QueryPhaseRankShardContext(queries, from) {

                                    @Override
                                    public int rankWindowSize() {
                                        return DEFAULT_RANK_WINDOW_SIZE;
                                    }

                                    @Override
                                    public RankShardResult combineQueryPhaseResults(List<TopDocs> rankResults) {
                                        // we know we have just 1 query, so return all the docs from it
                                        return new TestRankShardResult(
                                            Arrays.stream(rankResults.get(0).scoreDocs)
                                                .map(x -> new RankDoc(x.doc, x.score, x.shardIndex))
                                                .limit(rankWindowSize())
                                                .toArray(RankDoc[]::new)
                                        );
                                    }
                                };
                            }

                            @Override
                            public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                                return new RankFeaturePhaseRankShardContext(rankFeatureFieldName) {
                                    @Override
                                    public RankShardResult buildRankFeatureShardResult(SearchHits hits, int shardId) {
                                        RankFeatureDoc[] rankFeatureDocs = new RankFeatureDoc[hits.getHits().length];
                                        for (int i = 0; i < hits.getHits().length; i++) {
                                            SearchHit hit = hits.getHits()[i];
                                            rankFeatureDocs[i] = new RankFeatureDoc(hit.docId(), hit.getScore(), shardId);
                                            rankFeatureDocs[i].featureData(parseFeatureData(hit, rankFeatureFieldName));
                                            rankFeatureDocs[i].score = (numDocs - i) + randomFloat();
                                            rankFeatureDocs[i].rank = i + 1;
                                        }
                                        return new RankFeatureShardResult(rankFeatureDocs);
                                    }
                                };
                            }
                        }
                    )
            );

        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        QuerySearchResult queryResult = null;
        RankFeatureResult rankResult = null;
        try {
            // Execute the query phase and store the result in a SearchPhaseResult container using a PlainActionFuture
            PlainActionFuture<SearchPhaseResult> queryPhaseResults = new PlainActionFuture<>();
            service.executeQueryPhase(request, searchTask, queryPhaseResults);
            queryResult = (QuerySearchResult) queryPhaseResults.get();

            // these are the matched docs from the query phase
            final RankDoc[] queryRankDocs = ((TestRankShardResult) queryResult.getRankShardResult()).testRankDocs;

            // assume that we have cut down to these from the coordinator node as the top-docs to run the rank feature phase upon
            List<Integer> topRankWindowSizeDocs = randomNonEmptySubsetOf(Arrays.stream(queryRankDocs).map(x -> x.doc).toList());

            // now we create a RankFeatureShardRequest to extract feature info for the top-docs above
            RankFeatureShardRequest rankFeatureShardRequest = new RankFeatureShardRequest(
                OriginalIndices.NONE,
                queryResult.getContextId(), // use the context from the query phase
                request,
                topRankWindowSizeDocs
            );
            PlainActionFuture<RankFeatureResult> rankPhaseResults = new PlainActionFuture<>();
            service.executeRankFeaturePhase(rankFeatureShardRequest, searchTask, rankPhaseResults);
            rankResult = rankPhaseResults.get();

            assertNotNull(rankResult);
            assertNotNull(rankResult.rankFeatureResult());
            RankFeatureShardResult rankFeatureShardResult = rankResult.rankFeatureResult().shardResult();
            assertNotNull(rankFeatureShardResult);

            List<Integer> sortedRankWindowDocs = topRankWindowSizeDocs.stream().sorted().toList();
            assertEquals(sortedRankWindowDocs.size(), rankFeatureShardResult.rankFeatureDocs.length);
            for (int i = 0; i < sortedRankWindowDocs.size(); i++) {
                assertEquals((long) sortedRankWindowDocs.get(i), rankFeatureShardResult.rankFeatureDocs[i].doc);
                assertEquals(rankFeatureShardResult.rankFeatureDocs[i].featureData, List.of("aardvark_" + sortedRankWindowDocs.get(i)));
            }

            List<Integer> globalTopKResults = randomNonEmptySubsetOf(
                Arrays.stream(rankFeatureShardResult.rankFeatureDocs).map(x -> x.doc).toList()
            );

            // finally let's create a fetch request to bring back fetch info for the top results
            ShardFetchSearchRequest fetchRequest = new ShardFetchSearchRequest(
                OriginalIndices.NONE,
                rankResult.getContextId(),
                request,
                globalTopKResults,
                null,
                null,
                rankResult.getRescoreDocIds(),
                null
            );

            // execute fetch phase and perform any validations once we retrieve the response
            // the difference in how we do assertions here is needed because once the transport service sends back the response
            // it decrements the reference to the FetchSearchResult (through the ActionListener#respondAndRelease) and sets hits to null
            PlainActionFuture<FetchSearchResult> fetchListener = new PlainActionFuture<>() {
                @Override
                public void onResponse(FetchSearchResult fetchSearchResult) {
                    assertNotNull(fetchSearchResult);
                    assertNotNull(fetchSearchResult.hits());

                    int totalHits = fetchSearchResult.hits().getHits().length;
                    assertEquals(globalTopKResults.size(), totalHits);
                    for (int i = 0; i < totalHits; i++) {
                        // rank and score are set by the SearchPhaseController#merge so no need to validate that here
                        SearchHit hit = fetchSearchResult.hits().getAt(i);
                        assertNotNull(hit.getFields().get(fetchFieldName));
                        assertEquals(hit.getFields().get(fetchFieldName).getValue(), fetchFieldValue + "_" + hit.docId());
                    }
                    super.onResponse(fetchSearchResult);
                }

                @Override
                public void onFailure(Exception e) {
                    super.onFailure(e);
                    throw new AssertionError("No failure should have been raised", e);
                }
            };
            service.executeFetchPhase(fetchRequest, searchTask, null, fetchListener);
            fetchListener.get();
        } catch (Exception ex) {
            if (queryResult != null) {
                if (queryResult.hasReferences()) {
                    queryResult.decRef();
                }
                service.freeReaderContext(queryResult.getContextId());
            }
            if (rankResult != null && rankResult.hasReferences()) {
                rankResult.decRef();
            }
            throw ex;
        }
    }

    /**
     * The coordinating node takes over the charge that a local shard's fetch made for its hits and adds only what the fetch left out,
     * so the two must add up to the estimate of the hits. Fields, highlights and inner hits each reach the fetch's charge differently,
     * and inner hits get their sort values only after it.
     */
    public void testFetchChargePlusWhatItLeavesOutIsTheEstimateOfTheHits() throws Exception {
        IndexService indexService = createIndex(
            "index",
            Settings.EMPTY,
            "body",
            "type=text",
            "tag",
            "type=keyword",
            "comments",
            "type=nested"
        );
        int docs = between(1, 5);
        for (int i = 0; i < docs; i++) {
            XContentBuilder doc = JsonXContent.contentBuilder()
                .startObject()
                .field("body", "quick brown fox " + randomAlphaOfLength(between(1, 100)))
                .field("tag", "tag-" + i)
                .startArray("comments");
            int comments = between(1, 3);
            for (int c = 0; c < comments; c++) {
                doc.startObject().field("text", randomAlphaOfLength(between(1, 100))).endObject();
            }
            prepareIndex("index").setId(Integer.toString(i)).setSource(doc.endArray().endObject()).get();
        }
        indicesAdmin().prepareRefresh("index").get();
        SearchSourceBuilder source = new SearchSourceBuilder().size(docs)
            .query(
                QueryBuilders.boolQuery()
                    .must(QueryBuilders.matchQuery("body", "quick"))
                    .must(
                        // Fully qualified because ScoreMode above is the collector one.
                        QueryBuilders.nestedQuery("comments", QueryBuilders.matchAllQuery(), org.apache.lucene.search.join.ScoreMode.None)
                            .innerHit(
                                new InnerHitBuilder().addFetchField("comments.text").addSort(new FieldSortBuilder("comments.text.keyword"))
                            )
                    )
            )
            .fetchField("tag")
            .highlighter(new HighlightBuilder().field("body"));
        // One shard, so the query phase runs the fetch too.
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true).source(source),
            indexService.getShard(0).shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        SearchService service = getInstanceFromNode(SearchService.class);
        SearchShardTask task = new SearchShardTask(123L, "", "", "", new TaskId("coordinator", 1), emptyMap());
        AtomicLong charged = new AtomicLong(-1L);
        AtomicLong notCharged = new AtomicLong();
        AtomicLong estimated = new AtomicLong();
        AtomicInteger hitsWithEverything = new AtomicInteger();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        service.executeQueryPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult result) {
                // The shard gives its charge back once this returns.
                FetchSearchResult fetchResult = result.fetchResult();
                charged.set(fetchResult.getSearchHitsSizeBytes());
                for (SearchHit hit : fetchResult.hits().getHits()) {
                    notCharged.addAndGet(SearchHitRamUsageEstimator.estimateNotChargedByFetch(hit));
                    estimated.addAndGet(SearchHitRamUsageEstimator.estimate(hit));
                    if (hit.getDocumentFields().containsKey("tag")
                        && hit.getHighlightFields().containsKey("body")
                        && hit.getInnerHits().get("comments").getHits().length > 0
                        && hit.getInnerHits().get("comments").getAt(0).getSortValues().length > 0) {
                        hitsWithEverything.incrementAndGet();
                    }
                }
                done.onResponse(null);
            }

            @Override
            public void onFailure(Exception e) {
                done.onFailure(e);
            }
        });
        done.get();
        assertThat(hitsWithEverything.get(), equalTo(docs));
        assertThat(charged.get(), greaterThan(0L));
        assertThat(charged.get() + notCharged.get(), equalTo(estimated.get()));
    }

    /**
     * A fetch phase queued behind busy search threads is tracked as its query and accumulates its waiting on the shard.
     */
    public void testFetchPhaseSearchWaiting() throws Exception {
        IndexService indexService = createIndex("index");
        int docs = between(1, 20);
        for (int i = 0; i < docs; i++) {
            prepareIndex("index").setId(Integer.toString(i)).setSource("field", i).get();
        }
        indicesAdmin().prepareRefresh("index").get();
        IndexShard indexShard = indexService.getShard(0);
        SearchService service = getInstanceFromNode(SearchService.class);
        SearchShardTask task = new SearchShardTask(123L, "", "", "", new TaskId("coordinator", 1), emptyMap());
        // Two shards, so the query phase keeps the reader context for the fetch phase.
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true).source(new SearchSourceBuilder().size(docs)),
            indexShard.shardId(),
            0,
            2,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        PlainActionFuture<SearchPhaseResult> queryFuture = new PlainActionFuture<>();
        service.executeQueryPhase(request, task, queryFuture);
        SearchPhaseResult queryResult = queryFuture.get();
        try {
            double waitingBeforeFetch = indexShard.searchStats().getTotal().getSearchWaitingRate();
            Executor searchPool = getInstanceFromNode(ThreadPool.class).executor(ThreadPool.Names.SEARCH);
            CountDownLatch blocked = new CountDownLatch(SEARCH_POOL_SIZE);
            CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < SEARCH_POOL_SIZE; i++) {
                searchPool.execute(() -> {
                    blocked.countDown();
                    safeAwait(release);
                });
            }
            safeAwait(blocked);
            PlainActionFuture<FetchSearchResult> fetchFuture = new PlainActionFuture<>();
            try {
                service.executeFetchPhase(
                    new ShardFetchSearchRequest(
                        OriginalIndices.NONE,
                        queryResult.getContextId(),
                        request,
                        IntStream.range(0, docs).boxed().toList(),
                        null,
                        null,
                        queryResult.queryResult().getRescoreDocIds(),
                        null
                    ),
                    task,
                    null,
                    fetchFuture
                );
                assertBusy(() -> assertThat(service.queryScheduler().queries(), equalTo(1)));
                safeSleep(between(10, 50));
            } finally {
                release.countDown();
            }
            fetchFuture.get();
            assertBusy(() -> assertThat(service.queryScheduler().queries(), equalTo(0)));
            assertThat(indexShard.searchStats().getTotal().getSearchWaitingRate(), greaterThan(waitingBeforeFetch));
        } finally {
            if (queryResult.hasReferences()) {
                queryResult.decRef();
            }
            service.freeReaderContext(queryResult.getContextId());
        }
    }

    /**
     * A part left open by its owner is closed when the owner's task is removed, so the node stops tracking the query.
     */
    public void testRemovedTaskClosesItsQueryParts() {
        SearchService service = getInstanceFromNode(SearchService.class);
        TaskManager taskManager = getInstanceFromNode(TransportService.class).getTaskManager();
        Task task = taskManager.register("transport", "test", new SearchRequest());
        service.queryScheduler().part(new TaskId("coordinator", randomNonNegativeLong()), task.getId());
        assertThat(service.queryScheduler().queries(), equalTo(1));
        taskManager.unregister(task);
        assertThat(service.queryScheduler().queries(), equalTo(0));
    }

    public void testQueryIsTrackedDuringRewrite() throws Exception {
        createIndex("rewrite-index");
        prepareIndex("rewrite-index").setSource("field", 1).get();
        indicesAdmin().prepareRefresh("rewrite-index").get();
        SearchService searchService = getInstanceFromNode(SearchService.class);

        // Coordinator rewrite runs on the thread that starts the search, so the search must not
        // be started from this thread or we would deadlock on the pause.
        // The callback reads the hit count instead of retaining the response, so a failing assertion below cannot leak it.
        PlainActionFuture<Long> hits = new PlainActionFuture<>();
        Thread searchThread = new Thread(
            () -> client().prepareSearch("rewrite-index")
                .setQuery(new FailOnRewriteQueryBuilder())
                .execute(hits.map(response -> response.getHits().getTotalHits().value())),
            "blocking-rewrite-search"
        );
        try (var pause = FailOnRewriteQueryBuilder.pauseCoordinatorRewrite()) {
            searchThread.start();
            pause.awaitReached();
            assertThat(searchService.queryScheduler().queries(), equalTo(1));
        } finally {
            searchThread.join();
        }
        assertThat(hits.actionGet(), equalTo(1L));
        // the shard tasks keep the query tracked until they return, which is after the coordinator answered the client
        assertBusy(() -> assertThat(searchService.queryScheduler().queries(), equalTo(0)));
    }

    public void testRewriteFailureReleasesCoordination() {
        createIndex("rewrite-fail-index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        expectThrows(
            XContentParseException.class,
            () -> client().prepareSearch("rewrite-fail-index").setQuery(QueryBuilders.wrapperQuery("{")).get()
        );
        assertThat(searchService.queryScheduler().queries(), equalTo(0));
    }

    /**
     * The coordination part closes before the listener passed to the search action runs. The node client removes the
     * search task before its own callback, and that removal closes the part on its own, so this calls the transport
     * action with a task that is still registered.
     */
    public void testCoordinationClosesBeforeTheCallerListener() {
        createIndex("close-before-listener");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        TransportSearchAction action = getInstanceFromNode(TransportSearchAction.class);
        TaskManager taskManager = getInstanceFromNode(TransportService.class).getTaskManager();
        SearchRequest request = new SearchRequest("close-before-listener");
        request.source(new SearchSourceBuilder().query(QueryBuilders.wrapperQuery("{")));
        Task task = taskManager.register("transport", TransportSearchAction.NAME, request);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            action.execute(task, request, ActionListener.wrap(response -> {
                failure.set(new AssertionError("rewrite failure expected"));
                done.countDown();
            }, e -> {
                try {
                    assertThat(searchService.queryScheduler().queries(), equalTo(0));
                    assertThat(e, instanceOf(XContentParseException.class));
                } catch (AssertionError assertion) {
                    failure.set(assertion);
                } finally {
                    done.countDown();
                }
            }));
            safeAwait(done);
        } finally {
            taskManager.unregister(task);
        }
        if (failure.get() instanceof Error error) {
            throw error;
        }
    }

    public void testMissingIndexReleasesCoordination() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        expectThrows(IndexNotFoundException.class, () -> client().prepareSearch("no-such-index").get());
        assertThat(searchService.queryScheduler().queries(), equalTo(0));
    }

    public void testCanMatchFailureReleasesCoordination() {
        // Two shards so pre-filter can-match runs; leave them unassigned so can-match fails on missing shards.
        assertAcked(
            indicesAdmin().prepareCreate("can-match-fail-index")
                .setWaitForActiveShards(ActiveShardCount.NONE)
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put("index.routing.allocation.include._name", "no-such-node")
                )
        );
        SearchService searchService = getInstanceFromNode(SearchService.class);
        SearchPhaseExecutionException failure = expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch("can-match-fail-index")
                .setAllowPartialSearchResults(false)
                .setPreFilterShardSize(1)
                .setQuery(QueryBuilders.termQuery("field", "value"))
                .get()
        );
        assertThat(failure.getPhaseName(), equalTo("can_match"));
        assertThat(searchService.queryScheduler().queries(), equalTo(0));
    }

    public void testQueryPhaseFailureReleasesCoordination() throws Exception {
        createIndex("query-fail-index");
        prepareIndex("query-fail-index").setSource("field", 1).get();
        indicesAdmin().prepareRefresh("query-fail-index").get();
        SearchService searchService = getInstanceFromNode(SearchService.class);
        SearchPhaseExecutionException failure = expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch("query-fail-index")
                .setAllowPartialSearchResults(false)
                .setQuery(new ThrowingQueryBuilder(randomLong(), new IllegalStateException("boom"), 0))
                .get()
        );
        assertThat(failure.getCause().getMessage(), containsString("boom"));
        assertBusy(() -> assertThat(searchService.queryScheduler().queries(), equalTo(0)));
    }

    public void testFailedQueryPhaseReportsItsLoad() throws Exception {
        IndexService indexService = createIndex("query-fail-load-index");
        prepareIndex("query-fail-load-index").setSource("field", 1).get();
        indicesAdmin().prepareRefresh("query-fail-load-index").get();
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true)
                .source(new SearchSourceBuilder().query(new ThrowingQueryBuilder(randomLong(), new IllegalStateException("boom"), 0))),
            indexService.getShard(0).shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        SearchService service = getInstanceFromNode(SearchService.class);
        SearchShardTask task = new SearchShardTask(123L, "", "", "", new TaskId("coordinator", 1), emptyMap());
        AtomicReference<SearchLoadMetrics> failedLoad = new AtomicReference<>();
        PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
        service.executeQueryPhase(request, task, future.delegateResponse((l, e) -> {
            // reported before the failure
            assertNotNull(failedLoad.get());
            l.onFailure(e);
        }), load -> assertTrue(failedLoad.compareAndSet(null, load)));
        Exception e = expectThrows(Exception.class, future::actionGet);
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("boom"));
        assertThat(failedLoad.get().loadNanos(), greaterThan(0L));
        assertThat(failedLoad.get().cpuNanos(), lessThanOrEqualTo(failedLoad.get().loadNanos()));
    }

    public void testOpenPointInTimeDoesNotCoordinate() throws Exception {
        createIndex("pit-index");
        SearchService searchService = getInstanceFromNode(SearchService.class);

        // A part is closed when its owning task is removed, so a check once open point in time has returned would hold
        // whether or not it coordinated. Park it in its coordinator rewrite instead and check while it is in flight.
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("pit-index").keepAlive(TimeValue.timeValueMinutes(1));
        request.indexFilter(new FailOnRewriteQueryBuilder());
        PlainActionFuture<BytesReference> openedPitId = new PlainActionFuture<>();
        Thread openThread = new Thread(() -> {
            client().execute(TransportOpenPointInTimeAction.TYPE, request, openedPitId.map(r -> r.getPointInTimeId()));
        }, "blocking-rewrite-open-pit");
        final int queriesWhileOpening;
        try (var pause = FailOnRewriteQueryBuilder.pauseCoordinatorRewrite()) {
            openThread.start();
            pause.awaitReached();
            // sampled rather than asserted here, so that closing the pause always leads to closing the point in time
            queriesWhileOpening = searchService.queryScheduler().queries();
        } finally {
            openThread.join();
        }
        BytesReference pitId = openedPitId.actionGet();
        try {
            assertThat(queriesWhileOpening, equalTo(0));
        } finally {
            client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pitId)).actionGet();
        }
    }

    public void testInFlightQueryLimitRejectsASecondSearch() throws Exception {
        createIndex("admission-index");
        prepareIndex("admission-index").setId("1").setSource("field", "value").get();
        indicesAdmin().prepareRefresh("admission-index").get();
        SearchService searchService = getInstanceFromNode(SearchService.class);
        setInFlightQueryLimit(1);
        try {
            PlainActionFuture<Long> hits = new PlainActionFuture<>();
            Thread searchThread = new Thread(
                () -> client().prepareSearch("admission-index")
                    .setQuery(new FailOnRewriteQueryBuilder())
                    .execute(hits.map(response -> response.getHits().getTotalHits().value())),
                "blocking-rewrite-search"
            );
            try (var pause = FailOnRewriteQueryBuilder.pauseCoordinatorRewrite()) {
                searchThread.start();
                pause.awaitReached();
                assertThat(searchService.queryScheduler().queries(), equalTo(1));
                EsRejectedExecutionException rejected = expectThrows(
                    EsRejectedExecutionException.class,
                    () -> client().prepareSearch("admission-index").setQuery(QueryBuilders.matchAllQuery()).get()
                );
                assertThat(rejected.getMessage(), containsString("in-flight queries [1], limit [1]"));
                assertThat(rejected.getMessage(), not(containsString("query memory")));
                assertThat(searchService.queryScheduler().queries(), equalTo(1));
            } finally {
                searchThread.join();
            }
            assertThat(hits.actionGet(), equalTo(1L));
            assertBusy(() -> assertThat(searchService.queryScheduler().queries(), equalTo(0)));
            assertHitCount(client().prepareSearch("admission-index").setQuery(QueryBuilders.matchAllQuery()), 1);
        } finally {
            clearInFlightLimits();
        }
    }

    public void testSearchUnderAnAdmittedSearchIsNotRejected() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        String nodeId = getInstanceFromNode(ClusterService.class).localNode().getId();
        setInFlightQueryLimit(1);
        try {
            SearchTask outer = searchTask(1, TaskId.EMPTY_TASK_ID);
            try (var outerPart = searchService.coordinate(outer)) {
                SearchTask inner = searchTask(2, new TaskId(nodeId, outer.getId()));
                try (var innerPart = searchService.coordinate(inner)) {
                    assertThat(searchService.queryScheduler().queries(), equalTo(2));
                    assertThat(searchService.queryScheduler().coordinatingQueries(), equalTo(2));
                }
                assertThat(searchService.queryScheduler().coordinatingQueries(), equalTo(1));
                SearchTask unrelated = searchTask(3, TaskId.EMPTY_TASK_ID);
                expectThrows(EsRejectedExecutionException.class, () -> searchService.coordinate(unrelated));
                SearchTask remoteChild = searchTask(4, new TaskId("other-node", 9));
                expectThrows(EsRejectedExecutionException.class, () -> searchService.coordinate(remoteChild));
                assertThat(searchService.queryScheduler().queries(), equalTo(1));
            }
            assertThat(searchService.queryScheduler().queries(), equalTo(0));
        } finally {
            clearInFlightLimits();
        }
    }

    public void testSearchUnderSearchThroughMsearchIsNotRejected() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        TaskManager taskManager = getInstanceFromNode(TransportService.class).getTaskManager();
        String nodeId = getInstanceFromNode(ClusterService.class).localNode().getId();
        setInFlightQueryLimit(1);
        Task outer = taskManager.register("transport", "indices:data/read/search", new SearchRequest());
        SearchRequest msearch = new SearchRequest();
        msearch.setParentTask(new TaskId(nodeId, outer.getId()));
        Task middle = taskManager.register("transport", "indices:data/read/msearch", msearch);
        SearchRequest innerRequest = new SearchRequest();
        innerRequest.setParentTask(new TaskId(nodeId, middle.getId()));
        Task inner = taskManager.register("transport", "indices:data/read/search", innerRequest);
        try {
            try (var outerPart = searchService.coordinate(outer)) {
                try (var innerPart = searchService.coordinate(inner)) {
                    assertThat(searchService.queryScheduler().queries(), equalTo(2));
                    assertThat(searchService.queryScheduler().coordinatingQueries(), equalTo(2));
                }
                assertThat(searchService.queryScheduler().coordinatingQueries(), equalTo(1));
            }
        } finally {
            taskManager.unregister(inner);
            taskManager.unregister(middle);
            taskManager.unregister(outer);
            clearInFlightLimits();
        }
    }

    public void testQueryMemoryLimitRejectsANewSearch() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        int percent = 1;
        long limit = (long) (JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() * (percent / 100.0d));
        setQueryMemoryPercent(percent);
        try {
            try (var part = searchService.coordinate(searchTask(1, TaskId.EMPTY_TASK_ID))) {
                part.breaker().addWithoutBreaking(limit);
                try {
                    EsRejectedExecutionException rejected = expectThrows(
                        EsRejectedExecutionException.class,
                        () -> searchService.coordinate(searchTask(2, TaskId.EMPTY_TASK_ID))
                    );
                    assertThat(rejected.getMessage(), containsString("query memory [" + limit + "], limit [" + limit + "]"));
                    assertThat(rejected.getMessage(), not(containsString("in-flight queries")));
                    assertThat(searchService.queryScheduler().queries(), equalTo(1));
                } finally {
                    part.breaker().addWithoutBreaking(-limit);
                }
            }
            try (var part = searchService.coordinate(searchTask(2, TaskId.EMPTY_TASK_ID))) {
                assertThat(searchService.queryScheduler().queries(), equalTo(1));
            }
        } finally {
            setQueryMemoryPercent(null);
        }
    }

    public void testDataNodeQueryDoesNotCountTowardTheLimit() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        setInFlightQueryLimit(1);
        try {
            SearchTask owner = searchTask(1, TaskId.EMPTY_TASK_ID);
            try (var part = searchService.queryPart(new TaskId("remote-coordinator", 7), owner)) {
                try (var admitted = searchService.coordinate(searchTask(2, TaskId.EMPTY_TASK_ID))) {
                    assertThat(searchService.queryScheduler().queries(), equalTo(2));
                    assertThat(searchService.queryScheduler().coordinatingQueries(), equalTo(1));
                    EsRejectedExecutionException rejected = expectThrows(
                        EsRejectedExecutionException.class,
                        () -> searchService.coordinate(searchTask(3, TaskId.EMPTY_TASK_ID))
                    );
                    assertThat(rejected.getMessage(), containsString("in-flight queries [1], limit [1]"));
                    assertThat(rejected.getMessage(), not(containsString("query memory")));
                }
            }
            try (var part = searchService.coordinate(searchTask(3, TaskId.EMPTY_TASK_ID))) {
                assertThat(searchService.queryScheduler().queries(), equalTo(1));
            }
        } finally {
            clearInFlightLimits();
        }
    }

    private static SearchTask searchTask(long id, TaskId parent) {
        return new SearchTask(id, "transport", "indices:data/read/search", () -> "", parent, Map.of());
    }

    private void setInFlightQueryLimit(int maxQueries) {
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().put(SearchService.MAX_IN_FLIGHT_QUERIES.getKey(), maxQueries))
            .get();
    }

    private void clearInFlightLimits() {
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().putNull(SearchService.MAX_IN_FLIGHT_QUERIES.getKey()))
            .get();
    }

    private void setQueryMemoryPercent(Integer percent) {
        Settings.Builder settings = Settings.builder();
        if (percent == null) {
            settings.putNull(SearchService.MAX_IN_FLIGHT_QUERY_MEMORY.getKey());
        } else {
            settings.put(SearchService.MAX_IN_FLIGHT_QUERY_MEMORY.getKey(), percent);
        }
        client().admin().cluster().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setTransientSettings(settings).get();
    }

    public void testRankFeaturePhaseUsingClient() {
        final String indexName = "index";
        final String rankFeatureFieldName = "field";
        final String searchFieldName = "search_field";
        final String searchFieldValue = "some_value";
        final String fetchFieldName = "fetch_field";
        final String fetchFieldValue = "fetch_value";

        final int minDocs = 4;
        final int maxDocs = 10;
        int numDocs = between(minDocs, maxDocs);
        createIndex(indexName);
        // index some documents
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(indexName).setId(String.valueOf(i))
                .setSource(
                    rankFeatureFieldName,
                    "aardvark_" + i,
                    searchFieldName,
                    searchFieldValue,
                    fetchFieldName,
                    fetchFieldValue + "_" + i
                )
                .get();
        }
        indicesAdmin().prepareRefresh(indexName).get();

        ElasticsearchAssertions.assertResponse(
            client().prepareSearch(indexName)
                .setSource(
                    new SearchSourceBuilder().query(new TermQueryBuilder(searchFieldName, searchFieldValue))
                        .size(2)
                        .from(2)
                        .fetchField(fetchFieldName)
                        .rankBuilder(
                            // here we override only the shard-level contexts
                            new TestRankBuilder(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {

                                // no need for more than one queries
                                @Override
                                public boolean isCompoundBuilder() {
                                    return false;
                                }

                                @Override
                                public RankFeaturePhaseRankCoordinatorContext buildRankFeaturePhaseCoordinatorContext(
                                    int size,
                                    int from,
                                    Client client
                                ) {
                                    return new RankFeaturePhaseRankCoordinatorContext(size, from, DEFAULT_RANK_WINDOW_SIZE, false) {
                                        @Override
                                        protected void computeScores(RankFeatureDoc[] featureDocs, ActionListener<float[]> scoreListener) {
                                            float[] scores = new float[featureDocs.length];
                                            for (int i = 0; i < featureDocs.length; i++) {
                                                scores[i] = featureDocs[i].score;
                                            }
                                            scoreListener.onResponse(scores);
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankCoordinatorContext buildQueryPhaseCoordinatorContext(int size, int from) {
                                    return new QueryPhaseRankCoordinatorContext(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {
                                        @Override
                                        public ScoreDoc[] rankQueryPhaseResults(
                                            List<QuerySearchResult> querySearchResults,
                                            SearchPhaseController.TopDocsStats topDocStats
                                        ) {
                                            List<RankDoc> rankDocs = new ArrayList<>();
                                            for (int i = 0; i < querySearchResults.size(); i++) {
                                                QuerySearchResult querySearchResult = querySearchResults.get(i);
                                                TestRankShardResult shardResult = (TestRankShardResult) querySearchResult
                                                    .getRankShardResult();
                                                for (RankDoc trd : shardResult.testRankDocs) {
                                                    trd.shardIndex = i;
                                                    rankDocs.add(trd);
                                                }
                                            }
                                            rankDocs.sort(Comparator.comparing((RankDoc doc) -> doc.score).reversed());
                                            RankDoc[] topResults = rankDocs.stream().limit(rankWindowSize).toArray(RankDoc[]::new);
                                            topDocStats.fetchHits = topResults.length;
                                            return topResults;
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                                    return new QueryPhaseRankShardContext(queries, from) {

                                        @Override
                                        public int rankWindowSize() {
                                            return DEFAULT_RANK_WINDOW_SIZE;
                                        }

                                        @Override
                                        public RankShardResult combineQueryPhaseResults(List<TopDocs> rankResults) {
                                            // we know we have just 1 query, so return all the docs from it
                                            return new TestRankShardResult(
                                                Arrays.stream(rankResults.get(0).scoreDocs)
                                                    .map(x -> new RankDoc(x.doc, x.score, x.shardIndex))
                                                    .limit(rankWindowSize())
                                                    .toArray(RankDoc[]::new)
                                            );
                                        }
                                    };
                                }

                                @Override
                                public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                                    return new RankFeaturePhaseRankShardContext(rankFeatureFieldName) {
                                        @Override
                                        public RankShardResult buildRankFeatureShardResult(SearchHits hits, int shardId) {
                                            RankFeatureDoc[] rankFeatureDocs = new RankFeatureDoc[hits.getHits().length];
                                            for (int i = 0; i < hits.getHits().length; i++) {
                                                SearchHit hit = hits.getHits()[i];
                                                rankFeatureDocs[i] = new RankFeatureDoc(hit.docId(), hit.getScore(), shardId);
                                                rankFeatureDocs[i].featureData(parseFeatureData(hit, rankFeatureFieldName));
                                                rankFeatureDocs[i].score = randomFloat();
                                                rankFeatureDocs[i].rank = i + 1;
                                            }
                                            return new RankFeatureShardResult(rankFeatureDocs);
                                        }
                                    };
                                }
                            }
                        )
                ),
            (response) -> {
                SearchHits hits = response.getHits();
                assertEquals(hits.getTotalHits().value(), numDocs);
                assertEquals(hits.getHits().length, 2);
                int index = 0;
                for (SearchHit hit : hits.getHits()) {
                    assertEquals(hit.getRank(), 3 + index);
                    assertTrue(hit.getScore() >= 0);
                    assertEquals(hit.getFields().get(fetchFieldName).getValue(), fetchFieldValue + "_" + hit.getId());
                    index++;
                }
            }
        );
    }

    public void testRankFeaturePhaseExceptionOnCoordinatingNode() {
        final String indexName = "index";
        final String rankFeatureFieldName = "field";
        final String searchFieldName = "search_field";
        final String searchFieldValue = "some_value";
        final String fetchFieldName = "fetch_field";
        final String fetchFieldValue = "fetch_value";

        final int minDocs = 3;
        final int maxDocs = 10;
        int numDocs = between(minDocs, maxDocs);
        createIndex(indexName);
        // index some documents
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(indexName).setId(String.valueOf(i))
                .setSource(
                    rankFeatureFieldName,
                    "aardvark_" + i,
                    searchFieldName,
                    searchFieldValue,
                    fetchFieldName,
                    fetchFieldValue + "_" + i
                )
                .get();
        }
        indicesAdmin().prepareRefresh(indexName).get();

        expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch(indexName)
                .setSource(
                    new SearchSourceBuilder().query(new TermQueryBuilder(searchFieldName, searchFieldValue))
                        .size(2)
                        .from(2)
                        .fetchField(fetchFieldName)
                        .rankBuilder(new TestRankBuilder(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {

                            // no need for more than one queries
                            @Override
                            public boolean isCompoundBuilder() {
                                return false;
                            }

                            @Override
                            public RankFeaturePhaseRankCoordinatorContext buildRankFeaturePhaseCoordinatorContext(
                                int size,
                                int from,
                                Client client
                            ) {
                                return new RankFeaturePhaseRankCoordinatorContext(size, from, DEFAULT_RANK_WINDOW_SIZE, false) {
                                    @Override
                                    protected void computeScores(RankFeatureDoc[] featureDocs, ActionListener<float[]> scoreListener) {
                                        throw new IllegalStateException("should have failed earlier");
                                    }
                                };
                            }

                            @Override
                            public QueryPhaseRankCoordinatorContext buildQueryPhaseCoordinatorContext(int size, int from) {
                                return new QueryPhaseRankCoordinatorContext(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {
                                    @Override
                                    public ScoreDoc[] rankQueryPhaseResults(
                                        List<QuerySearchResult> querySearchResults,
                                        SearchPhaseController.TopDocsStats topDocStats
                                    ) {
                                        throw new UnsupportedOperationException("simulated failure");
                                    }
                                };
                            }

                            @Override
                            public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                                return new QueryPhaseRankShardContext(queries, from) {

                                    @Override
                                    public int rankWindowSize() {
                                        return DEFAULT_RANK_WINDOW_SIZE;
                                    }

                                    @Override
                                    public RankShardResult combineQueryPhaseResults(List<TopDocs> rankResults) {
                                        // we know we have just 1 query, so return all the docs from it
                                        return new TestRankShardResult(
                                            Arrays.stream(rankResults.get(0).scoreDocs)
                                                .map(x -> new RankDoc(x.doc, x.score, x.shardIndex))
                                                .limit(rankWindowSize())
                                                .toArray(RankDoc[]::new)
                                        );
                                    }
                                };
                            }

                            @Override
                            public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                                return new RankFeaturePhaseRankShardContext(rankFeatureFieldName) {
                                    @Override
                                    public RankShardResult buildRankFeatureShardResult(SearchHits hits, int shardId) {
                                        RankFeatureDoc[] rankFeatureDocs = new RankFeatureDoc[hits.getHits().length];
                                        for (int i = 0; i < hits.getHits().length; i++) {
                                            SearchHit hit = hits.getHits()[i];
                                            rankFeatureDocs[i] = new RankFeatureDoc(hit.docId(), hit.getScore(), shardId);
                                            rankFeatureDocs[i].featureData(parseFeatureData(hit, rankFeatureFieldName));
                                            rankFeatureDocs[i].score = randomFloat();
                                            rankFeatureDocs[i].rank = i + 1;
                                        }
                                        return new RankFeatureShardResult(rankFeatureDocs);
                                    }
                                };
                            }
                        })
                )
                .get()
        );
    }

    public void testRankFeaturePhaseExceptionAllShardFail() {
        final String indexName = "index";
        final String rankFeatureFieldName = "field";
        final String searchFieldName = "search_field";
        final String searchFieldValue = "some_value";
        final String fetchFieldName = "fetch_field";
        final String fetchFieldValue = "fetch_value";

        final int minDocs = 3;
        final int maxDocs = 10;
        int numDocs = between(minDocs, maxDocs);
        createIndex(indexName);
        // index some documents
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(indexName).setId(String.valueOf(i))
                .setSource(
                    rankFeatureFieldName,
                    "aardvark_" + i,
                    searchFieldName,
                    searchFieldValue,
                    fetchFieldName,
                    fetchFieldValue + "_" + i
                )
                .get();
        }
        indicesAdmin().prepareRefresh(indexName).get();

        expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch(indexName)
                .setAllowPartialSearchResults(true)
                .setSource(
                    new SearchSourceBuilder().query(new TermQueryBuilder(searchFieldName, searchFieldValue))
                        .fetchField(fetchFieldName)
                        .rankBuilder(
                            // here we override only the shard-level contexts
                            new TestRankBuilder(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {

                                // no need for more than one queries
                                @Override
                                public boolean isCompoundBuilder() {
                                    return false;
                                }

                                @Override
                                public RankFeaturePhaseRankCoordinatorContext buildRankFeaturePhaseCoordinatorContext(
                                    int size,
                                    int from,
                                    Client client
                                ) {
                                    return new RankFeaturePhaseRankCoordinatorContext(size, from, DEFAULT_RANK_WINDOW_SIZE, false) {
                                        @Override
                                        protected void computeScores(RankFeatureDoc[] featureDocs, ActionListener<float[]> scoreListener) {
                                            float[] scores = new float[featureDocs.length];
                                            for (int i = 0; i < featureDocs.length; i++) {
                                                scores[i] = featureDocs[i].score;
                                            }
                                            scoreListener.onResponse(scores);
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankCoordinatorContext buildQueryPhaseCoordinatorContext(int size, int from) {
                                    return new QueryPhaseRankCoordinatorContext(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {
                                        @Override
                                        public ScoreDoc[] rankQueryPhaseResults(
                                            List<QuerySearchResult> querySearchResults,
                                            SearchPhaseController.TopDocsStats topDocStats
                                        ) {
                                            List<RankDoc> rankDocs = new ArrayList<>();
                                            for (int i = 0; i < querySearchResults.size(); i++) {
                                                QuerySearchResult querySearchResult = querySearchResults.get(i);
                                                TestRankShardResult shardResult = (TestRankShardResult) querySearchResult
                                                    .getRankShardResult();
                                                for (RankDoc trd : shardResult.testRankDocs) {
                                                    trd.shardIndex = i;
                                                    rankDocs.add(trd);
                                                }
                                            }
                                            rankDocs.sort(Comparator.comparing((RankDoc doc) -> doc.score).reversed());
                                            RankDoc[] topResults = rankDocs.stream().limit(rankWindowSize).toArray(RankDoc[]::new);
                                            topDocStats.fetchHits = topResults.length;
                                            return topResults;
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                                    return new QueryPhaseRankShardContext(queries, from) {

                                        @Override
                                        public int rankWindowSize() {
                                            return DEFAULT_RANK_WINDOW_SIZE;
                                        }

                                        @Override
                                        public RankShardResult combineQueryPhaseResults(List<TopDocs> rankResults) {
                                            // we know we have just 1 query, so return all the docs from it
                                            return new TestRankShardResult(
                                                Arrays.stream(rankResults.get(0).scoreDocs)
                                                    .map(x -> new RankDoc(x.doc, x.score, x.shardIndex))
                                                    .limit(rankWindowSize())
                                                    .toArray(RankDoc[]::new)
                                            );
                                        }
                                    };
                                }

                                @Override
                                public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                                    return new RankFeaturePhaseRankShardContext(rankFeatureFieldName) {
                                        @Override
                                        public RankShardResult buildRankFeatureShardResult(SearchHits hits, int shardId) {
                                            throw new UnsupportedOperationException("simulated failure");
                                        }
                                    };
                                }
                            }
                        )
                )
                .get()
        );
    }

    public void testRankFeaturePhaseExceptionOneShardFails() {
        // if we have only one shard and it fails, it will fallback to context.onPhaseFailure which will eventually clean up all contexts.
        // in this test we want to make sure that even if one shard (of many) fails during the RankFeaturePhase, then the appropriate
        // context will have been cleaned up.
        final String indexName = "index";
        final String rankFeatureFieldName = "field";
        final String searchFieldName = "search_field";
        final String searchFieldValue = "some_value";
        final String fetchFieldName = "fetch_field";
        final String fetchFieldValue = "fetch_value";

        final int minDocs = 3;
        final int maxDocs = 10;
        int numDocs = between(minDocs, maxDocs);
        createIndex(indexName, Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2).build());
        // index some documents
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(indexName).setId(String.valueOf(i))
                .setSource(
                    rankFeatureFieldName,
                    "aardvark_" + i,
                    searchFieldName,
                    searchFieldValue,
                    fetchFieldName,
                    fetchFieldValue + "_" + i
                )
                .get();
        }
        indicesAdmin().prepareRefresh(indexName).get();

        assertResponse(
            client().prepareSearch(indexName)
                .setAllowPartialSearchResults(true)
                .setSource(
                    new SearchSourceBuilder().query(new TermQueryBuilder(searchFieldName, searchFieldValue))
                        .fetchField(fetchFieldName)
                        .rankBuilder(
                            // here we override only the shard-level contexts
                            new TestRankBuilder(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {

                                // no need for more than one queries
                                @Override
                                public boolean isCompoundBuilder() {
                                    return false;
                                }

                                @Override
                                public RankFeaturePhaseRankCoordinatorContext buildRankFeaturePhaseCoordinatorContext(
                                    int size,
                                    int from,
                                    Client client
                                ) {
                                    return new RankFeaturePhaseRankCoordinatorContext(size, from, DEFAULT_RANK_WINDOW_SIZE, false) {
                                        @Override
                                        protected void computeScores(RankFeatureDoc[] featureDocs, ActionListener<float[]> scoreListener) {
                                            float[] scores = new float[featureDocs.length];
                                            for (int i = 0; i < featureDocs.length; i++) {
                                                scores[i] = featureDocs[i].score;
                                            }
                                            scoreListener.onResponse(scores);
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankCoordinatorContext buildQueryPhaseCoordinatorContext(int size, int from) {
                                    return new QueryPhaseRankCoordinatorContext(RankBuilder.DEFAULT_RANK_WINDOW_SIZE) {
                                        @Override
                                        public ScoreDoc[] rankQueryPhaseResults(
                                            List<QuerySearchResult> querySearchResults,
                                            SearchPhaseController.TopDocsStats topDocStats
                                        ) {
                                            List<RankDoc> rankDocs = new ArrayList<>();
                                            for (int i = 0; i < querySearchResults.size(); i++) {
                                                QuerySearchResult querySearchResult = querySearchResults.get(i);
                                                TestRankShardResult shardResult = (TestRankShardResult) querySearchResult
                                                    .getRankShardResult();
                                                for (RankDoc trd : shardResult.testRankDocs) {
                                                    trd.shardIndex = i;
                                                    rankDocs.add(trd);
                                                }
                                            }
                                            rankDocs.sort(Comparator.comparing((RankDoc doc) -> doc.score).reversed());
                                            RankDoc[] topResults = rankDocs.stream().limit(rankWindowSize).toArray(RankDoc[]::new);
                                            topDocStats.fetchHits = topResults.length;
                                            return topResults;
                                        }
                                    };
                                }

                                @Override
                                public QueryPhaseRankShardContext buildQueryPhaseShardContext(List<Query> queries, int from) {
                                    return new QueryPhaseRankShardContext(queries, from) {

                                        @Override
                                        public int rankWindowSize() {
                                            return DEFAULT_RANK_WINDOW_SIZE;
                                        }

                                        @Override
                                        public RankShardResult combineQueryPhaseResults(List<TopDocs> rankResults) {
                                            // we know we have just 1 query, so return all the docs from it
                                            return new TestRankShardResult(
                                                Arrays.stream(rankResults.get(0).scoreDocs)
                                                    .map(x -> new RankDoc(x.doc, x.score, x.shardIndex))
                                                    .limit(rankWindowSize())
                                                    .toArray(RankDoc[]::new)
                                            );
                                        }
                                    };
                                }

                                @Override
                                public RankFeaturePhaseRankShardContext buildRankFeaturePhaseShardContext() {
                                    return new RankFeaturePhaseRankShardContext(rankFeatureFieldName) {
                                        @Override
                                        public RankShardResult buildRankFeatureShardResult(SearchHits hits, int shardId) {
                                            if (shardId == 0) {
                                                throw new UnsupportedOperationException("simulated failure");
                                            } else {
                                                RankFeatureDoc[] rankFeatureDocs = new RankFeatureDoc[hits.getHits().length];
                                                for (int i = 0; i < hits.getHits().length; i++) {
                                                    SearchHit hit = hits.getHits()[i];
                                                    rankFeatureDocs[i] = new RankFeatureDoc(hit.docId(), hit.getScore(), shardId);
                                                    rankFeatureDocs[i].featureData(parseFeatureData(hit, rankFeatureFieldName));
                                                    rankFeatureDocs[i].score = randomFloat();
                                                    rankFeatureDocs[i].rank = i + 1;
                                                }
                                                return new RankFeatureShardResult(rankFeatureDocs);
                                            }
                                        }
                                    };
                                }
                            }
                        )
                ),
            (searchResponse) -> {
                assertEquals(1, searchResponse.getSuccessfulShards());
                assertEquals("simulated failure", searchResponse.getShardFailures().getFirst().getCause().getMessage());
                assertNotEquals(0, searchResponse.getHits().getHits().length);
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    assertEquals(fetchFieldValue + "_" + hit.getId(), hit.getFields().get(fetchFieldName).getValue());
                    assertEquals(1, hit.getShard().getShardId().id());
                }
            }
        );
    }

    public void testSearchWhileIndexDeletedDoesNotLeakSearchContext() throws ExecutionException, InterruptedException {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);

        MockSearchService service = (MockSearchService) getInstanceFromNode(SearchService.class);
        service.setOnPutContext(context -> {
            if (context.indexShard() == indexShard) {
                assertAcked(indicesAdmin().prepareDelete("index"));
            }
        });

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        SearchRequest scrollSearchRequest = new SearchRequest().allowPartialSearchResults(true).scroll(TimeValue.timeValueMinutes(1));

        // the scrolls are not explicitly freed, but should all be gone when the test finished.
        // for completeness, we also randomly test the regular search path.
        final boolean useScroll = randomBoolean();
        PlainActionFuture<SearchPhaseResult> result = new PlainActionFuture<>();
        service.executeQueryPhase(
            new ShardSearchRequest(
                OriginalIndices.NONE,
                useScroll ? scrollSearchRequest : searchRequest,
                new ShardId(resolveIndex("index"), 0),
                0,
                1,
                AliasFilter.EMPTY,
                1.0f,
                -1,
                null
            ),
            new SearchShardTask(123L, "", "", "", null, emptyMap()),
            result
        );

        try {
            result.get();
        } catch (Exception e) {
            // ok
        }

        expectThrows(IndexNotFoundException.class, () -> indicesAdmin().prepareGetIndex(TEST_REQUEST_TIMEOUT).setIndices("index").get());

        assertEquals(0, service.getActiveContexts());

        SearchStats.Stats totalStats = indexShard.searchStats().getTotal();
        assertEquals(0, totalStats.getQueryCurrent());
        assertEquals(0, totalStats.getScrollCurrent());
        assertEquals(0, totalStats.getFetchCurrent());
    }

    public void testBeforeShardLockDuringShardCreate() {
        IndexService indexService = createIndex("index", Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).build());
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        assertResponse(
            client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)),
            searchResponse -> assertThat(searchResponse.getScrollId(), is(notNullValue()))
        );
        SearchService service = getInstanceFromNode(SearchService.class);

        assertEquals(1, service.getActiveContexts());
        service.beforeIndexShardCreated(
            TestShardRouting.newShardRouting(
                "test",
                0,
                randomAlphaOfLength(5),
                randomAlphaOfLength(5),
                randomBoolean(),
                ShardRoutingState.INITIALIZING
            ),
            indexService.getIndexSettings().getSettings()
        );
        assertEquals(1, service.getActiveContexts());

        service.beforeIndexShardCreated(
            TestShardRouting.newShardRouting(
                new ShardId(indexService.index(), 0),
                randomAlphaOfLength(5),
                true,
                ShardRoutingState.INITIALIZING,
                RecoverySource.EmptyStoreRecoverySource.INSTANCE
            ),
            indexService.getIndexSettings().getSettings()
        );
        assertEquals(1, service.getActiveContexts());

        boolean primary = randomBoolean();
        service.beforeIndexShardCreated(
            TestShardRouting.newShardRouting(
                new ShardId(indexService.index(), 0),
                randomAlphaOfLength(5),
                primary,
                ShardRoutingState.INITIALIZING,
                primary ? RecoverySource.ExistingStoreRecoverySource.INSTANCE : RecoverySource.PeerRecoverySource.INSTANCE
            ),
            indexService.getIndexSettings().getSettings()
        );
        assertEquals(0, service.getActiveContexts());
    }

    public void testTimeout() throws IOException {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        final ShardSearchRequest requestWithDefaultTimeout = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );

        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext contextWithDefaultTimeout = service.createContext(
                reader,
                requestWithDefaultTimeout,
                mock(SearchShardTask.class),
                ResultsType.NONE,
                randomBoolean()
            )
        ) {
            // the search context should inherit the default timeout
            assertThat(contextWithDefaultTimeout.timeout(), equalTo(TimeValue.timeValueSeconds(5)));
        }

        final long seconds = randomIntBetween(6, 10);
        searchRequest.source(new SearchSourceBuilder().timeout(TimeValue.timeValueSeconds(seconds)));
        final ShardSearchRequest requestWithCustomTimeout = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(
                reader,
                requestWithCustomTimeout,
                mock(SearchShardTask.class),
                ResultsType.NONE,
                randomBoolean()
            )
        ) {
            // the search context should inherit the query timeout
            assertThat(context.timeout(), equalTo(TimeValue.timeValueSeconds(seconds)));
        }
    }

    /**
     * The aggregation context is built before the task is set on the search context, but must still report why the search was cancelled.
     */
    public void testAggregationContextCancellationReason() throws IOException {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.source(new SearchSourceBuilder().aggregation(new TermsAggregationBuilder("terms").field("field")));
        final ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(reader, request, task, ResultsType.QUERY, true)
        ) {
            AggregationContext aggregationContext = context.aggregations().factories().context();
            aggregationContext.ensureNotCancelled();

            TaskCancelHelper.cancel(task, "test reason");
            TaskCancelledException e = expectThrows(TaskCancelledException.class, aggregationContext::ensureNotCancelled);
            assertThat(e.getMessage(), equalTo("task cancelled [test reason]"));
        }
    }

    /**
     * test that getting more than the allowed number of docvalue_fields throws an exception
     */
    public void testMaxDocvalueFieldsSearch() throws IOException {
        final Settings settings = Settings.builder().put(IndexSettings.MAX_DOCVALUE_FIELDS_SEARCH_SETTING.getKey(), 1).build();
        createIndex("index", settings);
        prepareIndex("index").setId("1").setSource("field1", "value1", "field2", "value2").setRefreshPolicy(IMMEDIATE).get();

        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchRequest.source(searchSourceBuilder);
        searchSourceBuilder.docValueField("field1");

        final ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
        ) {
            assertNotNull(context);
        }

        searchSourceBuilder.docValueField("unmapped_field");
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
        ) {
            assertNotNull(context);
        }

        searchSourceBuilder.docValueField("field2");
        try (ReaderContext reader = createReaderContext(indexService, indexShard)) {
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
            );
            assertEquals(
                "Trying to retrieve too many docvalue_fields. Must be less than or equal to: [1] but was [2]. "
                    + "This limit can be set by changing the [index.max_docvalue_fields_search] index level setting.",
                ex.getMessage()
            );
        }
    }

    public void testDeduplicateDocValuesFields() throws Exception {
        createIndex("index", Settings.EMPTY, "field1", "type=date", "field2", "type=date");
        prepareIndex("index").setId("1").setSource("field1", "2022-08-03", "field2", "2022-08-04").setRefreshPolicy(IMMEDIATE).get();
        SearchService service = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);

        try (ReaderContext reader = createReaderContext(indexService, indexShard)) {
            SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
            SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
            searchRequest.source(searchSourceBuilder);
            searchSourceBuilder.docValueField("f*");
            if (randomBoolean()) {
                searchSourceBuilder.docValueField("field*");
            }
            if (randomBoolean()) {
                searchSourceBuilder.docValueField("*2");
            }
            ShardSearchRequest request = new ShardSearchRequest(
                OriginalIndices.NONE,
                searchRequest,
                indexShard.shardId(),
                0,
                1,
                AliasFilter.EMPTY,
                1.0f,
                -1,
                null
            );
            try (
                SearchContext context = service.createContext(
                    reader,
                    request,
                    mock(SearchShardTask.class),
                    ResultsType.NONE,
                    randomBoolean()
                )
            ) {
                Collection<FieldAndFormat> fields = context.docValuesContext().fields();
                assertThat(fields, containsInAnyOrder(new FieldAndFormat("field1", null), new FieldAndFormat("field2", null)));
            }
        }
    }

    /**
     * test that getting more than the allowed number of script_fields throws an exception
     */
    public void testMaxScriptFieldsSearch() throws IOException {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchRequest.source(searchSourceBuilder);
        // adding the maximum allowed number of script_fields to retrieve
        int maxScriptFields = indexService.getIndexSettings().getMaxScriptFields();
        for (int i = 0; i < maxScriptFields; i++) {
            searchSourceBuilder.scriptField(
                "field" + i,
                new Script(ScriptType.INLINE, MockScriptEngine.NAME, CustomScriptPlugin.DUMMY_SCRIPT, emptyMap())
            );
        }
        final ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );

        try (ReaderContext reader = createReaderContext(indexService, indexShard)) {
            try (
                SearchContext context = service.createContext(
                    reader,
                    request,
                    mock(SearchShardTask.class),
                    ResultsType.NONE,
                    randomBoolean()
                )
            ) {
                assertNotNull(context);
            }
            searchSourceBuilder.scriptField(
                "anotherScriptField",
                new Script(ScriptType.INLINE, MockScriptEngine.NAME, CustomScriptPlugin.DUMMY_SCRIPT, emptyMap())
            );
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
            );
            assertEquals(
                "Trying to retrieve too many script_fields. Must be less than or equal to: ["
                    + maxScriptFields
                    + "] but was ["
                    + (maxScriptFields + 1)
                    + "]. This limit can be set by changing the [index.max_script_fields] index level setting.",
                ex.getMessage()
            );
        }
    }

    public void testIgnoreScriptfieldIfSizeZero() throws IOException {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchRequest.source(searchSourceBuilder);
        searchSourceBuilder.scriptField(
            "field" + 0,
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, CustomScriptPlugin.DUMMY_SCRIPT, emptyMap())
        );
        searchSourceBuilder.size(0);
        final ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
        ) {
            assertEquals(0, context.scriptFields().fields().size());
        }
    }

    /**
     * test that creating more than the allowed number of scroll contexts throws an exception
     */
    public void testMaxOpenScrollContexts() throws Exception {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        // Open all possible scrolls, clear some of them, then open more until the limit is reached
        LinkedList<String> clearScrollIds = new LinkedList<>();

        for (int i = 0; i < SearchService.MAX_OPEN_SCROLL_CONTEXT.get(Settings.EMPTY); i++) {
            assertResponse(client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)), searchResponse -> {
                if (randomInt(4) == 0) clearScrollIds.addLast(searchResponse.getScrollId());
            });
        }

        ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
        clearScrollRequest.setScrollIds(clearScrollIds);
        client().clearScroll(clearScrollRequest).get();

        for (int i = 0; i < clearScrollIds.size(); i++) {
            client().prepareSearch("index").setSize(1).setScroll(TimeValue.timeValueMinutes(1)).get().decRef();
        }

        final ShardScrollRequestTest request = new ShardScrollRequestTest(indexShard.shardId());
        ElasticsearchException ex = expectThrows(
            ElasticsearchException.class,
            () -> service.createAndPutReaderContext(
                request,
                indexService,
                indexShard,
                indexShard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT),
                SearchService.KEEPALIVE_INTERVAL_SETTING.get(Settings.EMPTY).millis(),
                null
            )
        );
        assertEquals(
            "Trying to create too many scroll contexts. Must be less than or equal to: ["
                + SearchService.MAX_OPEN_SCROLL_CONTEXT.get(Settings.EMPTY)
                + "]. "
                + "This limit can be set by changing the [search.max_open_scroll_context] setting.",
            ex.getMessage()
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ex.status());

        service.freeAllScrollContexts();
    }

    public void testOpenScrollContextsConcurrently() throws Exception {
        createIndex("index");
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        final int maxScrollContexts = SearchService.MAX_OPEN_SCROLL_CONTEXT.get(Settings.EMPTY);
        final SearchService searchService = getInstanceFromNode(SearchService.class);
        Thread[] threads = new Thread[randomIntBetween(2, 8)];
        CountDownLatch latch = new CountDownLatch(threads.length);
        for (int i = 0; i < threads.length; i++) {
            threads[i] = new Thread(() -> {
                latch.countDown();
                try {
                    latch.await();
                    for (;;) {
                        final Engine.SearcherSupplier reader = indexShard.acquireExternalSearcherSupplier(
                            SplitShardCountSummary.IRRELEVANT
                        );
                        try {
                            final ShardScrollRequestTest request = new ShardScrollRequestTest(indexShard.shardId());
                            searchService.createAndPutReaderContext(
                                request,
                                indexService,
                                indexShard,
                                reader,
                                SearchService.KEEPALIVE_INTERVAL_SETTING.get(Settings.EMPTY).millis(),
                                null
                            );
                        } catch (ElasticsearchException e) {
                            assertThat(
                                e.getMessage(),
                                equalTo(
                                    "Trying to create too many scroll contexts. Must be less than or equal to: "
                                        + "["
                                        + maxScrollContexts
                                        + "]. "
                                        + "This limit can be set by changing the [search.max_open_scroll_context] setting."
                                )
                            );
                            return;
                        }
                    }
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            threads[i].setName("elasticsearch[node_s_0][search]");
            threads[i].start();
        }
        for (Thread thread : threads) {
            thread.join();
        }
        assertThat(searchService.getActiveContexts(), equalTo(maxScrollContexts));
        searchService.freeAllScrollContexts();
    }

    public static class FailOnRewriteQueryPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<QuerySpec<?>> getQueries() {
            return singletonList(new QuerySpec<>("fail_on_rewrite_query", FailOnRewriteQueryBuilder::new, parseContext -> {
                throw new UnsupportedOperationException("No query parser for this plugin");
            }));
        }
    }

    public static class FailOnRewriteQueryBuilder extends DummyQueryBuilder {

        private static volatile Pause coordinatorRewritePause;

        /**
         * Parks coordinator rewrite until the pause is closed, then rewrites to match-all so the search can finish.
         */
        static Pause pauseCoordinatorRewrite() {
            Pause opened = new Pause();
            coordinatorRewritePause = opened;
            return opened;
        }

        static final class Pause implements Releasable {
            private final CountDownLatch reached = new CountDownLatch(1);
            private final CountDownLatch closed = new CountDownLatch(1);

            void awaitReached() {
                safeAwait(reached);
            }

            private void hold() {
                reached.countDown();
                safeAwait(closed);
            }

            @Override
            public void close() {
                coordinatorRewritePause = null;
                closed.countDown();
            }
        }

        public FailOnRewriteQueryBuilder(StreamInput in) throws IOException {
            super(in);
        }

        public FailOnRewriteQueryBuilder() {}

        @Override
        protected QueryBuilder doRewrite(QueryRewriteContext queryRewriteContext) {
            Pause pause = coordinatorRewritePause;
            if (pause != null && queryRewriteContext.convertToSearchExecutionContext() == null) {
                pause.hold();
                return new MatchAllQueryBuilder();
            }
            if (queryRewriteContext.convertToSearchExecutionContext() != null) {
                throw new IllegalStateException("Fail on rewrite phase");
            }
            return this;
        }
    }

    /**
     * Query that runs normally until {@link ParkedScrollQueryBuilder#arm} is set, then parks inside weight creation
     * until the search task is cancelled or {@link ParkedScrollQueryBuilder#release} is set. The parked state is how a
     * scroll continuation holds its {@link SearchContext}.
     */
    public static class ParkedScrollQueryPlugin extends Plugin implements SearchPlugin {
        @Override
        public List<QuerySpec<?>> getQueries() {
            return singletonList(new QuerySpec<>("parked_scroll", ParkedScrollQueryBuilder::new, parseContext -> {
                throw new UnsupportedOperationException("No query parser for this plugin");
            }));
        }
    }

    public static class ParkedScrollQueryBuilder extends LeafQueryBuilder<ParkedScrollQueryBuilder> {
        static final AtomicBoolean arm = new AtomicBoolean();
        static final AtomicBoolean release = new AtomicBoolean();
        static final AtomicBoolean cancelled = new AtomicBoolean();
        static volatile CountDownLatch parked = new CountDownLatch(1);
        /** The thread parked in {@code createWeight}, kept so a test can report where a leaked fetch is stuck. */
        static volatile Thread parkedThread;

        static void reset() {
            arm.set(false);
            release.set(false);
            cancelled.set(false);
            parked = new CountDownLatch(1);
            parkedThread = null;
        }

        public ParkedScrollQueryBuilder(StreamInput in) throws IOException {
            super(in);
        }

        public ParkedScrollQueryBuilder() {}

        @Override
        protected Query doToQuery(SearchExecutionContext context) {
            Query delegate = Queries.ALL_DOCS_INSTANCE;
            return new Query() {
                @Override
                public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
                    if (arm.get()) {
                        parkedThread = Thread.currentThread();
                        parked.countDown();
                        try {
                            while (release.get() == false) {
                                if (searcher instanceof ContextIndexSearcher contextSearcher) {
                                    try {
                                        contextSearcher.checkCancelled();
                                    } catch (RuntimeException e) {
                                        cancelled.set(true);
                                        throw e;
                                    }
                                }
                                Thread.sleep(10);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }
                    return delegate.createWeight(searcher, scoreMode, boost);
                }

                @Override
                public String toString(String field) {
                    return delegate.toString(field);
                }

                @Override
                public boolean equals(Object obj) {
                    return false;
                }

                @Override
                public int hashCode() {
                    return 0;
                }

                @Override
                public void visit(QueryVisitor visitor) {
                    visitor.visitLeaf(this);
                }
            };
        }

        @Override
        protected void doWriteTo(StreamOutput out) throws IOException {}

        @Override
        protected void doXContent(XContentBuilder builder, Params params) throws IOException {}

        @Override
        protected boolean doEquals(ParkedScrollQueryBuilder other) {
            return false;
        }

        @Override
        protected int doHashCode() {
            return 0;
        }

        @Override
        public String getWriteableName() {
            return "parked_scroll";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.zero();
        }
    }

    private static class ShardScrollRequestTest extends ShardSearchRequest {
        private final TimeValue scroll;

        ShardScrollRequestTest(ShardId shardId) {
            super(
                OriginalIndices.NONE,
                new SearchRequest().allowPartialSearchResults(true),
                shardId,
                0,
                1,
                AliasFilter.EMPTY,
                1f,
                -1,
                null
            );
            this.scroll = TimeValue.timeValueMinutes(1);
        }

        @Override
        public TimeValue scroll() {
            return this.scroll;
        }
    }

    public void testCanMatch() throws Exception {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        assertTrue(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );

        searchRequest.source(new SearchSourceBuilder());
        assertTrue(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );

        searchRequest.source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()));
        assertTrue(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );

        searchRequest.source(
            new SearchSourceBuilder().query(new MatchNoneQueryBuilder())
                .aggregation(new TermsAggregationBuilder("test").userValueTypeHint(ValueType.STRING).minDocCount(0))
        );
        assertTrue(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );
        searchRequest.source(
            new SearchSourceBuilder().query(new MatchNoneQueryBuilder()).aggregation(new GlobalAggregationBuilder("test"))
        );
        assertTrue(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );

        searchRequest.source(new SearchSourceBuilder().query(new MatchNoneQueryBuilder()));
        assertFalse(
            service.canMatch(
                new ShardSearchRequest(OriginalIndices.NONE, searchRequest, indexShard.shardId(), 0, 1, AliasFilter.EMPTY, 1f, -1, null)
            ).canMatch()
        );
        assertEquals(5, numWrapInvocations.get());

        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );

        /*
         * Checks that canMatch takes into account the alias filter
         */
        // the source cannot be rewritten to a match_none
        searchRequest.indices("alias").source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()));
        assertFalse(
            service.canMatch(
                new ShardSearchRequest(
                    OriginalIndices.NONE,
                    searchRequest,
                    indexShard.shardId(),
                    0,
                    1,
                    AliasFilter.of(new TermQueryBuilder("foo", "bar"), "alias"),
                    1f,
                    -1,
                    null
                )
            ).canMatch()
        );
        // the source can match and can be rewritten to a match_none, but not the alias filter
        final DocWriteResponse response = prepareIndex("index").setSource("id", "1").get();
        assertEquals(RestStatus.CREATED, response.status());
        searchRequest.indices("alias").source(new SearchSourceBuilder().query(new TermQueryBuilder("id", "1")));
        assertFalse(
            service.canMatch(
                new ShardSearchRequest(
                    OriginalIndices.NONE,
                    searchRequest,
                    indexShard.shardId(),
                    0,
                    1,
                    AliasFilter.of(new TermQueryBuilder("foo", "bar"), "alias"),
                    1f,
                    -1,
                    null
                )
            ).canMatch()
        );

        CountDownLatch latch = new CountDownLatch(1);
        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        // Because the foo field used in alias filter is unmapped the term query builder rewrite can resolve to a match no docs query,
        // without acquiring a searcher and that means the wrapper is not called
        assertEquals(5, numWrapInvocations.get());
        service.executeQueryPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult searchPhaseResult) {
                try {
                    // make sure that the wrapper is called when the query is actually executed
                    assertEquals(6, numWrapInvocations.get());
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    throw new AssertionError(e);
                } finally {
                    latch.countDown();
                }
            }
        });
        latch.await();
    }

    public void testCanRewriteToMatchNone() {
        assertFalse(
            SearchService.canRewriteToMatchNone(
                new SearchSourceBuilder().query(new MatchNoneQueryBuilder()).aggregation(new GlobalAggregationBuilder("test"))
            )
        );
        assertFalse(SearchService.canRewriteToMatchNone(new SearchSourceBuilder()));
        assertFalse(SearchService.canRewriteToMatchNone(null));
        assertFalse(
            SearchService.canRewriteToMatchNone(
                new SearchSourceBuilder().query(new MatchNoneQueryBuilder())
                    .aggregation(new TermsAggregationBuilder("test").userValueTypeHint(ValueType.STRING).minDocCount(0))
            )
        );
        assertTrue(SearchService.canRewriteToMatchNone(new SearchSourceBuilder().query(new TermQueryBuilder("foo", "bar"))));
        assertTrue(
            SearchService.canRewriteToMatchNone(
                new SearchSourceBuilder().query(new MatchNoneQueryBuilder())
                    .aggregation(new TermsAggregationBuilder("test").userValueTypeHint(ValueType.STRING).minDocCount(1))
            )
        );
        assertFalse(
            SearchService.canRewriteToMatchNone(
                new SearchSourceBuilder().query(new MatchNoneQueryBuilder())
                    .aggregation(new TermsAggregationBuilder("test").userValueTypeHint(ValueType.STRING).minDocCount(1))
                    .suggest(new SuggestBuilder())
            )
        );
        assertFalse(
            SearchService.canRewriteToMatchNone(
                new SearchSourceBuilder().query(new TermQueryBuilder("foo", "bar")).suggest(new SuggestBuilder())
            )
        );
    }

    public void testAggContextGetsMatchAll() throws IOException {
        createIndex("test");
        withAggregationContext("test", context -> assertThat(context.query(), equalTo(Queries.ALL_DOCS_INSTANCE)));
    }

    public void testAggContextGetsNestedFilter() throws IOException {
        XContentBuilder mapping = JsonXContent.contentBuilder().startObject().startObject("properties");
        mapping.startObject("nested").field("type", "nested").endObject();
        mapping.endObject().endObject();

        createIndex("test", Settings.EMPTY, mapping);
        withAggregationContext("test", context -> assertThat(context.query(), equalTo(Queries.ALL_DOCS_INSTANCE)));
    }

    /**
     * Build an {@link AggregationContext} with the named index.
     */
    private void withAggregationContext(String index, Consumer<AggregationContext> check) throws IOException {
        IndexService indexService = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index));
        ShardId shardId = new ShardId(indexService.index(), 0);

        SearchRequest request = new SearchRequest().indices(index)
            .source(new SearchSourceBuilder().aggregation(new FiltersAggregationBuilder("test", new MatchAllQueryBuilder())))
            .allowPartialSearchResults(false);
        ShardSearchRequest shardRequest = new ShardSearchRequest(
            OriginalIndices.NONE,
            request,
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1,
            0,
            null
        );

        try (ReaderContext readerContext = createReaderContext(indexService, indexService.getShard(0))) {
            try (
                SearchContext context = getInstanceFromNode(SearchService.class).createContext(
                    readerContext,
                    shardRequest,
                    mock(SearchShardTask.class),
                    ResultsType.QUERY,
                    true
                )
            ) {
                check.accept(context.aggregations().factories().context());
            }
        }
    }

    public void testExpandSearchFrozen() {
        String indexName = "frozen_index";
        createIndex(indexName);
        client().execute(
            InternalOrPrivateSettingsPlugin.UpdateInternalOrPrivateAction.INSTANCE,
            new InternalOrPrivateSettingsPlugin.UpdateInternalOrPrivateAction.Request(indexName, "index.frozen", "true")
        ).actionGet();

        prepareIndex(indexName).setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        assertHitCount(client().prepareSearch(), 0L);
        assertHitCount(client().prepareSearch().setIndicesOptions(IndicesOptions.STRICT_EXPAND_OPEN_FORBID_CLOSED), 1L);
        assertWarnings(TransportSearchAction.FROZEN_INDICES_DEPRECATION_MESSAGE.replace("{}", indexName));
    }

    public void testCreateReduceContext() {
        SearchService service = getInstanceFromNode(SearchService.class);
        AggregationReduceContext.Builder reduceContextBuilder = service.aggReduceContextBuilder(
            () -> false,
            new SearchRequest().source(new SearchSourceBuilder()).source().aggregations()
        );
        {
            AggregationReduceContext reduceContext = reduceContextBuilder.forFinalReduction();
            expectThrows(
                MultiBucketConsumerService.TooManyBucketsException.class,
                () -> reduceContext.consumeBucketsAndMaybeBreak(MultiBucketConsumerService.DEFAULT_MAX_BUCKETS + 1)
            );
        }
        {
            AggregationReduceContext reduceContext = reduceContextBuilder.forPartialReduction();
            reduceContext.consumeBucketsAndMaybeBreak(MultiBucketConsumerService.DEFAULT_MAX_BUCKETS + 1);
        }
    }

    public void testMultiBucketConsumerServiceCB() {
        MultiBucketConsumerService service = new MultiBucketConsumerService(
            getInstanceFromNode(ClusterService.class),
            Settings.EMPTY,
            new NoopCircuitBreaker("test") {

                @Override
                public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                    throw new CircuitBreakingException("tripped", getDurability());
                }
            }
        );
        // for partial
        {
            IntConsumer consumer = service.createForPartial();
            for (int i = 0; i < 1023; i++) {
                consumer.accept(0);
            }
            CircuitBreakingException ex = expectThrows(CircuitBreakingException.class, () -> consumer.accept(0));
            assertThat(ex.getMessage(), equalTo("tripped"));
        }
        // for final
        {
            IntConsumer consumer = service.createForFinal();
            for (int i = 0; i < 1023; i++) {
                consumer.accept(0);
            }
            CircuitBreakingException ex = expectThrows(CircuitBreakingException.class, () -> consumer.accept(0));
            assertThat(ex.getMessage(), equalTo("tripped"));
        }
    }

    public void testCreateSearchContext() throws IOException {
        String index = randomAlphaOfLengthBetween(5, 10).toLowerCase(Locale.ROOT);
        IndexService indexService = createIndex(index);
        final SearchService service = getInstanceFromNode(SearchService.class);
        ShardId shardId = new ShardId(indexService.index(), 0);
        long nowInMillis = System.currentTimeMillis();
        String clusterAlias = randomBoolean() ? null : randomAlphaOfLengthBetween(3, 10);
        SearchRequest searchRequest = new SearchRequest();
        searchRequest.allowPartialSearchResults(randomBoolean());
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            shardId,
            0,
            indexService.numberOfShards(),
            AliasFilter.EMPTY,
            1f,
            nowInMillis,
            clusterAlias
        );
        try (SearchContext searchContext = service.createSearchContext(request, new TimeValue(System.currentTimeMillis()))) {
            assertTrue(searchContext.searcher().hasExecutor());
            SearchShardTarget searchShardTarget = searchContext.shardTarget();
            SearchExecutionContext searchExecutionContext = searchContext.getSearchExecutionContext();
            String expectedIndexName = clusterAlias == null ? index : clusterAlias + ":" + index;
            assertEquals(expectedIndexName, searchExecutionContext.getFullyQualifiedIndex().getName());
            assertEquals(expectedIndexName, searchShardTarget.getFullyQualifiedIndexName());
            assertEquals(clusterAlias, searchShardTarget.getClusterAlias());
            assertEquals(shardId, searchShardTarget.getShardId());

            assertNull(searchContext.dfsResult());
            searchContext.addDfsResult();
            assertSame(searchShardTarget, searchContext.dfsResult().getSearchShardTarget());

            assertNull(searchContext.queryResult());
            searchContext.addQueryResult();
            assertSame(searchShardTarget, searchContext.queryResult().getSearchShardTarget());

            assertNull(searchContext.fetchResult());
            searchContext.addFetchResult();
            assertSame(searchShardTarget, searchContext.fetchResult().getSearchShardTarget());
        }
    }

    /**
     * While we have no NPE in DefaultContext constructor anymore, we still want to guard against it (or other failures) in the future to
     * avoid leaking searchers.
     */
    public void testCreateSearchContextFailure() throws Exception {
        final String index = randomAlphaOfLengthBetween(5, 10).toLowerCase(Locale.ROOT);
        final IndexService indexService = createIndex(index);
        final SearchService service = getInstanceFromNode(SearchService.class);
        final ShardId shardId = new ShardId(indexService.index(), 0);
        final ShardSearchRequest request = new ShardSearchRequest(shardId, 0, null) {
            @Override
            public SearchType searchType() {
                // induce an artificial NPE
                throw new NullPointerException("expected");
            }
        };
        try (ReaderContext reader = createReaderContext(indexService, indexService.getShard(shardId.id()))) {
            NullPointerException e = expectThrows(
                NullPointerException.class,
                () -> service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
            );
            assertEquals("expected", e.getMessage());
        }
        // Needs to busily assert because Engine#refreshNeeded can increase the refCount.
        assertBusy(
            () -> assertEquals("should have 2 store refs (IndexService + InternalEngine)", 2, indexService.getShard(0).store().refCount())
        );
    }

    public void testMatchNoDocsEmptyResponse() throws InterruptedException {
        createIndex("index");
        Thread currentThread = Thread.currentThread();
        SearchService service = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(false)
            .source(new SearchSourceBuilder().aggregation(AggregationBuilders.count("count").field("value")));
        ShardSearchRequest shardRequest = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            5,
            AliasFilter.EMPTY,
            1.0f,
            0,
            null
        );
        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());

        {
            CountDownLatch latch = new CountDownLatch(1);
            shardRequest.source().query(new MatchAllQueryBuilder());
            service.executeQueryPhase(shardRequest, task, new ActionListener<>() {
                @Override
                public void onResponse(SearchPhaseResult result) {
                    try {
                        assertNotSame(Thread.currentThread(), currentThread);
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search]"));
                        assertThat(result, instanceOf(QuerySearchResult.class));
                        assertFalse(result.queryResult().isNull());
                        assertNotNull(result.queryResult().topDocs());
                        assertNotNull(result.queryResult().aggregations());
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception exc) {
                    try {
                        throw new AssertionError(exc);
                    } finally {
                        latch.countDown();
                    }
                }
            });
            latch.await();
        }

        {
            CountDownLatch latch = new CountDownLatch(1);
            shardRequest.source().query(new MatchNoneQueryBuilder());
            service.executeQueryPhase(shardRequest, task, new ActionListener<>() {

                @Override
                public void onResponse(SearchPhaseResult result) {
                    try {
                        assertNotSame(Thread.currentThread(), currentThread);
                        assertThat(Thread.currentThread().getName(), startsWith("elasticsearch[node_s_0][search]"));
                        assertThat(result, instanceOf(QuerySearchResult.class));
                        assertFalse(result.queryResult().isNull());
                        assertNotNull(result.queryResult().topDocs());
                        assertNotNull(result.queryResult().aggregations());
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception exc) {
                    try {
                        throw new AssertionError(exc);
                    } finally {
                        latch.countDown();
                    }
                }
            });
            latch.await();
        }

        {
            CountDownLatch latch = new CountDownLatch(1);
            shardRequest.canReturnNullResponseIfMatchNoDocs(true);
            service.executeQueryPhase(shardRequest, task, new ActionListener<>() {
                @Override
                public void onResponse(SearchPhaseResult result) {
                    try {
                        // make sure we don't use the search threadpool
                        assertSame(Thread.currentThread(), currentThread);
                        assertThat(result, instanceOf(QuerySearchResult.class));
                        assertTrue(result.queryResult().isNull());
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    try {
                        throw new AssertionError(e);
                    } finally {
                        latch.countDown();
                    }
                }
            });
            latch.await();
        }
    }

    public void testDeleteIndexWhileSearch() throws Exception {
        createIndex("test");
        int numDocs = randomIntBetween(1, 20);
        for (int i = 0; i < numDocs; i++) {
            prepareIndex("test").setSource("f", "v").get();
        }
        indicesAdmin().prepareRefresh("test").get();
        AtomicBoolean stopped = new AtomicBoolean(false);
        Thread[] searchers = new Thread[randomIntBetween(1, 4)];
        CountDownLatch latch = new CountDownLatch(searchers.length);
        for (int i = 0; i < searchers.length; i++) {
            searchers[i] = new Thread(() -> {
                latch.countDown();
                while (stopped.get() == false) {
                    try {
                        client().prepareSearch("test").setRequestCache(false).get().decRef();
                    } catch (Exception ignored) {
                        return;
                    }
                }
            });
            searchers[i].start();
        }
        latch.await();
        indicesAdmin().prepareDelete("test").get();
        stopped.set(true);
        for (Thread searcher : searchers) {
            searcher.join();
        }
    }

    public void testLookUpSearchContext() throws Exception {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        IndexShard indexShard = indexService.getShard(0);
        List<ShardSearchContextId> contextIds = new ArrayList<>();
        int numContexts = randomIntBetween(1, 10);
        CountDownLatch latch = new CountDownLatch(1);
        indexShard.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(() -> {
            try {
                for (int i = 0; i < numContexts; i++) {
                    ShardSearchRequest request = new ShardSearchRequest(
                        OriginalIndices.NONE,
                        new SearchRequest().allowPartialSearchResults(true),
                        indexShard.shardId(),
                        0,
                        1,
                        AliasFilter.EMPTY,
                        1.0f,
                        -1,
                        null
                    );
                    final ReaderContext context = searchService.createAndPutReaderContext(
                        request,
                        indexService,
                        indexShard,
                        indexShard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT),
                        SearchService.KEEPALIVE_INTERVAL_SETTING.get(Settings.EMPTY).millis(),
                        null
                    );
                    assertThat(context.id().getId(), equalTo((long) (i + 1)));
                    contextIds.add(context.id());
                }
                assertThat(searchService.getActiveContexts(), equalTo(contextIds.size()));
                while (contextIds.isEmpty() == false) {
                    final ShardSearchContextId contextId = randomFrom(contextIds);
                    assertFalse(searchService.freeReaderContext(new ShardSearchContextId(UUIDs.randomBase64UUID(), contextId.getId())));
                    assertThat(searchService.getActiveContexts(), equalTo(contextIds.size()));
                    if (randomBoolean()) {
                        assertTrue(searchService.freeReaderContext(contextId));
                    } else {
                        assertTrue(
                            searchService.freeReaderContext((new ShardSearchContextId(contextId.getSessionId(), contextId.getId())))
                        );
                    }
                    contextIds.remove(contextId);
                    assertThat(searchService.getActiveContexts(), equalTo(contextIds.size()));
                    assertFalse(searchService.freeReaderContext(contextId));
                    assertThat(searchService.getActiveContexts(), equalTo(contextIds.size()));
                }
            } finally {
                latch.countDown();
            }
        });
        latch.await();
    }

    public void testOpenReaderContext() {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        PlainActionFuture<ShardSearchContextId> future = new PlainActionFuture<>();
        searchService.openReaderContext(
            new ShardId(resolveIndex("index"), 0),
            TimeValue.timeValueMinutes(between(1, 10)),
            null,
            SplitShardCountSummary.IRRELEVANT,
            future
        );
        future.actionGet();
        assertThat(searchService.getActiveContexts(), equalTo(1));
        assertTrue(searchService.freeReaderContext(future.actionGet()));
    }

    public void testRenewPointInTimeReader() throws Exception {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        ShardId shardId = new ShardId(resolveIndex("index"), 0);
        ShardSearchContextId id = openReaderContext(searchService, shardId);
        try {
            ReaderContext reader = searchService.findReaderContext(id, plainShardRequest(shardId), shardId);
            assertTrue(searchService.renewPointInTimeReader(shardId, id, TimeValue.timeValueMinutes(5)));
            assertThat(reader.keepAlive(), equalTo(TimeValue.timeValueMinutes(5).millis()));
            assertTrue(searchService.renewPointInTimeReader(shardId, id, TimeValue.timeValueMinutes(2)));
            assertThat("a renewal never shortens it", reader.keepAlive(), equalTo(TimeValue.timeValueMinutes(5).millis()));
            expectThrows(
                IllegalArgumentException.class,
                () -> searchService.renewPointInTimeReader(shardId, id, TimeValue.timeValueDays(365))
            );

            assertTrue(searchService.markContextAsRelocating(id));
            assertFalse(
                "a relocating reader can't be kept",
                searchService.renewPointInTimeReader(shardId, id, TimeValue.timeValueMinutes(5))
            );
        } finally {
            searchService.freeReaderContext(id);
        }
        assertFalse("the reader is gone", searchService.renewPointInTimeReader(shardId, id, TimeValue.timeValueMinutes(5)));
    }

    /**
     * A renewal doesn't check who owns a scroll, so it must leave its reader alone.
     */
    public void testRenewIgnoresOtherReaders() {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        ShardId shardId = new ShardId(resolveIndex("index"), 0);
        ReaderContext reader = searchService.createOrGetReaderContext(new ShardScrollRequestTest(shardId), null);
        try {
            assertNotNull(reader.scrollContext());
            assertFalse(searchService.renewPointInTimeReader(shardId, reader.id(), TimeValue.timeValueMinutes(5)));
            assertThat(reader.keepAlive(), equalTo(TimeValue.timeValueMinutes(1).millis()));
        } finally {
            searchService.freeReaderContext(reader.id());
        }
    }

    /**
     * Like a search, a renewal rejects a reader named under another shard.
     */
    public void testRenewRejectsReaderOfAnotherShard() throws Exception {
        createIndex("index");
        createIndex("other");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        ShardId shardId = new ShardId(resolveIndex("index"), 0);
        ShardSearchContextId id = openReaderContext(searchService, shardId);
        try {
            ShardId other = new ShardId(resolveIndex("other"), 0);
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> searchService.renewPointInTimeReader(other, id, TimeValue.timeValueMinutes(5))
            );
            assertThat(e.getMessage(), equalTo("search context id is not valid"));
        } finally {
            searchService.freeReaderContext(id);
        }
    }

    public void testFindReaderContextRejectsMismatchedShard() {
        createIndex("index-a");
        createIndex("index-b");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        ShardId shardA = new ShardId(resolveIndex("index-a"), 0);
        ShardId shardB = new ShardId(resolveIndex("index-b"), 0);
        ShardSearchContextId readerA = openReaderContext(searchService, shardA);
        ShardSearchContextId readerB = openReaderContext(searchService, shardB);
        try {
            assertThat(searchService.getActiveContexts(), equalTo(2));

            try (var mockLog = MockLog.capture(SearchService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "rejected search context id that does not match the expected shard",
                        SearchService.class.getCanonicalName(),
                        Level.INFO,
                        "Rejecting search context id "
                            + readerB
                            + " because it does not match expected shard "
                            + shardA
                            + "; reader context is on shard "
                            + shardB
                    )
                );
                IllegalArgumentException mismatch = expectThrows(
                    IllegalArgumentException.class,
                    () -> searchService.createOrGetReaderContext(shardSearchRequest(shardA, readerB), null)
                );
                assertThat(mismatch.getMessage(), equalTo("search context id is not valid"));
                mockLog.assertAllExpectationsMatched();
            }
            assertThat(searchService.getActiveContexts(), equalTo(2));

            ReaderContext matched = searchService.createOrGetReaderContext(shardSearchRequest(shardA, readerA), null);
            assertThat(matched.id(), equalTo(readerA));
            assertThat(matched.indexShard().shardId(), equalTo(shardA));

            ShardSearchContextId missing = new ShardSearchContextId(readerA.getSessionId(), Long.MAX_VALUE);
            expectThrows(
                SearchContextMissingException.class,
                () -> searchService.createOrGetReaderContext(shardSearchRequest(shardA, missing), null)
            );
            assertThat(searchService.getActiveContexts(), equalTo(2));
        } finally {
            assertTrue(searchService.freeReaderContext(readerA));
            assertTrue(searchService.freeReaderContext(readerB));
        }
    }

    /**
     * A caller outside the search phases, like ES|QL, opens a single-session reader context from a plain shard request,
     * finds it again by id and frees it itself.
     */
    public void testSingleSessionReaderContextIsRegisteredUntilFreed() {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexShard shard = indexShard("index");
        ShardSearchRequest request = plainShardRequest(shard.shardId());

        ReaderContext readerContext = searchService.createOrGetReaderContext(request, null);
        assertTrue(readerContext.singleSession());
        assertThat(readerContext.keepAlive(), equalTo(searchService.getDefaultKeepAliveInMillis()));
        assertThat(searchService.getActiveContexts(), equalTo(1));
        assertThat(shard.searchStats().getOpenContexts(), equalTo(1L));
        assertThat(searchService.findReaderContext(readerContext.id(), request, shard.shardId()), sameInstance(readerContext));

        assertTrue(searchService.freeReaderContext(readerContext.id()));
        assertThat(searchService.getActiveContexts(), equalTo(0));
        assertThat(shard.searchStats().getOpenContexts(), equalTo(0L));
        expectThrows(
            SearchContextMissingException.class,
            () -> searchService.findReaderContext(readerContext.id(), request, shard.shardId())
        );
        assertFalse("a second free finds nothing", searchService.freeReaderContext(readerContext.id()));
    }

    public void testCreateSearchContextOnAFreedReaderContextFails() {
        createIndex("index");
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexShard shard = indexShard("index");
        ShardSearchRequest request = plainShardRequest(shard.shardId());

        ReaderContext readerContext = searchService.createOrGetReaderContext(request, null);
        assertTrue(searchService.freeReaderContext(readerContext.id()));
        expectThrows(
            SearchContextMissingException.class,
            () -> searchService.createSearchContext(readerContext, request, SearchService.NO_TIMEOUT)
        );
    }

    /**
     * A search context pins its reader context: a free unregisters the reader context at once, but its reader closes only
     * with the last search context on it.
     */
    public void testFreedReaderContextClosesWhenItsLastSearchContextCloses() throws IOException {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexShard shard = indexShard("index");
        ShardSearchRequest request = plainShardRequest(shard.shardId());

        ReaderContext readerContext = searchService.createOrGetReaderContext(request, null);
        AtomicBoolean readerClosed = new AtomicBoolean();
        readerContext.addOnClose(() -> readerClosed.set(true));
        try (SearchContext searchContext = searchService.createSearchContext(readerContext, request, SearchService.NO_TIMEOUT)) {
            assertTrue(searchService.freeReaderContext(readerContext.id()));
            assertThat("a freed context is not found any more", searchService.getActiveContexts(), equalTo(0));
            assertFalse("the open search context still reads from it", readerClosed.get());
            assertThat(searchContext.searcher().count(Queries.ALL_DOCS_INSTANCE), equalTo(1));
        }
        assertTrue(readerClosed.get());
    }

    private IndexShard indexShard(String index) {
        return getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
    }

    /** A shard request like the one ES|QL builds for each shard it reads: no reader id, no scroll, no keep-alive. */
    private static ShardSearchRequest plainShardRequest(ShardId shardId) {
        return new ShardSearchRequest(shardId, System.currentTimeMillis(), AliasFilter.EMPTY, null, SplitShardCountSummary.IRRELEVANT);
    }

    private static ShardSearchContextId openReaderContext(SearchService searchService, ShardId shardId) {
        PlainActionFuture<ShardSearchContextId> future = new PlainActionFuture<>();
        searchService.openReaderContext(shardId, TimeValue.timeValueMinutes(1), null, SplitShardCountSummary.IRRELEVANT, future);
        return future.actionGet();
    }

    /**
     * The coordinating node learns a context id only from the response. If it drops the response, it can't free the context, but it
     * cancels the request, so the data node frees the contexts that request opened, and only those.
     */
    public void testCancelledOpeningRequestFreesItsContexts() throws Exception {
        final IndexService indexService = createIndex("index");
        final ShardId shardId = indexService.getShard(0).shardId();
        final SearchService service = getInstanceFromNode(SearchService.class);
        final TaskManager taskManager = getInstanceFromNode(TransportService.class).getTaskManager();
        final TaskId parentTaskId = new TaskId("coordinator", randomNonNegativeLong());
        final long cancelledRequestId = randomLongBetween(1, Long.MAX_VALUE - 1);
        final long otherRequestId = cancelledRequestId + 1;

        // With batched execution, one node-level request opens the contexts of all the node's shards.
        final List<ShardSearchContextId> cancelledContexts = new ArrayList<>();
        for (int i = between(1, 3); i > 0; i--) {
            cancelledContexts.add(openContext(service, shardId, parentTaskId, cancelledRequestId));
        }
        final ShardSearchContextId otherRequestContext = openContext(service, shardId, parentTaskId, otherRequestId);
        final ShardSearchContextId otherParentContext = openContext(
            service,
            shardId,
            new TaskId("other_coordinator", parentTaskId.getId()),
            cancelledRequestId
        );
        // A request without a parent, for example one this node runs for itself, can't be cancelled by a parent.
        final ShardSearchContextId noParentContext = service.createOrGetReaderContext(newShardRequest(shardId), null).id();
        assertEquals(cancelledContexts.size() + 3, service.getActiveContexts());
        assertEquals(3, service.getOpeningRequestCount());

        taskManager.cancelChildLocal(parentTaskId, cancelledRequestId, "test");
        assertBusy(() -> assertEquals(3, service.getActiveContexts()));
        assertEquals(2, service.getOpeningRequestCount());
        for (ShardSearchContextId contextId : cancelledContexts) {
            assertFalse(service.freeReaderContext(contextId));
        }

        // Freeing a context the usual way stops tracking its request.
        assertTrue(service.freeReaderContext(otherRequestContext));
        assertTrue(service.freeReaderContext(otherParentContext));
        assertEquals(0, service.getOpeningRequestCount());
        assertTrue(service.freeReaderContext(noParentContext));
        assertEquals(0, service.getActiveContexts());
    }

    private static ShardSearchContextId openContext(SearchService service, ShardId shardId, TaskId parentTaskId, long requestId) {
        final ShardSearchRequest request = newShardRequest(shardId);
        request.setParentTask(parentTaskId);
        request.setRequestId(requestId);
        return service.createOrGetReaderContext(request, null).id();
    }

    private static ShardSearchRequest newShardRequest(ShardId shardId) {
        return new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.IRRELEVANT,
            true
        );
    }

    private static ShardSearchRequest shardSearchRequest(ShardId shardId, ShardSearchContextId readerId) {
        return new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            readerId,
            TimeValue.timeValueMinutes(1),
            SplitShardCountSummary.IRRELEVANT,
            true
        );
    }

    public void testCancelQueryPhaseEarly() throws Exception {
        createIndex("index");
        final MockSearchService service = (MockSearchService) getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );

        CountDownLatch latch1 = new CountDownLatch(1);
        SearchShardTask task = new SearchShardTask(1, "", "", "", TaskId.EMPTY_TASK_ID, emptyMap());
        service.executeQueryPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult searchPhaseResult) {
                service.freeReaderContext(searchPhaseResult.getContextId());
                latch1.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    fail("Search should not be cancelled");
                } finally {
                    latch1.countDown();
                }
            }
        });
        latch1.await();

        CountDownLatch latch2 = new CountDownLatch(1);
        service.executeDfsPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult searchPhaseResult) {
                service.freeReaderContext(searchPhaseResult.getContextId());
                latch2.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                try {
                    fail("Search should not be cancelled");
                } finally {
                    latch2.countDown();
                }
            }
        });
        latch2.await();

        AtomicBoolean searchContextCreated = new AtomicBoolean(false);
        service.setOnCreateSearchContext(c -> searchContextCreated.set(true));
        CountDownLatch latch3 = new CountDownLatch(1);
        TaskCancelHelper.cancel(task, "simulated");
        service.executeQueryPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult searchPhaseResult) {
                try {
                    fail("Search not cancelled early");
                } finally {
                    service.freeReaderContext(searchPhaseResult.getContextId());
                    searchPhaseResult.decRef();
                    latch3.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                assertThat(e, is(instanceOf(TaskCancelledException.class)));
                assertThat(e.getMessage(), is("task cancelled [simulated]"));
                assertThat(((TaskCancelledException) e).status(), is(RestStatus.BAD_REQUEST));
                assertThat(searchContextCreated.get(), is(false));
                latch3.countDown();
            }
        });
        latch3.await();

        searchContextCreated.set(false);
        CountDownLatch latch4 = new CountDownLatch(1);
        service.executeDfsPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult searchPhaseResult) {
                try {
                    fail("Search not cancelled early");
                } finally {
                    service.freeReaderContext(searchPhaseResult.getContextId());
                    latch4.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                assertThat(e, is(instanceOf(TaskCancelledException.class)));
                assertThat(e.getMessage(), is("task cancelled [simulated]"));
                assertThat(((TaskCancelledException) e).status(), is(RestStatus.BAD_REQUEST));
                assertThat(searchContextCreated.get(), is(false));
                latch4.countDown();
            }
        });
        latch4.await();
    }

    public void testCancelFetchPhaseEarly() throws Exception {
        createIndex("index");
        final MockSearchService service = (MockSearchService) getInstanceFromNode(SearchService.class);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);

        AtomicBoolean searchContextCreated = new AtomicBoolean(false);
        service.setOnCreateSearchContext(c -> searchContextCreated.set(true));

        // Test fetch phase is cancelled early
        String scrollId;
        var searchResponse = client().search(searchRequest.allowPartialSearchResults(false).scroll(TimeValue.timeValueMinutes(10))).get();
        try {
            scrollId = searchResponse.getScrollId();
        } finally {
            searchResponse.decRef();
        }

        client().searchScroll(new SearchScrollRequest(scrollId)).get().decRef();
        assertThat(searchContextCreated.get(), is(true));

        ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
        clearScrollRequest.addScrollId(scrollId);
        client().clearScroll(clearScrollRequest);

        searchResponse = client().search(searchRequest.allowPartialSearchResults(false).scroll(TimeValue.timeValueMinutes(10))).get();
        try {
            scrollId = searchResponse.getScrollId();
        } finally {
            searchResponse.decRef();
        }
        searchContextCreated.set(false);
        service.setOnCheckCancelled(t -> {
            SearchShardTask task = new SearchShardTask(randomLong(), "transport", "action", "", TaskId.EMPTY_TASK_ID, emptyMap());
            TaskCancelHelper.cancel(task, "simulated");
            return task;
        });
        CountDownLatch latch = new CountDownLatch(1);
        client().searchScroll(new SearchScrollRequest(scrollId), new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse searchResponse) {
                try {
                    fail("Search not cancelled early");
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                Throwable cancelledExc = e.getCause().getCause();
                assertThat(cancelledExc, is(instanceOf(TaskCancelledException.class)));
                assertThat(cancelledExc.getMessage(), is("task cancelled [simulated]"));
                assertThat(((TaskCancelledException) cancelledExc).status(), is(RestStatus.BAD_REQUEST));
                latch.countDown();
            }
        });
        latch.await();
        assertThat(searchContextCreated.get(), is(false));

        clearScrollRequest.setScrollIds(singletonList(scrollId));
        client().clearScroll(clearScrollRequest);
    }

    public void testWaitOnRefresh() throws ExecutionException, InterruptedException {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.setWaitForCheckpointsTimeout(TimeValue.timeValueSeconds(30));
        searchRequest.setWaitForCheckpoints(Collections.singletonMap("index", new long[] { 0 }));

        final DocWriteResponse response = prepareIndex("index").setSource("id", "1").get();
        assertEquals(RestStatus.CREATED, response.status());

        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        service.executeQueryPhase(request, task, future.delegateFailure((l, r) -> {
            assertEquals(1, r.queryResult().getTotalHits().value());
            l.onResponse(null);
        }));
        future.get();
    }

    public void testFetchChargeIsReleasedWhenTheSearchFailsAfterCharging() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        MockSearchService service = (MockSearchService) getInstanceFromNode(SearchService.class);
        CircuitBreaker breaker = getInstanceFromNode(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST);

        // Single-session reader contexts are freed right after the fetch phase charged the breaker and before the result
        // reaches anyone who would release it, which is the window the deallocate backstop covers.
        AtomicBoolean armed = new AtomicBoolean(true);
        service.setOnRemoveContext(readerContext -> {
            if (armed.compareAndSet(true, false)) {
                // freeReaderContext never binds its resource when this throws, so close the context here instead.
                MockSearchService.removeActiveContext(readerContext);
                readerContext.close();
                throw new IllegalStateException("injected failure after the fetch charge");
            }
        });

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        // Script fields are charged with no size threshold, unlike source, which only counts past a 1mb buffer.
        searchRequest.source(
            new SearchSourceBuilder().scriptField(
                "test_field",
                new Script(ScriptType.INLINE, MockScriptEngine.NAME, CustomScriptPlugin.DUMMY_SCRIPT, emptyMap())
            )
        );

        long usedBeforeSearch = breaker.getUsed();
        PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
        service.executeQueryPhase(
            new ShardSearchRequest(
                OriginalIndices.NONE,
                searchRequest,
                new ShardId(resolveIndex("index"), 0),
                0,
                1,
                AliasFilter.EMPTY,
                1.0f,
                -1,
                null
            ),
            new SearchShardTask(123L, "", "", "", null, emptyMap()),
            future
        );
        expectThrows(IllegalStateException.class, future::actionGet);

        assertThat(breaker.getUsed(), equalTo(usedBeforeSearch));
    }

    /**
     * A result served from the shard request cache must release its aggregation context like an executed one does, and not
     * keep it, with the searcher and reader behind it, until the result is released.
     */
    public void testRequestCacheHitReleasesAggregationContext() throws Exception {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        SearchService service = getInstanceFromNode(SearchService.class);
        CircuitBreaker breaker = getInstanceFromNode(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST);
        IndexShard indexShard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex("index")).getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true).requestCache(true);
        searchRequest.source(new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.terms("terms").field("field.keyword")));
        // More than one shard in the search, like the batched query phase sends, so the query phase returns a plain query result
        // and does not fetch in the same round trip.
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            2,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );

        long usedBeforeSearch = breaker.getUsed();
        // The first search executes the query phase and fills the cache, the second one is served from the cache.
        for (long expectedHits = 0; expectedHits <= 1; expectedHits++) {
            PlainActionFuture<Long> future = new PlainActionFuture<>();
            service.executeQueryPhase(
                request,
                new SearchShardTask(123L, "", "", "", null, emptyMap()),
                // The aggregation context preallocates bytes on the request breaker, so a context the result still holds shows
                // up as breaker usage.
                future.delegateFailure((l, r) -> l.onResponse(breaker.getUsed()))
            );
            assertThat(
                "breaker usage while the result is held, cache hit [" + (expectedHits == 1) + "]",
                future.get(),
                equalTo(usedBeforeSearch)
            );
            assertThat(indexShard.requestCache().stats().getHitCount(), equalTo(expectedHits));
        }
    }

    public void testWaitOnRefreshFailsWithRefreshesDisabled() {
        createIndex("index", Settings.builder().put("index.refresh_interval", "-1").build());
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.setWaitForCheckpointsTimeout(TimeValue.timeValueSeconds(30));
        searchRequest.setWaitForCheckpoints(Collections.singletonMap("index", new long[] { 0 }));

        final DocWriteResponse response = prepareIndex("index").setSource("id", "1").get();
        assertEquals(RestStatus.CREATED, response.status());

        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
        service.executeQueryPhase(request, task, future);
        IllegalArgumentException illegalArgumentException = expectThrows(IllegalArgumentException.class, future::actionGet);
        assertThat(
            illegalArgumentException.getMessage(),
            containsString("Cannot use wait_for_checkpoints with [index.refresh_interval=-1]")
        );
    }

    public void testWaitOnRefreshFailsIfCheckpointNotIndexed() {
        createIndex("index");
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        // The invalid checkpoint is rejected synchronously when the refresh listener is registered, before any wait timeout is
        // scheduled, so the rejection wins even with a zero timeout. Timeout handling itself is tested on the following
        // `testWaitOnRefreshTimeout` test.
        searchRequest.setWaitForCheckpointsTimeout(TimeValue.timeValueMillis(0));
        searchRequest.setWaitForCheckpoints(Collections.singletonMap("index", new long[] { 1 }));

        final DocWriteResponse response = prepareIndex("index").setSource("id", "1").get();
        assertEquals(RestStatus.CREATED, response.status());

        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
        service.executeQueryPhase(request, task, future);

        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, future::actionGet);
        assertThat(
            ex.getMessage(),
            containsString("Cannot wait for unissued seqNo checkpoint [wait_for_checkpoint=1, max_issued_seqNo=0]")
        );
    }

    public void testWaitOnRefreshTimeout() {
        createIndex("index", Settings.builder().put("index.refresh_interval", "60s").build());
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.setWaitForCheckpointsTimeout(TimeValue.timeValueMillis(randomIntBetween(10, 100)));
        searchRequest.setWaitForCheckpoints(Collections.singletonMap("index", new long[] { 0 }));

        final DocWriteResponse response = prepareIndex("index").setSource("id", "1").get();
        assertEquals(RestStatus.CREATED, response.status());

        SearchShardTask task = new SearchShardTask(123L, "", "", "", null, emptyMap());
        PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
        service.executeQueryPhase(request, task, future);

        SearchTimeoutException ex = expectThrows(SearchTimeoutException.class, future::actionGet);
        assertThat(ex.getMessage(), containsString("Wait for seq_no [0] refreshed timed out ["));
    }

    public void testWaitOnRefreshWithoutTimeoutWaitsForGlobalCheckpoint() throws Exception {
        assertWaitOnRefreshWaitsForLaggingGlobalCheckpoint(SearchService.NO_TIMEOUT);
    }

    public void testWaitOnRefreshWithTimeoutWaitsForGlobalCheckpoint() throws Exception {
        assertWaitOnRefreshWaitsForLaggingGlobalCheckpoint(TimeValue.timeValueSeconds(30));
    }

    private void assertWaitOnRefreshWaitsForLaggingGlobalCheckpoint(TimeValue timeout) throws Exception {
        // with async durability the global checkpoint only advances after a translog sync, so it can lag behind a refresh
        createIndex(
            "index",
            Settings.builder()
                .put("index.refresh_interval", "60s")
                .put("index.translog.durability", "async")
                .put("index.translog.sync_interval", "1h")
                .build()
        );
        prepareIndex("index").setSource("id", "1").get();
        final IndexShard indexShard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex("index")).getShard(0);

        final PlainActionFuture<Long> future = new PlainActionFuture<>();
        getInstanceFromNode(SearchService.class).executeQueryPhase(
            waitForCheckpointRequest(timeout),
            newSearchShardTask(),
            future.map(r -> r.queryResult().getTotalHits().value())
        );
        assertBusy(() -> assertThat(indexShard.refreshStats().getListeners(), equalTo(1)));

        // the refresh makes the doc visible while the global checkpoint is still behind it, so the request must keep waiting
        indexShard.refresh("test");
        assertThat(indexShard.getLastKnownGlobalCheckpoint(), equalTo(SequenceNumbers.NO_OPS_PERFORMED));
        assertFalse(future.isDone());

        // the primary takes its synced local checkpoint on the next replicated operation, which advances the global checkpoint
        indexShard.sync();
        indicesAdmin().prepareRefresh("index").get();
        assertThat(indexShard.getLastKnownGlobalCheckpoint(), equalTo(0L));
        assertEquals(1L, (long) safeGet(future));
    }

    public void testWaitOnRefreshCompletesWhileTimeoutIsBeingScheduled() throws Exception {
        createIndex("index", Settings.builder().put("index.refresh_interval", "60s").build());
        prepareIndex("index").setSource("id", "1").get();
        // only used to recognize the wait timeout among the other scheduled tasks, its value has no other meaning
        final TimeValue waitTimeout = TimeValue.timeValueSeconds(31);
        final PlainActionFuture<Long> future = new PlainActionFuture<>();
        final AtomicReference<Scheduler.ScheduledCancellable> timeoutTask = new AtomicReference<>();

        // the search threads must be named after the node, as checked by the search operation listener of this test
        final String nodeName = Node.NODE_NAME_SETTING.get(node().settings());
        try (TestThreadPool threadPool = new TestThreadPool(nodeName) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.equals(waitTimeout) == false) {
                    return super.schedule(command, delay, executor);
                }
                // the refresh completes the registered listener, and with it the request, before the timeout task is handed back
                indicesAdmin().prepareRefresh("index").get();
                future.actionGet(TimeValue.timeValueSeconds(30));
                timeoutTask.set(super.schedule(command, delay, executor));
                return timeoutTask.get();
            }
        }) {
            final SearchService service = newSearchService(threadPool);
            try {
                service.executeQueryPhase(
                    waitForCheckpointRequest(waitTimeout),
                    newSearchShardTask(),
                    future.map(r -> r.queryResult().getTotalHits().value())
                );
                assertEquals(1L, (long) future.actionGet(TimeValue.timeValueSeconds(30)));
                assertNotNull("the wait timeout must be scheduled", timeoutTask.get());
                assertTrue(
                    "the timeout task must be cancelled when the request completed before it was stored",
                    timeoutTask.get().isCancelled()
                );
            } finally {
                service.stop();
                service.close();
            }
        }
    }

    public void testWaitOnRefreshFailsWhenSchedulingTimeoutFails() throws Exception {
        createIndex("index", Settings.builder().put("index.refresh_interval", "60s").build());
        prepareIndex("index").setSource("id", "1").get();
        // only used to recognize the wait timeout among the other scheduled tasks, its value has no other meaning
        final TimeValue waitTimeout = TimeValue.timeValueSeconds(31);
        final AtomicInteger completions = new AtomicInteger();

        try (TestThreadPool threadPool = new TestThreadPool(Node.NODE_NAME_SETTING.get(node().settings())) {
            @Override
            public Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.equals(waitTimeout)) {
                    throw new EsRejectedExecutionException("simulated rejection");
                }
                return super.schedule(command, delay, executor);
            }
        }) {
            final SearchService service = newSearchService(threadPool);
            try {
                final PlainActionFuture<SearchPhaseResult> future = new PlainActionFuture<>();
                service.executeQueryPhase(
                    waitForCheckpointRequest(waitTimeout),
                    newSearchShardTask(),
                    ActionListener.runBefore(future, completions::incrementAndGet)
                );
                expectThrows(EsRejectedExecutionException.class, future::actionGet);

                // the refresh listener is still registered, and it must not complete the request a second time
                indicesAdmin().prepareRefresh("index").get();
                final ThreadPoolExecutor searchExecutor = (ThreadPoolExecutor) threadPool.executor(ThreadPool.Names.SEARCH);
                assertBusy(() -> {
                    assertThat(searchExecutor.getActiveCount(), equalTo(0));
                    assertThat(searchExecutor.getQueue().size(), equalTo(0));
                });
                assertThat(completions.get(), equalTo(1));
            } finally {
                service.stop();
                service.close();
            }
        }
    }

    private SearchService newSearchService(ThreadPool threadPool) {
        final SearchService service = new SearchService(
            getInstanceFromNode(ClusterService.class),
            getInstanceFromNode(IndicesService.class),
            threadPool,
            getInstanceFromNode(ScriptService.class),
            getInstanceFromNode(BigArrays.class),
            new FetchPhase(Collections.emptyList()),
            getInstanceFromNode(CircuitBreakerService.class),
            getInstanceFromNode(ExecutorSelector.class),
            OnlinePrewarmingService.NOOP,
            getInstanceFromNode(TransportService.class).getTaskManager()
        );
        service.start();
        return service;
    }

    private static SearchShardTask newSearchShardTask() {
        return new SearchShardTask(123L, "", "", "", null, emptyMap());
    }

    private ShardSearchRequest waitForCheckpointRequest(TimeValue timeout) {
        final SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.setWaitForCheckpointsTimeout(timeout);
        searchRequest.setWaitForCheckpoints(Collections.singletonMap("index", new long[] { 0 }));
        return new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            new ShardId(resolveIndex("index"), 0),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null,
            null,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
    }

    public void testCreateAndPutRelocatedPitContext() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexService indexService = createIndex("index");
        ShardId shardId = new ShardId(indexService.index(), 0);
        final IndexShard shard = indexService.getShard(shardId.id());

        assertEquals(0, searchService.getActiveContexts());
        assertEquals(0, searchService.getRelocationMapSize());

        Engine.SearcherSupplier searcherSupplier = null;
        ReaderContext readerContext = null;
        long contextId = randomNonNegativeLong();
        try {
            searcherSupplier = shard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
            final ShardSearchContextId id = new ShardSearchContextId("otherSessionId", contextId, searcherSupplier.getSearcherId());

            readerContext = searchService.createAndPutRelocatedPitContext(
                id,
                indexService,
                indexService.getShard(0),
                searcherSupplier,
                TimeValue.timeValueMinutes(5).millis(),
                null,
                SplitShardCountSummary.IRRELEVANT
            );
            assertEquals(1, searchService.getActiveContexts());
            searchService.freeReaderContext(readerContext.id());
            assertEquals(0, searchService.getActiveContexts());
        } catch (Exception exc) {
            Releasables.closeWhileHandlingException(searcherSupplier, readerContext);
            throw new RuntimeException(exc);
        }
    }

    public void testCreateAndPutRelocatedPitContextConcurrently() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexService indexService = createIndex("index");
        ShardId shardId = new ShardId(indexService.index(), 0);
        final IndexShard shard = indexService.getShard(shardId.id());

        assertEquals(0, searchService.getActiveContexts());
        assertEquals(0, searchService.getRelocationMapSize());

        SetOnce<ReaderContext> readerContext1 = new SetOnce<>();
        SetOnce<ReaderContext> readerContext2 = new SetOnce<>();
        long contextId = randomNonNegativeLong();

        try {
            final ShardSearchContextId id1 = new ShardSearchContextId("otherSessionId", contextId, null);
            final ShardSearchContextId id2 = new ShardSearchContextId("otherSessionId", contextId, null);

            CountDownLatch latch = new CountDownLatch(1);
            Thread t1 = new Thread(() -> {
                SearcherSupplier searcherSupplier = shard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
                try {
                    latch.await();
                    readerContext1.set(
                        searchService.createAndPutRelocatedPitContext(
                            id1,
                            indexService,
                            indexService.getShard(0),
                            searcherSupplier,
                            TimeValue.timeValueMinutes(5).millis(),
                            null,
                            SplitShardCountSummary.IRRELEVANT
                        )
                    );
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });
            Thread t2 = new Thread(() -> {
                SearcherSupplier searcherSupplier = shard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
                try {
                    latch.await();
                    readerContext2.set(
                        searchService.createAndPutRelocatedPitContext(
                            id2,
                            indexService,
                            indexService.getShard(0),
                            searcherSupplier,
                            TimeValue.timeValueMinutes(5).millis(),
                            null,
                            SplitShardCountSummary.IRRELEVANT
                        )
                    );
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });
            t1.start();
            t2.start();
            latch.countDown();
            t1.join();
            t2.join();

            assertEquals(1, searchService.getActiveContexts());
            assertNotNull(readerContext1.get());
            assertNotNull(readerContext2.get());
            assertEquals(readerContext1.get(), readerContext2.get());
            searchService.freeReaderContext(readerContext1.get().id());
            assertEquals(0, searchService.getActiveContexts());
        } catch (Exception exc) {
            Releasables.closeWhileHandlingException(readerContext1.get(), readerContext2.get());
            throw new RuntimeException(exc);
        }
    }

    public void testCreateAndPutRelocatedPitContextRejectsDifferentShard() {
        SearchService searchService = getInstanceFromNode(SearchService.class);
        IndexService indexA = createIndex("index-a");
        IndexService indexB = createIndex("index-b");
        IndexShard shardA = indexA.getShard(0);
        IndexShard shardB = indexB.getShard(0);
        ShardSearchContextId id = new ShardSearchContextId("otherSessionId", randomNonNegativeLong(), null);

        Engine.SearcherSupplier searcherA = shardA.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
        ReaderContext relocated = searchService.createAndPutRelocatedPitContext(
            id,
            indexA,
            shardA,
            searcherA,
            TimeValue.timeValueMinutes(5).millis(),
            null,
            SplitShardCountSummary.IRRELEVANT
        );
        Engine.SearcherSupplier searcherB = shardB.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
        try {
            try (var mockLog = MockLog.capture(SearchService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "rejected relocated search context id that does not match the expected shard",
                        SearchService.class.getCanonicalName(),
                        Level.INFO,
                        "Rejecting search context id "
                            + id
                            + " because it does not match expected shard "
                            + shardB.shardId()
                            + "; reader context is on shard "
                            + shardA.shardId()
                    )
                );
                IllegalArgumentException mismatch = expectThrows(
                    IllegalArgumentException.class,
                    () -> searchService.createAndPutRelocatedPitContext(
                        id,
                        indexB,
                        shardB,
                        searcherB,
                        TimeValue.timeValueMinutes(5).millis(),
                        null,
                        SplitShardCountSummary.IRRELEVANT
                    )
                );
                assertThat(mismatch.getMessage(), equalTo("search context id is not valid"));
                mockLog.assertAllExpectationsMatched();
            }
            assertEquals(1, searchService.getActiveContexts());
            assertEquals(1, searchService.getRelocationMapSize());
            assertThat(relocated.indexShard().shardId(), equalTo(shardA.shardId()));
        } finally {
            searchService.freeReaderContext(relocated.id());
        }
    }

    /// Reproduces a reader context leak when a PIT relocates back to the node that opened it (A -> B -> A).
    ///
    /// The PIT is opened on this node, so its context id carries this node's session id. When the shard relocates away, the
    /// context is reaped here. When the shard relocates back, the handoff re-creates the context with
    /// [SearchService#createAndPutRelocatedPitContext] using the original id. That stores the context under a fresh local
    /// key plus a relocation mapping, but lookups and removals of an id with the local session id ignore the relocation mapping.
    /// The context can then never be freed (not by an explicit close, the reaper, or index removal), and it keeps a store
    /// reference, so the shard lock is never released.
    public void testRelocatedPitContextBackToOriginNodeCanBeFreed() {
        final var searchService = getInstanceFromNode(SearchService.class);
        final var indexService = createIndex("index", Settings.builder().put("index.refresh_interval", -1).build());
        final var shard = indexService.getShard(0);

        // The PIT is opened on this node, its id has this node's session id.
        final var contextId = openReaderContext(searchService, shard.shardId());
        assertEquals(1, searchService.getActivePITContexts());

        // The shard relocates away, the source context is marked relocating and the reaper frees it.
        assertTrue(searchService.freeReaderContext(contextId));
        assertEquals(0, searchService.getActiveContexts());
        final int storeRefsWithoutPit = shard.store().refCount();

        // The shard relocates back, the PIT handoff re-creates the context with the original id.
        final var relocated = searchService.createAndPutRelocatedPitContext(
            contextId,
            indexService,
            shard,
            shard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT),
            TimeValue.timeValueMinutes(1).millis(),
            null,
            SplitShardCountSummary.IRRELEVANT
        );
        try {
            assertEquals(contextId, relocated.id());
            assertEquals(1, searchService.getActivePITContexts());
            assertThat("the relocated context holds a store reference", shard.store().refCount(), greaterThan(storeRefsWithoutPit));

            // Closing the PIT, the reaper, and index removal all free the context by its id.
            assertTrue("freeing the PIT id should free the relocated context", searchService.freeReaderContext(contextId));
            assertEquals(0, searchService.getActiveContexts());
            assertEquals(storeRefsWithoutPit, shard.store().refCount());
        } finally {
            // Release the leaked store reference, otherwise the test cluster can't close the shard.
            relocated.close();
        }
    }

    public void testMinimalSearchSourceInShardRequests() {
        createIndex("test");
        int numDocs = between(0, 10);
        for (int i = 0; i < numDocs; i++) {
            prepareIndex("test").setSource("id", Integer.toString(i)).get();
        }
        indicesAdmin().prepareRefresh("test").get();

        BytesReference pitId = client().execute(
            TransportOpenPointInTimeAction.TYPE,
            new OpenPointInTimeRequest("test").keepAlive(TimeValue.timeValueMinutes(10))
        ).actionGet().getPointInTimeId();
        final MockSearchService searchService = (MockSearchService) getInstanceFromNode(SearchService.class);
        final List<ShardSearchRequest> shardRequests = new CopyOnWriteArrayList<>();
        searchService.setOnCreateSearchContext(ctx -> shardRequests.add(ctx.request()));
        try {
            assertHitCount(
                client().prepareSearch()
                    .setSource(
                        new SearchSourceBuilder().size(between(numDocs, numDocs * 2)).pointInTimeBuilder(new PointInTimeBuilder(pitId))
                    ),
                numDocs
            );
        } finally {
            client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pitId)).actionGet();
        }
        assertThat(shardRequests, not(emptyList()));
        for (ShardSearchRequest shardRequest : shardRequests) {
            assertNotNull(shardRequest.source());
            assertNotNull(shardRequest.source().pointInTimeBuilder());
            assertThat(shardRequest.source().pointInTimeBuilder().getEncodedId(), equalTo(BytesArray.EMPTY));
        }
    }

    public void testDfsQueryPhaseRewrite() {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        searchRequest.source(SearchSourceBuilder.searchSource().query(new TestRewriteCounterQueryBuilder()));
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        final Engine.SearcherSupplier reader = indexShard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT);
        ReaderContext context = service.createAndPutReaderContext(
            request,
            indexService,
            indexShard,
            reader,
            SearchService.KEEPALIVE_INTERVAL_SETTING.get(Settings.EMPTY).millis(),
            null
        );
        PlainActionFuture<QuerySearchResult> plainActionFuture = new PlainActionFuture<>();
        service.executeQueryPhase(
            new QuerySearchRequest(null, context.id(), request, new AggregatedDfs(Map.of(), Map.of(), 10)),
            new SearchShardTask(42L, "", "", "", null, emptyMap()),
            plainActionFuture,
            TransportVersion.current()
        );

        plainActionFuture.actionGet();
        assertThat(((TestRewriteCounterQueryBuilder) request.source().query()).asyncRewriteCount, equalTo(1));
        final ShardSearchContextId contextId = context.id();
        assertTrue(service.freeReaderContext(contextId));
    }

    public void testEnableSearchWorkerThreads() throws IOException {
        IndexService indexService = createIndex("index", Settings.EMPTY);
        IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(randomBoolean()),
            indexShard.shardId(),
            0,
            indexService.numberOfShards(),
            AliasFilter.EMPTY,
            1f,
            System.currentTimeMillis(),
            null
        );
        try (ReaderContext readerContext = createReaderContext(indexService, indexShard)) {
            SearchService service = getInstanceFromNode(SearchService.class);
            SearchShardTask task = new SearchShardTask(0, "type", "action", "description", null, emptyMap());

            try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.DFS, randomBoolean())) {
                assertTrue(searchContext.searcher().hasExecutor());
            }

            try {
                ClusterUpdateSettingsResponse response = client().admin()
                    .cluster()
                    .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .setPersistentSettings(Settings.builder().put(SEARCH_WORKER_THREADS_ENABLED.getKey(), false).build())
                    .get();
                assertTrue(response.isAcknowledged());
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.DFS, randomBoolean())) {
                    assertFalse(searchContext.searcher().hasExecutor());
                }
            } finally {
                // reset original default setting
                client().admin()
                    .cluster()
                    .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .setPersistentSettings(Settings.builder().putNull(SEARCH_WORKER_THREADS_ENABLED.getKey()).build())
                    .get();
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.DFS, randomBoolean())) {
                    assertTrue(searchContext.searcher().hasExecutor());
                }
            }
        }
    }

    /**
     * Verify that {@link IndicesService#canCache} reflects dynamic updates to the index search request cache setting
     */
    public void testCanCacheReflectsDynamicIndexRequestCacheSetting() throws IOException {
        final String indexName = "req-cache-dynamic";
        IndexService indexService = createIndex(
            indexName,
            Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), true).build()
        );
        IndexShard indexShard = indexService.getShard(0);

        SearchRequest nonZeroSizeSearch = new SearchRequest().allowPartialSearchResults(randomBoolean())
            .source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()).size(DEFAULT_SIZE));
        assertNull(nonZeroSizeSearch.requestCache());
        ShardSearchRequest nonZeroShardRequest = new ShardSearchRequest(
            OriginalIndices.NONE,
            nonZeroSizeSearch,
            indexShard.shardId(),
            0,
            indexService.numberOfShards(),
            AliasFilter.EMPTY,
            1f,
            System.currentTimeMillis(),
            null
        );
        assertNull(nonZeroShardRequest.requestCache());

        SearchService searchService = getInstanceFromNode(SearchService.class);
        SearchShardTask task = new SearchShardTask(0, "type", "action", "description", null, emptyMap());

        try (ReaderContext readerContext = createReaderContext(indexService, indexShard)) {
            // With request.requestCache() == null and context.size() != 0, canCache is false whether the index setting is on or
            // off; still verify the live IndexSettings flag tracks dynamic updates (the value canCache reads).
            try (SearchContext ctx = searchService.createContext(readerContext, nonZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), not(equalTo(0)));
                assertTrue(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertFalse(IndicesService.canCache(nonZeroShardRequest, ctx));
            }

            assertAcked(
                indicesAdmin().prepareUpdateSettings(indexName)
                    .setSettings(Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), false).build())
                    .get()
            );
            try (SearchContext ctx = searchService.createContext(readerContext, nonZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), not(equalTo(0)));
                assertFalse(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertFalse(IndicesService.canCache(nonZeroShardRequest, ctx));
            }

            assertAcked(
                indicesAdmin().prepareUpdateSettings(indexName)
                    .setSettings(Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), true).build())
                    .get()
            );
            try (SearchContext ctx = searchService.createContext(readerContext, nonZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), not(equalTo(0)));
                assertTrue(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertFalse(IndicesService.canCache(nonZeroShardRequest, ctx));
            }

            SearchRequest sizeZeroSearch = new SearchRequest().allowPartialSearchResults(randomBoolean())
                .source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()).size(0));
            assertNull(sizeZeroSearch.requestCache());
            ShardSearchRequest sizeZeroShardRequest = new ShardSearchRequest(
                OriginalIndices.NONE,
                sizeZeroSearch,
                indexShard.shardId(),
                0,
                indexService.numberOfShards(),
                AliasFilter.EMPTY,
                1f,
                System.currentTimeMillis(),
                null
            );

            try (SearchContext ctx = searchService.createContext(readerContext, sizeZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), equalTo(0));
                assertTrue(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertTrue(IndicesService.canCache(sizeZeroShardRequest, ctx));
            }

            assertAcked(
                indicesAdmin().prepareUpdateSettings(indexName)
                    .setSettings(Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), false).build())
                    .get()
            );
            try (SearchContext ctx = searchService.createContext(readerContext, sizeZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), equalTo(0));
                assertFalse(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertFalse(IndicesService.canCache(sizeZeroShardRequest, ctx));
            }

            assertAcked(
                indicesAdmin().prepareUpdateSettings(indexName)
                    .setSettings(Settings.builder().put(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING.getKey(), true).build())
                    .get()
            );
            try (SearchContext ctx = searchService.createContext(readerContext, sizeZeroShardRequest, task, ResultsType.QUERY, false)) {
                assertThat(ctx.size(), equalTo(0));
                assertTrue(ctx.indexShard().indexSettings().isRequestCacheEnabled());
                assertTrue(IndicesService.canCache(sizeZeroShardRequest, ctx));
            }
        }
    }

    /**
     * Parallel segment searches are charged to the phase that created the context.
     */
    public void testSlicesAreChargedToThePhaseOfTheirContext() throws Exception {
        IndexService indexService = createIndex("index", Settings.EMPTY);
        Executor executor = indexService.getThreadPool().executor(ThreadPool.Names.SEARCH);
        for (int i = 0; i < 30; i++) {
            prepareIndex("index").setId(String.valueOf(i)).setSource("field", "value").get();
            if (i % 5 == 0) {
                indicesAdmin().prepareRefresh("index").get();
            }
        }
        final IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(randomBoolean()),
            indexShard.shardId(),
            0,
            indexService.numberOfShards(),
            AliasFilter.EMPTY,
            1f,
            System.currentTimeMillis(),
            null
        );
        SearchService service = getInstanceFromNode(SearchService.class);
        QueryLoad phaseLoad = new QueryLoad();
        TaskLoadAttribution.Target phaseTarget = phaseLoad.charging(indexShard.shardSearchStats().searchLoadTarget());
        long chargedBefore = indexShard.shardSearchStats().totalSearchLoadNanos();
        try (ReaderContext readerContext = createReaderContext(indexService, indexShard)) {
            SearchShardTask task = new SearchShardTask(0, "type", "action", "description", null, emptyMap());
            PlainActionFuture<SearchContext> created = new PlainActionFuture<>();
            executor.execute(ActionRunnable.supply(created, () -> {
                TaskLoadAttribution.attribute(phaseTarget);
                return service.createContext(readerContext, request, task, ResultsType.QUERY, true);
            }));
            try (SearchContext searchContext = created.get()) {
                ContextIndexSearcher searcher = searchContext.searcher();
                assertTrue(searcher.hasExecutor());
                assertThat(searcher.getSlices().length, greaterThan(1));
                searcher.search(
                    new NonCountingTermQuery(new Term("field", "value")),
                    new TotalHitCountCollectorManager(searcher.getSlices())
                );
            }
        }
        assertBusy(() -> {
            long charged = indexShard.shardSearchStats().totalSearchLoadNanos() - chargedBefore;
            assertThat(charged, greaterThan(0L));
            assertThat(phaseLoad.snapshot().loadNanos(), equalTo(charged));
        });
    }

    /**
     * Parallel segment searches of a context with no phase, as ES|QL opens, are charged to the load of the task that starts them.
     */
    public void testSlicesAreChargedToTheTaskThatStartsThem() throws Exception {
        IndexService indexService = createIndex("index", Settings.EMPTY);
        Executor executor = indexService.getThreadPool().executor(ThreadPool.Names.SEARCH);
        for (int i = 0; i < 30; i++) {
            prepareIndex("index").setId(String.valueOf(i)).setSource("field", "value").get();
            if (i % 5 == 0) {
                indicesAdmin().prepareRefresh("index").get();
            }
        }
        indicesAdmin().prepareRefresh("index").get();
        final IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(indexShard.shardId(), System.currentTimeMillis(), AliasFilter.EMPTY);
        SearchService service = getInstanceFromNode(SearchService.class);
        QueryLoad taskLoad = new QueryLoad();
        AtomicLong taskNanos = new AtomicLong();
        TaskLoadAttribution.Target taskTarget = taskLoad.charging((nanos, cpuNanos, finishNanos) -> taskNanos.addAndGet(nanos));
        long chargedBefore = indexShard.shardSearchStats().totalSearchLoadNanos();
        try (SearchContext searchContext = service.createSearchContext(request, SearchService.NO_TIMEOUT)) {
            assertNull(searchContext.searchLoad());
            ContextIndexSearcher searcher = searchContext.searcher();
            assertTrue(searcher.hasExecutor());
            assertThat(searcher.getSlices().length, greaterThan(1));
            PlainActionFuture<Integer> searched = new PlainActionFuture<>();
            executor.execute(ActionRunnable.supply(searched, () -> {
                TaskLoadAttribution.attribute(taskTarget);
                return searcher.search(
                    new NonCountingTermQuery(new Term("field", "value")),
                    new TotalHitCountCollectorManager(searcher.getSlices())
                );
            }));
            assertThat(searched.get(), equalTo(30));
        }
        assertBusy(() -> {
            long shardNanos = indexShard.shardSearchStats().totalSearchLoadNanos() - chargedBefore;
            assertThat(shardNanos, greaterThan(0L));
            assertThat(taskNanos.get(), greaterThan(0L));
            assertThat(taskLoad.snapshot().loadNanos(), equalTo(taskNanos.get() + shardNanos));
        });
    }

    /**
     * Verify that a single slice is created for requests that don't support parallel collection, while an executor is still
     * provided to the searcher to parallelize other operations. Also ensure multiple slices are created for requests that do support
     * parallel collection.
     */
    public void testSlicingBehaviourForParallelCollection() throws Exception {
        IndexService indexService = createIndex("index", Settings.EMPTY);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) indexService.getThreadPool().executor(ThreadPool.Names.SEARCH);

        // We configure the executor pool size explicitly in nodeSettings to be independent of CPU cores
        assert String.valueOf(SEARCH_POOL_SIZE).equals(node().settings().get("thread_pool.search.size"))
            : "Unexpected thread_pool.search.size";

        // Between 4 and 6 segments of 5 docs each.
        int numDocs = randomIntBetween(20, 30);
        for (int i = 0; i < numDocs; i++) {
            prepareIndex("index").setId(String.valueOf(i)).setSource("field", "value").get();
            if (i % 5 == 0) {
                indicesAdmin().prepareRefresh("index").get();
            }
        }
        final IndexShard indexShard = indexService.getShard(0);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(randomBoolean()),
            indexShard.shardId(),
            0,
            indexService.numberOfShards(),
            AliasFilter.EMPTY,
            1f,
            System.currentTimeMillis(),
            null
        );
        SearchService service = getInstanceFromNode(SearchService.class);
        NonCountingTermQuery termQuery = new NonCountingTermQuery(new Term("field", "value"));
        assertEquals(0, executor.getCompletedTaskCount());
        try (ReaderContext readerContext = createReaderContext(indexService, indexShard)) {
            SearchShardTask task = new SearchShardTask(0, "type", "action", "description", null, emptyMap());
            {
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.DFS, true)) {
                    ContextIndexSearcher searcher = searchContext.searcher();
                    assertTrue(searcher.hasExecutor());

                    final int maxPoolSize = executor.getMaximumPoolSize();
                    assertEquals(
                        "Sanity check to ensure this isn't the default of 1 when pool size is unset",
                        SEARCH_POOL_SIZE,
                        maxPoolSize
                    );

                    final int expectedSlices = ContextIndexSearcher.computeSlices(
                        searcher.getIndexReader().leaves(),
                        maxPoolSize,
                        1
                    ).length;
                    assertNotEquals("Sanity check to ensure this isn't the default of 1 when pool size is unset", 1, expectedSlices);

                    final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                    searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                    assertBusy(
                        () -> assertEquals(
                            "DFS supports parallel collection, so the number of slices should be > 1.",
                            expectedSlices - 1, // one slice executes on the calling thread
                            executor.getCompletedTaskCount() - priorExecutorTaskCount
                        )
                    );
                }
            }
            {
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.QUERY, true)) {
                    ContextIndexSearcher searcher = searchContext.searcher();
                    assertTrue(searcher.hasExecutor());

                    final int maxPoolSize = executor.getMaximumPoolSize();
                    assertEquals(
                        "Sanity check to ensure this isn't the default of 1 when pool size is unset",
                        SEARCH_POOL_SIZE,
                        maxPoolSize
                    );

                    final int expectedSlices = ContextIndexSearcher.computeSlices(
                        searcher.getIndexReader().leaves(),
                        maxPoolSize,
                        1
                    ).length;
                    assertNotEquals("Sanity check to ensure this isn't the default of 1 when pool size is unset", 1, expectedSlices);

                    final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                    searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                    assertBusy(
                        () -> assertEquals(
                            "QUERY supports parallel collection when enabled, so the number of slices should be > 1.",
                            expectedSlices - 1, // one slice executes on the calling thread
                            executor.getCompletedTaskCount() - priorExecutorTaskCount
                        )
                    );
                }
            }
            {
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.FETCH, true)) {
                    ContextIndexSearcher searcher = searchContext.searcher();
                    assertFalse(searcher.hasExecutor());
                    final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                    searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                    assertBusy(
                        () -> assertEquals(
                            "The number of slices should be 1 as FETCH does not support parallel collection and thus runs on the calling"
                                + " thread.",
                            0,
                            executor.getCompletedTaskCount() - priorExecutorTaskCount
                        )
                    );
                }
            }
            {
                try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.NONE, true)) {
                    ContextIndexSearcher searcher = searchContext.searcher();
                    assertFalse(searcher.hasExecutor());
                    final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                    searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                    assertBusy(
                        () -> assertEquals(
                            "The number of slices should be 1 as NONE does not support parallel collection.",
                            0, // zero since one slice executes on the calling thread
                            executor.getCompletedTaskCount() - priorExecutorTaskCount
                        )
                    );
                }
            }

            try {
                ClusterUpdateSettingsResponse response = client().admin()
                    .cluster()
                    .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .setPersistentSettings(Settings.builder().put(QUERY_PHASE_PARALLEL_COLLECTION_ENABLED.getKey(), false).build())
                    .get();
                assertTrue(response.isAcknowledged());
                {
                    try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.QUERY, true)) {
                        ContextIndexSearcher searcher = searchContext.searcher();
                        assertFalse(searcher.hasExecutor());
                        final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                        searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                        assertBusy(
                            () -> assertEquals(
                                "The number of slices should be 1 when QUERY parallel collection is disabled.",
                                0, // zero since one slice executes on the calling thread
                                executor.getCompletedTaskCount() - priorExecutorTaskCount
                            )
                        );
                    }
                }
            } finally {
                // Reset to the original default setting and check to ensure it takes effect.
                client().admin()
                    .cluster()
                    .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .setPersistentSettings(Settings.builder().putNull(QUERY_PHASE_PARALLEL_COLLECTION_ENABLED.getKey()).build())
                    .get();
                {
                    try (SearchContext searchContext = service.createContext(readerContext, request, task, ResultsType.QUERY, true)) {
                        ContextIndexSearcher searcher = searchContext.searcher();
                        assertTrue(searcher.hasExecutor());

                        final int maxPoolSize = executor.getMaximumPoolSize();
                        assertEquals(
                            "Sanity check to ensure this isn't the default of 1 when pool size is unset",
                            SEARCH_POOL_SIZE,
                            maxPoolSize
                        );

                        final int expectedSlices = ContextIndexSearcher.computeSlices(
                            searcher.getIndexReader().leaves(),
                            maxPoolSize,
                            1
                        ).length;
                        assertNotEquals("Sanity check to ensure this isn't the default of 1 when pool size is unset", 1, expectedSlices);

                        final long priorExecutorTaskCount = executor.getCompletedTaskCount();
                        searcher.search(termQuery, new TotalHitCountCollectorManager(searcher.getSlices()));
                        assertBusy(
                            () -> assertEquals(
                                "QUERY supports parallel collection when enabled, so the number of slices should be > 1.",
                                expectedSlices - 1, // one slice executes on the calling thread
                                executor.getCompletedTaskCount() - priorExecutorTaskCount
                            )
                        );
                    }
                }
            }
        }
    }

    public void testSeqNoAndPrimaryTermReturnsSentinelsWhenSequenceNumbersDisabled() {
        final Settings settings = Settings.builder()
            .put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), true)
            .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), "doc_values_only")
            .build();
        createIndex("test-no-seqno", settings);
        prepareIndex("test-no-seqno").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        assertNoFailuresAndResponse(client().prepareSearch("test-no-seqno").seqNoAndPrimaryTerm(true), response -> {
            assertHitCount(response, 1);
            assertEquals(SequenceNumbers.UNASSIGNED_SEQ_NO, response.getHits().getAt(0).getSeqNo());
            assertEquals(SequenceNumbers.UNASSIGNED_PRIMARY_TERM, response.getHits().getAt(0).getPrimaryTerm());
        });
    }

    public void testCancelledTaskFailsFastWithCaching() throws Exception {
        createIndex("index");
        prepareIndex("index").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();

        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex("index"));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest("index").allowPartialSearchResults(true);
        searchRequest.source(new SearchSourceBuilder().query(new MatchAllQueryBuilder()));
        searchRequest.requestCache(true);

        long nowInMillis = System.currentTimeMillis();
        OriginalIndices originalIndices = new OriginalIndices(new String[] { "index" }, IndicesOptions.strictExpandOpenAndForbidClosed());
        ShardSearchRequest request = new ShardSearchRequest(
            originalIndices,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            nowInMillis,
            null
        );

        // Create a task and cancel it before execution
        SearchShardTask task = new SearchShardTask(1L, "", "", "", null, emptyMap());
        TaskCancelHelper.cancel(task, "pre-cancelled for test");

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> caughtException = new AtomicReference<>();
        AtomicBoolean succeeded = new AtomicBoolean(false);

        service.executeQueryPhase(request, task, new ActionListener<>() {
            @Override
            public void onResponse(SearchPhaseResult result) {
                try {
                    service.freeReaderContext(result.getContextId());
                    succeeded.set(true);
                } finally {
                    latch.countDown();
                }
            }

            @Override
            public void onFailure(Exception e) {
                caughtException.set(e);
                latch.countDown();
            }
        });

        assertTrue("Should complete", latch.await(10, TimeUnit.SECONDS));
        assertFalse("Should not succeed", succeeded.get());
        assertNotNull("Should have exception", caughtException.get());
        assertThat(caughtException.get(), instanceOf(TaskCancelledException.class));
        assertThat(caughtException.get().getMessage(), containsString("pre-cancelled for test"));
    }

    /**
     * Tests that {@code SearchService#parseSource} correctly resolves embeddings fields into a
     * {@link FetchFieldsContext}, silently skips unmapped fields, and rejects fields that cannot produce
     * embeddings of the requested type.
     */
    public void testFetchEmbeddingsFields() throws IOException {
        createEmbeddingsTestIndex("emb_test");

        // No embeddings fields set — fetchFieldsContext should remain null.
        assertThat(resolveFetchFields("emb_test", source -> {}), nullValue());

        // dense_vector with no vector type → resolved to FieldAndFormat(dense, null).
        assertThat(resolveFetchFields("emb_test", s -> s.fetchEmbeddingsField("dense", null)), contains(new FieldAndFormat("dense", null)));

        // dense_vector with explicit DENSE_VECTOR type → same result.
        assertThat(
            resolveFetchFields("emb_test", s -> s.fetchEmbeddingsField("dense", VectorType.DENSE_VECTOR)),
            contains(new FieldAndFormat("dense", null))
        );

        // sparse_vector with explicit SPARSE_VECTOR type → resolved.
        assertThat(
            resolveFetchFields("emb_test", s -> s.fetchEmbeddingsField("sparse", VectorType.SPARSE_VECTOR)),
            contains(new FieldAndFormat("sparse", null))
        );

        // dense_vector field requested as SPARSE_VECTOR → type mismatch, rejected.
        assertEmbeddingsFieldRejected(
            "emb_test",
            s -> s.fetchEmbeddingsField("dense", VectorType.SPARSE_VECTOR),
            "Field [dense] of type [dense_vector] does not support [sparse_vector] embeddings"
        );

        // keyword field produces no embeddings → rejected.
        assertEmbeddingsFieldRejected(
            "emb_test",
            s -> s.fetchEmbeddingsField("keyword", null),
            "Field [keyword] of type [keyword] does not support embeddings"
        );

        // Unmapped field → skipped, no context.
        assertThat(resolveFetchFields("emb_test", s -> s.fetchEmbeddingsField("unmapped", null)), nullValue());

        // Mix: unmapped skipped, dense resolved → only dense in result.
        assertThat(
            resolveFetchFields(
                "emb_test",
                s -> s.fetchEmbeddingsField("unmapped", null).fetchEmbeddingsField("dense", VectorType.DENSE_VECTOR)
            ),
            contains(new FieldAndFormat("dense", null))
        );
    }

    /**
     * Tests that when both an explicit {@code fields} request and embeddings fields are present,
     * {@code SearchService#parseSource} prepends the resolved embeddings fields before the user-supplied
     * fields, and leaves the pre-existing context unchanged when all embeddings fields are skipped (e.g.
     * because the field is unmapped).
     */
    public void testFetchEmbeddingsFieldsWithFetchFields() throws IOException {
        createEmbeddingsTestIndex("emb_test");

        // embeddings field resolved → placed before user fields in the merged list.
        assertThat(
            resolveFetchFields("emb_test", s -> s.fetchField("keyword").fetchEmbeddingsField("dense", VectorType.DENSE_VECTOR)),
            contains(new FieldAndFormat("dense", null), new FieldAndFormat("keyword", null))
        );

        // embeddings field skipped (unmapped) → pre-existing fetchFieldsContext is left intact.
        assertThat(
            resolveFetchFields("emb_test", s -> s.fetchField("keyword").fetchEmbeddingsField("unmapped", null)),
            contains(new FieldAndFormat("keyword", null))
        );
    }

    private static ReaderContext createReaderContext(IndexService indexService, IndexShard indexShard) {
        return new ReaderContext(
            new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong()),
            indexService,
            indexShard,
            indexShard.acquireExternalSearcherSupplier(SplitShardCountSummary.IRRELEVANT),
            randomNonNegativeLong(),
            false,
            0L
        );
    }

    private void createEmbeddingsTestIndex(String indexName) throws IOException {
        XContentBuilder mapping = JsonXContent.contentBuilder()
            .startObject()
            .startObject("properties")
            .startObject("dense")
            .field("type", "dense_vector")
            .field("dims", 3)
            .field("index", true)
            .field("similarity", "cosine")
            .endObject()
            .startObject("sparse")
            .field("type", "sparse_vector")
            .endObject()
            .startObject("keyword")
            .field("type", "keyword")
            .endObject()
            .endObject()
            .endObject();
        createIndex(indexName, Settings.EMPTY);
        client().admin().indices().preparePutMapping(indexName).setSource(mapping).get();
    }

    /**
     * Creates a search context for {@code indexName} with a source configured by {@code sourceConsumer},
     * and returns the fields that {@code SearchService#parseSource} placed in the
     * {@link FetchFieldsContext}, or {@code null} when no fetch-fields context was set.
     */
    private List<FieldAndFormat> resolveFetchFields(String indexName, Consumer<SearchSourceBuilder> sourceConsumer) throws IOException {
        final SearchService service = getInstanceFromNode(SearchService.class);
        final IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        final IndexService indexService = indicesService.indexServiceSafe(resolveIndex(indexName));
        final IndexShard indexShard = indexService.getShard(0);

        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        SearchSourceBuilder source = new SearchSourceBuilder();
        searchRequest.source(source);
        sourceConsumer.accept(source);
        ShardSearchRequest request = new ShardSearchRequest(
            OriginalIndices.NONE,
            searchRequest,
            indexShard.shardId(),
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            -1,
            null
        );
        try (
            ReaderContext reader = createReaderContext(indexService, indexShard);
            SearchContext context = service.createContext(reader, request, mock(SearchShardTask.class), ResultsType.NONE, randomBoolean())
        ) {
            FetchFieldsContext fetchFieldsContext = context.fetchFieldsContext();
            return fetchFieldsContext == null ? null : fetchFieldsContext.fields();
        }
    }

    /**
     * Asserts that {@code SearchService#parseSource} rejects the embeddings fields configured by
     * {@code sourceConsumer} with {@code expectedMessage}.
     */
    private void assertEmbeddingsFieldRejected(String indexName, Consumer<SearchSourceBuilder> sourceConsumer, String expectedMessage) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> resolveFetchFields(indexName, sourceConsumer));
        assertThat(e.getMessage(), equalTo(expectedMessage));
    }

    private List<String> parseFeatureData(SearchHit hit, String fieldName) {
        Object fieldValue = hit.getFields().get(fieldName).getValue();
        @SuppressWarnings("unchecked")
        List<String> fieldValues = fieldValue instanceof List ? (List<String>) fieldValue : List.of(String.valueOf(fieldValue));
        return fieldValues;
    }

    private static class TestRewriteCounterQueryBuilder extends LeafQueryBuilder<TestRewriteCounterQueryBuilder> {

        final int asyncRewriteCount;
        final Supplier<Boolean> fetched;

        TestRewriteCounterQueryBuilder() {
            asyncRewriteCount = 0;
            fetched = null;
        }

        private TestRewriteCounterQueryBuilder(int asyncRewriteCount, Supplier<Boolean> fetched) {
            this.asyncRewriteCount = asyncRewriteCount;
            this.fetched = fetched;
        }

        @Override
        public String getWriteableName() {
            return "test_query";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.zero();
        }

        @Override
        protected void doWriteTo(StreamOutput out) throws IOException {}

        @Override
        protected void doXContent(XContentBuilder builder, Params params) throws IOException {}

        @Override
        protected Query doToQuery(SearchExecutionContext context) throws IOException {
            return Queries.ALL_DOCS_INSTANCE;
        }

        @Override
        protected boolean doEquals(TestRewriteCounterQueryBuilder other) {
            return true;
        }

        @Override
        protected int doHashCode() {
            return 42;
        }

        @Override
        protected QueryBuilder doRewrite(QueryRewriteContext queryRewriteContext) throws IOException {
            if (asyncRewriteCount > 0) {
                return this;
            }
            if (fetched != null) {
                if (fetched.get() == null) {
                    return this;
                }
                assert fetched.get();
                return new TestRewriteCounterQueryBuilder(1, null);
            }
            if (queryRewriteContext.convertToDataRewriteContext() != null) {
                SetOnce<Boolean> awaitingFetch = new SetOnce<>();
                queryRewriteContext.registerAsyncAction((c, l) -> {
                    awaitingFetch.set(true);
                    l.onResponse(null);
                });
                return new TestRewriteCounterQueryBuilder(0, awaitingFetch::get);
            }
            return this;
        }
    }
}
