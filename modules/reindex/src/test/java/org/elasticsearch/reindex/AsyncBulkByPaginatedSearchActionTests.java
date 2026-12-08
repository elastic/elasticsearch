/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.DocWriteResponse.Result;
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkItemResponse.Failure;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.ClearScrollResponse;
import org.elasticsearch.action.search.ReduceSearchPhaseException;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.BackoffPolicy;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.reindex.AbstractBulkByPaginatedSearchRequest;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchTask;
import org.elasticsearch.index.reindex.PaginatedSearchFailure;
import org.elasticsearch.index.reindex.ResumeInfo;
import org.elasticsearch.index.reindex.WorkerBulkByPaginatedSearchTaskState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.reindex.PaginatedHitSource.Hit;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.slice.SliceBuilder;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptySet;
import static java.util.Collections.newSetFromMap;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static java.util.Collections.synchronizedSet;
import static org.apache.lucene.tests.util.TestUtil.randomSimpleString;
import static org.elasticsearch.common.BackoffPolicy.constantBackoff;
import static org.elasticsearch.core.TimeValue.timeValueMillis;
import static org.elasticsearch.core.TimeValue.timeValueSeconds;
import static org.elasticsearch.reindex.AbstractAsyncBulkByPaginatedSearchAction.computeRelocationCooldownNanos;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AsyncBulkByPaginatedSearchActionTests extends ESTestCase {
    private MyMockClient client;
    private DummyAbstractBulkByPaginatedSearchRequest testRequest;
    private PlainActionFuture<BulkByPaginatedSearchResponse> listener;
    private ReindexSettings reindexSettings;
    private String scrollId;
    private ThreadPool threadPool;
    private ThreadPool clientThreadPool;
    private TaskManager taskManager;
    private BulkByPaginatedSearchTask testTask;
    private WorkerBulkByPaginatedSearchTaskState worker;
    private Map<String, String> expectedHeaders = new HashMap<>();
    private DiscoveryNode localNode;
    private TaskId taskId;

    @Before
    public void setupForTest() {
        // Fill the context with something random so we can make sure we inherited it appropriately.
        expectedHeaders.clear();
        expectedHeaders.put(randomSimpleString(random()), randomSimpleString(random()));

        threadPool = new TestThreadPool(getTestName());
        setupClient(threadPool);
        testRequest = new DummyAbstractBulkByPaginatedSearchRequest(new SearchRequest());
        testRequest.setEligibleForRelocationOnShutdown(true); // for relocation tests
        listener = new PlainActionFuture<>();
        reindexSettings = new ReindexSettings();
        scrollId = null;
        taskManager = new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet());
        testTask = (BulkByPaginatedSearchTask) taskManager.register("don'tcare", "hereeither", testRequest);
        testTask.setWorker(testRequest.getRequestsPerSecond(), null);
        worker = testTask.getWorkerState();

        localNode = DiscoveryNodeUtils.builder("thenode").roles(emptySet()).build();
        taskId = new TaskId(localNode.getId(), testTask.getId());
    }

    /**
     * Sets the memory_accounting_threshold for actions created after this call, so that tests can use small documents.
     */
    private void useMemoryAccountingThreshold(ByteSizeValue threshold) {
        reindexSettings = new ReindexSettings(
            new ClusterSettings(
                Settings.builder().put(ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.getKey(), threshold).build(),
                Set.of(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING, ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING)
            )
        );
    }

    private void setupClient(ThreadPool threadPool) {
        if (clientThreadPool != null) {
            terminate(clientThreadPool);
        }
        clientThreadPool = threadPool;
        client = new MyMockClient(new NoOpClient(threadPool));
        client.threadPool().getThreadContext().putHeader(expectedHeaders);
    }

    @After
    public void tearDownAndVerifyCommonStuff() throws Exception {
        terminate(clientThreadPool);
        clientThreadPool = null;
        terminate(threadPool);
    }

    /**
     * Generates a random scrollId and registers it so that when the test
     * finishes we check that it was cleared. Subsequent calls reregister a new
     * random scroll id so it is checked instead.
     */
    private String scrollId() {
        scrollId = randomSimpleString(random(), 1, 10); // Empty strings get special behavior we don't want
        return scrollId;
    }

    private static final BytesArray TEST_PIT_ID = new BytesArray("test-pit-id".getBytes(StandardCharsets.UTF_8));

    /** No-op batch release for tests that call {@link AbstractAsyncBulkByPaginatedSearchAction#sendBulkRequest} with no hit refs. */
    private static final Releasable NO_OP_RELEASE_BATCH_HITS = () -> {};

    /**
     * Randomly configures the search request for PIT or scroll. Returns true if PIT is used.
     * Logs a debug line stating whether point-in-time search is being used.
     */
    private boolean configurePitOrScroll() {
        boolean usePit = randomBoolean();
        configurePitOrScroll(usePit);
        return usePit;
    }

    /**
     * Configures the search request for PIT or scroll based on the given parameter.
     * Logs a debug line stating whether point-in-time search is being used.
     */
    private void configurePitOrScroll(boolean usePit) {
        logger.debug("Using point-in-time search: {}", usePit);
        if (usePit) {
            testRequest.getSearchRequest()
                .source(
                    new SearchSourceBuilder().pointInTimeBuilder(
                        new PointInTimeBuilder(TEST_PIT_ID).setKeepAlive(TimeValue.timeValueMinutes(5))
                    )
                );
        }
    }

    /**
     * Creates a paginated response for scroll or PIT based on usePit.
     * For scroll: scrollId is used, searchAfterValues and pitId are null.
     * For PIT: searchAfterValues and pitId are used, scrollId is null.
     */
    private PaginatedHitSource.Response createPaginatedResponse(
        boolean usePit,
        boolean timedOut,
        List<PaginatedSearchFailure> failures,
        long totalHits,
        List<? extends Hit> hits,
        String scrollIdOrNull,
        Object[] searchAfterValuesOrNull
    ) {
        if (usePit) {
            return new PaginatedHitSource.Response(timedOut, failures, totalHits, hits, null, searchAfterValuesOrNull, TEST_PIT_ID);
        } else {
            return new PaginatedHitSource.Response(timedOut, failures, totalHits, hits, scrollIdOrNull, null, null);
        }
    }

    /**
     * Simulates a paginated response by setting scroll or search_after state and firing onPaginatedSearchResponse.
     */
    private void simulatePaginatedResponse(
        DummyAsyncBulkByPaginatedSearchAction action,
        long lastBatchTime,
        int lastBatchSize,
        PaginatedHitSource.Response response,
        boolean usePit
    ) {
        if (usePit) {
            action.setSearchAfterValues(new Object[] { "search_after_value" });
        } else {
            action.setScroll(scrollId());
        }
        action.onPaginatedSearchResponse(
            lastBatchTime,
            lastBatchSize,
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return response;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    fail();
                }
            })
        );
    }

    /**
     * Verifies that the initial search retries on thread pool rejection and eventually succeeds within the
     * configured max retries.
     */
    public void testStartRetriesOnRejectionAndSucceeds() throws Exception {
        configurePitOrScroll();
        client.searchesToReject = randomIntBetween(0, testRequest.getMaxRetries() - 1);
        DummyAsyncBulkByPaginatedSearchAction action = new DummyActionWithoutBackoff();
        action.start();
        assertBusy(() -> assertEquals(client.searchesToReject + 1, client.searchAttempts.get()));
        if (listener.isDone()) {
            Object result = listener.get();
            fail("Expected listener not to be done but it was and had " + result);
        }
        assertBusy(() -> assertNotNull("There should be a search attempt pending that we didn't reject", client.lastSearch.get()));
        assertEquals(client.searchesToReject, testTask.getStatus().getSearchRetries());
    }

    /**
     * Verifies that the initial search fails after exceeding the max retries on thread pool rejection.
     */
    public void testStartRetriesOnRejectionButFailsOnTooManyRejections() throws Exception {
        configurePitOrScroll();
        client.searchesToReject = testRequest.getMaxRetries() + randomIntBetween(1, 100);
        DummyAsyncBulkByPaginatedSearchAction action = new DummyActionWithoutBackoff();
        action.start();
        assertBusy(() -> assertEquals(testRequest.getMaxRetries() + 1, client.searchAttempts.get()));
        ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
        assertThat(ExceptionsHelper.stackTrace(e), containsString(EsRejectedExecutionException.class.getSimpleName()));
        assertNull("There shouldn't be a search attempt pending that we didn't reject", client.lastSearch.get());
        assertEquals(testRequest.getMaxRetries(), testTask.getStatus().getSearchRetries());
    }

    /**
     * When using scroll search, verifies that the hit source retries on thread pool rejection and eventually succeeds
     * within the configured max retries.
     */
    public void testStartNextScrollRetriesOnRejectionAndSucceedsWithScrollSearch() throws Exception {
        configurePitOrScroll(false);
        client.scrollsToReject = randomIntBetween(0, testRequest.getMaxRetries() - 1);
        ClientScrollablePaginatedHitSource paginatedHitSource = new ClientScrollablePaginatedHitSource(
            logger,
            buildTestBackoffPolicy(),
            threadPool,
            testTask.getWorkerState()::countSearchRetry,
            r -> fail(),
            ExceptionsHelper::reThrowIfNotNull,
            new ParentTaskAssigningClient(client, localNode, testTask),
            testRequest.getSearchRequest(),
            new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
            new NoopCircuitBreaker("test"),
            "test_search_hits",
            () -> 0L
        );
        paginatedHitSource.setScrollId(scrollId());
        paginatedHitSource.requestNextBatch(TimeValue.timeValueSeconds(0));
        assertBusy(() -> assertEquals(client.scrollsToReject + 1, client.scrollAttempts.get()));
        if (listener.isDone()) {
            Object result = listener.get();
            fail("Expected listener not to be done but it was and had " + result);
        }
        assertBusy(() -> assertNotNull("There should be a scroll attempt pending that we didn't reject", client.lastScroll.get()));
        assertEquals(client.scrollsToReject, testTask.getStatus().getSearchRetries());
    }

    /**
     * When using PIT search, verifies that the hit source retries on thread pool rejection and eventually succeeds
     * within the configured max retries.
     */
    public void testStartNextScrollRetriesOnRejectionAndSucceedsWithPITSearch() throws Exception {
        configurePitOrScroll(true);
        client.searchesToReject = randomIntBetween(0, testRequest.getMaxRetries() - 1);
        ClientPitPaginatedHitSource paginatedHitSource = new ClientPitPaginatedHitSource(
            logger,
            buildTestBackoffPolicy(),
            threadPool,
            testTask.getWorkerState()::countSearchRetry,
            r -> fail(),
            ExceptionsHelper::reThrowIfNotNull,
            new ParentTaskAssigningClient(client, localNode, testTask),
            testRequest.getSearchRequest(),
            new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
            new NoopCircuitBreaker("test"),
            "test_search_hits",
            () -> 0L
        );
        paginatedHitSource.setSearchAfterValues(new Object[] { "search_after" });
        paginatedHitSource.requestNextBatch(TimeValue.timeValueSeconds(0));
        assertBusy(() -> assertEquals(client.searchesToReject + 1, client.searchAttempts.get()));
        if (listener.isDone()) {
            Object result = listener.get();
            fail("Expected listener not to be done but it was and had " + result);
        }
        assertBusy(() -> assertNotNull("There should be a search attempt pending that we didn't reject", client.lastSearch.get()));
        assertEquals(client.searchesToReject, testTask.getStatus().getSearchRetries());
    }

    /**
     * When using scroll search, verifies that the hit source fails after exceeding the max retries on thread pool rejection.
     */
    public void testStartNextScrollRetriesOnRejectionButFailsOnTooManyRejectionsWithScrollSearch() throws Exception {
        configurePitOrScroll(false);
        client.scrollsToReject = testRequest.getMaxRetries() + randomIntBetween(1, 100);
        assertExactlyOnce(onFail -> {
            Consumer<Exception> validingOnFail = e -> {
                assertNotNull(ExceptionsHelper.unwrap(e, EsRejectedExecutionException.class));
                onFail.run();
            };
            ClientScrollablePaginatedHitSource paginatedHitSource = new ClientScrollablePaginatedHitSource(
                logger,
                buildTestBackoffPolicy(),
                threadPool,
                testTask.getWorkerState()::countSearchRetry,
                r -> fail(),
                validingOnFail,
                new ParentTaskAssigningClient(client, localNode, testTask),
                testRequest.getSearchRequest(),
                new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
                new NoopCircuitBreaker("test"),
                "test_search_hits",
                () -> 0L
            );
            paginatedHitSource.setScrollId(scrollId());
            paginatedHitSource.requestNextBatch(TimeValue.timeValueSeconds(0));
            assertBusy(() -> assertEquals(testRequest.getMaxRetries() + 1, client.scrollAttempts.get()));
        });
        assertNull("There shouldn't be a scroll attempt pending that we didn't reject", client.lastScroll.get());
        assertEquals(testRequest.getMaxRetries(), testTask.getStatus().getSearchRetries());
    }

    /**
     * When using PIT search, verifies that the hit source fails after exceeding the max retries on thread pool rejection.
     */
    public void testStartNextScrollRetriesOnRejectionButFailsOnTooManyRejectionsWithPITSearch() throws Exception {
        configurePitOrScroll(true);
        client.searchesToReject = testRequest.getMaxRetries() + randomIntBetween(1, 100);
        assertExactlyOnce(onFail -> {
            Consumer<Exception> validingOnFail = e -> {
                assertNotNull(ExceptionsHelper.unwrap(e, EsRejectedExecutionException.class));
                onFail.run();
            };
            ClientPitPaginatedHitSource paginatedHitSource = new ClientPitPaginatedHitSource(
                logger,
                buildTestBackoffPolicy(),
                threadPool,
                testTask.getWorkerState()::countSearchRetry,
                r -> fail(),
                validingOnFail,
                new ParentTaskAssigningClient(client, localNode, testTask),
                testRequest.getSearchRequest(),
                new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
                new NoopCircuitBreaker("test"),
                "test_search_hits",
                () -> 0L
            );
            paginatedHitSource.setSearchAfterValues(new Object[] { "search_after" });
            paginatedHitSource.requestNextBatch(TimeValue.timeValueSeconds(0));
            assertBusy(() -> assertEquals(testRequest.getMaxRetries() + 1, client.searchAttempts.get()));
        });
        assertNull("There shouldn't be a search attempt pending that we didn't reject", client.lastSearch.get());
        assertEquals(testRequest.getMaxRetries(), testTask.getStatus().getSearchRetries());
    }

    public void testPaginatedSearchResponseSetsTotal() {
        boolean usePit = configurePitOrScroll();
        assertEquals(0, testTask.getStatus().getTotal());
        long total = randomIntBetween(0, Integer.MAX_VALUE);
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), total, emptyList(), null, null);
        simulatePaginatedResponse(new DummyAsyncBulkByPaginatedSearchAction(), 0, 0, response, usePit);
        assertEquals(total, testTask.getStatus().getTotal());
    }

    /**
     * When using PIT, buildResponse includes the latest pitId from the hit source.
     */
    public void testBuildResponseIncludesPitIdWhenUsingPit() throws Exception {
        configurePitOrScroll(true);
        PaginatedHitSource.Response response = createPaginatedResponse(true, false, emptyList(), 0, emptyList(), null, null);
        simulatePaginatedResponse(new DummyAsyncBulkByPaginatedSearchAction(), System.nanoTime(), 0, response, true);
        BulkByPaginatedSearchResponse bulkResponse = listener.get();
        assertTrue("PIT response should include pitId", bulkResponse.getPitId().isPresent());
        assertThat(bulkResponse.getPitId().get(), equalTo(TEST_PIT_ID));
    }

    /**
     * Tests that each paginated search response is a batch and that the batch is launched properly.
     */
    public void testPaginatedSearchResponseBatchingBehavior() throws Exception {
        boolean usePit = configurePitOrScroll();
        int maxBatches = randomIntBetween(0, 100);
        for (int batches = 1; batches < maxBatches; batches++) {
            Hit hit = new PaginatedHitSource.BasicHit("index", "id", 0);
            PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), 1, singletonList(hit), null, null);
            DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
            simulatePaginatedResponse(action, System.nanoTime(), 0, response, usePit);

            final int expectedBatches = batches;
            assertBusy(() -> assertEquals(expectedBatches, testTask.getStatus().getBatches()));
        }
    }

    public void testBulkResponseSetsLotsOfStatus() throws Exception {
        testRequest.setAbortOnVersionConflict(false);

        int maxBatches = randomIntBetween(0, 100);
        long versionConflicts = 0;
        long created = 0;
        long updated = 0;
        long deleted = 0;

        var action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setScroll(scrollId());

        for (int batches = 0; batches < maxBatches; batches++) {
            BulkItemResponse[] responses = new BulkItemResponse[randomIntBetween(0, 100)];
            for (int i = 0; i < responses.length; i++) {
                ShardId shardId = new ShardId(new Index("name", "uid"), 0);
                if (rarely()) {
                    versionConflicts++;
                    responses[i] = BulkItemResponse.failure(
                        i,
                        randomFrom(DocWriteRequest.OpType.values()),
                        new Failure(shardId.getIndexName(), "id" + i, new VersionConflictEngineException(shardId, "id", "test"))
                    );
                    continue;
                }
                boolean createdResponse;
                DocWriteRequest.OpType opType;
                switch (randomIntBetween(0, 2)) {
                    case 0 -> {
                        createdResponse = true;
                        opType = DocWriteRequest.OpType.CREATE;
                        created++;
                    }
                    case 1 -> {
                        createdResponse = false;
                        opType = randomFrom(DocWriteRequest.OpType.INDEX, DocWriteRequest.OpType.UPDATE);
                        updated++;
                    }
                    case 2 -> {
                        createdResponse = false;
                        opType = DocWriteRequest.OpType.DELETE;
                        deleted++;
                    }
                    default -> throw new RuntimeException("Bad scenario");
                }
                final int seqNo = randomInt(20);
                final int primaryTerm = randomIntBetween(1, 16);
                final IndexResponse response = new IndexResponse(shardId, "id" + i, seqNo, primaryTerm, randomInt(), createdResponse);
                responses[i] = BulkItemResponse.success(i, opType, response);
            }
            assertExactlyOnce(onSuccess -> action.onBulkResponse(new BulkResponse(responses, 0), onSuccess));
            assertEquals(versionConflicts, testTask.getStatus().getVersionConflicts());
            assertEquals(updated, testTask.getStatus().getUpdated());
            assertEquals(created, testTask.getStatus().getCreated());
            assertEquals(deleted, testTask.getStatus().getDeleted());
            assertEquals(versionConflicts, testTask.getStatus().getVersionConflicts());
        }
    }

    public void testHandlesBulkWithNoScroll() {
        configurePitOrScroll();
        var maxDocs = between(1, 100);
        testRequest.setMaxDocs(maxDocs);

        // when receiving bulk response for a page that has no hits left, short of max_docs so the max_docs check doesn't finish the job
        var responses = randomArray(0, maxDocs - 1, BulkItemResponse[]::new, AsyncBulkByPaginatedSearchActionTests::createBulkResponse);
        var action = new DummyAsyncBulkByPaginatedSearchAction();
        var usedUpPage = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), 0, emptyList(), null, null);
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    fail("there is no next page to fetch");
                }
            }
        );
        action.onBulkResponse(new BulkResponse(responses, 0), () -> action.notifyDone(System.nanoTime(), usedUpPage, responses.length));

        // then should refresh and finish
        assertThat(listener.isDone(), equalTo(true));
        var status = listener.actionGet().getStatus();
        assertThat(status.getCreated() + status.getUpdated() + status.getDeleted(), equalTo((long) responses.length));
    }

    /**
     * Assert the job completes without error when a no-scroll page has every hit skipped by {@code accept}.
     */
    public void testNoScrollPageOfOnlyNoopsCompletes() {
        final boolean usePit = configurePitOrScroll();
        final int pageSize = between(1, 20);
        final var page = noScrollPage(usePit, pageSize);
        final var action = actionSkipping(Set.copyOf(page.hitIds()));

        action.onPaginatedSearchResponse(System.nanoTime(), 0, page.consumable());

        final var status = safeGet(listener).getStatus();
        assertThat(status.getCreated() + status.getUpdated() + status.getDeleted(), equalTo(0L));
        assertThat(page.nextPageRequested().get(), equalTo(false));
        assertThat(client.bulksAttempts.get(), equalTo(0));
    }

    /**
     * Assert the job keeps going to {@code max_docs} when a no-scroll page is larger than {@code max_docs} and a hit among the first
     * {@code max_docs} is skipped.
     */
    public void testNoScrollPageLargerThanMaxDocsWithNoopAmongFirstHitsProcessesMaxDocs() {
        final boolean usePit = configurePitOrScroll();
        final int maxDocs = between(1, 10);
        final int pageSize = maxDocs + between(1, 10);
        testRequest.setMaxDocs(maxDocs);
        final var page = noScrollPage(usePit, pageSize);
        final var action = actionSkipping(Set.of(page.hitIds().get(between(0, maxDocs - 1))));

        action.onPaginatedSearchResponse(System.nanoTime(), 0, page.consumable());

        final var status = safeGet(listener).getStatus();
        assertThat(status.getCreated() + status.getUpdated() + status.getDeleted(), equalTo((long) maxDocs));
        assertThat(page.nextPageRequested().get(), equalTo(false));
    }

    /**
     * Assert the job finishes after a no-scroll page with fewer hits than the page size when no {@code max_docs} is set.
     */
    public void testNoScrollPageWithFewerHitsThanPageSizeFinishesAfterThePage() {
        final boolean usePit = configurePitOrScroll();
        final int hitCount = between(1, 20);
        testRequest.getSearchRequest().source().size(hitCount + between(1, 100));
        final var page = noScrollPage(usePit, hitCount);
        final var action = actionSkipping(Set.of());

        action.onPaginatedSearchResponse(System.nanoTime(), 0, page.consumable());

        final var status = safeGet(listener).getStatus();
        assertThat(status.getCreated() + status.getUpdated() + status.getDeleted(), equalTo((long) hitCount));
        assertThat(page.nextPageRequested().get(), equalTo(false));
        assertThat(client.bulksAttempts.get(), equalTo(1));
    }

    /**
     * Assert a no-scroll page that is used up finishes the job with no resume info when relocation is requested and a node is available.
     */
    public void testNoScrollPageFinishesInsteadOfRelocatingWhenRelocationIsRequested() {
        configurePitOrScroll();
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);
        final var action = actionSkipping(Set.of());
        final var usedUpPage = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), 0, emptyList(), null, null);
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    fail("there is no next page to fetch");
                }
            }
        );

        action.notifyDone(System.nanoTime(), usedUpPage, 0);

        assertThat(safeGet(listener).getTaskResumeInfo().isPresent(), equalTo(false));
    }

    /**
     * A page of hits with a unique id each, whose source has no pagination cursor, and whether the action asked for the next page.
     */
    private record NoScrollPage(
        List<String> hitIds,
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse consumable,
        AtomicBoolean nextPageRequested
    ) {}

    private NoScrollPage noScrollPage(boolean usePit, int hitCount) {
        final List<PaginatedHitSource.BasicHit> hits = new ArrayList<>();
        for (int i = 0; i < hitCount; i++) {
            hits.add(new PaginatedHitSource.BasicHit("idx", "id-" + i, -1).setSource(new BytesArray("{}"), XContentType.JSON));
        }
        final var response = createPaginatedResponse(
            usePit,
            false,
            emptyList(),
            hitCount,
            hits,
            null,
            usePit ? new Object[] { "sa" } : null
        );
        final var nextPageRequested = new AtomicBoolean();
        final var consumable = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return response;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    nextPageRequested.set(true);
                }
            }
        );
        return new NoScrollPage(hits.stream().map(PaginatedHitSource.BasicHit::getId).toList(), consumable, nextPageRequested);
    }

    /**
     * An action that writes every hit as an index request except the hits whose ids are given, which {@code accept} skips as noops.
     */
    private DummyAsyncBulkByPaginatedSearchAction actionSkipping(Set<String> skippedIds) {
        return new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected boolean accept(Hit doc) {
                return skippedIds.contains(doc.getId()) == false;
            }

            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest("test").id(doc.getId()).source(doc.getSource(), doc.getXContentType()));
            }
        };
    }

    public void testHandlesBulkWhenMaxDocsIsReached() {
        configurePitOrScroll();
        var size = between(1, 10);
        testRequest.setMaxDocs(size);
        testRequest.getSearchRequest().source().size(100);

        // when receiving bulk response with max docs
        var responses = randomArray(size, size, BulkItemResponse[]::new, AsyncBulkByPaginatedSearchActionTests::createBulkResponse);
        new DummyAsyncBulkByPaginatedSearchAction().onBulkResponse(new BulkResponse(responses, 0), () -> fail("should not be called"));

        // then should refresh and finish
        assertThat(listener.isDone(), equalTo(true));
        var status = listener.actionGet().getStatus();
        assertThat(status.getCreated() + status.getUpdated() + status.getDeleted(), equalTo((long) responses.length));
    }

    private static BulkItemResponse createBulkResponse() {
        return BulkItemResponse.success(
            0,
            randomFrom(DocWriteRequest.OpType.values()),
            new IndexResponse(
                new ShardId(new Index("name", "uid"), 0),
                "id",
                randomInt(20),
                randomIntBetween(1, 16),
                randomIntBetween(0, Integer.MAX_VALUE),
                true
            )
        );
    }

    /**
     * Mimicks a ThreadPool rejecting execution of the task.
     */
    public void testThreadPoolRejectionsAbortRequest() throws Exception {
        boolean usePit = configurePitOrScroll();
        worker.rethrottle(1);
        setupClient(new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                // While we're here we can check that the sleep made it through
                assertThat(delay.nanos(), greaterThan(0L));
                assertThat(delay.seconds(), lessThanOrEqualTo(10L));
                final EsRejectedExecutionException exception = new EsRejectedExecutionException("test");
                if (command instanceof AbstractRunnable) {
                    ((AbstractRunnable) command).onRejection(exception);
                    return null;
                } else {
                    throw exception;
                }
            }
        });
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), 0, emptyList(), null, null);
        simulatePaginatedResponse(new DummyAsyncBulkByPaginatedSearchAction(), System.nanoTime(), 10, response, usePit);
        ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
        assertThat(e.getCause(), instanceOf(EsRejectedExecutionException.class));
        assertThat(e.getCause(), hasToString(containsString("test")));
        if (!usePit) {
            assertThat(client.scrollsCleared, contains(scrollId));
        }

        // When the task is rejected we don't increment the throttled timer
        assertEquals(timeValueMillis(0), testTask.getStatus().getThrottled());
    }

    /**
     * Mimics shard search failures usually caused by the data node serving the paginated search request going down.
     */
    public void testShardFailuresAbortRequest() throws Exception {
        boolean usePit = configurePitOrScroll();
        PaginatedSearchFailure shardFailure = new PaginatedSearchFailure(new RuntimeException("test"));
        PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            usePit,
            false,
            singletonList(shardFailure),
            0,
            emptyList(),
            null,
            null
        );
        simulatePaginatedResponse(new DummyAsyncBulkByPaginatedSearchAction(), System.nanoTime(), 0, paginatedSearchResponse, usePit);
        BulkByPaginatedSearchResponse response = listener.get();
        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getSearchFailures(), contains(shardFailure));
        assertFalse(response.isTimedOut());
        assertNull(response.getReasonCancelled());
        if (!usePit) {
            assertThat(client.scrollsCleared, contains(scrollId));
        }
    }

    /**
     * Mimics search timeouts.
     */
    public void testSearchTimeoutsAbortRequest() throws Exception {
        boolean usePit = configurePitOrScroll();
        PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            usePit,
            true,
            emptyList(),
            0,
            emptyList(),
            null,
            null
        );
        simulatePaginatedResponse(new DummyAsyncBulkByPaginatedSearchAction(), System.nanoTime(), 0, paginatedSearchResponse, usePit);
        BulkByPaginatedSearchResponse response = listener.get();
        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getSearchFailures(), empty());
        assertTrue(response.isTimedOut());
        assertNull(response.getReasonCancelled());
        if (!usePit) {
            assertThat(client.scrollsCleared, contains(scrollId));
        }
    }

    /**
     * Verifies that when the REQUEST circuit breaker trips during {@code buildBulk} the reindex operation
     * fails the listener with the exception, releases the batch hits, and never sends a bulk request.
     */
    public void testCircuitBreakerTripFailsBatchGracefully() throws Exception {
        boolean usePit = configurePitOrScroll();
        AtomicLong netBreakerBytes = new AtomicLong(0);

        CircuitBreaker trippingBreaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                throw new CircuitBreakingException("simulated breaker trip", bytes, 1L, CircuitBreaker.Durability.TRANSIENT);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                netBreakerBytes.addAndGet(bytes);
            }
        };

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(
            testTask,
            TimeValue.ZERO,
            trippingBreaker,
            "test_bulk_batch"
        ) {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest("test").id(doc.getId()).source(doc.getSource(), doc.getXContentType()));
            }
        };

        List<PaginatedHitSource.BasicHit> hits = List.of(
            new PaginatedHitSource.BasicHit("idx", "1", -1).setSource(new BytesArray(new byte[100]), XContentType.JSON),
            new PaginatedHitSource.BasicHit("idx", "2", -1).setSource(new BytesArray(new byte[100]), XContentType.JSON)
        );
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), hits.size(), hits, null, null);
        simulatePaginatedResponse(action, System.nanoTime(), 0, response, usePit);

        ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
        assertThat(e.getCause(), instanceOf(CircuitBreakingException.class));
        assertThat(e.getCause().getMessage(), containsString("simulated breaker trip"));
        assertEquals(0, client.bulksAttempts.get());
        // No bytes were net-added to the breaker: the trip happened before any reservation landed.
        assertEquals(0L, netBreakerBytes.get());
    }

    /**
     * Verifies that {@code buildBulk} passes the action-specific label to {@code CircuitBreaker.addEstimateBytesAndMaybeBreak}.
     * This covers the coverage gap left by the three integration circuit-breaker tests whose limits were raised above
     * the fetch-phase charge: those tests now verify fetch-phase protection, but no longer exercise the bulk-batch
     * label wiring. The real labels are {@code reindex_bulk_batch} (set by {@code Reindexer}),
     * {@code update_by_query_bulk_batch} (set by {@code TransportUpdateByQueryAction}), and
     * {@code delete_by_query_bulk_batch} (set by {@code AsyncDeleteByQueryAction}).
     */
    public void testBuildBulkPassesActionSpecificLabelToCircuitBreaker() throws Exception {
        boolean usePit = configurePitOrScroll();
        String actionLabel = randomFrom("reindex_bulk_batch", "update_by_query_bulk_batch", "delete_by_query_bulk_batch");

        AtomicReference<String> capturedLabel = new AtomicReference<>();
        CircuitBreaker capturingBreaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (bytes > 0) {
                    capturedLabel.set(label);
                    throw new CircuitBreakingException(
                        "breaker tripped [label=" + label + "]",
                        bytes,
                        1L,
                        CircuitBreaker.Durability.TRANSIENT
                    );
                }
            }

            @Override
            public void addWithoutBreaking(long bytes) {}
        };

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(
            testTask,
            TimeValue.ZERO,
            capturingBreaker,
            actionLabel
        ) {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest("test").id(doc.getId()).source(doc.getSource(), doc.getXContentType()));
            }
        };

        List<PaginatedHitSource.BasicHit> hits = List.of(
            new PaginatedHitSource.BasicHit("idx", "1", -1).setSource(new BytesArray(new byte[64]), XContentType.JSON)
        );
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), hits.size(), hits, null, null);
        simulatePaginatedResponse(action, System.nanoTime(), 0, response, usePit);

        ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
        assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
        assertThat("buildBulk must pass the action-specific label to the circuit breaker", capturedLabel.get(), equalTo(actionLabel));
    }

    /**
     * Source bytes that a bulk shares with an already reserved page are not reserved again.
     */
    public void testBulkDoesNotReserveSourceSharedWithReservedPage() throws Exception {
        assertBulkReservation(true, false);
    }

    /**
     * A bulk reserves its source when it does not share it with a reserved page: either the source is a copy, as a script or a
     * content type conversion makes, or the page is not reserved.
     */
    public void testBulkReservesSourceNotSharedWithReservedPage() throws Exception {
        if (randomBoolean()) {
            assertBulkReservation(true, true);
        } else {
            assertBulkReservation(false, false);
        }
    }

    private void assertBulkReservation(boolean pageReserved, boolean copySource) throws Exception {
        boolean usePit = configurePitOrScroll();
        useMemoryAccountingThreshold(ByteSizeValue.ofKb(1));
        AtomicLong bulkReserved = new AtomicLong();
        CircuitBreaker breaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                bulkReserved.addAndGet(bytes);
            }
        };
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(
            testTask,
            TimeValue.ZERO,
            breaker,
            "test_bulk_batch"
        ) {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                BytesReference source = copySource ? new BytesArray(BytesReference.toBytes(doc.getSource())) : doc.getSource();
                return wrap(new IndexRequest("test").id(doc.getId()).source(source, doc.getXContentType()));
            }
        };

        // Each source alone reaches the threshold, so a source that isn't shared is reserved inside the loop, not only at the end
        int sourceBytes = Math.toIntExact(reindexSettings.getMemoryAccountingThresholdInBytes());
        List<PaginatedHitSource.BasicHit> hits = List.of(
            new PaginatedHitSource.BasicHit("idx", "1", -1).setSource(new BytesArray(new byte[sourceBytes]), XContentType.JSON),
            new PaginatedHitSource.BasicHit("idx", "2", -1).setSource(new BytesArray(new byte[sourceBytes]), XContentType.JSON)
        );
        long sharedBytes = pageReserved && copySource == false ? 2L * sourceBytes : 0;
        // Finishes after this page instead of asking for the next one
        testRequest.setMaxDocs(hits.size());

        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), hits.size(), hits, null, null);
        // The hit sources attach a page's reservation (PaginatedHitSource#reserveHeldPage locally, RemoteReindexingUtils for remote),
        // but this test hands the page straight to the action, so a reserved page gets a no-op one
        if (pageReserved) {
            response.setBodyReleasable(() -> {});
        }
        simulatePaginatedResponse(action, System.nanoTime(), 0, response, usePit);

        assertBusy(() -> assertEquals(1, client.bulksAttempts.get()));
        assertEquals(client.lastBulk.get().estimatedSizeInBytes() - sharedBytes, bulkReserved.get());
    }

    /**
     * A local page that does not fit in the REQUEST breaker fails the task when it arrives, before any bulk is built from it, and
     * its hits are released.
     */
    public void testPageThatDoesNotFitFailsTask() throws Exception {
        boolean usePit = configurePitOrScroll();
        useMemoryAccountingThreshold(ByteSizeValue.ofKb(1));
        AtomicReference<String> chargedLabel = new AtomicReference<>();
        CircuitBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofKb(1)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                chargedLabel.set(label);
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(
            testTask,
            TimeValue.ZERO,
            breaker,
            "test_bulk_batch"
        );
        action.start();
        assertBusy(() -> assertNotNull(client.lastSearch.get()));

        // Two sources that only together reach the memory_accounting_threshold, so the page is reserved
        int sourceChars = Math.toIntExact(reindexSettings.getMemoryAccountingThresholdInBytes() / 2 + 1);
        SearchHit[] hitArray = IntStream.range(0, 2).mapToObj(i -> {
            SearchHit h = new SearchHit(i, "id").sourceRef(new BytesArray("{\"f\":\"" + "x".repeat(sourceChars) + "\"}"));
            h.sortValues(new Object[] { 0L, "id" }, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
            return h;
        }).toArray(SearchHit[]::new);
        // Kept apart from the response, which nulls out its hits array when released, to check the hits are released below
        List<SearchHit> searchHits = List.of(hitArray);
        SearchHits hits = new SearchHits(hitArray, new TotalHits(hitArray.length, TotalHits.Relation.EQUAL_TO), 0);
        var response = SearchResponseUtils.response(hits).shards(5, 5, 0);
        String firstPageScrollId = scrollId();
        SearchResponse searchResponse = (usePit ? response.pointInTimeId(TEST_PIT_ID) : response.scrollId(firstPageScrollId)).build();
        hits.decRef(); // transfer ownership to searchResponse
        try {
            client.lastSearch.get().listener.onResponse(searchResponse);
            ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
        } finally {
            searchResponse.decRef();
        }
        assertThat(chargedLabel.get(), equalTo("test_search_hits"));
        assertEquals(0, client.bulksAttempts.get());
        assertEquals(0, breaker.getUsed());
        for (SearchHit hit : searchHits) {
            assertFalse(hit.hasReferences());
        }
        if (usePit == false) {
            // The trip happened on the first page, before the hit source had recorded the scroll id
            assertBusy(() -> assertThat(client.scrollsCleared, contains(firstPageScrollId)));
        }
    }

    /**
     * Verifies the per-batch reservation lifecycle: the circuit breaker accumulates bytes equal to
     * {@code BulkRequest.estimatedSizeInBytes()} during {@code buildBulk}, and the reservation is fully
     * released when the bulk listener completes.
     */
    public void testCircuitBreakerReservationMatchesBulkRequestSizeAndIsReleasedOnBulkComplete() throws Exception {
        boolean usePit = configurePitOrScroll();
        AtomicLong totalReserved = new AtomicLong(0);
        AtomicLong totalReleased = new AtomicLong(0);

        CircuitBreaker trackingBreaker = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (bytes > 0) totalReserved.addAndGet(bytes);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                if (bytes < 0) totalReleased.addAndGet(-bytes);
            }
        };

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(
            testTask,
            TimeValue.ZERO,
            trackingBreaker,
            "test_bulk_batch"
        ) {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest("test").id(doc.getId()).source(doc.getSource(), doc.getXContentType()));
            }
        };

        // Two docs × 100 bytes of source + 50 per-doc overhead = 300-byte BulkRequest.estimatedSizeInBytes().
        List<PaginatedHitSource.BasicHit> hits = List.of(
            new PaginatedHitSource.BasicHit("idx", "1", -1).setSource(new BytesArray(new byte[100]), XContentType.JSON),
            new PaginatedHitSource.BasicHit("idx", "2", -1).setSource(new BytesArray(new byte[100]), XContentType.JSON)
        );
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), hits.size(), hits, null, null);
        // Inline the scroll response so done() is a no-op (rather than calling fail()) — the bulk completes
        // but we don't want the action to try to fetch the next batch in this test.
        if (usePit) {
            action.setSearchAfterValues(new Object[] { "search_after_value" });
        } else {
            action.setScroll(scrollId());
        }
        action.onPaginatedSearchResponse(
            System.nanoTime(),
            0,
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return response;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    // no-op: bulk has completed; we don't care about next-batch fetch in this test.
                }
            })
        );

        // Total reserved equals the full BulkRequest estimate (300 bytes); everything is released after the bulk.
        assertBusy(() -> assertEquals(300L, totalReserved.get()));
        assertBusy(() -> assertEquals(1, client.bulksAttempts.get()));
        assertBusy(() -> assertEquals(totalReserved.get(), totalReleased.get()));
    }

    /**
     * Verifies that concurrent calls to {@code releaseRemainingHits()} release each unconsumed hit exactly once.
     * This covers the race where {@link AbstractAsyncBulkByPaginatedSearchAction#prepareBulkRequest} (via the
     * {@code requestFinishing} path) and {@link AbstractAsyncBulkByPaginatedSearchAction#finishHim} both hold a reference
     * to the same response and call {@code releaseRemainingHits()} concurrently. Without the {@code releaseOnce}
     * guard the two threads would both iterate the same unconsumed range and double-release every remaining hit.
     */
    public void testReleaseRemainingHitsReleasesExactlyOnceUnderConcurrency() throws Exception {
        CountingHit h0 = new CountingHit("0");
        CountingHit h1 = new CountingHit("1");
        CountingHit h2 = new CountingHit("2");
        for (CountingHit h : List.of(h0, h1, h2)) {
            h.setSource(new BytesArray("{}"), XContentType.JSON);
        }
        PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            false,
            false,
            emptyList(),
            3,
            List.of(h0, h1, h2),
            scrollId(),
            null
        );
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse response =
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return paginatedSearchResponse;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            });

        // Simulate prepareBulkRequest consuming h0 as a partial batch (maxDocs=1)
        response.consumeHits(1);

        // Both prepareBulkRequest (requestFinishing path) and finishHim reach releaseRemainingHits() concurrently.
        // A start latch maximises overlap between the two callers.
        CountDownLatch start = new CountDownLatch(1);
        Future<?> preparePath = threadPool.generic().submit(() -> {
            try {
                assertTrue(start.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            response.releaseRemainingHits();
        });
        Future<?> finishHimPath = threadPool.generic().submit(() -> {
            try {
                assertTrue(start.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            response.releaseRemainingHits();
        });
        start.countDown();
        preparePath.get(30, TimeUnit.SECONDS);
        finishHimPath.get(30, TimeUnit.SECONDS);

        assertThat("consumed hit must not be released by releaseRemainingHits", h0.releases.get(), equalTo(0));
        assertThat("remaining hit h1 must be released exactly once", h1.releases.get(), equalTo(1));
        assertThat("remaining hit h2 must be released exactly once", h2.releases.get(), equalTo(1));
    }

    /**
     * With {@code maxDocs}, a batch can consume part of a page. The page's charge stays until its last hit is consumed or released.
     */
    public void testPageChargeIsReleasedOnlyOnceAllHitsAreConsumed() {
        List<CountingHit> hits = List.of(new CountingHit("0"), new CountingHit("1"), new CountingHit("2"));
        PaginatedHitSource.Response page = createPaginatedResponse(false, false, emptyList(), hits.size(), hits, scrollId(), null);
        AtomicInteger chargeReleases = new AtomicInteger();
        page.setBodyReleasable(chargeReleases::incrementAndGet);
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse response =
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return page;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            });

        response.consumeHits(1);
        response.releaseChargeIfConsumed();
        assertEquals(0, chargeReleases.get());

        if (randomBoolean()) {
            // The next batch takes the rest of the page; its cleanup releases the charge
            response.consumeHits(response.remainingHits());
            response.releaseChargeIfConsumed();
        } else {
            // The task finishes before the rest of the page is used
            response.releaseRemainingHits();
        }
        assertEquals(1, chargeReleases.get());
    }

    /**
     * Mimicks bulk indexing failures.
     */
    public void testBulkFailuresAbortRequest() throws Exception {
        Failure failure = new Failure("index", "id", new RuntimeException("test"));
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        BulkResponse bulkResponse = new BulkResponse(
            new BulkItemResponse[] { BulkItemResponse.failure(0, DocWriteRequest.OpType.CREATE, failure) },
            randomLong()
        );
        action.onBulkResponse(bulkResponse, Assert::fail);
        BulkByPaginatedSearchResponse response = listener.get();
        assertThat(response.getBulkFailures(), contains(failure));
        assertThat(response.getSearchFailures(), empty());
        assertNull(response.getReasonCancelled());
    }

    /**
     * Mimicks script failures or general wrongness by implementers.
     */
    public void testBuildRequestThrowsException() throws Exception {
        boolean usePit = configurePitOrScroll();
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected AbstractAsyncBulkByPaginatedSearchAction.RequestWrapper<?> buildRequest(Hit doc) {
                throw new RuntimeException("surprise");
            }
        };
        PaginatedHitSource.BasicHit hit = new PaginatedHitSource.BasicHit("index", "id", 0);
        hit.setSource(new BytesArray("{}"), XContentType.JSON);
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), 1, singletonList(hit), null, null);
        simulatePaginatedResponse(action, System.nanoTime(), 0, response, usePit);
        ExecutionException e = expectThrows(ExecutionException.class, () -> listener.get());
        assertThat(e.getCause(), instanceOf(RuntimeException.class));
        assertThat(e.getCause().getMessage(), equalTo("surprise"));
    }

    /**
     * Mimicks bulk rejections. These should be retried and eventually succeed.
     */
    public void testBulkRejectionsRetryWithEnoughRetries() throws Exception {
        int bulksToTry = randomIntBetween(1, 10);
        long retryAttempts = 0;
        for (int i = 0; i < bulksToTry; i++) {
            bulkRetryTestCase(false);
            retryAttempts += testRequest.getMaxRetries();
            assertEquals(retryAttempts, testTask.getStatus().getBulkRetries());
        }
    }

    /**
     * Mimicks bulk rejections. These should be retried but we fail anyway because we run out of retries.
     */
    public void testBulkRejectionsRetryAndFailAnyway() throws Exception {
        bulkRetryTestCase(true);
        assertEquals(testRequest.getMaxRetries(), testTask.getStatus().getBulkRetries());
    }

    public void testScrollDelay() throws Exception {
        /*
         * Replace the thread pool with one that will save the delay sent for the command. We'll use that to check that we used a proper
         * delay for throttling.
         */
        AtomicReference<TimeValue> capturedDelay = new AtomicReference<>();
        AtomicReference<Runnable> capturedCommand = new AtomicReference<>();
        setupClient(new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                capturedDelay.set(delay);
                capturedCommand.set(command);
                return new ScheduledCancellable() {
                    private boolean cancelled = false;

                    @Override
                    public long getDelay(TimeUnit unit) {
                        return unit.convert(delay.millis(), TimeUnit.MILLISECONDS);
                    }

                    @Override
                    public int compareTo(Delayed o) {
                        return 0;
                    }

                    @Override
                    public boolean cancel() {
                        cancelled = true;
                        return true;
                    }

                    @Override
                    public boolean isCancelled() {
                        return cancelled;
                    }
                };
            }
        });

        // Set the base for the scroll to wait - this is added to the figure we calculate below
        testRequest.getSearchRequest().scroll(timeValueSeconds(10));

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest().index("test"));
            }
        };
        action.setScroll(scrollId());

        // Set throttle to 1 request per second to make the math simpler
        worker.rethrottle(1f);
        action.start();

        // create a simulated response with distinct pooled hits (one for initial search, one for scroll to avoid ref-count reuse)
        SearchHit[] searchHitArray = IntStream.range(0, 100)
            .mapToObj(i -> new SearchHit(i, "id").sourceRef(new BytesArray("{}")))
            .toArray(SearchHit[]::new);
        SearchHits searchHits = new SearchHits(searchHitArray, new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0);
        SearchResponse searchResponse = SearchResponseUtils.response(searchHits).scrollId(scrollId()).shards(5, 4, 0).build();
        searchHits.decRef(); // transfer ownership to searchResponse
        SearchHit[] scrollHitArray = IntStream.range(0, 100)
            .mapToObj(i -> new SearchHit(i, "id").sourceRef(new BytesArray("{}")))
            .toArray(SearchHit[]::new);
        SearchHits scrollHits = new SearchHits(scrollHitArray, new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0);
        SearchResponse scrollResponse = SearchResponseUtils.response(scrollHits).scrollId(scrollId()).shards(5, 4, 0).build();
        scrollHits.decRef(); // transfer ownership to scrollResponse
        try {
            client.lastSearch.get().listener.onResponse(searchResponse);

            assertEquals(0, capturedDelay.get().seconds());
            capturedCommand.get().run();

            // So the next request is going to have to wait an extra 100 seconds or so (base was 10 seconds, so 110ish)
            assertThat(client.lastScroll.get().request.scroll().seconds(), either(equalTo(110L)).or(equalTo(109L)));

            // Now we can simulate a response and check the delay that we used for the task.
            // Tolerate ±1 second: throttleWaitTime uses System.nanoTime() in the subtraction, so a small timing
            // gap between nowNS and System.nanoTime() can change the delay by up to a second.
            if (randomBoolean()) {
                client.lastScroll.get().listener.onResponse(searchResponse);
                assertThat(capturedDelay.get().seconds(), either(equalTo(99L)).or(equalTo(100L)));
            } else {
                // Let's rethrottle between the starting the scroll and getting the response
                worker.rethrottle(10f);
                client.lastScroll.get().listener.onResponse(searchResponse);
                // The delay uses the new throttle: 100 hits at 10 req/sec = 10 seconds
                assertThat(capturedDelay.get().seconds(), either(equalTo(9L)).or(equalTo(10L)));
            }

            // Running the command ought to increment the delay counter on the task.
            capturedCommand.get().run();
            assertEquals(capturedDelay.get(), testTask.getStatus().getThrottled());
        } finally {
            searchResponse.decRef();
            scrollResponse.decRef();
        }
    }

    /**
     * Verifies that the delay scheduled between PIT search batches is correctly calculated from the throttle rate.
     * The initial delay should be zero; subsequent delays should reflect the throttling (e.g. ~100s at 1f, ~10s at 10f).
     */
    public void testPITDelay() throws Exception {
        configurePitOrScroll(true);
        AtomicReference<TimeValue> capturedDelay = new AtomicReference<>();
        AtomicReference<Runnable> capturedCommand = new AtomicReference<>();
        setupClient(new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                capturedDelay.set(delay);
                capturedCommand.set(command);
                return new ScheduledCancellable() {
                    private boolean cancelled = false;

                    @Override
                    public long getDelay(TimeUnit unit) {
                        return unit.convert(delay.millis(), TimeUnit.MILLISECONDS);
                    }

                    @Override
                    public int compareTo(Delayed o) {
                        return 0;
                    }

                    @Override
                    public boolean cancel() {
                        cancelled = true;
                        return true;
                    }

                    @Override
                    public boolean isCancelled() {
                        return cancelled;
                    }
                };
            }
        });

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected RequestWrapper<?> buildRequest(Hit doc) {
                return wrap(new IndexRequest().index("test"));
            }
        };
        worker.rethrottle(1f);
        action.start();

        SearchHit[] hitArray = IntStream.range(0, 100).mapToObj(i -> {
            SearchHit h = new SearchHit(i, "id").sourceRef(new BytesArray("{}"));
            h.sortValues(new Object[] { 0L, "id" }, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
            return h;
        }).toArray(SearchHit[]::new);
        SearchHits hits = new SearchHits(hitArray, new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0);
        SearchResponse searchResponse = SearchResponseUtils.response(hits).pointInTimeId(TEST_PIT_ID).shards(5, 4, 0).build();
        hits.decRef(); // transfer ownership to searchResponse
        try {
            client.lastSearch.get().listener.onResponse(searchResponse);

            assertEquals(0, capturedDelay.get().seconds());
            capturedCommand.get().run();

            assertNotNull("PIT next search should use SearchRequest", client.lastSearch.get());

            if (randomBoolean()) {
                client.lastSearch.get().listener.onResponse(searchResponse);
                assertThat(capturedDelay.get().seconds(), either(equalTo(99L)).or(equalTo(100L)));
            } else {
                worker.rethrottle(10f);
                client.lastSearch.get().listener.onResponse(searchResponse);
                assertThat(capturedDelay.get().seconds(), either(equalTo(9L)).or(equalTo(10L)));
            }

            capturedCommand.get().run();
            assertEquals(capturedDelay.get(), testTask.getStatus().getThrottled());
        } finally {
            searchResponse.decRef();
        }
    }

    /**
     * Execute a bulk retry test case. The total number of failures is random and the number of retries attempted is set to
     * testRequest.getMaxRetries and controlled by the failWithRejection parameter.
     */
    private void bulkRetryTestCase(boolean failWithRejection) throws Exception {
        int totalFailures = randomIntBetween(1, testRequest.getMaxRetries());
        int size = randomIntBetween(1, 100);
        testRequest.setMaxRetries(totalFailures - (failWithRejection ? 1 : 0));

        client.bulksToReject = client.bulksAttempts.get() + totalFailures;
        DummyAsyncBulkByPaginatedSearchAction action = new DummyActionWithoutBackoff();
        action.setScroll(scrollId());
        BulkRequest request = new BulkRequest();
        for (int i = 0; i < size + 1; i++) {
            request.add(new IndexRequest("index").id("id" + i));
        }
        if (failWithRejection) {
            action.sendBulkRequest(request, NO_OP_RELEASE_BATCH_HITS, Assert::fail);
            BulkByPaginatedSearchResponse response = listener.get();
            assertThat(response.getBulkFailures(), hasSize(1));
            assertEquals(response.getBulkFailures().get(0).getStatus(), RestStatus.TOO_MANY_REQUESTS);
            assertThat(response.getSearchFailures(), empty());
            assertNull(response.getReasonCancelled());
        } else {
            assertExactlyOnce(onSuccess -> action.sendBulkRequest(request, NO_OP_RELEASE_BATCH_HITS, onSuccess));
        }
    }

    /**
     * The default retry time matches what we say it is in the javadoc for the request.
     */
    public void testDefaultRetryTimes() {
        Iterator<TimeValue> policy = new DummyAsyncBulkByPaginatedSearchAction().buildBackoffPolicy().iterator();
        long millis = 0;
        while (policy.hasNext()) {
            millis += policy.next().millis();
        }
        /*
         * This is the total number of milliseconds that a reindex made with the default settings will backoff before attempting one final
         * time. If that request is rejected then the whole process fails with a rejected exception.
         */
        int defaultBackoffBeforeFailing = 59460;
        assertEquals(defaultBackoffBeforeFailing, millis);
    }

    public void testRefreshIsFalseByDefault() throws Exception {
        refreshTestCase(null, true, false);
    }

    public void testRefreshFalseDoesntExecuteRefresh() throws Exception {
        refreshTestCase(false, true, false);
    }

    public void testRefreshTrueExecutesRefresh() throws Exception {
        refreshTestCase(true, true, true);
    }

    public void testRefreshTrueSkipsRefreshIfNoDestinationIndexes() throws Exception {
        refreshTestCase(true, false, false);
    }

    private void refreshTestCase(Boolean refresh, boolean addDestinationIndexes, boolean shouldRefresh) {
        if (refresh != null) {
            testRequest.setRefresh(refresh);
        }
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        if (addDestinationIndexes) {
            action.addDestinationIndices(singleton("foo"));
        }
        action.refreshAndFinish(emptyList(), emptyList(), false);
        if (shouldRefresh) {
            assertArrayEquals(new String[] { "foo" }, client.lastRefreshRequest.get().indices());
        } else {
            assertNull("No refresh was attempted", client.lastRefreshRequest.get());
        }
    }

    public void testCancelBeforeInitialSearch() throws Exception {
        cancelTaskCase((DummyAsyncBulkByPaginatedSearchAction action) -> action.start());
    }

    public void testCancelBeforeScrollResponse() throws Exception {
        boolean usePit = configurePitOrScroll();
        cancelTaskCase(usePit, (DummyAsyncBulkByPaginatedSearchAction action) -> {
            PaginatedHitSource.Response response = createPaginatedResponse(
                usePit,
                false,
                emptyList(),
                between(1, 100000),
                emptyList(),
                null,
                null
            );
            simulatePaginatedResponse(action, System.nanoTime(), 1, response, usePit);
        });
    }

    public void testCancelBeforeSendBulkRequest() throws Exception {
        cancelTaskCase(
            (DummyAsyncBulkByPaginatedSearchAction action) -> action.sendBulkRequest(
                new BulkRequest(),
                NO_OP_RELEASE_BATCH_HITS,
                Assert::fail
            )
        );
    }

    public void testCancelBeforeOnBulkResponse() throws Exception {
        cancelTaskCase(
            (DummyAsyncBulkByPaginatedSearchAction action) -> action.onBulkResponse(
                new BulkResponse(new BulkItemResponse[0], 0),
                Assert::fail
            )
        );
    }

    public void testCancelBeforeStartNextScroll() throws Exception {
        long now = System.nanoTime();
        cancelTaskCase((DummyAsyncBulkByPaginatedSearchAction action) -> action.notifyDone(now, null, 0));
    }

    public void testCancelBeforeRefreshAndFinish() throws Exception {
        // Refresh or not doesn't matter - we don't try to refresh.
        testRequest.setRefresh(usually());
        cancelTaskCase((DummyAsyncBulkByPaginatedSearchAction action) -> action.refreshAndFinish(emptyList(), emptyList(), false));
        assertNull("No refresh was attempted", client.lastRefreshRequest.get());
    }

    /**
     * Tests that we can cancel the request during its throttling delay. This can't use {@link #cancelTaskCase(Consumer)} because it needs
     * to send the request un-canceled and cancel it at a specific time.
     */
    public void testCancelWhileDelayedAfterScrollResponse() throws Exception {
        String reason = randomSimpleString(random());

        /*
         * Replace the thread pool with one that will cancel the task as soon as anything is scheduled, which reindex tries to do when there
         * is a delay.
         */
        setupClient(new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                /*
                 * This is called twice:
                 * 1. To schedule the throttling. When that happens we immediately cancel the task.
                 * 2. After the task is canceled.
                 * Both times we use delegate to the standard behavior so the task is scheduled as expected so it can be cancelled and all
                 * that good stuff.
                 */
                if (delay.nanos() > 0) {
                    generic().execute(() -> taskManager.cancel(testTask, reason, () -> {}));
                }
                return super.schedule(command, delay, executor);
            }
        });

        boolean usePit = configurePitOrScroll();
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        boolean hasPaginationState = usually();
        if (hasPaginationState) {
            if (usePit) {
                action.setSearchAfterValues(new Object[] { "search_after" });
            } else {
                action.setScroll(scrollId());
            }
        }
        long total = randomIntBetween(0, Integer.MAX_VALUE);
        PaginatedHitSource.Response response = createPaginatedResponse(usePit, false, emptyList(), total, emptyList(), null, null);
        worker.rethrottle(1);
        simulatePaginatedResponse(action, System.nanoTime(), 1000, response, usePit);

        assertEquals(reason, listener.get(10, TimeUnit.SECONDS).getReasonCancelled());
        if (hasPaginationState && !usePit) {
            assertThat(client.scrollsCleared, contains(scrollId));
        }
    }

    private void cancelTaskCase(Consumer<DummyAsyncBulkByPaginatedSearchAction> testMe) throws Exception {
        cancelTaskCase(configurePitOrScroll(), testMe);
    }

    private void cancelTaskCase(boolean usePit, Consumer<DummyAsyncBulkByPaginatedSearchAction> testMe) throws Exception {
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        boolean hasPaginationState = usually();
        if (hasPaginationState) {
            if (usePit) {
                action.setSearchAfterValues(new Object[] { "search_after" });
            } else {
                action.setScroll(scrollId());
            }
        }
        String reason = randomSimpleString(random());
        taskManager.cancel(testTask, reason, () -> {});
        testMe.accept(action);
        assertEquals(reason, listener.get().getReasonCancelled());
        if (hasPaginationState && !usePit) {
            assertThat(client.scrollsCleared, contains(scrollId));
        }
    }

    public void testPaginatedSearchConsumableHitsResponseCanBeConsumedInChunks() {
        boolean usePit = configurePitOrScroll();
        List<PaginatedHitSource.BasicHit> hits = new ArrayList<>();
        int numberOfHits = randomIntBetween(0, 300);
        for (int i = 0; i < numberOfHits; i++) {
            hits.add(new PaginatedHitSource.BasicHit("idx", "id-" + i, -1));
        }
        final PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            usePit,
            false,
            emptyList(),
            hits.size(),
            hits,
            usePit ? null : "scrollid",
            usePit ? new Object[] { "search_after" } : null
        );
        final AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse response =
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return paginatedSearchResponse;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            });

        assertThat(response.remainingHits(), equalTo(numberOfHits));
        assertThat(response.hasRemainingHits(), equalTo(numberOfHits > 0));

        int totalConsumedHits = 0;
        while (response.hasRemainingHits()) {
            final int numberOfHitsToConsume;
            final List<? extends Hit> consumedHits;
            if (randomBoolean()) {
                numberOfHitsToConsume = numberOfHits - totalConsumedHits;
                consumedHits = response.consumeHits(response.remainingHits());
            } else {
                numberOfHitsToConsume = randomIntBetween(1, numberOfHits - totalConsumedHits);
                consumedHits = response.consumeHits(numberOfHitsToConsume);
            }

            assertThat(consumedHits.size(), equalTo(numberOfHitsToConsume));
            assertThat(consumedHits, equalTo(hits.subList(totalConsumedHits, totalConsumedHits + numberOfHitsToConsume)));
            totalConsumedHits += numberOfHitsToConsume;

            assertThat(response.remainingHits(), equalTo(numberOfHits - totalConsumedHits));
        }

        assertThat(response.consumeHits(response.remainingHits()).isEmpty(), equalTo(true));
    }

    /**
     * Exercises the window where {@link AbstractAsyncBulkByPaginatedSearchAction#prepareBulkRequest} has CAS'd
     * {@link AbstractAsyncBulkByPaginatedSearchAction#currentPaginatedSearchResponse} to {@code null} but has not yet restored the ref
     * after {@code maxDocs} consumed a partial batch. A subclass blocks inside {@code consumeHits} until {@code finishHim} runs so
     * {@code finishHim}'s {@code getAndSet} sees {@code null} and does not release unconsumed hits; the {@code requestFinishing}
     * checks in {@code prepareBulkRequest} / {@code sendBulkRequest} must release the batch slice and remaining hits when prepare
     * continues.
     */
    public void testPartialPaginatedSearchRequestFinishing() throws Exception {
        configurePitOrScroll(false);
        testRequest.setMaxDocs(1);
        CountingHit h0 = new CountingHit("0");
        CountingHit h1 = new CountingHit("1");
        CountingHit h2 = new CountingHit("2");
        for (CountingHit h : List.of(h0, h1, h2)) {
            h.setSource(new BytesArray("{}"), XContentType.JSON);
        }
        PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            false,
            false,
            emptyList(),
            3,
            List.of(h0, h1, h2),
            scrollId(),
            null
        );
        CountDownLatch firstConsumeReturnedFromSuper = new CountDownLatch(1);
        CountDownLatch resumePrepareAfterFinishHim = new CountDownLatch(1);
        AtomicInteger sendBulkInvocations = new AtomicInteger();
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse consumable =
            new PaginatedSearchConsumableHitsResponseGate(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return paginatedSearchResponse;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            }, firstConsumeReturnedFromSuper, resumePrepareAfterFinishHim);

        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected AbstractAsyncBulkByPaginatedSearchAction.RequestWrapper<?> buildRequest(Hit doc) {
                return AbstractAsyncBulkByPaginatedSearchAction.wrap(new IndexRequest().index("test").id(doc.getId()));
            }

            @Override
            void sendBulkRequest(BulkRequest request, Releasable releaseBatchHits, Runnable onSuccess) {
                sendBulkInvocations.incrementAndGet();
                super.sendBulkRequest(request, releaseBatchHits, onSuccess);
            }
        };
        action.setScroll(scrollId());
        action.setCurrentPaginatedSearchResponseForTests(consumable);

        Future<?> prepareFuture = threadPool.generic().submit(() -> action.prepareBulkRequest(System.nanoTime(), consumable));
        assertTrue(firstConsumeReturnedFromSuper.await(30, TimeUnit.SECONDS));
        try {
            action.finishHim(null);
            assertThat(listener.get(), notNullValue());
            assertThat(h0.releases.get(), equalTo(0));
            assertThat(h1.releases.get(), equalTo(0));
            assertThat(h2.releases.get(), equalTo(0));
        } finally {
            resumePrepareAfterFinishHim.countDown();
        }
        prepareFuture.get(30, TimeUnit.SECONDS);
        assertThat(h0.releases.get(), equalTo(1));
        assertThat(h1.releases.get(), equalTo(1));
        assertThat(h2.releases.get(), equalTo(1));
        // Terminal path must release hits without submitting bulk; without requestFinishing prepare reaches sendBulkRequest.
        assertThat(sendBulkInvocations.get(), equalTo(0));
    }

    public void testCopyRoutingPropagatesSliceRoutingProvenanceToWriteRequests() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();

        // the hit decides, so one request can write back plain routing and slices side by side
        IndexRequest routingRequest = new IndexRequest().index("test").id("2");
        action.copyRouting(
            AbstractAsyncBulkByPaginatedSearchAction.wrap(routingRequest),
            new PaginatedHitSource.BasicHit("test", "2", 1).setRouting("routing-value")
        );
        assertThat(routingRequest.routing(), equalTo("routing-value"));
        assertFalse(routingRequest.isRoutingFromSlice());

        IndexRequest indexRequest = new IndexRequest().index("test").id("1");
        DeleteRequest deleteRequest = new DeleteRequest("test", "1");
        PaginatedHitSource.BasicHit sliceHit = new PaginatedHitSource.BasicHit("test", "1", 1).setRouting("slice-1")
            .setRoutingFromSlice(true);
        action.copyRouting(AbstractAsyncBulkByPaginatedSearchAction.wrap(indexRequest), sliceHit);
        action.copyRouting(AbstractAsyncBulkByPaginatedSearchAction.wrap(deleteRequest), sliceHit);

        assertThat(indexRequest.routing(), equalTo("slice-1"));
        assertTrue(indexRequest.isRoutingFromSlice());
        assertThat(deleteRequest.routing(), equalTo("slice-1"));
        assertTrue(deleteRequest.isRoutingFromSlice());
    }

    /**
     * Complementary to {@link #testPartialPaginatedSearchRequestFinishing}: {@link AbstractAsyncBulkByPaginatedSearchAction#finishHim}
     * runs first and wins {@link AbstractAsyncBulkByPaginatedSearchAction#currentPaginatedSearchResponse}'s {@code getAndSet(null)},
     * releasing unconsumed hits.
     * A later {@link AbstractAsyncBulkByPaginatedSearchAction#prepareBulkRequest} for the same
     * {@link AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse} must lose
     * the {@code compareAndSet(asyncResponse, null)} race and return without consuming or releasing again.
     */
    public void testPrepareBulkRequestNoOpsWhenFinishHimAlreadyClaimedPaginatedSearchResponse() {
        configurePitOrScroll(false);
        CountingHit h0 = new CountingHit("0");
        CountingHit h1 = new CountingHit("1");
        CountingHit h2 = new CountingHit("2");
        for (CountingHit h : List.of(h0, h1, h2)) {
            h.setSource(new BytesArray("{}"), XContentType.JSON);
        }
        PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            false,
            false,
            emptyList(),
            3,
            List.of(h0, h1, h2),
            scrollId(),
            null
        );
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse consumable =
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return paginatedSearchResponse;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            });
        DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setScroll(scrollId());
        action.setCurrentPaginatedSearchResponseForTests(consumable);

        action.finishHim(null);
        assertThat(listener.isDone(), equalTo(true));

        action.prepareBulkRequest(System.nanoTime(), consumable);

        assertThat(h0.releases.get(), equalTo(1));
        assertThat(h1.releases.get(), equalTo(1));
        assertThat(h2.releases.get(), equalTo(1));
    }

    public void testPaginatedSearchConsumableHitsResponseErrorHandling() {
        boolean usePit = configurePitOrScroll();
        List<PaginatedHitSource.BasicHit> hits = new ArrayList<>();
        int numberOfHits = randomIntBetween(2, 300);
        for (int i = 0; i < numberOfHits; i++) {
            hits.add(new PaginatedHitSource.BasicHit("idx", "id-" + i, -1));
        }

        final PaginatedHitSource.Response paginatedSearchResponse = createPaginatedResponse(
            usePit,
            false,
            emptyList(),
            hits.size(),
            hits,
            usePit ? null : "scrollid",
            usePit ? new Object[] { "search_after" } : null
        );
        final AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse response =
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return paginatedSearchResponse;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {}
            });

        assertThat(response.remainingHits(), equalTo(numberOfHits));
        assertThat(response.hasRemainingHits(), equalTo(true));

        expectThrows(IllegalArgumentException.class, () -> response.consumeHits(-1));
        expectThrows(IllegalArgumentException.class, () -> response.consumeHits(numberOfHits + 1));

        if (randomBoolean()) {
            response.consumeHits(numberOfHits - 1);
            // Unable to consume more than remaining hits
            expectThrows(IllegalArgumentException.class, () -> response.consumeHits(response.remainingHits() + 1));
            response.consumeHits(1);
        } else {
            response.consumeHits(response.remainingHits());
        }

        expectThrows(IllegalArgumentException.class, () -> response.consumeHits(1));
    }

    public void testEnableScrollByDefault() {
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertThat(preparedSearchRequest.scroll(), notNullValue());
    }

    public void testEnableScrollWhenMaxDocsIsGreaterThenScrollSize() {
        testRequest.setMaxDocs(between(101, 1000));
        testRequest.getSearchRequest().source().size(100);

        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);

        assertThat(preparedSearchRequest.scroll(), notNullValue());
    }

    public void testDisableScrollWhenMaxDocsIsLessThenScrollSize() {
        testRequest.setMaxDocs(between(1, 100));
        testRequest.getSearchRequest().source().size(100);

        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);

        assertThat(preparedSearchRequest.scroll(), nullValue());
    }

    /**
     * Sliced bulk-by-paginated-search must retain scroll when {@code max_docs} is at most the batch size. Otherwise, the search has
     * {@code slice} with neither scroll nor point-in-time, which fails request validation.
     */
    public void testKeepScrollWhenMaxDocsAtMostScrollSizeButSliced() {
        configurePitOrScroll(false);
        testRequest.setMaxDocs(between(1, 100));
        testRequest.getSearchRequest().source().size(100);
        testRequest.getSearchRequest().source().slice(new SliceBuilder(IdFieldMapper.NAME, 0, 5));

        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);

        assertThat(preparedSearchRequest.scroll(), notNullValue());
    }

    public void testEnableScrollWhenProceedOnVersionConflict() {
        testRequest.setMaxDocs(between(1, 110));
        testRequest.getSearchRequest().source().size(100);
        testRequest.setAbortOnVersionConflict(false);

        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);

        assertThat(preparedSearchRequest.scroll(), notNullValue());
    }

    /**
     * When using PIT, verifies that the prepared search request disables scroll and sets {@code from} to zero.
     */
    public void testPrepareSearchRequestWithPITDisablesScrollAndSetsFromZero() {
        configurePitOrScroll(true);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertThat(preparedSearchRequest.scroll(), nullValue());
        assertEquals(0, preparedSearchRequest.source().from());
    }

    /**
     * When using PIT without a user-defined sort, verifies that the prepared search request uses shard doc order
     * ({@code _shard_doc}) for pagination.
     */
    public void testPrepareSearchRequestWithPITUsesShardDocSort() {
        configurePitOrScroll(true);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertThat(preparedSearchRequest.source().sorts(), hasSize(1));
        assertThat(preparedSearchRequest.source().sorts().getFirst(), instanceOf(FieldSortBuilder.class));
        assertEquals(
            FieldSortBuilder.SHARD_DOC_FIELD_NAME,
            ((FieldSortBuilder) preparedSearchRequest.source().sorts().getFirst()).getFieldName()
        );
    }

    /**
     * Remote clusters before 7.12 do not support {@code _shard_doc} sort. Use {@code _doc} instead for PIT pagination
     */
    public void testPrepareSearchRequestWithPITUsesDocSortWhenRemoteBefore712() {
        configurePitOrScroll(true);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(
            testRequest,
            false,
            false,
            false,
            Version.V_7_10_0
        );
        assertThat(preparedSearchRequest.source().sorts(), hasSize(1));
        assertThat(preparedSearchRequest.source().sorts().getFirst(), instanceOf(FieldSortBuilder.class));
        assertEquals(
            FieldSortBuilder.DOC_FIELD_NAME,
            ((FieldSortBuilder) preparedSearchRequest.source().sorts().getFirst()).getFieldName()
        );
    }

    /**
     * When using scroll without a user-defined sort, verifies that the prepared search request uses doc order
     * ({@code _doc}) for pagination.
     */
    public void testPrepareSearchRequestWithScrollUsesDocSort() {
        configurePitOrScroll(false);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertThat(preparedSearchRequest.source().sorts(), hasSize(1));
        assertThat(preparedSearchRequest.source().sorts().getFirst(), instanceOf(FieldSortBuilder.class));
        assertEquals("_doc", ((FieldSortBuilder) preparedSearchRequest.source().sorts().getFirst()).getFieldName());
    }

    /**
     * When using PIT with a user-defined sort, verifies that the prepared search request preserves the user's sort
     * instead of overriding it with shard doc order.
     */
    public void testPrepareSearchRequestPreservesUserSort() {
        configurePitOrScroll(true);
        testRequest.getSearchRequest().source().sort("timestamp");
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertThat(preparedSearchRequest.source().sorts(), hasSize(1));
        assertEquals("timestamp", ((FieldSortBuilder) preparedSearchRequest.source().sorts().getFirst()).getFieldName());
    }

    public void testPrepareSearchRequestEnablesAccurateTrackTotalHitsForPit() {
        configurePitOrScroll(true);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertEquals(Integer.valueOf(Integer.MAX_VALUE), preparedSearchRequest.source().trackTotalHitsUpTo());
    }

    public void testPrepareSearchRequestDoesNotSetTrackTotalHitsForScroll() {
        configurePitOrScroll(false);
        assertNull(testRequest.getSearchRequest().source().trackTotalHitsUpTo());
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertNull(preparedSearchRequest.source().trackTotalHitsUpTo());
    }

    public void testPrepareSearchRequestPreservesExplicitTrackTotalHits() {
        configurePitOrScroll(randomBoolean());
        int userTrackTotalHitsUpTo = randomIntBetween(1, 1000);
        testRequest.getSearchRequest().source().trackTotalHitsUpTo(userTrackTotalHitsUpTo);
        var preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(testRequest, false, false, false, null);
        assertEquals(Integer.valueOf(userTrackTotalHitsUpTo), preparedSearchRequest.source().trackTotalHitsUpTo());
    }

    /// PIT pagination tracks accurately on the first batch only, then disables tracking on follow-ups while still
    /// reporting the cached total in the response.
    public void testPitPaginatedHitSourceCachesTotalAndDisablesTrackOnSubsequentBatches() {
        configurePitOrScroll(true);
        SearchRequest preparedSearchRequest = AbstractAsyncBulkByPaginatedSearchAction.prepareSearchRequest(
            testRequest,
            false,
            false,
            false,
            null
        );
        AtomicReference<PaginatedHitSource.AsyncResponse> capturedAsyncResponse = new AtomicReference<>();
        AtomicReference<Exception> capturedFailure = new AtomicReference<>();
        ClientPitPaginatedHitSource paginatedHitSource = new ClientPitPaginatedHitSource(
            logger,
            buildTestBackoffPolicy(),
            threadPool,
            () -> {},
            capturedAsyncResponse::set,
            capturedFailure::set,
            new ParentTaskAssigningClient(client, localNode, testTask),
            preparedSearchRequest,
            new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
            new NoopCircuitBreaker("test"),
            "test_search_hits",
            () -> 0L
        );
        paginatedHitSource.start();
        assertNull("paginatedHitSource start should not fail", capturedFailure.get());

        // First batch inherits accurate tracking from prepareSearchRequest.
        SearchRequest firstRequest = client.lastSearch.get().request;
        assertEquals(Integer.valueOf(Integer.MAX_VALUE), firstRequest.source().trackTotalHitsUpTo());

        long totalHits = randomLongBetween(100L, 1_000_000L);
        SearchHit[] firstBatchHits = new SearchHit[] { new SearchHit(0, "id").sourceRef(new BytesArray("{}")) };
        firstBatchHits[0].sortValues(new Object[] { 0L }, new DocValueFormat[] { DocValueFormat.RAW });
        SearchHits firstSearchHits = new SearchHits(firstBatchHits, new TotalHits(totalHits, TotalHits.Relation.EQUAL_TO), 0);
        SearchResponse firstResponse = SearchResponseUtils.response(firstSearchHits).pointInTimeId(TEST_PIT_ID).shards(1, 1, 0).build();
        firstSearchHits.decRef();
        try {
            client.lastSearch.get().listener.onResponse(firstResponse);
            assertNotNull("first batch must be delivered", capturedAsyncResponse.get());
            assertEquals("first batch reports the accurate total", totalHits, capturedAsyncResponse.get().response().getTotalHits());
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(capturedAsyncResponse.get())
                .releaseRemainingHits();
            capturedAsyncResponse.set(null);
        } finally {
            firstResponse.decRef();
        }

        // After the first batch the cache is seeded, so the next request must drop track_total_hits.
        paginatedHitSource.requestNextBatch(TimeValue.ZERO);
        assertNull("next-batch request should not fail", capturedFailure.get());
        SearchRequest nextRequest = client.lastSearch.get().request;
        assertEquals(
            "subsequent PIT searches should disable track_total_hits to keep Max WAND active",
            Integer.valueOf(SearchContext.TRACK_TOTAL_HITS_DISABLED),
            nextRequest.source().trackTotalHitsUpTo()
        );
        assertNotSame("next request must not mutate the first-batch source", firstRequest.source(), nextRequest.source());
        assertEquals(
            "first-batch source remains accurate-tracking",
            Integer.valueOf(Integer.MAX_VALUE),
            firstRequest.source().trackTotalHitsUpTo()
        );

        // Server returns a null total when track_total_hits is disabled; the hit source must substitute the cache.
        SearchHits secondSearchHits = new SearchHits(new SearchHit[0], null, 0);
        SearchResponse secondResponse = SearchResponseUtils.response(secondSearchHits).pointInTimeId(TEST_PIT_ID).shards(1, 1, 0).build();
        secondSearchHits.decRef();
        try {
            client.lastSearch.get().listener.onResponse(secondResponse);
            assertNotNull("second batch must be delivered", capturedAsyncResponse.get());
            assertEquals(
                "subsequent batches must report the cached total instead of the placeholder",
                totalHits,
                capturedAsyncResponse.get().response().getTotalHits()
            );
            new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(capturedAsyncResponse.get())
                .releaseRemainingHits();
        } finally {
            secondResponse.decRef();
        }
    }

    /**
     * When using PIT, verifies that the action builds a {@link ClientPitPaginatedHitSource} as its paginated hit source.
     */
    public void testBuildPaginatedSearchResultSourceReturnsPitHitSource() {
        configurePitOrScroll(true);
        final AtomicReference<PaginatedHitSource> capturedSource = new AtomicReference<>();
        new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
                PaginatedHitSource result = super.buildPaginatedSearchResultSource(backoffPolicy, searchRequest);
                capturedSource.set(result);
                return result;
            }
        };
        assertThat(capturedSource.get(), instanceOf(ClientPitPaginatedHitSource.class));
    }

    /**
     * When using scroll, verifies that the action builds a {@link ClientScrollablePaginatedHitSource} as its paginated hit source.
     */
    public void testBuildPaginatedSearchResultSourceReturnsScrollHitSource() {
        configurePitOrScroll(false);
        final AtomicReference<PaginatedHitSource> capturedSource = new AtomicReference<>();
        new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
                PaginatedHitSource result = super.buildPaginatedSearchResultSource(backoffPolicy, searchRequest);
                capturedSource.set(result);
                return result;
            }
        };
        assertThat(capturedSource.get(), instanceOf(ClientScrollablePaginatedHitSource.class));
    }

    /**
     * When relocation is requested and a target node is available during scroll search, verifies that the task relocates
     * and returns {@link ResumeInfo.ScrollWorkerResumeInfo} with the scroll ID for resumption.
     */
    public void testNotifyDoneRelocatesWhenRequestedAndNodeAvailableWithScrollSearch() {
        configurePitOrScroll(false);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final String expectedScrollId = scrollId();
        final AtomicBoolean cleanedUp = new AtomicBoolean();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
                return new ClientScrollablePaginatedHitSource(
                    logger,
                    backoffPolicy,
                    threadPool,
                    worker::countSearchRetry,
                    this::onPaginatedSearchResponse,
                    this::finishHim,
                    new ParentTaskAssigningClient(client, localNode, testTask),
                    searchRequest,
                    new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
                    new NoopCircuitBreaker("test"),
                    "test_search_hits",
                    () -> 0L
                ) {
                    @Override
                    protected void cleanup(Runnable onCompletion) {
                        cleanedUp.set(true);
                        super.cleanup(onCompletion);
                    }
                };
            }
        };
        action.setScroll(expectedScrollId);

        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), 0, emptyList(), expectedScrollId, null);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called because it fetches more data");
                }
            }
        );

        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue(listener.isDone());
        final BulkByPaginatedSearchResponse response = listener.actionGet();
        assertTrue(response.getTaskResumeInfo().isPresent());
        final ResumeInfo resumeInfo = response.getTaskResumeInfo().get();
        assertNotNull(resumeInfo.worker());
        assertThat(resumeInfo.worker(), instanceOf(ResumeInfo.ScrollWorkerResumeInfo.class));
        final ResumeInfo.ScrollWorkerResumeInfo scrollResumeInfo = (ResumeInfo.ScrollWorkerResumeInfo) resumeInfo.worker();
        assertEquals(expectedScrollId, scrollResumeInfo.scrollId());
        assertNull(scrollResumeInfo.remoteVersion());
        assertThat(client.scrollsCleared, empty());
        assertTrue("local resources should be cleaned up during relocation", cleanedUp.get());
    }

    /**
     * When relocation is requested and a target node is available during PIT search, verifies that the task relocates
     * and returns {@link ResumeInfo.PitWorkerResumeInfo} with the PIT ID and search_after values for resumption.
     */
    public void testNotifyDoneRelocatesWhenRequestedAndNodeAvailableWithPITSearch() {
        configurePitOrScroll(true);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final Object[] expectedSearchAfter = new Object[] { "search_after" };
        final AtomicBoolean cleanedUp = new AtomicBoolean();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            protected PaginatedHitSource buildPaginatedSearchResultSource(BackoffPolicy backoffPolicy, SearchRequest searchRequest) {
                return new ClientPitPaginatedHitSource(
                    logger,
                    backoffPolicy,
                    threadPool,
                    worker::countSearchRetry,
                    this::onPaginatedSearchResponse,
                    this::finishHim,
                    new ParentTaskAssigningClient(client, localNode, testTask),
                    searchRequest,
                    new SearchContextKeepaliveDeadline(threadPool::absoluteTimeInMillis),
                    new NoopCircuitBreaker("test"),
                    "test_search_hits",
                    () -> 0L
                ) {
                    @Override
                    protected void cleanup(Runnable onCompletion) {
                        cleanedUp.set(true);
                        super.cleanup(onCompletion);
                    }
                };
            }
        };
        action.setSearchAfterValues(expectedSearchAfter);

        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(true, false, emptyList(), 0, emptyList(), null, expectedSearchAfter);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called because it fetches more data");
                }
            }
        );

        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue(listener.isDone());
        final BulkByPaginatedSearchResponse response = listener.actionGet();
        assertTrue(response.getTaskResumeInfo().isPresent());
        final ResumeInfo resumeInfo = response.getTaskResumeInfo().get();
        assertNotNull(resumeInfo.worker());
        assertThat(resumeInfo.worker(), instanceOf(ResumeInfo.PitWorkerResumeInfo.class));
        final ResumeInfo.PitWorkerResumeInfo pitResumeInfo = (ResumeInfo.PitWorkerResumeInfo) resumeInfo.worker();
        assertEquals(TEST_PIT_ID, pitResumeInfo.pitId());
        Assert.assertArrayEquals(expectedSearchAfter, pitResumeInfo.searchAfterValues());
        assertThat(client.scrollsCleared, empty());
        assertTrue("local resources should be cleaned up during relocation", cleanedUp.get());
    }

    /**
     * When relocation is requested but no target node is available during scroll search, verifies that the task
     * continues normally instead of relocating (asyncResponse.done() is called).
     */
    public void testNotifyDoneContinuesWhenRelocationRequestedButNoNodeWithScrollSearch() throws Exception {
        configurePitOrScroll(false);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> false);

        final String expectedScrollId = scrollId();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setScroll(expectedScrollId);

        final AtomicBoolean doneCalled = new AtomicBoolean();
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), 0, emptyList(), expectedScrollId, null);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    doneCalled.set(true);
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue("asyncResponse.done() should be called for normal flow", doneCalled.get());
    }

    /**
     * When relocation is requested but no target node is available during PIT search, verifies that the task
     * continues normally instead of relocating (asyncResponse.done() is called).
     */
    public void testNotifyDoneContinuesWhenRelocationRequestedButNoNodeWithPITSearch() throws Exception {
        configurePitOrScroll(true);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> false);

        final Object[] expectedSearchAfter = new Object[] { "search_after" };
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setSearchAfterValues(expectedSearchAfter);

        final AtomicBoolean doneCalled = new AtomicBoolean();
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(true, false, emptyList(), 0, emptyList(), null, expectedSearchAfter);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    doneCalled.set(true);
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue("asyncResponse.done() should be called for normal flow", doneCalled.get());
    }

    /**
     * When relocation is not requested during scroll search, verifies that the task ignores relocation and completes
     * normally (asyncResponse.done() is called).
     */
    public void testNotifyDoneIgnoresRelocationWhenNotRequestedWithScrollSearch() throws Exception {
        configurePitOrScroll(false);
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final String expectedScrollId = scrollId();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setScroll(expectedScrollId);

        final AtomicBoolean doneCalled = new AtomicBoolean();
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), 0, emptyList(), expectedScrollId, null);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    doneCalled.set(true);
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue("asyncResponse.done() should be called when relocation is not requested", doneCalled.get());
    }

    /**
     * When relocation is not requested during PIT search, verifies that the task ignores relocation and completes
     * normally (asyncResponse.done() is called).
     */
    public void testNotifyDoneIgnoresRelocationWhenNotRequestedWithPITSearch() throws Exception {
        configurePitOrScroll(true);
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final Object[] expectedSearchAfter = new Object[] { "search_after" };
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        action.setSearchAfterValues(expectedSearchAfter);

        final AtomicBoolean doneCalled = new AtomicBoolean();
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(true, false, emptyList(), 0, emptyList(), null, expectedSearchAfter);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    doneCalled.set(true);
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue("asyncResponse.done() should be called when relocation is not requested", doneCalled.get());
    }

    /**
     * When relocation is requested with a target node available during scroll search, verifies that remaining hits
     * in the response are consumed via onPaginatedSearchResponse before relocating; relocation does not happen while hits remain.
     */
    public void testNotifyDoneConsumesRemainingHitsBeforeRelocatingWithScrollSearch() {
        configurePitOrScroll(false);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final String expectedScrollId = scrollId();
        final AtomicBoolean onScrollResponseCalled = new AtomicBoolean();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            void onPaginatedSearchResponse(
                final long lastBatchStartTimeNS,
                final int lastBatchSizeToUse,
                final AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse asyncResponse
            ) {
                onScrollResponseCalled.set(true);
                // don't call super - continues ingesting and listener might complete before assertions
            }
        };
        action.setScroll(expectedScrollId);

        final List<Hit> hits = List.of(
            new PaginatedHitSource.BasicHit("index", "id-1", -1),
            new PaginatedHitSource.BasicHit("index", "id-2", -1)
        );
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(false, false, emptyList(), hits.size(), hits, expectedScrollId, null);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called when there are remaining hits to consume");
                }
            }
        );

        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertThat("should continue consuming remaining hits via onPaginatedSearchResponse", onScrollResponseCalled.get(), equalTo(true));
        assertThat("listener should not be done - relocation should not happen while hits remain", listener.isDone(), equalTo(false));
    }

    /**
     * When relocation is requested with a target node available during PIT search, verifies that remaining hits
     * in the response are consumed via onPaginatedSearchResponse before relocating; relocation does not happen while hits remain.
     */
    public void testNotifyDoneConsumesRemainingHitsBeforeRelocatingWithPITSearch() {
        configurePitOrScroll(true);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final Object[] expectedSearchAfter = new Object[] { "search_after" };
        final AtomicBoolean onScrollResponseCalled = new AtomicBoolean();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction() {
            @Override
            void onPaginatedSearchResponse(
                final long lastBatchStartTimeNS,
                final int lastBatchSizeToUse,
                final AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse asyncResponse
            ) {
                onScrollResponseCalled.set(true);
                // don't call super - continues ingesting and listener might complete before assertions
            }
        };
        action.setSearchAfterValues(expectedSearchAfter);

        final List<Hit> hits = List.of(
            new PaginatedHitSource.BasicHit("index", "id-1", -1),
            new PaginatedHitSource.BasicHit("index", "id-2", -1)
        );
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(true, false, emptyList(), hits.size(), hits, null, expectedSearchAfter);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called when there are remaining hits to consume");
                }
            }
        );

        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertThat("should continue consuming remaining hits via onPaginatedSearchResponse", onScrollResponseCalled.get(), equalTo(true));
        assertThat("listener should not be done - relocation should not happen while hits remain", listener.isDone(), equalTo(false));
    }

    /**
     * When PIT relocation is requested but search_after values are missing (the action has no pagination state),
     * verifies that an {@link IllegalStateException} is thrown with an appropriate message.
     */
    public void testNotifyDoneRelocationWithPITFailsWhenSearchAfterMissing() {
        configurePitOrScroll(true);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction();
        // The source has a next page, so relocation is reached, but the response carries no search_after values to resume from.
        action.setSearchAfterValues(new Object[] { "search_after" });
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return createPaginatedResponse(true, false, emptyList(), 0, emptyList(), null, null);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called");
                }
            }
        );

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> action.notifyDone(System.nanoTime(), asyncResponse, 0));
        assertThat(e.getMessage(), containsString("PIT relocation requires search_after values from the last hit"));
    }

    public void testComputeRelocationCooldownNanosUsesMinimum() {
        // when shutdown timeout / 2 < 5s, use 5s
        final TimeValue timeout = TimeValue.timeValueSeconds(between(0, 9));
        assertThat(computeRelocationCooldownNanos(timeout), equalTo(TimeUnit.SECONDS.toNanos(5)));
    }

    public void testComputeRelocationCooldownNanosUsesTimeout() {
        // when shutdown timeout is `5s <= timeout / 2 <= 30s, use timeout / 2
        final TimeValue timeout = TimeValue.timeValueSeconds(between(10, 60));
        final long timeoutDividedByHalf = timeout.nanos() / 2;
        assertThat(computeRelocationCooldownNanos(timeout), equalTo(timeoutDividedByHalf));
    }

    public void testComputeRelocationCooldownNanosUsesMaximum() {
        // 61 since it's the first value to go above 30s if divided by 2
        final long timeoutNanos = randomLongBetween(TimeUnit.SECONDS.toNanos(61), Long.MAX_VALUE);
        // When shutdown timeout / 2 > 30s, cap at 30s
        assertThat(computeRelocationCooldownNanos(TimeValue.timeValueNanos(timeoutNanos)), equalTo(TimeUnit.SECONDS.toNanos(30)));
    }

    public void testNotifyDoneSkipsReRelocationForRecentlyRelocatedTask() {
        // Re-register with a relocated task
        taskManager.unregister(testTask);
        testRequest.setResumeInfo(
            new ResumeInfo(
                new ResumeInfo.RelocationOrigin(new TaskId(randomAlphaOfLength(5), randomNonNegativeLong()), randomNonNegativeLong()),
                randomResumeInfo(),
                null
            )
        );
        testTask = (BulkByPaginatedSearchTask) taskManager.register("don'tcare", "hereeither", testRequest);
        testTask.setWorker(testRequest.getRequestsPerSecond(), null);
        worker = testTask.getWorkerState();
        assertTrue(testTask.isRelocatedTask());

        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(TimeValue.timeValueHours(1));
        final String nextScrollId = scrollId();
        action.setScroll(nextScrollId);

        final AtomicBoolean doneCalled = new AtomicBoolean();
        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return new PaginatedHitSource.Response(false, emptyList(), 0, emptyList(), nextScrollId);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    doneCalled.set(true);
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue("asyncResponse.done() should be called because re-relocation was skipped", doneCalled.get());
    }

    public void testNotifyDoneAllowsRelocationForOldRelocatedTask() {
        // unregister unused task for test, just for cleanliness
        taskManager.unregister(testTask);

        final BulkByPaginatedSearchTask.Status status = randomStatus();

        final WorkerBulkByPaginatedSearchTaskState workerState = mock(WorkerBulkByPaginatedSearchTaskState.class);
        when(workerState.hasNodeToRelocateTo()).thenReturn(true);
        when(workerState.getStatus()).thenReturn(status);

        final BulkByPaginatedSearchTask task = mock(BulkByPaginatedSearchTask.class);
        when(task.getStartTimeNanos()).thenReturn(System.nanoTime() - TimeUnit.SECONDS.toNanos(randomIntBetween(5, 100)));
        when(task.getWorkerState()).thenReturn(workerState);
        when(task.isWorker()).thenReturn(true);
        when(task.isRelocationRequested()).thenReturn(true);
        when(task.isRelocatedTask()).thenReturn(true);
        when(task.relocationOrigin()).thenReturn(
            new ResumeInfo.RelocationOrigin(new TaskId(randomAlphaOfLength(5), randomNonNegativeLong()), randomNonNegativeLong())
        );
        when(task.getStatus()).thenReturn(status);

        final String expectedScrollId = scrollId();
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(task, TimeValue.ZERO);
        action.setScroll(expectedScrollId);

        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return new PaginatedHitSource.Response(false, emptyList(), 0, emptyList(), scrollId);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called because relocation should proceed");
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue(listener.isDone());
        final BulkByPaginatedSearchResponse response = listener.actionGet();
        assertTrue(response.getTaskResumeInfo().isPresent());
    }

    public void testNotifyDoneCooldownDoesNotApplyToNonRelocatedTask() {
        // Use a non-relocated task (the default testTask has null relocationOrigin)
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);

        final String expectedScrollId = scrollId();
        // Large cooldown, but task is not relocated so it should not apply
        final DummyAsyncBulkByPaginatedSearchAction action = new DummyAsyncBulkByPaginatedSearchAction(TimeValue.timeValueHours(1));
        action.setScroll(expectedScrollId);

        final var asyncResponse = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return new PaginatedHitSource.Response(false, emptyList(), 0, emptyList(), scrollId);
                }

                @Override
                public void done(final TimeValue extraKeepAlive) {
                    fail("done() should not be called because relocation should proceed");
                }
            }
        );
        action.notifyDone(System.nanoTime(), asyncResponse, 0);

        assertTrue(listener.isDone());
        final BulkByPaginatedSearchResponse response = listener.actionGet();
        assertTrue(response.getTaskResumeInfo().isPresent());
    }

    private class DummyAsyncBulkByPaginatedSearchAction extends AbstractAsyncBulkByPaginatedSearchAction<
        DummyAbstractBulkByPaginatedSearchRequest,
        DummyTransportAsyncBulkByPaginatedSearchAction> {

        DummyAsyncBulkByPaginatedSearchAction() {
            this(testTask, TimeValue.ZERO);
        }

        DummyAsyncBulkByPaginatedSearchAction(TimeValue timeout) {
            this(testTask, timeout);
        }

        DummyAsyncBulkByPaginatedSearchAction(BulkByPaginatedSearchTask task, TimeValue maxTaskShutdownGracePeriod) {
            this(task, maxTaskShutdownGracePeriod, NoopCircuitBreaker.INSTANCE, "test_bulk_batch");
        }

        DummyAsyncBulkByPaginatedSearchAction(
            BulkByPaginatedSearchTask task,
            TimeValue maxTaskShutdownGracePeriod,
            CircuitBreaker circuitBreaker,
            String bulkBreakerLabel
        ) {
            super(
                task,
                randomBoolean(),
                randomBoolean(),
                randomBoolean(),
                AsyncBulkByPaginatedSearchActionTests.this.logger,
                new ParentTaskAssigningClient(client, localNode, testTask),
                client.threadPool(),
                testRequest,
                listener,
                null,
                null,
                null,
                randomFrom(BulkByPaginatedSearchSearchContextMetrics.TaskKind.values()),
                false,
                maxTaskShutdownGracePeriod,
                AsyncBulkByPaginatedSearchActionTests.this.reindexSettings,
                circuitBreaker,
                bulkBreakerLabel,
                "test_search_hits"
            );
        }

        @Override
        protected AbstractAsyncBulkByPaginatedSearchAction.RequestWrapper<?> buildRequest(Hit doc) {
            throw new UnsupportedOperationException("Use another override to test this.");
        }
    }

    /**
     * An extension to {@linkplain DummyAsyncBulkByPaginatedSearchAction} that uses a 0 delaying backoff policy.
     */
    private class DummyActionWithoutBackoff extends DummyAsyncBulkByPaginatedSearchAction {
        @Override
        BackoffPolicy buildBackoffPolicy() {
            return buildTestBackoffPolicy();
        }
    }

    private BackoffPolicy buildTestBackoffPolicy() {
        // Force a backoff time of 0 to prevent sleeping
        return constantBackoff(timeValueMillis(0), testRequest.getMaxRetries());
    }

    private static class DummyTransportAsyncBulkByPaginatedSearchAction extends TransportAction<
        DummyAbstractBulkByPaginatedSearchRequest,
        BulkByPaginatedSearchResponse> {

        protected DummyTransportAsyncBulkByPaginatedSearchAction(String actionName, ActionFilters actionFilters, TaskManager taskManager) {
            super(actionName, actionFilters, taskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        }

        @Override
        protected void doExecute(
            Task task,
            DummyAbstractBulkByPaginatedSearchRequest request,
            ActionListener<BulkByPaginatedSearchResponse> listener
        ) {
            // no-op
        }
    }

    private static class DummyAbstractBulkByPaginatedSearchRequest extends AbstractBulkByPaginatedSearchRequest<
        DummyAbstractBulkByPaginatedSearchRequest> {

        DummyAbstractBulkByPaginatedSearchRequest(SearchRequest searchRequest) {
            super(searchRequest, true);
        }

        @Override
        public DummyAbstractBulkByPaginatedSearchRequest forSlice(
            TaskId slicingTask,
            SearchRequest slice,
            int totalSlices,
            int activeSlices
        ) {
            // Building the request with defaults resets its search source, so the slice is copied back on.
            SliceBuilder sliceBuilder = slice.source().slice();
            DummyAbstractBulkByPaginatedSearchRequest sliced = new DummyAbstractBulkByPaginatedSearchRequest(slice);
            sliced.getSearchRequest().source().slice(sliceBuilder);
            return doForSlice(sliced, slicingTask, totalSlices, activeSlices);
        }

        @Override
        protected DummyAbstractBulkByPaginatedSearchRequest self() {
            return this;
        }
    }

    private class MyMockClient extends FilterClient {
        private final List<String> scrollsCleared = new ArrayList<>();
        private final AtomicInteger bulksAttempts = new AtomicInteger();
        private final AtomicReference<BulkRequest> lastBulk = new AtomicReference<>();
        private final AtomicInteger searchAttempts = new AtomicInteger();
        private final AtomicInteger scrollAttempts = new AtomicInteger();
        private final AtomicReference<RefreshRequest> lastRefreshRequest = new AtomicReference<>();
        /**
         * Last search attempt that wasn't rejected outright.
         */
        private final AtomicReference<RequestAndListener<SearchRequest, SearchResponse>> lastSearch = new AtomicReference<>();
        /**
         * Last scroll attempt that wasn't rejected outright.
         */
        private final AtomicReference<RequestAndListener<SearchScrollRequest, SearchResponse>> lastScroll = new AtomicReference<>();
        /**
         * Set of all scrolls we've already used. Used to check that we don't reuse the same request twice.
         */
        private final Set<SearchScrollRequest> usedScolls = synchronizedSet(newSetFromMap(new IdentityHashMap<>()));

        /** Every bulk request received, including retries, in the order they arrived. */
        private final List<BulkRequest> bulks = Collections.synchronizedList(new ArrayList<>());
        /** Runs when a bulk request arrives, before it is answered. */
        private volatile Consumer<BulkRequest> bulkObserver = bulk -> {};
        /** The exception to answer the n-th bulk request (counting from 1) with, or null to answer it normally. */
        private volatile IntFunction<Exception> bulkFailure = attempt -> null;

        private int bulksToReject = 0;
        private int searchesToReject = 0;
        private int scrollsToReject = 0;

        MyMockClient(Client in) {
            super(in);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> responseActionListener
        ) {
            if (false == expectedHeaders.equals(threadPool().getThreadContext().getHeaders())) {
                responseActionListener.onFailure(
                    new RuntimeException("Expected " + expectedHeaders + " but got " + threadPool().getThreadContext().getHeaders())
                );
                return;
            }

            if (request instanceof ClearScrollRequest) {
                assertEquals(TaskId.EMPTY_TASK_ID, request.getParentTask());
            } else {
                assertEquals(taskId, request.getParentTask());
            }
            if (request instanceof RefreshRequest) {
                lastRefreshRequest.set((RefreshRequest) request);
                responseActionListener.onResponse(null);
                return;
            }
            if (request instanceof SearchRequest) {
                if (searchAttempts.incrementAndGet() <= searchesToReject) {
                    responseActionListener.onFailure(wrappedRejectedException());
                    return;
                }
                lastSearch.set(new RequestAndListener<>((SearchRequest) request, (ActionListener<SearchResponse>) responseActionListener));
                return;
            }
            if (request instanceof SearchScrollRequest scroll) {
                boolean newRequest = usedScolls.add(scroll);
                assertTrue("We can't reuse scroll requests", newRequest);
                if (scrollAttempts.incrementAndGet() <= scrollsToReject) {
                    responseActionListener.onFailure(wrappedRejectedException());
                    return;
                }
                lastScroll.set(new RequestAndListener<>(scroll, (ActionListener<SearchResponse>) responseActionListener));
                return;
            }
            if (request instanceof ClearScrollRequest clearScroll) {
                scrollsCleared.addAll(clearScroll.getScrollIds());
                responseActionListener.onResponse((Response) new ClearScrollResponse(true, clearScroll.getScrollIds().size()));
                return;
            }
            if (request instanceof BulkRequest bulk) {
                lastBulk.set(bulk);
                bulks.add(bulk);
                bulkObserver.accept(bulk);
                Exception failure = bulkFailure.apply(bulks.size());
                if (failure != null) {
                    responseActionListener.onFailure(failure);
                    return;
                }
                int toReject;
                if (bulksAttempts.incrementAndGet() > bulksToReject) {
                    toReject = -1;
                } else {
                    toReject = randomIntBetween(0, bulk.requests().size() - 1);
                }
                BulkItemResponse[] responses = new BulkItemResponse[bulk.requests().size()];
                for (int i = 0; i < bulk.requests().size(); i++) {
                    DocWriteRequest<?> item = bulk.requests().get(i);
                    DocWriteResponse response;
                    ShardId shardId = new ShardId(new Index(item.index(), "uuid"), 0);
                    if (item instanceof IndexRequest index) {
                        response = new IndexResponse(
                            shardId,
                            index.id() == null ? "dummy_id" : index.id(),
                            randomInt(20),
                            randomIntBetween(1, 16),
                            randomIntBetween(0, Integer.MAX_VALUE),
                            true
                        );
                    } else if (item instanceof UpdateRequest update) {
                        response = new UpdateResponse(
                            shardId,
                            update.id(),
                            randomNonNegativeLong(),
                            randomIntBetween(1, Integer.MAX_VALUE),
                            randomIntBetween(0, Integer.MAX_VALUE),
                            Result.CREATED
                        );
                    } else if (item instanceof DeleteRequest delete) {
                        response = new DeleteResponse(
                            shardId,
                            delete.id(),
                            randomInt(20),
                            randomIntBetween(1, 16),
                            randomIntBetween(0, Integer.MAX_VALUE),
                            true
                        );
                    } else {
                        throw new RuntimeException("Unknown request:  " + item);
                    }
                    if (i == toReject) {
                        responses[i] = BulkItemResponse.failure(
                            i,
                            item.opType(),
                            new Failure(response.getIndex(), response.getId(), new EsRejectedExecutionException())
                        );
                    } else {
                        responses[i] = BulkItemResponse.success(i, item.opType(), response);
                    }
                }
                responseActionListener.onResponse((Response) new BulkResponse(responses, 1));
                return;
            }
            super.doExecute(action, request, responseActionListener);
        }

        private Exception wrappedRejectedException() {
            Exception e = new EsRejectedExecutionException();
            int wraps = randomIntBetween(0, 4);
            for (int i = 0; i < wraps; i++) {
                switch (randomIntBetween(0, 2)) {
                    case 0 -> {
                        e = new SearchPhaseExecutionException("test", "test failure", e, List.of());
                        continue;
                    }
                    case 1 -> {
                        e = new ReduceSearchPhaseException("test", "test failure", e, List.of());
                        continue;
                    }
                    case 2 -> {
                        e = new ElasticsearchException(e);
                        continue;
                    }
                }
            }
            return e;
        }
    }

    private static class RequestAndListener<Request extends ActionRequest, Response> {
        private final Request request;
        private final ActionListener<Response> listener;

        RequestAndListener(Request request, ActionListener<Response> listener) {
            this.request = request;
            this.listener = listener;
        }
    }

    private static final int DOC_SOURCE_BYTES = 990;

    /** Fits three docs of {@link #DOC_SOURCE_BYTES} bytes, since each entry costs its source plus 50 bytes of overhead. */
    private static final long THREE_DOC_BUDGET = ByteSizeValue.ofKb(3).getBytes();

    private ClusterSettings bulkClusterSettings;

    private void useBulkBudget(long budgetInBytes) {
        useBulkBudget(budgetInBytes, ByteSizeValue.ofGb(1));
    }

    private void useBulkBudget(long budgetInBytes, ByteSizeValue coordinatingLimit) {
        useBulkSettings(bulkSizeSettings(budgetInBytes), coordinatingLimit, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
    }

    /**
     * Builds the settings the way the plugin does, with the cluster-wide value from {@code nodeSettings} and the project value from
     * {@link #bulkClusterState}. The cluster service is a mock because only its settings and its state are read, and a real one would
     * need a thread pool and a master service to change the state.
     */
    private void useBulkSettings(Settings nodeSettings, ByteSizeValue coordinatingLimit, ProjectResolver projectResolver) {
        bulkClusterSettings = new ClusterSettings(
            nodeSettings,
            Set.of(
                ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING,
                ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING,
                ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING
            )
        );
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(bulkClusterSettings);
        when(clusterService.state()).thenAnswer(invocation -> bulkClusterState.get());
        reindexSettings = new ReindexSettings(
            clusterService,
            new IndexingPressure(Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), coordinatingLimit).build()),
            projectResolver
        );
    }

    private final AtomicReference<ClusterState> bulkClusterState = new AtomicReference<>(ClusterState.EMPTY_STATE);

    private void putProjectBulkSize(ProjectId projectId, ByteSizeValue size) {
        final var registry = ProjectStateRegistry.builder(bulkClusterState.get())
            .putProjectSettings(
                projectId,
                Settings.builder().put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), size.getStringRep()).build()
            )
            .build();
        bulkClusterState.set(ClusterState.builder(bulkClusterState.get()).putCustom(ProjectStateRegistry.TYPE, registry).build());
    }

    private static Settings bulkSizeSettings(long budgetInBytes) {
        return Settings.builder()
            .put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), ByteSizeValue.ofBytes(budgetInBytes).getStringRep())
            .build();
    }

    /**
     * A page of hits with the given source sizes, the ids {@code id-0}, {@code id-1} and so on, and whether the action asked for the next
     * page and with what delay. A reserved page carries a charge that is released once the page is used up.
     */
    private record SplitPage(
        List<CountingHit> hits,
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse consumable,
        AtomicInteger chargeReleases,
        AtomicReference<TimeValue> nextPageDelay
    ) {
        List<String> ids() {
            return hits.stream().map(PaginatedHitSource.BasicHit::getId).toList();
        }

        void assertEveryHitReleasedOnce() {
            for (CountingHit hit : hits) {
                assertThat("releases of " + hit.getId(), hit.releases.get(), equalTo(1));
            }
        }
    }

    private SplitPage page(boolean reserved, String scrollIdOrNull, int... sourceBytes) {
        final List<CountingHit> hits = new ArrayList<>();
        for (int i = 0; i < sourceBytes.length; i++) {
            CountingHit hit = new CountingHit("id-" + i);
            hit.setSource(new BytesArray(new byte[sourceBytes[i]]), XContentType.JSON);
            hits.add(hit);
        }
        final var response = createPaginatedResponse(false, false, emptyList(), hits.size(), hits, scrollIdOrNull, null);
        final var chargeReleases = new AtomicInteger();
        if (reserved) {
            response.setBodyReleasable(chargeReleases::incrementAndGet);
        }
        final var nextPageDelay = new AtomicReference<TimeValue>();
        final var consumable = new AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse(
            new PaginatedHitSource.AsyncResponse() {
                @Override
                public PaginatedHitSource.Response response() {
                    return response;
                }

                @Override
                public void done(TimeValue extraKeepAlive) {
                    nextPageDelay.set(extraKeepAlive);
                }
            }
        );
        return new SplitPage(hits, consumable, chargeReleases, nextPageDelay);
    }

    private SplitPage page(int hitCount, int sourceBytesEach) {
        final int[] sizes = new int[hitCount];
        Arrays.fill(sizes, sourceBytesEach);
        return page(false, null, sizes);
    }

    private SplitPage reservedPage(int hitCount, int sourceBytesEach) {
        final int[] sizes = new int[hitCount];
        Arrays.fill(sizes, sourceBytesEach);
        return page(true, null, sizes);
    }

    /**
     * Tracks the bytes held on the breaker and trips on the given reservation (counting from 1), if any.
     */
    private static class CountingBreaker extends NoopCircuitBreaker {
        private final AtomicLong used = new AtomicLong();
        private final AtomicInteger reservations = new AtomicInteger();
        private final int tripOnReservation;

        CountingBreaker(int tripOnReservation) {
            super("test");
            this.tripOnReservation = tripOnReservation;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (reservations.incrementAndGet() == tripOnReservation) {
                throw new CircuitBreakingException("test trip", bytes, 0, Durability.TRANSIENT);
            }
            used.addAndGet(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used.addAndGet(bytes);
        }

        @Override
        public long getUsed() {
            return used.get();
        }
    }

    /**
     * An action that writes every hit as an index request, or as a delete request, except the hits {@code accepts} rejects or the
     * {@code script} turns into a noop. Bulk retries don't wait.
     */
    private class PageAction extends DummyAsyncBulkByPaginatedSearchAction {
        private final Predicate<Hit> accepts;
        private final BiFunction<RequestWrapper<?>, Hit, RequestWrapper<?>> script;
        private final boolean deletes;

        PageAction(
            CircuitBreaker breaker,
            Predicate<Hit> accepts,
            BiFunction<RequestWrapper<?>, Hit, RequestWrapper<?>> script,
            boolean deletes
        ) {
            super(testTask, TimeValue.ZERO, breaker, "test_bulk_batch");
            this.accepts = accepts;
            this.script = script;
            this.deletes = deletes;
        }

        PageAction() {
            this(NoopCircuitBreaker.INSTANCE, hit -> true, (request, hit) -> request, false);
        }

        PageAction(CircuitBreaker breaker) {
            this(breaker, hit -> true, (request, hit) -> request, false);
        }

        PageAction(Predicate<Hit> accepts) {
            this(NoopCircuitBreaker.INSTANCE, accepts, (request, hit) -> request, false);
        }

        PageAction(BiFunction<RequestWrapper<?>, Hit, RequestWrapper<?>> script) {
            this(NoopCircuitBreaker.INSTANCE, hit -> true, script, false);
        }

        static PageAction deleting(AsyncBulkByPaginatedSearchActionTests test) {
            return test.new PageAction(NoopCircuitBreaker.INSTANCE, hit -> true, (request, hit) -> request, true);
        }

        @Override
        BackoffPolicy buildBackoffPolicy() {
            return buildTestBackoffPolicy();
        }

        @Override
        protected boolean accept(Hit doc) {
            return accepts.test(doc);
        }

        @Override
        public BiFunction<RequestWrapper<?>, Hit, RequestWrapper<?>> buildScriptApplier() {
            // Called by the superclass constructor, before the fields of this class are set
            return (request, hit) -> script.apply(request, hit);
        }

        @Override
        protected RequestWrapper<?> buildRequest(Hit doc) {
            if (deletes) {
                return wrap(new DeleteRequest("test", doc.getId()));
            }
            return wrap(new IndexRequest("test").id(doc.getId()).source(doc.getSource(), doc.getXContentType()));
        }
    }

    private void runPage(DummyAsyncBulkByPaginatedSearchAction action, SplitPage page) {
        action.onPaginatedSearchResponse(System.nanoTime(), 0, page.consumable());
    }

    private List<Integer> bulkEntryCounts() {
        return client.bulks.stream().map(bulk -> bulk.requests().size()).toList();
    }

    private List<String> writtenIds() {
        return client.bulks.stream().flatMap(bulk -> bulk.requests().stream()).map(DocWriteRequest::id).toList();
    }

    private Exception awaitFailure() {
        return expectThrows(ExecutionException.class, () -> listener.get(30, TimeUnit.SECONDS));
    }

    /**
     * Assert a page that fits the fixed 16mb budget of the no-arg settings is sent as a single bulk and counts as one batch.
     */
    public void testPageWithinTheFixedBudgetIsSentAsOneBulk() {
        final int hitCount = between(1, 30);
        final var page = page(hitCount, between(1, 1000));

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(hitCount)));
        assertThat(status.getBatches(), equalTo(1));
        assertThat(status.getCreated(), equalTo((long) hitCount));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert the default leaves a page whole, so it goes as one bulk even when it is bigger than half of the coordinating limit.
     */
    public void testDefaultDisablesSplittingAndSendsOneBulkPerPage() {
        useBulkSettings(Settings.EMPTY, ByteSizeValue.ofKb(6), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        final int hitCount = between(5, 20);
        final var page = page(hitCount, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(hitCount)));
        assertThat(status.getBatches(), equalTo(1));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert a project's value splits its pages when the cluster value leaves splitting off.
     */
    public void testPageSplitsAtProjectBudget() {
        final ProjectId projectId = randomUniqueProjectId();
        useBulkSettings(Settings.EMPTY, ByteSizeValue.ofGb(1), TestProjectResolvers.singleProject(projectId));
        putProjectBulkSize(projectId, ByteSizeValue.ofBytes(THREE_DOC_BUDGET));
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 1)));
        assertThat(writtenIds(), equalTo(page.ids()));
    }

    /**
     * Assert a request value below the setting splits the page into smaller bulks than the setting would.
     */
    public void testPageSplitsAtRequestBudgetBelowSetting() {
        useBulkBudget(THREE_DOC_BUDGET);
        testRequest.setBulkMaxSize(ByteSizeValue.ofKb(2));
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(2, 2, 2, 2, 2)));
        assertThat(writtenIds(), equalTo(page.ids()));
    }

    /**
     * Assert a slice worker splits at the full request value, not at that value divided between the slices.
     */
    public void testSliceWorkerUsesFullRequestBudget() {
        useBulkSettings(Settings.EMPTY, ByteSizeValue.ofGb(1), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        testRequest.setBulkMaxSize(ByteSizeValue.ofBytes(THREE_DOC_BUDGET));
        final int totalSlices = between(2, 5);
        final var sliceSearch = new SearchRequest().source(new SearchSourceBuilder().slice(new SliceBuilder(0, totalSlices)));
        testRequest = testRequest.forSlice(TaskId.EMPTY_TASK_ID, sliceSearch, totalSlices, totalSlices);
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 1)));
    }

    /**
     * Assert a request value above half of the coordinating limit is clamped to that half, so the page splits at the ceiling.
     */
    public void testRequestBudgetIsClampedOnSmallerCeiling() {
        useBulkSettings(Settings.EMPTY, ByteSizeValue.ofKb(6), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        testRequest.setBulkMaxSize(ByteSizeValue.ofKb(between(4, 64)));
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 1)));
    }

    /**
     * Assert a project value of -1 sends the page as one bulk even though the cluster value would split it.
     */
    public void testProjectMinusOneSendsOneBulkDespiteClusterBudget() {
        final ProjectId projectId = randomUniqueProjectId();
        useBulkSettings(bulkSizeSettings(THREE_DOC_BUDGET), ByteSizeValue.ofGb(1), TestProjectResolvers.singleProject(projectId));
        putProjectBulkSize(projectId, ByteSizeValue.MINUS_ONE);
        final int hitCount = between(5, 20);
        final var page = page(hitCount, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(hitCount)));
    }

    /**
     * Assert a page of ten 990 byte docs with a 3 KB budget is sent as four bulks that carry each doc once, in order.
     */
    public void testPageIsSplitIntoBulksThatCarryEachDocOnceInOrder() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 1)));
        assertThat(writtenIds(), equalTo(page.ids()));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert a doc over the budget is sent in a bulk of its own when it comes first.
     */
    public void testFirstDocOverTheBudgetGoesAlone() {
        final int budget = between(1000, 5000);
        useBulkBudget(budget);
        final int small = between(1, 100);
        final var page = page(false, null, budget + between(1, 1000), small, small);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(1, 2)));
        assertThat(writtenIds(), equalTo(page.ids()));
    }

    /**
     * Assert a small doc followed by a doc over the budget gives two bulks, so the large doc doesn't join the small one.
     */
    public void testSmallDocFollowedByDocOverTheBudgetGivesTwoBulks() {
        final int budget = between(1000, 5000);
        useBulkBudget(budget);
        final var page = page(false, null, between(1, 100), budget + between(1, 1000));

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(1, 1)));
        assertThat(writtenIds(), equalTo(page.ids()));
    }

    /**
     * Assert a budget below every doc sends one doc per bulk and the job still ends with every doc written.
     */
    public void testBudgetBelowEveryDocSendsOneDocPerBulkAndTheJobEnds() {
        final int hitCount = between(2, 10);
        useBulkBudget(between(1, 100));
        final var page = page(hitCount, between(200, 500));

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(Collections.nCopies(hitCount, 1)));
        assertThat(status.getCreated(), equalTo((long) hitCount));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert delete-by-query sends one bulk per page at the fixed 16mb budget of the no-arg settings, because a delete carries no source.
     */
    public void testDeletesOfAPageAreSentAsOneBulkAtTheFixedBudget() {
        final int hitCount = between(1, 200);
        final var page = page(hitCount, between(1, 1000));

        runPage(PageAction.deleting(this), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(hitCount)));
        assertThat(status.getDeleted(), equalTo((long) hitCount));
    }

    /**
     * Assert a tiny budget splits deletes, which cost 50 bytes each, while keeping every id once and in order.
     */
    public void testTinyBudgetSplitsDeletesWithoutLosingAny() {
        useBulkBudget(150);
        final var page = page(7, between(1, 1000));

        runPage(PageAction.deleting(this), page);

        final var status = safeGet(listener).getStatus();
        assertThat(client.bulks.size(), greaterThan(1));
        for (BulkRequest bulk : client.bulks) {
            assertThat(bulk.estimatedSizeInBytes(), lessThanOrEqualTo(150L));
        }
        assertThat(writtenIds(), equalTo(page.ids()));
        assertThat(status.getDeleted(), equalTo(7L));
    }

    /**
     * Assert a script that noops alternate docs runs once per hit when the page is split, and noops plus created account for every hit.
     */
    public void testScriptRunsOncePerHitWhenAPageWithNoopsIsSplit() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var page = page(10, DOC_SOURCE_BYTES);
        final Map<String, AtomicInteger> scriptRuns = new ConcurrentHashMap<>();
        final AtomicInteger noops = new AtomicInteger();
        final var action = new PageAction((request, hit) -> {
            scriptRuns.computeIfAbsent(hit.getId(), id -> new AtomicInteger()).incrementAndGet();
            if (page.ids().indexOf(hit.getId()) % 2 == 1) {
                noops.incrementAndGet();
                return null;
            }
            return request;
        });

        runPage(action, page);

        final var status = safeGet(listener).getStatus();
        assertThat(scriptRuns.keySet(), equalTo(Set.copyOf(page.ids())));
        scriptRuns.forEach((id, runs) -> assertThat("script runs for " + id, runs.get(), equalTo(1)));
        assertThat(status.getCreated() + noops.get(), equalTo(10L));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert a page split five ways counts as one batch.
     */
    public void testPageSplitFiveWaysCountsAsOneBatch() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var page = page(15, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 3, 3)));
        assertThat(status.getBatches(), equalTo(1));
    }

    /**
     * Assert each bulk takes the smaller of the budget and the docs left under max_docs, so the job writes exactly max_docs docs.
     */
    public void testMaxDocsAndBudgetBoundEachBulkByTheSmallerLimit() {
        useBulkBudget(THREE_DOC_BUDGET);
        final int maxDocs = between(1, 9);
        testRequest.setMaxDocs(maxDocs);
        final var page = page(10, DOC_SOURCE_BYTES);
        final List<Integer> expected = new ArrayList<>();
        for (int left = maxDocs; left > 0; left -= 3) {
            expected.add(Math.min(3, left));
        }

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(expected));
        assertThat(status.getCreated(), equalTo((long) maxDocs));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert a bulk size above half of the coordinating limit is capped, so bulks are no bigger than that half allows.
     */
    public void testBulkSizeAboveTheCeilingIsCapped() {
        useBulkBudget(ByteSizeValue.ofKb(between(100, 1000)).getBytes(), ByteSizeValue.ofKb(6));
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 1)));
    }

    /**
     * Assert the budget is read each time a bulk is built, so lowering it after the first bulk shrinks the later ones.
     */
    public void testBudgetLoweredBetweenBulksAppliesToTheNextBulk() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var page = page(10, DOC_SOURCE_BYTES);
        client.bulkObserver = bulk -> {
            if (client.bulks.size() == 1) {
                bulkClusterSettings.applySettings(bulkSizeSettings(1));
            }
        };

        runPage(new PageAction(), page);

        safeGet(listener);
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 1, 1, 1, 1, 1, 1, 1)));
        assertThat(writtenIds(), equalTo(page.ids()));
    }

    /**
     * Assert a breaker trip while building the first bulk fails the job, releases every hit once and returns every reserved byte.
     */
    public void testBreakerTripBuildingTheFirstBulkReleasesEverything() {
        assertBreakerTripOnReservationReleasesEverything(1);
    }

    /**
     * Assert a breaker trip while building the second bulk fails the job, releases every hit once and returns every reserved byte.
     */
    public void testBreakerTripBuildingTheSecondBulkReleasesEverything() {
        assertBreakerTripOnReservationReleasesEverything(2);
    }

    private void assertBreakerTripOnReservationReleasesEverything(int tripOnReservation) {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(tripOnReservation);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(breaker), page);

        assertThat(ExceptionsHelper.unwrap(awaitFailure(), CircuitBreakingException.class), notNullValue());
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(client.bulks.size(), equalTo(tripOnReservation - 1));
    }

    /**
     * Assert {@code accept} throwing while building the second bulk fails the job, releases every hit once and returns every byte.
     */
    public void testAcceptThrowingOnTheSecondBulkReleasesEverything() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(breaker, hit -> {
            if (hit.getId().equals("id-4")) {
                throw new IllegalArgumentException("cannot accept " + hit.getId());
            }
            return true;
        }, (request, hit) -> request, false), page);

        assertThat(awaitFailure().getCause().getMessage(), equalTo("cannot accept id-4"));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a script throwing while building the second bulk fails the job, releases every hit once and returns every byte.
     */
    public void testScriptThrowingOnTheSecondBulkReleasesEverything() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(breaker, hit -> true, (request, hit) -> {
            if (hit.getId().equals("id-4")) {
                throw new IllegalStateException("script failed on " + hit.getId());
            }
            return request;
        }, false), page);

        assertThat(awaitFailure().getCause().getMessage(), equalTo("script failed on id-4"));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert the job sends no bulk and frees the slice, the rest of the page and the reserved bytes when it finishes while a script is
     * still building the first bulk.
     */
    public void testFinishingWhileAScriptIsBuildingTheBulkSendsNothingAndFreesEverything() throws Exception {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);
        final var inScript = new CountDownLatch(1);
        final var jobFinished = new CountDownLatch(1);
        final var action = new PageAction(breaker, hit -> true, (request, hit) -> {
            inScript.countDown();
            safeAwait(jobFinished);
            return request;
        }, false);
        action.setCurrentPaginatedSearchResponseForTests(page.consumable());

        final Future<?> prepare = threadPool.generic().submit(() -> action.prepareBulkRequest(System.nanoTime(), page.consumable()));
        safeAwait(inScript);
        action.finishHim(null);
        jobFinished.countDown();
        prepare.get(30, TimeUnit.SECONDS);

        assertThat(client.bulks, empty());
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(listener.isDone(), equalTo(true));
    }

    /**
     * Assert cancelling the task while the first bulk is in flight stops the job without sending more bulks and frees everything.
     */
    public void testCancellingDuringABulkFreesTheRestOfThePage() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);
        client.bulkObserver = bulk -> taskManager.cancel(testTask, "cancelled during a bulk", () -> {});

        runPage(new PageAction(breaker), page);

        safeGet(listener);
        assertThat(client.bulks.size(), equalTo(1));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert cancelling the task between the first and the second bulk sends no further bulk and frees the rest of the page.
     */
    public void testCancellingBetweenBulksFreesTheRestOfThePage() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);
        final var action = new PageAction(breaker) {
            @Override
            void onPaginatedSearchResponse(
                long lastBatchStartTimeNS,
                int lastBatchSizeToUse,
                AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse asyncResponse
            ) {
                if (client.bulks.isEmpty() == false) {
                    taskManager.cancel(testTask, "cancelled between bulks", () -> {});
                }
                super.onPaginatedSearchResponse(lastBatchStartTimeNS, lastBatchSizeToUse, asyncResponse);
            }
        };

        runPage(action, page);

        safeGet(listener);
        assertThat(client.bulks.size(), equalTo(1));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a non-429 failure of the second bulk fails the job, sends no later bulk and leaves nothing held.
     */
    public void testNon429FailureOfAMiddleBulkFailsTheJobAndFreesEverything() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);
        client.bulkFailure = attempt -> attempt == 2 ? new IllegalStateException("bulk failed") : null;

        runPage(new PageAction(breaker), page);

        assertThat(awaitFailure().getCause().getMessage(), equalTo("bulk failed"));
        assertThat(client.bulks.size(), equalTo(2));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a 429 for the whole first of three bulks is retried with its hits, reserved bytes and the page charge still held, and every
     * doc is written.
     */
    public void testWholeRequest429OnTheFirstBulkIsRetriedWhileHoldingEverything() {
        client.bulkFailure = attempt -> attempt == 1 ? new EsRejectedExecutionException() : null;
        assertRetriedWhileHoldingEverything();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3, 3)));
    }

    /**
     * Assert a 429 for one item of the first of three bulks is retried with its hits, reserved bytes and the page charge still held, and
     * every doc is written.
     */
    public void testItemLevel429OnTheFirstBulkIsRetriedWhileHoldingEverything() {
        client.bulksToReject = 1;
        assertRetriedWhileHoldingEverything();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 1, 3, 3)));
    }

    private void assertRetriedWhileHoldingEverything() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(9, DOC_SOURCE_BYTES);
        final var heldAtRetry = new AtomicReference<List<Object>>();
        client.bulkObserver = bulk -> {
            if (client.bulks.size() == 2) {
                heldAtRetry.set(List.of(page.hits().get(0).releases.get(), page.chargeReleases().get(), breaker.getUsed() > 0));
            }
        };

        runPage(new PageAction(breaker), page);

        final var status = safeGet(listener).getStatus();
        assertThat(heldAtRetry.get(), equalTo(List.of(0, 0, true)));
        assertThat(status.getCreated(), equalTo(9L));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert the job fails and leaves nothing held when 429 retries run out on the second bulk.
     */
    public void testRetriesExhaustedOnTheSecondBulkFailTheJobAndFreeEverything() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(10, DOC_SOURCE_BYTES);
        client.bulkFailure = attempt -> attempt >= 2 ? new EsRejectedExecutionException() : null;

        runPage(new PageAction(breaker), page);

        assertThat(ExceptionsHelper.unwrap(awaitFailure(), EsRejectedExecutionException.class), notNullValue());
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a last bulk whose docs are all noops sends no bulk of its own, and the hits and the page charge are released once.
     */
    public void testAllNoopLastBulkReleasesHitsAndChargeOnce() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(9, DOC_SOURCE_BYTES);

        runPage(new PageAction(breaker, hit -> true, (request, hit) -> page.ids().indexOf(hit.getId()) >= 6 ? null : request, false), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3)));
        assertThat(status.getCreated(), equalTo(6L));
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a page where every doc is a noop sends no bulk, and the hits and the page charge are released once.
     */
    public void testPageOfOnlyNoopsReleasesHitsAndChargeOnce() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var breaker = new CountingBreaker(0);
        final var page = reservedPage(between(1, 10), DOC_SOURCE_BYTES);

        runPage(new PageAction(breaker, hit -> true, (request, hit) -> null, false), page);

        safeGet(listener);
        assertThat(client.bulks, empty());
        page.assertEveryHitReleasedOnce();
        assertThat(page.chargeReleases().get(), equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert that without a scroll and with a budget below every doc, every doc up to max_docs is written by index requests.
     */
    public void testNoScrollTinyBudgetWritesEveryIndexedDocUpToMaxDocs() {
        useBulkBudget(1);
        final int maxDocs = between(2, 9);
        testRequest.setMaxDocs(maxDocs);
        final var page = page(12, between(1, 1000));

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(status.getCreated(), equalTo((long) maxDocs));
        assertThat(writtenIds(), equalTo(page.ids().subList(0, maxDocs)));
    }

    /**
     * Assert that without a scroll and with a budget below every doc, every doc up to max_docs is written by delete requests.
     */
    public void testNoScrollTinyBudgetDeletesEveryDocUpToMaxDocs() {
        useBulkBudget(1);
        final int maxDocs = between(2, 9);
        testRequest.setMaxDocs(maxDocs);
        final var page = page(12, between(1, 1000));

        runPage(PageAction.deleting(this), page);

        final var status = safeGet(listener).getStatus();
        assertThat(status.getDeleted(), equalTo((long) maxDocs));
        assertThat(writtenIds(), equalTo(page.ids().subList(0, maxDocs)));
    }

    /**
     * Assert relocation waits until the last bulk of the page is done, and the resume info holds the page's scroll id.
     */
    public void testRelocationWaitsForTheLastBulkOfAPage() {
        useBulkBudget(THREE_DOC_BUDGET);
        testTask.requestRelocation();
        worker.setHasNodeToRelocateToSupplier(() -> true);
        final String pageScrollId = scrollId();
        final var action = new PageAction();
        action.setScroll(pageScrollId);
        final int[] sizes = new int[9];
        Arrays.fill(sizes, DOC_SOURCE_BYTES);
        final var page = page(false, pageScrollId, sizes);

        runPage(action, page);

        final var resumeInfo = safeGet(listener).getTaskResumeInfo().orElseThrow();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3)));
        assertThat(((ResumeInfo.ScrollWorkerResumeInfo) resumeInfo.worker()).scrollId(), equalTo(pageScrollId));
        page.assertEveryHitReleasedOnce();
    }

    /**
     * Assert a page trimmed by max_docs and split into several bulks counts as one batch.
     */
    public void testPageTrimmedByMaxDocsAndSplitIntoSeveralBulksCountsAsOneBatch() {
        useBulkBudget(THREE_DOC_BUDGET);
        final int maxDocs = between(4, 9);
        testRequest.setMaxDocs(maxDocs);
        final var page = page(10, DOC_SOURCE_BYTES);

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(client.bulks.size(), greaterThan(1));
        assertThat(status.getCreated(), equalTo((long) maxDocs));
        assertThat(status.getBatches(), equalTo(1));
    }

    /**
     * Assert a page that is relocated after its first bulk was sent still counts as one batch once the remaining bulks are done.
     */
    public void testPageRelocatedAfterItsFirstBulkCountsAsOneBatch() {
        useBulkBudget(THREE_DOC_BUDGET);
        worker.setHasNodeToRelocateToSupplier(() -> true);
        client.bulkObserver = bulk -> {
            if (client.bulks.size() == 1) {
                testTask.requestRelocation();
            }
        };
        final String pageScrollId = scrollId();
        final var action = new PageAction();
        action.setScroll(pageScrollId);
        final int[] sizes = new int[9];
        Arrays.fill(sizes, DOC_SOURCE_BYTES);
        final var page = page(false, pageScrollId, sizes);

        runPage(action, page);

        safeGet(listener).getTaskResumeInfo().orElseThrow();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3, 3)));
        assertThat(testTask.getStatus().getBatches(), equalTo(1));
    }

    /**
     * Assert the rest of a page whose first bulk was already sent and counted is not counted again.
     */
    public void testRestOfAPageWhoseFirstBulkWasAlreadySentIsNotCountedAgain() {
        useBulkBudget(THREE_DOC_BUDGET);
        final var page = page(9, DOC_SOURCE_BYTES);
        page.consumable().consumeHits(3);

        runPage(new PageAction(), page);

        final var status = safeGet(listener).getStatus();
        assertThat(bulkEntryCounts(), equalTo(List.of(3, 3)));
        assertThat(status.getBatches(), equalTo(0));
    }

    /**
     * Assert no bulk of a split page is delayed by the throttle, and the next page waits the page size divided by the rate.
     */
    public void testThrottleDelaysTheNextPageByTheWholePageAndNotTheBulksOfASplitPage() throws Exception {
        useBulkBudget(THREE_DOC_BUDGET);
        assertNextPageDelayIsPageSizeOverRate(between(4, 12));
    }

    /**
     * Assert an unsplit page makes the next page wait the page size divided by the rate.
     */
    public void testThrottleDelaysTheNextPageByTheWholePageForAnUnsplitPage() throws Exception {
        assertNextPageDelayIsPageSizeOverRate(between(4, 12));
    }

    private void assertNextPageDelayIsPageSizeOverRate(int hitCount) throws Exception {
        final var delaysScheduled = new AtomicInteger();
        setupClient(new TestThreadPool(getTestName()) {
            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                if (delay.nanos() > 0) {
                    delaysScheduled.incrementAndGet();
                }
                return super.schedule(command, delay, executor);
            }
        });
        final int requestsPerSecond = between(1, 5);
        worker.rethrottle(requestsPerSecond);
        final var action = new PageAction();
        final var page = page(hitCount, DOC_SOURCE_BYTES);
        action.setScroll(scrollId());

        runPage(action, page);

        assertBusy(() -> assertThat(page.nextPageDelay().get(), notNullValue()));
        final long expectedNanos = TimeUnit.SECONDS.toNanos(hitCount) / requestsPerSecond;
        final long toleranceNanos = TimeUnit.SECONDS.toNanos(1);
        assertThat(page.nextPageDelay().get().nanos(), lessThanOrEqualTo(expectedNanos + toleranceNanos));
        assertThat(page.nextPageDelay().get().nanos(), greaterThan(expectedNanos - toleranceNanos));
        assertThat(delaysScheduled.get(), equalTo(0));
    }

    /**
     * Assert that calling the consumer invokes the runnable exactly once.
     */
    private void assertExactlyOnce(CheckedConsumer<Runnable, Exception> consumer) throws Exception {
        AtomicBoolean called = new AtomicBoolean();
        consumer.accept(() -> assertTrue(called.compareAndSet(false, true)));
        assertBusy(() -> assertTrue(called.get()));
    }

    private ResumeInfo.ScrollWorkerResumeInfo randomResumeInfo() {
        return new ResumeInfo.ScrollWorkerResumeInfo(
            randomAlphaOfLength(10),
            randomLong(),
            new BulkByPaginatedSearchTask.Status(
                randomNonNegativeInt(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomNonNegativeInt(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomTimeValue(),
                randomFloat(),
                randomBoolean() ? null : randomAlphaOfLength(10),
                randomTimeValue()
            ),
            randomBoolean() ? null : Version.CURRENT
        );
    }

    /**
     * Blocks in {@code consumeHits} after {@code super} returns (first batch taken) until the test finishes {@code finishHim},
     * so {@link AbstractAsyncBulkByPaginatedSearchAction#currentPaginatedSearchResponse} stays {@code null} across {@code finishHim}'s
     * {@code getAndSet} when {@code maxDocs} leaves a partial batch.
     */
    private static final class PaginatedSearchConsumableHitsResponseGate extends
        AbstractAsyncBulkByPaginatedSearchAction.PaginatedSearchConsumableHitsResponse {
        private final CountDownLatch firstConsumeReturnedFromSuper;
        private final CountDownLatch resumePrepareAfterFinishHim;

        PaginatedSearchConsumableHitsResponseGate(
            PaginatedHitSource.AsyncResponse asyncResponse,
            CountDownLatch firstConsumeReturnedFromSuper,
            CountDownLatch resumePrepareAfterFinishHim
        ) {
            super(asyncResponse);
            this.firstConsumeReturnedFromSuper = firstConsumeReturnedFromSuper;
            this.resumePrepareAfterFinishHim = resumePrepareAfterFinishHim;
        }

        @Override
        List<? extends PaginatedHitSource.Hit> consumeHits(int numberOfHits) {
            List<? extends PaginatedHitSource.Hit> chunk = super.consumeHits(numberOfHits);
            firstConsumeReturnedFromSuper.countDown();
            try {
                assertTrue(resumePrepareAfterFinishHim.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return chunk;
        }
    }

    private static final class CountingHit extends PaginatedHitSource.BasicHit {
        private final AtomicInteger releases = new AtomicInteger();

        CountingHit(String id) {
            super("idx", id, -1);
        }

        @Override
        public void release() {
            releases.incrementAndGet();
        }
    }

    private static BulkByPaginatedSearchTask.Status randomStatus() {
        return new BulkByPaginatedSearchTask.Status(
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomTimeValue(),
            randomFloat(),
            randomBoolean() ? randomAlphaOfLength(5) : null,
            randomTimeValue()
        );
    }
}
