/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.utils.persistence;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.UnavailableShardsException;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.routing.OperationRouting;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndexClosedException;
import org.elasticsearch.indices.IndexPrimaryShardNotAllocatedException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndex;
import org.elasticsearch.xpack.ml.inference.ingest.InferenceProcessor;
import org.elasticsearch.xpack.ml.test.MockOriginSettingClient;
import org.junit.After;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import org.mockito.stubbing.Stubber;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ResultsPersisterServiceTests extends ESTestCase {

    // Common constants
    private static final String JOB_ID = "results_persister_test_job";

    // Constants for searchWithRetry tests
    private static final SearchRequest SEARCH_REQUEST = new SearchRequest("my-index");
    private SearchResponse searchResponseSuccess;
    private SearchResponse searchResponseFailure;

    // Constants for bulkIndexWithRetry tests
    private static final IndexRequest INDEX_REQUEST_SUCCESS = new IndexRequest("my-index").id("success")
        .source(Collections.singletonMap("data", "success"));
    private static final IndexRequest INDEX_REQUEST_FAILURE = new IndexRequest("my-index").id("fail")
        .source(Collections.singletonMap("data", "fail"));
    private static final BulkItemResponse BULK_ITEM_RESPONSE_SUCCESS = BulkItemResponse.success(
        1,
        DocWriteRequest.OpType.INDEX,
        new IndexResponse(
            new ShardId(AnomalyDetectorsIndex.jobResultsIndexPrefix() + "shared", "uuid", 1),
            INDEX_REQUEST_SUCCESS.id(),
            0,
            0,
            1,
            true
        )
    );
    /**
     * Recoverable bulk failure (SearchPhaseExecutionException) used by tests that expect retry.
     * Plain Exception would be irrecoverable per MlRecoverableErrorClassifier.
     */
    private static final BulkItemResponse BULK_ITEM_RESPONSE_FAILURE = BulkItemResponse.failure(
        2,
        DocWriteRequest.OpType.INDEX,
        new BulkItemResponse.Failure("my-index", "fail", new SearchPhaseExecutionException("query", "partial results", List.of()))
    );

    private Client client;
    private OriginSettingClient originSettingClient;
    private ResultsPersisterService resultsPersisterService;

    @Before
    public void setUpTests() {
        client = mock(Client.class);
        originSettingClient = MockOriginSettingClient.mockOriginSettingClient(client, ClientHelper.ML_ORIGIN);
        resultsPersisterService = buildResultsPersisterService(originSettingClient);
        searchResponseSuccess = SearchResponseUtils.successfulResponse(SearchHits.EMPTY_WITH_TOTAL_HITS);
        searchResponseFailure = SearchResponseUtils.response(SearchHits.EMPTY_WITHOUT_TOTAL_HITS).shards(1, 0, 0).build();
    }

    @After
    public void releaseSearchResponses() {
        if (searchResponseSuccess != null) searchResponseSuccess.decRef();
        if (searchResponseFailure != null) searchResponseFailure.decRef();
    }

    public void testSearchWithRetries_ImmediateSuccess() {
        doAnswer(withResponse(searchResponseSuccess)).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        SearchResponse searchResponse = resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add);
        try {
            assertThat(searchResponse, is(searchResponseSuccess));
            assertThat(messages, is(empty()));
            verify(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
        } finally {
            searchResponse.decRef();
        }
    }

    public void testSearchWithRetries_SuccessAfterRetry() {
        doAnswerWithResponses(searchResponseFailure, searchResponseSuccess).when(client)
            .execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        SearchResponse searchResponse = resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add);
        try {
            assertThat(searchResponse, is(searchResponseSuccess));
            assertThat(messages, hasSize(1));
            verify(client, times(2)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
        } finally {
            searchResponse.decRef();
        }
    }

    public void testSearchWithRetries_SuccessAfterRetryDueToException() {
        doAnswer(withFailure(new IndexPrimaryShardNotAllocatedException(new Index("my-index", "UUID")))).doAnswer(
            withResponse(searchResponseSuccess)
        ).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        SearchResponse searchResponse = resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add);
        try {
            assertThat(searchResponse, is(searchResponseSuccess));
            assertThat(messages, hasSize(1));
            verify(client, times(2)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
        } finally {
            searchResponse.decRef();
        }
    }

    /**
     * A search that fails with a 503 because no shard copy is available is retried.
     */
    public void testSearchWithRetries_SuccessAfterRetryDueToNoShardAvailable() {
        doAnswer(withFailure(new NoShardAvailableActionException(new ShardId("my-index", "UUID", 0)))).doAnswer(
            withResponse(searchResponseSuccess)
        ).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        SearchResponse searchResponse = resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add);
        try {
            assertThat(searchResponse, is(searchResponseSuccess));
            assertThat(messages, hasSize(1));
            verify(client, times(2)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
        } finally {
            searchResponse.decRef();
        }
    }

    /**
     * A search that fails with a 403 because a shard is being restored is retried like a 503: restores are expected to be short.
     */
    public void testSearchWithRetries_SuccessAfterRetryDueToShardRestoring() {
        doAnswer(withFailure(new ShardRestoringException("my-index", randomUUID()))).doAnswer(withResponse(searchResponseSuccess))
            .when(client)
            .execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        SearchResponse searchResponse = resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add);
        try {
            assertThat(searchResponse, is(searchResponseSuccess));
            assertThat(messages, hasSize(1));
            verify(client, times(2)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
        } finally {
            searchResponse.decRef();
        }
    }

    private void testSearchWithRetries_FailureAfterTooManyRetries(int maxFailureRetries) {
        resultsPersisterService.setMaxFailureRetries(maxFailureRetries);

        doAnswer(withResponse(searchResponseFailure)).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, messages::add)
        );
        assertThat(e.getMessage(), containsString("search failed with status"));
        assertThat(messages, hasSize(maxFailureRetries));

        verify(client, times(maxFailureRetries + 1)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
    }

    public void testSearchWithRetries_FailureAfterTooManyRetries_0() {
        testSearchWithRetries_FailureAfterTooManyRetries(0);
    }

    public void testSearchWithRetries_FailureAfterTooManyRetries_1() {
        testSearchWithRetries_FailureAfterTooManyRetries(1);
    }

    public void testSearchWithRetries_FailureAfterTooManyRetries_10() {
        testSearchWithRetries_FailureAfterTooManyRetries(10);
    }

    public void testSearchWithRetries_Failure_ShouldNotRetryFromTheBeginning() {
        doAnswer(withResponse(searchResponseFailure)).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        List<String> messages = new ArrayList<>();
        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> false, messages::add)
        );
        assertThat(e.getMessage(), containsString("search failed with status SERVICE_UNAVAILABLE"));
        assertThat(messages, empty());

        verify(client, times(1)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
    }

    public void testSearchWithRetries_Failure_ShouldNotRetryAfterRandomNumberOfRetries() {
        int maxFailureRetries = 10;
        resultsPersisterService.setMaxFailureRetries(maxFailureRetries);

        doAnswer(withResponse(searchResponseFailure)).when(client).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        int maxRetries = randomIntBetween(1, maxFailureRetries);
        List<String> messages = new ArrayList<>();
        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, shouldRetryUntil(maxRetries), messages::add)
        );
        assertThat(e.getMessage(), containsString("search failed with status SERVICE_UNAVAILABLE"));
        assertThat(messages, hasSize(maxRetries));

        verify(client, times(maxRetries + 1)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
    }

    public void testSearchWithRetries_FailureOnIrrecoverableError() {
        resultsPersisterService.setMaxFailureRetries(5);

        doAnswer(withFailure(new ElasticsearchStatusException("bad search request", RestStatus.BAD_REQUEST))).when(client)
            .execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, (s) -> {})
        );
        assertThat(e.getMessage(), containsString("bad search request"));

        verify(client, times(1)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
    }

    public void testSearchWithRetries_TaskCancelledException_isIrrecoverable() {
        // TaskCancelledException should not be retried (classified irrecoverable by MlRecoverableErrorClassifier)
        resultsPersisterService.setMaxFailureRetries(5);

        doAnswer(withFailure(new org.elasticsearch.tasks.TaskCancelledException("task was cancelled"))).when(client)
            .execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.searchWithRetry(SEARCH_REQUEST, JOB_ID, () -> true, (s) -> {})
        );
        assertThat(e.getMessage(), containsString("task was cancelled"));

        // No retry: only one call to client.execute
        verify(client, times(1)).execute(eq(TransportSearchAction.TYPE), eq(SEARCH_REQUEST), any());
    }

    private static Supplier<Boolean> shouldRetryUntil(int maxRetries) {
        return new Supplier<>() {
            int retries = 0;

            @Override
            public Boolean get() {
                return ++retries <= maxRetries;
            }
        };
    }

    public void testBulkRequestChangeOnFailures() {
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { BULK_ITEM_RESPONSE_FAILURE, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        AtomicReference<String> lastMessage = new AtomicReference<>();

        resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, lastMessage::set);

        ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, times(2)).execute(eq(TransportBulkAction.TYPE), captor.capture(), any());

        List<BulkRequest> requests = captor.getAllValues();

        assertThat(requests.get(0).numberOfActions(), equalTo(2));
        assertThat(requests.get(1).numberOfActions(), equalTo(1));
        assertThat(lastMessage.get(), containsString("failed to index after [1] attempts. Will attempt again"));
    }

    /**
     * A bulk item that fails with a 503 because its shard is unavailable is retried, and only the failed item is resent.
     */
    public void testBulkRequestRetriesItemFailingWithUnavailableShards() {
        BulkItemResponse unavailable = BulkItemResponse.failure(
            2,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure(
                "my-index",
                "fail",
                new UnavailableShardsException(new ShardId("my-index", "UUID", 0), "primary shard is not active")
            )
        );
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { unavailable, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, (s) -> {});

        ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, times(2)).execute(eq(TransportBulkAction.TYPE), captor.capture(), any());
        assertThat(captor.getAllValues().get(0).numberOfActions(), equalTo(2));
        assertThat(captor.getAllValues().get(1).numberOfActions(), equalTo(1));
        assertThat(captor.getAllValues().get(1).requests().get(0).id(), equalTo(INDEX_REQUEST_FAILURE.id()));
    }

    /**
     * A bulk item that fails with a 403 because its shard is being restored is retried like a 503, and only the failed item is resent.
     */
    public void testBulkRequestRetriesItemFailingWithShardRestoring() {
        BulkItemResponse restoring = BulkItemResponse.failure(
            2,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure("my-index", "fail", new ShardRestoringException("my-index", randomUUID()))
        );
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { restoring, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, (s) -> {});

        ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, times(2)).execute(eq(TransportBulkAction.TYPE), captor.capture(), any());
        assertThat(captor.getAllValues().get(0).numberOfActions(), equalTo(2));
        assertThat(captor.getAllValues().get(1).numberOfActions(), equalTo(1));
        assertThat(captor.getAllValues().get(1).requests().get(0).id(), equalTo(INDEX_REQUEST_FAILURE.id()));
    }

    public void testBulkRequestChangeOnIrrecoverableFailures() {
        int maxFailureRetries = 10;
        resultsPersisterService.setMaxFailureRetries(maxFailureRetries);
        BulkItemResponse irrecoverable = BulkItemResponse.failure(
            2,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure("my-index", "fail", new ElasticsearchStatusException("boom", RestStatus.BAD_REQUEST))
        );
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { irrecoverable, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        ElasticsearchException ex = expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, (s) -> {})
        );

        verify(client).execute(eq(TransportBulkAction.TYPE), any(), any());
        assertThat(ex.getMessage(), containsString("experienced failure that cannot be automatically retried."));
    }

    /**
     * Only items whose content the index rejected (a document parsing failure) are reported as permanently rejected. Items failing
     * irrecoverably for another reason, a missing index (404) or a closed index (a 400 that heals when the index is reopened), fail the
     * bulk too but their documents stay eligible for resubmission by the caller.
     */
    public void testMixedIrrecoverableFailuresShouldReportOnlyDocumentParsingFailures() {
        BulkItemResponse rejected = BulkItemResponse.failure(
            0,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure(
                "my-index",
                "rejected",
                new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse field")
            )
        );
        BulkItemResponse notFound = BulkItemResponse.failure(
            1,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure("my-index", "missing", new ElasticsearchStatusException("no index", RestStatus.NOT_FOUND))
        );
        BulkItemResponse closed = BulkItemResponse.failure(
            2,
            DocWriteRequest.OpType.INDEX,
            new BulkItemResponse.Failure("my-index", "closed", new IndexClosedException(new Index("my-index", "uuid")))
        );
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { notFound, closed, rejected, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(new IndexRequest("my-index").id("missing").source(Collections.singletonMap("data", "x")));
        bulkRequest.add(new IndexRequest("my-index").id("closed").source(Collections.singletonMap("data", "x")));
        bulkRequest.add(new IndexRequest("my-index").id("rejected").source(Collections.singletonMap("data", "x")));
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        ResultsPersisterService.IrrecoverableException ex = expectThrows(
            ResultsPersisterService.IrrecoverableException.class,
            () -> resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, (s) -> {})
        );

        verify(client).execute(eq(TransportBulkAction.TYPE), any(), any());
        assertThat(ex.rejectedDocIds(), containsInAnyOrder("rejected"));
    }

    public void testOversizedSingleDocumentIsNotRetried() {
        BulkRequest request = new BulkRequest().add(INDEX_REQUEST_SUCCESS);
        assertPressureRejectionAttempts(request, request.ramBytesUsed() - 1, 0, 1);
    }

    public void testDocumentAtLimitRetriesAfterTransientPressure() {
        BulkRequest request = new BulkRequest().add(INDEX_REQUEST_SUCCESS);
        assertPressureRejectionAttempts(request, request.ramBytesUsed(), 1, 2);
    }

    public void testOversizedMultiDocumentBulkStillRetries() {
        BulkRequest request = new BulkRequest().add(INDEX_REQUEST_SUCCESS).add(INDEX_REQUEST_FAILURE);
        assertPressureRejectionAttempts(request, request.ramBytesUsed() - 1, 0, 2);
    }

    private void assertPressureRejectionAttempts(BulkRequest request, long limit, long inFlightBytes, int attempts) {
        Settings settings = Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), limit + "b").build();
        IndexingPressure pressure = new IndexingPressure(settings);
        try (var ignored = pressure.markCoordinatingOperationStarted(1, inFlightBytes, false)) {
            EsRejectedExecutionException rejection = expectThrows(
                EsRejectedExecutionException.class,
                () -> pressure.markCoordinatingOperationStarted(request.numberOfActions(), request.ramBytesUsed(), false)
            );
            assertRejectionAttempts(request, settings, rejection, attempts);
        }
    }

    public void testOversizedDocumentRetriesExecutorRejection() {
        Settings settings = Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), "1b").build();
        BulkRequest request = new BulkRequest().add(INDEX_REQUEST_SUCCESS);
        assertRejectionAttempts(request, settings, new EsRejectedExecutionException("queue full", false), 2);
    }

    public void testExecutorShutdownIsNotRetried() {
        BulkRequest request = new BulkRequest().add(INDEX_REQUEST_SUCCESS);
        assertRejectionAttempts(request, Settings.EMPTY, new EsRejectedExecutionException("shutdown", true), 1);
    }

    private void assertRejectionAttempts(BulkRequest request, Settings settings, EsRejectedExecutionException rejection, int attempts) {
        ResultsPersisterService service = buildResultsPersisterService(originSettingClient, settings);
        service.setMaxFailureRetries(1);
        BulkResponse success = new BulkResponse(new BulkItemResponse[] { BULK_ITEM_RESPONSE_SUCCESS }, 0L);
        doAnswer(withFailure(rejection)).doAnswer(withResponse(success)).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        List<String> messages = new ArrayList<>();
        if (attempts == 1) {
            expectThrows(EsRejectedExecutionException.class, () -> service.bulkIndexWithRetry(request, JOB_ID, () -> true, messages::add));
        } else {
            assertSame(success, service.bulkIndexWithRetry(request, JOB_ID, () -> true, messages::add));
        }
        verify(client, times(attempts)).execute(eq(TransportBulkAction.TYPE), any(), any());
        assertThat(messages, hasSize(attempts - 1));
    }

    public void testBulkRequestDoesNotRetryWhenSupplierIsFalse() {
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { BULK_ITEM_RESPONSE_FAILURE, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        AtomicReference<String> lastMessage = new AtomicReference<>();

        expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> false, lastMessage::set)
        );
        verify(client, times(1)).execute(eq(TransportBulkAction.TYPE), any(), any());

        assertThat(lastMessage.get(), is(nullValue()));
    }

    public void testBulkRequestRetriesConfiguredAttemptNumber() {
        int maxFailureRetries = 10;
        resultsPersisterService.setMaxFailureRetries(maxFailureRetries);

        doAnswer(withResponse(new BulkResponse(new BulkItemResponse[] { BULK_ITEM_RESPONSE_FAILURE }, 0L))).when(client)
            .execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);

        AtomicReference<String> lastMessage = new AtomicReference<>();

        expectThrows(
            ElasticsearchException.class,
            () -> resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, lastMessage::set)
        );
        verify(client, times(maxFailureRetries + 1)).execute(eq(TransportBulkAction.TYPE), any(), any());

        assertThat(lastMessage.get(), containsString("failed to index after [10] attempts. Will attempt again"));
    }

    public void testBulkRequestRetriesMsgHandlerIsCalled() {
        doAnswerWithResponses(
            new BulkResponse(new BulkItemResponse[] { BULK_ITEM_RESPONSE_FAILURE, BULK_ITEM_RESPONSE_SUCCESS }, 0L),
            new BulkResponse(new BulkItemResponse[0], 0L)
        ).when(client).execute(eq(TransportBulkAction.TYPE), any(), any());

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(INDEX_REQUEST_FAILURE);
        bulkRequest.add(INDEX_REQUEST_SUCCESS);

        AtomicReference<String> lastMessage = new AtomicReference<>();

        resultsPersisterService.bulkIndexWithRetry(bulkRequest, JOB_ID, () -> true, lastMessage::set);

        ArgumentCaptor<BulkRequest> captor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, times(2)).execute(eq(TransportBulkAction.TYPE), captor.capture(), any());

        List<BulkRequest> requests = captor.getAllValues();

        assertThat(requests.get(0).numberOfActions(), equalTo(2));
        assertThat(requests.get(1).numberOfActions(), equalTo(1));
        assertThat(lastMessage.get(), containsString("failed to index after [1] attempts. Will attempt again"));
    }

    public void testBuildNewRequestFromFailures_resetsId() {
        var bulkRequest = new BulkRequest();
        var indexRequestAutoGeneratedId = new IndexRequest("index-foo");
        indexRequestAutoGeneratedId.autoGenerateId();
        var autoGenId = indexRequestAutoGeneratedId.id();
        var plainIndexRequest = new IndexRequest("index-foo2").id("id-set");

        bulkRequest.add(indexRequestAutoGeneratedId);
        bulkRequest.add(plainIndexRequest);

        var bulkResponse = mock(BulkResponse.class);

        var failed = mock(BulkItemResponse.class);
        when(failed.isFailed()).thenReturn(Boolean.TRUE);
        when(failed.getId()).thenReturn(autoGenId);

        var sucessful = mock(BulkItemResponse.class);
        when(sucessful.isFailed()).thenReturn(Boolean.FALSE);

        when(bulkResponse.getItems()).thenReturn(new BulkItemResponse[] { failed, sucessful });

        var modifiedRequestForRetry = ResultsPersisterService.buildNewRequestFromFailures(bulkRequest, bulkResponse);
        assertThat(modifiedRequestForRetry.requests(), hasSize(1)); // only the failed item is in the new request
        assertThat(modifiedRequestForRetry.requests().get(0), instanceOf(IndexRequest.class));
        var ir = (IndexRequest) modifiedRequestForRetry.requests().get(0);
        assertEquals(ir.getAutoGeneratedTimestamp(), -1L); // failed request was reset
    }

    private static <Response> Stubber doAnswerWithResponses(Response response1, Response response2) {
        return doAnswer(withResponse(response1)).doAnswer(withResponse(response2));
    }

    @SuppressWarnings("unchecked")
    private static <Response> Answer<Response> withResponse(Response response) {
        return invocationOnMock -> {
            ActionListener<Response> listener = (ActionListener<Response>) invocationOnMock.getArguments()[2];
            listener.onResponse(response);
            return null;
        };
    }

    @SuppressWarnings("unchecked")
    private static <Response> Answer<Response> withFailure(Exception failure) {
        return invocationOnMock -> {
            ActionListener<Response> listener = (ActionListener<Response>) invocationOnMock.getArguments()[2];
            listener.onFailure(failure);
            return null;
        };
    }

    public static ResultsPersisterService buildResultsPersisterService(OriginSettingClient client) {
        return buildResultsPersisterService(client, Settings.EMPTY);
    }

    private static ResultsPersisterService buildResultsPersisterService(OriginSettingClient client, Settings settings) {
        ThreadPool tp = mock(ThreadPool.class);
        when(tp.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.EMPTY,
            new HashSet<>(
                Arrays.asList(
                    InferenceProcessor.MAX_INFERENCE_PROCESSORS,
                    MasterService.MASTER_SERVICE_SLOW_TASK_LOGGING_THRESHOLD_SETTING,
                    OperationRouting.USE_ADAPTIVE_REPLICA_SELECTION_SETTING,
                    ClusterService.USER_DEFINED_METADATA,
                    ResultsPersisterService.PERSIST_RESULTS_MAX_RETRIES,
                    ClusterApplierService.CLUSTER_SERVICE_SLOW_TASK_LOGGING_THRESHOLD_SETTING,
                    ClusterApplierService.CLUSTER_SERVICE_SLOW_TASK_THREAD_DUMP_TIMEOUT_SETTING,
                    ClusterApplierService.CLUSTER_APPLIER_THREAD_WATCHDOG_INTERVAL,
                    ClusterApplierService.CLUSTER_APPLIER_THREAD_WATCHDOG_QUIET_TIME
                )
            )
        );
        ClusterService clusterService = new ClusterService(Settings.EMPTY, clusterSettings, tp, null);
        ExecutorService executor = mock(ExecutorService.class);
        doAnswer(invocationOnMock -> {
            ((Runnable) invocationOnMock.getArguments()[0]).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(tp.executor(any(String.class))).thenReturn(executor);
        doAnswer(invocationOnMock -> {
            ((Runnable) invocationOnMock.getArguments()[0]).run();
            return null;
        }).when(tp).schedule(any(Runnable.class), any(TimeValue.class), any(Executor.class));
        return new ResultsPersisterService(tp, client, clusterService, settings);
    }

}
