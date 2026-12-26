/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverSleeps;
import org.elasticsearch.compute.operator.DriverStatus;
import org.elasticsearch.compute.operator.DriverTaskRunner;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.support.AuthenticationContextSerializer;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plugin.EsqlStatsAction;
import org.elasticsearch.xpack.esql.plugin.EsqlStatsRequest;
import org.elasticsearch.xpack.esql.plugin.EsqlStatsResponse;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamGetResultsAction;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamIdTests;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.awaitMetadataStatus;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_HEADERS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_PAGES;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ZONE_ID;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class TransportEsqlStreamQueryActionIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE_INDEX = "stream_source";

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void resetBatchIndexing() {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
    }

    public void testGetAndDeleteRoutesAreRegisteredOnlyWhenStoredResultsAreEnabled() {
        RestController restController = internalCluster().getInstance(RestController.class);
        boolean enabled = RestEsqlStreamQueryAction.ENABLED && EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled();

        for (RestRequest.Method method : List.of(RestRequest.Method.GET, RestRequest.Method.DELETE)) {
            assertThat(
                method.toString(),
                restController.checkSupported(method, "/_query/stream/id", Set.of(), Set.of(), RestApiVersion.current()),
                equalTo(enabled)
            );
        }
    }

    public void testBatchSettingsAndStoredReadsExistOnlyWhenStoredResultsAreEnabled() {
        boolean enabled = EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled();
        String rowsKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        String bytesKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_BYTES_SETTING.getKey();
        for (ClusterService clusterService : internalCluster().getInstances(ClusterService.class)) {
            assertThat(rowsKey, clusterService.getClusterSettings().isDynamicSetting(rowsKey), equalTo(enabled));
            assertThat(bytesKey, clusterService.getClusterSettings().isDynamicSetting(bytesKey), equalTo(enabled));
        }
        if (enabled) {
            // TransportEsqlStreamGetResultsActionIT covers what the settings do
            return;
        }
        for (String key : List.of(rowsKey, bytesKey)) {
            Exception e = expectThrows(Exception.class, () -> updateClusterSettings(Settings.builder().put(key, "20")));
            Throwable cause = ExceptionsHelper.unwrapCause(e);
            assertThat(cause, instanceOf(IllegalArgumentException.class));
            assertThat(cause.getMessage(), containsString("[" + key + "], not recognized"));
        }
        String streamId = StreamIdTests.randomStreamId().encoded();
        GetStreamResultRequest request = new GetStreamResultRequest(
            streamId,
            0,
            GetStreamResultRequest.NO_LIMIT,
            GetStreamResultRequest.NO_LIMIT,
            null,
            null
        );
        Exception e = expectThrows(
            Exception.class,
            () -> client().execute(EsqlStreamGetResultAction.INSTANCE, request).actionGet(TimeValue.timeValueSeconds(30))
        );
        ResourceNotFoundException resourceNotFoundException = as(ExceptionsHelper.unwrapCause(e), ResourceNotFoundException.class);
        assertThat(resourceNotFoundException.getMessage(), containsString(streamId));
        assertFalse("nothing is stored, and nothing was read", indexExists(INDEX));
    }

    public void testStoreNone() throws Exception {
        int docCount = indexDocs();

        List<String> lines = executeStream("FROM " + SOURCE_INDEX + " | LIMIT " + docCount, unlimited(StreamOptions.Store.NONE));

        assertThat(lines, hasSize(docCount + 2));// + header and footer
        assertThat(parseJson(lines.getFirst()), not(hasKey(STREAM_ID_FIELD)));
        assertFalse("nothing must be stored, so the results index must not be created", indexExists(INDEX));
    }

    public void testStoreAll() throws Exception {
        int docCount = indexDocs();

        List<String> lines = executeStream("FROM " + SOURCE_INDEX + " | LIMIT " + docCount, unlimited(StreamOptions.Store.ALL));

        assertThat(lines, hasSize(docCount + 2));// + header and footer
        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);

        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);

        Map<String, Object> metadata = getMetadataDocument(streamId);
        assertThat(((Number) metadata.get(STREAM_TOTAL_ROWS)).longValue(), equalTo((long) docCount));
        int pages = ((Number) metadata.get(STREAM_TOTAL_PAGES)).intValue();
        assertThat(pages, greaterThan(0));

        List<Map<String, Object>> stored = getPageDocuments(streamId);
        assertThat(stored, hasSize(pages));
        long offset = 0;
        for (int seq = 0; seq < pages; seq++) {
            Map<String, Object> page = stored.get(seq);
            assertThat(((Number) page.get(PAGE_SEQ_FIELD)).intValue(), equalTo(seq));
            assertThat(((Number) page.get(PAGE_OFFSET_FIELD)).longValue(), equalTo(offset));
            assertNotNull(page.get(PAGE_FIELD));
            offset += ((Number) page.get(PAGE_SIZE_FIELD)).intValue();
        }
        assertThat(offset, equalTo((long) docCount));
    }

    /**
     * The security headers of the user who starts the query are stored with the stream, as an async query stores them with its
     * result. A later request for the stream is checked against them. Only the security headers are stored.
     * <p>
     * The queries differ in what they produce: rows, no rows, and rows that need no index.
     */
    public void testStoredStreamHasTheOwner() throws Exception {
        int docCount = indexDocs();
        Authentication owner = Authentication.newRealmAuthentication(
            new User("owner", "role"),
            new Authentication.RealmRef("realm", "file", "node")
        );
        // The security plugin is not loaded in this cluster, so the authentication is put into the request as it would do it.
        // EsqlStreamSecurityIT does the same with the security plugin and real users.
        Client asOwner = client().filterWithHeader(
            Map.of(AuthenticationField.AUTHENTICATION_KEY, owner.encode(), "not-a-security-header", "is not stored")
        );

        for (String query : List.of(
            "FROM " + SOURCE_INDEX + " | LIMIT " + docCount,
            "FROM " + SOURCE_INDEX + " | WHERE value < 0",
            "FROM " + SOURCE_INDEX + " | LIMIT 0",
            "ROW a = 1"
        )) {
            StreamOptions.Store store = randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL);
            List<String> lines = executeStream(
                asOwner,
                client(),
                internalCluster().getInstance(EscfBulkService.class),
                EsqlQueryRequest.syncEsqlQueryRequest(query),
                unlimited(store)
            );

            String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
            assertNotNull("the first line must carry the stream id of [" + query + "]", streamId);
            awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);
            Map<String, Object> storedHeaders = parseJson((String) getMetadataDocument(streamId).get(STREAM_HEADERS));
            assertThat(query, storedHeaders.keySet(), equalTo(Set.of(AuthenticationField.AUTHENTICATION_KEY)));
            Authentication stored = AuthenticationContextSerializer.decode(
                (String) storedHeaders.get(AuthenticationField.AUTHENTICATION_KEY)
            );
            assertThat(query, stored, equalTo(owner));
        }
    }

    /** A request without an authentication, as with security off, stores a stream without an owner. */
    public void testStoredStreamWithoutAnOwner() throws Exception {
        int docCount = indexDocs();

        List<String> lines = executeStream("FROM " + SOURCE_INDEX + " | LIMIT " + docCount, unlimited(StreamOptions.Store.ALL));

        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);
        assertThat(parseJson((String) getMetadataDocument(streamId).get(STREAM_HEADERS)), equalTo(Map.of()));
    }

    /**
     * The task of a stream query holds the id of its stream and the security headers of the user who started it, as the task of
     * an async query holds its execution id and its origin headers. The id the task holds is the one the response returns and the
     * one the stream is stored under.
     * <p>
     * The task is looked at when the stream starts, while the query still runs.
     */
    public void testTaskHoldsTheStreamIdAndTheOwner() throws Exception {
        int docCount = indexDocs();
        Authentication owner = Authentication.newRealmAuthentication(
            new User("owner", "role"),
            new Authentication.RealmRef("realm", "file", "node")
        );
        // The security plugin is not loaded in this cluster, so the authentication is put into the request as it would do it.
        Client asOwner = client().filterWithHeader(Map.of(AuthenticationField.AUTHENTICATION_KEY, owner.encode()));

        for (String query : List.of(
            "FROM " + SOURCE_INDEX + " | LIMIT " + docCount,
            "FROM " + SOURCE_INDEX + " | WHERE value < 0",
            "ROW a = 1"
        )) {
            AtomicReference<StreamId> idOfStartedStream = new AtomicReference<>();
            AtomicReference<Task> taskAtStart = new AtomicReference<>();
            // The owner is read when the stream starts, before the client can have the stream id: the task must hold it by then.
            AtomicReference<Map<String, String>> ownerAtStart = new AtomicReference<>();
            List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
                asOwner,
                client(),
                internalCluster().getInstance(EscfBulkService.class),
                internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
                EsqlQueryRequest.syncEsqlQueryRequest(query),
                unlimited(StreamOptions.Store.ALL),
                started -> {
                    idOfStartedStream.set(started.streamId());
                    Task task = StreamQueryTestUtils.taskOfStream(internalCluster(), started.streamId());
                    taskAtStart.set(task);
                    ownerAtStart.set(StreamQueryTestUtils.ownerOfTask(task));
                }
            );

            EsqlStreamQueryRequestTask task = as(taskAtStart.get(), EsqlStreamQueryRequestTask.class);
            assertThat(query, task.getAction(), equalTo(EsqlStreamQueryAction.NAME));
            assertThat("the stream is started with the id of the task", task.streamId(), equalTo(idOfStartedStream.get()));
            assertThat("the id names the task that holds it", task.streamId().taskId().getId(), equalTo(task.getId()));
            assertThat("the task is told of the writer of its stream", task.writerCompletion(), notNullValue());
            safeAwait(task.writerCompletion());

            String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
            assertThat("the response returns the id of the task", streamId, equalTo(task.streamId().encoded()));
            awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);

            assertNotNull("the task must hold its owner when the stream starts", ownerAtStart.get());
            assertThat(query, ownerAtStart.get().keySet(), equalTo(Set.of(AuthenticationField.AUTHENTICATION_KEY)));
            assertThat(
                query,
                AuthenticationContextSerializer.decode(ownerAtStart.get().get(AuthenticationField.AUTHENTICATION_KEY)),
                equalTo(owner)
            );
            assertThat(
                "the task holds the owner that is stored",
                ownerAtStart.get(),
                equalTo(parseJson((String) getMetadataDocument(streamId).get(STREAM_HEADERS)))
            );
        }
    }

    /** The task of a request without an authentication, as with security off, has an owner that is empty, not missing. */
    public void testTaskWithoutAnOwner() throws Exception {
        AtomicReference<Task> taskAtStart = new AtomicReference<>();
        AtomicReference<Map<String, String>> ownerAtStart = new AtomicReference<>();
        StreamQueryTestUtils.executeStreamRequestOverRest(
            client(),
            client(),
            internalCluster().getInstance(EscfBulkService.class),
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("ROW a = 1"),
            unlimited(StreamOptions.Store.NONE),
            started -> {
                Task task = StreamQueryTestUtils.taskOfStream(internalCluster(), started.streamId());
                taskAtStart.set(task);
                ownerAtStart.set(StreamQueryTestUtils.ownerOfTask(task));
            }
        );

        EsqlStreamQueryRequestTask task = as(taskAtStart.get(), EsqlStreamQueryRequestTask.class);
        assertThat("the owner is empty when the stream starts, not missing", ownerAtStart.get(), equalTo(Map.of()));
        assertThat("a stream that stores nothing has no writer", task.writerCompletion(), nullValue());
    }

    public void testConsumerFailureFailsTheAction() {
        int docCount = indexDocs();
        AtomicReference<EsqlStreamSubscription> subscriptionRef = new AtomicReference<>();
        CountDownLatch firstPage = new CountDownLatch(1);
        var consumer = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
                subscriptionRef.set(subscription);
                subscription.requestNext();
            }

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                page.releaseBlocks();
                firstPage.countDown();
            }

            @Override
            public void onComplete(StreamFooter footer) {}

            @Override
            public void onError(StreamFooter footer, Exception e) {}
        };
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT " + docCount)
            .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()));
        ActionFuture<ActionResponse.Empty> future = client().execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(request, consumer, false)
        );

        safeAwait(firstPage);
        subscriptionRef.get().fail(new ElasticsearchException("the consumer failed"));

        expectThrows(ElasticsearchException.class, containsString("the consumer failed"), () -> future.actionGet(TEST_REQUEST_TIMEOUT));
    }

    public void testConsumerFailureAfterTheQueryFinishedFailsTheAction() throws Exception {
        AtomicReference<EsqlStreamSubscription> subscriptionRef = new AtomicReference<>();
        AtomicReference<Exception> streamError = new AtomicReference<>();
        AtomicReference<StreamFooter> errorFooter = new AtomicReference<>();
        CountDownLatch firstPage = new CountDownLatch(1);
        var consumer = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
                subscriptionRef.set(subscription);
                subscription.requestNext();
            }

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                page.releaseBlocks();
                firstPage.countDown();
            }

            @Override
            public void onComplete(StreamFooter footer) {}

            @Override
            public void onError(StreamFooter footer, Exception e) {
                errorFooter.set(footer);
                streamError.set(e);
            }
        };
        long tookBefore = tookCount();
        ActionFuture<ActionResponse.Empty> future = client().execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(EsqlQueryRequest.syncEsqlQueryRequest("ROW a = 1"), consumer, false)
        );

        safeAwait(firstPage);
        // The drivers end before the action sets the footer, so wait for the took metric, which the action records after the footer.
        assertBusy(() -> assertThat(tookCount(), greaterThan(tookBefore)));
        ElasticsearchException failure = new ElasticsearchException("the consumer failed");
        subscriptionRef.get().fail(failure);

        assertThat(streamError.get(), sameInstance(failure));
        assertThat(errorFooter.get().error(), sameInstance(failure));
        assertFalse(errorFooter.get().complete());
        expectThrows(ElasticsearchException.class, containsString("the consumer failed"), () -> future.actionGet(TEST_REQUEST_TIMEOUT));
    }

    public void testCancellationAfterTheQueryFinishedFailsTheAction() throws Exception {
        AtomicReference<Exception> streamError = new AtomicReference<>();
        CountDownLatch firstPage = new CountDownLatch(1);
        CountDownLatch errored = new CountDownLatch(1);
        var consumer = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
                subscription.requestNext();
            }

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                page.releaseBlocks();
                firstPage.countDown();
            }

            @Override
            public void onComplete(StreamFooter footer) {}

            @Override
            public void onError(StreamFooter footer, Exception e) {
                streamError.set(e);
                errored.countDown();
            }
        };
        ActionFuture<ActionResponse.Empty> future = client().execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(EsqlQueryRequest.syncEsqlQueryRequest("ROW a = 1"), consumer, false)
        );

        safeAwait(firstPage);
        assertBusy(
            () -> assertThat(
                client().admin().cluster().prepareListTasks().setActions(DriverTaskRunner.ACTION_NAME).get().getTasks(),
                empty()
            )
        );
        clusterAdmin().prepareCancelTasks().setActions(EsqlStreamQueryAction.NAME).get(TEST_REQUEST_TIMEOUT);

        safeAwait(errored);
        assertThat(streamError.get(), instanceOf(TaskCancelledException.class));
        expectThrows(TaskCancelledException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
    }

    public void testConsumerDemandHoldsBackTheQuery() throws Exception {
        int docCount = indexDocs();
        AtomicReference<EsqlStreamSubscription> subscriptionRef = new AtomicReference<>();
        AtomicInteger pages = new AtomicInteger();
        AtomicInteger rows = new AtomicInteger();
        AtomicBoolean drain = new AtomicBoolean();
        CountDownLatch completed = new CountDownLatch(1);
        var consumer = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
                subscriptionRef.set(subscription);
                subscription.requestNext();
            }

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                pages.incrementAndGet();
                rows.addAndGet(page.getPositionCount());
                page.releaseBlocks();
                if (drain.get()) {
                    subscriptionRef.get().requestNext();
                }
            }

            @Override
            public void onComplete(StreamFooter footer) {
                completed.countDown();
            }

            @Override
            public void onError(StreamFooter footer, Exception e) {}
        };
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT " + docCount)
            .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()));
        ActionFuture<ActionResponse.Empty> future = client().execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(request, consumer, false)
        );

        assertBusy(
            () -> assertTrue(
                client().admin()
                    .cluster()
                    .prepareListTasks()
                    .setActions(DriverTaskRunner.ACTION_NAME)
                    .setDetailed(true)
                    .get()
                    .getTasks()
                    .stream()
                    .anyMatch(task -> waitsForTheConsumer((DriverStatus) task.status()))
            )
        );
        assertThat(pages.get(), equalTo(1));
        assertFalse(future.isDone());

        drain.set(true);
        subscriptionRef.get().requestNext();
        future.actionGet(TEST_REQUEST_TIMEOUT);
        safeAwait(completed);
        assertThat(rows.get(), equalTo(docCount));
    }

    private static boolean waitsForTheConsumer(DriverStatus status) {
        List<DriverSleeps.Sleep> sleeps = status.sleeps().last();
        if (sleeps.isEmpty()) {
            return false;
        }
        DriverSleeps.Sleep sleep = sleeps.getLast();
        return sleep.isStillSleeping() && sleep.reason().equals("streaming_page_consumer");
    }

    public void testStoreOverflow() throws Exception {
        int docCount = indexDocs();
        int maxRows = randomIntBetween(1, docCount - 1);

        List<String> lines = executeStream(
            "FROM " + SOURCE_INDEX + " | LIMIT " + docCount,
            new StreamOptions(StreamOptions.Store.OVERFLOW, maxRows, StreamOptions.NO_LIMIT)
        );

        assertThat(lines, hasSize(maxRows + 2));// + header and footer
        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);

        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);

        Map<String, Object> metadata = getMetadataDocument(streamId);
        assertThat(((Number) metadata.get(STREAM_TOTAL_ROWS)).longValue(), equalTo((long) docCount));
        int pages = ((Number) metadata.get(STREAM_TOTAL_PAGES)).intValue();

        List<Map<String, Object>> stored = getPageDocuments(streamId);
        assertThat(stored, not(empty()));

        long firstOffset = ((Number) stored.getFirst().get(PAGE_OFFSET_FIELD)).longValue();
        long firstSize = ((Number) stored.getFirst().get(PAGE_SIZE_FIELD)).longValue();
        assertThat("the first stored page must hold the first unsent row", firstOffset, lessThanOrEqualTo((long) maxRows));
        assertThat("the first stored page must hold the first unsent row", firstOffset + firstSize, greaterThan((long) maxRows));
        assertThat("the metadata counts the stored pages", stored.size(), equalTo(pages));
        long offset = firstOffset;
        for (int i = 0; i < stored.size(); i++) {
            Map<String, Object> page = stored.get(i);
            assertThat(((Number) page.get(PAGE_SEQ_FIELD)).intValue(), equalTo(i));
            assertThat(((Number) page.get(PAGE_OFFSET_FIELD)).longValue(), equalTo(offset));
            assertNotNull(page.get(PAGE_FIELD));
            offset += ((Number) page.get(PAGE_SIZE_FIELD)).intValue();
        }
        assertThat("every row after the sent ones must be stored", offset, equalTo((long) docCount));
    }

    /**
     * The pages sent to the client are not stored and not counted: the stored pages are numbered from 0, so the number of pages in
     * the metadata is the number of stored pages.
     */
    public void testStoreOverflowNumbersStoredPagesFromZero() throws Exception {
        int docCount = indexDocs();
        int pageSize = 10;
        // more rows than the first page holds are sent, so the first page is sent and not stored
        int maxRows = randomIntBetween(2 * pageSize, docCount - 1);
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT " + docCount)
            .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), pageSize).build()));

        List<String> lines = executeStream(
            client(),
            internalCluster().getInstance(EscfBulkService.class),
            request,
            new StreamOptions(StreamOptions.Store.OVERFLOW, maxRows, StreamOptions.NO_LIMIT)
        );

        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);
        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);
        int pages = ((Number) getMetadataDocument(streamId).get(STREAM_TOTAL_PAGES)).intValue();

        List<Map<String, Object>> stored = getPageDocuments(streamId);
        assertThat(stored, not(empty()));
        assertThat(((Number) stored.getFirst().get(PAGE_SEQ_FIELD)).intValue(), equalTo(0));
        assertThat(
            "the first page was sent and is not stored",
            ((Number) stored.getFirst().get(PAGE_OFFSET_FIELD)).longValue(),
            greaterThan(0L)
        );
        assertThat(stored.size(), equalTo(pages));
    }

    public void testStoreOverflowWhenResultFitsTheLimit() throws Exception {
        int docCount = indexDocs();
        int maxRows = randomIntBetween(docCount, docCount * 2);

        List<String> lines = executeStream(
            "FROM " + SOURCE_INDEX + " | LIMIT " + docCount,
            new StreamOptions(StreamOptions.Store.OVERFLOW, maxRows, StreamOptions.NO_LIMIT)
        );

        assertThat(lines, hasSize(docCount + 2));// + header and footer
        Map<String, Object> footer = parseJson(lines.getLast());
        assertThat(footer.get("complete"), equalTo(true));
        assertThat(footer, not(hasKey("next_offset")));
        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);

        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);

        Map<String, Object> metadata = getMetadataDocument(streamId);
        assertThat(((Number) metadata.get(STREAM_TOTAL_ROWS)).longValue(), equalTo((long) docCount));
        assertThat("every page was sent, so none overflowed", getPageDocuments(streamId), empty());
    }

    public void testStoreWhenQueryReturnsNoRows() throws Exception {
        StreamOptions.Store store = randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL);

        List<String> lines = executeStream("ROW x = 1 | WHERE x < 0", unlimited(store));

        assertThat(lines, hasSize(2));// header and footer
        Map<String, Object> footer = parseJson(lines.getLast());
        assertThat(footer.get("complete"), equalTo(true));
        assertThat(footer, not(hasKey("next_offset")));
        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);

        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);

        Map<String, Object> metadata = getMetadataDocument(streamId);
        assertThat(((Number) metadata.get(STREAM_TOTAL_ROWS)).longValue(), equalTo(0L));
        assertThat(((Number) metadata.get(STREAM_TOTAL_PAGES)).longValue(), equalTo(0L));
        assertThat("there is nothing to store", getPageDocuments(streamId), empty());
    }

    public void testStoresTimeZone() throws Exception {
        ZoneId zone = randomZone();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("ROW x = 1").set(QuerySettings.TIME_ZONE, zone);

        List<String> lines = executeStream(
            client(),
            internalCluster().getInstance(EscfBulkService.class),
            request,
            new StreamOptions(
                randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL),
                StreamOptions.NO_LIMIT,
                StreamOptions.NO_LIMIT
            )
        );

        String streamId = (String) parseJson(lines.getFirst()).get(STREAM_ID_FIELD);
        assertNotNull("the first line must carry the stream id", streamId);
        awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);
        assertThat(getMetadataDocument(streamId).get(STREAM_ZONE_ID), equalTo(zone.normalized().getId()));
    }

    public void testStoreFailureIsReportedInTheLastLine() throws Exception {
        assertStoreFailureIsReportedInTheLastLine(false);
    }

    public void testStoreFailureAtTheLimitIsReportedInTheLastLine() throws Exception {
        assertStoreFailureIsReportedInTheLastLine(true);
    }

    private void assertStoreFailureIsReportedInTheLastLine(boolean limited) throws Exception {
        int docCount = indexDocs();
        int maxRows = limited ? randomIntBetween(10, docCount - 1) : docCount;
        StreamOptions options = new StreamOptions(
            randomFrom(StreamOptions.Store.OVERFLOW, StreamOptions.Store.ALL),
            limited ? maxRows : StreamOptions.NO_LIMIT,
            StreamOptions.NO_LIMIT
        );

        AtomicReference<Task> taskAtStart = new AtomicReference<>();
        List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
            client(),
            failingClient(),
            directExecutorBulks(),
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT " + docCount),
            options,
            started -> taskAtStart.set(StreamQueryTestUtils.taskOfStream(internalCluster(), started.streamId()))
        );

        assertThat(lines, hasSize(maxRows + 2));
        Map<String, Object> last = parseJson(lines.getLast());
        assertThat(last.get("complete"), equalTo(false));
        assertThat(last.get("status"), equalTo(500));
        assertThat(last, hasKey("error"));
        // Every bulk failed, so the writer writes nothing more and is done.
        EsqlStreamQueryRequestTask task = as(taskAtStart.get(), EsqlStreamQueryRequestTask.class);
        assertThat("a storing stream has a writer", task.writerCompletion(), notNullValue());
        safeAwait(task.writerCompletion());
    }

    private Client failingClient() {
        return new FilterClient(client()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                listener.onFailure(new IllegalStateException("bulk failed"));
            }
        };
    }

    private EscfBulkService directExecutorBulks() {
        return new EscfBulkService(
            internalCluster().getInstance(IndexingPressure.class),
            Runnable::run,
            BigArrays.NON_RECYCLING_INSTANCE.bytesRefRecycler()
        );
    }

    /** Counts the queries in every {@code took} bucket of every node, which is the number of queries that recorded a took time. */
    private long tookCount() throws Exception {
        EsqlStatsRequest request = new EsqlStatsRequest();
        request.includeStats(true);
        long total = 0;
        for (EsqlStatsResponse.NodeStatsResponse node : client().execute(EsqlStatsAction.INSTANCE, request).get().getNodes()) {
            Counters stats = node.getStats();
            if (stats != null && stats.toNestedMap().get("took") instanceof Map<?, ?> took) {
                for (Object count : took.values()) {
                    total += ((Number) count).longValue();
                }
            }
        }
        return total;
    }

    private static Map<String, Object> parseJson(String header) {
        return XContentHelper.convertToMap(JsonXContent.jsonXContent, header, false);
    }

    private int indexDocs() {
        int docCount = between(100, 500);
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        return docCount;
    }

    private static StreamOptions unlimited(StreamOptions.Store store) {
        return new StreamOptions(store, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT);
    }

    private List<String> executeStream(String query, StreamOptions options) throws IOException {
        return executeStream(client(), internalCluster().getInstance(EscfBulkService.class), query, options);
    }

    private List<String> executeStream(Client storeClient, EscfBulkService bulks, String query, StreamOptions options) throws IOException {
        return executeStream(storeClient, bulks, EsqlQueryRequest.syncEsqlQueryRequest(query), options);
    }

    private List<String> executeStream(Client storeClient, EscfBulkService bulks, EsqlQueryRequest queryRequest, StreamOptions options)
        throws IOException {
        return executeStream(client(), storeClient, bulks, queryRequest, options);
    }

    private List<String> executeStream(
        Client queryClient,
        Client storeClient,
        EscfBulkService bulks,
        EsqlQueryRequest queryRequest,
        StreamOptions options
    ) throws IOException {
        return StreamQueryTestUtils.executeStreamRequestOverRest(
            queryClient,
            storeClient,
            bulks,
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            queryRequest,
            options
        );
    }

    private Map<String, Object> getMetadataDocument(String id) {
        GetResponse response;
        try {
            response = client().prepareGet(INDEX, id).setRouting(id).get();
        } catch (IndexNotFoundException | NoShardAvailableActionException e) {
            throw new AssertionError("the results index is not ready yet", e);
        }
        assertTrue("document [" + id + "] must exist", response.isExists());
        return response.getSourceAsMap();
    }

    private List<Map<String, Object>> getPageDocuments(String streamId) {
        indicesAdmin().prepareRefresh(INDEX).get();
        List<Map<String, Object>> pages = new ArrayList<>();
        assertResponse(
            prepareSearch(INDEX).setQuery(termQuery(STREAM_ID_FIELD, streamId)).addSort(PAGE_SEQ_FIELD, SortOrder.ASC).setSize(10_000),
            response -> {
                for (SearchHit hit : response.getHits()) {
                    Map<String, Object> source = hit.getSourceAsMap();
                    if (((Number) source.get(PAGE_SEQ_FIELD)).intValue() >= 0) {
                        pages.add(source);
                    }
                }
            }
        );
        return pages;
    }
}
