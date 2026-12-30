/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.client.Cancellable;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.ResponseListener;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.FailingFieldPlugin;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.StreamOutcome;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.Read;
import org.elasticsearch.xpack.esql.action.TransportEsqlStreamGetResultsActionIT.MetadataUpdates;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;
import org.elasticsearch.xpack.esql.streaming.CancelStreamRequest;
import org.elasticsearch.xpack.esql.streaming.CancelStreamTaskService;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.parse;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.read;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.readStreamMetadata;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_PAGES;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Cancels the stream task of a {@code POST /_query/stream} that stores its results while the task is still running, and checks what
 * happens to the writer of the stored stream. {@link #testDeleteEndpointStopsARunningStreamAndDeletesIt} deletes such a stream with
 * {@code DELETE /_query/stream/{id}} over HTTP; the delete of streams that are stored is tested in
 * {@code TransportEsqlStreamDeleteActionIT}.
 * <p>
 * The {@code testTaskManagerCancel*} tests cancel the task with the task manager and not with {@code CancelStreamTaskService}, the
 * {@code testServiceCancel*} tests cancel with the service. Neither writes the status of the stream: a {@code CANCELED} status in the
 * index was stored by the writer. A runtime field that blocks the query after its first page keeps the task running, see
 * {@link AbstractPausableIntegTestCase}.
 */
public class EsqlStreamCancelIT extends AbstractPausableIntegTestCase {

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
        assumeTrue("requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    private ExecutorService executor;
    /** Where the stream id is queued when the first row of the POST arrives. */
    private final ArrayBlockingQueue<String> streamIds = new ArrayBlockingQueue<>(1);
    /** The shard bulk requests to the stream index that are held back, each as the call that lets it go on. */
    private final List<CheckedRunnable<Exception>> held = new ArrayList<>();
    private final AtomicBoolean holding = new AtomicBoolean();

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(FailingFieldPlugin.class);
        plugins.add(MetadataUpdates.class);
        return plugins;
    }

    @Before
    public void startExecutor() {
        executor = Executors.newSingleThreadExecutor();
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void cleanUp() throws Exception {
        // unblocks the query and the writer if a test failed before it did
        scriptPermits.release(numberOfDocs());
        releaseHeldBulks();
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        try {
            assertBusy(() -> assertThat(tasks(EsqlStreamQueryAction.NAME), empty()));
            scriptPermits.drainPermits();
        } catch (Exception | AssertionError e) {
            logger.warn("failed to wait for the stream task to end after releasing script permits", e);
        }
        scriptWaits.drainPermits();
        terminate(executor);
    }

    public void testTaskManagerCancelStopsTheWriter() throws Exception {
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        assertWriterStoppedEarly(stream.streamId());
        assertEndedByTheCancellation(stream.outcome(), stream.streamId());
    }

    public void testTaskManagerCancelEndsTheTaskBeforeTheWriterStoresItsFinalStatus() throws Exception {
        holdBulksToTheStreamIndex(false);
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        // the writer was cancelled with the task: it has sent the bulk request that holds its final status, which is not answered
        awaitHeldBulk();
        assertThat("the final status is not stored yet", status(stream.streamId()), equalTo(StreamMetadata.Status.RUNNING));
        releaseHeldBulks();
        awaitStatus(stream.streamId(), StreamMetadata.Status.CANCELED);
        assertEndedByTheCancellation(stream.outcome(), stream.streamId());
    }

    public void testTaskManagerCancelStoresTheTookOfTheResponse() throws Exception {
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        awaitStatus(stream.streamId(), StreamMetadata.Status.CANCELED);
        StreamOutcome outcome = stream.outcome();
        assertEndedByTheCancellation(outcome, stream.streamId());
        assertThat(storedTook(stream.streamId()), equalTo(outcome.terminalLine().get("took")));
    }

    public void testTaskManagerCancelStopsTheWriterAfterTheResponseEndedAtTheLimit() throws Exception {
        int maxRows = between(1, pageSize() - 1);
        RunningStream stream = startRunningStream(maxRows);
        assertEndedAtTheLimit(stream.outcome(), stream.streamId(), maxRows);
        cancelAndAwaitEnd(stream.task());
        assertWriterStoppedEarly(stream.streamId());
    }

    public void testServiceCancelStopsTheWriter() throws Exception {
        RunningStream stream = startRunningStream(null);
        assertThat(cancelWithService(stream), equalTo(true));
        assertWriterStoppedEarly(stream.streamId());
        assertEndedByTheCancellation(stream.outcome(), stream.streamId());
    }

    public void testServiceCancelStopsTheWriterAfterTheResponseEndedAtTheLimit() throws Exception {
        int maxRows = between(1, pageSize() - 1);
        RunningStream stream = startRunningStream(maxRows);
        assertEndedAtTheLimit(stream.outcome(), stream.streamId(), maxRows);
        assertThat(cancelWithService(stream), equalTo(true));
        assertWriterStoppedEarly(stream.streamId());
    }

    public void testWriterCompletionIsCompletedWhenTheFinalStatusIsStored() throws Exception {
        holdBulksToTheStreamIndex(false);
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        awaitHeldBulk();
        // The task has ended, but the bulks of its writer are held, so the writer is not done.
        assertThat("a storing stream has a writer", stream.task().writerCompletion(), notNullValue());
        assertThat(stream.task().writerCompletion().isDone(), equalTo(false));
        releaseHeldBulks();
        safeAwait(stream.task().writerCompletion());
        assertThat(
            "the final status is stored when the writer is done",
            status(stream.streamId()),
            equalTo(StreamMetadata.Status.CANCELED)
        );
    }

    public void testWriterCompletionIsCompletedWhenTheStreamCompletes() throws Exception {
        RunningStream stream = startRunningStream(null);
        scriptPermits.release(numberOfDocs());
        stream.outcome();
        safeAwait(stream.task().writerCompletion());
        assertThat(status(stream.streamId()), equalTo(StreamMetadata.Status.COMPLETE));
        assertRetryPreservesResult(stream.streamId(), StreamMetadata.Status.COMPLETE);
    }

    public void testWriterCompletionIsCompletedWhenTheWriterFails() throws Exception {
        failTheWriterAfterTheStartedMetadata();
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        stream.outcome();
        // The writer failed before it stored its final status. It writes nothing more, so it is done.
        assertThat("a storing stream has a writer", stream.task().writerCompletion(), notNullValue());
        safeAwait(stream.task().writerCompletion());
        assertThat("the final status was not stored", status(stream.streamId()), equalTo(StreamMetadata.Status.RUNNING));
    }

    public void testWriterCompletionIsCompletedWhenTheStreamFails() throws Exception {
        assertAcked(
            prepareCreate("failing").setMapping(
                Strings.format(
                    "{\"runtime\":{\"fail_me\":{\"type\":\"long\",\"script\":{\"source\":\"\",\"lang\":\"%s\"}}}}",
                    FailingFieldPlugin.FAILING_FIELD_LANG
                )
            )
        );
        indexRandom(true, prepareIndex("failing").setSource("x", 1));
        AtomicReference<EsqlStreamQueryRequestTask> taskAtStart = new AtomicReference<>();
        StreamQueryTestUtils.executeStreamRequestOverRest(
            client(),
            client(),
            internalCluster().getInstance(EscfBulkService.class),
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("FROM failing | KEEP fail_me"),
            new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT),
            started -> taskAtStart.set(
                as(StreamQueryTestUtils.taskOfStream(internalCluster(), started.streamId()), EsqlStreamQueryRequestTask.class)
            )
        );
        // The query fails after its stream started, so its writer stores FAILED.
        EsqlStreamQueryRequestTask task = taskAtStart.get();
        assertThat("the stream started", task, notNullValue());
        assertThat("a storing stream has a writer", task.writerCompletion(), notNullValue());
        safeAwait(task.writerCompletion());
        assertThat("the final status is stored when the writer is done", status(task.streamId()), equalTo(StreamMetadata.Status.FAILED));
        assertRetryPreservesResult(task.streamId(), StreamMetadata.Status.FAILED);
    }

    public void testStreamThatStoresNothingHasNoWriterCompletion() throws Exception {
        Future<StreamOutcome> response = startStream("none", null);
        // the response of a stream that stores nothing carries no stream id, so its task is looked up in the task managers
        EsqlStreamQueryRequestTask task = awaitTheOnlyBlockedStreamTask();
        cancelAndAwaitEnd(task);
        response.get(30, TimeUnit.SECONDS);
        assertThat("no writer was started, so a delete has nothing to wait for", task.writerCompletion(), nullValue());
    }

    public void testWriterCompletionWaitsForTheQueryAfterTheResponseEndedAtTheLimit() throws Exception {
        int maxRows = between(1, pageSize() - 1);
        RunningStream stream = startRunningStream(maxRows);
        assertEndedAtTheLimit(stream.outcome(), stream.streamId(), maxRows);
        // The response has ended, but the query goes on and its writer stores the rest.
        assertThat("a storing stream has a writer", stream.task().writerCompletion(), notNullValue());
        assertThat("the writer still stores the rest of the query", stream.task().writerCompletion().isDone(), equalTo(false));
        scriptPermits.release(numberOfDocs());
        safeAwait(stream.task().writerCompletion());
        assertThat(
            "the final status is stored when the writer is done",
            status(stream.streamId()),
            equalTo(StreamMetadata.Status.COMPLETE)
        );
    }

    public void testWriterCompletionIsCompletedWhenTheClientDisconnects() throws Exception {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        scriptPermits.release(pageSize());
        Request request = new Request("POST", "/_query/stream");
        request.setJsonEntity(streamRequestBody(randomFrom("all", "overflow"), null, null));
        Cancellable http = getRestClient().performRequestAsync(request, new ResponseListener() {
            @Override
            public void onSuccess(Response response) {}

            @Override
            public void onFailure(Exception e) {}
        });
        EsqlStreamQueryRequestTask task = awaitTheOnlyBlockedStreamTask();
        assertThat("a storing stream has a writer", task.writerCompletion(), notNullValue());
        assertThat(task.writerCompletion().isDone(), equalTo(false));

        http.cancel();
        // The disconnect cancels the stream task, and the writer stores CANCELED.
        assertBusy(() -> assertTrue("the disconnect cancels the stream task", task.isCancelled()));
        scriptPermits.release(numberOfDocs());
        safeAwait(task.writerCompletion());
        assertThat("the final status is stored when the writer is done", status(task.streamId()), equalTo(StreamMetadata.Status.CANCELED));
    }

    /** A GET already reading the result must see the writer's terminal footer, not be cancelled as a child of the POST. */
    public void testCancelEndpointKeepsTheAttachedStreamAndWakesAWaitingGet() throws Exception {
        RunningStream stream = startRunningStream("all", null);
        StreamId id = stream.streamId();
        Instant expiration = readStreamMetadata(client(), id.encoded()).expiration();
        Read first = get(id, 0, pageSize());
        assertThat(first.values(), hasSize(pageSize()));
        PlainActionFuture<Response> waiting = requestAsync(getRestClient(), getRequest(id, 0, null));
        assertBusy(() -> assertThat("the GET is reading on the shard", tasks(TransportReadStreamPagesAction.NAME + "[s]"), hasSize(1)));

        try (RestClient local = createRestClient(streamNode(id))) {
            // A different stream key for the same task number must not stop either request.
            assertHttpError(local, cancelRequest(StreamId.newStreamId(id.taskId())), 404);
            assertFalse(stream.task().isCancelled());
            PlainActionFuture<Response> cancel = cancelWhileBlocked(local, stream);
            assertFalse(waiting.isDone());
            assertFalse(tasks(EsqlStreamGetResultAction.NAME).getFirst().cancelled());
            scriptPermits.release(numberOfDocs());
            assertCanceled(stream, safeGet(cancel));
        }
        assertEndedByTheCancellation(stream.outcome(), id);
        Read reader = read(safeGet(waiting));
        assertCancellationFooter(reader);
        assertThat(reader.values().subList(0, pageSize()), equalTo(first.values()));
        assertStoredCounts(id, reader.values().size());
        assertThat(readStreamMetadata(client(), id.encoded()).expiration(), equalTo(expiration));

        Read statusOnly = get(id, 0, 0);
        assertThat(statusOnly.values(), empty());
        assertCancellationFooter(statusOnly);
        assertRetryPreservesResult(id, StreamMetadata.Status.CANCELED);
        assertThat(get(id, 0, null).values(), equalTo(reader.values()));
    }

    /** With store: all the client can resume at the limit or replay from row zero. */
    public void testCancelEndpointAfterLimitedPostStoresAll() throws Exception {
        checkDetachedCancellation("all");
    }

    /** Overflow omits the fully delivered first page but retains the page split by the limit. */
    public void testCancelEndpointAfterLimitedPostStoresOverflow() throws Exception {
        checkDetachedCancellation("overflow");
    }

    /** Even a one-byte limit sends the first row. Both storage modes retain the rest of that split page. */
    public void testCancelEndpointAfterByteLimitedPost() throws Exception {
        for (String store : List.of("all", "overflow")) {
            Future<StreamOutcome> response = startStream(store, null, 1);
            StreamId id = awaitStreamId();
            RunningStream stream = new RunningStream(id, awaitBlockedStreamTask(id, null), response);
            StreamOutcome post = stream.outcome();
            assertEndedAtTheLimit(post, id, 1);
            assertThat(post.terminalLine().get("next_offset"), equalTo(1));
            awaitStatus(id, StreamMetadata.Status.RUNNING);
            Read before = get(id, 1, pageSize() - 1);
            assertThat(before.values(), hasSize(pageSize() - 1));
            PlainActionFuture<Response> cancel = cancelWhileBlocked(getRestClient(), stream);
            scriptPermits.release(numberOfDocs());
            assertCanceled(stream, safeGet(cancel));
            Read resumed = get(id, 1, null);
            assertCancellationFooter(resumed);
            assertThat(resumed.values().subList(0, pageSize() - 1), equalTo(before.values()));
            assertStoredCounts(id, 1 + resumed.values().size());
        }
    }

    private void checkDetachedCancellation(String store) throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        int maxRows = pageSize() + between(1, pageSize() - 2);
        RunningStream stream = startRunningStream(store, maxRows);
        StreamId id = stream.streamId();
        StreamOutcome post = stream.outcome();
        assertEndedAtTheLimit(post, id, maxRows);
        assertThat(post.terminalLine().get("next_offset"), equalTo(maxRows));
        int offset = (int) post.terminalLine().get("next_offset");
        int firstStored = store.equals("all") ? 0 : pageSize();
        // Read the stored pages while the writer is paused. Their contents, not how much the POST sent, are the retention guarantee.
        Read before = get(id, firstStored, 2 * pageSize() - firstStored);
        assertThat(before.values(), hasSize(2 * pageSize() - firstStored));
        String owner = streamNode(id);
        String other = randomValueOtherThan(owner, () -> randomFrom(internalCluster().getNodeNames()));
        try (RestClient forwarded = createRestClient(other)) {
            PlainActionFuture<Response> cancel = cancelWhileBlocked(forwarded, stream);
            scriptPermits.release(numberOfDocs());
            assertCanceled(stream, safeGet(cancel));
        }

        Read limited = get(id, offset, 1);
        assertThat(limited.last().get("status"), equalTo(200));
        assertFalse(limited.last().containsKey("error"));
        assertThat(limited.last().get("complete"), equalTo(false));
        assertThat(limited.last().get("next_offset"), equalTo(offset + 1));
        Read rest = get(id, (int) limited.last().get("next_offset"), null);
        assertCancellationFooter(rest);
        List<Long> rows = new ArrayList<>(post.rows().stream().map(row -> ((Number) row.getFirst()).longValue()).toList());
        rows.addAll(limited.values());
        rows.addAll(rest.values());
        assertThat("no row replayed at a resume boundary", rows.stream().distinct().count(), equalTo((long) rows.size()));
        assertThat(rows.subList(firstStored, 2 * pageSize()), equalTo(before.values()));
        assertThat(rest.last().get("next_offset"), equalTo(rows.size()));
        assertThat(get(id, firstStored, null).values(), equalTo(rows.subList(firstStored, rows.size())));
        if (firstStored > 0) {
            assertHttpError(getRestClient(), getRequest(id, 0, null), 400);
        }
        assertStoredCounts(id, rows.size());
    }

    /** A non-storing task has an internal stream id, but it is not a public cancellation target. */
    public void testCancelEndpointDoesNotCancelAStreamThatStoresNothing() throws Exception {
        Future<StreamOutcome> response = startStream("none", null);
        EsqlStreamQueryRequestTask task = awaitTheOnlyBlockedStreamTask();
        assertHttpError(getRestClient(), cancelRequest(task.streamId()), 404);
        assertFalse(task.isCancelled());
        scriptPermits.release(numberOfDocs());
        StreamOutcome outcome = response.get(30, TimeUnit.SECONDS);
        assertThat(outcome.rowCount(), equalTo((long) numberOfDocs()));
        assertThat(outcome.terminalLine().get("complete"), equalTo(true));
    }

    /** Even before the first metadata write the id in the POST header identifies an attached writer. */
    public void testCancelEndpointBeforeTheFirstWrite() throws Exception {
        holdBulksToTheStreamIndex(true);
        RunningStream stream;
        PlainActionFuture<Response> cancel;
        try {
            Future<StreamOutcome> response = startStream("all", null);
            StreamId id = awaitStreamId();
            stream = new RunningStream(id, awaitBlockedStreamTask(id, null), response);
            awaitHeldBulk();
            assertBusy(() -> assertThat(status(id), nullValue()));
            cancel = cancelWhileBlocked(getRestClient(), stream);
            scriptPermits.release(numberOfDocs());
            assertBusy(() -> assertTaskEnded(stream.task()));
            assertFalse("the writer has yet to create the metadata", cancel.isDone());
        } finally {
            releaseHeldBulks();
        }
        assertCanceled(stream, safeGet(cancel));
        assertEndedByTheCancellation(stream.outcome(), stream.streamId());
    }

    /** Only the request that captured the live writer can wait for it. Later requests see an orphan until the update lands. */
    public void testCancelEndpointWaitsForFinalMetadataWhileRetryAndDeleteConflict() throws Exception {
        RunningStream stream = startRunningStream("all", null);
        StreamId id = stream.streamId();
        SubscribableListener<Void> resume = new SubscribableListener<>();
        PlainActionFuture<Void> updating = new PlainActionFuture<>();
        MetadataUpdates.intercept = (request, listener, proceed) -> {
            resume.addListener(ActionListener.running(proceed));
            updating.onResponse(null);
        };
        PlainActionFuture<Response> cancel;
        try {
            cancel = cancelWhileBlocked(getRestClient(), stream);
            scriptPermits.release(numberOfDocs());
            safeGet(updating);
            assertBusy(() -> assertTaskEnded(stream.task()));
            assertThat(status(id), equalTo(StreamMetadata.Status.RUNNING));
            assertHttpError(getRestClient(), cancelRequest(id), 409);
            assertHttpError(getRestClient(), new Request("DELETE", "/_query/stream/" + id.encoded()), 409);
            assertFalse("task removal is not acknowledgement", cancel.isDone());
        } finally {
            MetadataUpdates.intercept = null;
            resume.onResponse(null);
        }
        assertCanceled(stream, safeGet(cancel));
        assertEndedByTheCancellation(stream.outcome(), id);
        assertAcknowledged(safeGet(deleteAsync(getRestClient(), id)));
        assertHttpError(getRestClient(), cancelRequest(id), 404);
        assertThat(status(id), nullValue());
        assertThat(storedPageSeqs(id), empty());
    }

    /** A finished writer that could not publish its terminal status does not justify a successful acknowledgement. */
    public void testCancelEndpointWhenTheFinalUpdateFails() throws Exception {
        RunningStream stream = startRunningStream("all", null);
        StreamId id = stream.streamId();
        Read first = get(id, 0, pageSize());
        MetadataUpdates.intercept = (request, listener, proceed) -> listener.onFailure(new ElasticsearchException("failed final update"));
        try {
            PlainActionFuture<Response> cancel = cancelWhileBlocked(getRestClient(), stream);
            scriptPermits.release(numberOfDocs());
            ExecutionException failure = expectThrows(ExecutionException.class, () -> cancel.get(30, TimeUnit.SECONDS));
            assertThat(StreamQueryTestUtils.status(as(failure.getCause(), ResponseException.class)), equalTo(409));
        } finally {
            MetadataUpdates.intercept = null;
        }
        assertTaskEnded(stream.task());
        assertTrue(stream.task().writerCompletion().isDone());
        assertThat(status(id), equalTo(StreamMetadata.Status.RUNNING));
        assertHttpError(getRestClient(), cancelRequest(id), 409);
        assertThat(get(id, 0, pageSize()).values(), equalTo(first.values()));
        assertEndedByTheCancellation(stream.outcome(), id);
    }

    /** A child ban can fail after the local task was stopped. The failure must reach the caller, and retry must be safe. */
    public void testCancelEndpointPropagatesChildBanFailure() throws Exception {
        RunningStream stream = startRunningStream("all", null);
        StreamId id = stream.streamId();
        String owner = streamNode(id);
        MockTransportService sender = MockTransportService.getInstance(owner);
        // Model an outstanding child on a separate connection so the fault cannot interrupt the actual shard query or writer.
        String childNode = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        TransportService child = internalCluster().getInstance(TransportService.class, childNode);
        PlainActionFuture<Void> attempted = new PlainActionFuture<>();
        sender.addSendBehavior(child, (connection, requestId, action, request, options) -> {
            if (action.equals(TaskCancellationService.BAN_PARENT_ACTION_NAME) && attempted.isDone() == false) {
                attempted.onResponse(null);
                throw new NodeNotConnectedException(connection.getNode(), "failed child ban");
            }
            connection.sendRequest(requestId, action, request, options);
        });
        try {
            var connection = sender.getConnection(child.getLocalNode());
            PlainActionFuture<AcknowledgedResponse> cancel = new PlainActionFuture<>();
            try (var ignored = sender.getTaskManager().registerChildConnection(stream.task().getId(), connection)) {
                client(owner).execute(EsqlStreamCancelAction.INSTANCE, new CancelStreamRequest(id.encoded()), cancel);
                safeGet(attempted);
                assertTrue(stream.task().isCancelled());
            }
            scriptPermits.release(numberOfDocs());
            expectThrows(NodeNotConnectedException.class, () -> cancel.actionGet(TimeValue.timeValueSeconds(30)));
        } finally {
            sender.clearOutboundRules(child);
        }
        safeAwait(stream.task().writerCompletion());
        assertEndedByTheCancellation(stream.outcome(), id);
        assertRetryPreservesResult(id, StreamMetadata.Status.CANCELED);
    }

    /** Losing the cancel response after signalling must not roll back the stop or prevent a safe retry. */
    public void testCancelEndpointClientDisconnectAfterSignalling() throws Exception {
        RunningStream stream = startRunningStream("all", null);
        StreamId id = stream.streamId();
        PlainActionFuture<Response> lost = new PlainActionFuture<>();
        Cancellable request = getRestClient().performRequestAsync(cancelRequest(id), responseListener(lost));
        assertBusy(() -> assertTrue(stream.task().isCancelled()));
        request.cancel();
        ExecutionException failure = expectThrows(ExecutionException.class, () -> lost.get(30, TimeUnit.SECONDS));
        assertThat(failure.getCause(), instanceOf(CancellationException.class));
        assertFalse("the server still waits for the writer task", tasks(EsqlStreamCancelAction.NAME).isEmpty());
        scriptPermits.release(numberOfDocs());
        safeAwait(stream.task().writerCompletion());
        assertEndedByTheCancellation(stream.outcome(), id);
        assertBusy(() -> assertThat(tasks(EsqlStreamCancelAction.NAME), empty()));
        assertRetryPreservesResult(id, StreamMetadata.Status.CANCELED);
        assertCancellationFooter(get(id, 0, null));
    }

    /** A detached query can outlive its result. Cancelling it must not make that result visible again. */
    public void testCancelEndpointStopsAnExpiredLiveStream() throws Exception {
        checkExpiredCancellation(true);
    }

    /** Shortening the keep-alive while cancellation is pending must not invalidate the live task already captured. */
    public void testCancelEndpointWhenTheStreamExpiresDuringTheWait() throws Exception {
        checkExpiredCancellation(false);
    }

    private void checkExpiredCancellation(boolean expireBeforeCancel) throws Exception {
        RunningStream stream = startRunningStream("all", 1);
        StreamId id = stream.streamId();
        assertEndedAtTheLimit(stream.outcome(), id, 1);
        PlainActionFuture<Response> cancel = expireBeforeCancel ? null : cancelWhileBlocked(getRestClient(), stream);
        Request shorten = getRequest(id, 0, 0);
        shorten.addParameter("keep_alive", "1ms");
        assertThat(read(getRestClient().performRequest(shorten)).httpStatus(), equalTo(200));
        Instant expiration = readStreamMetadata(client(), id.encoded()).expiration();
        assertBusy(() -> assertThat(System.currentTimeMillis(), greaterThan(expiration.toEpochMilli())));
        assertHttpError(getRestClient(), getRequest(id, 0, 0), 404);
        if (expireBeforeCancel) {
            cancel = cancelWhileBlocked(getRestClient(), stream);
        }
        scriptPermits.release(numberOfDocs());
        assertCanceled(stream, safeGet(cancel));
        assertThat(readStreamMetadata(client(), id.encoded()).expiration(), equalTo(expiration));
        assertHttpError(getRestClient(), cancelRequest(id), 404);
        Request renew = getRequest(id, 0, 0);
        renew.addParameter("keep_alive", "1h");
        assertHttpError(getRestClient(), renew, 404);
    }

    public void testDeleteEndpointStopsARunningStreamAndDeletesIt() throws Exception {
        RunningStream stream = startRunningStream(null);
        StreamId streamId = stream.streamId();
        // Another node than the one of the stream task if there is one, so that the delete is forwarded. The cluster may have one node.
        List<String> otherNodes = Arrays.stream(internalCluster().getNodeNames())
            .filter(name -> nodeId(name).equals(streamId.taskId().getNodeId()) == false)
            .toList();
        String node = otherNodes.isEmpty() ? internalCluster().getNodeNames()[0] : randomFrom(otherNodes);
        try (RestClient restClient = createRestClient(node)) {
            PlainActionFuture<Response> deleted = deleteAsync(restClient, streamId);
            // the blocked query does not look at the cancellation, so the task ends once the query is let go, as in cancelWithService
            assertBusy(() -> assertTrue("the task is cancelled", stream.task().isCancelled()));
            scriptPermits.release(numberOfDocs());

            Response response = safeGet(deleted);
            assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
            assertThat(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8), containsString("\"acknowledged\":true"));
            assertTaskEnded(stream.task());
            assertEndedByTheCancellation(stream.outcome(), streamId);

            assertThat("the stream is not stored any more", status(streamId), nullValue());
            assertThat("no page is left", storedPageSeqs(streamId), empty());
            ResponseException notFound = expectThrows(
                ResponseException.class,
                () -> restClient.performRequest(new Request("GET", "/_query/stream/" + streamId.encoded()))
            );
            assertThat(notFound.getResponse().getStatusLine().getStatusCode(), equalTo(404));
            notFound = expectThrows(
                ResponseException.class,
                () -> restClient.performRequest(new Request("DELETE", "/_query/stream/" + streamId.encoded()))
            );
            assertThat("the second delete finds nothing", notFound.getResponse().getStatusLine().getStatusCode(), equalTo(404));
        }
    }

    public void testDeleteThatCannotReachTheNodeOfARunningStreamLeavesItRunning() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        RunningStream stream = startRunningStream(null);
        StreamId streamId = stream.streamId();
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = streamNode(streamId);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        // what TransportService#getConnectionOrFail answers when no connection to the node is open
        MockTransportService.getInstance(otherNode)
            .addSendBehavior(
                internalCluster().getInstance(TransportService.class, streamNode),
                (connection, requestId, action, request, options) -> {
                    if (action.equals(EsqlStreamDeleteAction.NAME)) {
                        throw new NodeNotConnectedException(connection.getNode(), "Node not connected");
                    }
                    connection.sendRequest(requestId, action, request, options);
                }
            );
        try (RestClient restClient = createRestClient(otherNode)) {
            Request delete = new Request("DELETE", "/_query/stream/" + streamId.encoded());
            int answer;
            try {
                answer = restClient.performRequest(delete).getStatusLine().getStatusCode();
            } catch (ResponseException e) {
                answer = e.getResponse().getStatusLine().getStatusCode();
            }
            assertThat("the stream task is not cancelled", stream.task().isCancelled(), equalTo(false));
            assertThat("the failure of the forward reaches the caller", answer, equalTo(502));
            assertThat("the stream is not tombstoned", status(streamId), equalTo(StreamMetadata.Status.RUNNING));

            // the node of the stream can be reached again: the delete stops the stream and removes it
            MockTransportService.getInstance(otherNode).clearAllRules();
            PlainActionFuture<Response> deleted = deleteAsync(restClient, streamId);
            assertBusy(() -> assertTrue("the task is cancelled", stream.task().isCancelled()));
            scriptPermits.release(numberOfDocs());
            assertThat(safeGet(deleted).getStatusLine().getStatusCode(), equalTo(200));
            assertTaskEnded(stream.task());
            assertThat("the stream is not stored any more", status(streamId), nullValue());
            assertThat("no page is left", storedPageSeqs(streamId), empty());
        }
    }

    /**
     * The acknowledgement of a cancel says that the final status is stored: the real writer completes only after that write, so the
     * status is read here without waiting for it.
     */
    public void testCancelStreamAcknowledgesOnceTheWriterStoredTheFinalStatus() throws Exception {
        holdBulksToTheStreamIndex(false);
        RunningStream stream = startRunningStream(null);
        CancelStreamTaskService service = cancelService(stream.streamId());
        // Security is off in this cluster: no caller is authenticated, and the stream has no owner.
        StreamSearchSecurity security = new StreamSearchSecurity(
            new SecurityContext(Settings.EMPTY, client().threadPool().getThreadContext()),
            client()
        );
        PlainActionFuture<AcknowledgedResponse> result = new PlainActionFuture<>();
        service.cancelStream(stream.streamId(), security, result);
        // the service reads the stored status before it cancels, and the blocked query does not look at the cancellation
        assertBusy(() -> assertTrue("the task is cancelled", stream.task().isCancelled()));
        assertFalse("not acknowledged while the stream task runs", result.isDone());
        scriptPermits.release(numberOfDocs());
        // the task ends before its writer, whose bulks are held: the final status is not stored
        assertBusy(() -> assertTaskEnded(stream.task()));
        assertThat(status(stream.streamId()), equalTo(StreamMetadata.Status.RUNNING));
        assertFalse("not acknowledged before the writer is done", result.isDone());
        // without a stream task, a cancel does not acknowledge a stream that is still RUNNING
        assertThat(
            safeAwaitFailure(
                ElasticsearchStatusException.class,
                AcknowledgedResponse.class,
                l -> service.cancelStream(stream.streamId(), security, l)
            ).status(),
            equalTo(RestStatus.CONFLICT)
        );
        releaseHeldBulks();
        assertTrue(safeGet(result).isAcknowledged());
        assertThat(status(stream.streamId()), equalTo(StreamMetadata.Status.CANCELED));
        assertTaskEnded(stream.task());
        assertEndedByTheCancellation(stream.outcome(), stream.streamId());
        // without a stream task, a cancel acknowledges the final status that is stored
        PlainActionFuture<AcknowledgedResponse> again = new PlainActionFuture<>();
        service.cancelStream(stream.streamId(), security, again);
        assertTrue(safeGet(again).isAcknowledged());
    }

    // ---- helpers ----

    private List<TaskInfo> tasks(String action) {
        return clusterAdmin().prepareListTasks().setActions(action).get().getTasks();
    }

    private static Request cancelRequest(StreamId id) {
        return new Request("POST", "/_query/stream/" + id.encoded() + "/cancel");
    }

    private static Request getRequest(StreamId id, int offset, @Nullable Integer maxRows) {
        Request request = new Request("GET", "/_query/stream/" + id.encoded());
        request.addParameter("offset", Integer.toString(offset));
        request.addParameter("wait_timeout", "20s");
        if (maxRows != null) {
            request.addParameter("max_rows", maxRows.toString());
        }
        return request;
    }

    private static Read get(StreamId id, int offset, @Nullable Integer maxRows) throws IOException {
        return read(getRestClient().performRequest(getRequest(id, offset, maxRows)));
    }

    private static PlainActionFuture<Response> cancelWhileBlocked(RestClient client, RunningStream stream) throws Exception {
        PlainActionFuture<Response> cancel = requestAsync(client, cancelRequest(stream.streamId()));
        assertBusy(() -> assertTrue("the cancel reached the writer task", stream.task().isCancelled()));
        assertThat(stream.task().getReasonCancelled(), equalTo("cancelled by user"));
        assertFalse("the blocked query has not stopped yet", cancel.isDone());
        return cancel;
    }

    private static void assertHttpError(RestClient client, Request request, int status) {
        ResponseException error = expectThrows(ResponseException.class, () -> client.performRequest(request));
        assertThat(error.getMessage(), StreamQueryTestUtils.status(error), equalTo(status));
    }

    private static void assertAcknowledged(Response response) throws IOException {
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(parse(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8)), equalTo(Map.of("acknowledged", true)));
    }

    private void assertCanceled(RunningStream stream, Response response) throws IOException {
        assertAcknowledged(response);
        // No polling here: the acknowledgement itself guarantees that the writer has published the terminal state.
        assertThat(status(stream.streamId()), equalTo(StreamMetadata.Status.CANCELED));
        assertTrue(stream.task().writerCompletion().isDone());
        assertTaskEnded(stream.task());
        assertThat(clusterAdmin().prepareListTasks().setTargetParentTaskId(stream.streamId().taskId()).get().getTasks(), empty());
    }

    private static void assertCancellationFooter(Read read) {
        assertThat(read.httpStatus(), equalTo(200));
        assertThat(read.last().get("status"), equalTo(400));
        assertThat(read.last().get("is_partial"), equalTo(true));
        assertThat(read.last().get("complete"), equalTo(false));
        assertThat(((Map<?, ?>) read.last().get("error")).get("type"), equalTo("task_cancelled_exception"));
    }

    private void assertStoredCounts(StreamId id, int rows) {
        List<Integer> pages = storedPageSeqs(id);
        assertNoPageMissing(pages);
        Map<String, Object> metadata = client().prepareGet(INDEX, id.encoded()).setRouting(id.encoded()).get().getSourceAsMap();
        assertThat(((Number) metadata.get(STREAM_TOTAL_PAGES)).intValue(), equalTo(pages.size()));
        assertThat(((Number) metadata.get(STREAM_TOTAL_ROWS)).intValue(), equalTo(rows));
        assertThat(rows, lessThan(numberOfDocs()));
    }

    private void assertRetryPreservesResult(StreamId id, StreamMetadata.Status expected) throws IOException {
        StreamMetadata before = readStreamMetadata(client(), id.encoded());
        assertThat(before.status(), equalTo(expected));
        List<Integer> pages = storedPageSeqs(id);
        assertAcknowledged(getRestClient().performRequest(cancelRequest(id)));
        assertThat(readStreamMetadata(client(), id.encoded()), equalTo(before));
        assertThat(storedPageSeqs(id), equalTo(pages));
    }

    private static PlainActionFuture<Response> deleteAsync(RestClient restClient, StreamId streamId) {
        return requestAsync(restClient, new Request("DELETE", "/_query/stream/" + streamId.encoded()));
    }

    private static PlainActionFuture<Response> requestAsync(RestClient restClient, Request request) {
        PlainActionFuture<Response> future = new PlainActionFuture<>();
        restClient.performRequestAsync(request, responseListener(future));
        return future;
    }

    private static ResponseListener responseListener(PlainActionFuture<Response> future) {
        return new ResponseListener() {
            @Override
            public void onSuccess(Response response) {
                future.onResponse(response);
            }

            @Override
            public void onFailure(Exception exception) {
                future.onFailure(exception);
            }
        };
    }

    private record RunningStream(StreamId streamId, EsqlStreamQueryRequestTask task, Future<StreamOutcome> response) {
        StreamOutcome outcome() throws Exception {
            return response.get(30, TimeUnit.SECONDS);
        }
    }

    /** Starts a stream whose task is blocked in the query after the first page and whose started metadata is stored. */
    private RunningStream startRunningStream(@Nullable Integer maxRows) throws Exception {
        return startRunningStream(randomFrom("all", "overflow"), maxRows);
    }

    private RunningStream startRunningStream(String store, @Nullable Integer maxRows) throws Exception {
        Future<StreamOutcome> response = startStream(store, maxRows);
        StreamId streamId = awaitStreamId();
        EsqlStreamQueryRequestTask task = awaitBlockedStreamTask(streamId, maxRows);
        awaitStatus(streamId, StreamMetadata.Status.RUNNING);
        return new RunningStream(streamId, task, response);
    }

    private int rowsBeforePause(@Nullable Integer maxRows) {
        return maxRows == null ? pageSize() : (maxRows / pageSize() + 1) * pageSize();
    }

    /**
     * Lets the first page through, or enough pages to end the POST at {@code maxRows}, and then blocks the query.
     * The stream id is queued when the first row arrives.
     */
    private Future<StreamOutcome> startStream(String store, @Nullable Integer maxRows) {
        return startStream(store, maxRows, null);
    }

    private Future<StreamOutcome> startStream(String store, @Nullable Integer maxRows, @Nullable Integer maxBytes) {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        scriptPermits.release(rowsBeforePause(maxRows));
        String body = streamRequestBody(store, maxRows, maxBytes);
        EsqlStreamTestUtils.StreamGate gate = (lineIndex, line, control) -> {
            // the response of a stream that stores nothing carries no stream id
            if (lineIndex == 0 && "none".equals(store) == false) {
                assertThat(line, instanceOf(Map.class));
                Object streamId = ((Map<?, ?>) line).get(STREAM_ID_FIELD);
                assertThat("the first line carries the stream id", streamId, notNullValue());
                streamIds.offer((String) streamId);
            }
        };
        return executor.submit(() -> EsqlStreamTestUtils.stream(getRestClient(), body, gate));
    }

    private String streamRequestBody(String store, @Nullable Integer maxRows, @Nullable Integer maxBytes) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("query", "FROM test | KEEP foo, pause_me | LIMIT 1000").field("store", store);
            builder.startObject("pragma")
                .field("page_size", pageSize())
                .field(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
                .endObject();
            builder.field("accept_pragma_risks", true);
            if (maxRows != null) {
                builder.field("max_rows", maxRows);
            }
            if (maxBytes != null) {
                builder.field("max_bytes", maxBytes);
            }
            return Strings.toString(builder.endObject());
        } catch (IOException e) {
            throw new AssertionError("failed to build stream request body", e);
        }
    }

    private StreamId awaitStreamId() throws InterruptedException {
        String encoded = streamIds.poll(60, TimeUnit.SECONDS);
        assertThat("the stream did not start", encoded, notNullValue());
        return StreamId.decode(encoded);
    }

    private EsqlStreamQueryRequestTask awaitBlockedStreamTask(StreamId streamId, @Nullable Integer maxRows) throws Exception {
        // The script signals on every row, including those for which a permit was available.
        assertTrue("the query must exhaust its permits", scriptWaits.tryAcquire(rowsBeforePause(maxRows) + 1, 30, TimeUnit.SECONDS));
        EsqlStreamQueryRequestTask task = as(taskManagerOf(streamId).getTask(streamId.taskId().getId()), EsqlStreamQueryRequestTask.class);
        assertThat(task.streamId(), equalTo(streamId));
        return task;
    }

    private String nodeId(String nodeName) {
        return internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
    }

    private String streamNode(StreamId id) {
        return Arrays.stream(internalCluster().getNodeNames())
            .filter(name -> nodeId(name).equals(id.taskId().getNodeId()))
            .findFirst()
            .orElseThrow();
    }

    private void awaitStatus(StreamId streamId, StreamMetadata.Status expected) throws Exception {
        assertBusy(() -> assertThat("the stored status of stream [" + streamId.encoded() + "]", status(streamId), equalTo(expected)));
    }

    private void cancelAndAwaitEnd(EsqlStreamQueryRequestTask task) {
        PlainActionFuture<Void> ended = new PlainActionFuture<>();
        taskManagerOf(task.streamId()).cancelTaskAndDescendants(task, "cancelled by the test", true, ended);
        assertTrue("the task is marked as cancelled right away", task.isCancelled());
        scriptPermits.release(numberOfDocs());
        safeGet(ended);
        assertTaskEnded(task);
    }

    private CancelStreamTaskService cancelService(StreamId streamId) {
        return new CancelStreamTaskService(taskManagerOf(streamId), client(), internalCluster().getInstance(ProjectResolver.class));
    }

    private boolean cancelWithService(RunningStream stream) throws Exception {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        cancelService(stream.streamId()).cancelTask(stream.streamId(), result);
        // the service reads the stored status before it cancels, and the blocked query does not look at the cancellation
        assertBusy(() -> assertTrue("the task is cancelled", stream.task().isCancelled()));
        scriptPermits.release(numberOfDocs());
        boolean cancelled = safeGet(result);
        assertTaskEnded(stream.task());
        return cancelled;
    }

    private void assertTaskEnded(EsqlStreamQueryRequestTask task) {
        assertThat("the task has ended", taskManagerOf(task.streamId()).getTask(task.getId()), nullValue());
    }

    private TaskManager taskManagerOf(StreamId streamId) {
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            if (transportService.getLocalNode().getId().equals(streamId.taskId().getNodeId())) {
                return transportService.getTaskManager();
            }
        }
        throw new AssertionError("no node has the id [" + streamId.taskId().getNodeId() + "]");
    }

    private void holdBulksToTheStreamIndex(boolean includeFirst) {
        holding.set(true);
        AtomicBoolean firstPassed = new AtomicBoolean(includeFirst);
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    // the primary phase of the shard bulk wraps the request
                    boolean toTheStreamIndex = request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(INDEX);
                    if (toTheStreamIndex == false || firstPassed.compareAndSet(false, true)) {
                        handler.messageReceived(request, channel, task);
                        return;
                    }
                    synchronized (held) {
                        if (holding.get()) {
                            held.add(() -> handler.messageReceived(request, channel, task));
                            return;
                        }
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
    }

    private void awaitHeldBulk() throws Exception {
        assertBusy(() -> {
            synchronized (held) {
                assertThat("the writer has sent a bulk request", held.size(), greaterThan(0));
            }
        });
    }

    private void releaseHeldBulks() throws Exception {
        List<CheckedRunnable<Exception>> toRelease;
        synchronized (held) {
            holding.set(false);
            toRelease = List.copyOf(held);
            held.clear();
        }
        for (CheckedRunnable<Exception> bulk : toRelease) {
            bulk.run();
        }
    }

    private StreamMetadata.Status status(StreamId streamId) {
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        new SystemIndexStreamReader(createSystemIndexClient(client(), ProjectId.DEFAULT)).getStreamMetadata(streamId.encoded(), future);
        try {
            return future.actionGet().status();
        } catch (ResourceNotFoundException e) {
            return null;
        } catch (NoShardAvailableActionException e) {
            // the index is created by the first write, and its shard may not be started yet: callers retry
            throw new AssertionError("the results index is not ready yet", e);
        }
    }

    private Object storedTook(StreamId streamId) throws IOException {
        Request request = new Request("GET", "/_query/stream/" + streamId.encoded());
        request.addParameter("max_rows", "0");
        Response response;
        try {
            response = getRestClient().performRequest(request);
        } catch (ResponseException e) {
            response = e.getResponse();
        }
        Object footer = EsqlStreamTestUtils.parseNdjson(response).getLast();
        assertThat(footer, instanceOf(Map.class));
        return ((Map<?, ?>) footer).get("took");
    }

    private List<Integer> storedPageSeqs(StreamId streamId) {
        indicesAdmin().prepareRefresh(INDEX).get();
        List<Integer> seqs = new ArrayList<>();
        assertResponse(prepareSearch(INDEX).setQuery(termQuery(STREAM_ID_FIELD, streamId.encoded())).setSize(10_000), response -> {
            for (SearchHit hit : response.getHits()) {
                int seq = ((Number) hit.getSourceAsMap().get(PAGE_SEQ_FIELD)).intValue();
                if (seq >= 0) {
                    seqs.add(seq);
                }
            }
        });
        seqs.sort(Integer::compare);
        return seqs;
    }

    private int totalPages() {
        return (numberOfDocs() + pageSize() - 1) / pageSize();
    }

    private static void assertNoPageMissing(List<Integer> seqs) {
        for (int i = 0; i < seqs.size(); i++) {
            assertThat(seqs.get(i), equalTo(seqs.get(0) + i));
        }
    }

    private void assertWriterStoppedEarly(StreamId streamId) throws Exception {
        awaitStatus(streamId, StreamMetadata.Status.CANCELED);
        List<Integer> seqs = storedPageSeqs(streamId);
        assertThat("the writer stopped storing pages when the task was cancelled", seqs.size(), lessThan(totalPages()));
        assertNoPageMissing(seqs);
    }

    private void assertEndedByTheCancellation(StreamOutcome outcome, StreamId streamId) {
        assertStreamStarted(outcome, streamId);
        assertThat(outcome.terminal(), equalTo(EsqlStreamTestUtils.Terminal.ERROR));
        assertThat(outcome.errorType(), equalTo("task_cancelled_exception"));
        assertThat("the first page was sent", outcome.rowCount(), greaterThanOrEqualTo((long) pageSize()));
        assertThat("the query was stopped before it was done", outcome.rowCount(), lessThan((long) numberOfDocs()));
        assertThat(outcome.terminalLine().get("next_offset"), equalTo((int) outcome.rowCount()));
    }

    private void assertEndedAtTheLimit(StreamOutcome outcome, StreamId streamId, int maxRows) {
        assertStreamStarted(outcome, streamId);
        assertThat(outcome.rowCount(), equalTo((long) maxRows));
        assertThat(outcome.terminal(), equalTo(EsqlStreamTestUtils.Terminal.FOOTER));
        assertThat("the query did not finish", outcome.terminalLine().get("complete"), equalTo(false));
    }

    private static void assertStreamStarted(StreamOutcome outcome, StreamId streamId) {
        assertThat(outcome.transportFailure(), nullValue());
        assertThat(outcome.httpStatus(), equalTo(200));
        assertThat(((Map<?, ?>) outcome.lines().getFirst()).get(STREAM_ID_FIELD), equalTo(streamId.encoded()));
    }

    private EsqlStreamQueryRequestTask awaitTheOnlyBlockedStreamTask() throws InterruptedException {
        assertTrue("the query must reach the blocking field", scriptWaits.tryAcquire(30, TimeUnit.SECONDS));
        EsqlStreamQueryRequestTask task = null;
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            for (Task candidate : transportService.getTaskManager().getTasks().values()) {
                if (candidate instanceof EsqlStreamQueryRequestTask streamTask) {
                    task = streamTask;
                }
            }
        }
        assertThat("the stream task is running", task, notNullValue());
        return task;
    }

    private void failTheWriterAfterTheStartedMetadata() {
        AtomicBoolean firstPassed = new AtomicBoolean();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    boolean toTheStreamIndex = request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(INDEX);
                    if (toTheStreamIndex == false || firstPassed.compareAndSet(false, true)) {
                        handler.messageReceived(request, channel, task);
                    } else {
                        channel.sendResponse(new ElasticsearchException("simulated failure of a bulk to the stream index"));
                    }
                });
        }
    }
}
