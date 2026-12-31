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
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.support.PlainActionFuture;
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
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.tasks.Task;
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
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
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
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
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
            assertBusy(() -> assertThat(streamTasks(), empty()));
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
        holdBulksToTheStreamIndexAfterTheFirst();
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        // the writer was cancelled with the task: it has sent the bulk request that holds its final status, which is not answered
        assertBusy(() -> {
            synchronized (held) {
                assertThat("the writer has sent its final bulk request", held.size(), greaterThan(0));
            }
        });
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
        holdBulksToTheStreamIndexAfterTheFirst();
        RunningStream stream = startRunningStream(null);
        cancelAndAwaitEnd(stream.task());
        assertBusy(() -> {
            synchronized (held) {
                assertThat("the writer has sent its final bulk request", held.size(), greaterThan(0));
            }
        });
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

    /**
     * With {@code overflow} the rows sent live are not stored, so a disconnect before the response ends cancels the query. Not
     * {@code all}: there the disconnect cancels the query only if it comes before the client got the stream id, which this test
     * does not wait for. A disconnect after it is covered by {@code EsqlStreamDisruptionIT}.
     */
    public void testWriterCompletionIsCompletedWhenTheClientDisconnects() throws Exception {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        scriptPermits.release(pageSize());
        Request request = new Request("POST", "/_query/stream");
        request.setJsonEntity(streamRequestBody("overflow", null));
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
        String streamNode = nodes.stream().filter(name -> nodeId(name).equals(streamId.taskId().getNodeId())).findFirst().orElseThrow();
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

    public void testCancelStreamAcknowledgesOnceTheWriterStoredTheFinalStatus() throws Exception {
        holdBulksToTheStreamIndexAfterTheFirst();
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

    private List<TaskInfo> streamTasks() {
        return client().admin().cluster().prepareListTasks().setActions(EsqlStreamQueryAction.NAME).get().getTasks();
    }

    private static PlainActionFuture<Response> deleteAsync(RestClient restClient, StreamId streamId) {
        PlainActionFuture<Response> deleted = new PlainActionFuture<>();
        restClient.performRequestAsync(new Request("DELETE", "/_query/stream/" + streamId.encoded()), new ResponseListener() {
            @Override
            public void onSuccess(Response response) {
                deleted.onResponse(response);
            }

            @Override
            public void onFailure(Exception exception) {
                deleted.onFailure(exception);
            }
        });
        return deleted;
    }

    private record RunningStream(StreamId streamId, EsqlStreamQueryRequestTask task, Future<StreamOutcome> response) {
        StreamOutcome outcome() throws Exception {
            return response.get(30, TimeUnit.SECONDS);
        }
    }

    /** Starts a stream whose task is blocked in the query after the first page and whose started metadata is stored. */
    private RunningStream startRunningStream(@Nullable Integer maxRows) throws Exception {
        Future<StreamOutcome> response = startStoringStream(maxRows);
        StreamId streamId = awaitStreamId();
        EsqlStreamQueryRequestTask task = awaitBlockedStreamTask(streamId);
        awaitStatus(streamId, StreamMetadata.Status.RUNNING);
        return new RunningStream(streamId, task, response);
    }

    /**
     * Starts the POST with a query that lets its first page through and then blocks, so that its stream task keeps running. The response
     * ends at {@code maxRows} rows if it is not null. The stream id is queued when the first row arrives.
     */
    private Future<StreamOutcome> startStoringStream(@Nullable Integer maxRows) {
        return startStream(randomFrom("all", "overflow"), maxRows);
    }

    private Future<StreamOutcome> startStream(String store, @Nullable Integer maxRows) {
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        scriptPermits.release(pageSize());
        String body = streamRequestBody(store, maxRows);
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

    private String streamRequestBody(String store, @Nullable Integer maxRows) {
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

    private EsqlStreamQueryRequestTask awaitBlockedStreamTask(StreamId streamId) throws Exception {
        // Each row signals before taking a permit. Only the first row of the second page has to wait.
        assertTrue("the query must reach the second page", scriptWaits.tryAcquire(pageSize() + 1, 30, TimeUnit.SECONDS));
        EsqlStreamQueryRequestTask task = as(taskManagerOf(streamId).getTask(streamId.taskId().getId()), EsqlStreamQueryRequestTask.class);
        assertThat(task.streamId(), equalTo(streamId));
        return task;
    }

    private String nodeId(String nodeName) {
        return internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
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

    private void holdBulksToTheStreamIndexAfterTheFirst() {
        holding.set(true);
        AtomicBoolean firstPassed = new AtomicBoolean();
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
