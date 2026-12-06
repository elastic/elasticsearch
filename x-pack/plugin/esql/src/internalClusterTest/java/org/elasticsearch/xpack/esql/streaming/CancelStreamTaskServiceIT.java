/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/**
 * What {@link CancelStreamTaskService} does to the stored stream, against the real stream index: a {@code RUNNING} stream is marked
 * {@code CANCELED}, a final status is kept, and a failure of the store is passed on after the task was cancelled. Finding the task is
 * tested in {@code CancelStreamTaskServiceTests}.
 * <p>
 * The stream tasks are only registered with the task manager, with no writer: the tests store the metadata, and the final status of a
 * writer, themselves. A real writer is in {@code EsqlStreamDeleteIT}.
 */
public class CancelStreamTaskServiceIT extends AbstractEsqlIntegTestCase {

    private static final String UNKNOWN_STATUS = "FROM_A_NEWER_NODE";

    private String nodeId;
    private TaskManager taskManager;
    private Client nodeClient;

    /** The stream task of the test, which is unregistered after it if nothing cancelled it. */
    private EsqlStreamQueryRequestTask registeredTask;

    @Before
    public void chooseNode() {
        String nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
        taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
        nodeClient = client(nodeName);
    }

    @After
    public void unregisterStreamTask() {
        if (registeredTask != null && taskManager.getTask(registeredTask.getId()) == registeredTask) {
            taskManager.unregister(registeredTask);
        }
    }

    public void testRunningStreamIsMarkedCanceled() throws IOException {
        StoredStream stream = registerStoredStream();
        assertThat(cancel(nodeClient, stream.task()), is(true));
        assertThat(stream.task().isCancelled(), is(true));
        assertThat(stored(stream.started()), equalTo(stream.started().canceled()));
    }

    public void testTaskOfAStreamWithAFinalStatusIsNotCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = started(task);
        StreamMetadata finalStatus = store(
            randomFrom(
                started.complete(randomBoolean(), randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong()),
                started.failed(randomBoolean(), randomNonNegativeLong(), new RuntimeException("test")),
                started.canceled()
            )
        );
        assertThat(cancel(nodeClient, task), is(false));
        assertThat(task.isCancelled(), is(false));
        assertThat(stored(started), equalTo(finalStatus));
    }

    public void testTaskIsCancelledAndNothingIsWrittenWhenNoMetadataIsStored() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        assertThat(cancel(nodeClient, task), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(isStored(task.streamId().encoded()), is(false));
    }

    public void testFinalStatusOfTheWriterStoredBeforeTheSecondReadIsKept() throws IOException {
        StoredStream stream = registerStoredStream();
        StreamMetadata ofTheWriter = stream.started().complete(false, 5, 1, 10);
        assertThat(cancel(writerStoresBeforeTheSecondRead(ofTheWriter), stream.task()), is(true));
        assertThat(stream.task().isCancelled(), is(true));
        assertThat(stored(stream.started()), equalTo(ofTheWriter));
    }

    public void testFinalStatusOfTheWriterStoredBetweenTheReadAndTheMarkIsKept() throws IOException {
        StoredStream stream = registerStoredStream();
        StreamMetadata ofTheWriter = stream.started().complete(false, 5, 1, 10);
        assertThat(cancel(writerStoresAfterTheSecondRead(ofTheWriter), stream.task()), is(true));
        assertThat(stream.task().isCancelled(), is(true));
        assertThat(stored(stream.started()), equalTo(ofTheWriter));
    }

    public void testTaskIsCancelledWhenTheFirstReadFails() throws IOException {
        StoredStream stream = registerStoredStream();
        Client firstGetFails = failingCalls(
            TransportGetAction.TYPE,
            call -> call == 1,
            new IllegalStateException("simulated failure of the read")
        );
        assertThat(cancel(firstGetFails, stream.task()), is(true));
        assertThat(stream.task().isCancelled(), is(true));
        assertThat(stored(stream.started()), equalTo(stream.started().canceled()));
    }

    public void testFailureOfTheReadBeforeTheMarkIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        StoredStream stream = registerStoredStream();
        Exception failure = new IllegalStateException("simulated failure of the second read");
        assertCancelledButNotMarked(failingCalls(TransportGetAction.TYPE, call -> call >= 2, failure), stream, failure);
    }

    public void testFailureOfBothReadsIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        StoredStream stream = registerStoredStream();
        Exception failure = new IllegalStateException("simulated failure of every read");
        assertCancelledButNotMarked(failingCalls(TransportGetAction.TYPE, call -> true, failure), stream, failure);
    }

    public void testFailureOfTheMarkIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        StoredStream stream = registerStoredStream();
        Exception failure = new EsRejectedExecutionException("simulated rejection of the index request");
        Exception thrown = assertCancelledButNotMarked(failingCalls(TransportIndexAction.TYPE, call -> true, failure), stream, failure);
        assertThat(ExceptionsHelper.status(thrown), equalTo(RestStatus.TOO_MANY_REQUESTS));
    }

    public void testFailureToParseTheStoredMetadataIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        storeUnparsableMetadata(started(task));
        // the first read fails, so the task is cancelled; the read to mark the stream fails too, and nothing is marked
        expectThrows(IllegalArgumentException.class, () -> cancel(nodeClient, task));
        assertThat(task.isCancelled(), is(true));
        assertThat(rawGet(task.streamId().encoded()).getSourceAsMap().get(STREAM_STATUS), equalTo(UNKNOWN_STATUS));
    }

    public void testNoStreamTaskRunningDoesNotReadTheStoredMetadata() throws IOException {
        StreamId streamId = StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong()));
        storeUnparsableMetadata(started(streamId));
        assertThat(cancel(nodeClient, streamId), is(false));
    }

    // helpers

    private record StoredStream(EsqlStreamQueryRequestTask task, StreamMetadata started) {}

    private StoredStream registerStoredStream() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        return new StoredStream(task, store(started(task)));
    }

    private EsqlStreamQueryRequestTask registerStreamTask() {
        EsqlStreamQueryRequestTask task = (EsqlStreamQueryRequestTask) taskManager.register(
            "transport",
            EsqlStreamQueryAction.NAME,
            new TaskAwareRequest() {
                @Override
                public void setParentTask(TaskId taskId) {}

                @Override
                public void setRequestId(long requestId) {}

                @Override
                public TaskId getParentTask() {
                    return TaskId.EMPTY_TASK_ID;
                }

                @Override
                public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                    StreamId streamId = StreamId.newStreamId(new TaskId(nodeId, id));
                    return new EsqlStreamQueryRequestTask(
                        "a stream task of a test",
                        id,
                        type,
                        action,
                        parentTaskId,
                        headers,
                        new EsqlQueryStatus(new AsyncExecutionId(UUIDs.randomBase64UUID(random()), streamId.taskId()), null),
                        streamId
                    );
                }
            }
        );
        task.setOriginHeaders(Map.of());
        registeredTask = task;
        task.addListener(() -> nodeClient.threadPool().generic().execute(() -> taskManager.unregister(task)));
        return task;
    }

    private StreamMetadata store(StreamMetadata metadata) throws IOException {
        nodeClient.index(StreamMetadataDocument.indexRequest(metadata)).actionGet();
        return metadata;
    }

    private StreamMetadata started(EsqlStreamQueryRequestTask task) {
        return started(task.streamId());
    }

    private StreamMetadata started(StreamId streamId) {
        return StreamMetadata.started(
            streamId.encoded(),
            streamId.taskId(),
            Instant.ofEpochMilli(System.currentTimeMillis()).plusSeconds(randomIntBetween(30, 3600)),
            ZoneOffset.UTC,
            randomList(1, 5, () -> new ColumnInfoImpl(randomIdentifier(), randomFrom("integer", "long", "keyword"), null)),
            Map.of(),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(5, 30))
        );
    }

    private boolean cancel(Client storeClient, EsqlStreamQueryRequestTask task) {
        return cancel(storeClient, task.streamId());
    }

    private boolean cancel(Client storeClient, StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(storeClient).cancel(streamId, result);
        return result.actionGet();
    }

    private CancelStreamTaskService service(Client client) {
        return new CancelStreamTaskService(taskManager, client, internalCluster().getInstance(ProjectResolver.class));
    }

    private StreamMetadata stored(StreamMetadata stream) throws IOException {
        GetResponse response = rawGet(stream.streamId());
        assertThat(response.isExists(), is(true));
        return StreamMetadataDocument.fromSource(response.getSourceAsMap());
    }

    private boolean isStored(String streamId) {
        try {
            return rawGet(streamId).isExists();
        } catch (IndexNotFoundException e) {
            // no stream has been stored in this cluster yet
            return false;
        }
    }

    private GetResponse rawGet(String streamId) {
        return nodeClient.prepareGet(INDEX, streamId).setRouting(streamId).get();
    }

    /** A client where the writer stores its final status after the task was cancelled and before the cancel reads the metadata again. */
    private Client writerStoresBeforeTheSecondRead(StreamMetadata ofTheWriter) {
        AtomicInteger gets = new AtomicInteger();
        return new FilterClient(nodeClient) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE && gets.incrementAndGet() == 2) {
                    try {
                        nodeClient.index(StreamMetadataDocument.indexRequest(ofTheWriter)).actionGet();
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                }
                super.doExecute(action, request, listener);
            }
        };
    }

    /** A client where the writer stores its final status after the cancel has read the metadata and before it replaces it. */
    private Client writerStoresAfterTheSecondRead(StreamMetadata ofTheWriter) {
        AtomicInteger gets = new AtomicInteger();
        return new FilterClient(nodeClient) {
            @Override
            @SuppressWarnings("unchecked") // the response type of a get is GetResponse
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                // the first read is the one of the status before the cancel, the second the one before the replacement
                if (action == TransportGetAction.TYPE && gets.incrementAndGet() == 2) {
                    super.doExecute(action, request, listener.delegateFailureAndWrap((l, response) -> {
                        try {
                            // the index request is sent on, and answered, before the cancel goes on with the response of the read
                            nodeClient.index(
                                StreamMetadataDocument.indexRequest(ofTheWriter),
                                l.delegateFailureAndWrap((l2, indexed) -> l2.onResponse(response))
                            );
                        } catch (IOException e) {
                            l.onFailure(e);
                        }
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    private Client failingCalls(ActionType<?> type, IntPredicate failsOn, Exception failure) {
        AtomicInteger calls = new AtomicInteger();
        return new FilterClient(nodeClient) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == type && failsOn.test(calls.incrementAndGet())) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    private Exception assertCancelledButNotMarked(Client storeClient, StoredStream stream, Exception failure) throws IOException {
        Exception thrown = expectThrows(failure.getClass(), equalTo(failure.getMessage()), () -> cancel(storeClient, stream.task()));
        assertThat(stream.task().isCancelled(), is(true));
        // nothing was marked: the stream still has the status it had
        assertThat(stored(stream.started()), equalTo(stream.started()));
        return thrown;
    }

    private void storeUnparsableMetadata(StreamMetadata metadata) throws IOException {
        IndexRequest unparsable = StreamMetadataDocument.indexRequest(metadata);
        Map<String, Object> source = XContentHelper.convertToMap(unparsable.source(), false, unparsable.getContentType()).v2();
        source.put(STREAM_STATUS, UNKNOWN_STATUS);
        nodeClient.index(unparsable.source(source)).actionGet();
    }
}
