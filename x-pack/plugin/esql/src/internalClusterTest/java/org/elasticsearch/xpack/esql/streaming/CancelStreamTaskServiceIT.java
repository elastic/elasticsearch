/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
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
import org.elasticsearch.common.settings.Settings;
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
import org.elasticsearch.xpack.core.security.SecurityContext;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/**
 * What {@link CancelStreamTaskService} does to the stored stream once the stream task has ended, against the real stream index: a
 * {@code RUNNING} stream is marked {@code CANCELED}, and a final status that is there already, or stored by the writer in the meantime,
 * is kept. Finding the task and checking the caller are in {@code CancelStreamTaskServiceTests}.
 * <p>
 * No writer is attached to the stream tasks here: a task is only registered with the task manager, so cancelling it stores nothing, and
 * the tests store the metadata, and the final status of a writer, themselves. A real writer is in {@code EsqlStreamDeleteStoredStreamIT}.
 */
public class CancelStreamTaskServiceIT extends AbstractEsqlIntegTestCase {

    private String nodeId;
    private TaskManager taskManager;
    private Client nodeClient;

    /** The stream tasks of the test that nothing cancelled, which do not end by themselves. */
    private final List<EsqlStreamQueryRequestTask> registered = new ArrayList<>();

    @After
    public void unregisterStreamTasks() {
        registered.stream().filter(task -> taskManager.getTask(task.getId()) == task).forEach(taskManager::unregister);
    }

    @Before
    public void chooseNode() {
        String nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
        taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
        nodeClient = client(nodeName);
    }

    public void testRunningStreamIsMarkedCanceled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        assertThat(cancel(nodeClient, task), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(stored(started), equalTo(started.canceled()));
    }

    public void testStreamWithAFinalStatusIsNotCancelled() throws IOException {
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

    public void testNothingIsStoredWhenNoMetadataIsStored() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        assertThat(cancel(nodeClient, task), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(isStored(task.streamId().encoded()), is(false));
    }

    public void testFinalStatusOfTheWriterStoredAfterTheReadIsKept() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        StreamMetadata ofTheWriter = started.complete(false, 5, 1, 10);
        AtomicInteger gets = new AtomicInteger();
        Client writerWins = new FilterClient(nodeClient) {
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
        assertThat(cancel(writerWins, task), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(stored(started), equalTo(ofTheWriter));
    }

    public void testTaskIsCancelledWhenItsStatusCannotBeRead() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        Client firstGetFails = failingCalls(
            TransportGetAction.TYPE,
            call -> call == 1,
            new IllegalStateException("simulated failure of the read")
        );
        assertThat(cancel(firstGetFails, task), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(stored(started), equalTo(started.canceled()));
    }

    public void testFailureOfTheReadBeforeTheMarkIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        Exception failure = new IllegalStateException("simulated failure of the second read");
        assertCancelledButNotMarked(failingCalls(TransportGetAction.TYPE, call -> call >= 2, failure), task, started, failure);
    }

    public void testFailureOfEveryReadIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        Exception failure = new IllegalStateException("simulated failure of every read");
        assertCancelledButNotMarked(failingCalls(TransportGetAction.TYPE, call -> true, failure), task, started, failure);
    }

    public void testFailureToMarkIsPassedOnAfterTheTaskWasCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = store(started(task));
        Exception failure = new EsRejectedExecutionException("simulated rejection of the index request");
        Exception thrown = assertCancelledButNotMarked(
            failingCalls(TransportIndexAction.TYPE, call -> true, failure),
            task,
            started,
            failure
        );
        assertThat(ExceptionsHelper.status(thrown), equalTo(RestStatus.TOO_MANY_REQUESTS));
    }

    public void testStoredMetadataThatCannotBeParsedFailsTheCancelAfterTheTaskWasCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        storeWithStatusOfANewerNode(started(task));

        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(nodeClient).cancel(task.streamId(), result);

        // the first read fails, so the task is cancelled; the read to mark the stream fails too, and nothing is marked
        expectThrows(IllegalArgumentException.class, result::actionGet);
        assertThat(task.isCancelled(), is(true));
        GetResponse stored = nodeClient.prepareGet(INDEX, task.streamId().encoded()).setRouting(task.streamId().encoded()).get();
        assertThat(stored.getSourceAsMap().get(STREAM_STATUS), equalTo("FROM_A_NEWER_NODE"));
    }

    /**
     * The failure of the read must not tell a caller that is not known to own the stream that it exists: with no stream task to cancel and
     * no privilege, the caller gets the not found of an unknown stream, as the async delete gives for every failure of this read.
     */
    public void testUnparsableStoredMetadataIsNotFoundWhenNoStreamTaskIsRunning() throws IOException {
        StreamId streamId = StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong()));
        storeWithStatusOfANewerNode(started(streamId));

        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(nodeClient).cancel(streamId, result);

        expectThrows(ResourceNotFoundException.class, equalTo(streamId.encoded()), result::actionGet);
    }

    // helpers

    /** Stores the metadata as a node that is newer than this one may leave it: with a status that this node does not know. */
    private void storeWithStatusOfANewerNode(StreamMetadata metadata) throws IOException {
        IndexRequest unparsable = StreamMetadataDocument.indexRequest(metadata);
        Map<String, Object> source = XContentHelper.convertToMap(unparsable.source(), false, unparsable.getContentType()).v2();
        source.put(STREAM_STATUS, "FROM_A_NEWER_NODE");
        nodeClient.index(unparsable.source(source)).actionGet();
    }

    /** A client whose requests of the action fail when {@code failsOn} accepts their number, counted from 1. Other requests are sent on. */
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

    private Exception assertCancelledButNotMarked(
        Client storeClient,
        EsqlStreamQueryRequestTask task,
        StreamMetadata started,
        Exception failure
    ) throws IOException {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(storeClient).cancel(task.streamId(), result);
        Exception thrown = expectThrows(failure.getClass(), equalTo(failure.getMessage()), result::actionGet);
        assertThat(task.isCancelled(), is(true));
        // nothing was marked: the stream still has the status it had
        assertThat(stored(started), equalTo(started));
        return thrown;
    }

    private boolean cancel(Client storeClient, EsqlStreamQueryRequestTask task) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(storeClient).cancel(task.streamId(), result);
        return result.actionGet();
    }

    /** Security is off in these tests: the stream tasks have no owner, so every caller may cancel them. */
    private CancelStreamTaskService service(Client client) {
        StreamSearchSecurity security = new StreamSearchSecurity(
            new SecurityContext(Settings.EMPTY, nodeClient.threadPool().getThreadContext()),
            nodeClient
        );
        return new CancelStreamTaskService(security, taskManager, client, internalCluster().getInstance(ProjectResolver.class));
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

    /** Stores the metadata as the writer of a stream does, and returns it. */
    private StreamMetadata store(StreamMetadata metadata) throws IOException {
        nodeClient.index(StreamMetadataDocument.indexRequest(metadata)).actionGet();
        return metadata;
    }

    private boolean isStored(String streamId) {
        try {
            return nodeClient.prepareGet(INDEX, streamId).setRouting(streamId).get().isExists();
        } catch (IndexNotFoundException e) {
            // no stream has been stored in this cluster yet
            return false;
        }
    }

    /** The metadata that is stored for the stream, which must be there. */
    private StreamMetadata stored(StreamMetadata stream) throws IOException {
        GetResponse response = nodeClient.prepareGet(INDEX, stream.streamId()).setRouting(stream.streamId()).get();
        assertThat(response.isExists(), is(true));
        return StreamMetadataDocument.fromSource(response.getSourceAsMap());
    }

    /**
     * Registers a stream task as the POST creates it, with no owner because security is off. It ends shortly after it is cancelled, as a
     * real one does, and is unregistered after the test if it did not.
     */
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
        registered.add(task);
        task.addListener(() -> nodeClient.threadPool().generic().execute(() -> taskManager.unregister(task)));
        return task;
    }
}
