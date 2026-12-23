/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexNotFoundException;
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
import java.util.Map;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * How {@link CancelStreamTaskService} uses the stored stream, against the real stream index: the task of a {@code RUNNING} stream is
 * cancelled, the task of a stream with a final status is not, and a status that cannot be read counts as {@code RUNNING}. The service
 * never writes to the index. Finding the task is tested in {@code CancelStreamTaskServiceTests}.
 * <p>
 * The stream tasks are only registered with the task manager, with no writer, so nothing stores a final status after the cancel: the
 * tests store the metadata themselves. A real writer is in {@code EsqlStreamCancelIT}.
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

    public void testTaskOfARunningStreamIsCancelledAndTheStoredStatusIsNotWritten() throws IOException {
        StoredStream stream = registerStoredStream();
        assertThat(cancel(nodeClient, stream.task()), is(true));
        assertThat(stream.task().isCancelled(), is(true));
        assertThat(stored(stream.started()), equalTo(stream.started()));
    }

    public void testTaskOfAStreamWithAFinalStatusIsNotCancelled() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        StreamMetadata started = started(task);
        StreamMetadata finalStatus = store(
            randomFrom(
                started.complete(randomBoolean(), randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong()),
                started.failed(randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong(), new RuntimeException("test")),
                started.canceled(randomNonNegativeLong(), randomNonNegativeLong(), randomNonNegativeLong())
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

    public void testTaskIsNotCancelledWhenTheReadFails() throws IOException {
        StoredStream stream = registerStoredStream();
        IllegalStateException failure = new IllegalStateException("simulated failure of the read");
        assertThat(cancelFailure(failingReads(failure), stream.task().streamId()), is(failure));
        assertThat(stream.task().isCancelled(), is(false));
        assertThat(stored(stream.started()), equalTo(stream.started()));
    }

    public void testTaskIsNotCancelledWhenTheStoredMetadataCannotBeParsed() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        storeUnparsableMetadata(started(task));
        assertThat(cancelFailure(nodeClient, task.streamId()), notNullValue());
        assertThat(task.isCancelled(), is(false));
        assertThat(rawGet(task.streamId().encoded()).getSourceAsMap().get(STREAM_STATUS), equalTo(UNKNOWN_STATUS));
    }

    public void testNoStreamTaskRunningDoesNotReadTheStoredMetadata() throws IOException {
        StreamId streamId = StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong()));
        store(started(streamId));
        assertThat(cancel(failingReads(new AssertionError("the stored metadata must not be read")), streamId), is(false));
    }

    // ---- helpers ----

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

    private Exception cancelFailure(Client storeClient, StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service(storeClient).cancel(streamId, result);
        return expectThrows(Exception.class, result::actionGet);
    }

    private CancelStreamTaskService service(Client client) {
        // Security is off in these tests: the stream tasks have no owner, so every caller may cancel them.
        StreamSearchSecurity security = new StreamSearchSecurity(
            new SecurityContext(Settings.EMPTY, nodeClient.threadPool().getThreadContext()),
            nodeClient
        );
        return new CancelStreamTaskService(security, taskManager, client, internalCluster().getInstance(ProjectResolver.class));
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

    private Client failingReads(Throwable failure) {
        return new FilterClient(nodeClient) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action != TransportGetAction.TYPE) {
                    super.doExecute(action, request, listener);
                } else if (failure instanceof Exception e) {
                    listener.onFailure(e);
                } else {
                    throw (Error) failure;
                }
            }
        };
    }

    private void storeUnparsableMetadata(StreamMetadata metadata) throws IOException {
        IndexRequest unparsable = StreamMetadataDocument.indexRequest(metadata);
        Map<String, Object> source = XContentHelper.convertToMap(unparsable.source(), false, unparsable.getContentType()).v2();
        source.put(STREAM_STATUS, UNKNOWN_STATUS);
        nodeClient.index(unparsable.source(source)).actionGet();
    }
}
