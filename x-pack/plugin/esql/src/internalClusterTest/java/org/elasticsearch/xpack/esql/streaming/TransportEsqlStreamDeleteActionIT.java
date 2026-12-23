/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.ReceiveTimeoutTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamDeleteAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.StoredStreams;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.StoredStreams.Writer;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamDeleteAction;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.parse;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.range;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.status;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests {@link TransportEsqlStreamDeleteAction} on three nodes, with security off, so every caller owns every stream. That the owner is
 * checked is tested in {@code DeleteStreamResultsServiceIT}. With security on the action is not reachable yet, as
 * {@code EsqlStreamSecurityIT} shows: a test of the delete with security on comes with the {@code RBACEngine} change.
 * <ul>
 *   <li>Routing: the delete runs on the node of the stream task, and when that node has left the cluster, or cannot be reached, it force
 *   deletes what is stored. Streams are stored directly and stream tasks are registered by hand.</li>
 *   <li>{@code DELETE /_query/stream/{id}} over HTTP, sent to every node, of streams that a test writes page by page and of one that a
 *   stream query stored. These need real HTTP and the batch indexing setting, which {@link #setUpStreams} sets.</li>
 * </ul>
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 3, numClientNodes = 0)
public class TransportEsqlStreamDeleteActionIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE_INDEX = "stream_delete_source";

    private StoredStreams streams;
    private String httpNode;

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
        assumeTrue("requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        assumeTrue("requires stored streams", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @Before
    public void setUpStreams() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        streams = new StoredStreams(node -> createRestClient(node));
        httpNode = streams.httpNode();
    }

    @After
    public void tearDownStreams() throws IOException {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        streams.tearDown();
    }

    // ---- happy path

    public void testDeleteRemovesAStoredStreamWhicheverNodeGetsTheRequest() throws Exception {
        streams.createStream("kept").append(2).complete();
        for (String node : internalCluster().getNodeNames()) {
            String label = "delete-via-" + node;
            streams.createStream(label).append(3).complete();
            streams.awaitMetadataStatus(streams.id(label), StreamMetadata.Status.COMPLETE);
            assertThat(streams.get(label).values(), equalTo(range(0, 3)));

            assertDeleted(deleteFrom(node, streams.id(label)));

            assertThat(
                "a delete via [" + node + "]",
                status(expectThrows(ResponseException.class, () -> streams.get(label))),
                equalTo(404)
            );
            assertThat("the metadata is gone", metadata(streams.id(label)), nullValue());
            // the second delete finds nothing
            assertThat(status(expectThrows(ResponseException.class, () -> deleteFrom(node, streams.id(label)))), equalTo(404));
        }
        assertThat("the other stream is left alone", streams.get("kept").values(), equalTo(range(0, 2)));
    }

    public void testDeleteIsForwardedToTheNodeOfTheStreamAndRemovesWhatIsStored() throws Exception {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        AtomicInteger received = countDeleteRequestsReceivedBy(streamNode);
        StreamId id = streamOf(streamNode);
        store(started(id).complete(false, 10, 1, 1));

        assertThat(delete(otherNode, id.encoded()).isAcknowledged(), is(true));

        assertThat("the request was forwarded to the node of the stream", received.get(), equalTo(1));
        assertThat("the stream is deleted", metadata(id.encoded()), nullValue());
        assertThat(status(expectThrows(ResponseException.class, () -> streams.getFrom(otherNode, id.encoded()))), equalTo(404));
        expectThrows(ResourceNotFoundException.class, () -> delete(otherNode, id.encoded()));
        assertThat("the second delete is forwarded too", received.get(), equalTo(2));
    }

    public void testDeleteRemovesAStreamThatPostStored() throws Exception {
        int docCount = between(100, 500);
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        List<String> lines = streams.postAndStore("FROM " + SOURCE_INDEX + " | SORT value | KEEP value | LIMIT " + docCount);
        String streamId = (String) parse(lines.getFirst()).get("stream_id");
        // no writer of the fixture wrote this stream, so it is not waited for in deleteFrom
        streams.awaitMetadataStatusOnEveryCopy(streamId, StreamMetadata.Status.COMPLETE);

        assertDeleted(deleteFrom(randomFrom(internalCluster().getNodeNames()), streamId));

        assertThat(status(expectThrows(ResponseException.class, () -> streams.getFrom(httpNode, streamId))), equalTo(404));
        assertThat(metadata(streamId), nullValue());
    }

    public void testDeleteIsForwardedToTheNodeOfTheTask() {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        assertThat(nodes.size(), greaterThan(1));
        String taskNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(taskNode, () -> randomFrom(nodes));
        EsqlStreamQueryRequestTask task = registerStreamTask(taskNode);
        try {
            // Only the node of the task can cancel the task, so that it is cancelled shows the request got there.
            assertThat(delete(otherNode, task.streamId().encoded()).isAcknowledged(), is(true));
            assertThat(task.isCancelled(), is(true));
        } finally {
            unregisterIfStillRegistered(taskNode, task);
        }
    }

    // ---- a node of the stream that left or cannot be reached

    public void testFinishedStreamOfANodeThatLeftIsDeleted() {
        StreamId id = streamOfANodeThatLeft();
        store(started(id).complete(false, 10, 1, 1));
        assertThat(delete(randomFrom(internalCluster().getNodeNames()), id.encoded()).isAcknowledged(), is(true));
        assertThat(metadata(id.encoded()), nullValue());
    }

    public void testUnknownStreamOfANodeThatLeftIsNotFound() {
        String id = streamOfANodeThatLeft().encoded();
        expectThrows(ResourceNotFoundException.class, () -> delete(randomFrom(internalCluster().getNodeNames()), id));
    }

    public void testStreamOfANodeThatCannotBeReachedIsDeletedWithForce() {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        AtomicInteger fired = failForwardsTo(otherNode, streamNode, new NodeNotConnectedException(nodeOf(streamNode), "cannot be reached"));

        // stored as running, with no task and no writer: the delete is not forced on the node of the stream, so it would be a conflict
        StreamId running = streamOf(streamNode);
        store(started(running));
        assertThat(delete(otherNode, running.encoded()).isAcknowledged(), is(true));
        assertThat("the forward was tried", fired.get(), equalTo(1));
        StreamMetadata tombstone = metadata(running.encoded());
        assertThat("the stream is tombstoned, as it may still be written", tombstone.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat(tombstone.expiration(), equalTo(Instant.EPOCH));

        // a finished stream is deleted
        StreamId finished = streamOf(streamNode);
        store(started(finished).complete(false, 10, 1, 1));
        assertThat(delete(otherNode, finished.encoded()).isAcknowledged(), is(true));
        assertThat(metadata(finished.encoded()), nullValue());

        // a stream that is not stored is not found
        StreamId unknown = streamOf(streamNode);
        expectThrows(ResourceNotFoundException.class, () -> delete(otherNode, unknown.encoded()));
        assertThat("every request was forwarded first", fired.get(), equalTo(3));
    }

    public void testOtherFailureOfTheForwardIsNotAForcedDelete() {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        // a timeout says nothing about the writer: the node of the stream may be alive and still write the stream
        AtomicInteger fired = failForwardsTo(
            otherNode,
            streamNode,
            new ReceiveTimeoutTransportException(nodeOf(streamNode), "indices:data/read/esql/stream/delete", "timed out")
        );
        StreamId running = streamOf(streamNode);
        store(started(running));

        expectThrows(ReceiveTimeoutTransportException.class, () -> delete(otherNode, running.encoded()));
        assertThat(fired.get(), equalTo(1));
        StreamMetadata stored = metadata(running.encoded());
        assertThat("the stream is untouched", stored.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat("the stream is not expired", stored.expiration().isAfter(Instant.now()), is(true));
    }

    /**
     * The node of the stream answers with a connection failure of its own, for instance to the node of a shard of the stream index. It
     * reaches this node inside a {@code RemoteTransportException}, and does not say that the node of the stream cannot be reached.
     */
    public void testConnectionFailureReportedByTheNodeOfTheStreamIsNotAForcedDelete() {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        AtomicInteger answered = new AtomicInteger();
        MockTransportService.getInstance(streamNode)
            .addRequestHandlingBehavior(EsqlStreamDeleteAction.NAME, (handler, request, channel, task) -> {
                answered.incrementAndGet();
                channel.sendResponse(new NodeNotConnectedException(nodeOf(otherNode), "the node of a shard cannot be reached"));
            });
        StreamId running = streamOf(streamNode);
        store(started(running));

        ElasticsearchException failure = expectThrows(ElasticsearchException.class, () -> delete(otherNode, running.encoded()));
        assertThat(ExceptionsHelper.unwrapCause(failure), instanceOf(NodeNotConnectedException.class));
        assertThat("the node of the stream answered", answered.get(), equalTo(1));
        StreamMetadata stored = metadata(running.encoded());
        assertThat("the stream is untouched", stored.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat("the stream is not expired", stored.expiration().isAfter(Instant.now()), is(true));
    }

    // ---- other answers

    public void testFailureOfTheNodeOfTheStreamReachesTheCallerThatForwardedTheRequest() {
        List<String> nodes = List.of(internalCluster().getNodeNames());
        String streamNode = randomFrom(nodes);
        String otherNode = randomValueOtherThan(streamNode, () -> randomFrom(nodes));
        AtomicInteger received = countDeleteRequestsReceivedBy(streamNode);

        // nothing is stored, and no task runs on the node: not found
        StreamId unknown = streamOf(streamNode);
        expectThrows(ResourceNotFoundException.class, () -> delete(streamNode, unknown.encoded()));
        assertThat("a request to the node of the id is not forwarded", received.get(), equalTo(0));
        expectThrows(ResourceNotFoundException.class, () -> delete(otherNode, unknown.encoded()));
        assertThat("a request to another node is forwarded to the node of the id", received.get(), equalTo(1));

        // stored as running, but no task and no writer: nothing says the stream is done, so a conflict
        StreamId running = streamOf(streamNode);
        store(started(running));
        ElasticsearchStatusException conflict = expectThrows(
            ElasticsearchStatusException.class,
            () -> delete(otherNode, running.encoded())
        );
        assertThat(conflict.status(), equalTo(RestStatus.CONFLICT));
        assertThat(received.get(), equalTo(2));
        StreamMetadata stored = metadata(running.encoded());
        assertThat("the stream is untouched", stored.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat("the stream is not expired", stored.expiration().isAfter(Instant.now()), is(true));
    }

    public void testDeleteOfARunningStreamIsAConflictUntilItEnds() throws Exception {
        Writer writer = streams.createStream("running");
        writer.append(2);
        streams.awaitMetadataStatus(streams.id("running"), StreamMetadata.Status.RUNNING);

        ResponseException conflict = expectThrows(ResponseException.class, () -> deleteFrom(httpNode, streams.id("running")));
        assertThat(conflict.getMessage(), status(conflict), equalTo(409));
        assertThat("the stream is untouched", streams.get("running", "wait_timeout", "50ms").values(), equalTo(range(0, 2)));

        writer.complete();
        streams.awaitMetadataStatus(streams.id("running"), StreamMetadata.Status.COMPLETE);
        assertDeleted(deleteFrom(httpNode, streams.id("running")));
        assertThat(status(expectThrows(ResponseException.class, () -> streams.get("running"))), equalTo(404));
    }

    public void testDeleteOfUnknownAndMalformedIdsIsNotFound() throws Exception {
        // nothing was ever stored, so the index does not exist yet: a 404, not an error of the index
        assertThat(status(expectThrows(ResponseException.class, () -> deleteFrom(httpNode, streams.id("unknown")))), equalTo(404));
        streams.createStream("alive").append(1).complete();
        streams.awaitMetadataStatus(streams.id("alive"), StreamMetadata.Status.COMPLETE);
        // the index exists now, and has other streams
        assertThat(status(expectThrows(ResponseException.class, () -> deleteFrom(httpNode, streams.id("unknown")))), equalTo(404));
        for (String id : List.of("*", "_all", "a,b", "not%20base64%20!", randomAlphaOfLength(10))) {
            assertThat("[" + id + "]", status(expectThrows(ResponseException.class, () -> deleteFrom(httpNode, id))), equalTo(404));
        }
        assertThat("no other stream was deleted", streams.get("alive").values(), equalTo(range(0, 1)));
    }

    public void testTombstonedStreamIsNotFoundByReadersAndByAnotherDelete() throws Exception {
        StreamId id = streamOfANodeThatLeft();
        store(started(id));

        assertDeleted(deleteFrom(randomFrom(internalCluster().getNodeNames()), id.encoded()));

        StreamMetadata tombstone = metadata(id.encoded());
        assertThat("the stream is not deleted, as it may still be written", tombstone.status(), equalTo(StreamMetadata.Status.RUNNING));
        assertThat("the stream is expired", tombstone.expiration(), equalTo(Instant.EPOCH));
        for (String node : internalCluster().getNodeNames()) {
            assertThat(
                "a read via [" + node + "]",
                status(expectThrows(ResponseException.class, () -> streams.getFrom(node, id.encoded()))),
                equalTo(404)
            );
            assertThat(
                "a delete via [" + node + "]",
                status(expectThrows(ResponseException.class, () -> deleteFrom(node, id.encoded()))),
                equalTo(404)
            );
        }
    }

    // ---- helpers

    private static DiscoveryNode nodeOf(String nodeName) {
        return internalCluster().getInstance(ClusterService.class, nodeName).localNode();
    }

    /** Makes the requests of {@code fromNode} to {@code toNode} for this action fail with {@code failure}, and counts them. */
    private static AtomicInteger failForwardsTo(String fromNode, String toNode, TransportException failure) {
        AtomicInteger fired = new AtomicInteger();
        MockTransportService.getInstance(fromNode)
            .addSendBehavior(
                internalCluster().getInstance(TransportService.class, toNode),
                (connection, requestId, action, request, options) -> {
                    if (action.equals(EsqlStreamDeleteAction.NAME)) {
                        fired.incrementAndGet();
                        throw failure;
                    }
                    connection.sendRequest(requestId, action, request, options);
                }
            );
        return fired;
    }

    private static StreamId streamOf(String node) {
        String nodeId = internalCluster().getInstance(ClusterService.class, node).localNode().getId();
        return StreamId.newStreamId(new TaskId(nodeId, randomLongBetween(1, 1_000_000)));
    }

    private static StreamId streamOfANodeThatLeft() {
        return new StreamId(
            new TaskId(UUIDs.randomBase64UUID(random()), randomLongBetween(1, 1_000_000)),
            UUIDs.randomBase64UUID(random())
        );
    }

    private EsqlStreamQueryRequestTask registerStreamTask(String nodeName) {
        String nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
        TaskManager taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
        CancellableTask task = (CancellableTask) taskManager.register("transport", EsqlStreamQueryAction.NAME, new TaskAwareRequest() {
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
                return new EsqlStreamQueryRequestTask(
                    "a stream task of a test",
                    id,
                    type,
                    action,
                    parentTaskId,
                    headers,
                    null,
                    StreamId.newStreamId(new TaskId(nodeId, id))
                );
            }
        });
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, nodeName);
        task.addListener(() -> threadPool.generic().execute(() -> taskManager.unregister(task)));
        EsqlStreamQueryRequestTask streamTask = (EsqlStreamQueryRequestTask) task;
        streamTask.setOriginHeaders(Map.of());
        return streamTask;
    }

    private void unregisterIfStillRegistered(String nodeName, EsqlStreamQueryRequestTask task) {
        TaskManager taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
        if (taskManager.getTask(task.getId()) == task) {
            taskManager.unregister(task);
        }
    }

    private AcknowledgedResponse delete(String viaNode, String id) {
        return client(viaNode).execute(EsqlStreamDeleteAction.INSTANCE, new DeleteStreamResultRequest(id)).actionGet();
    }

    private static AtomicInteger countDeleteRequestsReceivedBy(String node) {
        AtomicInteger received = new AtomicInteger();
        MockTransportService.getInstance(node)
            .addRequestHandlingBehavior(EsqlStreamDeleteAction.NAME, (handler, request, channel, task) -> {
                received.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
        return received;
    }

    private static StreamMetadata started(StreamId id) {
        return StreamMetadata.started(
            id.encoded(),
            id.taskId(),
            Instant.now().plusSeconds(3600),
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("n", "long", null)),
            Map.of(),
            List.of()
        );
    }

    private void store(StreamMetadata metadata) {
        try {
            client().index(StreamMetadataDocument.indexRequest(metadata)).actionGet();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        // The first write creates the index, and its replica may not have started yet: wait for it, so every copy has the stream.
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
    }

    private StreamMetadata metadata(String streamId) {
        GetResponse response = client().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, streamId).setRouting(streamId).get();
        if (response.isExists() == false) {
            return null;
        }
        try {
            return StreamMetadataDocument.fromSource(response.getSourceAsMap());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Response deleteFrom(String node, String streamId) throws Exception {
        streams.awaitStored();
        // the delete reads the stored stream from any copy, so every copy must have what the writers stored
        streams.awaitOnEveryCopy();
        Response response = streams.restClient(node).performRequest(new Request("DELETE", "/_query/stream/" + streamId));
        // the stream is gone: later reads must not wait for its writer to show up in the index
        streams.forget(streamId);
        return response;
    }

    private static void assertDeleted(Response response) {
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(entity(response), containsString("\"acknowledged\":true"));
    }

    private static String entity(Response response) {
        try {
            return EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
