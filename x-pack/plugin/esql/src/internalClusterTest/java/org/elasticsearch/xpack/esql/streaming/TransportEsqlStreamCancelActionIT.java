/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.ActionNotFoundTransportException;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamCancelAction;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.StoredStreams;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamCancelAction;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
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
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.hamcrest.Matchers.equalTo;

/**
 * Exercises {@link TransportEsqlStreamCancelAction} without live query tasks. The stored result must survive cancellation,
 * whether the request reaches the original node, fails to reach it, or finds that the node has left.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 2, numClientNodes = 0)
public class TransportEsqlStreamCancelActionIT extends AbstractEsqlIntegTestCase {

    private StoredStreams streams;

    @BeforeClass
    public static void requireStreaming() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
        assumeTrue("requires batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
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
    }

    @After
    public void tearDownStreams() throws IOException {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        streams.tearDown();
    }

    /** Even a direct transport request must fail before forwarding when the stored-stream feature is off. */
    public void testUnknownStreamIsOnlyForwardedWhenStorageIsEnabled() {
        String node = streams.httpNode();
        String other = otherNode(node);
        String unknown = started(node).streamId();
        AtomicInteger received = countForwardsTo(node);
        expectThrows(ResourceNotFoundException.class, () -> cancel(other, "not-a-stream-id!"));
        expectThrows(ResourceNotFoundException.class, () -> cancel(node, unknown));
        assertThat(received.get(), equalTo(0));
        expectThrows(ResourceNotFoundException.class, () -> cancel(other, unknown));
        assertThat(received.get(), equalTo(EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled() ? 1 : 0));
    }

    /** Clients can discover cancellation by checking the route without submitting a cancellation request. */
    public void testCancelRouteRequiresStoredStreams() throws IOException {
        Request request = new Request("GET", "/_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query/stream/an-id/cancel");
        Response response = streams.restClient(streams.httpNode()).performRequest(request);
        Map<String, Object> result = parse(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
        assertThat(result.get("supported"), equalTo(EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()));
    }

    /** Both a local POST and its forwarded retry acknowledge the same result and leave every page available to GET. */
    public void testHttpCancelRetainsCompletedPages() throws Exception {
        assumeTrue("requires stored streams", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        String id = streams.createStream("completed").append(2).append(3).complete().id;
        streams.awaitStored();
        streams.awaitOnEveryCopy();
        long seqNo = metadataSeqNo(id);
        String node = clusterService().state().nodes().get(StreamId.decode(id).taskId().getNodeId()).getName();
        AtomicInteger received = countForwardsTo(node);
        for (String via : List.of(node, otherNode(node))) {
            Response response = postCancel(via, id);
            assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
            assertThat(parse(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8)), equalTo(Map.of("acknowledged", true)));
            assertThat(received.get(), equalTo(via.equals(node) ? 0 : 1));
            assertThat(metadataSeqNo(id), equalTo(seqNo));
            assertThat(streams.getFrom(via, id).values(), equalTo(range(0, 5)));
        }
    }

    /** Forwarded requests cannot change a terminal outcome or make an expired result visible again. */
    public void testMetadataOnlyResponses() throws Exception {
        assumeTrue("requires stored streams", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        String node = streams.httpNode();
        String other = otherNode(node);
        AtomicInteger received = countForwardsTo(node);
        StreamMetadata canceled = started(node).canceled(10, 0, 0);
        StreamMetadata failed = started(node).failed(10, 0, 0, new IOException("failed"));
        for (StreamMetadata finished : List.of(canceled, failed)) {
            long seqNo = store(finished);
            assertAcked(cancel(other, finished.streamId()));
            assertThat(metadataSeqNo(finished.streamId()), equalTo(seqNo));
        }
        assertThat(received.get(), equalTo(2));

        StreamMetadata running = started(node);
        long runningSeqNo = store(running);
        assertConflict(other, running.streamId());
        assertThat(status(expectThrows(ResponseException.class, () -> postCancel(other, running.streamId()))), equalTo(409));
        assertThat(received.get(), equalTo(4));
        assertThat(metadataSeqNo(running.streamId()), equalTo(runningSeqNo));

        StreamMetadata expired = started(node).complete(false, 10, 0, 0).withExpiration(Instant.now().minusSeconds(60));
        long expiredSeqNo = store(expired);
        for (String id : List.of(expired.streamId(), started(node).streamId(), "*", "_all", "a,b", "not%20base64%20!")) {
            assertThat(id, status(expectThrows(ResponseException.class, () -> postCancel(other, id))), equalTo(404));
        }
        assertThat(metadataSeqNo(expired.streamId()), equalTo(expiredSeqNo));
    }

    /** A restart preserves the node id but not the task. Removing the node changes routing, not the stored outcome. */
    public void testRestartedAndDepartedCoordinator() throws Exception {
        assumeTrue("requires stored streams", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        String via = streams.httpNode();
        String node = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        StreamMetadata finished = started(node).complete(false, 10, 0, 0);
        StreamMetadata running = started(node);
        String unknown = started(node).streamId();
        long finishedSeqNo = store(finished);
        long runningSeqNo = store(running);

        internalCluster().restartNode(node);
        ensureStableCluster(internalCluster().size(), TEST_REQUEST_TIMEOUT, true, via);
        AtomicInteger received = countForwardsTo(node);
        assertAcked(cancel(via, finished.streamId()));
        assertConflict(via, running.streamId());
        assertThat(received.get(), equalTo(2));

        assertTrue(internalCluster().stopNode(node));
        ensureStableCluster(internalCluster().size(), TEST_REQUEST_TIMEOUT, true, via);
        assertAcked(cancel(via, finished.streamId()));
        assertConflict(via, running.streamId());
        expectThrows(ResourceNotFoundException.class, () -> cancel(via, unknown));
        assertThat(metadataSeqNo(finished.streamId()), equalTo(finishedSeqNo));
        assertThat(metadataSeqNo(running.streamId()), equalTo(runningSeqNo));
    }

    /** Terminal metadata is visible locally, so a fallback on either error would incorrectly succeed. */
    public void testForwardingFailuresReachTheCaller() throws Exception {
        assumeTrue("requires stored streams", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
        String node = streams.httpNode();
        String other = otherNode(node);
        StreamMetadata finished = started(node).complete(false, 10, 0, 0);
        long seqNo = store(finished);
        TransportService target = internalCluster().getInstance(TransportService.class, node);
        MockTransportService sender = MockTransportService.getInstance(other);
        sender.addSendBehavior(target, (connection, requestId, action, request, options) -> {
            if (action.equals(EsqlStreamCancelAction.NAME)) {
                throw new NodeNotConnectedException(target.getLocalNode(), "Node not connected");
            }
            connection.sendRequest(requestId, action, request, options);
        });
        expectThrows(NodeNotConnectedException.class, () -> cancel(other, finished.streamId()));
        sender.clearOutboundRules(target);

        // Simulate a peer that supports stored streams but does not have the new cancel action.
        MockTransportService receiver = MockTransportService.getInstance(node);
        receiver.addRequestHandlingBehavior(
            EsqlStreamCancelAction.NAME,
            (handler, request, channel, task) -> channel.sendResponse(new ActionNotFoundTransportException(EsqlStreamCancelAction.NAME))
        );
        expectThrows(ActionNotFoundTransportException.class, () -> cancel(other, finished.streamId()));
        receiver.clearInboundRules();
        assertAcked(cancel(other, finished.streamId()));
        assertThat(metadataSeqNo(finished.streamId()), equalTo(seqNo));
    }

    private static String otherNode(String node) {
        return randomValueOtherThan(node, () -> internalCluster().getRandomNodeName());
    }

    private static AtomicInteger countForwardsTo(String node) {
        AtomicInteger received = new AtomicInteger();
        MockTransportService.getInstance(node)
            .addRequestHandlingBehavior(EsqlStreamCancelAction.NAME, (handler, request, channel, task) -> {
                received.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
        return received;
    }

    private static StreamMetadata started(String node) {
        DiscoveryNode coordinator = internalCluster().getInstance(ClusterService.class, node).localNode();
        StreamId id = StreamId.newStreamId(new TaskId(coordinator.getId(), randomNonNegativeLong()));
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

    private long store(StreamMetadata metadata) throws IOException {
        long seqNo = client().index(StreamMetadataDocument.indexRequest(metadata)).actionGet().getSeqNo();
        ensureGreen(INDEX);
        return seqNo;
    }

    /** The sequence number detects any rewrite, including renewal or tombstoning, even if the status did not change. */
    private static long metadataSeqNo(String id) {
        GetResponse response = client().prepareGet(INDEX, id).setRouting(id).get();
        assertTrue("missing metadata for [" + id + "]", response.isExists());
        return response.getSeqNo();
    }

    private AcknowledgedResponse cancel(String via, String id) {
        return client(via).execute(EsqlStreamCancelAction.INSTANCE, new CancelStreamRequest(id)).actionGet();
    }

    private void assertConflict(String via, String id) {
        ElasticsearchStatusException conflict = expectThrows(ElasticsearchStatusException.class, () -> cancel(via, id));
        assertThat(conflict.status(), equalTo(RestStatus.CONFLICT));
    }

    private Response postCancel(String via, String id) throws IOException {
        return streams.restClient(via).performRequest(new Request("POST", "/_query/stream/" + id + "/cancel"));
    }
}
