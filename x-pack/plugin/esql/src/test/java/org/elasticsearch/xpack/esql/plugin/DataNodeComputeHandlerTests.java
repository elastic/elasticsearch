/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.exchange.ExchangeResponse;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.RemoteSink;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransport;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NodeDisconnectedException;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationResult;
import org.elasticsearch.xpack.core.security.authc.CrossClusterAccessSubjectInfo;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptorsIntersection;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeFailure;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeListener;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DataNodeComputeHandlerTests extends ESTestCase {

    /**
     * Documents that leave a data node name a reader the fetch phase finds again: a fetch context the request keeps, or the
     * reader of the query's snapshot. A request with neither would name contexts that close with the request.
     */
    public void testDocumentsLeaveTheirNodeOnlyWithFetchContextsOrASnapshot() {
        Attribute doc = new MetadataAttribute(Source.EMPTY, MetadataAttribute.DOC, DataType.DOC_DATA_TYPE, false);
        ExchangeSourceExec source = new ExchangeSourceExec(Source.EMPTY, List.of(doc), false);
        ExchangeSinkExec plan = new ExchangeSinkExec(Source.EMPTY, source.output(), false, source);
        ShardId shardId = new ShardId("idx", "uuid", 0);
        DataNodeRequest.Shard latest = new DataNodeRequest.Shard(shardId, SplitShardCountSummary.UNSET, null);
        DataNodeRequest.Shard snapshot = new DataNodeRequest.Shard(shardId, SplitShardCountSummary.UNSET, snapshotReader());

        for (List<DataNodeRequest.Shard> shards : List.of(List.<DataNodeRequest.Shard>of(), List.of(latest))) {
            IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> DataNodeComputeHandler.validateFetchContexts(plan, request(plan, null, shards))
            );
            assertThat(
                e.getMessage(),
                equalTo("documents can only leave their node for a fetch, but the request kept no fetch contexts and reads no snapshot")
            );
        }
        DataNodeComputeHandler.validateFetchContexts(plan, request(plan, randomPositiveTimeValue()));
        DataNodeComputeHandler.validateFetchContexts(plan, request(plan, null, List.of(snapshot)));
    }

    /**
     * The documents a shard read from the query's snapshot name the snapshot's reader from the shard's request. The reader
     * context they were read through can be one the copy reopened under another id, and freed after the read.
     */
    public void testDocumentsOfTheSnapshotNameItsReader() {
        ShardId shardId = new ShardId("idx", "uuid", 0);
        ShardSearchContextId reader = snapshotReader();
        SearchShardTarget target = new SearchShardTarget("node-1", shardId, null);

        DocOrigin origin = DataNodeComputeHandler.snapshotOrigin(target, shardRequest(shardId, reader));
        assertThat(origin, equalTo(new DocOrigin(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "node-1", shardId, reader)));

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> DataNodeComputeHandler.snapshotOrigin(target, shardRequest(shardId, null))
        );
        assertThat(e.getMessage(), equalTo("shard [idx][0] doesn't read the query's snapshot"));
    }

    private static ShardSearchContextId snapshotReader() {
        return new ShardSearchContextId(randomAlphaOfLength(8), randomNonNegativeLong(), randomAlphaOfLength(8));
    }

    private static ShardSearchRequest shardRequest(ShardId shardId, @Nullable ShardSearchContextId readerId) {
        return new ShardSearchRequest(
            OriginalIndices.NONE,
            new SearchRequest().allowPartialSearchResults(true),
            shardId,
            -1,
            -1,
            AliasFilter.EMPTY,
            1.0f,
            0L,
            null,
            readerId,
            null,
            SplitShardCountSummary.UNSET,
            true
        );
    }

    /**
     * A node keeps no fetch context longer than its {@code search.max_keep_alive}, also when the coordinator asks for a
     * longer keep-alive.
     */
    public void testTheReaderContextKeepAliveStaysWithinTheMaxKeepAliveOfTheNode() {
        TimeValue maxKeepAlive = TimeValue.timeValueMinutes(between(1, 60));
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.builder().put(SearchService.MAX_KEEPALIVE_SETTING.getKey(), maxKeepAlive).build(),
            Set.of(SearchService.MAX_KEEPALIVE_SETTING)
        );
        ExchangeSinkExec plan = new ExchangeSinkExec(
            Source.EMPTY,
            List.of(),
            false,
            new ExchangeSourceExec(Source.EMPTY, List.of(), false)
        );

        TimeValue shorter = TimeValue.timeValueMillis(between(1, (int) maxKeepAlive.millis()));
        assertThat(DataNodeComputeHandler.readerContextKeepAlive(request(plan, shorter), clusterSettings), equalTo(shorter));
        TimeValue longer = TimeValue.timeValueMillis(maxKeepAlive.millis() + between(1, 3_600_000));
        assertThat(DataNodeComputeHandler.readerContextKeepAlive(request(plan, longer), clusterSettings), equalTo(maxKeepAlive));
    }

    /**
     * A node that returned a page, or that was sent an INTO, may hold results of the query. A node that was sent a read and
     * returned no page does not, and neither does one whose INTO was never sent.
     */
    public void testMayHaveReceivedData() {
        for (boolean writesInto : List.of(true, false)) {
            for (boolean requestSent : List.of(true, false)) {
                assertTrue(DataNodeComputeHandler.mayHaveReceivedData(between(1, 100), writesInto, requestSent));
            }
        }
        assertFalse(DataNodeComputeHandler.mayHaveReceivedData(0, false, false));
        assertFalse(DataNodeComputeHandler.mayHaveReceivedData(0, false, true));
        assertFalse(DataNodeComputeHandler.mayHaveReceivedData(0, true, false));
        assertTrue("an INTO may have written rows without returning a page", DataNodeComputeHandler.mayHaveReceivedData(0, true, true));
    }

    /**
     * The listener of a data node tells the sender what the node may hold as of the time it fails, not as of the time the listener
     * was built: a failure after the request of an INTO was sent must not send the INTO to another copy of the shards, also when
     * the failure says that the node was unreachable, which would otherwise have the shards resolved again.
     */
    public void testNodeRequestListenerTellsTheSenderWhatTheNodeMayHold() {
        assertNodeRequestListenerTellsTheSenderWhatTheNodeMayHold(true);
        assertNodeRequestListenerTellsTheSenderWhatTheNodeMayHold(false);
    }

    private static void assertNodeRequestListenerTellsTheSenderWhatTheNodeMayHold(boolean writesInto) {
        AtomicLong pagesFetched = new AtomicLong();
        AtomicBoolean requestSent = new AtomicBoolean();
        AtomicReference<NodeFailure> computeNodeFailure = new AtomicReference<>();
        AtomicReference<ReportedFailure> reported = new AtomicReference<>();
        ActionListener<DataNodeComputeResponse> listener = DataNodeComputeHandler.nodeRequestListener(
            recordFailure(reported),
            pagesFetched,
            writesInto,
            requestSent,
            computeNodeFailure,
            new AtomicReference<>()
        );
        DiscoveryNode node = DiscoveryNodeUtils.create("data-node");

        // the open failed: nothing was sent, and the failure is classified as the transport delivered it
        Exception openFailure = new NodeDisconnectedException(node, "open_exchange");
        listener.onFailure(openFailure);
        assertThat(reported.get(), equalTo(new ReportedFailure(openFailure, false, NodeFailure.UNREACHABLE)));

        // the data node request was sent and lost: only an INTO may have left something behind
        computeNodeFailure.set(NodeFailure.UNREACHABLE);
        requestSent.set(true);
        Exception computeFailure = new IOException("picked by the compute listener");
        listener.onFailure(computeFailure);
        assertThat(reported.get(), equalTo(new ReportedFailure(computeFailure, writesInto, NodeFailure.UNREACHABLE)));

        // a page arrived
        pagesFetched.incrementAndGet();
        computeNodeFailure.set(NodeFailure.OTHER);
        listener.onFailure(computeFailure);
        assertThat(reported.get(), equalTo(new ReportedFailure(computeFailure, true, NodeFailure.OTHER)));
    }

    /**
     * A data node request counts as sent from before it leaves, so that a failure of it, however early it comes back, finds the
     * node marked: the connection that drops under a sent INTO must not have the INTO sent to another copy of the shards.
     */
    public void testDataNodeRequestIsMarkedSentBeforeItLeaves() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            assertDataNodeRequestIsMarkedSentBeforeItLeaves(threadPool, true);
            assertDataNodeRequestIsMarkedSentBeforeItLeaves(threadPool, false);
        } finally {
            terminate(threadPool);
        }
    }

    private static void assertDataNodeRequestIsMarkedSentBeforeItLeaves(ThreadPool threadPool, boolean writesInto) {
        boolean allowPartialResults = randomBoolean();
        AtomicBoolean requestSent = new AtomicBoolean();
        AtomicReference<Boolean> sentWhenLeaving = new AtomicReference<>();
        AtomicLong sentRequestId = new AtomicLong(-1);
        // Stands for the wire: the request goes nowhere, and the test answers it. This shows the mark at the very moment the
        // request leaves, which a real transport does not expose.
        MockTransport transport = new MockTransport() {
            @Override
            protected void onSendRequest(long requestId, String action, TransportRequest request, DiscoveryNode node) {
                assertThat(action, equalTo(ComputeService.DATA_ACTION_NAME));
                sentWhenLeaving.set(requestSent.get());
                sentRequestId.set(requestId);
            }
        };
        DiscoveryNode dataNode = DiscoveryNodeUtils.create("data-node");
        TransportService transportService = transport.createTransportService(
            Settings.EMPTY,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            address -> DiscoveryNodeUtils.create("coordinator"),
            null,
            Set.of()
        );
        try (transportService) {
            transportService.start();
            transportService.acceptIncomingRequests();

            AtomicReference<NodeFailure> computeNodeFailure = new AtomicReference<>(NodeFailure.OTHER);
            AtomicReference<ReportedFailure> reported = new AtomicReference<>();
            ActionListener<DataNodeComputeResponse> listener = DataNodeComputeHandler.nodeRequestListener(
                recordFailure(reported),
                new AtomicLong(),
                writesInto,
                requestSent,
                computeNodeFailure,
                new AtomicReference<>()
            );
            ExchangeSinkExec plan = new ExchangeSinkExec(
                Source.EMPTY,
                List.of(),
                false,
                new ExchangeSourceExec(Source.EMPTY, List.of(), false)
            );
            DataNodeComputeHandler.sendDataNodeRequest(
                transportService,
                transportService.getConnection(dataNode),
                request(plan, null),
                new Task(randomNonNegativeLong(), "type", "action", "", TaskId.EMPTY_TASK_ID, Map.of()),
                TransportRequestOptions.EMPTY,
                requestSent,
                new ActionListenerResponseHandler<>(
                    DataNodeComputeHandler.classifyingDataRequestFailure(listener, computeNodeFailure, allowPartialResults),
                    in -> {
                        throw new AssertionError("no response is expected here");
                    },
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                )
            );
            assertThat("the request left unmarked", sentWhenLeaving.get(), equalTo(true));

            NodeDisconnectedException disconnected = new NodeDisconnectedException(dataNode, ComputeService.DATA_ACTION_NAME);
            transport.handleError(sentRequestId.get(), disconnected);
            // without partial results the failure has cancelled the query, and is not read as one of the node
            NodeFailure expected = allowPartialResults ? NodeFailure.UNREACHABLE : NodeFailure.OTHER;
            assertThat(reported.get(), equalTo(new ReportedFailure(disconnected, writesInto, expected)));
        }
    }

    /**
     * A page fetch that fails for a reason of the node's own, before any page, next to a data node request that lost its
     * connection: the lost connection does not make the node count as unreachable, whichever of the two completes first and
     * whichever the compute listener picks. The failure of the fetch reaches the sender, to be retried as it allows.
     */
    public void testIndependentFetchFailureOverridesTheLostConnectionOfTheDataRequest() {
        DiscoveryNode node = DiscoveryNodeUtils.create("data-node");
        for (boolean dataRequestFirst : new boolean[] { true, false }) {
            Exception disconnected = new NodeDisconnectedException(node, ComputeService.DATA_ACTION_NAME);

            // a client error, which the compute listener prefers to the lost connection
            EsRejectedExecutionException rejected = new EsRejectedExecutionException("rejected");
            ReportedFailure reported = failDataRequestAndFetch(
                disconnected,
                new RemoteTransportException("fetch", rejected),
                dataRequestFirst
            );
            assertThat(reported, equalTo(new ReportedFailure(rejected, false, NodeFailure.OTHER)));

            // a server error, as the lost connection is: the compute listener picks whichever came first
            IllegalStateException serverError = new IllegalStateException("failed on the data node");
            reported = failDataRequestAndFetch(disconnected, new RemoteTransportException("fetch", serverError), dataRequestFirst);
            assertThat(ExceptionsHelper.unwrapCause(reported.failure()), sameInstance(serverError));
            assertThat(reported.receivedData(), equalTo(false));
            assertThat(reported.nodeFailure(), equalTo(NodeFailure.OTHER));
        }
    }

    /**
     * A page fetch that fails because the same connection was lost, or because the failure of the data node request cancelled it,
     * or that does not fail at all, says nothing of its own: the node counts as unreachable for the lost connection of the data
     * node request.
     */
    public void testFetchFailureThatFollowsFromTheLostConnectionLeavesTheNodeUnreachable() {
        DiscoveryNode node = DiscoveryNodeUtils.create("data-node");
        Exception disconnected = new NodeDisconnectedException(node, ComputeService.DATA_ACTION_NAME);
        List<Exception> fetchOutcomes = Arrays.asList(
            null,
            new NodeDisconnectedException(node, "exchange"),
            new SendRequestTransportException(node, "exchange", new NodeNotConnectedException(node, "not connected")),
            new TaskCancelledException("cancelled"),
            new RemoteTransportException("fetch", new TaskCancelledException("cancelled"))
        );
        for (Exception fetchOutcome : fetchOutcomes) {
            for (boolean dataRequestFirst : new boolean[] { true, false }) {
                ReportedFailure reported = failDataRequestAndFetch(disconnected, fetchOutcome, dataRequestFirst);
                assertThat(String.valueOf(fetchOutcome), reported.nodeFailure(), equalTo(NodeFailure.UNREACHABLE));
                assertThat(String.valueOf(fetchOutcome), reported.failure(), instanceOf(ConnectTransportException.class));
                assertThat(reported.receivedData(), equalTo(false));
            }
        }
    }

    /**
     * Without a lost connection of the data node request there is nothing for a failed fetch to override.
     */
    public void testFetchFailureAloneIsReportedAsItWas() {
        IllegalStateException serverError = new IllegalStateException("failed on the data node");
        Exception remoteFailure = new RemoteTransportException("data", new IOException("failed on the data node"));
        ReportedFailure reported = failDataRequestAndFetch(
            remoteFailure,
            new RemoteTransportException("fetch", serverError),
            randomBoolean()
        );
        assertThat(reported.nodeFailure(), equalTo(NodeFailure.OTHER));
        assertThat(reported.failure(), not(instanceOf(TransportException.class)));
    }

    /**
     * Closing the wrapped remote sink closes the sink itself, and is not taken for a fetch.
     */
    public void testRecordingFetchFailureClosesTheSinkItself() {
        AtomicBoolean closed = new AtomicBoolean();
        AtomicReference<Exception> independentFetchFailure = new AtomicReference<>();
        RemoteSink sink = DataNodeComputeHandler.recordingFetchFailure(new RemoteSink() {
            @Override
            public void fetchPageAsync(boolean allSourcesFinished, ActionListener<ExchangeResponse> listener) {
                throw new AssertionError("no fetch is expected here");
            }

            @Override
            public void close(ActionListener<Void> listener) {
                closed.set(true);
                listener.onFailure(new IllegalStateException("failed to close"));
            }
        }, independentFetchFailure);
        sink.close(ActionListener.noop());
        assertTrue(closed.get());
        assertNull(independentFetchFailure.get());
    }

    /**
     * Drives the two inputs of the compute listener of one data node as the shard path wires them: the data node request, whose
     * failure is classified on the way in, and the page fetch of its exchange, through the recording sink.
     *
     * @param fetchFailure the failure of the fetch as the transport delivers it, or null if the exchange ends normally
     */
    private static ReportedFailure failDataRequestAndFetch(
        Exception dataRequestFailure,
        @Nullable Exception fetchFailure,
        boolean dataRequestFirst
    ) {
        // the exchange was opened, and the data node request was sent
        AtomicReference<NodeFailure> computeNodeFailure = new AtomicReference<>(NodeFailure.OTHER);
        AtomicReference<Exception> independentFetchFailure = new AtomicReference<>();
        AtomicReference<ReportedFailure> reported = new AtomicReference<>();
        ActionListener<DataNodeComputeResponse> listener = DataNodeComputeHandler.nodeRequestListener(
            recordFailure(reported),
            new AtomicLong(),
            false,
            new AtomicBoolean(true),
            computeNodeFailure,
            independentFetchFailure
        );
        RemoteSink remoteSink = DataNodeComputeHandler.recordingFetchFailure((allSourcesFinished, fetchListener) -> {
            if (fetchFailure == null) {
                fetchListener.onResponse(new ExchangeResponse(null, true));
            } else {
                fetchListener.onFailure(fetchFailure);
            }
        }, independentFetchFailure);
        try (var computeListener = new ComputeListener(() -> {}, listener.map(ignored -> {
            throw new AssertionError("no response is expected here");
        }))) {
            ActionListener<DriverCompletionInfo> dataRequest = DataNodeComputeHandler.classifyingDataRequestFailure(
                computeListener.acquireCompute(),
                computeNodeFailure,
                true
            );
            ActionListener<Void> fetch = computeListener.acquireAvoid();
            Runnable failDataRequest = () -> dataRequest.onFailure(dataRequestFailure);
            Runnable completeFetch = () -> remoteSink.fetchPageAsync(false, ActionListener.wrap(response -> {
                response.close();
                fetch.onResponse(null);
            }, fetch::onFailure));
            if (dataRequestFirst) {
                failDataRequest.run();
                completeFetch.run();
            } else {
                completeFetch.run();
                failDataRequest.run();
            }
        }
        assertNotNull("the listener of the node was not failed", reported.get());
        return reported.get();
    }

    /**
     * A node-level reduction that fails finishes the sink of the node, and what it did is part of what its node did, so the peak
     * memory it reached goes to the response of the failed request.
     */
    public void testFailedNodeReduceKeepsItsPeakMemory() {
        AtomicReference<DriverCompletionInfo> usage = new AtomicReference<>();
        AtomicReference<Exception> sinkFailure = new AtomicReference<>();
        PlainActionFuture<DriverCompletionInfo> future = new PlainActionFuture<>();
        Exception failure = new IllegalStateException("the reduction failed");
        try (var computeListener = new ComputeListener(() -> {}, future, usage::set)) {
            var reduction = DataNodeComputeHandler.nodeReduceListener(computeListener.acquireCompute(), listener -> {
                throw new AssertionError("no response is expected here");
            }, sinkFailure::set);
            ComputeService.failWithUsage(reduction, failure, List.of(), 0L, new QueryLoad(), 100L, false);
        }
        assertThat(expectThrows(IllegalStateException.class, future::actionGet), sameInstance(failure));
        assertThat(sinkFailure.get(), sameInstance(failure));
        assertThat(usage.get().peakMemoryBytes(), equalTo(100L));
    }

    public void testIsIndependentFetchFailure() {
        DiscoveryNode node = DiscoveryNodeUtils.create("data-node");
        assertTrue(DataNodeComputeHandler.isIndependentFetchFailure(new RemoteTransportException("fetch", new IOException("io"))));
        assertTrue(
            "a connection of the data node to another node",
            DataNodeComputeHandler.isIndependentFetchFailure(
                new RemoteTransportException("fetch", new NodeDisconnectedException(node, "lookup"))
            )
        );
        assertTrue(
            "raised on this node, as a circuit breaker does",
            DataNodeComputeHandler.isIndependentFetchFailure(new IOException("io"))
        );
        assertFalse(DataNodeComputeHandler.isIndependentFetchFailure(new NodeDisconnectedException(node, "exchange")));
        assertFalse(
            DataNodeComputeHandler.isIndependentFetchFailure(
                new SendRequestTransportException(node, "exchange", new NodeNotConnectedException(node, "not connected"))
            )
        );
        assertFalse(DataNodeComputeHandler.isIndependentFetchFailure(new TaskCancelledException("cancelled")));
        assertFalse(
            DataNodeComputeHandler.isIndependentFetchFailure(new RemoteTransportException("fetch", new TaskCancelledException("cancelled")))
        );
    }

    private record ReportedFailure(Exception failure, boolean receivedData, NodeFailure nodeFailure) {}

    private static NodeListener recordFailure(AtomicReference<ReportedFailure> reported) {
        return new NodeListener() {
            @Override
            public void onResponse(DataNodeComputeResponse response) {
                throw new AssertionError("no response is expected here");
            }

            @Override
            public void onFailure(Exception e, boolean receivedData, NodeFailure nodeFailure) {
                reported.set(new ReportedFailure(e, receivedData, nodeFailure));
            }

            @Override
            public void onSkip() {
                throw new AssertionError("no skip is expected here");
            }
        };
    }

    private static DataNodeRequest request(ExchangeSinkExec plan, @Nullable TimeValue readerContextKeepAlive) {
        return request(plan, readerContextKeepAlive, List.of());
    }

    private static DataNodeRequest request(
        ExchangeSinkExec plan,
        @Nullable TimeValue readerContextKeepAlive,
        List<DataNodeRequest.Shard> shards
    ) {
        return new DataNodeRequest(
            "session",
            TaskId.EMPTY_TASK_ID,
            EsqlTestUtils.TEST_CFG,
            "",
            shards,
            Map.of(),
            plan,
            new String[0],
            IndicesOptions.STRICT_EXPAND_OPEN,
            true,
            true,
            false,
            List.of(),
            0L,
            readerContextKeepAlive,
            null
        );
    }

    /**
     * A request on the remote-cluster server port came in through it whatever its authentication: a linked serverless
     * project calls in there as a user. On any other port, which includes the local channel a coordinator uses to send to
     * itself, only a cross-cluster-access authentication, which only that port creates, says it did.
     */
    public void testViaRemoteClusterPort() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        String remotePort = RemoteClusterPortSettings.REMOTE_CLUSTER_PROFILE;
        for (String local : List.of(TransportSettings.DEFAULT_PROFILE, TransportService.DIRECT_RESPONSE_PROFILE)) {
            assertThat("no authentication, security off", DataNodeComputeHandler.viaRemoteClusterPort(local, threadContext), is(false));
        }
        assertThat(DataNodeComputeHandler.viaRemoteClusterPort(remotePort, threadContext), is(true));

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            Authentication.newRealmAuthentication(new User("alice", "reader"), new Authentication.RealmRef("file", "file", "node"))
                .writeToContext(threadContext);
            assertThat(DataNodeComputeHandler.viaRemoteClusterPort(TransportSettings.DEFAULT_PROFILE, threadContext), is(false));
            assertThat(DataNodeComputeHandler.viaRemoteClusterPort(remotePort, threadContext), is(true));
        }

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            crossClusterAccessAuthentication().writeToContext(threadContext);
            assertThat(DataNodeComputeHandler.viaRemoteClusterPort(TransportSettings.DEFAULT_PROFILE, threadContext), is(true));
            assertThat(DataNodeComputeHandler.viaRemoteClusterPort(remotePort, threadContext), is(true));
        }
    }

    /** What a fulfilling cluster sees for a request a querying cluster sent with a cross-cluster API key. */
    private static Authentication crossClusterAccessAuthentication() throws Exception {
        Map<String, Object> apiKeyMetadata = Map.of(
            AuthenticationField.API_KEY_ID_KEY,
            "key-id",
            AuthenticationField.API_KEY_NAME_KEY,
            "key-name",
            AuthenticationField.API_KEY_TYPE_KEY,
            "cross_cluster",
            AuthenticationField.API_KEY_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}"),
            AuthenticationField.API_KEY_LIMITED_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}")
        );
        Authentication apiKey = Authentication.newApiKeyAuthentication(
            AuthenticationResult.success(new User("api-key-user"), apiKeyMetadata),
            "node"
        );
        Authentication querying = Authentication.newRealmAuthentication(
            new User("alice", "reader"),
            new Authentication.RealmRef("file", "file", "querying-node")
        );
        return apiKey.toCrossClusterAccess(new CrossClusterAccessSubjectInfo(querying, RoleDescriptorsIntersection.EMPTY));
    }

    public void testSubscribeAdmitListenerRestoresContextAcrossQueuedGrant() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
        CancellableTask task = new CancellableTask(1L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        AtomicInteger executorSubmissions = new AtomicInteger();
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        CountDownLatch queued = new CountDownLatch(1);
        Executor executor = command -> {
            executorSubmissions.incrementAndGet();
            submitted.set(command);
            queued.countDown();
        };

        var admitResult = new SubscribableListener<QueryScheduler.QueryPart>();
        AtomicReference<String> observedHeader = new AtomicReference<>();
        AtomicReference<String> workerHeaderAfter = new AtomicReference<>();
        AtomicReference<QueryScheduler.QueryPart> admitted = new AtomicReference<>();
        AtomicReference<Exception> failed = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);

        try (QueryScheduler.QueryPart part = scheduler.part(new TaskId("n", 1), 1)) {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("X-Test-Query", "q2");
                DataNodeComputeHandler.subscribeAdmitListener(admitResult, executor, threadContext, task, ActionListener.wrap(p -> {
                    observedHeader.set(threadContext.getHeader("X-Test-Query"));
                    admitted.set(p);
                    done.countDown();
                }, e -> {
                    failed.set(e);
                    done.countDown();
                }), e -> {
                    failed.set(e);
                    done.countDown();
                });
            }

            // Complete from another thread carrying a different query's ThreadContext.
            Thread releaser = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader("X-Test-Query", "q1");
                    admitResult.onResponse(part);
                }
            }, "test-admit-releaser");
            releaser.start();
            releaser.join(TimeUnit.SECONDS.toMillis(10));
            assertTrue(queued.await(10, TimeUnit.SECONDS));
            assertThat(executorSubmissions.get(), equalTo(1));

            // Run the captured runnable on a separate plain worker carrying its own context after the releaser exits.
            Thread worker = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader("X-Test-Query", "worker");
                    submitted.get().run();
                    workerHeaderAfter.set(threadContext.getHeader("X-Test-Query"));
                }
            }, "test-admit-worker");
            worker.start();
            worker.join(TimeUnit.SECONDS.toMillis(10));
            assertTrue(done.await(10, TimeUnit.SECONDS));

            assertThat(failed.get(), equalTo(null));
            assertThat(observedHeader.get(), equalTo("q2"));
            assertThat(workerHeaderAfter.get(), equalTo("worker"));
            assertThat(admitted.get(), sameInstance(part));
        }
    }

    public void testSubscribeAdmitListenerRunsInlineGrantWithoutExecutorHop() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
        QueryScheduler.QueryPart part = scheduler.part(new TaskId("n", 1), 1);
        CancellableTask task = new CancellableTask(1L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        Executor neverRun = command -> fail("inline grant must not fork onto executor");

        var admitResult = SubscribableListener.newSucceeded(part);
        AtomicReference<QueryScheduler.QueryPart> admitted = new AtomicReference<>();
        AtomicReference<Exception> failed = new AtomicReference<>();

        DataNodeComputeHandler.subscribeAdmitListener(
            admitResult,
            neverRun,
            threadContext,
            task,
            ActionListener.wrap(admitted::set, failed::set),
            failed::set
        );

        assertThat(failed.get(), equalTo(null));
        assertThat(admitted.get(), sameInstance(part));
        part.close();
    }

    public void testSubscribeAdmitListenerClosesPartOnCancelOrRejection() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
        TaskId queryId = new TaskId("n", 1);

        // Cancelled task closes the part and fails without invoking onAdmitted.
        QueryScheduler.QueryPart cancelledPart = scheduler.part(queryId, 1);
        CancellableTask cancelledTask = new CancellableTask(1L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        TaskCancelHelper.cancel(cancelledTask, "stop");
        var cancelResult = new SubscribableListener<QueryScheduler.QueryPart>();
        AtomicBoolean calledAfterCancel = new AtomicBoolean();
        AtomicReference<Exception> cancelFailure = new AtomicReference<>();
        DataNodeComputeHandler.subscribeAdmitListener(
            cancelResult,
            Runnable::run,
            threadContext,
            cancelledTask,
            ActionListener.wrap(p -> calledAfterCancel.set(true), cancelFailure::set),
            cancelFailure::set
        );
        cancelResult.onResponse(cancelledPart);
        assertFalse(calledAfterCancel.get());
        assertThat(cancelFailure.get(), instanceOf(TaskCancelledException.class));
        assertThat(scheduler.queries(), equalTo(0));

        // Executor rejection closes the part and forwards the rejection.
        QueryScheduler.QueryPart rejectedPart = scheduler.part(queryId, 2);
        CancellableTask activeTask = new CancellableTask(2L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        var rejectResult = new SubscribableListener<QueryScheduler.QueryPart>();
        AtomicBoolean calledAfterReject = new AtomicBoolean();
        AtomicReference<Exception> rejectFailure = new AtomicReference<>();
        Executor rejectingExecutor = command -> { throw new EsRejectedExecutionException("pool full"); };
        DataNodeComputeHandler.subscribeAdmitListener(
            rejectResult,
            rejectingExecutor,
            threadContext,
            activeTask,
            ActionListener.wrap(p -> calledAfterReject.set(true), rejectFailure::set),
            rejectFailure::set
        );
        rejectResult.onResponse(rejectedPart);
        assertFalse(calledAfterReject.get());
        assertThat(rejectFailure.get(), instanceOf(EsRejectedExecutionException.class));
        assertThat(scheduler.queries(), equalTo(0));
    }

    public void testSubscribeAdmitListenerClosesAlreadyCompletedPartWhenCancelled() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
        QueryScheduler.QueryPart part = scheduler.part(new TaskId("n", 1), 1);
        CancellableTask cancelledTask = new CancellableTask(1L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        TaskCancelHelper.cancel(cancelledTask, "stop");

        var admitResult = SubscribableListener.newSucceeded(part);
        AtomicBoolean calledOnAdmitted = new AtomicBoolean();
        AtomicReference<Exception> failed = new AtomicReference<>();

        DataNodeComputeHandler.subscribeAdmitListener(
            admitResult,
            command -> fail("already-completed result must not submit to executor"),
            threadContext,
            cancelledTask,
            ActionListener.wrap(p -> calledOnAdmitted.set(true), failed::set),
            failed::set
        );

        assertFalse("planning/compute must never be entered for a cancelled task", calledOnAdmitted.get());
        assertThat(failed.get(), instanceOf(TaskCancelledException.class));
        assertThat("already-granted part must be closed when task is cancelled", scheduler.queries(), equalTo(0));
    }

    public void testSubscribeAdmitWithSinkFinishAbortsParkedWaiterOnGracefulClose() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(
            System::nanoTime,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            (command, delay) -> new Scheduler.Cancellable() {
                @Override
                public boolean cancel() {
                    return false;
                }

                @Override
                public boolean isCancelled() {
                    return false;
                }
            }
        );
        long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        scheduler.setMaxQueryMemoryPercent(10_000.0d * 100.0d / heapMax);

        var holdFuture = new PlainActionFuture<QueryScheduler.QueryPart>();
        scheduler.admitAsync(
            new TaskId("n", 1),
            new CancellableTask(1L, "transport", "test", "hold", TaskId.EMPTY_TASK_ID, Map.of()),
            10_000,
            TimeValue.timeValueSeconds(30),
            holdFuture
        );
        try (var holder = holdFuture.get()) {
            CancellableTask parkedTask = new CancellableTask(2L, "transport", "test", "parked", TaskId.EMPTY_TASK_ID, Map.of());
            ExchangeSinkHandler externalSink = new ExchangeSinkHandler(4, System::currentTimeMillis);
            var admitResult = new SubscribableListener<QueryScheduler.QueryPart>();
            Scheduler.Cancellable admitHandle = scheduler.admitAsync(
                new TaskId("n", 2),
                parkedTask,
                10_000,
                TimeValue.timeValueSeconds(30),
                admitResult
            );
            assertThat(scheduler.waitingCount(), equalTo(1));

            AtomicBoolean admitted = new AtomicBoolean();
            AtomicBoolean gracefulFinished = new AtomicBoolean();
            AtomicReference<Exception> failed = new AtomicReference<>();
            DataNodeComputeHandler.subscribeAdmitWithSinkFinish(
                externalSink,
                admitHandle,
                admitResult,
                Runnable::run,
                threadContext,
                parkedTask,
                ActionListener.wrap(p -> admitted.set(true), failed::set),
                () -> gracefulFinished.set(true),
                failed::set
            );

            // Graceful STOP finishes the exchange buffer without cancelling parkedTask.
            externalSink.fetchPageAsync(true, ActionListener.noop());

            assertTrue("graceful sink finish must complete the data-node request cleanly", gracefulFinished.get());
            assertFalse(admitted.get());
            assertNull(failed.get());
            assertFalse(parkedTask.isCancelled());
            assertThat(scheduler.waitingCount(), equalTo(0));
        }
    }

    public void testSubscribeAdmitWithSinkFinishClosesGrantedPartWhenSinkAlreadyFinished() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
        QueryScheduler.QueryPart part = scheduler.part(new TaskId("n", 1), 1);
        CancellableTask task = new CancellableTask(1L, "transport", "test", "desc", TaskId.EMPTY_TASK_ID, Map.of());
        ExchangeSinkHandler externalSink = new ExchangeSinkHandler(4, System::currentTimeMillis);
        externalSink.fetchPageAsync(true, ActionListener.noop());

        var admitResult = SubscribableListener.newSucceeded(part);
        AtomicBoolean admitted = new AtomicBoolean();
        AtomicBoolean gracefulFinished = new AtomicBoolean();
        AtomicReference<Exception> failed = new AtomicReference<>();

        DataNodeComputeHandler.subscribeAdmitWithSinkFinish(externalSink, new Scheduler.Cancellable() {
            @Override
            public boolean cancel() {
                return false;
            }

            @Override
            public boolean isCancelled() {
                return true;
            }
        },
            admitResult,
            command -> fail("already-completed result must not submit to executor"),
            threadContext,
            task,
            ActionListener.wrap(p -> admitted.set(true), failed::set),
            () -> gracefulFinished.set(true),
            failed::set
        );

        assertTrue(gracefulFinished.get());
        assertFalse(admitted.get());
        assertNull(failed.get());
        assertThat("already-granted part must be closed when sink finished gracefully", scheduler.queries(), equalTo(0));
    }

    public void testSubscribeAdmitWithSinkFinishTakesGracefulPathWhenTimeoutRacesBlockedCallback() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        AtomicReference<Runnable> scheduledTimeout = new AtomicReference<>();
        QueryScheduler scheduler = new QueryScheduler(
            System::nanoTime,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            (command, delay) -> {
                scheduledTimeout.set(command);
                return new Scheduler.Cancellable() {
                    @Override
                    public boolean cancel() {
                        return true;
                    }

                    @Override
                    public boolean isCancelled() {
                        return false;
                    }
                };
            }
        );
        long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        scheduler.setMaxQueryMemoryPercent(10_000.0d * 100.0d / heapMax);

        var holdFuture = new PlainActionFuture<QueryScheduler.QueryPart>();
        scheduler.admitAsync(
            new TaskId("n", 1),
            new CancellableTask(1L, "transport", "test", "hold", TaskId.EMPTY_TASK_ID, Map.of()),
            10_000,
            TimeValue.timeValueSeconds(30),
            holdFuture
        );
        try (var holder = holdFuture.get()) {
            CancellableTask parkedTask = new CancellableTask(2L, "transport", "test", "parked", TaskId.EMPTY_TASK_ID, Map.of());
            ExchangeSinkHandler externalSink = new ExchangeSinkHandler(4, System::currentTimeMillis);
            CountDownLatch callbackBlocked = new CountDownLatch(1);
            CountDownLatch releaseCallback = new CountDownLatch(1);
            // First subscriber blocks after completion publishes, delaying subscribeAdmitWithSinkFinish's callback.
            externalSink.addCompletionListener(ActionListener.wrap(ignored -> {
                callbackBlocked.countDown();
                try {
                    assertTrue(releaseCallback.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }, e -> fail("unexpected failure: " + e)));

            var admitResult = new SubscribableListener<QueryScheduler.QueryPart>();
            Scheduler.Cancellable admitHandle = scheduler.admitAsync(
                new TaskId("n", 2),
                parkedTask,
                10_000,
                TimeValue.timeValueSeconds(30),
                admitResult
            );
            AtomicBoolean admitted = new AtomicBoolean();
            AtomicBoolean gracefulFinished = new AtomicBoolean();
            AtomicReference<Exception> failed = new AtomicReference<>();
            DataNodeComputeHandler.subscribeAdmitWithSinkFinish(
                externalSink,
                admitHandle,
                admitResult,
                Runnable::run,
                threadContext,
                parkedTask,
                ActionListener.wrap(p -> admitted.set(true), failed::set),
                () -> gracefulFinished.set(true),
                failed::set
            );

            Thread stopper = new Thread(() -> externalSink.fetchPageAsync(true, ActionListener.noop()), "test-stop-sink");
            stopper.start();
            assertTrue(callbackBlocked.await(10, TimeUnit.SECONDS));

            // Fire timeout before subscribeAdmitWithSinkFinish's completion callback has run.
            scheduledTimeout.get().run();

            assertTrue("timeout after published graceful sink finish must complete gracefully", gracefulFinished.get());
            assertFalse(admitted.get());
            assertNull(failed.get());

            releaseCallback.countDown();
            stopper.join(10_000);
            assertFalse(stopper.isAlive());
        }
    }

    public void testSubscribeAdmitWithSinkFinishTakesGracefulPathWhenGrantRacesBlockedCallback() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        QueryScheduler scheduler = new QueryScheduler(
            System::nanoTime,
            new NoopCircuitBreaker(CircuitBreaker.REQUEST),
            (command, delay) -> new Scheduler.Cancellable() {
                @Override
                public boolean cancel() {
                    return false;
                }

                @Override
                public boolean isCancelled() {
                    return false;
                }
            }
        );
        long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        scheduler.setMaxQueryMemoryPercent(10_000.0d * 100.0d / heapMax);

        var holdFuture = new PlainActionFuture<QueryScheduler.QueryPart>();
        scheduler.admitAsync(
            new TaskId("n", 1),
            new CancellableTask(1L, "transport", "test", "hold", TaskId.EMPTY_TASK_ID, Map.of()),
            10_000,
            TimeValue.timeValueSeconds(30),
            holdFuture
        );
        var holder = holdFuture.get();

        CancellableTask parkedTask = new CancellableTask(2L, "transport", "test", "parked", TaskId.EMPTY_TASK_ID, Map.of());
        ExchangeSinkHandler externalSink = new ExchangeSinkHandler(4, System::currentTimeMillis);
        CountDownLatch callbackBlocked = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        externalSink.addCompletionListener(ActionListener.wrap(ignored -> {
            callbackBlocked.countDown();
            try {
                assertTrue(releaseCallback.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }, e -> fail("unexpected failure: " + e)));

        var admitResult = new SubscribableListener<QueryScheduler.QueryPart>();
        Scheduler.Cancellable admitHandle = scheduler.admitAsync(
            new TaskId("n", 2),
            parkedTask,
            10_000,
            TimeValue.timeValueSeconds(30),
            admitResult
        );
        AtomicBoolean admitted = new AtomicBoolean();
        AtomicBoolean gracefulFinished = new AtomicBoolean();
        AtomicReference<Exception> failed = new AtomicReference<>();
        DataNodeComputeHandler.subscribeAdmitWithSinkFinish(
            externalSink,
            admitHandle,
            admitResult,
            Runnable::run,
            threadContext,
            parkedTask,
            ActionListener.wrap(p -> admitted.set(true), failed::set),
            () -> gracefulFinished.set(true),
            failed::set
        );

        Thread stopper = new Thread(() -> externalSink.fetchPageAsync(true, ActionListener.noop()), "test-stop-sink");
        stopper.start();
        assertTrue(callbackBlocked.await(10, TimeUnit.SECONDS));

        // Grant capacity before subscribeAdmitWithSinkFinish's completion callback has run.
        holder.close();

        assertTrue("grant after published graceful sink finish must complete gracefully without starting compute", gracefulFinished.get());
        assertFalse(admitted.get());
        assertNull(failed.get());
        assertThat("granted part must be closed when sink already finished gracefully", scheduler.queries(), equalTo(0));

        releaseCallback.countDown();
        stopper.join(10_000);
        assertFalse(stopper.isAlive());
    }
}
