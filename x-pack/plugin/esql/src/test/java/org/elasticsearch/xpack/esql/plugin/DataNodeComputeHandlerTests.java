/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.operator.ComputeExecutor;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.exchange.ExchangeResponse;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.operator.exchange.RemoteSink;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransport;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractSimpleTransportTestCase;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NodeDisconnectedException;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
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
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeFailure;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeListener;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.elasticsearch.xpack.esql.spill.SpillScopes;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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

    /** Empty external splits are accepted only when a paged listing or {@link DynamicSplitSourceRef} is attached. */
    public void testEmptyExternalSplitsAcceptedWithDynamicSplitSourceRefOnly() {
        ExternalSourceExec source = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data/*.parquet",
            "parquet",
            List.of(),
            Map.of(),
            Map.of(),
            null
        );
        ExchangeSinkExec plan = new ExchangeSinkExec(Source.EMPTY, List.of(), false, source);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        DataNodeRequest plainEmpty = request(plan, null);
        assertFalse(DataNodeComputeHandler.isPagedEmptyExternal(plainEmpty));
        assertThat(
            DataNodeComputeHandler.externalRequestRefusal(plainEmpty, TransportSettings.DEFAULT_PROFILE, threadContext),
            instanceOf(ElasticsearchStatusException.class)
        );

        DataNodeRequest dynamicEmpty = new DataNodeRequest(
            "session",
            TaskId.EMPTY_TASK_ID,
            EsqlTestUtils.TEST_CFG,
            "",
            List.of(),
            Map.of(),
            plan,
            new String[0],
            IndicesOptions.STRICT_EXPAND_OPEN,
            true,
            true,
            false,
            List.of(),
            0L,
            null,
            new DynamicSplitSourceRef("session", "coord-0", 2)
        );
        assertTrue(DataNodeComputeHandler.isPagedEmptyExternal(dynamicEmpty));
        assertNull(DataNodeComputeHandler.externalRequestRefusal(dynamicEmpty, TransportSettings.DEFAULT_PROFILE, threadContext));
    }

    /**
     * Cancelling the parent query task while {@code openExchange} is parked releases the retained
     * first-page reservation immediately without waiting for the open RPC callback.
     */
    public void testStartExternalComputeReleasesReservationOnParkedOpenCancellation() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord", threadPool);
        MockTransportService worker = startExternalTransport("worker", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);
            worker.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> ch.sendResponse(new TaskCancelledException("cancelled"))
            );
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );

            CountDownLatch openSeen = new CountDownLatch(1);
            AtomicReference<Runnable> releaseOpen = new AtomicReference<>();
            worker.addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                releaseOpen.set(() -> threadPool.executor(ThreadPool.Names.SEARCH).execute(() -> {
                    try {
                        handler.messageReceived(request, channel, task);
                    } catch (Exception e) {
                        channel.sendResponse(e);
                    }
                }));
                openSeen.countDown();
            });

            CancellableTask parentTask = registerParentTask(coordinator);
            ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
            var localExchangeSource = exchangeSource.createExchangeSource();
            parentTask.addListener(localExchangeSource::finish);
            AtomicInteger reservationCloses = new AtomicInteger();
            AtomicReference<Exception> computeFailure = new AtomicReference<>();
            CountDownLatch computeDone = new CountDownLatch(1);
            try {
                try (var computeListener = new ComputeListener(() -> {}, ActionListener.wrap(ignored -> computeDone.countDown(), e -> {
                    computeFailure.set(e);
                    computeDone.countDown();
                }), ignored -> {})) {
                    computeService.dataNodeComputeHandler()
                        .startExternalComputeOnDataNodes(
                            "sess-cancel",
                            parentTask,
                            EsqlFlags.DEFAULTS,
                            EsqlTestUtils.TEST_CFG,
                            externalSinkPlan(),
                            new ExternalDistributionPlan(Map.of(worker.getLocalNode().getId(), List.of(testExternalSplit())), true),
                            TransportVersion.current(),
                            exchangeSource,
                            () -> {},
                            computeListener,
                            new DynamicSplitSourceRef("sess-cancel", coordinator.getLocalNode().getId(), 1),
                            reservationCloses::incrementAndGet
                        );
                }
                assertTrue("openExchange must arrive on worker", openSeen.await(10, TimeUnit.SECONDS));
                assertEquals("reservation must stay held while openExchange is parked", 0, reservationCloses.get());

                PlainActionFuture<Void> cancelDone = new PlainActionFuture<>();
                coordinator.getTaskManager().cancelTaskAndDescendants(parentTask, "test cancel", false, cancelDone);
                cancelDone.actionGet(10, TimeUnit.SECONDS);
                assertEquals("task cancellation must release reservation before parked open responds", 1, reservationCloses.get());
            } finally {
                localExchangeSource.finish();
                Runnable open = releaseOpen.getAndSet(null);
                if (open != null) {
                    open.run();
                }
                coordinator.getTaskManager().unregister(parentTask);
            }
            assertTrue("dispatch compute listener must settle once open completes", computeDone.await(10, TimeUnit.SECONDS));
            assertThat(computeFailure.get(), notNullValue());
            assertEquals("reservation must release exactly once", 1, reservationCloses.get());
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
            terminate(threadPool);
        }
    }

    /**
     * An asynchronous {@link Error} thrown on the pre-send {@code onOpened} callback thread releases
     * the retained first-page reservation before the {@link Error} propagates.
     */
    public void testStartExternalComputeReleasesReservationOnAsyncPreSendError() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord", threadPool);
        MockTransportService worker = startExternalTransport("worker", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);

            // Mock ExecutorService only to intercept execute() and capture async Error before TestThreadPool's uncaught handler trips.
            ExecutorService delegateSearch = threadPool.executor(ThreadPool.Names.SEARCH);
            AtomicReference<Throwable> asyncError = new AtomicReference<>();
            CountDownLatch asyncErrorSeen = new CountDownLatch(1);
            ExecutorService capturingSearchExecutor = mock(ExecutorService.class);
            doAnswer(inv -> {
                Runnable command = inv.getArgument(0);
                delegateSearch.execute(() -> {
                    try {
                        command.run();
                    } catch (Throwable t) {
                        asyncError.set(t);
                        asyncErrorSeen.countDown();
                    }
                });
                return null;
            }).when(capturingSearchExecutor).execute(any(Runnable.class));
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                capturingSearchExecutor,
                blockFactory
            );

            coordinator.addSendBehavior(worker, (connection, requestId, action, request, options) -> {
                if (action.equals(ComputeService.DATA_ACTION_NAME)) {
                    throw new AssertionError("simulated async pre-send error");
                }
                connection.sendRequest(requestId, action, request, options);
            });

            CancellableTask parentTask = registerParentTask(coordinator);
            ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, delegateSearch);
            AtomicInteger reservationCloses = new AtomicInteger();
            CountDownLatch computeDone = new CountDownLatch(1);
            try {
                try (
                    var computeListener = new ComputeListener(
                        () -> {},
                        ActionListener.wrap(ignored -> computeDone.countDown(), e -> computeDone.countDown()),
                        ignored -> {}
                    )
                ) {
                    computeService.dataNodeComputeHandler()
                        .startExternalComputeOnDataNodes(
                            "sess-err",
                            parentTask,
                            EsqlFlags.DEFAULTS,
                            EsqlTestUtils.TEST_CFG,
                            externalSinkPlan(),
                            new ExternalDistributionPlan(Map.of(worker.getLocalNode().getId(), List.of(testExternalSplit())), true),
                            TransportVersion.current(),
                            exchangeSource,
                            () -> {},
                            computeListener,
                            new DynamicSplitSourceRef("sess-err", coordinator.getLocalNode().getId(), 1),
                            reservationCloses::incrementAndGet
                        );
                }
                assertTrue("async pre-send Error must propagate out of onOpened", asyncErrorSeen.await(10, TimeUnit.SECONDS));
                assertThat(asyncError.get(), instanceOf(AssertionError.class));
                assertEquals("async pre-send Error must release reservation before rethrowing", 1, reservationCloses.get());
                assertTrue("dispatch compute listener must settle after async pre-send Error", computeDone.await(10, TimeUnit.SECONDS));
            } finally {
                coordinator.getTaskManager().unregister(parentTask);
            }
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
            terminate(threadPool);
        }
    }

    /**
     * When {@link ExchangeService#newRemoteSink} throws after {@link QueryScheduler} registers the
     * remote sink part in {@code ExternalSplitWalk.onOpened}, both the registered query part and the
     * retained first-page reservation must be cleaned up before failing the walk.
     */
    public void testStartExternalComputeClosesSinkPartWhenNewRemoteSinkThrows() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord", threadPool);
        MockTransportService worker = startExternalTransport("worker", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);
            CountDownLatch finishUnusedSinkSeen = new CountDownLatch(1);
            worker.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                finishUnusedSinkSeen.countDown();
                handler.messageReceived(request, channel, task);
            });
            QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory,
                scheduler,
                true
            );

            CancellableTask parentTask = registerParentTask(coordinator);
            ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
            var localExchangeSource = exchangeSource.createExchangeSource();
            parentTask.addListener(localExchangeSource::finish);
            AtomicInteger reservationCloses = new AtomicInteger();
            AtomicReference<Exception> computeFailure = new AtomicReference<>();
            CountDownLatch computeDone = new CountDownLatch(1);
            try {
                try (var computeListener = new ComputeListener(() -> {}, ActionListener.wrap(ignored -> computeDone.countDown(), e -> {
                    computeFailure.set(e);
                    computeDone.countDown();
                }), ignored -> {})) {
                    computeService.dataNodeComputeHandler()
                        .startExternalComputeOnDataNodes(
                            "sess-sink-part-err",
                            parentTask,
                            EsqlFlags.DEFAULTS,
                            EsqlTestUtils.TEST_CFG,
                            externalSinkPlan(),
                            new ExternalDistributionPlan(Map.of(worker.getLocalNode().getId(), List.of(testExternalSplit())), true),
                            TransportVersion.current(),
                            exchangeSource,
                            () -> {},
                            computeListener,
                            new DynamicSplitSourceRef("sess-sink-part-err", coordinator.getLocalNode().getId(), 1),
                            reservationCloses::incrementAndGet
                        );
                }
                assertTrue("dispatch compute listener must settle after newRemoteSink throws", computeDone.await(10, TimeUnit.SECONDS));
                assertThat(computeFailure.get(), notNullValue());
                assertThat(computeFailure.get().getMessage(), containsString("simulated newRemoteSink failure"));
                assertEquals("registered sink query part must be closed on error", 0, scheduler.queries());
                assertTrue("unused remote sink must be finished on error", finishUnusedSinkSeen.await(10, TimeUnit.SECONDS));
                assertEquals("retained first-page reservation must be released on error", 1, reservationCloses.get());
            } finally {
                localExchangeSource.finish();
                coordinator.getTaskManager().unregister(parentTask);
            }
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
            terminate(threadPool);
        }
    }

    /**
     * On dynamic walks, coordinator seed splits and worker route references must be cleared before
     * {@code initialSplitsHold} is closed (on both the normal post-send path and the pre-send error
     * path), while static walks preserve them for hops. Also verifies {@code allowPartialResults}
     * group task descriptions work without capturing the seed.
     */
    public void testDynamicWalkDropsSeedSplitsAndRouteBeforeReleasingHold() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord", threadPool);
        MockTransportService worker = startExternalTransport("worker", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);
            worker.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()))
            );
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );
            DataNodeComputeHandler handler = computeService.dataNodeComputeHandler();

            // 1. Dynamic walk, normal send path: splits and route.initial cleared before hold.close() runs.
            verifyWalkHoldReleaseOrder(
                coordinator,
                worker,
                handler,
                threadPool,
                new DynamicSplitSourceRef("sess-dyn-ok", coordinator.getLocalNode().getId(), 1),
                true
            );

            // 2. Static walk (dynamicSplitSourceRef == null): splits and route.initial remain intact for hops.
            verifyWalkHoldReleaseOrder(coordinator, worker, handler, threadPool, null, false);

            // 3. Dynamic walk, pre-send error path (newRemoteSink throws): cleared before hold.close() runs.
            verifyDynamicWalkPreSendErrorHoldReleaseOrder(threadPool);

            // 4. allowPartialResults=true groupTask description reports split count cleanly via startExternalComputeOnDataNodes.
            verifyAllowPartialResultsGroupTaskDescription(threadPool);
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
            terminate(threadPool);
        }
    }

    /**
     * When a dynamic dispatch includes an empty-seed sibling whose exchange open is delayed, the
     * nonempty sibling sending its splits and refunding {@code initialSplitsHold} must leave no
     * coordinator reference to page-1 splits on the delayed empty-seed sibling's route or open
     * callback.
     */
    public void testDelayedEmptySeedSiblingDoesNotRetainPageOneSplitsAfterHoldRefund() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord-sib", threadPool);
        MockTransportService workerNonEmpty = startExternalTransport("worker-nonempty", threadPool);
        MockTransportService workerEmpty = startExternalTransport("worker-empty", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, workerNonEmpty.getLocalNode());
        AbstractSimpleTransportTestCase.connectToNode(coordinator, workerEmpty.getLocalNode());
        ClusterService clusterService = createExternalClusterService(
            threadPool,
            coordinator.getLocalNode(),
            workerNonEmpty.getLocalNode(),
            workerEmpty.getLocalNode()
        );
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService nonEmptyExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService emptyExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            nonEmptyExchange.registerTransportHandler(workerNonEmpty);
            emptyExchange.registerTransportHandler(workerEmpty);
            workerNonEmpty.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()))
            );
            workerEmpty.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()))
            );
            CountDownLatch emptyOpenSeen = new CountDownLatch(1);
            AtomicReference<Runnable> releaseEmptyOpen = new AtomicReference<>();
            workerEmpty.addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                releaseEmptyOpen.set(() -> threadPool.executor(ThreadPool.Names.SEARCH).execute(() -> {
                    try {
                        handler.messageReceived(request, channel, task);
                    } catch (Exception e) {
                        channel.sendResponse(e);
                    }
                }));
                emptyOpenSeen.countDown();
            });
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );

            CancellableTask parentTask = registerParentTask(coordinator);
            ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
            var localExchangeSource = exchangeSource.createExchangeSource();
            parentTask.addListener(localExchangeSource::finish);
            CountDownLatch holdClosed = new CountDownLatch(1);
            CountDownLatch computeDone = new CountDownLatch(1);
            try {
                WeakReference<ExternalSplit> pageOneSplitRef = dispatchWithDelayedEmptySibling(
                    computeService.dataNodeComputeHandler(),
                    coordinator.getLocalNode().getId(),
                    workerNonEmpty.getLocalNode().getId(),
                    workerEmpty.getLocalNode().getId(),
                    parentTask,
                    exchangeSource,
                    holdClosed::countDown,
                    computeDone::countDown
                );
                assertTrue("empty-seed sibling open must be parked", emptyOpenSeen.await(10, TimeUnit.SECONDS));
                assertTrue("nonempty sibling must send and refund initialSplitsHold", holdClosed.await(10, TimeUnit.SECONDS));
                assertBusy(() -> {
                    System.gc();
                    assertNull("delayed empty-seed sibling must not retain page-1 splits after hold refund", pageOneSplitRef.get());
                });
            } finally {
                Runnable release = releaseEmptyOpen.get();
                if (release != null) {
                    release.run();
                }
                localExchangeSource.finish();
                assertTrue(computeDone.await(10, TimeUnit.SECONDS));
                coordinator.getTaskManager().unregister(parentTask);
            }
        } finally {
            IOUtils.close(clusterService, coordinator, workerNonEmpty, workerEmpty);
            terminate(threadPool);
        }
    }

    private static WeakReference<ExternalSplit> dispatchWithDelayedEmptySibling(
        DataNodeComputeHandler handler,
        String coordinatorNodeId,
        String nonEmptyWorkerId,
        String emptyWorkerId,
        CancellableTask parentTask,
        ExchangeSourceHandler exchangeSource,
        Releasable initialSplitsReservation,
        Runnable onComputeDone
    ) {
        ExternalSplit pageOneSplit = testExternalSplit();
        Map<String, List<ExternalSplit>> assignments = new LinkedHashMap<>();
        assignments.put(nonEmptyWorkerId, List.of(pageOneSplit));
        assignments.put(emptyWorkerId, List.of());
        try (
            var computeListener = new ComputeListener(
                () -> {},
                ActionListener.wrap(ignored -> onComputeDone.run(), e -> onComputeDone.run()),
                ignored -> {}
            )
        ) {
            handler.startExternalComputeOnDataNodes(
                "sess-delayed-empty-sibling",
                parentTask,
                EsqlFlags.DEFAULTS,
                EsqlTestUtils.TEST_CFG,
                externalSinkPlan(),
                new ExternalDistributionPlan(assignments, true),
                TransportVersion.current(),
                exchangeSource,
                () -> {},
                computeListener,
                new DynamicSplitSourceRef("sess-delayed-empty-sibling", coordinatorNodeId, 1),
                initialSplitsReservation
            );
        }
        return new WeakReference<>(pageOneSplit);
    }

    private void verifyAllowPartialResultsGroupTaskDescription(TestThreadPool threadPool) throws Exception {
        MockTransportService coordinator = startExternalTransport("coord-desc", threadPool);
        MockTransportService worker = startExternalTransport("worker-desc", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);
            worker.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()))
            );
            AtomicReference<String> capturedGroupDescription = new AtomicReference<>();
            QueryScheduler scheduler = new QueryScheduler(System::nanoTime);
            SearchService searchService = mock(SearchService.class);
            when(searchService.queryScheduler()).thenReturn(scheduler);
            ComputeService csWithDesc = new ComputeService(
                new TransportActionServices(
                    null,
                    coordinator,
                    searchService,
                    coordinatorExchange,
                    clusterService,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    mock(PlannerSettings.Holder.class),
                    null,
                    null,
                    null,
                    SpillScopes.disabled()
                ),
                null,
                null,
                threadPool,
                new ComputeExecutor(EsExecutors.DIRECT_EXECUTOR_SERVICE, threadPool.getThreadContext()),
                BigArrays.NON_RECYCLING_INSTANCE,
                blockFactory,
                null,
                null,
                null,
                new ExternalWorkerReadiness(clusterService, null, threadPool, false),
                null,
                null,
                new ReplicaSelectionStats(new ResponseCollectorService(clusterService), EsExecutors.DIRECT_EXECUTOR_SERVICE)
            ) {
                @Override
                CancellableTask createGroupTask(Task parentTask, java.util.function.Supplier<String> description)
                    throws TaskCancelledException {
                    capturedGroupDescription.set(description.get());
                    return super.createGroupTask(parentTask, description);
                }
            };
            Configuration partialCfg = new ConfigurationBuilder(EsqlTestUtils.TEST_CFG).allowPartialResults(true).build();
            CancellableTask parentTask = registerParentTask(coordinator);
            ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
            var localExchangeSource = exchangeSource.createExchangeSource();
            parentTask.addListener(localExchangeSource::finish);
            CountDownLatch holdClosed = new CountDownLatch(1);
            CountDownLatch computeDone = new CountDownLatch(1);
            try {
                try (
                    var computeListener = new ComputeListener(
                        () -> {},
                        ActionListener.wrap(ignored -> computeDone.countDown(), e -> computeDone.countDown()),
                        ignored -> {}
                    )
                ) {
                    csWithDesc.dataNodeComputeHandler()
                        .startExternalComputeOnDataNodes(
                            "sess-group-desc",
                            parentTask,
                            EsqlFlags.DEFAULTS,
                            partialCfg,
                            externalSinkPlan(),
                            new ExternalDistributionPlan(Map.of(worker.getLocalNode().getId(), List.of(testExternalSplit())), true),
                            TransportVersion.current(),
                            exchangeSource,
                            () -> {},
                            computeListener,
                            new DynamicSplitSourceRef("sess-group-desc", coordinator.getLocalNode().getId(), 1),
                            holdClosed::countDown
                        );
                }
                assertTrue(holdClosed.await(10, TimeUnit.SECONDS));
                assertThat(capturedGroupDescription.get(), containsString("splits [1]"));
            } finally {
                localExchangeSource.finish();
                assertTrue(computeDone.await(10, TimeUnit.SECONDS));
                coordinator.getTaskManager().unregister(parentTask);
            }
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
        }
    }

    private void verifyWalkHoldReleaseOrder(
        MockTransportService coordinator,
        MockTransportService worker,
        DataNodeComputeHandler handler,
        TestThreadPool threadPool,
        @Nullable DynamicSplitSourceRef dynamicRef,
        boolean expectCleared
    ) throws Exception {
        CancellableTask parentTask = registerParentTask(coordinator);
        ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
        var localExchangeSource = exchangeSource.createExchangeSource();
        parentTask.addListener(localExchangeSource::finish);
        Transport.Connection conn = coordinator.getConnection(worker.getLocalNode());
        List<ExternalSplit> seedSplits = List.of(testExternalSplit());
        var workerTarget = new DataNodeComputeHandler.ExternalWorkerTarget(worker.getLocalNode(), conn);
        DataNodeComputeHandler.ExternalWalkSeed seed = new DataNodeComputeHandler.ExternalWalkSeed(
            seedSplits,
            List.of(workerTarget),
            0,
            null
        );
        DataNodeComputeHandler.ExternalDispatch dispatch = new DataNodeComputeHandler.ExternalDispatch(
            dynamicRef == null ? "sess-static" : dynamicRef.sessionId(),
            parentTask,
            EsqlTestUtils.TEST_CFG,
            externalSinkPlan(),
            false,
            1L,
            TransportVersion.current(),
            exchangeSource,
            ConcurrentHashMap.newKeySet(),
            false,
            dynamicRef
        );
        CountDownLatch holdClosed = new CountDownLatch(1);
        CountDownLatch walkDone = new CountDownLatch(1);
        AtomicBoolean splitsEmptyOnClose = new AtomicBoolean();
        AtomicBoolean routeInitialEmptyOnClose = new AtomicBoolean();
        AtomicReference<DataNodeComputeHandler.ExternalSplitWalk> walkRef = new AtomicReference<>();
        Releasable hold = () -> {
            DataNodeComputeHandler.ExternalSplitWalk w = walkRef.get();
            splitsEmptyOnClose.set(w.splitsForTest().isEmpty());
            routeInitialEmptyOnClose.set(w.routeForTest().initialForTest().isEmpty());
            holdClosed.countDown();
        };
        try {
            try (
                var computeListener = new ComputeListener(
                    () -> {},
                    ActionListener.wrap(ignored -> walkDone.countDown(), e -> walkDone.countDown()),
                    ignored -> {}
                )
            ) {
                DataNodeComputeHandler.ExternalSplitWalk walk = handler.new ExternalSplitWalk(
                    dispatch, 0, seed, parentTask, computeListener, new AtomicReference<>(), hold
                );
                walkRef.set(walk);
                walk.start();
            }
            assertTrue("initialSplitsHold must close", holdClosed.await(10, TimeUnit.SECONDS));
            assertEquals(expectCleared, splitsEmptyOnClose.get());
            assertEquals(expectCleared, routeInitialEmptyOnClose.get());
        } finally {
            localExchangeSource.finish();
            assertTrue(walkDone.await(10, TimeUnit.SECONDS));
            coordinator.getTaskManager().unregister(parentTask);
        }
    }

    private void verifyDynamicWalkPreSendErrorHoldReleaseOrder(TestThreadPool threadPool) throws Exception {
        MockTransportService coordinator = startExternalTransport("coord-err", threadPool);
        MockTransportService worker = startExternalTransport("worker-err", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, worker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), worker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordinatorExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ExchangeService workerExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            workerExchange.registerTransportHandler(worker);
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordinatorExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory,
                new QueryScheduler(System::nanoTime),
                true
            );
            verifyWalkHoldReleaseOrder(
                coordinator,
                worker,
                computeService.dataNodeComputeHandler(),
                threadPool,
                new DynamicSplitSourceRef("sess-dyn-err", coordinator.getLocalNode().getId(), 1),
                true
            );
        } finally {
            IOUtils.close(clusterService, coordinator, worker);
        }
    }

    private static MockTransportService startExternalTransport(String name, ThreadPool threadPool) {
        return startExternalTransport(name, threadPool, TransportService.NOOP_TRANSPORT_INTERCEPTOR);
    }

    private static MockTransportService startExternalTransport(String name, ThreadPool threadPool, TransportInterceptor interceptor) {
        Settings settings = Settings.builder().put("node.name", name).build();
        List<NamedWriteableRegistry.Entry> writeables = new ArrayList<>();
        writeables.addAll(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables());
        writeables.addAll(new EsqlPlugin().getNamedWriteables());
        MockTransportService transport = MockTransportService.createNewService(
            settings,
            MockTransportService.newMockTransport(settings, TransportVersion.current(), threadPool, new NamedWriteableRegistry(writeables)),
            VersionInformation.CURRENT,
            threadPool,
            null,
            Set.of(),
            interceptor
        );
        transport.getTaskManager().setTaskCancellationService(new TaskCancellationService(transport));
        transport.start();
        transport.acceptIncomingRequests();
        return transport;
    }

    private static ClusterService createExternalClusterService(ThreadPool threadPool, DiscoveryNode local, DiscoveryNode... workers) {
        Set<Setting<?>> registered = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        registered.add(EsqlPlugin.GROK_WATCHDOG_MAX_EXECUTION_TIME);
        registered.add(EsqlPlugin.SHARD_ROUTING_WAIT_TIMEOUT);
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, registered);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, local, clusterSettings);
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(local).localNodeId(local.getId());
        for (DiscoveryNode worker : workers) {
            nodes.add(worker);
        }
        ClusterServiceUtils.setState(clusterService, ClusterState.builder(clusterService.state()).nodes(nodes.build()));
        return clusterService;
    }

    private static ComputeService createExternalComputeService(
        MockTransportService transportService,
        ClusterService clusterService,
        ExchangeService exchangeService,
        ThreadPool threadPool,
        ExecutorService searchExecutor,
        BlockFactory blockFactory
    ) {
        return createExternalComputeService(
            transportService,
            clusterService,
            exchangeService,
            threadPool,
            searchExecutor,
            blockFactory,
            new QueryScheduler(System::nanoTime),
            false
        );
    }

    private static ComputeService createExternalComputeService(
        MockTransportService transportService,
        ClusterService clusterService,
        ExchangeService exchangeService,
        ThreadPool threadPool,
        ExecutorService searchExecutor,
        BlockFactory blockFactory,
        QueryScheduler queryScheduler,
        boolean failNewRemoteSink
    ) {
        // ThreadPool is mocked only to return the test's custom SEARCH executor so async Errors can be observed cleanly;
        // SearchService is mocked only to supply a real QueryScheduler for DataNodeComputeHandler.remoteSinkPart.
        ThreadPool wrappedPool = mock(ThreadPool.class);
        when(wrappedPool.executor(anyString())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            return ThreadPool.Names.SEARCH.equals(name) ? searchExecutor : threadPool.executor(name);
        });
        when(wrappedPool.getThreadContext()).thenReturn(threadPool.getThreadContext());

        SearchService searchService = mock(SearchService.class);
        when(searchService.queryScheduler()).thenReturn(queryScheduler);

        TransportActionServices actionServices = new TransportActionServices(
            null,
            transportService,
            searchService,
            exchangeService,
            clusterService,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            mock(PlannerSettings.Holder.class),
            null,
            null,
            null,
            SpillScopes.disabled()
        );
        return new ComputeService(
            actionServices,
            null,
            null,
            wrappedPool,
            new ComputeExecutor(EsExecutors.DIRECT_EXECUTOR_SERVICE, threadPool.getThreadContext()),
            BigArrays.NON_RECYCLING_INSTANCE,
            blockFactory,
            null,
            null,
            null,
            new ExternalWorkerReadiness(clusterService, null, threadPool, false),
            null,
            null,
            new ReplicaSelectionStats(new ResponseCollectorService(clusterService), EsExecutors.DIRECT_EXECUTOR_SERVICE)
        ) {
            @Override
            RemoteSink newRemoteSink(Task task, String exchangeId, Transport.Connection connection, QueryScheduler.QueryPart part) {
                if (failNewRemoteSink) {
                    throw new RuntimeException("simulated newRemoteSink failure");
                }
                return super.newRemoteSink(task, exchangeId, connection, part);
            }
        };
    }

    private static ExchangeSinkExec externalSinkPlan() {
        ExternalSourceExec source = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/*.parquet",
            "parquet",
            List.of(),
            Map.of(),
            Map.of(),
            null
        );
        return new ExchangeSinkExec(Source.EMPTY, List.of(), false, source);
    }

    private static ExternalSplit testExternalSplit() {
        return new FileSplit("parquet", StoragePath.of("s3://bucket/part-0.parquet"), 0, 1024, "parquet", Map.of(), Map.of());
    }

    private static CancellableTask registerParentTask(MockTransportService coordinator) {
        return (CancellableTask) coordinator.getTaskManager().register("transport", "indices:data/read/esql", new TaskAwareRequest() {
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
                return new CancellableTask(id, type, action, "test query", parentTaskId, headers);
            }
        });
    }

    /**
     * Verifies that {@code ExternalSplitWalk} enables {@code singleNodeOptimizations} (and disables
     * redundant {@code nodeLevelReduction}) only when the target worker is the coordinator itself and
     * the pragma allows it; remote workers keep {@code singleNodeOptimizations=false} and retain
     * {@code nodeLevelReduction=true}. Also verifies the parent-task node id matches the coordinator.
     */
    public void testExternalWalkSetsSingleNodeOptsOnlyForLocalWorker() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        AtomicReference<DataNodeRequest> capturedRequest = new AtomicReference<>();
        AtomicReference<String> capturedParentNodeId = new AtomicReference<>();
        AtomicReference<ExchangeService> coordExchangeRef = new AtomicReference<>();
        // Stub the data action only to capture outgoing requests and close the mock exchange sink without running a real external reader.
        TransportInterceptor captureDataRequests = new TransportInterceptor() {
            @Override
            public <T extends TransportRequest> TransportRequestHandler<T> interceptHandler(
                String action,
                Executor executor,
                boolean forceExecution,
                TransportRequestHandler<T> actualHandler
            ) {
                if (ComputeService.DATA_ACTION_NAME.equals(action)) {
                    return (req, ch, t) -> {
                        DataNodeRequest dataReq = (DataNodeRequest) req;
                        capturedRequest.set(dataReq);
                        capturedParentNodeId.set(t.getParentTaskId().getNodeId());
                        var sinkHandler = coordExchangeRef.get().getSinkHandlerIfOpen(dataReq.sessionId());
                        if (sinkHandler != null) {
                            sinkHandler.createExchangeSink(() -> {}).finish();
                            coordExchangeRef.get().finishSinkHandler(dataReq.sessionId(), null);
                        }
                        ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                    };
                }
                return actualHandler;
            }
        };
        MockTransportService coordinator = startExternalTransport("coord-sno", threadPool, captureDataRequests);
        MockTransportService remoteWorker = startExternalTransport("remote-sno", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, remoteWorker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), remoteWorker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            coordExchangeRef.set(coordExchange);
            ExchangeService remoteExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            coordExchange.registerTransportHandler(coordinator);
            remoteExchange.registerTransportHandler(remoteWorker);

            Transport.Connection localConn = coordinator.getConnection(coordinator.getLocalNode());
            Transport.Connection remoteConn = coordinator.getConnection(remoteWorker.getLocalNode());
            remoteWorker.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> {
                    capturedRequest.set(req);
                    capturedParentNodeId.set(t.getParentTaskId().getNodeId());
                    var sinkHandler = remoteExchange.getSinkHandlerIfOpen(req.sessionId());
                    if (sinkHandler != null) {
                        sinkHandler.createExchangeSink(() -> {}).finish();
                        remoteExchange.finishSinkHandler(req.sessionId(), null);
                    }
                    ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                }
            );

            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );
            DataNodeComputeHandler handler = computeService.dataNodeComputeHandler();
            Configuration pragmaOffCfg = new ConfigurationBuilder(EsqlTestUtils.TEST_CFG).pragmas(
                new QueryPragmas(Settings.builder().put(QueryPragmas.SINGLE_NODE_OPTIMIZATIONS.getKey(), false).build())
            ).build();

            // 1. Local worker, default pragmas -> singleNodeOptimizations=true, runNodeLevelReduction=false.
            runSingleAttemptExternalWalk(
                coordinator,
                handler,
                threadPool,
                List.of(new DataNodeComputeHandler.ExternalWorkerTarget(coordinator.getLocalNode(), localConn)),
                EsqlTestUtils.TEST_CFG,
                "sess-sno-local"
            );
            assertNotNull(capturedRequest.get());
            assertTrue(capturedRequest.get().singleNodeOptimizations());
            assertFalse(capturedRequest.get().runNodeLevelReduction());
            assertEquals(coordinator.getLocalNode().getId(), capturedParentNodeId.get());

            // 2. Local worker, pragma single_node_optimizations=false -> both false.
            capturedRequest.set(null);
            runSingleAttemptExternalWalk(
                coordinator,
                handler,
                threadPool,
                List.of(new DataNodeComputeHandler.ExternalWorkerTarget(coordinator.getLocalNode(), localConn)),
                pragmaOffCfg,
                "sess-sno-local-off"
            );
            assertNotNull(capturedRequest.get());
            assertFalse(capturedRequest.get().singleNodeOptimizations());
            assertFalse(capturedRequest.get().runNodeLevelReduction());

            // 3. Remote worker, default pragmas -> singleNodeOptimizations=false, runNodeLevelReduction=true.
            capturedRequest.set(null);
            runSingleAttemptExternalWalk(
                coordinator,
                handler,
                threadPool,
                List.of(new DataNodeComputeHandler.ExternalWorkerTarget(remoteWorker.getLocalNode(), remoteConn)),
                EsqlTestUtils.TEST_CFG,
                "sess-sno-remote"
            );
            assertNotNull(capturedRequest.get());
            assertFalse(capturedRequest.get().singleNodeOptimizations());
            assertTrue(capturedRequest.get().runNodeLevelReduction());
        } finally {
            IOUtils.close(clusterService, coordinator, remoteWorker);
            terminate(threadPool);
        }
    }

    /**
     * Verifies that when an {@code ExternalSplitWalk} hops from the coordinator-local worker to a remote
     * worker after a pre-page failure, the local attempt gets {@code singleNodeOptimizations=true} and the
     * remote retry gets a fresh request with {@code singleNodeOptimizations=false} and
     * {@code runNodeLevelReduction=true}.
     */
    public void testExternalWalkHopFromLocalToRemoteClearsSingleNodeOpts() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        List<DataNodeRequest> capturedRequests = new ArrayList<>();
        AtomicReference<ExchangeService> coordExchangeRef = new AtomicReference<>();
        AtomicReference<MockTransportService> coordinatorRef = new AtomicReference<>();
        // Stub the data action only to capture per-attempt requests and fail the local attempt before any page is emitted.
        TransportInterceptor captureAndFailLocal = new TransportInterceptor() {
            @Override
            public <T extends TransportRequest> TransportRequestHandler<T> interceptHandler(
                String action,
                Executor executor,
                boolean forceExecution,
                TransportRequestHandler<T> actualHandler
            ) {
                if (ComputeService.DATA_ACTION_NAME.equals(action)) {
                    return (req, ch, t) -> {
                        DataNodeRequest dataReq = (DataNodeRequest) req;
                        synchronized (capturedRequests) {
                            capturedRequests.add(dataReq);
                        }
                        var disconnect = new ConnectTransportException(coordinatorRef.get().getLocalNode(), "simulated local disconnect");
                        var sinkHandler = coordExchangeRef.get().getSinkHandlerIfOpen(dataReq.sessionId());
                        if (sinkHandler != null) {
                            sinkHandler.createExchangeSink(() -> {}).finish();
                            coordExchangeRef.get().finishSinkHandler(dataReq.sessionId(), disconnect);
                        }
                        ch.sendResponse(disconnect);
                    };
                }
                return actualHandler;
            }
        };
        MockTransportService coordinator = startExternalTransport("coord-hop", threadPool, captureAndFailLocal);
        coordinatorRef.set(coordinator);
        MockTransportService remoteWorker = startExternalTransport("remote-hop", threadPool);
        AbstractSimpleTransportTestCase.connectToNode(coordinator, remoteWorker.getLocalNode());
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode(), remoteWorker.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService coordExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            coordExchangeRef.set(coordExchange);
            ExchangeService remoteExchange = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            coordExchange.registerTransportHandler(coordinator);
            remoteExchange.registerTransportHandler(remoteWorker);

            Transport.Connection localConn = coordinator.getConnection(coordinator.getLocalNode());
            Transport.Connection remoteConn = coordinator.getConnection(remoteWorker.getLocalNode());
            remoteWorker.registerRequestHandler(
                ComputeService.DATA_ACTION_NAME,
                threadPool.executor(ThreadPool.Names.SEARCH),
                DataNodeRequest::new,
                (req, ch, t) -> {
                    synchronized (capturedRequests) {
                        capturedRequests.add(req);
                    }
                    var sinkHandler = remoteExchange.getSinkHandlerIfOpen(req.sessionId());
                    if (sinkHandler != null) {
                        sinkHandler.createExchangeSink(() -> {}).finish();
                        remoteExchange.finishSinkHandler(req.sessionId(), null);
                    }
                    ch.sendResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                }
            );

            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                coordExchange,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );
            runSingleAttemptExternalWalk(
                coordinator,
                computeService.dataNodeComputeHandler(),
                threadPool,
                List.of(
                    new DataNodeComputeHandler.ExternalWorkerTarget(coordinator.getLocalNode(), localConn),
                    new DataNodeComputeHandler.ExternalWorkerTarget(remoteWorker.getLocalNode(), remoteConn)
                ),
                EsqlTestUtils.TEST_CFG,
                "sess-sno-hop"
            );
            synchronized (capturedRequests) {
                assertEquals("capturedRequests=" + capturedRequests, 2, capturedRequests.size());
                assertTrue(capturedRequests.get(0).singleNodeOptimizations());
                assertFalse(capturedRequests.get(0).runNodeLevelReduction());
                assertFalse(capturedRequests.get(1).singleNodeOptimizations());
                assertTrue(capturedRequests.get(1).runNodeLevelReduction());
            }
        } finally {
            IOUtils.close(clusterService, coordinator, remoteWorker);
            terminate(threadPool);
        }
    }

    /**
     * Verifies that {@link DataNodeComputeHandler#startExternalCompute} asserts the parent task belongs
     * to the local node whenever {@code singleNodeOptimizations=true}.
     */
    public void testStartExternalComputeAssertsParentTaskForSingleNodeOpts() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        MockTransportService coordinator = startExternalTransport("coord-assert", threadPool);
        ClusterService clusterService = createExternalClusterService(threadPool, coordinator.getLocalNode());
        try {
            BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
                .build();
            ExchangeService exchangeService = new ExchangeService(Settings.EMPTY, threadPool, ThreadPool.Names.SEARCH, blockFactory);
            ComputeService computeService = createExternalComputeService(
                coordinator,
                clusterService,
                exchangeService,
                threadPool,
                threadPool.executor(ThreadPool.Names.SEARCH),
                blockFactory
            );
            DataNodeComputeHandler handler = computeService.dataNodeComputeHandler();
            ExchangeSinkExec plan = externalSinkPlan();
            DataNodeRequest badRequest = new DataNodeRequest(
                "sess-assert",
                new TaskId("other-node", 1L),
                EsqlTestUtils.TEST_CFG,
                "",
                List.of(),
                Map.of(),
                plan,
                new String[0],
                IndicesOptions.STRICT_EXPAND_OPEN,
                false,
                false,
                true,
                List.of(testExternalSplit()),
                1L,
                null,
                null
            );
            CancellableTask wrongParentTask = new CancellableTask(
                42L,
                "transport",
                ComputeService.DATA_ACTION_NAME,
                "test",
                new TaskId("other-node", 99L),
                Map.of()
            );
            AssertionError err = expectThrows(
                AssertionError.class,
                () -> handler.startExternalCompute(
                    badRequest,
                    wrongParentTask,
                    ActionListener.noop(),
                    null,
                    "sess-assert",
                    null,
                    plan,
                    EsqlTestUtils.TEST_CFG,
                    null,
                    null,
                    plan,
                    null
                )
            );
            assertThat(err.getMessage(), containsString("single node optimizations enabled but wrong parent task"));
        } finally {
            IOUtils.close(clusterService, coordinator);
            terminate(threadPool);
        }
    }

    private static void runSingleAttemptExternalWalk(
        MockTransportService coordinator,
        DataNodeComputeHandler handler,
        TestThreadPool threadPool,
        List<DataNodeComputeHandler.ExternalWorkerTarget> workerRoute,
        Configuration cfg,
        String sessionId
    ) throws Exception {
        CancellableTask parentTask = registerParentTask(coordinator);
        ExchangeSourceHandler exchangeSource = new ExchangeSourceHandler(4, threadPool.executor(ThreadPool.Names.SEARCH));
        var localExchangeSource = exchangeSource.createExchangeSource();
        parentTask.addListener(localExchangeSource::finish);
        DataNodeComputeHandler.ExternalWalkSeed seed = new DataNodeComputeHandler.ExternalWalkSeed(
            List.of(testExternalSplit()),
            workerRoute,
            0,
            null
        );
        DataNodeComputeHandler.ExternalDispatch dispatch = new DataNodeComputeHandler.ExternalDispatch(
            sessionId,
            parentTask,
            cfg,
            externalSinkPlan(),
            false,
            1L,
            TransportVersion.current(),
            exchangeSource,
            ConcurrentHashMap.newKeySet(),
            false,
            null
        );
        CountDownLatch walkDone = new CountDownLatch(1);
        AtomicReference<Exception> walkFailure = new AtomicReference<>();
        // Match ExchangeSourceLinkKeepAlive in production so a finished attempt sink cannot close the source before a hop.
        try (var keepAlive = exchangeSource.addEmptySink()) {
            try (var computeListener = new ComputeListener(() -> {}, ActionListener.wrap(ignored -> walkDone.countDown(), e -> {
                walkFailure.set(e);
                walkDone.countDown();
            }), ignored -> {})) {
                handler.new ExternalSplitWalk(dispatch, 0, seed, parentTask, computeListener, new AtomicReference<>(), null).start();
            }
            assertTrue("external walk must complete", walkDone.await(10, TimeUnit.SECONDS));
            assertNull("external walk must succeed", walkFailure.get());
        } finally {
            localExchangeSource.finish();
            coordinator.getTaskManager().unregister(parentTask);
        }
    }
}
