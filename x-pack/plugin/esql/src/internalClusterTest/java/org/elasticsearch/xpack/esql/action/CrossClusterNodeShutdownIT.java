/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.admin.cluster.remote.RemoteInfoRequest;
import org.elasticsearch.action.admin.cluster.remote.TransportRemoteInfoAction;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeService.DrainSummary;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.node.ShutdownPrepareService;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.plugin.ComputeService;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that a node of a remote cluster that a cross-cluster query enters through waits, when it shuts down gracefully, for the work
 * of that query that no task of the query's compute stands for yet: its field resolution, and the exchange the querying cluster
 * opened there before the cutoff.
 * <p>
 * The remote cluster gets a coordinating-only node, the gateway, and the querying cluster connects to it alone, in proxy mode. The
 * remote index lives on another node of that cluster, so the gateway has nothing of the query but what this tests.
 */
public class CrossClusterNodeShutdownIT extends AbstractCrossClusterTestCase {

    private static final String QUERY = "FROM " + REMOTE_CLUSTER_1 + ":" + REMOTE_INDEX + " | STATS COUNT(*)";
    private static final int DOCS = 10;

    @Override
    protected List<String> remoteClusterAlias() {
        return List.of(REMOTE_CLUSTER_1);
    }

    @Override
    protected boolean reuseClusters() {
        // a node that prepared for shutdown, or closed its admission, is not reusable
        return false;
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put(super.nodeSettings())
            // the reaper cannot be what completes a drain
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, EsqlUnclaimedExchangeSinkIT.INACTIVE_SINKS_INTERVAL)
            .build();
    }

    /**
     * The gateway runs the field resolution of the query, which is held on the data node, and prepares for shutdown meanwhile. The
     * shutdown waits for the field resolution task, which is not a task of field caps on the gateway, and the query completes.
     */
    @TestLogging(value = "org.elasticsearch.node.ShutdownPrepareService:DEBUG", reason = "verify that shutdown waits for field resolution")
    public void testShutdownWaitsForRemoteFieldResolution() throws Exception {
        String[] nodes = setUpGatewayAndDataNode();
        String gateway = nodes[0];
        String dataNode = nodes[1];
        InternalTestCluster remote = cluster(REMOTE_CLUSTER_1);

        CountDownLatch fieldCapsHeld = new CountDownLatch(1);
        CountDownLatch releaseFieldCaps = new CountDownLatch(1);
        ((MockTransportService) remote.getInstance(TransportService.class, dataNode)).addRequestHandlingBehavior(
            TransportFieldCapabilitiesAction.ACTION_NODE_NAME,
            (handler, request, channel, task) -> {
                fieldCapsHeld.countDown();
                safeAwait(releaseFieldCaps, TimeValue.timeValueSeconds(30));
                handler.messageReceived(request, channel, task);
            }
        );
        try {
            ActionFuture<EsqlQueryResponse> query = client(LOCAL_CLUSTER).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY));
            safeAwait(fieldCapsHeld);
            var gatewayTasks = remote.getInstance(TransportService.class, gateway).getTaskManager();
            assertBusy(() -> assertTrue(hasTask(gatewayTasks, EsqlResolveFieldsAction.NAME)));
            // with one of them on the gateway, the shutdown would wait for that one
            assertFalse(hasTask(gatewayTasks, TransportFieldCapabilitiesAction.NAME));
            assertFalse(hasTask(gatewayTasks, TransportFieldCapabilitiesAction.ACTION_NODE_NAME));

            try (var mockLog = MockLog.capture(ShutdownPrepareService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "wait for the field resolution task",
                        ShutdownPrepareService.class.getCanonicalName(),
                        Level.DEBUG,
                        "waiting for *" + EsqlResolveFieldsAction.NAME + "*"
                    )
                );
                PlainActionFuture<Void> shutdown = EsqlNodeShutdownIT.prepareForShutdownAsync(
                    remote.getInstance(ShutdownPrepareService.class, gateway),
                    gateway
                );
                mockLog.awaitAllExpectationsMatched();
                expectThrows(TimeoutException.class, () -> shutdown.get(1, TimeUnit.SECONDS));

                releaseFieldCaps.countDown();
                assertCompleteResult(query);
                safeGet(shutdown);
            }
        } finally {
            releaseFieldCaps.countDown();
        }
    }

    /**
     * The gateway admits the cross-cluster open of a query, then closes admission while the cluster request of the query is held.
     * Its drain waits for the exchange, also once the cluster request has claimed it and runs on it, held at the data node request,
     * and completes once the query is done. The query is complete, with nothing skipped.
     */
    public void testDrainWaitsForCrossClusterExchangeAdmittedBeforeCutoff() throws Exception {
        String[] nodes = setUpGatewayAndDataNode();
        String gateway = nodes[0];
        String dataNode = nodes[1];
        InternalTestCluster remote = cluster(REMOTE_CLUSTER_1);
        ExchangeService gatewayExchanges = remote.getInstance(ExchangeService.class, gateway);

        CountDownLatch clusterRequestHeld = new CountDownLatch(1);
        CountDownLatch releaseClusterRequest = new CountDownLatch(1);
        ((MockTransportService) remote.getInstance(TransportService.class, gateway)).addRequestHandlingBehavior(
            ComputeService.CLUSTER_ACTION_NAME,
            (handler, request, channel, task) -> {
                clusterRequestHeld.countDown();
                safeAwait(releaseClusterRequest, TimeValue.timeValueSeconds(30));
                handler.messageReceived(request, channel, task);
            }
        );
        CountDownLatch dataRequestHeld = new CountDownLatch(1);
        CountDownLatch releaseDataRequest = new CountDownLatch(1);
        ((MockTransportService) remote.getInstance(TransportService.class, dataNode)).addRequestHandlingBehavior(
            ComputeService.DATA_ACTION_NAME,
            (handler, request, channel, task) -> {
                dataRequestHeld.countDown();
                safeAwait(releaseDataRequest, TimeValue.timeValueSeconds(30));
                handler.messageReceived(request, channel, task);
            }
        );
        try {
            ActionFuture<EsqlQueryResponse> query = client(LOCAL_CLUSTER).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY));
            safeAwait(clusterRequestHeld);
            assertFalse("the open created the sink", gatewayExchanges.isEmpty());
            // directly: once the cluster request runs, the shutdown would wait for its task anyway, which hides the drain
            SubscribableListener<DrainSummary> drained = gatewayExchanges.closeAdmission();
            assertFalse("the cross-cluster open was recorded", drained.isDone());

            releaseClusterRequest.countDown();
            // the cluster request claimed the exchange before it sent the data node request
            safeAwait(dataRequestHeld);
            assertFalse("the claimed exchange is still waited for", drained.isDone());

            releaseDataRequest.countDown();
            assertCompleteResult(query);
            assertThat(safeAwait(drained).admittedAtCutoff(), equalTo(1));
            assertTrue(gatewayExchanges.isEmpty());
        } finally {
            releaseClusterRequest.countDown();
            releaseDataRequest.countDown();
        }
    }

    /**
     * The gateway admits the cross-cluster open of a query and holds its reply, so the cluster request only follows once the gateway
     * prepares for shutdown. No task the shutdown awaits runs on the gateway meanwhile, as a held cluster request would, so only the
     * drain holds the shutdown back. It completes once the cluster request, which arrives after the cutoff, has run and the query is done.
     */
    public void testShutdownWaitsForCrossClusterExchangeAdmittedBeforeCutoff() throws Exception {
        String gateway = setUpGatewayAndDataNode()[0];
        InternalTestCluster remote = cluster(REMOTE_CLUSTER_1);
        ExchangeService gatewayExchanges = remote.getInstance(ExchangeService.class, gateway);
        TransportService gatewayTransport = remote.getInstance(TransportService.class, gateway);

        CountDownLatch openAdmitted = new CountDownLatch(1);
        SubscribableListener<Void> releaseOpenReply = new SubscribableListener<>();
        EsqlUnclaimedExchangeSinkIT.holdReplies(
            List.of((MockTransportService) gatewayTransport),
            ExchangeService.OPEN_EXCHANGE_ACTION_NAME,
            openAdmitted,
            releaseOpenReply
        );
        try {
            ActionFuture<EsqlQueryResponse> query = client(LOCAL_CLUSTER).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY));
            safeAwait(openAdmitted);
            PlainActionFuture<Void> shutdown = EsqlNodeShutdownIT.prepareForShutdownAsync(
                EsqlNodeShutdownIT.shutdownServiceWithReadyHandler(remote, gateway),
                gateway
            );
            assertBusy(() -> assertTrue(gatewayExchanges.isAdmissionClosed()));
            assertFalse(hasTask(gatewayTransport.getTaskManager(), ComputeService.CLUSTER_ACTION_NAME));
            expectThrows(TimeoutException.class, () -> shutdown.get(1, TimeUnit.SECONDS));

            releaseOpenReply.onResponse(null);
            assertCompleteResult(query);
            safeGet(shutdown);
            assertTrue(gatewayExchanges.isEmpty());
        } finally {
            releaseOpenReply.onResponse(null);
        }
    }

    /**
     * Starts a coordinating-only node in the remote cluster, the gateway, and connects the querying cluster to it alone, in proxy
     * mode: in sniff mode a connection could go to another node. Creates the remote index on one of the data nodes the remote cluster
     * started with, without replicas.
     *
     * @return the gateway and the node that holds the index
     */
    private String[] setUpGatewayAndDataNode() throws Exception {
        InternalTestCluster remote = cluster(REMOTE_CLUSTER_1);
        // the remote cluster may have dedicated master nodes
        String dataNode = randomFrom(
            Arrays.stream(remote.getNodeNames())
                .filter(n -> remote.getInstance(ClusterService.class, n).localNode().canContainData())
                .toList()
        );
        populateIndex(REMOTE_CLUSTER_1, REMOTE_INDEX, 1, DOCS);
        assertAcked(
            client(REMOTE_CLUSTER_1).admin()
                .indices()
                .prepareUpdateSettings(REMOTE_INDEX)
                .setSettings(Settings.builder().put("index.number_of_replicas", 0).put("index.routing.allocation.include._name", dataNode))
        );
        String gateway = remote.startCoordinatingOnlyNode(Settings.EMPTY);
        client(REMOTE_CLUSTER_1).admin()
            .cluster()
            .prepareHealth(TEST_REQUEST_TIMEOUT, REMOTE_INDEX)
            .setWaitForGreenStatus()
            .setWaitForNoRelocatingShards(true)
            .setWaitForNodes(Integer.toString(remote.size()))
            .get();

        removeRemoteCluster(REMOTE_CLUSTER_1);
        String prefix = "cluster.remote." + REMOTE_CLUSTER_1 + ".";
        String gatewayAddress = remote.getInstance(TransportService.class, gateway).boundAddress().publishAddress().toString();
        client(LOCAL_CLUSTER).admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(
                Settings.builder()
                    .put(prefix + "mode", "proxy")
                    .put(prefix + "proxy_address", gatewayAddress)
                    .put(prefix + "skip_unavailable", skipUnavailableForRemoteClusters().get(REMOTE_CLUSTER_1))
            )
            .get();
        for (String node : cluster(LOCAL_CLUSTER).getNodeNames()) {
            assertBusy(
                () -> assertTrue(
                    cluster(LOCAL_CLUSTER).client(node)
                        .execute(TransportRemoteInfoAction.TYPE, new RemoteInfoRequest())
                        .actionGet()
                        .getInfos()
                        .stream()
                        .anyMatch(c -> c.isConnected() && c.getClusterAlias().equals(REMOTE_CLUSTER_1))
                )
            );
        }
        return new String[] { gateway, dataNode };
    }

    private static boolean hasTask(TaskManager taskManager, String action) {
        return taskManager.getTasks().values().stream().anyMatch(t -> action.equals(t.getAction()));
    }

    private static void assertCompleteResult(ActionFuture<EsqlQueryResponse> query) {
        try (EsqlQueryResponse response = safeGet(query)) {
            assertFalse(response.isPartial());
            assertThat(
                response.getExecutionInfo().getCluster(REMOTE_CLUSTER_1).getStatus(),
                equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)
            );
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) DOCS))));
        }
    }
}
