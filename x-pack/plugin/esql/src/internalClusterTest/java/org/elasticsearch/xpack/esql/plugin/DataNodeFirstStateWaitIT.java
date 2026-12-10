/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.TestTransportChannel;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractExternalDataSourceIT;
import org.elasticsearch.xpack.esql.action.ExternalWorkerFirstStateIT.ParkFirstApplyPlugin;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.notNullValue;

/**
 * How a data node's wait for its first cluster state ends, for an external-only request that reaches it before that state
 * is applied. The coordinator holds a joining node back ({@code ExternalWorkerFirstStateIT}), so these tests skip the
 * coordinator and hand the request to the parked node's own data-action handler, as a coordinator's transport would. The
 * node's first apply is parked by {@link ParkFirstApplyPlugin}; nothing here reads data, so no data source is registered.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0, autoManageMasterNodes = false)
public class DataNodeFirstStateWaitIT extends AbstractExternalDataSourceIT {

    /** A constant, as {@code @TestLogging} needs; it is {@code DataNodeComputeHandler}'s logger. */
    private static final String DISPATCH_LOGGER = "org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler";

    /** As in {@code ExternalWorkerFirstStateIT}: the join publication to the parked node is not left at 30 s. */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(2))
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(ParkFirstApplyPlugin.class);
        return plugins;
    }

    /**
     * Past {@code esql.external.worker_ready_timeout} the request fails with the retryable {@code WORKER_NOT_READY}. A
     * timeout of zero takes its own branch, which checks the current state instead of waiting, so it is drawn half the time.
     */
    public void testWaitRunsOutRetryably() throws Exception {
        TimeValue budget = randomBoolean() ? TimeValue.ZERO : TimeValue.timeValueMillis(100);
        startMaster();
        try {
            String parked = startParkedDataNode(budget);
            Sent sent = send(parked);
            Exception failure = expectThrows(Exception.class, () -> sent.response().actionGet(TIMEOUT));
            assertThat(failure.toString(), ExceptionsHelper.status(failure), equalTo(RestStatus.SERVICE_UNAVAILABLE));
            assertTrue(failure.toString(), ExternalException.hasCondition(failure, ExternalException.Condition.WORKER_NOT_READY));
            assertFalse("still parked, so the wait cannot have ended on the state", parkedState(parked).clusterRecovered());
        } finally {
            ParkFirstApplyPlugin.releaseApplier();
        }
    }

    /**
     * Cancelling the task during the wait fails the request with the cancellation and finishes the exchange sink the
     * coordinator opened on the node, rather than leaving it to the inactive-sink reaper.
     */
    @TestLogging(value = DISPATCH_LOGGER + ":DEBUG", reason = "waits for the request to park on the state before cancelling")
    public void testCancellationDuringTheWaitReleasesTheSink() throws Exception {
        startMaster();
        try {
            String parked = startParkedDataNode(TimeValue.timeValueMinutes(1));
            ExchangeService exchangeService = internalCluster().getInstance(TransportEsqlQueryAction.class, parked).exchangeService();
            String sessionId = "first-state-cancel-" + randomAlphaOfLength(8);
            exchangeService.createSinkHandler(sessionId, randomIntBetween(1, 4));
            Sent sent;
            try (var mockLog = MockLog.capture(DISPATCH_LOGGER)) {
                mockLog.addExpectation(waiting(parked));
                sent = send(parked, sessionId);
                mockLog.awaitAllExpectationsMatched();
            }
            assertFalse("parked, the request cannot have answered", sent.response().isDone());
            TaskCancelHelper.cancel(sent.task(), "test");
            Exception failure = expectThrows(Exception.class, () -> sent.response().actionGet(TIMEOUT));
            assertThat(failure.toString(), ExceptionsHelper.unwrap(failure, TaskCancelledException.class), notNullValue());
            assertTrue("leftover sinks " + exchangeService.sinkKeys(), exchangeService.isEmpty());
        } finally {
            ParkFirstApplyPlugin.releaseApplier();
        }
    }

    /**
     * Once the first state is applied the request goes on. No exchange sink is open for its session, so the first step past
     * the wait creates it: a sink only a resumed request can leave. Nothing fetches from that sink, so the request is then
     * cancelled, which removes the sink again.
     */
    @TestLogging(value = DISPATCH_LOGGER + ":DEBUG", reason = "waits for the request to park on the state before releasing it")
    public void testRequestResumesOnceTheStateIsApplied() throws Exception {
        startMaster();
        try {
            String parked = startParkedDataNode(TimeValue.timeValueMinutes(1));
            ExchangeService exchangeService = internalCluster().getInstance(TransportEsqlQueryAction.class, parked).exchangeService();
            String sessionId = "first-state-resume-" + randomAlphaOfLength(8);
            Sent sent;
            try (var mockLog = MockLog.capture(DISPATCH_LOGGER)) {
                mockLog.addExpectation(waiting(parked));
                sent = send(parked, sessionId);
                mockLog.awaitAllExpectationsMatched();
            }
            assertFalse("parked, the request cannot have answered", sent.response().isDone());
            assertTrue("parked, the request cannot have created its sink " + exchangeService.sinkKeys(), exchangeService.isEmpty());
            ParkFirstApplyPlugin.releaseApplier();
            assertBusy(() -> assertThat(exchangeService.sinkKeys().toString(), exchangeService.sinkKeys(), hasItem(sessionId)));
            assertTrue(parkedState(parked).clusterRecovered());
            // The cancellation removes the sink. The drivers may have finished by then, and the request then answers without a failure.
            TaskCancelHelper.cancel(sent.task(), "test");
            try {
                sent.response().actionGet(TIMEOUT);
            } catch (Exception failure) {
                assertThat(failure.toString(), ExceptionsHelper.unwrap(failure, TaskCancelledException.class), notNullValue());
            }
            assertBusy(() -> assertTrue("leftover sinks " + exchangeService.sinkKeys(), exchangeService.isEmpty()));
        } finally {
            ParkFirstApplyPlugin.releaseApplier();
        }
        ensureStableCluster(2);
    }

    private record Sent(PlainActionFuture<TransportResponse> response, CancellableTask task) {}

    private Sent send(String node) throws Exception {
        return send(node, "first-state-" + randomAlphaOfLength(8));
    }

    /** Hands an external-only request, in the shape a coordinator sends, to {@code node}'s registered data-action handler. */
    private Sent send(String node, String sessionId) throws Exception {
        Path csv = createTempDir().resolve("rows.csv");
        Files.writeString(csv, "a\n1\n2\n", StandardCharsets.UTF_8);
        ExternalSourceExec exec = ExternalSourceRequestShapeIT.exec(null, csv);
        TransportService transportService = internalCluster().getInstance(TransportService.class, node);
        TaskId parent = new TaskId(transportService.getLocalNode().getId(), randomNonNegativeLong());
        DataNodeRequest request = new DataNodeRequest(
            sessionId,
            parent,
            TEST_CFG,
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            List.of(),
            Map.of(),
            new ExchangeSinkExec(Source.EMPTY, exec.output(), false, exec),
            new String[0],
            IndicesOptions.strictExpandOpen(),
            false,
            false,
            false,
            exec.splits()
        );
        @SuppressWarnings("unchecked")
        TransportRequestHandler<DataNodeRequest> handler = (TransportRequestHandler<DataNodeRequest>) transportService.getRequestHandler(
            ComputeService.DATA_ACTION_NAME
        ).getHandler();
        PlainActionFuture<TransportResponse> future = new PlainActionFuture<>();
        CancellableTask task = new CancellableTask(
            randomNonNegativeLong(),
            "transport",
            ComputeService.DATA_ACTION_NAME,
            "",
            parent,
            Map.of()
        );
        handler.messageReceived(request, new TestTransportChannel(future), task);
        return new Sent(future, task);
    }

    private void startMaster() {
        internalCluster().setBootstrapMasterNodeIndex(0);
        internalCluster().startMasterOnlyNode();
        ensureStableCluster(1);
    }

    /** A data node parked in its first cluster state apply, with {@code budget} as its wait; a parked node applies no update. */
    private String startParkedDataNode(TimeValue budget) {
        ParkFirstApplyPlugin.arm();
        String node = internalCluster().startDataOnlyNode(
            Settings.builder()
                .put(ParkFirstApplyPlugin.PARK.getKey(), true)
                .put(Node.INITIAL_STATE_TIMEOUT_SETTING.getKey(), TimeValue.ZERO)
                .put(ExternalSourceSettings.WORKER_READY_TIMEOUT.getKey(), budget)
                .build()
        );
        ParkFirstApplyPlugin.awaitParked();
        assertFalse(parkedState(node).clusterRecovered());
        return node;
    }

    private static ClusterState parkedState(String node) {
        return internalCluster().getInstance(ClusterService.class, node).state();
    }

    private static MockLog.SeenEventExpectation waiting(String node) {
        return new MockLog.SeenEventExpectation(
            "wait on " + node,
            DISPATCH_LOGGER,
            Level.DEBUG,
            "waiting up to [*] for the cluster state before running [*] external splits on [" + node + "], session [*"
        );
    }
}
