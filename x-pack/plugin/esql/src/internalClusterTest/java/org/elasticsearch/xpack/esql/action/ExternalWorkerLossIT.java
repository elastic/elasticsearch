/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.admin.cluster.state.TransportAwaitClusterStateVersionAppliedAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.async.AsyncStopRequest;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.ExternalWorkerReadiness;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlAsyncTestUtils.deleteAsyncId;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * A walk of external splits whose workers are all gone takes a worker that the cluster gains, and waits for one, bounded by
 * {@code esql.external.worker_ready_timeout}, when there is none. Splits that no worker takes fail the query with a retryable 503.
 * <p>
 * The cluster has one data node, the only worker, and a coordinating-only coordinator, which is not a worker itself: on a cluster
 * with more workers a walk would extend onto another at once. The worker is lost by failing the coordinator's opens to it as not
 * connected. A replacement is held back by holding the coordinator's request that asks it to confirm its cluster state.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalWorkerLossIT extends AbstractExternalDataSourceIT {

    /** {@code DataNodeComputeHandler} is package-private in {@code ...esql.plugin}, so its logger is named by string. */
    static final String DISPATCH_LOGGER = "org.elasticsearch.xpack.esql.plugin.DataNodeComputeHandler";
    static final String READINESS_LOGGER = "org.elasticsearch.xpack.esql.plugin.ExternalWorkerReadiness";
    private static final String READINESS_ACTION = TransportAwaitClusterStateVersionAppliedAction.TYPE.name();
    private static final int FILES = 4;
    private static final int ROWS_PER_FILE = 10;
    private static final long ROWS = (long) FILES * ROWS_PER_FILE;
    private static final long ID_SUM = ROWS * (ROWS - 1) / 2;

    private String worker;
    private String coordinator;
    private String query;
    /** Set while the coordinator holds back the nodes that join, see {@link ReadinessHold}. */
    private ReadinessHold readinessHold;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // the async plugin wires up the async DELETE action the STOP test cleans up with
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EsqlAsyncActionIT.LocalStateEsqlAsync.class);
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @Before
    public void startCoordinatorAndDataset() throws Exception {
        worker = internalCluster().getMasterName();
        coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        query = scan("worker_loss");
    }

    @After
    public void releaseAndResetTimeout() {
        releaseReadiness();
        if (coordinator == null) {
            return;
        }
        MockTransportService.getInstance(coordinator).clearAllRules();
        updateClusterSettings(Settings.builder().putNull(ExternalSourceSettings.WORKER_READY_TIMEOUT.getKey()));
    }

    /**
     * The worker's open is held on the coordinator until a second data node has joined and is ready, and then fails as not
     * connected. The walk extends its route by that node at once, without a wait.
     */
    @TestLogging(value = DISPATCH_LOGGER + ":DEBUG", reason = "asserts the route was extended")
    public void testOnlyWorkerLostBeforeItsFirstOpenRunsOnItsReplacement() throws Exception {
        CountDownLatch openHeld = new CountDownLatch(1);
        CountDownLatch releaseOpen = new CountDownLatch(1);
        MockTransportService.getInstance(coordinator)
            .addSendBehavior(transport(worker), (connection, requestId, action, request, options) -> {
                if (action.equals(ExchangeService.OPEN_EXCHANGE_ACTION_NAME)) {
                    openHeld.countDown();
                    safeAwait(releaseOpen, TIMEOUT);
                    throw new NodeNotConnectedException(connection.getNode(), "simulated: the worker is gone");
                }
                connection.sendRequest(requestId, action, request, options);
            });
        try (var mockLog = MockLog.capture(DISPATCH_LOGGER)) {
            mockLog.addExpectation(routeExtended());
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(true));
            String replacement;
            try {
                safeAwait(openHeld, TIMEOUT);
                replacement = internalCluster().startDataOnlyNode();
                awaitReady(replacement);
            } finally {
                releaseOpen.countDown();
            }
            assertFullResult(future);
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * The open to the only worker fails as not connected and there is no other: the walk waits. A data node that joins with its
     * readiness held does not end the wait; once it is ready the query completes on it, full and not partial.
     */
    @TestLogging(value = READINESS_LOGGER + ":DEBUG", reason = "asserts the walk waited")
    public void testOnlyWorkerLostWaitsForItsReplacement() throws Exception {
        setWaitBudget(TimeValue.timeValueMinutes(1));
        loseWorker(worker);
        try (var mockLog = MockLog.capture(READINESS_LOGGER)) {
            mockLog.addExpectation(walkWaiting());
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(randomBoolean()));
            assertBusy(mockLog::assertAllExpectationsMatched);
            holdReadiness();
            String replacement = internalCluster().startDataOnlyNode();
            assertHeldBack(coordinator, replacement);
            assertFalse(future.isDone());
            releaseReadiness();
            awaitReady(replacement);
            assertFullResult(future);
        }
    }

    /** As {@link #testOnlyWorkerLostWaitsForItsReplacement}, and the replacement is lost too: the walk waits again for a third. */
    @TestLogging(value = READINESS_LOGGER + ":DEBUG", reason = "asserts the walk waited twice")
    public void testWalkWaitsTwice() throws Exception {
        setWaitBudget(TimeValue.timeValueMinutes(1));
        loseWorker(worker);
        AtomicInteger waits = new AtomicInteger();
        try (var mockLog = MockLog.capture(READINESS_LOGGER)) {
            mockLog.addExpectation(new MockLog.LoggingExpectation() {
                @Override
                public void match(LogEvent event) {
                    if (event.getLevel() == Level.DEBUG
                        && event.getMessage().getFormattedMessage().contains("external splits that no known worker took")
                        && event.getMessage().getFormattedMessage().startsWith("waiting up to")) {
                        waits.incrementAndGet();
                    }
                }

                @Override
                public void assertMatched() {}
            });
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(randomBoolean()));
            assertBusy(() -> assertThat(waits.get(), equalTo(1)));
            holdReadiness();
            String second = internalCluster().startDataOnlyNode();
            loseWorker(second);
            releaseReadiness();
            assertBusy(() -> assertThat(waits.get(), equalTo(2)));
            assertFalse(future.isDone());
            internalCluster().startDataOnlyNode();
            assertFullResult(future);
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** No replacement comes within the bound: the query fails with the retryable 503, which names the splits and the bound. */
    public void testWaitForAWorkerRunsOut() throws Exception {
        setWaitBudget(TimeValue.timeValueSeconds(1));
        loseWorker(worker);
        assertSplitsNotTaken(client(coordinator).execute(EsqlQueryAction.INSTANCE, request(randomBoolean())), "1s");
    }

    /** As {@link #testWaitForAWorkerRunsOut} with the bound at zero: the query fails at once, with the same 503. */
    public void testOnlyWorkerLostWithoutAWaitFails() throws Exception {
        setWaitBudget(TimeValue.ZERO);
        loseWorker(worker);
        long start = System.nanoTime();
        assertSplitsNotTaken(client(coordinator).execute(EsqlQueryAction.INSTANCE, request(randomBoolean())), "0s");
        assertThat(TimeValue.timeValueNanos(System.nanoTime() - start).seconds(), lessThan(TIMEOUT.seconds()));
    }

    /**
     * The worker's connection cannot be looked up at dispatch, which used to fail the query at once. The walk waits instead, and
     * the query completes once a data node joins. The worker is also the master, so only the dispatch's lookups fail, not the
     * coordinator's checks of its master, and the lookups are back before the node joins: the walk may run on either.
     */
    @TestLogging(value = READINESS_LOGGER + ":DEBUG", reason = "asserts the walk waited")
    public void testNoWorkerAtDispatchWaitsForOne() throws Exception {
        setWaitBudget(TimeValue.timeValueMinutes(1));
        AtomicBoolean unreachable = new AtomicBoolean(true);
        MockTransportService.getInstance(coordinator)
            .addGetConnectionBehavior(transport(worker).boundAddress().publishAddress(), (connectionManager, node) -> {
                if (unreachable.get()
                    && StackWalker.getInstance().walk(f -> f.anyMatch(e -> e.getClassName().startsWith(DISPATCH_LOGGER)))) {
                    throw new NodeNotConnectedException(node, "simulated: unreachable at dispatch");
                }
                return connectionManager.getConnection(node);
            });
        try (var mockLog = MockLog.capture(READINESS_LOGGER)) {
            mockLog.addExpectation(walkWaiting());
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(randomBoolean()));
            assertBusy(mockLog::assertAllExpectationsMatched);
            unreachable.set(false);
            internalCluster().startDataOnlyNode();
            assertFullResult(future);
        }
    }

    /**
     * The query is cancelled while a walk waits: it fails with the cancellation, well inside the bound. With partial results, and
     * the ban on the coordinator held, so that the group task is not cancelled with the query: the wait goes by the query's task.
     */
    @TestLogging(value = READINESS_LOGGER + ":DEBUG", reason = "asserts the walk waited")
    public void testWaitForAWorkerEndsOnCancellation() throws Exception {
        setWaitBudget(TimeValue.timeValueMinutes(5));
        loseWorker(worker);
        SubscribableListener<Void> releaseBan = new SubscribableListener<>();
        MockTransportService.getInstance(coordinator)
            .addRequestHandlingBehavior(
                TaskCancellationService.BAN_PARENT_ACTION_NAME,
                (handler, request, channel, task) -> releaseBan.addListener(
                    ActionListener.running(
                        () -> ActionListener.run(ActionListener.noop(), l -> handler.messageReceived(request, channel, task))
                    )
                )
            );
        try (var mockLog = MockLog.capture(READINESS_LOGGER)) {
            mockLog.addExpectation(walkWaiting());
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(true));
            assertBusy(mockLog::assertAllExpectationsMatched);
            TaskManager taskManager = internalCluster().getInstance(TransportService.class, coordinator).getTaskManager();
            CancellableTask queryTask = taskManager.getCancellableTasks()
                .values()
                .stream()
                .filter(t -> EsqlQueryAction.NAME.equals(t.getAction()))
                .findFirst()
                .orElseThrow();
            ActionFuture<ListTasksResponse> cancelled = client(coordinator).admin()
                .cluster()
                .prepareCancelTasks()
                .setTargetTaskId(new TaskId(internalCluster().clusterService(coordinator).localNode().getId(), queryTask.getId()))
                .execute();
            Exception e = expectThrows(Exception.class, () -> future.actionGet(TIMEOUT));
            assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, TaskCancelledException.class));
            // the cancellation completes once its bans are in place: the walk ended while the group task could not be cancelled yet
            assertFalse("the ban is still held", cancelled.isDone());
            releaseBan.onResponse(null);
            cancelled.actionGet(TIMEOUT);
        } finally {
            releaseBan.onResponse(null);
        }
    }

    /** An async query is stopped while a walk waits: it completes without a failure, well inside the bound. */
    @TestLogging(value = READINESS_LOGGER + ":DEBUG", reason = "asserts the walk waited")
    public void testWaitForAWorkerEndsWhenTheQueryNeedsNoMore() throws Exception {
        setWaitBudget(TimeValue.timeValueMinutes(5));
        loseWorker(worker);
        try (var mockLog = MockLog.capture(READINESS_LOGGER)) {
            mockLog.addExpectation(walkWaiting());
            EsqlQueryRequest async = EsqlQueryRequest.asyncEsqlQueryRequest(query);
            async.pragmas(pragmas());
            async.acceptedPragmaRisks(true);
            async.waitForCompletionTimeout(TimeValue.timeValueMillis(100));
            async.keepOnCompletion(true);
            String asyncId;
            try (EsqlQueryResponse running = client(coordinator).execute(EsqlQueryAction.INSTANCE, async).actionGet(TIMEOUT)) {
                assertTrue(running.isRunning());
                asyncId = running.asyncExecutionId().orElseThrow();
            }
            try {
                assertBusy(mockLog::assertAllExpectationsMatched);
                try (
                    EsqlQueryResponse stopped = client(coordinator).execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId))
                        .actionGet(TIMEOUT)
                ) {
                    assertFalse(stopped.isRunning());
                    assertTrue(stopped.isPartial());
                }
            } finally {
                deleteAsyncId(client(coordinator), asyncId);
            }
        }
    }

    /** Fails every open the coordinator sends to {@code node} as not connected. */
    static void loseWorker(String coordinator, String node) {
        MockTransportService.getInstance(coordinator)
            .addSendBehavior(transport(node), (connection, requestId, action, request, options) -> {
                if (action.equals(ExchangeService.OPEN_EXCHANGE_ACTION_NAME)) {
                    throw new NodeNotConnectedException(connection.getNode(), "simulated: the worker is gone");
                }
                connection.sendRequest(requestId, action, request, options);
            });
    }

    private void loseWorker(String node) {
        loseWorker(coordinator, node);
    }

    private void holdReadiness() {
        readinessHold = new ReadinessHold(coordinator);
    }

    private void releaseReadiness() {
        if (readinessHold != null) {
            readinessHold.release();
            readinessHold = null;
        }
    }

    /**
     * Holds the requests a coordinator sends to ask a node that joins to confirm its cluster state, until {@link #release}: such a
     * node stays held back by {@link ExternalWorkerReadiness}, and a walk does not see it.
     */
    static final class ReadinessHold {
        private final List<Runnable> held = new ArrayList<>();
        private boolean holding = true;

        ReadinessHold(String coordinator) {
            MockTransportService.getInstance(coordinator).addSendBehavior((connection, requestId, action, request, options) -> {
                if (action.startsWith(READINESS_ACTION)) {
                    synchronized (this) {
                        if (holding) {
                            request.mustIncRef();
                            held.add(() -> {
                                try {
                                    connection.sendRequest(requestId, action, request, options);
                                } catch (Exception e) {
                                    throw new AssertionError(e);
                                } finally {
                                    request.decRef();
                                }
                            });
                            return;
                        }
                    }
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }

        void release() {
            List<Runnable> toSend;
            synchronized (this) {
                holding = false;
                toSend = List.copyOf(held);
                held.clear();
            }
            toSend.forEach(Runnable::run);
        }
    }

    static void awaitReady(String coordinator, String node) throws Exception {
        String nodeId = internalCluster().clusterService(node).localNode().getId();
        assertBusy(() -> {
            var nodes = internalCluster().clusterService(coordinator).state().nodes();
            assertNotNull(internalCluster().getInstance(ExternalWorkerReadiness.class, coordinator).readyNodes(nodes).get(nodeId));
        });
    }

    /** Asserts that {@code node} has joined and that the coordinator does not count it as a worker yet. */
    static void assertHeldBack(String coordinator, String node) throws Exception {
        String nodeId = internalCluster().clusterService(node).localNode().getId();
        assertBusy(() -> assertNotNull("the node has joined", internalCluster().clusterService(coordinator).state().nodes().get(nodeId)));
        var nodes = internalCluster().clusterService(coordinator).state().nodes();
        assertNull(
            "the node is held back",
            internalCluster().getInstance(ExternalWorkerReadiness.class, coordinator).readyNodes(nodes).get(nodeId)
        );
    }

    private void awaitReady(String node) throws Exception {
        awaitReady(coordinator, node);
    }

    static void setWaitBudget(TimeValue budget) {
        updateClusterSettings(Settings.builder().put(ExternalSourceSettings.WORKER_READY_TIMEOUT.getKey(), budget));
    }

    private static MockLog.SeenEventExpectation walkWaiting() {
        return new MockLog.SeenEventExpectation(
            "the walk waits",
            READINESS_LOGGER,
            Level.DEBUG,
            "waiting up to [*] for an external worker to apply its cluster state before running [*] external splits that no known "
                + "worker took, session [*"
        );
    }

    private static MockLog.SeenEventExpectation routeExtended() {
        return new MockLog.SeenEventExpectation(
            "the route was extended",
            DISPATCH_LOGGER,
            Level.DEBUG,
            "extended the route of [*] external splits by [1] workers, session [*"
        );
    }

    private static void assertFullResult(ActionFuture<EsqlQueryResponse> future) {
        try (var response = future.actionGet(TIMEOUT)) {
            assertThat(response.isPartial(), equalTo(false));
            assertThat(getValuesList(response), equalTo(List.of(List.of(ROWS, ID_SUM))));
        }
    }

    static void assertSplitsNotTaken(ActionFuture<EsqlQueryResponse> future, String bound) {
        Exception e = expectThrows(Exception.class, () -> future.actionGet(TIMEOUT));
        assertThat(e.toString(), ExceptionsHelper.status(e), equalTo(RestStatus.SERVICE_UNAVAILABLE));
        assertTrue(e.toString(), ExternalException.hasCondition(e, ExternalException.Condition.WORKER_NOT_READY));
        assertThat(e.getMessage(), containsString("external splits; waited up to [" + bound + "] for one"));
        assertThat(e.getMessage(), containsString("no worker took ["));
    }

    private EsqlQueryRequest request(boolean allowPartialResults) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas());
        request.acceptedPragmaRisks(true);
        request.allowPartialResults(allowPartialResults);
        return request;
    }

    private static QueryPragmas pragmas() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
    }

    private String scan(String name) throws Exception {
        Path root = createTempDir().resolve(name);
        Files.createDirectories(root);
        for (int f = 0; f < FILES; f++) {
            StringBuilder body = new StringBuilder("id\n");
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                body.append(f * ROWS_PER_FILE + i).append('\n');
            }
            Files.writeString(root.resolve("part_" + f + ".csv"), body.toString(), StandardCharsets.UTF_8);
        }
        String dataset = registerDataset(name, StoragePath.fileUri(root) + "/*.csv", Map.of());
        // the sum forces a scan on the worker: a count alone can be answered from the metadata of the files
        return "FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id)";
    }

    static MockTransportService transport(String node) {
        return MockTransportService.getInstance(node);
    }
}
