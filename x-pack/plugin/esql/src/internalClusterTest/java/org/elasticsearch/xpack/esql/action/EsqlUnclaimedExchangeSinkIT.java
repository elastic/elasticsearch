/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.DriverTaskRunner;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeService.DrainSummary;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Tests that an exchange sink that no compute request will claim is removed from the data node at once, not by its inactive-sink
 * reaper.
 * <p>
 * The query is started on one node, acting as coordinator, against an index allocated on a separate data-only node.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class EsqlUnclaimedExchangeSinkIT extends AbstractPausableIntegTestCase {

    /** Long enough that within a test only an explicit close removes a sink that no compute request claimed. */
    static final TimeValue INACTIVE_SINKS_INTERVAL = TimeValue.timeValueMinutes(10);

    private static final String QUERY = "FROM test | STATS SUM(pause_me)";
    /** The action of the compute group task, see {@code ComputeService#createGroupTask}. */
    private static final String GROUP_TASK_ACTION = "esql_compute_group";

    private String coordinator;
    private String dataNode;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(InternalExchangePlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, INACTIVE_SINKS_INTERVAL)
            .build();
    }

    /**
     * Invoked once, from the base class' {@code @Before}, to create the test index.
     */
    @Override
    protected Settings.Builder testIndexSettings() {
        // the node the cluster starts with acts as coordinator, the index lives on a separate data node
        coordinator = internalCluster().getMasterName();
        dataNode = internalCluster().startDataOnlyNode();
        return super.testIndexSettings().put("index.routing.allocation.include._name", dataNode);
    }

    /**
     * Lets a query left paused by a failed assertion finish, so that the leak checks of the base class don't mask the failure.
     */
    @After
    public void releasePausedQuery() {
        scriptPermits.release(numberOfDocs());
    }

    /**
     * A query cancelled between the open and the creation of its compute group task leaves the target with a sink that no data node
     * request will claim. The coordinator removes it, so it does not stay until the inactive-sink reaper, and the drain of the target
     * does not wait for that.
     */
    public void testCancelBeforeGroupTaskRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(CancelPoint.BEFORE_GROUP_TASK);
    }

    /**
     * Without partial results the data node request is a child of the query's task, so once that task is cancelled the request is not
     * sent. Closing the exchange still reaches the target, because the closing request carries no parent task.
     */
    public void testCancelBeforeDataRequestRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(CancelPoint.BEFORE_DATA_REQUEST);
    }

    /**
     * The ban of the cancelled query reaches the target before the data node request does, so the target rejects the request before
     * its handler runs. Closing the exchange still reaches the target, because the closing request carries no parent task.
     */
    public void testDataRequestRejectedByBanRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(CancelPoint.DATA_REQUEST_BANNED);
    }

    /**
     * Where the query is when it is cancelled. In each case a target has opened the exchange, and no compute request task ever runs
     * there to finish the sink.
     */
    enum CancelPoint {
        /**
         * The reply to the open is held until the cancellation is in place, with partial results, so the group task is next. Where
         * the group task exists before the open, as on the external path, the reply is held until that task is cancelled too, so
         * that the data node request cannot be sent.
         */
        BEFORE_GROUP_TASK,
        /**
         * As {@link #BEFORE_GROUP_TASK}, with the ban held on the coordinator, so the group task is not cancelled with the query. The
         * data node request is then sent, and the sink ends through the exchange.
         */
        BEFORE_GROUP_TASK_WITHOUT_BAN,
        /** The reply to the open is held until the cancellation is in place, without partial results, so the compute request is next. */
        BEFORE_DATA_REQUEST,
        /** The compute request is held on the coordinator, after it was registered as a child request, until the target has the ban. */
        DATA_REQUEST_BANNED
    }

    private void assertCancelledQueryRemovesSink(CancelPoint cancelPoint) throws Exception {
        assertCancelledQueryRemovesSink(
            cancelPoint,
            client(coordinator),
            MockTransportService.getInstance(coordinator),
            Map.of(MockTransportService.getInstance(dataNode), internalCluster().getInstance(ExchangeService.class, dataNode)),
            ComputeService.DATA_ACTION_NAME,
            EsqlQueryRequest.syncEsqlQueryRequest(QUERY),
            true
        );
    }

    /**
     * Runs {@code request} through {@code client}, the client of the {@code coordinator}, and cancels the query at
     * {@code cancelPoint}, after one of the {@code targets} has opened its exchange. Asserts that the sink is then removed from the
     * target's {@link ExchangeService} although no {@code computeAction} request ever runs there, and that the query fails with the
     * cancellation. The targets must run with {@link #INACTIVE_SINKS_INTERVAL}, so that the reaper cannot be what removed the sink.
     */
    static void assertCancelledQueryRemovesSink(
        CancelPoint cancelPoint,
        Client client,
        MockTransportService coordinator,
        Map<MockTransportService, ExchangeService> targets,
        String computeAction,
        EsqlQueryRequest request
    ) throws Exception {
        assertCancelledQueryRemovesSink(cancelPoint, client, coordinator, targets, computeAction, request, false);
    }

    /**
     * As {@link #assertCancelledQueryRemovesSink(CancelPoint, Client, MockTransportService, Map, String, EsqlQueryRequest)}. With
     * {@code drained}, the targets also close admission once the exchange is open there, and the assertion covers their drain: that
     * of a target that holds a sink waits for the exchange, and all complete once the sink is removed. Only for exchanges that a drain
     * waits for, see {@link ExchangeService#closeAdmission}.
     */
    static void assertCancelledQueryRemovesSink(
        CancelPoint cancelPoint,
        Client client,
        MockTransportService coordinator,
        Map<MockTransportService, ExchangeService> targets,
        String computeAction,
        EsqlQueryRequest request,
        boolean drained
    ) throws Exception {
        assertCancelledQueryRemovesSink(cancelPoint, client, coordinator, targets, computeAction, request, drained, 1);
    }

    /**
     * As {@link #assertCancelledQueryRemovesSink(CancelPoint, Client, MockTransportService, Map, String, EsqlQueryRequest, boolean)},
     * cancelling once {@code opens} exchanges are open on the targets.
     */
    static void assertCancelledQueryRemovesSink(
        CancelPoint cancelPoint,
        Client client,
        MockTransportService coordinator,
        Map<MockTransportService, ExchangeService> targets,
        String computeAction,
        EsqlQueryRequest request,
        boolean drained,
        int opens
    ) throws Exception {
        boolean allowPartialResults = switch (cancelPoint) {
            // only a query with partial results creates a group task
            case BEFORE_GROUP_TASK, BEFORE_GROUP_TASK_WITHOUT_BAN -> true;
            case BEFORE_DATA_REQUEST -> false;
            case DATA_REQUEST_BANNED -> randomBoolean();
        };
        AtomicInteger computeRequestsOnTargets = countRequests(targets.keySet(), computeAction);

        // the sink exists once the reply to the open is ready
        CountDownLatch sinkOpened = new CountDownLatch(opens);
        SubscribableListener<Void> releaseOpenReply = new SubscribableListener<>();
        holdReplies(targets.keySet(), ExchangeService.OPEN_EXCHANGE_ACTION_NAME, sinkOpened, releaseOpenReply);
        if (cancelPoint == CancelPoint.DATA_REQUEST_BANNED) {
            releaseOpenReply.onResponse(null);
        }

        // createGroupTask only fails while the coordinator holds a ban on the query's task, and the coordinator only bans the task on
        // itself while a child request of the task to itself is outstanding. The coordinator's driver is such a request: holding its
        // reply keeps the ban in place.
        AtomicInteger driverRequests = countRequests(List.of(coordinator), DriverTaskRunner.ACTION_NAME);
        SubscribableListener<Void> releaseDriverReplies = new SubscribableListener<>();
        if (cancelPoint == CancelPoint.BEFORE_GROUP_TASK) {
            holdReplies(List.of(coordinator), DriverTaskRunner.ACTION_NAME, new CountDownLatch(1), releaseDriverReplies);
        } else {
            releaseDriverReplies.onResponse(null);
        }

        // without it the ban reaches the coordinator while its driver runs, and cancels the group task too
        SubscribableListener<Void> releaseBan = new SubscribableListener<>();
        if (cancelPoint == CancelPoint.BEFORE_GROUP_TASK_WITHOUT_BAN) {
            coordinator.addRequestHandlingBehavior(
                TaskCancellationService.BAN_PARENT_ACTION_NAME,
                (handler, banRequest, channel, task) -> releaseBan.addListener(ActionListener.running(() -> {
                    try {
                        handler.messageReceived(banRequest, channel, task);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }))
            );
        } else {
            releaseBan.onResponse(null);
        }

        CountDownLatch computeRequestHeld = new CountDownLatch(1);
        CountDownLatch releaseComputeRequest = new CountDownLatch(1);
        AtomicReference<TaskId> computeRequestParent = new AtomicReference<>();
        if (cancelPoint == CancelPoint.DATA_REQUEST_BANNED) {
            for (TransportService target : targets.keySet()) {
                coordinator.addSendBehavior(target, (connection, requestId, action, sent, options) -> {
                    if (action.equals(computeAction)) {
                        // the request is registered as a child of its parent task by now, so a cancellation bans that task here
                        computeRequestParent.set(sent.getParentTask());
                        computeRequestHeld.countDown();
                        safeAwait(releaseComputeRequest, TimeValue.timeValueSeconds(30));
                    }
                    connection.sendRequest(requestId, action, sent, options);
                });
            }
        }

        // The sink must be opened by a request of its own to be left unclaimed: by default the data node request creates it.
        request.pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(request.pragmas().getSettings())
                    .put(QueryPragmas.OPEN_EXCHANGE_BEFORE_DATA_REQUEST.getKey(), true)
                    .build()
            )
        );
        ActionFuture<EsqlQueryResponse> query = client.execute(EsqlQueryAction.INSTANCE, request.allowPartialResults(allowPartialResults));
        try {
            safeAwait(sinkOpened);
            if (cancelPoint == CancelPoint.DATA_REQUEST_BANNED) {
                safeAwait(computeRequestHeld);
            }
            if (cancelPoint == CancelPoint.BEFORE_GROUP_TASK) {
                assertBusy(() -> assertThat(driverRequests.get(), greaterThan(0)));
            }
            assertFalse("the sink is there before the query is cancelled", targets.values().stream().allMatch(ExchangeService::isEmpty));
            Map<ExchangeService, SubscribableListener<DrainSummary>> drains = new HashMap<>();
            if (drained) {
                targets.values().forEach(exchanges -> drains.put(exchanges, exchanges.closeAdmission()));
            }
            // a target that the open did not go to has nothing to wait for
            drains.forEach(
                (exchanges, drain) -> assertFalse(
                    "the admitted exchange holds the drain back",
                    exchanges.isEmpty() == false && drain.isDone()
                )
            );

            CancellableTask queryTask = coordinator.getTaskManager()
                .getCancellableTasks()
                .values()
                .stream()
                .filter(t -> EsqlQueryAction.NAME.equals(t.getAction()))
                .findFirst()
                .orElseThrow();
            TaskId queryTaskId = new TaskId(coordinator.getLocalNode().getId(), queryTask.getId());
            // completes once the bans are in place, so later where the ban is held
            ActionFuture<ListTasksResponse> cancelled = client.admin()
                .cluster()
                .prepareCancelTasks()
                .setTargetTaskId(queryTaskId)
                .execute();
            if (cancelPoint != CancelPoint.BEFORE_GROUP_TASK_WITHOUT_BAN) {
                cancelled.actionGet(30, TimeUnit.SECONDS);
            }
            assertBusy(() -> assertTrue(queryTask.isCancelled()));
            switch (cancelPoint) {
                case BEFORE_GROUP_TASK -> {
                    assertBusy(() -> assertTrue(coordinator.getTaskManager().getBannedTaskIds().contains(queryTaskId)));
                    // vacuous where the group task comes after the open
                    assertBusy(
                        () -> assertTrue(
                            coordinator.getTaskManager()
                                .getCancellableTasks()
                                .values()
                                .stream()
                                .filter(t -> GROUP_TASK_ACTION.equals(t.getAction()))
                                .allMatch(CancellableTask::isCancelled)
                        )
                    );
                    releaseOpenReply.onResponse(null);
                }
                case BEFORE_GROUP_TASK_WITHOUT_BAN -> {
                    assertTrue(
                        "the ban is held, so the group task is not cancelled",
                        coordinator.getTaskManager()
                            .getCancellableTasks()
                            .values()
                            .stream()
                            .filter(t -> GROUP_TASK_ACTION.equals(t.getAction()))
                            .noneMatch(CancellableTask::isCancelled)
                    );
                    releaseOpenReply.onResponse(null);
                }
                case BEFORE_DATA_REQUEST -> releaseOpenReply.onResponse(null);
                case DATA_REQUEST_BANNED -> {
                    assertBusy(
                        () -> assertTrue(
                            targets.keySet()
                                .stream()
                                .anyMatch(t -> t.getTaskManager().getBannedTaskIds().contains(computeRequestParent.get()))
                        )
                    );
                    releaseComputeRequest.countDown();
                }
            }

            // Within the assertBusy timeout, far less than the inactive-sink interval. The target answers the request that removes the
            // sink before it removes it, hence the wait.
            assertBusy(() -> targets.values().forEach(exchanges -> assertTrue(exchanges.toString(), exchanges.isEmpty())));
            drains.values().forEach(ESTestCase::safeAwait);
            if (cancelPoint == CancelPoint.BEFORE_GROUP_TASK_WITHOUT_BAN) {
                assertBusy(() -> assertThat("the data node request was sent", computeRequestsOnTargets.get(), equalTo(opens)));
                releaseBan.onResponse(null);
                cancelled.actionGet(30, TimeUnit.SECONDS);
            } else {
                assertThat("no compute request runs on a target", computeRequestsOnTargets.get(), equalTo(0));
            }
        } finally {
            // A failed assertion must not leave anything held: the query could not end, and the teardown would hang or fail on top.
            releaseOpenReply.onResponse(null);
            releaseDriverReplies.onResponse(null);
            releaseComputeRequest.countDown();
            releaseBan.onResponse(null);
        }
        Exception e = expectThrows(Exception.class, () -> query.actionGet(30, TimeUnit.SECONDS));
        assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, TaskCancelledException.class));
    }

    /**
     * Only a fetch is cancelled, not its query, before the data node request has claimed the sink. The sink is removed, and the data
     * node request that arrives afterwards fails with the cancellation. If it completed empty, as it does for an exchange that the
     * coordinator finished, the query would succeed without the rows of the shards.
     */
    public void testFetchCancelledAloneFailsLateDataRequest() throws Exception {
        boolean allowPartialResults = randomBoolean();
        TransportService dataNodeTransport = internalCluster().getInstance(TransportService.class, dataNode);
        ExchangeService dataNodeExchanges = internalCluster().getInstance(ExchangeService.class, dataNode);

        CountDownLatch dataRequestHeld = new CountDownLatch(1);
        CountDownLatch releaseDataRequest = new CountDownLatch(1);
        MockTransportService.getInstance(dataNode)
            .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                dataRequestHeld.countDown();
                safeAwait(releaseDataRequest, TimeValue.timeValueSeconds(30));
                handler.messageReceived(request, channel, task);
            });

        scriptPermits.drainPermits();
        scriptPermits.release(numberOfDocs());
        ActionFuture<EsqlQueryResponse> query = client(coordinator).execute(
            EsqlQueryAction.INSTANCE,
            EsqlQueryRequest.syncEsqlQueryRequest(QUERY).allowPartialResults(allowPartialResults)
        );
        try {
            safeAwait(dataRequestHeld);
            // the coordinator starts to fetch once it has sent the data node request
            var dataNodeTasks = dataNodeTransport.getTaskManager();
            AtomicReference<CancellableTask> fetch = new AtomicReference<>();
            assertBusy(() -> {
                fetch.set(
                    dataNodeTasks.getCancellableTasks()
                        .values()
                        .stream()
                        .filter(t -> ExchangeService.EXCHANGE_ACTION_NAME.equals(t.getAction()))
                        .findFirst()
                        .orElse(null)
                );
                assertNotNull(fetch.get());
            });
            dataNodeTasks.cancelTaskAndDescendants(fetch.get(), "test", false, ActionListener.noop());
            assertBusy(() -> assertTrue(dataNodeExchanges.isEmpty()));
        } finally {
            releaseDataRequest.countDown();
        }
        if (allowPartialResults) {
            try (EsqlQueryResponse response = safeGet(query)) {
                assertTrue("the shards of the data node are reported as failed", response.isPartial());
            }
        } else {
            Exception e = expectThrows(Exception.class, () -> query.actionGet(30, TimeUnit.SECONDS));
            assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, TaskCancelledException.class));
        }
    }

    /**
     * Counts the requests for the action that reach the handler of one of the nodes, which a request rejected at task registration
     * does not.
     */
    private static AtomicInteger countRequests(Collection<MockTransportService> nodes, String action) {
        AtomicInteger requests = new AtomicInteger();
        for (MockTransportService node : nodes) {
            node.addRequestHandlingBehavior(action, (handler, request, channel, task) -> {
                requests.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
        }
        return requests;
    }

    /**
     * Holds every reply of the nodes' handlers for the action until {@code release} completes, and counts {@code replyReady} down as
     * each one is ready. Nothing blocks while a reply is held.
     */
    static void holdReplies(
        Collection<MockTransportService> nodes,
        String action,
        CountDownLatch replyReady,
        SubscribableListener<Void> release
    ) {
        for (MockTransportService node : nodes) {
            node.addRequestHandlingBehavior(
                action,
                (handler, request, channel, task) -> handler.messageReceived(request, new TransportChannel() {
                    @Override
                    public String getProfileName() {
                        return channel.getProfileName();
                    }

                    @Override
                    public void sendResponse(TransportResponse response) {
                        response.mustIncRef();
                        replyReady.countDown();
                        release.addListener(ActionListener.running(() -> {
                            try {
                                channel.sendResponse(response);
                            } finally {
                                response.decRef();
                            }
                        }));
                    }

                    @Override
                    public void sendResponse(Exception exception) {
                        replyReady.countDown();
                        release.addListener(ActionListener.running(() -> channel.sendResponse(exception)));
                    }
                }, task)
            );
        }
    }
}
