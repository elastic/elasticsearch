/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlNodeShutdownIT.prepareForShutdownAsync;
import static org.elasticsearch.xpack.esql.action.EsqlNodeShutdownIT.shutdownServiceWithReadyHandler;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A worker that shuts down gracefully refuses the exchanges a coordinator opens for external splits once its admission is closed,
 * and waits for those it admitted before. The coordinator moves the splits to another worker and leaves the refusing one out.
 * <p>
 * A worker is drained through the shutdown service with a ready termination handler, as {@link EsqlNodeShutdownIT} does. Unless a
 * test says otherwise the coordinator is a coordinating-only node: a drained coordinator's opens to itself carry no kind, and a
 * test of the gate would pass without the gate.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalWorkerShutdownIT extends AbstractExternalDataSourceIT {

    private static final String REFUSED_OPENS = "es.esql.shutdown.data_federation.opens.refused.total";
    private static final int FILES = 4;
    private static final int ROWS_PER_FILE = 10;
    private static final long ROWS = (long) FILES * ROWS_PER_FILE;
    private static final long ID_SUM = ROWS * (ROWS - 1) / 2;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(TestTelemetryPlugin.class);
        plugins.add(InternalExchangePlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // so that the reaper cannot be what removes an exchange
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, EsqlUnclaimedExchangeSinkIT.INACTIVE_SINKS_INTERVAL)
            .build();
    }

    @After
    public void resetTimeout() {
        updateClusterSettings(Settings.builder().putNull(ExternalSourceSettings.WORKER_READY_TIMEOUT.getKey()));
    }

    /**
     * Of two workers one is drained before the query. Its open is refused, the splits run on the other, exactly once, and no data
     * node request reaches the drained worker. Its counter of refused opens equals the opens it got.
     */
    public void testRefusedFirstOpenIsReassigned() throws Exception {
        String drained = internalCluster().startDataOnlyNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("refused_first_open");
        drain(drained);
        AtomicInteger opens = countRequests(drained, ExchangeService.OPEN_EXCHANGE_ACTION_NAME);
        AtomicInteger dataRequests = countRequests(drained, ComputeService.DATA_ACTION_NAME);

        assertFullResult(client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query)));
        assertThat("the drained worker was assigned splits", opens.get(), greaterThan(0));
        assertThat(dataRequests.get(), equalTo(0));
        assertTrue(internalCluster().getInstance(ExchangeService.class, drained).isEmpty());
        assertThat(refusedOpens(drained), equalTo((long) opens.get()));
    }

    /**
     * Both workers are drained. Their opens are refused, and the splits run on a third data node that joins. Each refuser is opened
     * at most once per walk.
     */
    public void testEveryKnownWorkerRefusesAndAFreshOneRuns() throws Exception {
        ExternalWorkerLossIT.setWaitBudget(TimeValue.timeValueMinutes(1));
        String first = internalCluster().getMasterName();
        String second = internalCluster().startDataOnlyNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("every_worker_refuses");
        drain(first);
        drain(second);
        List<AtomicInteger> opens = List.of(
            countRequests(first, ExchangeService.OPEN_EXCHANGE_ACTION_NAME),
            countRequests(second, ExchangeService.OPEN_EXCHANGE_ACTION_NAME)
        );

        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query));
        assertBusy(() -> opens.forEach(o -> assertThat(o.get(), greaterThan(0))));
        internalCluster().startDataOnlyNode();
        assertFullResult(future);
        // two walks, one per worker
        opens.forEach(o -> assertThat(o.get(), lessThanOrEqualTo(2)));
        assertThat(refusedOpens(first) + refusedOpens(second), equalTo((long) (opens.get(0).get() + opens.get(1).get())));
    }

    /** The only worker is drained, and a replacement joins with its readiness held: the query waits, and then runs there. */
    public void testOnlyWorkerRefusesWhileItsReplacementIsHeldBack() throws Exception {
        ExternalWorkerLossIT.setWaitBudget(TimeValue.timeValueMinutes(1));
        String worker = internalCluster().getMasterName();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("only_worker_refuses");
        drain(worker);
        AtomicInteger opens = countRequests(worker, ExchangeService.OPEN_EXCHANGE_ACTION_NAME);

        ExternalWorkerLossIT.ReadinessHold hold = new ExternalWorkerLossIT.ReadinessHold(coordinator);
        try {
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query));
            assertBusy(() -> assertThat(opens.get(), equalTo(1)));
            String replacement = internalCluster().startDataOnlyNode();
            ExternalWorkerLossIT.assertHeldBack(coordinator, replacement);
            assertFalse(future.isDone());
            hold.release();
            ExternalWorkerLossIT.awaitReady(coordinator, replacement);
            assertFullResult(future);
        } finally {
            hold.release();
            MockTransportService.getInstance(coordinator).clearAllRules();
        }
        assertThat(refusedOpens(worker), equalTo(1L));
    }

    /** The same with the bound at zero and no replacement: the query fails at once, with the 503 of splits that no worker took. */
    public void testOnlyWorkerRefusesWithoutAWaitFails() throws Exception {
        ExternalWorkerLossIT.setWaitBudget(TimeValue.ZERO);
        String worker = internalCluster().getMasterName();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("only_worker_refuses_no_wait");
        drain(worker);

        ExternalWorkerLossIT.assertSplitsNotTaken(client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query)), "0s");
        assertThat(refusedOpens(worker), equalTo(1L));
    }

    /**
     * The one data node coordinates and is drained first. A {@code STATS} over several files is assigned to the node itself, whose
     * open to itself carries no kind: the query completes, and nothing is refused.
     */
    public void testScanOnTheDrainingCoordinatorIsAdmitted() throws Exception {
        String node = internalCluster().getMasterName();
        String query = scan("draining_coordinator");
        drain(node);
        AtomicInteger opens = countRequests(node, ExchangeService.OPEN_EXCHANGE_ACTION_NAME);

        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.profile(true);
        assertFullResult(client(node).execute(EsqlQueryAction.INSTANCE, request));
        assertThat("the scan was assigned to the node itself", opens.get(), equalTo(1));
        assertThat(refusedOpens(node), equalTo(0L));
    }

    /**
     * An exchange admitted before the cutoff holds the drain: the open's reply is held, the drain stays pending, the data node
     * request that follows the cutoff still runs, and the query and then the drain complete.
     */
    public void testDrainWaitsForDataFederationExchangeAdmittedBeforeCutoff() throws Exception {
        String worker = internalCluster().getMasterName();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("admitted_before_cutoff");
        CountDownLatch openAdmitted = new CountDownLatch(1);
        SubscribableListener<Void> releaseOpenReply = new SubscribableListener<>();
        EsqlUnclaimedExchangeSinkIT.holdReplies(
            List.of(MockTransportService.getInstance(worker)),
            ExchangeService.OPEN_EXCHANGE_ACTION_NAME,
            openAdmitted,
            releaseOpenReply
        );
        AtomicInteger dataRequests = countRequests(worker, ComputeService.DATA_ACTION_NAME);
        ExchangeService exchangeService = internalCluster().getInstance(ExchangeService.class, worker);
        try {
            ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query));
            safeAwait(openAdmitted);
            PlainActionFuture<Void> shutdown = prepareForShutdownAsync(shutdownServiceWithReadyHandler(worker), worker);
            assertBusy(() -> assertTrue(exchangeService.isAdmissionClosed()));
            expectThrows(TimeoutException.class, () -> shutdown.get(1, TimeUnit.SECONDS));

            releaseOpenReply.onResponse(null);
            assertFullResult(future);
            assertThat("the data node request that followed the cutoff ran", dataRequests.get(), equalTo(1));
            safeGet(shutdown);
            assertThat(refusedOpens(worker), equalTo(0L));
        } finally {
            releaseOpenReply.onResponse(null);
        }
    }

    /**
     * A node that coordinates a scan placed on itself closes admission while the scan runs: the open to itself was not recorded, so
     * the drain completes at once.
     */
    public void testDrainDoesNotWaitForAScanOnTheNodeItself() throws Exception {
        String node = internalCluster().getMasterName();
        String query = scan("scan_on_itself");
        CountDownLatch openAdmitted = new CountDownLatch(1);
        SubscribableListener<Void> releaseOpenReply = new SubscribableListener<>();
        EsqlUnclaimedExchangeSinkIT.holdReplies(
            List.of(MockTransportService.getInstance(node)),
            ExchangeService.OPEN_EXCHANGE_ACTION_NAME,
            openAdmitted,
            releaseOpenReply
        );
        ExchangeService exchangeService = internalCluster().getInstance(ExchangeService.class, node);
        try {
            ActionFuture<EsqlQueryResponse> future = client(node).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query));
            safeAwait(openAdmitted);
            assertFalse("the exchange is open", exchangeService.isEmpty());
            assertTrue("the open to the node itself was not recorded", exchangeService.closeAdmission().isDone());
            releaseOpenReply.onResponse(null);
            assertFullResult(future);
        } finally {
            releaseOpenReply.onResponse(null);
        }
    }

    /**
     * The connection to a worker drops while the worker admits an open, so that the coordinator never hears of the exchange. The
     * splits run on the other worker, exactly once. The worker that lost the connection removes the exchange as it sees the
     * connection closed, so that its drain does not wait for the reaper.
     */
    public void testAdmittedOpenWhoseReplyIsLostDoesNotHoldTheDrain() throws Exception {
        String lost = internalCluster().startDataOnlyNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        String query = scan("lost_open_reply");
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        MockTransportService lostTransport = MockTransportService.getInstance(lost);
        AtomicInteger admitted = new AtomicInteger();
        lostTransport.addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            coordinatorTransport.disconnectFromNode(lostTransport.getLocalNode());
            // a refusal would throw
            handler.messageReceived(request, channel, task);
            admitted.incrementAndGet();
        });
        AtomicInteger dataRequests = countRequests(lost, ComputeService.DATA_ACTION_NAME);

        assertFullResult(client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query)));
        ExchangeService exchangeService = internalCluster().getInstance(ExchangeService.class, lost);
        assertBusy(() -> {
            assertThat("the worker was assigned splits, and admitted their open", admitted.get(), equalTo(1));
            assertTrue(exchangeService.isEmpty());
        });
        assertThat(dataRequests.get(), equalTo(0));
        drain(lost);
        assertThat(refusedOpens(lost), equalTo(0L));
    }

    /** Closes admission on {@code node} as a graceful shutdown does, and waits until the drain is over: no admitted exchange is left. */
    private static void drain(String node) {
        safeGet(prepareForShutdownAsync(shutdownServiceWithReadyHandler(node), node));
        assertTrue(internalCluster().getInstance(ExchangeService.class, node).isAdmissionClosed());
    }

    private static AtomicInteger countRequests(String node, String action) {
        AtomicInteger requests = new AtomicInteger();
        MockTransportService.getInstance(node).addRequestHandlingBehavior(action, (handler, request, channel, task) -> {
            requests.incrementAndGet();
            handler.messageReceived(request, channel, task);
        });
        return requests;
    }

    private static long refusedOpens(String node) {
        TestTelemetryPlugin telemetry = internalCluster().getInstance(PluginsService.class, node)
            .filterPlugins(TestTelemetryPlugin.class)
            .findFirst()
            .orElseThrow();
        telemetry.collect();
        List<Measurement> measurements = telemetry.getLongAsyncCounterMeasurement(REFUSED_OPENS);
        assertFalse("the counter is registered", measurements.isEmpty());
        return measurements.getLast().getLong();
    }

    private static void assertFullResult(ActionFuture<EsqlQueryResponse> future) {
        try (var response = future.actionGet(TIMEOUT)) {
            assertThat(response.isPartial(), equalTo(false));
            assertThat(getValuesList(response), equalTo(List.of(List.of(ROWS, ID_SUM))));
        }
    }

    private static EsqlQueryRequest request(String query) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
        request.acceptedPragmaRisks(true);
        request.allowPartialResults(randomBoolean());
        return request;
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
}
