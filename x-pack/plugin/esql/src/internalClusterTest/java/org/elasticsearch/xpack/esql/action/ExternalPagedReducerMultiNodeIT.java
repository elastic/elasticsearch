/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.NextExternalSplitsRequest;
import org.elasticsearch.xpack.esql.plugin.NextExternalSplitsResponse;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Multi-node work-stealing pull reducers: coordinator owns the paged
 * {@code ExternalSliceQueue} inside an {@code ExternalSplitBroker}, workers keep a single
 * reduction pipeline across pulled batches, parked pull RPCs cancel cleanly, and post-send
 * worker loss fails the query cleanly without silent data loss.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 3, numClientNodes = 1, supportsDedicatedMasters = false)
public class ExternalPagedReducerMultiNodeIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 9;
    private static final int ROWS_PER_FILE = 4;
    private static final int PAGE_SIZE = 3;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class, ParquetDataSourcePlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            )
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    @After
    public void cleanup() {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        if (CountingStorageProvider.resumeRelease() != null) {
            CountingStorageProvider.resumeRelease().countDown();
        }
        CountingStorageProvider.reset();
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().putNull(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey()))
            .get();
    }

    public void testThreeNodePullWhilePageTwoParked() throws Exception {
        String dataset = registerCsvDataset("pull_parked", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();

        String q = "FROM " + dataset + " | WHERE id >= 0 | STATS c = COUNT(*), s = SUM(id)";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        request.profile(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        List<List<Object>> pagedRows;
        EsqlQueryProfile profile;
        try {
            assertTrue("Page 2 LIST must be requested", CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            assertBusy(
                () -> assertThat(
                    "workers must read Page 1 splits while Page 2 LIST is parked",
                    CountingStorageProvider.pathsRead().size(),
                    greaterThanOrEqualTo(PAGE_SIZE)
                )
            );
            assertFalse("query cannot complete while Page 2 LIST is parked", future.isDone());
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            try (EsqlQueryResponse response = future.awaitResponse(60, TimeUnit.SECONDS)) {
                pagedRows = getValuesList(response);
                assertThat(CountingStorageProvider.listingPages(), greaterThan(1L));
                profile = response.getExecutionInfo().queryProfile();
                assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER, profile.externalListingMode());
                assertThat(profile.externalListingRefillPages(), greaterThan(0));
                Set<String> workerNodes = externalScanNodeNames(response);
                assertThat("all 3 data nodes should participate in multi-node paged STATS", workerNodes.size(), equalTo(3));
            }
        } catch (Throwable t) {
            settleCancelled(future, CountingStorageProvider.resumeRelease());
            throw t;
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }

        try (EsqlQueryResponse eager = queryWithProfile(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
            EsqlQueryProfile eagerProfile = eager.getExecutionInfo().queryProfile();
            assertEquals(EsqlQueryProfile.ExternalListingMode.EAGER, eagerProfile.externalListingMode());
            assertEquals(0, eagerProfile.externalListingRefillPages());
            assertEquals(0, eagerProfile.externalListingEmptyWaits());
            assertThat(profile.filesScanned(), equalTo(eagerProfile.filesScanned()));
            assertThat(profile.splitsScanned(), equalTo(eagerProfile.splitsScanned()));
            assertThat(profile.bytesPlanned(), equalTo(eagerProfile.bytesPlanned()));
        }
    }

    public void testHighCardinalityStatsBySinglePartialFlushPerWorker() throws Exception {
        String dataset = registerCsvDataset("high_card_stats_by", FILES, 10, 50);
        String coordinator = coordinatorNode();

        String q = "FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id) BY grp | SORT grp";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> pagedRows;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(2))) {
            pagedRows = getValuesList(response);
            assertThat(CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
            Set<String> workerNodes = externalScanNodeNames(response);
            assertThat(workerNodes.size(), equalTo(3));
            assertThat(externalScanStatuses(response).size(), equalTo(3 * 2));
        }

        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    public void testLimitByMultiNodeEqualsEager() throws Exception {
        String dataset = registerCsvDataset("limit_by_multi", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();

        String q = "FROM " + dataset + " | LIMIT 2 BY grp | STATS c = COUNT(*) BY grp | SORT grp";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> pagedRows;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
            pagedRows = getValuesList(response);
            assertThat(CountingStorageProvider.listingPages(), greaterThan(1L));
            assertThat(externalScanNodeNames(response).size(), equalTo(3));
        }

        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    /**
     * With 12 files (2 per page) across 3 workers ({@code lowWater=3}) and
     * {@code esql.external.max_discovered_files=4}, eager discovery trips the cap while multi-node
     * paged STATS keeps active pages bounded to &lt;= 2 (and resident pages &lt;= 3) across all
     * 3 data nodes and matches eager results with zero leaked breaker bytes.
     */
    public void testExceedingMaxDiscoveredFilesFailsEagerAndSucceedsMultiNodePaged() throws Exception {
        int totalFiles = 12;
        String dataset = registerCsvDataset("max_discovered_multi", totalFiles, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        String q = "FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id) BY grp | SORT grp";
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 4))
            .get();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        Exception eagerFailure = expectThrows(Exception.class, () -> {
            try (var ignored = query(coordinator, q, eagerPragmas())) {
                fail("eager discovery of 12 files must exceed max_discovered_files=4");
            }
        });
        assertThat(ExceptionsHelper.unwrapCause(eagerFailure).getMessage(), containsString("esql.external.max_discovered_files"));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> pagedRows;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
            pagedRows = getValuesList(response);
            assertThat(CountingStorageProvider.listingPages(), equalTo(6L));
            assertThat("all 3 data nodes should execute multi-node paged STATS", externalScanNodeNames(response).size(), equalTo(3));
        }
        awaitRequestBreakerZero(coordinator);

        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().putNull(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey()))
            .get();
        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    /**
     * Recursive multi-folder {@code logs/}{@code **}{@code /*.csv} with 4 folders x 3 files (12
     * files, {@code listPageSize=2}) and {@code esql.external.max_discovered_files=4}: strict
     * residency disables {@code SlotListingCoordinator} speculative look-ahead so all 3 data nodes
     * finish with exact parity against eager discovery and zero leaked breaker bytes.
     */
    public void testRecursiveGlobMultiNodePagedRespectsMaxDiscoveredFiles() throws Exception {
        String dataset = registerRecursiveCsvDataset("recursive_max_discovered_multi", 4, 3, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        String q = "FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id) BY grp | SORT grp";
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 4))
            .get();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        Exception eagerFailure = expectThrows(Exception.class, () -> {
            try (var ignored = query(coordinator, q, eagerPragmas())) {
                fail("eager discovery of 12 recursive files must exceed max_discovered_files=4");
            }
        });
        assertThat(ExceptionsHelper.unwrapCause(eagerFailure).getMessage(), containsString("esql.external.max_discovered_files"));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> pagedRows;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
            pagedRows = getValuesList(response);
            assertThat(CountingStorageProvider.listingPages(), greaterThan(1L));
            assertThat(
                "all 3 data nodes should execute recursive multi-node paged STATS",
                externalScanNodeNames(response).size(),
                equalTo(3)
            );
        }
        awaitRequestBreakerZero(coordinator);

        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().putNull(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey()))
            .get();
        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    /**
     * Cancelling while Page 2 LIST is parked settles genuinely parked {@code NextExternalSplitsRequest}
     * RPCs immediately with {@link TaskCancelledException}, closes the broker, and leaks zero tasks or breaker bytes.
     */
    public void testCancelMidPullDoesNotLeak() throws Exception {
        String dataset = registerCsvDataset("cancel_mid_pull", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        CountDownLatch parkedPullArrived = new CountDownLatch(1);
        CountDownLatch parkedPullCancelled = new CountDownLatch(1);
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        coordinatorTransport.addRequestHandlingBehavior(
            ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            (handler, request, channel, task) -> {
                if (CountingStorageProvider.resumeArrived().getCount() == 0) {
                    AtomicBoolean responded = new AtomicBoolean();
                    handler.messageReceived(request, new TransportChannel() {
                        @Override
                        public String getProfileName() {
                            return channel.getProfileName();
                        }

                        @Override
                        public TransportVersion getVersion() {
                            return channel.getVersion();
                        }

                        @Override
                        public void sendResponse(TransportResponse response) {
                            responded.set(true);
                            channel.sendResponse(response);
                        }

                        @Override
                        public void sendResponse(TransportResponse response, CircuitBreaker breaker) {
                            responded.set(true);
                            channel.sendResponse(response, breaker);
                        }

                        @Override
                        public void sendResponse(Exception exception) {
                            responded.set(true);
                            if (ExceptionsHelper.unwrap(exception, TaskCancelledException.class) != null) {
                                parkedPullCancelled.countDown();
                            }
                            channel.sendResponse(exception);
                        }
                    }, task);
                    if (responded.get() == false) {
                        parkedPullArrived.countDown();
                    }
                    return;
                }
                handler.messageReceived(request, channel, task);
            }
        );

        String marker = "multi_node_paged_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | STATS c = COUNT(*) BY grp";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            assertTrue("a pull RPC must park on the broker while Page 2 LIST is held", parkedPullArrived.await(30, TimeUnit.SECONDS));
            cancelQuery(coordinator, marker);
            assertTrue(
                "parked NextExternalSplitsRequest must cancel before Page 2 LIST is released",
                parkedPullCancelled.await(30, TimeUnit.SECONDS)
            );
            CountingStorageProvider.resumeRelease().countDown();
            Exception thrown = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(60, TimeUnit.SECONDS)) {
                    fail("cancel must fail the multi-node STATS query parked on refill");
                }
            });
            assertThat(ExceptionsHelper.unwrap(thrown, TaskCancelledException.class), notNullValue());
            assertBusy(() -> {
                long leftover = internalCluster().getInstance(TransportService.class, coordinator)
                    .getTaskManager()
                    .getCancellableTasks()
                    .values()
                    .stream()
                    .filter(EsqlQueryTask.class::isInstance)
                    .count();
                assertThat("cancelled multi-node STATS refill must not leak query task", leftover, equalTo(0L));
            });
            awaitRequestBreakerZero(coordinator);
        } finally {
            settleCancelled(future, CountingStorageProvider.resumeRelease());
        }
    }

    /**
     * Cancelling a single parked {@code NextExternalSplitsRequest} task via {@link TransportCancelTasksAction}
     * fails only that pull RPC immediately while Page 2 LIST and the real query complete cleanly.
     */
    public void testCancelSingleParkedPullTaskLeavesSharedRefillAlive() throws Exception {
        String dataset = registerCsvDataset("cancel_single_pull", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        String worker = pickNonCoordinatorNonMaster(internalCluster().getNodeNames(), coordinator);
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        AtomicReference<String> sessionIdRef = new AtomicReference<>();
        CountDownLatch workerPullParked = new CountDownLatch(1);
        CountDownLatch probeParked = new CountDownLatch(1);
        AtomicReference<CancellableTask> probeTaskRef = new AtomicReference<>();
        String probeHop = "probe-cancel-hop";

        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        coordinatorTransport.addRequestHandlingBehavior(
            ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            (handler, request, channel, task) -> {
                NextExternalSplitsRequest pullReq = (NextExternalSplitsRequest) request;
                if (probeHop.equals(pullReq.hopSessionId())) {
                    probeTaskRef.set((CancellableTask) task);
                    AtomicBoolean responded = new AtomicBoolean();
                    handler.messageReceived(request, trackingChannel(channel, responded), task);
                    if (responded.get() == false) {
                        probeParked.countDown();
                    }
                    return;
                }
                if (CountingStorageProvider.resumeArrived().getCount() == 0) {
                    sessionIdRef.compareAndSet(null, pullReq.sessionId());
                    AtomicBoolean responded = new AtomicBoolean();
                    handler.messageReceived(request, trackingChannel(channel, responded), task);
                    if (responded.get() == false) {
                        workerPullParked.countDown();
                    }
                    return;
                }
                handler.messageReceived(request, channel, task);
            }
        );

        String q = "FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id) BY grp | SORT grp";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        List<List<Object>> pagedRows;
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            assertTrue("worker pull must park on Page 2 LIST", workerPullParked.await(30, TimeUnit.SECONDS));

            TransportService workerTransport = internalCluster().getInstance(TransportService.class, worker);
            PlainActionFuture<NextExternalSplitsResponse> probeFuture = new PlainActionFuture<>();
            workerTransport.sendRequest(
                coordinatorTransport.getLocalNode(),
                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                new NextExternalSplitsRequest(sessionIdRef.get(), probeHop, 1),
                TransportRequestOptions.EMPTY,
                new ActionListenerResponseHandler<>(
                    probeFuture,
                    NextExternalSplitsResponse::new,
                    workerTransport.getThreadPool().executor(ThreadPool.Names.GENERIC)
                )
            );
            assertTrue("probe pull must park on broker", probeParked.await(30, TimeUnit.SECONDS));

            CancellableTask probeTask = probeTaskRef.get();
            assertThat(probeTask, notNullValue());
            CancelTasksRequest cancelProbe = new CancelTasksRequest().setTargetTaskId(
                new TaskId(coordinatorTransport.getLocalNode().getId(), probeTask.getId())
            ).setReason("cancel single probe pull");
            cancelProbe.setWaitForCompletion(false);
            client(coordinator).admin().cluster().execute(TransportCancelTasksAction.TYPE, cancelProbe).actionGet(30, TimeUnit.SECONDS);

            Exception probeError = expectThrows(Exception.class, () -> probeFuture.actionGet(30, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.unwrap(probeError, TaskCancelledException.class), notNullValue());
            assertFalse("query must still await Page 2 LIST after probe cancellation", future.isDone());

            CountingStorageProvider.resumeRelease().countDown();
            try (EsqlQueryResponse response = future.awaitResponse(60, TimeUnit.SECONDS)) {
                pagedRows = getValuesList(response);
            }
        } catch (Throwable t) {
            settleCancelled(future, CountingStorageProvider.resumeRelease(), workerPullParked, probeParked);
            throw t;
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }

        awaitRequestBreakerZero(coordinator);
        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    public void testTopNMultiNodeEqualsEager() throws Exception {
        String dataset = registerCsvDataset("topn_paged_multi", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        List<String> queries = List.of(
            "FROM " + dataset + " | SORT id | LIMIT 5",
            "FROM " + dataset + " | SORT id DESC | LIMIT 5",
            "FROM " + dataset + " | SORT id | LIMIT 100",
            "FROM " + dataset + " | WHERE id < 0 | SORT id | LIMIT 5",
            // Ties on grp broken deterministically by secondary sort key id DESC.
            "FROM " + dataset + " | SORT grp, id DESC | LIMIT 7"
        );
        for (int i = 0; i < queries.size(); i++) {
            String q = queries.get(i);
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(PAGE_SIZE);
            List<List<Object>> pagedRows;
            try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
                pagedRows = getValuesList(response);
                if (i == 0) {
                    assertThat(
                        "cold multi-node TopN must page listings for [" + q + "]",
                        CountingStorageProvider.listingPages(),
                        equalTo((long) FILES / PAGE_SIZE)
                    );
                } else {
                    assertThat(
                        "warm repeat TopN must pay 0 LIST passes for [" + q + "]",
                        CountingStorageProvider.listingPasses(),
                        equalTo(0L)
                    );
                    assertThat(
                        "warm repeat TopN must pay 0 LIST pages for [" + q + "]",
                        CountingStorageProvider.listingPages(),
                        equalTo(0L)
                    );
                }
                assertThat(
                    "all 3 data nodes should participate in multi-node paged TopN for [" + q + "]",
                    externalScanNodeNames(response).size(),
                    equalTo(3)
                );
            }
            awaitRequestBreakerZero(coordinator);

            try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
                assertThat("TopN parity failed for [" + q + "]", pagedRows, equalTo(getValuesList(eager)));
            }
        }

        // Bounded residency: 12 files / pageSize=2 passes with max_discovered_files=4 while eager fails.
        String capDataset = registerCsvDataset("topn_max_discovered_multi", 12, ROWS_PER_FILE, 3);
        String capQuery = "FROM " + capDataset + " | SORT id DESC | LIMIT 5";
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 4))
            .get();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        Exception eagerFailure = expectThrows(Exception.class, () -> {
            try (var ignored = query(coordinator, capQuery, eagerPragmas())) {
                fail("eager discovery of 12 files must exceed max_discovered_files=4");
            }
        });
        assertThat(ExceptionsHelper.unwrapCause(eagerFailure).getMessage(), containsString("esql.external.max_discovered_files"));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> capPagedRows;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, capQuery, pagedReducers(1))) {
            capPagedRows = getValuesList(response);
            assertThat(CountingStorageProvider.listingPages(), equalTo(6L));
            assertThat(externalScanNodeNames(response).size(), equalTo(3));
        }
        awaitRequestBreakerZero(coordinator);

        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setTransientSettings(Settings.builder().putNull(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey()))
            .get();
        try (EsqlQueryResponse eager = query(coordinator, capQuery, eagerPragmas())) {
            assertThat(capPagedRows, equalTo(getValuesList(eager)));
        }
    }

    public void testParquetTopNMultiNodeColdAndWarmEqualsEager() throws Exception {
        String dataset = registerParquetWideDataset("topn_pq_multi", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        // Exercises single-key NumericTopN + deferred field extraction (>= 3 non-sort columns),
        // multi-key ties with secondary sort, LIMIT > rows, and empty result on cold + warm listings.
        List<String> queries = List.of(
            "FROM " + dataset + " | SORT id DESC | LIMIT 5",
            "FROM " + dataset + " | SORT val ASC, id DESC | LIMIT 7",
            "FROM " + dataset + " | SORT id | LIMIT 100",
            "FROM " + dataset + " | WHERE id < 0 | SORT id | LIMIT 5"
        );
        for (int i = 0; i < queries.size(); i++) {
            String q = queries.get(i);
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(PAGE_SIZE);
            List<List<Object>> coldPagedRows;
            try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
                coldPagedRows = getValuesList(response);
                if (i == 0) {
                    assertThat(
                        "cold multi-node Parquet TopN must page listings",
                        CountingStorageProvider.listingPages(),
                        equalTo((long) FILES / PAGE_SIZE)
                    );
                } else {
                    assertThat("warm repeat Parquet TopN must pay 0 LIST passes", CountingStorageProvider.listingPasses(), equalTo(0L));
                    assertThat("warm repeat Parquet TopN must pay 0 LIST pages", CountingStorageProvider.listingPages(), equalTo(0L));
                }
                if (q.contains("WHERE id < 0") == false) {
                    assertThat(externalScanNodeNames(response).size(), equalTo(3));
                }
            }
            awaitRequestBreakerZero(coordinator);

            try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
                assertThat("Parquet TopN parity failed for [" + q + "]", coldPagedRows, equalTo(getValuesList(eager)));
            }
        }
    }

    public void testTopNByMultiNodeEqualsEager() throws Exception {
        String csvDataset = registerCsvDataset("topn_by_csv_multi", FILES, ROWS_PER_FILE, 3);
        String pqDataset = registerParquetWideDataset("topn_by_pq_multi", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        for (String[] spec : List.of(
            new String[] { csvDataset, "FROM " + csvDataset + " | SORT grp, id DESC | LIMIT 2 BY grp | SORT grp, id DESC", "cold" },
            new String[] { csvDataset, "FROM " + csvDataset + " | WHERE id < 0 | SORT id | LIMIT 2 BY grp", "warm" },
            new String[] { pqDataset, "FROM " + pqDataset + " | SORT val, id DESC | LIMIT 2 BY val | SORT val, id DESC", "cold" },
            new String[] { pqDataset, "FROM " + pqDataset + " | SORT val, id | LIMIT 100 BY val | SORT val, id", "warm" }
        )) {
            String q = spec[1];
            boolean expectCold = "cold".equals(spec[2]);
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(PAGE_SIZE);
            List<List<Object>> pagedRows;
            try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(1))) {
                pagedRows = getValuesList(response);
                if (expectCold) {
                    assertThat(CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
                } else {
                    assertThat(CountingStorageProvider.listingPasses(), equalTo(0L));
                    assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
                }
                assertThat(externalScanNodeNames(response).size(), equalTo(3));
            }
            awaitRequestBreakerZero(coordinator);

            try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
                assertThat("TopNBy parity failed for [" + q + "]", pagedRows, equalTo(getValuesList(eager)));
            }
        }
    }

    public void testTopNCancelMidPullDoesNotLeak() throws Exception {
        String dataset = registerCsvDataset("topn_cancel_mid_pull", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        CountDownLatch parkedPullArrived = new CountDownLatch(1);
        CountDownLatch parkedPullCancelled = new CountDownLatch(1);
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        coordinatorTransport.addRequestHandlingBehavior(
            ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            (handler, request, channel, task) -> {
                if (CountingStorageProvider.resumeArrived().getCount() == 0) {
                    AtomicBoolean responded = new AtomicBoolean();
                    handler.messageReceived(request, new TransportChannel() {
                        @Override
                        public String getProfileName() {
                            return channel.getProfileName();
                        }

                        @Override
                        public TransportVersion getVersion() {
                            return channel.getVersion();
                        }

                        @Override
                        public void sendResponse(TransportResponse response) {
                            responded.set(true);
                            channel.sendResponse(response);
                        }

                        @Override
                        public void sendResponse(TransportResponse response, CircuitBreaker breaker) {
                            responded.set(true);
                            channel.sendResponse(response, breaker);
                        }

                        @Override
                        public void sendResponse(Exception exception) {
                            responded.set(true);
                            if (ExceptionsHelper.unwrap(exception, TaskCancelledException.class) != null) {
                                parkedPullCancelled.countDown();
                            }
                            channel.sendResponse(exception);
                        }
                    }, task);
                    if (responded.get() == false) {
                        parkedPullArrived.countDown();
                    }
                    return;
                }
                handler.messageReceived(request, channel, task);
            }
        );

        String marker = "multi_node_topn_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | SORT id DESC | LIMIT 5";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            assertTrue("a pull RPC must park on the broker while Page 2 LIST is held", parkedPullArrived.await(30, TimeUnit.SECONDS));
            cancelQuery(coordinator, marker);
            assertTrue(
                "parked NextExternalSplitsRequest must cancel before Page 2 LIST is released",
                parkedPullCancelled.await(30, TimeUnit.SECONDS)
            );
            CountingStorageProvider.resumeRelease().countDown();
            Exception thrown = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(60, TimeUnit.SECONDS)) {
                    fail("cancel must fail the multi-node TopN query parked on refill");
                }
            });
            assertThat(ExceptionsHelper.unwrap(thrown, TaskCancelledException.class), notNullValue());
            assertBusy(() -> {
                long leftover = internalCluster().getInstance(TransportService.class, coordinator)
                    .getTaskManager()
                    .getCancellableTasks()
                    .values()
                    .stream()
                    .filter(EsqlQueryTask.class::isInstance)
                    .count();
                assertThat("cancelled multi-node TopN refill must not leak query task", leftover, equalTo(0L));
            });
            awaitRequestBreakerZero(coordinator);
        } finally {
            settleCancelled(future, CountingStorageProvider.resumeRelease());
        }
    }

    public void testTopNWorkerStopMidScanFailsCleanlyWithoutSilentLoss() throws Exception {
        String dataset = registerCsvDataset("topn_worker_stop_fail", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        String victim = pickNonCoordinatorNonMaster(internalCluster().getNodeNames(), coordinator);
        awaitRequestBreakerZero(coordinator);

        String q = "FROM " + dataset + " | WHERE id >= 0 | SORT id DESC | LIMIT 5";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        PullGate gate = gateVictimPullAndWatchOtherHops(coordinator, victim, null);
        List<Runnable> deferredVictimExchanges = new ArrayList<>();
        MockTransportService victimTransport = MockTransportService.getInstance(victim);
        victimTransport.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            synchronized (deferredVictimExchanges) {
                deferredVictimExchanges.add(() -> dispatchSafely(handler, request, channel, task));
            }
        });

        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue("victim must have pulled splits from broker", gate.victimPullSeen().await(30, TimeUnit.SECONDS));
            assertTrue("victim node must stop cleanly", internalCluster().stopNode(victim));
            Exception failure = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(60, TimeUnit.SECONDS)) {
                    fail("stopping worker after pulling TopN splits must fail the query cleanly");
                }
            });
            assertFalse("expected immediate worker failure, got timeout: " + failure, failure instanceof ElasticsearchTimeoutException);
            for (String node : internalCluster().getNodeNames()) {
                awaitRequestBreakerZero(node);
            }
            ensureExchangesAreReleased();
        } catch (Throwable t) {
            victimTransport.clearAllRules();
            List<Runnable> toDrain;
            synchronized (deferredVictimExchanges) {
                toDrain = new ArrayList<>(deferredVictimExchanges);
                deferredVictimExchanges.clear();
            }
            for (Runnable r : toDrain) {
                r.run();
            }
            gate.releaseDeferred().run();
            settleCancelled(future, gate.victimPullSeen());
            throw t;
        } finally {
            gate.victimPullSeen().countDown();
            gate.releaseDeferred().run();
        }
    }

    /**
     * Stopping a worker after it pulled splits from the broker fails the query cleanly (no silent
     * split loss and no leak) rather than rerouting without a replay ledger.
     */
    public void testWorkerStopMidScanFailsCleanlyWithoutSilentLoss() throws Exception {
        String dataset = registerCsvDataset("worker_stop_fail", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        String victim = pickNonCoordinatorNonMaster(internalCluster().getNodeNames(), coordinator);
        awaitRequestBreakerZero(coordinator);

        String q = "FROM " + dataset + " | WHERE id >= 0 | STATS c = COUNT(*), s = SUM(id)";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        PullGate gate = gateVictimPullAndWatchOtherHops(coordinator, victim, null);
        List<Runnable> deferredVictimExchanges = new ArrayList<>();
        MockTransportService victimTransport = MockTransportService.getInstance(victim);
        victimTransport.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            synchronized (deferredVictimExchanges) {
                deferredVictimExchanges.add(() -> dispatchSafely(handler, request, channel, task));
            }
        });

        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue("victim must have pulled splits from broker", gate.victimPullSeen().await(30, TimeUnit.SECONDS));
            assertTrue("victim node must stop cleanly", internalCluster().stopNode(victim));
            Exception failure = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(60, TimeUnit.SECONDS)) {
                    fail("stopping worker after pulling splits must fail the query cleanly");
                }
            });
            assertFalse("expected immediate worker failure, got timeout: " + failure, failure instanceof ElasticsearchTimeoutException);
            for (String node : internalCluster().getNodeNames()) {
                awaitRequestBreakerZero(node);
            }
            ensureExchangesAreReleased();
        } catch (Throwable t) {
            victimTransport.clearAllRules();
            List<Runnable> toDrain;
            synchronized (deferredVictimExchanges) {
                toDrain = new ArrayList<>(deferredVictimExchanges);
                deferredVictimExchanges.clear();
            }
            for (Runnable r : toDrain) {
                r.run();
            }
            gate.releaseDeferred().run();
            settleCancelled(future, gate.victimPullSeen());
            throw t;
        } finally {
            gate.victimPullSeen().countDown();
            gate.releaseDeferred().run();
        }
    }

    public void testFailureAfterPageFetchedFailsQueryWithoutReroute() throws Exception {
        String dataset = registerCsvDataset("fail_after_page", 12, 20, 40);
        String coordinator = coordinatorNode();
        String victim = pickNonCoordinatorNonMaster(internalCluster().getNodeNames(), coordinator);
        awaitRequestBreakerZero(coordinator);

        String q = "FROM " + dataset + " | LIMIT 10 BY grp";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(4);

        PullGate gate = gateVictimPullAndWatchOtherHops(coordinator, victim, null);
        AtomicInteger victimPagesRequested = new AtomicInteger();
        AtomicBoolean victimDisconnected = new AtomicBoolean();
        CountDownLatch secondPageRequested = new CountDownLatch(1);
        AtomicReference<Runnable> deferredSecondPage = new AtomicReference<>();
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        MockTransportService victimTransport = MockTransportService.getInstance(victim);

        coordinatorTransport.addSendBehavior(victimTransport, (connection, requestId, action, request, options) -> {
            if (victimDisconnected.get()) {
                throw new NodeNotConnectedException(connection.getNode(), "simulated disconnect after page fetched");
            }
            connection.sendRequest(requestId, action, request, options);
        });

        // With exchange_concurrent_clients=1, the 2nd exchange fetch arrives only after page 1 was processed (pagesFetched >= 1).
        victimTransport.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            if (victimPagesRequested.incrementAndGet() == 2) {
                deferredSecondPage.set(() -> dispatchSafely(handler, request, channel, task));
                secondPageRequested.countDown();
                return;
            }
            handler.messageReceived(request, channel, task);
        });

        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true)
                    .put("task_concurrency", 1)
                    .put(QueryPragmas.PAGE_SIZE.getKey(), 5)
                    .put("exchange_concurrent_clients", 1)
                    .build()
            )
        ).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue("victim must have pulled splits from broker", gate.victimPullSeen().await(30, TimeUnit.SECONDS));
            assertTrue("victim must request at least a 2nd exchange page", secondPageRequested.await(30, TimeUnit.SECONDS));
            assertTrue("victim must have pulled splits from broker", gate.victimPulled().get());
            victimDisconnected.set(true);
            coordinatorTransport.disconnectFromNode(victimTransport.getLocalNode());
            Exception failure = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(30, TimeUnit.SECONDS)) {
                    fail("worker failure after pagesFetched > 0 must fail the query rather than rerouting");
                }
            });
            assertFalse("expected immediate disconnect failure, got timeout: " + failure, failure instanceof ElasticsearchTimeoutException);
            for (String node : internalCluster().getNodeNames()) {
                awaitRequestBreakerZero(node);
            }
            ensureExchangesAreReleased();
        } catch (Throwable t) {
            Runnable secondPage = deferredSecondPage.getAndSet(null);
            if (secondPage != null) {
                secondPage.run();
            }
            gate.releaseDeferred().run();
            settleCancelled(future, gate.victimPullSeen(), secondPageRequested);
            throw t;
        } finally {
            gate.victimPullSeen().countDown();
            gate.releaseDeferred().run();
            Runnable secondPage = deferredSecondPage.getAndSet(null);
            if (secondPage != null) {
                victimTransport.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(secondPage);
            }
        }
    }

    /**
     * With the broker queue empty of page-1 splits, coordinator dispatch retains the first-page
     * breaker reservation until every walk carrying initial splits hands off its {@code DataNodeRequest},
     * then releases it immediately without waiting for page-2 listing or query completion.
     */
    public void testFirstPageReservationRetainedUntilInitialSplitHandoff() throws Exception {
        String dataset = registerCsvDataset("page1_breaker_handoff", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        String gatedWorker = pickNonCoordinatorNonMaster(internalCluster().getNodeNames(), coordinator);
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        CountDownLatch openSeen = new CountDownLatch(1);
        AtomicBoolean gatedOnce = new AtomicBoolean();
        AtomicReference<Runnable> deferredOpen = new AtomicReference<>();
        MockTransportService workerTransport = MockTransportService.getInstance(gatedWorker);
        workerTransport.addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            if (gatedOnce.compareAndSet(false, true)) {
                deferredOpen.set(() -> dispatchSafely(handler, request, channel, task));
                openSeen.countDown();
                return;
            }
            handler.messageReceived(request, channel, task);
        });

        String q = "FROM " + dataset + " | WHERE id >= 0 | STATS c = COUNT(*), s = SUM(id)";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        List<List<Object>> pagedRows;
        try {
            assertTrue("gated worker open must arrive", openSeen.await(30, TimeUnit.SECONDS));
            assertTrue(
                "Page 2 LIST must park while other workers pull",
                CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS)
            );

            long heldBeforeHandoff = requestBreakerUsed(coordinator);
            assertThat(
                "coordinator request breaker must retain page-1 reservation while a walk still holds initial splits",
                heldBeforeHandoff,
                greaterThan(0L)
            );
            assertFalse("query cannot complete while Page 2 LIST is parked", future.isDone());

            Runnable open = deferredOpen.getAndSet(null);
            assertThat(open, notNullValue());
            workerTransport.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(open);

            assertBusy(
                () -> assertThat(
                    "page-1 reservation must release once all initial splits are handed off even while Page 2 is parked",
                    requestBreakerUsed(coordinator),
                    lessThan(heldBeforeHandoff)
                )
            );

            CountingStorageProvider.resumeRelease().countDown();
            try (EsqlQueryResponse response = future.awaitResponse(60, TimeUnit.SECONDS)) {
                pagedRows = getValuesList(response);
            }
        } catch (Throwable t) {
            Runnable open = deferredOpen.getAndSet(null);
            if (open != null) {
                workerTransport.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(open);
            }
            settleCancelled(future, CountingStorageProvider.resumeRelease(), openSeen);
            throw t;
        } finally {
            Runnable open = deferredOpen.getAndSet(null);
            if (open != null) {
                workerTransport.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(open);
            }
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }

        for (String node : internalCluster().getNodeNames()) {
            awaitRequestBreakerZero(node);
        }
        try (EsqlQueryResponse eager = query(coordinator, q, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
    }

    /**
     * Cancelling a multi-node paged query before any worker receives its initial {@code DataNodeRequest}
     * still releases the first-page breaker reservation and leaves every node's request breaker at zero.
     */
    public void testFirstPageReservationReleasedOnCancelBeforeInitialHandoff() throws Exception {
        runFirstPageReservationReleasedOnCancelBeforeInitialHandoff(false);
    }

    /**
     * Deterministic regression for #171379: an {@code openExchange} request arriving after the test's
     * gate release must pass through immediately (never stranding in {@code deferredOpens}), so the
     * cancelled query still fails promptly with {@link TaskCancelledException} while page-2 {@code LIST}
     * stays parked.
     */
    public void testFirstPageReservationReleasedOnCancelWithLateExchangeOpen() throws Exception {
        runFirstPageReservationReleasedOnCancelBeforeInitialHandoff(true);
    }

    private void runFirstPageReservationReleasedOnCancelBeforeInitialHandoff(boolean forceLateOpen) throws Exception {
        String dataset = registerCsvDataset("page1_breaker_cancel", FILES, ROWS_PER_FILE, 3);
        String coordinator = coordinatorNode();
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResume();

        CountDownLatch anyOpenSeen = new CountDownLatch(1);
        AtomicBoolean firstOpenTaken = new AtomicBoolean();
        AtomicBoolean lateOpenHeld = new AtomicBoolean();
        CountDownLatch lateOpenIntercepted = forceLateOpen ? new CountDownLatch(1) : null;
        CountDownLatch lateOpenDelivered = forceLateOpen ? new CountDownLatch(1) : null;
        AtomicReference<Runnable> heldLateOpen = new AtomicReference<>();
        AtomicBoolean lateOpenPassThrough = new AtomicBoolean();
        List<Runnable> deferredOpens = new ArrayList<>();
        boolean[] opensReleased = { false };

        Runnable releaseDeferredOpens = () -> {
            List<Runnable> toRun;
            synchronized (deferredOpens) {
                opensReleased[0] = true;
                if (deferredOpens.isEmpty()) {
                    return;
                }
                toRun = new ArrayList<>(deferredOpens);
                deferredOpens.clear();
            }
            for (Runnable open : toRun) {
                open.run();
            }
        };
        Runnable releaseLateOpen = () -> {
            Runnable late = heldLateOpen.getAndSet(null);
            if (late != null) {
                late.run();
            }
        };

        for (String node : internalCluster().getNodeNames()) {
            if (node.equals(coordinator)) {
                continue;
            }
            MockTransportService workerTransport = MockTransportService.getInstance(node);
            workerTransport.addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                boolean isDelayedOpen = firstOpenTaken.compareAndSet(false, true) == false
                    && forceLateOpen
                    && lateOpenHeld.compareAndSet(false, true);
                Runnable dispatch = () -> workerTransport.getThreadPool().executor(ThreadPool.Names.SEARCH).execute(() -> {
                    try {
                        dispatchSafely(handler, request, channel, task);
                    } finally {
                        if (isDelayedOpen) {
                            lateOpenDelivered.countDown();
                        }
                    }
                });
                Runnable enterGate = () -> {
                    boolean passThrough;
                    synchronized (deferredOpens) {
                        passThrough = opensReleased[0];
                        if (passThrough == false) {
                            deferredOpens.add(dispatch);
                        }
                    }
                    anyOpenSeen.countDown();
                    if (isDelayedOpen) {
                        lateOpenPassThrough.set(passThrough);
                    }
                    if (passThrough) {
                        dispatch.run();
                    }
                };
                if (isDelayedOpen) {
                    // Capture under the gate lock only while unreleased; if already released, bypass capture outside the lock.
                    boolean captured;
                    synchronized (deferredOpens) {
                        captured = opensReleased[0] == false;
                        if (captured) {
                            heldLateOpen.set(enterGate);
                        }
                    }
                    lateOpenIntercepted.countDown();
                    if (captured == false) {
                        enterGate.run();
                    }
                } else {
                    enterGate.run();
                }
            });
        }

        String q = "FROM " + dataset + " | WHERE id >= 0 | STATS c = COUNT(*), s = SUM(id)";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture future = executeTrackedQuery(coordinator, request);
        try {
            assertTrue("worker open must arrive", anyOpenSeen.await(30, TimeUnit.SECONDS));
            if (forceLateOpen) {
                assertTrue("late openExchange must be intercepted before cancel", lateOpenIntercepted.await(30, TimeUnit.SECONDS));
            }
            long heldBeforeCancel = requestBreakerUsed(coordinator);
            assertThat(
                "coordinator request breaker must hold page-1 reservation before initial handoff",
                heldBeforeCancel,
                greaterThan(0L)
            );

            cancelQuery(coordinator, "page1_breaker_cancel");
            // Release of the retained first-page reservation must happen promptly on cancel, before parked opens respond.
            assertBusy(
                () -> assertThat(
                    "first-page reservation must release on cancel before parked openExchange responds",
                    requestBreakerUsed(coordinator),
                    lessThan(heldBeforeCancel)
                )
            );

            releaseDeferredOpens.run();
            if (forceLateOpen) {
                releaseLateOpen.run();
            }
            Exception failure = expectThrows(Exception.class, () -> {
                try (var ignored = future.awaitResponse(30, TimeUnit.SECONDS)) {
                    fail("cancelled query must fail with TaskCancelledException");
                }
            });
            assertThat(
                "cancelled query must fail with TaskCancelledException, not timeout; got "
                    + failure.getClass().getName()
                    + ": "
                    + ExceptionsHelper.stackTrace(failure),
                ExceptionsHelper.unwrap(failure, TaskCancelledException.class),
                notNullValue()
            );
            if (forceLateOpen) {
                assertTrue("late openExchange must be delivered after release", lateOpenDelivered.await(30, TimeUnit.SECONDS));
                assertTrue("late openExchange must pass through released gate", lateOpenPassThrough.get());
                synchronized (deferredOpens) {
                    assertTrue("deferredOpens must remain empty after release", deferredOpens.isEmpty());
                }
            }
        } finally {
            releaseDeferredOpens.run();
            releaseLateOpen.run();
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            settleCancelled(future, anyOpenSeen, lateOpenIntercepted, CountingStorageProvider.resumeRelease());
        }

        for (String node : internalCluster().getNodeNames()) {
            awaitRequestBreakerZero(node);
        }
    }

    private record PullGate(AtomicBoolean victimPulled, CountDownLatch victimPullSeen, Runnable releaseDeferred) {}

    private PullGate gateVictimPullAndWatchOtherHops(String coordinator, String victim, CountDownLatch eofLatch) {
        Object gateLock = new Object();
        List<Runnable> deferredOtherPulls = new ArrayList<>();
        AtomicBoolean released = new AtomicBoolean();
        AtomicBoolean victimPulled = new AtomicBoolean();
        AtomicReference<String> victimHopSessionId = new AtomicReference<>();
        CountDownLatch victimPullSeen = new CountDownLatch(1);
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        MockTransportService victimTransport = MockTransportService.getInstance(victim);

        Runnable releaseDeferred = () -> {
            List<Runnable> toDrain;
            synchronized (gateLock) {
                released.set(true);
                if (deferredOtherPulls.isEmpty()) {
                    return;
                }
                toDrain = new ArrayList<>(deferredOtherPulls);
                deferredOtherPulls.clear();
            }
            var executor = coordinatorTransport.getThreadPool().executor(ThreadPool.Names.SEARCH);
            for (Runnable r : toDrain) {
                executor.execute(r);
            }
        };

        victimTransport.addSendBehavior(coordinatorTransport, (connection, requestId, action, request, options) -> {
            if (request instanceof NextExternalSplitsRequest pull) {
                victimHopSessionId.compareAndSet(null, pull.hopSessionId());
            }
            connection.sendRequest(requestId, action, request, options);
        });

        coordinatorTransport.addRequestHandlingBehavior(
            ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            (handler, request, channel, task) -> {
                NextExternalSplitsRequest pullReq = (NextExternalSplitsRequest) request;
                if (pullReq.hopSessionId().equals(victimHopSessionId.get())) {
                    handler.messageReceived(request, notifyChannel(channel, resp -> {
                        if (resp.splits().isEmpty() == false) {
                            victimPulled.set(true);
                            victimPullSeen.countDown();
                        }
                    }, resp -> {
                        if (resp.splits().isEmpty() == false) {
                            releaseDeferred.run();
                        }
                    }), task);
                    return;
                }
                TransportChannel delegate = eofLatch == null ? channel : notifyChannel(channel, resp -> {}, resp -> {
                    if (resp.eof()) {
                        eofLatch.countDown();
                    }
                });
                Runnable dispatch = () -> dispatchSafely(handler, request, delegate, task);
                boolean defer;
                synchronized (gateLock) {
                    defer = victimPulled.get() == false && released.get() == false;
                    if (defer) {
                        deferredOtherPulls.add(dispatch);
                    }
                }
                if (defer == false) {
                    dispatch.run();
                }
            }
        );
        return new PullGate(victimPulled, victimPullSeen, releaseDeferred);
    }

    private static <T extends TransportRequest> void dispatchSafely(
        TransportRequestHandler<T> handler,
        T request,
        TransportChannel channel,
        Task task
    ) {
        try {
            handler.messageReceived(request, channel, task);
        } catch (Exception e) {
            channel.sendResponse(e);
        }
    }

    private static TransportChannel trackingChannel(TransportChannel channel, AtomicBoolean responded) {
        return new TransportChannel() {
            @Override
            public String getProfileName() {
                return channel.getProfileName();
            }

            @Override
            public TransportVersion getVersion() {
                return channel.getVersion();
            }

            @Override
            public void sendResponse(TransportResponse response) {
                responded.set(true);
                channel.sendResponse(response);
            }

            @Override
            public void sendResponse(TransportResponse response, CircuitBreaker breaker) {
                responded.set(true);
                channel.sendResponse(response, breaker);
            }

            @Override
            public void sendResponse(Exception exception) {
                responded.set(true);
                channel.sendResponse(exception);
            }
        };
    }

    private static TransportChannel notifyChannel(
        TransportChannel channel,
        Consumer<NextExternalSplitsResponse> beforeSend,
        Consumer<NextExternalSplitsResponse> afterSend
    ) {
        return new TransportChannel() {
            @Override
            public String getProfileName() {
                return channel.getProfileName();
            }

            @Override
            public TransportVersion getVersion() {
                return channel.getVersion();
            }

            @Override
            public void sendResponse(TransportResponse response) {
                if (response instanceof NextExternalSplitsResponse resp) {
                    beforeSend.accept(resp);
                }
                channel.sendResponse(response);
                if (response instanceof NextExternalSplitsResponse resp) {
                    afterSend.accept(resp);
                }
            }

            @Override
            public void sendResponse(TransportResponse response, CircuitBreaker breaker) {
                if (response instanceof NextExternalSplitsResponse resp) {
                    beforeSend.accept(resp);
                }
                channel.sendResponse(response, breaker);
                if (response instanceof NextExternalSplitsResponse resp) {
                    afterSend.accept(resp);
                }
            }

            @Override
            public void sendResponse(Exception exception) {
                channel.sendResponse(exception);
            }
        };
    }

    private CleanupQueryFuture executeTrackedQuery(String coordinator, EsqlQueryRequest request) {
        CleanupQueryFuture future = new CleanupQueryFuture();
        client(coordinator).execute(EsqlQueryAction.INSTANCE, request, future);
        return future;
    }

    private static final class CleanupQueryFuture extends PlainActionFuture<EsqlQueryResponse> {
        private final AtomicBoolean closeOwned = new AtomicBoolean();
        private final AtomicReference<EsqlQueryResponse> unclosed = new AtomicReference<>();

        @Override
        public void onResponse(@Nullable EsqlQueryResponse response) {
            if (response != null) {
                response.mustIncRef();
                unclosed.set(response);
            }
            boolean stored = set(response);
            if (stored == false || closeOwned.get() || isCancelled()) {
                Releasables.closeExpectNoException(unclosed.getAndSet(null));
            }
        }

        @Nullable
        EsqlQueryResponse awaitResponse(long timeout, TimeUnit unit) {
            EsqlQueryResponse response = actionGet(timeout, unit);
            EsqlQueryResponse owned = unclosed.getAndSet(null);
            return owned != null ? owned : response;
        }

        void closeOwnedResponse() {
            closeOwned.set(true);
            Releasables.closeExpectNoException(unclosed.getAndSet(null));
        }
    }

    private static void settleCancelled(CleanupQueryFuture future, CountDownLatch... latches) {
        future.closeOwned.set(true);
        for (CountDownLatch latch : latches) {
            if (latch != null) {
                latch.countDown();
            }
        }
        try {
            future.actionGet(10, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // Ensure query task and breaker settle before test finishes.
        } finally {
            future.cancel(true);
            future.closeOwnedResponse();
        }
    }

    private String coordinatorNode() {
        String coordinator = internalCluster().getNodeNameThat(
            settings -> DiscoveryNode.canContainData(settings) == false && DiscoveryNode.isMasterNode(settings) == false
        );
        assertNotNull("expected coordinating-only node", coordinator);
        return coordinator;
    }

    private static String pickNonCoordinatorNonMaster(String[] nodes, String coordinator) {
        String master = internalCluster().getMasterName();
        for (String node : nodes) {
            if (node.equals(coordinator) == false && node.equals(master) == false) {
                return node;
            }
        }
        for (String node : nodes) {
            if (node.equals(coordinator) == false) {
                return node;
            }
        }
        throw new AssertionError("expected at least 2 nodes");
    }

    private EsqlQueryResponse query(String coordinator, String query, QueryPragmas pragmas) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas).acceptedPragmaRisks(true);
        return client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet();
    }

    private static QueryPragmas pagedReducers(int taskConcurrency) {
        return new QueryPragmas(
            Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).put("task_concurrency", taskConcurrency).build()
        );
    }

    private static QueryPragmas eagerPragmas() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
    }

    private void awaitRequestBreakerZero(String coordinator) throws Exception {
        assertBusy(() -> assertThat(requestBreakerUsed(coordinator), equalTo(0L)));
    }

    private long requestBreakerUsed(String node) {
        return internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST).getUsed();
    }

    private void cancelQuery(String coordinator, String marker) throws Exception {
        CancellableTask task = internalCluster().getInstance(TransportService.class, coordinator)
            .getTaskManager()
            .getCancellableTasks()
            .values()
            .stream()
            .filter(t -> t.getDescription() != null && t.getDescription().contains(marker))
            .findFirst()
            .orElse(null);
        assertThat(task, notNullValue());
        TaskId taskId = new TaskId(internalCluster().getInstance(TransportService.class, coordinator).getLocalNode().getId(), task.getId());
        CancelTasksRequest cancel = new CancelTasksRequest().setTargetTaskId(taskId).setReason("test cancel");
        cancel.setWaitForCompletion(false);
        client(coordinator).admin().cluster().execute(TransportCancelTasksAction.TYPE, cancel).actionGet(30, TimeUnit.SECONDS);
        assertBusy(() -> assertTrue(task.isCancelled()));
    }

    private String registerCsvDataset(String name, int fileCount, int rowsPerFile, int groups) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            StringBuilder sb = new StringBuilder("id,grp\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(",g").append(id % groups).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        return registerDataset(name, glob, Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
    }

    private String registerRecursiveCsvDataset(String name, int folders, int filesPerFolder, int rowsPerFile, int groups)
        throws IOException {
        Path root = createTempDir();
        Path logs = Files.createDirectories(root.resolve("logs"));
        int fileIndex = 0;
        for (int d = 0; d < folders; d++) {
            Path folder = Files.createDirectories(logs.resolve(String.format(Locale.ROOT, "d%02d", d)));
            for (int f = 0; f < filesPerFolder; f++) {
                StringBuilder sb = new StringBuilder("id,grp\n");
                for (int r = 0; r < rowsPerFile; r++) {
                    int id = fileIndex * rowsPerFile + r;
                    sb.append(id).append(",g").append(id % groups).append('\n');
                }
                Files.writeString(folder.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
                fileIndex++;
            }
        }
        String glob = CountingStorageProvider.location(logs) + "/" + "**/*.csv";
        return registerDataset(name, glob, Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
    }

    private String registerParquetWideDataset(String name, int fileCount, int rowsPerFile, int groups) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            final int fileBase = f * rowsPerFile;
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 id; required int32 val; "
                    + "required int64 p1; required int64 p2; required int64 p3; required int64 p4; }",
                rowsPerFile,
                1024 * 1024,
                (g, i) -> {
                    long id = (long) fileBase + i;
                    g.add("id", id);
                    g.add("val", (int) (id % groups));
                    g.add("p1", id * 10L);
                    g.add("p2", id * 20L);
                    g.add("p3", id * 30L);
                    g.add("p4", id * 40L);
                }
            );
        }
        String glob = CountingStorageProvider.location(dir) + "/*.parquet";
        return registerDataset(name, glob, Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
    }
}
