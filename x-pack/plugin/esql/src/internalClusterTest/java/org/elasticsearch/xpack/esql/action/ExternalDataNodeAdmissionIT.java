/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.core.async.AsyncStopRequest;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.PendingEsqlResponseTestUtils.closePendingResponses;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

/**
 * End-to-end tests for data-node external-read memory admission via
 * {@link QueryScheduler#admitAsync}, {@link ExternalSourceSettings#ADMISSION_DATA_NODE_ENABLED},
 * and {@link ExternalSourceSettings#ADMISSION_DATA_NODE_TIMEOUT}.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 1, supportsDedicatedMasters = false)
public class ExternalDataNodeAdmissionIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        // SlowFileDataSourcePlugin is SPI-registered; adding it here would double-bind the scheme.
        return List.of(CsvDataSourcePlugin.class, ParquetDataSourcePlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "128mb")
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getDefault(Settings.EMPTY)
            )
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            )
            .build();
    }

    @Before
    public void setUpSlowFile() throws Exception {
        ExternalQueryMemoryIT.setUpSlowFile(createTempFile("external-data-node-admission-", ".csv"));
    }

    @After
    public void tearDownAdmission() {
        ExternalQueryMemoryIT.releaseSlowFileStatics();
        setDataNodeAdmissionEnabled(null);
        setDataNodeAdmissionTimeout(null);
        setMaxInFlightQueryMemory(null);
    }

    public void testWaitThenTimeoutReturns429BeforeReaderMemory() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();

        setDataNodeAdmissionEnabled(true);
        // Arm a long timeout first so parked assertions on q2 cannot race its timer, then lower dynamically for q3.
        setDataNodeAdmissionTimeout(TimeValue.timeValueSeconds(60));
        setMemoryLimitBytes(1024L * 1024L);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "timeout_q1", 5));
            TaskId q1TaskId = ExternalQueryMemoryIT.awaitCsvProducing("timeout_q1");
            assertThat(dataScheduler.memoryBytes(q1TaskId), greaterThan(0L));
            int streamsAfterQ1 = ExternalAsyncStopAndCancelIT.streamsOpened.get();
            assertThat(streamsAfterQ1, greaterThan(0));

            ActionFuture<EsqlQueryResponse> q2 = track(pending, startDistributedSlowCsv(coordClient, "timeout_q2", 5));
            assertBusy(() -> assertThat(dataScheduler.waitingCount(), equalTo(1)), 30, TimeUnit.SECONDS);
            TaskId q2TaskId = findTaskId("timeout_q2");
            assertThat("parked query must charge 0 bytes while waiting", dataScheduler.memoryBytes(q2TaskId), equalTo(0L));
            assertThat(
                "parked query must open no reader stream while waiting",
                ExternalAsyncStopAndCancelIT.streamsOpened.get(),
                equalTo(streamsAfterQ1)
            );

            setDataNodeAdmissionTimeout(TimeValue.timeValueMillis(200));
            ActionFuture<EsqlQueryResponse> q3 = track(pending, startDistributedSlowCsv(coordClient, "timeout_q3", 5));
            Exception rejected = expectThrows(Exception.class, () -> {
                try (var ignored = consume(pending, q3, 30)) {
                    fail("expected 429 rejection after admission wait timeout");
                }
            });
            assertThat(ExceptionsHelper.status(rejected), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejected.getMessage(), containsString("timed out after"));
            assertThat(rejected.getMessage(), containsString("waiting for query memory"));
            assertThat(rejected.getMessage(), not(containsString("in-flight queries")));
            assertThat(dataScheduler.waitingCount(), equalTo(1));
            assertThat(dataScheduler.memoryBytes(q2TaskId), equalTo(0L));
            assertThat(ExternalAsyncStopAndCancelIT.streamsOpened.get(), equalTo(streamsAfterQ1));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60); EsqlQueryResponse r2 = consume(pending, q2, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
                assertThat(r2.columns().size(), equalTo(2));
            }
            assertThat(dataScheduler.waitingCount(), equalTo(0));
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            closePendingResponses(pending);
        }
    }

    public void testAsyncWaitThenCompleteAfterHolderFinishes() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();

        setDataNodeAdmissionEnabled(true);
        setMemoryLimitBytes(1024L * 1024L);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "wait_q1", 5));
            ExternalQueryMemoryIT.awaitCsvProducing("wait_q1");

            ActionFuture<EsqlQueryResponse> q2 = track(pending, startDistributedSlowCsv(coordClient, "wait_q2", 5));

            assertBusy(() -> assertThat(dataScheduler.waitingCount(), equalTo(1)), 30, TimeUnit.SECONDS);
            TaskId q2TaskId = findTaskId("wait_q2");
            assertThat("parked query must hold 0 reader memory while waiting", dataScheduler.memoryBytes(q2TaskId), equalTo(0L));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60); EsqlQueryResponse r2 = consume(pending, q2, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
                assertThat(r2.columns().size(), equalTo(2));
                assertThat(EsqlTestUtils.getValuesList(r2).size(), equalTo(220));
            }
            assertThat(dataScheduler.waitingCount(), equalTo(0));
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            closePendingResponses(pending);
        }
    }

    public void testAsyncStopWhileParkedCompletesGracefullyWithout429() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();

        setDataNodeAdmissionEnabled(true);
        setDataNodeAdmissionTimeout(TimeValue.timeValueSeconds(60));
        setMemoryLimitBytes(1024L * 1024L);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        String asyncId = null;
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "stop_q1", 5));
            ExternalQueryMemoryIT.awaitCsvProducing("stop_q1");
            int streamsAfterQ1 = ExternalAsyncStopAndCancelIT.streamsOpened.get();

            EsqlQueryRequest q2Req = EsqlQueryRequest.asyncEsqlQueryRequest(ExternalQueryMemoryIT.slowCsvQuery("stop_q2"));
            q2Req.pragmas(
                new QueryPragmas(
                    Settings.builder()
                        .put(QueryPragmas.PARSING_PARALLELISM.getKey(), 1)
                        .put(QueryPragmas.PAGE_SIZE.getKey(), 5)
                        .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin")
                        .build()
                )
            );
            q2Req.acceptedPragmaRisks(true);
            q2Req.waitForCompletionTimeout(TimeValue.timeValueMillis(100));
            q2Req.keepOnCompletion(true);
            ActionFuture<EsqlQueryResponse> q2Start = track(pending, coordClient.execute(EsqlQueryAction.INSTANCE, q2Req));
            try (EsqlQueryResponse resp = consume(pending, q2Start, 30)) {
                assertTrue(resp.isRunning());
                assertNotNull("async execution id is null", resp.asyncExecutionId());
                asyncId = resp.asyncExecutionId().get();
            }

            assertBusy(() -> assertThat(dataScheduler.waitingCount(), equalTo(1)), 30, TimeUnit.SECONDS);
            assertThat(ExternalAsyncStopAndCancelIT.streamsOpened.get(), equalTo(streamsAfterQ1));

            // STOP while q2 is parked must remove the waiter and finish cleanly with no rows while q1 is still held.
            ActionFuture<EsqlQueryResponse> stopFuture = track(
                pending,
                coordClient.execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId))
            );
            try (EsqlQueryResponse stopResponse = consume(pending, stopFuture, 30)) {
                assertThat(stopResponse.isRunning(), is(false));
                assertThat(stopResponse.isPartial(), is(true));
                assertThat(stopResponse.columns().size(), equalTo(2));
                assertThat(EsqlTestUtils.getValuesList(stopResponse), is(empty()));
            }
            assertBusy(() -> assertThat(dataScheduler.waitingCount(), equalTo(0)), 30, TimeUnit.SECONDS);
            assertThat(ExternalAsyncStopAndCancelIT.streamsOpened.get(), equalTo(streamsAfterQ1));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
            }
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try {
                if (asyncId != null) {
                    try {
                        EsqlAsyncTestUtils.deleteAsyncId(coordClient, asyncId);
                    } catch (Exception ignored) {
                        // already deleted or failed to create
                    }
                }
            } finally {
                closePendingResponses(pending);
            }
        }
    }

    public void testDisabledFlagBypassesAdmissionWait() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler coordScheduler = coordScheduler();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();

        setDataNodeAdmissionEnabled(false);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "bypass_q1", 50));
            TaskId q1TaskId = ExternalQueryMemoryIT.awaitCsvProducing("bypass_q1");
            long dataMemory = dataScheduler.memoryBytes(q1TaskId);
            assertThat(dataMemory, greaterThan(0L));

            long targetBytes = dataMemory / 2;
            long limitBytes = setMemoryLimitBytes(targetBytes);
            assertThat("coordinator memory must remain below limit", coordScheduler.memoryBytes(), lessThan(limitBytes));
            assertThat("data node memory must exceed limit", dataScheduler.memoryBytes(), greaterThanOrEqualTo(limitBytes));

            ActionFuture<EsqlQueryResponse> q2 = track(pending, startDistributedSlowCsv(coordClient, "bypass_q2", 50));
            assertThat(dataScheduler.waitingCount(), equalTo(0));
            TaskId q2TaskId = findTaskId("bypass_q2");
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(q2TaskId), greaterThan(0L)), 30, TimeUnit.SECONDS);
            assertThat(dataScheduler.waitingCount(), equalTo(0));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60); EsqlQueryResponse r2 = consume(pending, q2, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
                assertThat(r2.columns().size(), equalTo(2));
            }
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            closePendingResponses(pending);
        }
    }

    public void testStatsOnlyMetadataFoldBypassesAdmissionWait() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();
        String dataNodeName = internalCluster().getDataNodeInstance(ClusterService.class).localNode().getName();

        Path root = createTempDir().resolve("admission-stats-fold");
        Files.createDirectories(root.resolve("p=a"));
        Files.createDirectories(root.resolve("p=b"));
        writeParquet(root.resolve("p=a").resolve("a.parquet"), 2, 1024);
        writeParquet(root.resolve("p=b").resolve("b.parquet"), 3, 1024);
        @SuppressWarnings("checkstyle:EmptyJavadoc")
        String glob = StoragePath.fileUri(root) + "/**/*.parquet";
        String dataset = registerDataset("admission_stats_fold", glob, Map.of("partition_detection", "hive"));

        setDataNodeAdmissionEnabled(true);
        long limitBytes = setMemoryLimitBytes(1024L * 1024L);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "stats_q1", 5));
            ExternalQueryMemoryIT.awaitCsvProducing("stats_q1");
            assertThat("held query must saturate data-node limit", dataScheduler.memoryBytes() + 1024L * 1024L, greaterThan(limitBytes));

            QueryPragmas roundRobin = new QueryPragmas(
                Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()
            );
            EsqlQueryRequest foldedRequest = syncEsqlQueryRequest("FROM " + dataset + " | WHERE p == \"a\" | STATS c = COUNT(*)");
            foldedRequest.pragmas(roundRobin);
            foldedRequest.acceptedPragmaRisks(true);
            foldedRequest.profile(true);

            ActionFuture<EsqlQueryResponse> foldedFuture = track(pending, coordClient.execute(EsqlQueryAction.INSTANCE, foldedRequest));
            try (EsqlQueryResponse folded = consume(pending, foldedFuture, 30)) {
                List<List<Object>> rows = EsqlTestUtils.getValuesList(folded);
                assertThat(rows.size(), equalTo(1));
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(2L));
                assertThat(dataScheduler.waitingCount(), equalTo(0));

                var profile = folded.profile();
                assertNotNull(profile);
                boolean ranLocalSourceOnDataNode = false;
                boolean sawExternalSource = false;
                for (var driver : profile.drivers()) {
                    for (var op : driver.operators()) {
                        if (driver.nodeName().equals(dataNodeName) && op.operator().startsWith("LocalSource")) {
                            ranLocalSourceOnDataNode = true;
                        }
                        if (op.operator().startsWith("ExternalDataSource")) {
                            sawExternalSource = true;
                        }
                    }
                }
                assertTrue("folded plan must run LocalSource on data node [" + dataNodeName + "]", ranLocalSourceOnDataNode);
                assertFalse("folded plan must not run ExternalDataSource", sawExternalSource);
            }

            // Non-folded twin on the same dataset keeps ExternalSourceExec and parks under the same holder.
            EsqlQueryRequest nonFoldedRequest = syncEsqlQueryRequest("FROM " + dataset + " | WHERE p == \"a\" | STATS s = SUM(value)");
            nonFoldedRequest.pragmas(roundRobin);
            nonFoldedRequest.acceptedPragmaRisks(true);
            ActionFuture<EsqlQueryResponse> nonFolded = track(pending, coordClient.execute(EsqlQueryAction.INSTANCE, nonFoldedRequest));
            assertBusy(() -> assertThat(dataScheduler.waitingCount(), equalTo(1)), 30, TimeUnit.SECONDS);

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60); EsqlQueryResponse nf = consume(pending, nonFolded, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
                assertThat(((Number) EsqlTestUtils.getValuesList(nf).get(0).get(0)).longValue(), equalTo(10L));
            }
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            closePendingResponses(pending);
        }
    }

    public void testDistributedExplainBypassesAdmissionWait() throws Exception {
        assumeTrue("EXPLAIN requires the capability to be enabled", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        ExternalQueryMemoryIT.assumeExternalCsv();
        Client coordClient = internalCluster().coordOnlyNodeClient();
        QueryScheduler dataScheduler = internalCluster().getDataNodeInstance(SearchService.class).queryScheduler();

        setDataNodeAdmissionEnabled(true);
        setMemoryLimitBytes(1024L * 1024L);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        List<ActionFuture<EsqlQueryResponse>> pending = new ArrayList<>();
        try {
            ActionFuture<EsqlQueryResponse> q1 = track(pending, startDistributedSlowCsv(coordClient, "explain_q1", 5));
            ExternalQueryMemoryIT.awaitCsvProducing("explain_q1");

            EsqlQueryRequest explainReq = syncEsqlQueryRequest("EXPLAIN (" + ExternalQueryMemoryIT.slowCsvQuery("explain_q2") + ")");
            explainReq.pragmas(
                new QueryPragmas(
                    Settings.builder()
                        .put(QueryPragmas.PARSING_PARALLELISM.getKey(), 1)
                        .put(QueryPragmas.PAGE_SIZE.getKey(), 5)
                        .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin")
                        .build()
                )
            );
            explainReq.acceptedPragmaRisks(true);

            ActionFuture<EsqlQueryResponse> explainFuture = track(pending, coordClient.execute(EsqlQueryAction.INSTANCE, explainReq));
            try (EsqlQueryResponse explain = consume(pending, explainFuture, 30)) {
                assertThat(dataScheduler.waitingCount(), equalTo(0));
                int roleCol = -1;
                int typeCol = -1;
                for (int i = 0; i < explain.columns().size(); i++) {
                    String name = explain.columns().get(i).name();
                    if ("role".equals(name)) {
                        roleCol = i;
                    } else if ("type".equals(name)) {
                        typeCol = i;
                    }
                }
                assertThat(roleCol, greaterThanOrEqualTo(0));
                assertThat(typeCol, greaterThanOrEqualTo(0));
                boolean sawDataNodePlan = false;
                for (List<Object> row : EsqlTestUtils.getValuesList(explain)) {
                    if ("data".equals(row.get(roleCol)) && "localPhysicalPlan".equals(row.get(typeCol))) {
                        sawDataNodePlan = true;
                        break;
                    }
                }
                assertTrue("distributed EXPLAIN must include data-node localPhysicalPlan", sawDataNodePlan);
            }

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse r1 = consume(pending, q1, 60)) {
                assertThat(r1.columns().size(), equalTo(2));
            }
            assertBusy(() -> assertThat(dataScheduler.memoryBytes(), equalTo(0L)), 30, TimeUnit.SECONDS);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            closePendingResponses(pending);
        }
    }

    private static ActionFuture<EsqlQueryResponse> track(
        List<ActionFuture<EsqlQueryResponse>> pending,
        ActionFuture<EsqlQueryResponse> future
    ) {
        pending.add(future);
        return future;
    }

    private static EsqlQueryResponse consume(
        List<ActionFuture<EsqlQueryResponse>> pending,
        ActionFuture<EsqlQueryResponse> future,
        long timeoutSeconds
    ) {
        EsqlQueryResponse response = future.actionGet(timeoutSeconds, TimeUnit.SECONDS);
        pending.remove(future);
        return response;
    }

    private static ActionFuture<EsqlQueryResponse> startDistributedSlowCsv(Client client, String marker, int pageSize) {
        EsqlQueryRequest request = syncEsqlQueryRequest(ExternalQueryMemoryIT.slowCsvQuery(marker)).pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(QueryPragmas.PARSING_PARALLELISM.getKey(), 1)
                    .put(QueryPragmas.PAGE_SIZE.getKey(), pageSize)
                    .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin")
                    .build()
            )
        );
        request.acceptedPragmaRisks(true);
        return client.execute(EsqlQueryAction.INSTANCE, request);
    }

    private QueryScheduler coordScheduler() {
        SearchService dataSearch = internalCluster().getDataNodeInstance(SearchService.class);
        for (String node : internalCluster().getNodeNames()) {
            SearchService ss = internalCluster().getInstance(SearchService.class, node);
            if (ss != dataSearch) {
                return ss.queryScheduler();
            }
        }
        throw new AssertionError("no coordinating node found");
    }

    private static TaskId findTaskId(String marker) throws Exception {
        TaskId[] found = new TaskId[1];
        assertBusy(() -> {
            var tasks = clusterAdmin().prepareListTasks().setActions(EsqlQueryAction.NAME).setDetailed(true).get();
            for (var info : tasks.getTasks()) {
                String description = info.description();
                if (description != null && description.contains(marker)) {
                    found[0] = info.taskId();
                    return;
                }
            }
            fail("expected task for marker [" + marker + "]");
        }, 30, TimeUnit.SECONDS);
        return found[0];
    }

    private void setDataNodeAdmissionEnabled(@Nullable Boolean enabled) {
        Settings.Builder settings = Settings.builder();
        if (enabled == null) {
            settings.putNull(ExternalSourceSettings.ADMISSION_DATA_NODE_ENABLED.getKey());
        } else {
            settings.put(ExternalSourceSettings.ADMISSION_DATA_NODE_ENABLED.getKey(), enabled);
        }
        client().admin().cluster().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(settings).get();
    }

    private void setDataNodeAdmissionTimeout(@Nullable TimeValue timeout) {
        Settings.Builder settings = Settings.builder();
        if (timeout == null) {
            settings.putNull(ExternalSourceSettings.ADMISSION_DATA_NODE_TIMEOUT.getKey());
        } else {
            settings.put(ExternalSourceSettings.ADMISSION_DATA_NODE_TIMEOUT.getKey(), timeout);
        }
        client().admin().cluster().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(settings).get();
    }

    private long setMemoryLimitBytes(long targetBytes) {
        long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        double percent = Math.max(targetBytes, 1L) * 100.0d / heapMax;
        long limitBytes = (long) (heapMax * (percent / 100.0d));
        assertThat("computed memory limit must be positive", limitBytes, greaterThan(0L));
        setMaxInFlightQueryMemory(percent);
        return limitBytes;
    }

    private void setMaxInFlightQueryMemory(@Nullable Double percent) {
        Settings.Builder settings = Settings.builder();
        if (percent == null) {
            settings.putNull(SearchService.MAX_IN_FLIGHT_QUERY_MEMORY.getKey());
        } else {
            settings.put(SearchService.MAX_IN_FLIGHT_QUERY_MEMORY.getKey(), percent);
        }
        client().admin().cluster().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(settings).get();
    }
}
