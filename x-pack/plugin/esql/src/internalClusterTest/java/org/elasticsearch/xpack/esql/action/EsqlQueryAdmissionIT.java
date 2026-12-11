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
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * End-to-end coverage of coordinating query admission ({@code search.max_in_flight_queries} and
 * {@code search.max_in_flight_query_memory}) for sync, async, and stream ES|QL queries backed by a
 * paused external CSV read.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class EsqlQueryAdmissionIT extends AbstractEsqlIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlPluginWithEnterpriseOrTrialLicense.class);
        plugins.add(ExternalAsyncStopAndCancelIT.EsqlEnterpriseWithDatasourceExtensions.class);
        // SlowFileDataSourcePlugin is SPI-registered; adding it here would double-bind the scheme.
        plugins.add(CsvDataSourcePlugin.class);
        // Wires up async-search storage and DELETE for the async admission test.
        plugins.add(EsqlAsyncActionIT.LocalStateEsqlAsync.class);
        return plugins;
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
        ExternalQueryMemoryIT.setUpSlowFile(createTempFile("esql-query-admission-", ".csv"));
    }

    @After
    public void releaseSlowFile() {
        ExternalQueryMemoryIT.releaseSlowFileStatics();
    }

    public void testCountLimitSync() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        String coord = singleCoordinator();
        Client coordClient = client(coord);
        assertRowAdmitted(coordClient);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        try {
            setMaxInFlightQueries(1);
            ActionFuture<EsqlQueryResponse> paused = ExternalQueryMemoryIT.startPausedCsv(coordClient, "admission_sync");
            ExternalQueryMemoryIT.awaitCsvProducing("admission_sync");

            Exception rejected = expectThrows(Exception.class, () -> {
                try (
                    var ignored = coordClient.execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("ROW 1"))
                        .actionGet(30, TimeUnit.SECONDS)
                ) {
                    fail("expected 429 rejection while slot is held");
                }
            });
            assertThat(ExceptionsHelper.status(rejected), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejected.getMessage(), containsString("in-flight queries"));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse first = paused.actionGet(60, TimeUnit.SECONDS)) {
                assertThat(first.columns().size(), equalTo(2));
            }
            assertBusy(() -> assertRowAdmitted(coordClient));
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            setMaxInFlightQueries(null);
        }
    }

    public void testCountLimitAsync() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        String coord = singleCoordinator();
        Client coordClient = client(coord);
        assertRowAdmitted(coordClient);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        String asyncId = null;
        try {
            setMaxInFlightQueries(1);
            EsqlQueryRequest parkedRequest = EsqlQueryRequest.asyncEsqlQueryRequest(ExternalQueryMemoryIT.slowCsvQuery("admission_async"));
            parkedRequest.pragmas(
                new QueryPragmas(
                    Settings.builder().put(QueryPragmas.PARSING_PARALLELISM.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 5).build()
                )
            );
            parkedRequest.waitForCompletionTimeout(TimeValue.timeValueMillis(100));
            parkedRequest.keepOnCompletion(true);

            try (
                EsqlQueryResponse submitResponse = coordClient.execute(EsqlQueryAction.INSTANCE, parkedRequest)
                    .actionGet(30, TimeUnit.SECONDS)
            ) {
                assertTrue("parked async query should still be running after short wait", submitResponse.isRunning());
                asyncId = submitResponse.asyncExecutionId().orElseThrow();
            }

            TaskId asyncTaskId = AsyncExecutionId.decode(asyncId).getTaskId();
            awaitAsyncCsvProducing(coord, asyncTaskId);

            // Sync query is rejected while the async coordination part is open (even after submit returned).
            Exception rejectedSync = expectThrows(Exception.class, () -> {
                try (
                    var ignored = coordClient.execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("ROW 1"))
                        .actionGet(30, TimeUnit.SECONDS)
                ) {
                    fail("expected 429 rejection for sync query while async coordination is open");
                }
            });
            assertThat(ExceptionsHelper.status(rejectedSync), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejectedSync.getMessage(), containsString("in-flight queries"));

            // Async submit itself fails with 429 and returns no id (use generous timeout so timer cannot beat coordinate()).
            EsqlQueryRequest rejectedAsyncRequest = EsqlQueryRequest.asyncEsqlQueryRequest("ROW 1");
            rejectedAsyncRequest.waitForCompletionTimeout(TimeValue.timeValueSeconds(30));
            rejectedAsyncRequest.keepOnCompletion(true);
            Exception rejectedAsync = expectThrows(Exception.class, () -> {
                try (var ignored = coordClient.execute(EsqlQueryAction.INSTANCE, rejectedAsyncRequest).actionGet(30, TimeUnit.SECONDS)) {
                    fail("expected 429 rejection for async submit while slot is held");
                }
            });
            assertThat(ExceptionsHelper.status(rejectedAsync), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejectedAsync.getMessage(), containsString("in-flight queries"));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            final String completedId = asyncId;
            assertBusy(() -> {
                try (EsqlQueryResponse status = EsqlAsyncTestUtils.getAsyncResponse(coordClient, completedId)) {
                    assertFalse("async query should finish once released", status.isRunning());
                    assertThat(status.columns().size(), equalTo(2));
                }
            }, 60, TimeUnit.SECONDS);

            // Slot is released when coordination closes, while the stored async result still exists.
            assertBusy(() -> assertRowAdmitted(coordClient));
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            setMaxInFlightQueries(null);
            if (asyncId != null) {
                EsqlAsyncTestUtils.deleteAsyncId(coordClient, asyncId);
            }
        }
    }

    public void testMemoryLimitExternalCsv() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        String coord = singleCoordinator();
        Client coordClient = client(coord);
        QueryScheduler scheduler = internalCluster().getInstance(SearchService.class, coord).queryScheduler();
        assertRowAdmitted(coordClient);

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        try {
            ActionFuture<EsqlQueryResponse> paused = ExternalQueryMemoryIT.startPausedCsv(coordClient, "admission_memory");
            ExternalQueryMemoryIT.awaitCsvProducing("admission_memory");

            assertBusy(
                () -> assertThat("coordinator node-wide query memory must exceed 2 KiB", scheduler.memoryBytes(), greaterThan(2048L)),
                30,
                TimeUnit.SECONDS
            );
            long observedBytes = scheduler.memoryBytes();
            long targetBytes = observedBytes / 2;
            long heapMax = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
            double percent = targetBytes * 100.0d / heapMax;
            long limitBytes = (long) (heapMax * (percent / 100.0d));
            assertThat("computed memory limit must be positive", limitBytes, greaterThan(0L));

            setMaxInFlightQueryMemory(percent);

            Exception rejected = expectThrows(Exception.class, () -> {
                try (
                    var ignored = coordClient.execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("ROW 1"))
                        .actionGet(30, TimeUnit.SECONDS)
                ) {
                    fail("expected 429 rejection when node query memory exceeds limit");
                }
            });
            assertThat(ExceptionsHelper.status(rejected), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejected.getMessage(), containsString("query memory"));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse first = paused.actionGet(60, TimeUnit.SECONDS)) {
                assertThat(first.columns().size(), equalTo(2));
            }
            assertBusy(
                () -> assertThat("coordinator node-wide query memory must drop below limit", scheduler.memoryBytes(), lessThan(limitBytes)),
                30,
                TimeUnit.SECONDS
            );
            assertRowAdmitted(coordClient);
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            setMaxInFlightQueryMemory(null);
        }
    }

    public void testCountLimitStream() throws Exception {
        ExternalQueryMemoryIT.assumeExternalCsv();
        String coord = singleCoordinator();
        Client coordClient = client(coord);
        var idleSubscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(coordClient, syncEsqlQueryRequest("ROW 1"), idleSubscriber);
        assertThat(idleSubscriber.rowCount.get(), equalTo(1));

        ExternalAsyncStopAndCancelIT.trickleHold = new CountDownLatch(1);
        try {
            setMaxInFlightQueries(1);
            ActionFuture<EsqlQueryResponse> paused = ExternalQueryMemoryIT.startPausedCsv(coordClient, "admission_stream");
            ExternalQueryMemoryIT.awaitCsvProducing("admission_stream");

            Exception rejected = expectThrows(
                Exception.class,
                () -> StreamQueryTestUtils.executeStreamRequest(
                    coordClient,
                    syncEsqlQueryRequest("ROW 1"),
                    new StreamQueryTestUtils.CountingStreamSubscriber()
                )
            );
            assertThat(ExceptionsHelper.status(rejected), equalTo(RestStatus.TOO_MANY_REQUESTS));
            assertThat(rejected.getMessage(), containsString("in-flight queries"));

            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            try (EsqlQueryResponse first = paused.actionGet(60, TimeUnit.SECONDS)) {
                assertThat(first.columns().size(), equalTo(2));
            }
            assertBusy(() -> {
                var recoveredSubscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
                StreamQueryTestUtils.executeStreamRequest(coordClient, syncEsqlQueryRequest("ROW 1"), recoveredSubscriber);
                assertThat(recoveredSubscriber.rowCount.get(), equalTo(1));
            });
        } finally {
            ExternalAsyncStopAndCancelIT.trickleHold.countDown();
            setMaxInFlightQueries(null);
        }
    }

    private static String singleCoordinator() {
        String[] nodes = internalCluster().getNodeNames();
        assertThat("expected single-node cluster", nodes.length, equalTo(1));
        return nodes[0];
    }

    private static void assertRowAdmitted(Client coordClient) {
        try (
            EsqlQueryResponse response = coordClient.execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("ROW 1"))
                .actionGet(30, TimeUnit.SECONDS)
        ) {
            assertThat(response.columns().size(), equalTo(1));
        }
    }

    private static void awaitAsyncCsvProducing(String coord, TaskId asyncTaskId) throws Exception {
        assertTrue(
            "storage fixture must receive the EXTERNAL read request",
            ExternalAsyncStopAndCancelIT.requestArrived.await(30, TimeUnit.SECONDS)
        );
        assertBusy(
            () -> assertThat(
                "producer must be in the trickle phase",
                ExternalAsyncStopAndCancelIT.trickleBytesServed.get(),
                greaterThan(0)
            ),
            30,
            TimeUnit.SECONDS
        );
        QueryScheduler scheduler = internalCluster().getInstance(SearchService.class, coord).queryScheduler();
        assertBusy(() -> {
            assertThat("async query must hold bytes while paused", scheduler.memoryBytes(asyncTaskId), greaterThan(0L));
            assertThat("async query must hold coordination slot", scheduler.coordinatingQueries(), equalTo(1));
        }, 30, TimeUnit.SECONDS);
    }

    private void setMaxInFlightQueries(@Nullable Integer limit) {
        Settings.Builder settings = Settings.builder();
        if (limit == null) {
            settings.putNull(SearchService.MAX_IN_FLIGHT_QUERIES.getKey());
        } else {
            settings.put(SearchService.MAX_IN_FLIGHT_QUERIES.getKey(), limit);
        }
        client().admin().cluster().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(settings).get();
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
