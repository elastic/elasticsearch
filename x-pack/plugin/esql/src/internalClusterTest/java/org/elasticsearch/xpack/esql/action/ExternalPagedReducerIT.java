/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Coordinator-only reducing plans (STATS, TopN, LIMIT BY) page the listing when
 * {@code external_paged_reducers} is on. Results match the eager path; an empty first
 * page still refills; cancel while parked on STATS refill does not leak the query task.
 * One data node so adaptive (no {@code coordinator_only} pin) is also coordinator-only.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalPagedReducerIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 6;
    private static final int ROWS_PER_FILE = 2;
    private static final int PAGE_SIZE = 2;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @After
    public void resetListingCounts() {
        CountingStorageProvider.reset();
    }

    public void testStatsCountEqualsEager() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_count", FILES, ROWS_PER_FILE);
        assertPagedEqualsEager(dataset, "FROM " + dataset + " | STATS c = COUNT(*)");
    }

    public void testStatsByEqualsEager() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_by", FILES, ROWS_PER_FILE);
        assertPagedEqualsEager(dataset, "FROM " + dataset + " | STATS c = COUNT(*) BY grp | SORT grp");
    }

    public void testTopNEqualsEager() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("topn", FILES, ROWS_PER_FILE);
        assertPagedEqualsEager(dataset, "FROM " + dataset + " | SORT id | LIMIT 10");
    }

    public void testLimitByEqualsEager() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("limit_by", FILES, ROWS_PER_FILE);
        // Row identity for LIMIT BY depends on file order; compare per-group counts.
        assertPagedEqualsEager(dataset, "FROM " + dataset + " | LIMIT 2 BY grp | STATS c = COUNT(*) BY grp | SORT grp");
    }

    /**
     * Page 1 files do not match the filter. The operator must refill later pages; the count is
     * the later files only. A partition-pruned 0-split page is the same operator path, unit-tested
     * on {@code placeCoordinatorScan}; a hive {@code WHERE year=} is a listing hint and stays eager.
     */
    public void testEmptyPageOneStillRefills() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvActionDataset("empty_page1", FILES, ROWS_PER_FILE, f -> f >= PAGE_SIZE);
        String coordinator = internalCluster().getNodeNames()[0];
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + dataset + " | WHERE action == \"REJECT\" | STATS c = COUNT(*)",
                pagedReducers()
            )
        ) {
            long rejectRows = (long) (FILES - PAGE_SIZE) * ROWS_PER_FILE;
            assertThat(getValuesList(response).get(0).get(0), equalTo(rejectRows));
        }
        assertThat(
            "operator must list later pages rather than stop after a filter-empty page 1",
            CountingStorageProvider.listingPages(),
            greaterThan(1L)
        );
    }

    /**
     * Page 1 lists objects the glob then drops ({@code .txt} before {@code .csv}), so planning
     * yields 0 splits plus a continuation. Self-assign of that empty list must still dispatch
     * so the operator can refill. Schema is warmed first: a cold {@code first_file_wins}
     * listing with page size 2 would only see the {@code .txt} keys and never infer columns.
     */
    public void testZeroSplitPageOneStillRefills() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        Path dir = createTempDir();
        Files.writeString(dir.resolve("aaa.txt"), "not csv\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("aab.txt"), "not csv\n", StandardCharsets.UTF_8);
        for (int f = 0; f < FILES; f++) {
            StringBuilder sb = new StringBuilder("id,grp\n");
            for (int r = 0; r < ROWS_PER_FILE; r++) {
                int id = f * ROWS_PER_FILE + r;
                sb.append(id).append(",g").append(f % 3).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        String dataset = registerDataset("zero_split_page1", glob, Map.of("format", "csv", "schema_resolution", "first_file_wins"));
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) FILES * ROWS_PER_FILE));
        }
        assertThat(
            "0-split page 1 must list later pages rather than drop the empty self-assign",
            CountingStorageProvider.listingPages(),
            greaterThan(1L)
        );
    }

    /**
     * Single-node adaptive (no {@code coordinator_only} pin) still pages a reducing plan: eligible
     * workers ⊆ {local}.
     */
    public void testAdaptiveSingleNodePagesWithoutPin() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("adaptive_single", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        QueryPragmas adaptive = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).build());
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", adaptive)) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) FILES * ROWS_PER_FILE));
        }
        assertThat(CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
    }

    /**
     * One streamed leaf (multi-page) plus one eager leaf (single file, no continuation).
     */
    public void testUnionStreamedAndEagerLeaf() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String streamed = registerCsvDataset("union_streamed", FILES, ROWS_PER_FILE);
        String eager = registerCsvDataset("union_eager", 1, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, streamed);
        warmSchema(coordinator, eager);

        String q = "FROM " + streamed + ", " + eager + " | STATS c = COUNT(*)";
        List<List<Object>> expected;
        try (EsqlQueryResponse response = query(coordinator, q, eagerPragmas())) {
            expected = getValuesList(response);
        }
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, q, pagedReducers())) {
            assertThat(getValuesList(response), equalTo(expected));
        }
    }

    public void testStreamedStatsReturnsPlanningBreakerToBaseline() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("breaker_stats", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        awaitRequestBreakerZero(coordinator);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) FILES * ROWS_PER_FILE));
        }
        awaitRequestBreakerZero(coordinator);
    }

    public void testStatsListsEachPageOnce() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_list_once", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) FILES * ROWS_PER_FILE));
        }
        assertThat("one LIST per page, no relist", CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
    }

    /**
     * Cancel while parked on a STATS refill LIST. The query task must not leak.
     */
    public void testCancelWhileParkedOnStatsRefill() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_cancel_refill", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.holdOnResume();
        String marker = "paged_stats_refill_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | STATS c = COUNT(*)";
        EsqlQueryRequest request = syncEsqlQueryRequest(q);
        request.pragmas(pagedReducers()).acceptedPragmaRisks(true);
        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, request);
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            cancelThenReleaseHold(coordinator, marker);
            Exception thrown = expectThrows(Exception.class, () -> {
                try (var ignored = future.actionGet(60, TimeUnit.SECONDS)) {
                    fail("cancel must fail the STATS query parked on refill");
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
                assertThat("cancelled STATS refill must not leak the query task", leftover, equalTo(0L));
            });
            awaitRequestBreakerZero(coordinator);
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }
    }

    public void testListingCapFailureReturnsPlanningBreakerToBaseline() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("breaker_refill_fail", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        // Fresh listing: a warm complete list would miss the listed-objects cap.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        awaitRequestBreakerZero(coordinator);
        updateClusterSettings(Settings.builder().put("esql.external.max_listed_objects", 3));
        try {
            Exception thrown = expectThrows(
                Exception.class,
                () -> query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", pagedReducers()).close()
            );
            assertThat(ExceptionsHelper.unwrapCause(thrown).getMessage(), containsString("max_listed_objects"));
            awaitRequestBreakerZero(coordinator);
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_listed_objects"));
        }
    }

    private void assertPagedEqualsEager(String dataset, String query) throws Exception {
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        List<List<Object>> expected;
        try (EsqlQueryResponse response = query(coordinator, query, eagerPragmas())) {
            expected = getValuesList(response);
        }
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, query, pagedReducers())) {
            assertThat(getValuesList(response), equalTo(expected));
        }
    }

    private void warmSchema(String coordinator, String dataset) {
        query(coordinator, "FROM " + dataset + " | LIMIT 1", eagerPragmas()).close();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
    }

    private EsqlQueryResponse query(String coordinator, String query, QueryPragmas pragmas) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas).acceptedPragmaRisks(true);
        return client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet();
    }

    private static QueryPragmas pagedReducers() {
        return new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .build()
        );
    }

    private static QueryPragmas eagerPragmas() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only").build());
    }

    private void awaitRequestBreakerZero(String coordinator) throws Exception {
        // Prior or warmup responses release request-breaker bytes asynchronously after actionGet() returns.
        assertBusy(() -> assertThat(requestBreakerUsed(coordinator), equalTo(0L)));
    }

    private long requestBreakerUsed(String node) {
        return internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST).getUsed();
    }

    private void cancelThenReleaseHold(String coordinator, String marker) throws Exception {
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
        CountingStorageProvider.resumeRelease().countDown();
    }

    private String registerCsvDataset(String name, int fileCount, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            StringBuilder sb = new StringBuilder("id,grp\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(",g").append(f % 3).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        return registerDataset(name, glob, Map.of("format", "csv", "schema_resolution", "first_file_wins"));
    }

    private String registerCsvActionDataset(String name, int fileCount, int rowsPerFile, IntPredicate matchingFile) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            boolean reject = matchingFile.test(f);
            StringBuilder sb = new StringBuilder("id,action\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(',').append(reject ? "REJECT" : "ACCEPT").append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        return registerDataset(name, glob, Map.of("format", "csv", "schema_resolution", "first_file_wins"));
    }
}
