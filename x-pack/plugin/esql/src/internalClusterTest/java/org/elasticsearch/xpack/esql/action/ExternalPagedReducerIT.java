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
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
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
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class, NdJsonDataSourcePlugin.class, ParquetDataSourcePlugin.class);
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
        String dataset = registerCsvActionDataset(
            "empty_page1",
            FILES,
            ROWS_PER_FILE,
            f -> f >= PAGE_SIZE,
            Map.of("partition_sample_size", 1)
        );
        String coordinator = internalCluster().getNodeNames()[0];
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE action == \"REJECT\" | SORT id", pagedReducers())
        ) {
            int rejectRows = (FILES - PAGE_SIZE) * ROWS_PER_FILE;
            assertThat(getValuesList(response).size(), equalTo(rejectRows));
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
        String dataset = registerDataset(
            "zero_split_page1",
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        String q = "FROM " + dataset + " | SORT id";
        List<List<Object>> pagedRows;
        EsqlQueryProfile pagedProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers())) {
            pagedRows = getValuesList(response);
            assertThat(pagedRows.size(), equalTo(FILES * ROWS_PER_FILE));
            pagedProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(
            "0-split page 1 must list later pages rather than drop the empty self-assign",
            CountingStorageProvider.listingPages(),
            greaterThan(1L)
        );
        EsqlQueryProfile eagerProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(pagedRows));
            eagerProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(eagerProfile.filesScanned(), equalTo(FILES));
        assertThat(eagerProfile.splitsScanned(), equalTo(FILES));
        assertThat(eagerProfile.bytesPlanned(), greaterThan(0L));
        assertThat(pagedProfile.filesScanned(), equalTo(eagerProfile.filesScanned()));
        assertThat(pagedProfile.splitsScanned(), equalTo(eagerProfile.splitsScanned()));
        assertThat(pagedProfile.bytesPlanned(), equalTo(eagerProfile.bytesPlanned()));
    }

    public void testStatsCountProfileMatchesEager() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_profile", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);

        String q = "FROM " + dataset + " | STATS s = SUM(id), c = COUNT(*)";
        long planningBytesPerList = 128L;
        EsqlQueryProfile pagedTc1 = null;
        EsqlQueryProfile pagedTc4 = null;
        List<List<Object>> pagedRows = null;
        for (int tc : List.of(1, 4)) {
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(PAGE_SIZE);
            CountingStorageProvider.recordPlanningIoPerList(planningBytesPerList);
            try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers(tc))) {
                assertThat("tc=" + tc, CountingStorageProvider.listingPages(), equalTo(0L));
                if (tc == 1) {
                    pagedRows = getValuesList(response);
                    pagedTc1 = response.getExecutionInfo().queryProfile();
                } else {
                    assertThat(getValuesList(response), equalTo(pagedRows));
                    pagedTc4 = response.getExecutionInfo().queryProfile();
                    assertThat(externalScanStatuses(response).size(), greaterThanOrEqualTo(2));
                }
            }
        }

        EsqlQueryProfile eagerProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(pagedRows));
            eagerProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(eagerProfile.filesScanned(), equalTo(FILES));
        assertThat(eagerProfile.splitsScanned(), equalTo(FILES));
        assertThat(eagerProfile.bytesPlanned(), greaterThan(0L));
        for (EsqlQueryProfile pagedProfile : List.of(pagedTc1, pagedTc4)) {
            assertThat(pagedProfile.filesScanned(), equalTo(eagerProfile.filesScanned()));
            assertThat(pagedProfile.splitsScanned(), equalTo(eagerProfile.splitsScanned()));
            assertThat(pagedProfile.bytesPlanned(), equalTo(eagerProfile.bytesPlanned()));
            assertThat(pagedProfile.bytesScanned(), equalTo(eagerProfile.bytesScanned()));
            // Phase 2 reuses Phase 1's complete listing, so paged adds 0 planning LISTs.
            assertThat(pagedProfile.externalPlanningRequests() - pagedProfile.externalResolutionRequests(), equalTo(0L));
            assertThat(pagedProfile.externalPlanningBytesRead() - pagedProfile.externalResolutionBytesRead(), equalTo(0L));
        }
        assertThat(pagedTc4.externalResolutionRequests(), equalTo(0L));
        assertThat(pagedTc4.externalPlanningRequests(), equalTo(0L));
        assertThat(pagedTc4.externalPlanningBytesRead(), equalTo(0L));
    }

    /**
     * Smoke guard for paged {@code LIMIT} with profiling enabled: {@code FROM | LIMIT 1} is a pushed
     * limit where {@code shouldQuiesceBeforeRefill()} returns {@code false}, so producers can still
     * append later pages before the first row is delivered. Verifies no crash, {@code bytesPlanned > 0},
     * and at least Page 1 ({@code PAGE_SIZE .. FILES}) is counted.
     */
    public void testPagedLimitEarlyStopProfile() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("limit_profile", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = queryWithProfile(coordinator, "FROM " + dataset + " | LIMIT 1", pagedReducers())) {
            assertThat(getValuesList(response).size(), equalTo(1));
            EsqlQueryProfile profile = response.getExecutionInfo().queryProfile();
            assertThat(profile.filesScanned(), greaterThanOrEqualTo(PAGE_SIZE));
            assertThat(profile.filesScanned(), lessThanOrEqualTo(FILES));
            assertThat(profile.splitsScanned(), greaterThanOrEqualTo(PAGE_SIZE));
            assertThat(profile.splitsScanned(), lessThanOrEqualTo(FILES));
            assertThat(profile.bytesPlanned(), greaterThan(0L));
        }
    }

    /**
     * Release-build {@code WHERE | LIMIT} query that must refill through the last listing page
     * (only the last file matches). Runs with default pragmas (no snapshot-only
     * {@code external_paged_reducers}), so Page-1-only scan or planning-I/O accounting fails.
     * Uses {@code partition_sample_size = 1} without a warmup query so neither Phase 1 nor a prior
     * warmup populates the prefix or complete listing cache before the profiled query runs.
     */
    public void testReleaseBuildLimitRefillProfile() throws Exception {
        String dataset = registerCsvActionDataset(
            "release_limit_refill_profile",
            FILES,
            ROWS_PER_FILE,
            f -> f == FILES - 1,
            Map.of("partition_sample_size", 1)
        );
        String coordinator = internalCluster().getNodeNames()[0];

        long planningBytesPerList = 128L;
        String q = "FROM " + dataset + " | WHERE action == \"REJECT\" | LIMIT 10";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.recordPlanningIoPerList(planningBytesPerList);
        EsqlQueryProfile pagedProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, null)) {
            assertThat(getValuesList(response).size(), equalTo(ROWS_PER_FILE));
            pagedProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
        assertThat(pagedProfile.filesScanned(), equalTo(FILES));
        assertThat(pagedProfile.splitsScanned(), equalTo(FILES));
        assertThat(pagedProfile.bytesPlanned(), greaterThan(0L));
        assertThat(pagedProfile.externalPlanningRequests() - pagedProfile.externalResolutionRequests(), equalTo((long) FILES / PAGE_SIZE));
        assertThat(
            pagedProfile.externalPlanningBytesRead() - pagedProfile.externalResolutionBytesRead(),
            equalTo((long) (FILES / PAGE_SIZE) * planningBytesPerList)
        );

        QueryPragmas eager = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        CountingStorageProvider.reset();
        CountingStorageProvider.recordPlanningIoPerList(planningBytesPerList);
        EsqlQueryProfile eagerProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, eager)) {
            assertThat(getValuesList(response).size(), equalTo(ROWS_PER_FILE));
            eagerProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(pagedProfile.bytesPlanned(), equalTo(eagerProfile.bytesPlanned()));
    }

    /**
     * Single-node adaptive (no {@code coordinator_only} pin) still pages a reducing plan: eligible
     * workers ⊆ {local}.
     */
    public void testAdaptiveSingleNodePagesWithoutPin() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("adaptive_single", FILES, ROWS_PER_FILE, Map.of("partition_sample_size", 1));
        String coordinator = internalCluster().getNodeNames()[0];
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        QueryPragmas adaptive = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).build());
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | SORT id", adaptive)) {
            assertThat(getValuesList(response).size(), equalTo(FILES * ROWS_PER_FILE));
        }
        assertThat(CountingStorageProvider.listingPages(), equalTo((long) FILES / PAGE_SIZE));
    }

    /**
     * One streamed leaf (multi-page) plus one eager leaf (single file, complete Phase 1 listing).
     */
    public void testUnionStreamedAndEagerLeaf() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String streamed = registerCsvDataset("union_streamed", FILES, ROWS_PER_FILE, Map.of("partition_sample_size", 1));
        String eager = registerCsvDataset("union_eager", 1, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, eager);

        String q = "FROM " + streamed + ", " + eager + " | SORT id";
        List<List<Object>> expected;
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        EsqlQueryProfile pagedProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, pagedReducers())) {
            expected = getValuesList(response);
            pagedProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(
            "streamed leaf must page (3 pages); single-file eager leaf reuses Phase 1 listing (0 pages)",
            CountingStorageProvider.listingPages(),
            equalTo((long) FILES / PAGE_SIZE)
        );
        EsqlQueryProfile eagerProfile;
        try (EsqlQueryResponse response = queryWithProfile(coordinator, q, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(expected));
            eagerProfile = response.getExecutionInfo().queryProfile();
        }
        assertThat(eagerProfile.filesScanned(), equalTo(FILES + 1));
        assertThat(eagerProfile.splitsScanned(), equalTo(FILES + 1));
        assertThat(eagerProfile.bytesPlanned(), greaterThan(0L));
        assertThat(pagedProfile.filesScanned(), equalTo(eagerProfile.filesScanned()));
        assertThat(pagedProfile.splitsScanned(), equalTo(eagerProfile.splitsScanned()));
        assertThat(pagedProfile.bytesPlanned(), equalTo(eagerProfile.bytesPlanned()));
    }

    public void testStreamedStatsReturnsPlanningBreakerToBaseline() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("breaker_stats", FILES, ROWS_PER_FILE, Map.of("partition_sample_size", 1));
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        awaitRequestBreakerZero(coordinator);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | SORT id", pagedReducers())) {
            assertThat(getValuesList(response).size(), equalTo(FILES * ROWS_PER_FILE));
        }
        assertThat("breaker cleanup test must exercise multiple Phase 2 pages", CountingStorageProvider.listingPages(), greaterThan(1L));
        awaitRequestBreakerZero(coordinator);
    }

    public void testStatsListsEachPageOnce() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_list_once", FILES, ROWS_PER_FILE);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS s = SUM(id), c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(1), equalTo((long) FILES * ROWS_PER_FILE));
        }
        assertThat("cold STATS lists once in Phase 1, 0 in Phase 2", CountingStorageProvider.listingPasses(), equalTo(1L));
        assertThat("cold STATS reuses Phase 1 listing without Phase 2 pages", CountingStorageProvider.listingPages(), equalTo(0L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | STATS s = SUM(id), c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(1), equalTo((long) FILES * ROWS_PER_FILE));
        }
        assertThat("warm STATS hits cache in Phase 1", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("warm STATS reuses Phase 1 listing without Phase 2 pages", CountingStorageProvider.listingPages(), equalTo(0L));
    }

    /**
     * Cancel while parked on a reducing refill LIST. The query task must not leak.
     */
    public void testCancelWhileParkedOnStatsRefill() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String dataset = registerCsvDataset("stats_cancel_refill", FILES, ROWS_PER_FILE, Map.of("partition_sample_size", 1));
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchema(coordinator, dataset);
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.holdOnResume();
        String marker = "paged_stats_refill_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | SORT id";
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

    /**
     * Ungrouped {@code STATS COUNT(*)} over a wildcard-folder CSV glob with
     * {@code external_paged_reducers} must bound Phase 1 to {@code partition_sample_size} and
     * page Phase 2, while Parquet ungrouped {@code STATS} still lists {@code UNBOUNDED} in Phase 1.
     */
    public void testUngroupedWildcardFolderStatsPagesInsteadOfHoldingFullListing() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        int folders = 10;
        int filesPerFolder = 4;
        Path csvRoot = createTempDir();
        List<Path> csvChildFolders = new ArrayList<>(folders);
        for (int folder = 0; folder < folders; folder++) {
            Path sub = csvRoot.resolve(String.format(Locale.ROOT, "f%02d", folder));
            Files.createDirectories(sub);
            csvChildFolders.add(sub);
            for (int f = 0; f < filesPerFolder; f++) {
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                    "id,v\n" + f + ",x\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String csvGlob = CountingStorageProvider.location(csvRoot) + "/*/*.csv";
        String csvDataset = registerDataset(
            "wildcard_csv_stats",
            csvGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );

        String coordinator = internalCluster().getNodeNames()[0];
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + csvDataset + " | STATS c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) folders * filesPerFolder));
        }
        assertThat(
            "wildcard-folder CSV ungrouped STATS must page Phase 2 instead of listing UNBOUNDED in Phase 1",
            CountingStorageProvider.listingPages(),
            greaterThan(0L)
        );
        assertChildFolderPaging(csvChildFolders, "wildcard-folder CSV ungrouped STATS");
        awaitRequestBreakerZero(coordinator);

        // Guard: Parquet ungrouped STATS must still list UNBOUNDED in Phase 1 (0 Phase-2 pages).
        Path pqRoot = createTempDir();
        int pqFilesPerFolder = 2;
        for (int folder = 0; folder < folders; folder++) {
            Path sub = pqRoot.resolve(String.format(Locale.ROOT, "f%02d", folder));
            Files.createDirectories(sub);
            for (int f = 0; f < pqFilesPerFolder; f++) {
                writeParquet(sub.resolve(String.format(Locale.ROOT, "part-%02d.parquet", f)), 1, 1024);
            }
        }
        String pqGlob = CountingStorageProvider.location(pqRoot) + "/*/*.parquet";
        String pqDataset = registerDataset(
            "wildcard_pq_stats",
            pqGlob,
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + pqDataset + " | STATS c = COUNT(*)", pagedReducers())) {
            assertThat(getValuesList(response).get(0).get(0), equalTo((long) folders * pqFilesPerFolder));
        }
        assertThat("Parquet ungrouped STATS must still list UNBOUNDED in Phase 1", CountingStorageProvider.listingPages(), equalTo(0L));
        awaitRequestBreakerZero(coordinator);
    }

    public void testUngroupedStatsWithInferredPartitionColumnsKeepsBaseResult() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        Path root = createTempDir();
        Path p1 = root.resolve("p=1");
        Path pus = root.resolve("p=us");
        Files.createDirectories(p1);
        Files.createDirectories(pus);
        Files.writeString(p1.resolve("a.csv"), "id,v\n1,a\n", StandardCharsets.UTF_8);
        Files.writeString(pus.resolve("b.csv"), "id,v\n2,b\n", StandardCharsets.UTF_8);
        String glob = CountingStorageProvider.location(root) + "/*/*.csv";
        String inferredDs = registerDataset(
            "inferred_part_stats",
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );

        String coordinator = internalCluster().getNodeNames()[0];
        List<List<Object>> expected;
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + inferredDs + " | STATS c = COUNT(p), n = COUNT(*)", eagerPragmas())
        ) {
            expected = getValuesList(response);
        }
        assertThat(expected, equalTo(List.of(List.of(2L, 2L))));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + inferredDs + " | STATS c = COUNT(p), n = COUNT(*)", pagedReducers())
        ) {
            assertThat(getValuesList(response), equalTo(expected));
        }
        assertThat(
            "inferred partition column must drop the Phase 1 bound and resolve eagerly",
            CountingStorageProvider.listingPages(),
            equalTo(0L)
        );
        awaitRequestBreakerZero(coordinator);

        // Uniform declared partition_types also drops the Phase 1 bound and resolves eagerly (no partial partition trap).
        Path p3 = root.resolve("p=3");
        Files.createDirectories(p3);
        Files.writeString(p3.resolve("c.csv"), "id,v\n3,c\n", StandardCharsets.UTF_8);
        String declaredDs = registerDataset(
            "declared_part_stats",
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_types", "p:keyword")
        );
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + declaredDs + " | STATS c = COUNT(p), n = COUNT(*)", pagedReducers())
        ) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(3L, 3L))));
        }
        assertThat(
            "uniform declared partition_types also falls back to eager resolution when partition keys are detected",
            CountingStorageProvider.listingPages(),
            equalTo(0L)
        );
        awaitRequestBreakerZero(coordinator);

        // Mismatched partition keys (p=1 vs q=us) with declared partition_types=p:keyword and physical field p must match base (2, 2).
        Path mismatchRoot = createTempDir();
        Path mp = mismatchRoot.resolve("p=1");
        Path mq = mismatchRoot.resolve("q=us");
        Files.createDirectories(mp);
        Files.createDirectories(mq);
        Files.writeString(mp.resolve("a.csv"), "p,id\n10,1\n", StandardCharsets.UTF_8);
        Files.writeString(mq.resolve("b.csv"), "p,id\n20,2\n", StandardCharsets.UTF_8);
        String mismatchGlob = CountingStorageProvider.location(mismatchRoot) + "/*/*.csv";
        String mismatchDs = registerDataset(
            "mismatch_part_stats",
            mismatchGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_types", "p:keyword")
        );
        List<List<Object>> mismatchExpected;
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + mismatchDs + " | STATS c = COUNT(p), n = COUNT(*)", eagerPragmas())
        ) {
            mismatchExpected = getValuesList(response);
        }
        assertThat(mismatchExpected, equalTo(List.of(List.of(2L, 2L))));
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + mismatchDs + " | STATS c = COUNT(p), n = COUNT(*)", pagedReducers())
        ) {
            assertThat(getValuesList(response), equalTo(mismatchExpected));
        }
        assertThat(
            "mismatched partition keys must drop Phase 1 bound and resolve eagerly",
            CountingStorageProvider.listingPages(),
            equalTo(0L)
        );
        awaitRequestBreakerZero(coordinator);
    }

    public void testExactSampleSizeEqualityWhenEofKnownKeepsCompleteListingShortcut() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        Path root = createTempDir();
        Path y2024 = root.resolve("year=2024");
        Path y2023 = root.resolve("year=2023");
        Files.createDirectories(y2024);
        Files.createDirectories(y2023);
        for (int f = 0; f < 4; f++) {
            Files.writeString(y2024.resolve("part-" + f + ".csv"), "id,v\n" + f + ",x\n", StandardCharsets.UTF_8);
        }
        Files.writeString(y2023.resolve("other.csv"), "id,v\n9,y\n", StandardCharsets.UTF_8);
        String glob = CountingStorageProvider.location(root) + "/**" + "/*.csv";
        String ds = registerDataset(
            "exact_sample_eq",
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 4, "partition_types", "year:integer")
        );
        String coordinator = internalCluster().getNodeNames()[0];
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        EsqlQueryProfile profile;
        try (
            EsqlQueryResponse response = queryWithProfile(
                coordinator,
                "FROM " + ds + " | WHERE year == 2024 | STATS c = COUNT(*)",
                pagedReducers()
            )
        ) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(4L))));
            profile = response.getExecutionInfo().queryProfile();
        }
        assertThat(
            "exact sample_size equality with known EOF must keep complete listing and avoid Phase 2 paging",
            CountingStorageProvider.listingPages(),
            equalTo(0L)
        );
        assertThat(
            "exact sample_size equality with known EOF must not issue Phase 2 planning requests",
            profile.externalPlanningRequests(),
            equalTo(profile.externalResolutionRequests())
        );
        awaitRequestBreakerZero(coordinator);
    }

    /**
     * Regression pins for wildcard-folder reducing scans that page via {@code SlotListingCoordinator}:
     * grouped {@code STATS}, {@code SORT | LIMIT} (TopN), NDJSON extension-inferred ungrouped
     * {@code STATS}, multi-level {@code *&#x2F;*&#x2F;*.csv}, and Hive {@code p=*&#x2F;} grouped {@code STATS}.
     * Also pins bounded {@code REQUEST} breaker usage while a resumed folder LIST is parked and
     * verifies warm repeats re-page ({@code listingPages() > 0}) because fan-out does not EOF-promote.
     */
    public void testWildcardFolderReducingScansPageAndBoundQueryHeld() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String coordinator = internalCluster().getNodeNames()[0];

        // 1. Wildcard-folder CSV grouped STATS + late gated-LIST queryHeld bound + warm-repeat re-page pin.
        // 40 folders * 10 files (5 pages/folder -> 160 resumed LIST calls at PAGE_SIZE=2) = 400 files.
        // Park at resumed call #120 so >= 240 files were already consumed before sampling REQUEST breaker memory.
        int folders = 40;
        int filesPerFolder = 10;
        int totalFiles = folders * filesPerFolder;
        int resumeHoldAfter = 120;
        Path csvRoot = createTempDir();
        List<Path> csvChildFolders = new ArrayList<>(folders);
        for (int folder = 0; folder < folders; folder++) {
            Path sub = csvRoot.resolve(String.format(Locale.ROOT, "f%02d", folder));
            Files.createDirectories(sub);
            csvChildFolders.add(sub);
            for (int f = 0; f < filesPerFolder; f++) {
                int id = folder * filesPerFolder + f;
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                    "id,grp\n" + id + ",g" + (folder % 3) + "\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String csvGlob = CountingStorageProvider.location(csvRoot) + "/*/*.csv";
        String groupedDataset = registerDataset(
            "wildcard_csv_grouped_stats",
            csvGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String groupedQuery = "FROM " + groupedDataset + " | STATS c = COUNT(*) BY grp | SORT grp";
        awaitRequestBreakerZero(coordinator);

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        CountingStorageProvider.holdOnResumeAfter(resumeHoldAfter);
        EsqlQueryRequest gatedRequest = syncEsqlQueryRequest(groupedQuery);
        gatedRequest.pragmas(pagedReducers(1)).acceptedPragmaRisks(true);
        CleanupQueryFuture gatedFuture = new CleanupQueryFuture();
        client(coordinator).execute(EsqlQueryAction.INSTANCE, gatedRequest, gatedFuture);
        List<List<Object>> groupedPagedRows = null;
        long queryHeld;
        try {
            try {
                boolean resumeArrived = CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS);
                assertTrue("expected resumed folder LIST #" + resumeHoldAfter + " to hit holdOnResumeAfter gate", resumeArrived);
                queryHeld = requestBreakerUsed(coordinator);
            } finally {
                if (CountingStorageProvider.resumeRelease() != null) {
                    CountingStorageProvider.resumeRelease().countDown();
                }
            }
            try (EsqlQueryResponse response = gatedFuture.awaitResponse(60, TimeUnit.SECONDS)) {
                groupedPagedRows = getValuesList(response);
            }
            long consumedFloorBytes = (long) resumeHoldAfter * PAGE_SIZE * FileList.LISTING_BYTES_PER_ENTRY;
            long fullListingBytes = (long) totalFiles * FileList.LISTING_BYTES_PER_ENTRY;
            assertThat("expected non-noop REQUEST breaker reservation while query is running", queryHeld, greaterThan(0L));
            assertThat(
                "parked wildcard-folder grouped STATS must release consumed pages (" + queryHeld + " >= " + consumedFloorBytes + ")",
                queryHeld,
                lessThan(consumedFloorBytes)
            );
            assertThat(
                "parked wildcard-folder grouped STATS must hold less than full listing (" + queryHeld + " >= " + fullListingBytes + ")",
                queryHeld,
                lessThan(fullListingBytes)
            );
        } catch (Throwable t) {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            if (groupedPagedRows == null) {
                try (EsqlQueryResponse ignored = gatedFuture.awaitResponse(60, TimeUnit.SECONDS)) {
                    // Drain and close response so no pages/breaker bytes leak when an earlier check fails.
                } catch (Exception ignored) {
                    // Any late completion racing timeout/cancel is closed by CleanupQueryFuture.onResponse.
                }
            }
            throw t;
        } finally {
            gatedFuture.abandonAndCancel();
        }
        assertThat("cold grouped STATS must page Phase 2", CountingStorageProvider.listingPages(), greaterThan(0L));
        assertChildFolderPaging(csvChildFolders, "cold wildcard-folder grouped STATS");
        awaitRequestBreakerZero(coordinator);

        // Warm repeat: fan-out does not EOF-promote into listingStore, so warm repeats still re-page.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        try (EsqlQueryResponse response = query(coordinator, groupedQuery, pagedReducers())) {
            assertThat(getValuesList(response), equalTo(groupedPagedRows));
        }
        assertThat(
            "warm wildcard-folder repeat must re-page without fan-out EOF promotion",
            CountingStorageProvider.listingPages(),
            greaterThan(0L)
        );
        assertChildFolderPaging(csvChildFolders, "warm wildcard-folder grouped STATS");
        awaitRequestBreakerZero(coordinator);

        try (EsqlQueryResponse response = query(coordinator, groupedQuery, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(groupedPagedRows));
        }
        awaitRequestBreakerZero(coordinator);

        // 2. Wildcard-folder CSV SORT | LIMIT 10 (TopN) on its own uncached location.
        Path topNRoot = createTempDir();
        int topNFolders = 10;
        int shapeFilesPerFolder = 6;
        List<Path> topNChildFolders = new ArrayList<>(topNFolders);
        for (int folder = 0; folder < topNFolders; folder++) {
            Path sub = topNRoot.resolve(String.format(Locale.ROOT, "t%02d", folder));
            Files.createDirectories(sub);
            topNChildFolders.add(sub);
            for (int f = 0; f < shapeFilesPerFolder; f++) {
                int id = folder * shapeFilesPerFolder + f;
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                    "id,grp\n" + id + ",g" + (folder % 3) + "\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String topNDataset = registerDataset(
            "wildcard_csv_topn",
            CountingStorageProvider.location(topNRoot) + "/*/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String topNQuery = "FROM " + topNDataset + " | SORT id | LIMIT 10";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> topNPagedRows;
        try (EsqlQueryResponse response = query(coordinator, topNQuery, pagedReducers())) {
            topNPagedRows = getValuesList(response);
        }
        assertThat("wildcard-folder SORT | LIMIT must page Phase 2", CountingStorageProvider.listingPages(), greaterThan(0L));
        assertChildFolderPaging(topNChildFolders, "wildcard-folder SORT | LIMIT");
        try (EsqlQueryResponse response = query(coordinator, topNQuery, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(topNPagedRows));
        }
        awaitRequestBreakerZero(coordinator);

        // 3. Wildcard-folder NDJSON ungrouped STATS with .ndjson extension inference.
        int ndjsonFolders = 8;
        int ndjsonFilesPerFolder = 6;
        Path ndjsonRoot = createTempDir();
        List<Path> ndjsonChildFolders = new ArrayList<>(ndjsonFolders);
        for (int folder = 0; folder < ndjsonFolders; folder++) {
            Path sub = ndjsonRoot.resolve(String.format(Locale.ROOT, "n%02d", folder));
            Files.createDirectories(sub);
            ndjsonChildFolders.add(sub);
            for (int f = 0; f < ndjsonFilesPerFolder; f++) {
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.ndjson", f)),
                    "{\"id\":" + (folder * ndjsonFilesPerFolder + f) + ",\"v\":\"x\"}\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String ndjsonGlob = CountingStorageProvider.location(ndjsonRoot) + "/*/*.ndjson";
        String ndjsonDataset = registerDataset(
            "wildcard_ndjson_stats",
            ndjsonGlob,
            Map.of("schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String ndjsonQuery = "FROM " + ndjsonDataset + " | STATS c = COUNT(*)";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> ndjsonPagedRows;
        try (EsqlQueryResponse response = query(coordinator, ndjsonQuery, pagedReducers())) {
            ndjsonPagedRows = getValuesList(response);
        }
        assertThat(ndjsonPagedRows, equalTo(List.of(List.of((long) ndjsonFolders * ndjsonFilesPerFolder))));
        assertThat("wildcard-folder NDJSON ungrouped STATS must page Phase 2", CountingStorageProvider.listingPages(), greaterThan(0L));
        assertChildFolderPaging(ndjsonChildFolders, "wildcard-folder NDJSON ungrouped STATS");
        try (EsqlQueryResponse response = query(coordinator, ndjsonQuery, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(ndjsonPagedRows));
        }
        awaitRequestBreakerZero(coordinator);

        // 4. Multi-level */*/*.csv grouped STATS (fans out at first wildcard level a0/, a1/, a2/).
        Path multiRoot = createTempDir();
        List<Path> multiChildFolders = new ArrayList<>(3);
        for (int l1 = 0; l1 < 3; l1++) {
            Path level1 = multiRoot.resolve("a" + l1);
            multiChildFolders.add(level1);
            for (int l2 = 0; l2 < 3; l2++) {
                Path sub = level1.resolve("b" + l2);
                Files.createDirectories(sub);
                for (int f = 0; f < shapeFilesPerFolder; f++) {
                    Files.writeString(
                        sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                        "id,grp\n" + f + ",g" + l1 + "\n",
                        StandardCharsets.UTF_8
                    );
                }
            }
        }
        String multiGlob = CountingStorageProvider.location(multiRoot) + "/*/*/*.csv";
        String multiDataset = registerDataset(
            "wildcard_multilevel_grouped",
            multiGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String multiQuery = "FROM " + multiDataset + " | STATS c = COUNT(*) BY grp | SORT grp";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> multiPagedRows;
        try (EsqlQueryResponse response = query(coordinator, multiQuery, pagedReducers())) {
            multiPagedRows = getValuesList(response);
        }
        assertThat("multi-level */*/*.csv grouped STATS must page Phase 2", CountingStorageProvider.listingPages(), greaterThan(0L));
        assertChildFolderPaging(multiChildFolders, "multi-level */*/*.csv grouped STATS");
        try (EsqlQueryResponse response = query(coordinator, multiQuery, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(multiPagedRows));
        }
        awaitRequestBreakerZero(coordinator);

        // 5. Hive p=*/ grouped STATS (pages, unlike Hive ungrouped STATS).
        Path hiveRoot = createTempDir();
        List<Path> hiveChildFolders = new ArrayList<>(4);
        for (String p : List.of("a", "b", "c", "d")) {
            Path sub = hiveRoot.resolve("p=" + p);
            Files.createDirectories(sub);
            hiveChildFolders.add(sub);
            for (int f = 0; f < shapeFilesPerFolder; f++) {
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                    "id,v\n" + f + ",x\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String hiveGlob = CountingStorageProvider.location(hiveRoot) + "/*/*.csv";
        String hiveDataset = registerDataset(
            "wildcard_hive_grouped",
            hiveGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_detection", "hive")
        );
        String hiveQuery = "FROM " + hiveDataset + " | STATS c = COUNT(*) BY p | SORT p";
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> hivePagedRows;
        try (EsqlQueryResponse response = query(coordinator, hiveQuery, pagedReducers())) {
            hivePagedRows = getValuesList(response);
        }
        assertThat("Hive p=*/ grouped STATS must page Phase 2", CountingStorageProvider.listingPages(), greaterThan(0L));
        assertChildFolderPaging(hiveChildFolders, "Hive p=*/ grouped STATS");
        try (EsqlQueryResponse response = query(coordinator, hiveQuery, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(hivePagedRows));
        }
        awaitRequestBreakerZero(coordinator);
    }

    private static void assertChildFolderPaging(List<Path> childFolders, String context) {
        for (Path child : childFolders) {
            String childPrefix = CountingStorageProvider.location(child);
            assertThat(
                context + ": expected paged LISTs under child folder [" + childPrefix + "] (single-prefix fallback must fail)",
                CountingStorageProvider.listingPagesForPrefix(childPrefix),
                greaterThan(0L)
            );
        }
    }

    private static final class CleanupQueryFuture extends PlainActionFuture<EsqlQueryResponse> {
        private final AtomicBoolean abandoned = new AtomicBoolean();
        private final AtomicReference<EsqlQueryResponse> unclosed = new AtomicReference<>();

        @Override
        public void onResponse(@Nullable EsqlQueryResponse response) {
            if (response != null) {
                response.mustIncRef();
                unclosed.set(response);
            }
            boolean stored = set(response);
            if (stored == false || abandoned.get() || isCancelled()) {
                Releasables.closeExpectNoException(unclosed.getAndSet(null));
            }
        }

        @Nullable
        EsqlQueryResponse awaitResponse(long timeout, TimeUnit unit) {
            EsqlQueryResponse response = actionGet(timeout, unit);
            EsqlQueryResponse owned = unclosed.getAndSet(null);
            return owned != null ? owned : response;
        }

        void abandonAndCancel() {
            abandoned.set(true);
            cancel(true);
            Releasables.closeExpectNoException(unclosed.getAndSet(null));
        }
    }

    /**
     * Regression pins for wildcard-folder reducing shapes that stay eager on {@code main}
     * ({@code listingPages() == 0}, bounded by {@code MAX_DISCOVERED_FILES}): brace and comma
     * multi-prefix globs, {@code union_by_name}, custom {@code file_order}, {@code TEMPLATE}
     * ungrouped {@code STATS}, Parquet wildcard-folder {@code SORT}, and pragma OFF.
     */
    public void testWildcardFolderEagerShapesStayUnpaged() throws Exception {
        assumeTrue("external_paged_reducers is snapshot-only", Build.current().isSnapshot());
        String coordinator = internalCluster().getNodeNames()[0];

        int folders = 4;
        int filesPerFolder = 6;
        Path csvRoot = createTempDir();
        for (int folder = 0; folder < folders; folder++) {
            Path sub = csvRoot.resolve(String.format(Locale.ROOT, "f%02d", folder));
            Files.createDirectories(sub);
            for (int f = 0; f < filesPerFolder; f++) {
                int id = folder * filesPerFolder + f;
                Files.writeString(
                    sub.resolve(String.format(Locale.ROOT, "part-%02d.csv", f)),
                    "id,grp\n" + id + ",g" + (folder % 2) + "\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        String baseLoc = CountingStorageProvider.location(csvRoot);

        // 1. Brace multi-prefix wildcard folder.
        assertWildcardEagerShape(
            coordinator,
            "eager_brace",
            baseLoc + "/{f00,f01}/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1),
            " | STATS c = COUNT(*) BY grp | SORT grp",
            pagedReducers(),
            "brace multi-prefix glob must stay eager"
        );

        // 2. Comma-separated multi-prefix list.
        assertWildcardEagerShape(
            coordinator,
            "eager_comma",
            baseLoc + "/f00/*.csv," + baseLoc + "/f01/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1),
            " | STATS c = COUNT(*) BY grp | SORT grp",
            pagedReducers(),
            "comma-separated list must stay eager"
        );

        // 3. union_by_name schema resolution.
        assertWildcardEagerShape(
            coordinator,
            "eager_union_by_name",
            baseLoc + "/*/*.csv",
            Map.of("format", "csv", "schema_resolution", "union_by_name", "partition_sample_size", 1),
            " | STATS c = COUNT(*) BY grp | SORT grp",
            pagedReducers(),
            "union_by_name must stay eager"
        );

        // 4. Custom file_order (file_sort_by=name, file_order=desc).
        assertWildcardEagerShape(
            coordinator,
            "eager_file_order",
            baseLoc + "/*/*.csv",
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_sample_size",
                1,
                "file_sort_by",
                "name",
                "file_order",
                "desc"
            ),
            " | SORT id | LIMIT 10",
            pagedReducers(),
            "custom file_order must stay eager"
        );

        // 5. TEMPLATE partitioning on ungrouped STATS.
        assertWildcardEagerShape(
            coordinator,
            "eager_template_stats",
            baseLoc + "/*/*.csv",
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_sample_size",
                1,
                "partition_detection",
                "template",
                "partition_path",
                "{p}"
            ),
            " | STATS c = COUNT(*)",
            pagedReducers(),
            "TEMPLATE ungrouped STATS must stay eager"
        );

        // 6. Parquet wildcard-folder SORT on main.
        Path pqRoot = createTempDir();
        for (int folder = 0; folder < folders; folder++) {
            Path sub = pqRoot.resolve(String.format(Locale.ROOT, "f%02d", folder));
            Files.createDirectories(sub);
            for (int f = 0; f < 4; f++) {
                writeParquet(sub.resolve(String.format(Locale.ROOT, "part-%02d.parquet", f)), 2, 1024);
            }
        }
        assertWildcardEagerShape(
            coordinator,
            "eager_parquet_sort",
            CountingStorageProvider.location(pqRoot) + "/*/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1),
            " | SORT id | LIMIT 5",
            pagedReducers(),
            "Parquet wildcard-folder SORT on main must stay eager"
        );

        // 7. Pragma OFF (external_paged_reducers=false).
        QueryPragmas pragmaOff = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .build()
        );
        assertWildcardEagerShape(
            coordinator,
            "eager_pragma_off",
            baseLoc + "/*/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1),
            " | STATS c = COUNT(*) BY grp | SORT grp",
            pragmaOff,
            "external_paged_reducers=false must stay eager"
        );
    }

    private void assertWildcardEagerShape(
        String coordinator,
        String name,
        String location,
        Map<String, Object> settings,
        String querySuffix,
        QueryPragmas pragmas,
        String reason
    ) throws Exception {
        String dataset = registerDataset(name, location, settings);
        String q = "FROM " + dataset + querySuffix;
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        List<List<Object>> actualRows;
        try (EsqlQueryResponse response = query(coordinator, q, pragmas)) {
            actualRows = getValuesList(response);
        }
        assertThat(reason, CountingStorageProvider.listingPages(), equalTo(0L));
        try (EsqlQueryResponse response = query(coordinator, q, eagerPragmas())) {
            assertThat(getValuesList(response), equalTo(actualRows));
        }
        awaitRequestBreakerZero(coordinator);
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
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        query(coordinator, "FROM " + dataset + " | LIMIT 0", eagerPragmas()).close();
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

    private static QueryPragmas pagedReducers(int taskConcurrency) {
        return new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .put("task_concurrency", taskConcurrency)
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
        return registerCsvDataset(name, fileCount, rowsPerFile, Map.of());
    }

    private String registerCsvDataset(String name, int fileCount, int rowsPerFile, Map<String, Object> extraSettings) throws IOException {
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
        Map<String, Object> settings = new HashMap<>(extraSettings);
        settings.put("format", "csv");
        settings.put("schema_resolution", "first_file_wins");
        return registerDataset(name, glob, settings);
    }

    private String registerCsvActionDataset(String name, int fileCount, int rowsPerFile, IntPredicate matchingFile) throws IOException {
        return registerCsvActionDataset(name, fileCount, rowsPerFile, matchingFile, Map.of());
    }

    private String registerCsvActionDataset(
        String name,
        int fileCount,
        int rowsPerFile,
        IntPredicate matchingFile,
        Map<String, Object> extraSettings
    ) throws IOException {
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
        Map<String, Object> settings = new HashMap<>(extraSettings);
        settings.put("format", "csv");
        settings.put("schema_resolution", "first_file_wins");
        return registerDataset(name, glob, settings);
    }
}
