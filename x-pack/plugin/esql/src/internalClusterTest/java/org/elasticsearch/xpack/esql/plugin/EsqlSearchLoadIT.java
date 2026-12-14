/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.search.stats.SearchStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.MockSearchService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.AbstractExternalDataSourceIT;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.fetch.FetchService;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The time ES|QL spends on a query is charged to the shards it reads, on the nodes holding them.
 * External (CSV/Parquet) computes charge the query the same way, via {@code DriverCompletionInfo}.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlSearchLoadIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class, ParquetDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(AcquisitionsPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // no reaper of search contexts on the search pool while the queries run
            .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueHours(1))
            .build();
    }

    public void testChargesTheIndicesTheQueryReads() throws Exception {
        internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        assertAcked(prepareCreate("read").setSettings(indexSettings(between(1, 3), 0)).setMapping("k", "type=keyword", "v", "type=long"));
        assertAcked(prepareCreate("other").setSettings(indexSettings(1, 0)).setMapping("k", "type=keyword", "v", "type=long"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 1_000; i++) {
            bulk.add(prepareIndex(randomFrom("read", "other")).setSource("k", "k" + (i % 10), "v", i));
        }
        assertNoFailures(bulk.get());

        for (int i = between(5, 10); i > 0; i--) {
            var request = syncEsqlQueryRequest(randomFrom("FROM read | STATS c = COUNT(*) BY k", "FROM read | SORT v DESC | LIMIT 10"));
            if (randomBoolean()) {
                StreamQueryTestUtils.executeStreamRequest(
                    client(coordinator),
                    request,
                    new StreamQueryTestUtils.CountingStreamSubscriber()
                );
            } else {
                try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet()) {
                    assertNotNull(response);
                }
            }
        }

        // the data node charges the shards it read
        assertThat(searchLoad("read"), greaterThan(0.0));
        assertCpuIsPartOfTheLoad("read");
        assertThat(searchLoad("other"), equalTo(0.0));
    }

    /**
     * On a data node, every driver task on the worker pool, including the node-level reduce, and acquiring the search
     * contexts on the search pool charge the shards the queries read, once. The transport glue on the search pool charges
     * nothing: the requests that start the drivers, their responses and the exchange with the coordinator. The queries read
     * all the docs they match, since a driver that finishes early can run outside the pools.
     */
    public void testDataNodeTasksChargeTheShardsTheyRead() throws Exception {
        assertDataNodeTasksChargeTheShardsTheyRead(
            () -> syncEsqlQueryRequest(
                randomFrom(
                    "FROM read | STATS c = COUNT(*) BY k",
                    "FROM read | SORT v DESC | LIMIT 10",
                    "FROM read | WHERE v > 100 | KEEP k, v | LIMIT 1000"
                )
            ),
            response -> {}
        );
    }

    /**
     * The peak memory of a query is the highest peak of its nodes, not their sum.
     */
    public void testPeakMemoryIsTheHighestOfItsNodes() {
        internalCluster().startMasterOnlyNode();
        List<String> dataNodes = internalCluster().startDataOnlyNodes(2);
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        long bytes = ByteSizeValue.ofMb(1).getBytes();
        for (int i = 0; i < dataNodes.size(); i++) {
            assertAcked(
                prepareCreate("peak-" + i).setSettings(indexSettings(1, 0).put("index.routing.allocation.require._name", dataNodes.get(i)))
                    .setMapping("v", "type=long")
            );
            prepareIndex("peak-" + i).setSource("v", i).get();
        }
        ensureGreen("peak-*");
        indicesAdmin().prepareRefresh("peak-*").get();
        List<MockSearchService> searchServices = dataNodes.stream()
            .map(node -> (MockSearchService) internalCluster().getInstance(SearchService.class, node))
            .toList();
        // each node's search context charges the query's breaker on that node
        searchServices.forEach(service -> service.setOnCreateSearchContext(context -> {
            if (context.indexShard().shardId().getIndexName().startsWith("peak-")) {
                context.getSearchExecutionContext().addCircuitBreakerMemory(bytes, "test");
            }
        }));
        try (
            var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("FROM peak-* | STATS c = COUNT(*)"))
                .actionGet()
        ) {
            assertThat(response.peakMemoryBytes(), allOf(greaterThanOrEqualTo(bytes), lessThan(2 * bytes)));
        } finally {
            searchServices.forEach(service -> service.setOnCreateSearchContext(context -> {}));
        }
    }

    /**
     * Like {@link #testDataNodeTasksChargeTheShardsTheyRead}, with the fetch phase: the drivers that load the fetched
     * columns on the data node, and the fetch request that opens the shards for them on the search pool, charge the
     * shards they read too.
     */
    public void testFetchTasksChargeTheShardsTheyRead() throws Exception {
        assumeTrue("the fetch phase needs its feature flag", EsqlFlags.FETCH_PHASE_FEATURE_FLAG.isEnabled());
        QueryPragmas fetchPhase = new QueryPragmas(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build());
        assertDataNodeTasksChargeTheShardsTheyRead(
            () -> syncEsqlQueryRequest("FROM read METADATA _source | SORT v DESC | LIMIT 10 | KEEP v, _source").acceptedPragmaRisks(true)
                .pragmas(fetchPhase)
                .profile(true),
            response -> assertThat(
                "the query fetched",
                response.profile().drivers().stream().map(DriverProfile::description).toList(),
                hasItem(FetchService.DESCRIPTION)
            )
        );
    }

    /**
     * Runs a few queries from {@code requests} on a coordinating only node against an index of a data node, and checks
     * that every task of the worker pool of the data node charges the shards of that index, and that what the worker and
     * the search pools charged goes to the shards once.
     *
     * @param checkResponse more checks of each response
     */
    private void assertDataNodeTasksChargeTheShardsTheyRead(Supplier<EsqlQueryRequest> requests, Consumer<EsqlQueryResponse> checkResponse)
        throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        assertAcked(prepareCreate("read").setSettings(indexSettings(between(2, 4), 0)).setMapping("k", "type=keyword", "v", "type=long"));
        assertAcked(prepareCreate("other").setSettings(indexSettings(1, 0)).setMapping("k", "type=keyword", "v", "type=long"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 1_000; i++) {
            bulk.add(prepareIndex(randomFrom("read", "other")).setSource("k", "k" + (i % 10), "v", i));
        }
        assertNoFailures(bulk.get());
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, dataNode);
        var search = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(ThreadPool.Names.SEARCH);
        var workers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor(EsqlPlugin.computePool());
        long searchAttributedBefore = search.getAttributedTaskExecutionTime();
        long workersAttributedBefore = workers.getAttributedTaskExecutionTime();
        long workersTotalBefore = workers.getTotalTaskExecutionTime();
        long chargedBefore = chargedToShards(dataNode);
        long reported = 0;

        for (int i = between(1, 5); i > 0; i--) {
            try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, requests.get()).actionGet()) {
                checkResponse.accept(response);
                assertThat(response.searchLoad().loadNanos(), greaterThan(0L));
                assertThat(response.searchLoad().cpuNanos(), lessThanOrEqualTo(response.searchLoad().loadNanos()));
                reported += response.searchLoad().loadNanos();
                // the drivers allocate their pages through the query's breaker
                assertThat(response.peakMemoryBytes(), greaterThan(0L));
            }
        }

        assertBusy(() -> {
            long workersTotal = workers.getTotalTaskExecutionTime() - workersTotalBefore;
            long workersAttributed = workers.getAttributedTaskExecutionTime() - workersAttributedBefore;
            long searchAttributed = search.getAttributedTaskExecutionTime() - searchAttributedBefore;
            assertThat(workersTotal, greaterThan(0L));
            assertThat(searchAttributed, greaterThan(0L));
            // every driver task is charged
            assertThat(workersAttributed, equalTo(workersTotal));
            // and all that is charged goes to the shards, once
            assertThat(chargedToShards(dataNode) - chargedBefore, equalTo(workersAttributed + searchAttributed));
        });
        // the shards are also charged for tasks still running when the queries complete
        assertThat(reported, lessThanOrEqualTo(chargedToShards(dataNode) - chargedBefore));
        assertThat(searchLoad("read"), greaterThan(0.0));
        assertCpuIsPartOfTheLoad("read");
        assertThat(searchLoad("other"), equalTo(0.0));
    }

    /**
     * An external CSV query on a data node reports load and CPU on {@code DriverCompletionInfo}
     * (and the response). Coordinator {@code "final"} work is not charged; it has no load target.
     *
     * <p>Two files plus grouped {@code STATS} fan empty-shard {@code DATA} compute to the data node,
     * while a single-file {@code LIMIT}-only plan stays {@code LOCAL} on coordinator {@code "single"}
     * (covered by {@link #testExternalCsvOnCoordinatorReportsSearchLoad}).
     */
    public void testExternalCsvOnDataNodeReportsSearchLoad() throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.csv"), csvRows(1_000));
        Files.writeString(dir.resolve("b.csv"), csvRows(1_000));
        String dataset = registerDataset("csv_load", StoragePath.fileUri(dir) + "/*.csv", Map.of("format", "csv"));
        assertExternalQueryReportsSearchLoad(dataNode, coordinator, "FROM " + dataset + " | STATS c = COUNT(*) BY k");
    }

    public void testExternalParquetOnDataNodeReportsSearchLoad() throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        writeParquet(dir.resolve("a.parquet"), 1_000, 128);
        writeParquet(dir.resolve("b.parquet"), 1_000, 128);
        String dataset = registerDataset("parquet_load", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        assertExternalQueryReportsSearchLoad(dataNode, coordinator, "FROM " + dataset + " | STATS c = COUNT(*) BY name");
    }

    /**
     * A single-file {@code LIMIT}-only external query stays {@code LOCAL} on the coordinator and runs
     * coordinator {@code "single"} with a {@code DatasetLoad}, reporting load/CPU and attributing
     * coordinator compute and external I/O pool time. Index-free {@code ROW} queries leave coordinator
     * compute attribution at 0.
     */
    public void testExternalCsvOnCoordinatorReportsSearchLoad() throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.csv"), csvRows(1_000));
        String dataset = registerDataset("csv_coord_load", StoragePath.fileUri(dir) + "/*.csv", Map.of("format", "csv"));
        assertCoordinatorExternalQueryReportsSearchLoad(dataNode, coordinator, "FROM " + dataset + " | LIMIT 100");
    }

    public void testExternalParquetOnCoordinatorReportsSearchLoad() throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        writeParquet(dir.resolve("a.parquet"), 1_000, 128);
        String dataset = registerDataset("parquet_coord_load", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        assertCoordinatorExternalQueryReportsSearchLoad(dataNode, coordinator, "FROM " + dataset + " | LIMIT 100");
    }

    /**
     * A coordinator-only external query with a heavy reduce ({@code STATS ... BY} or {@code SORT ... | LIMIT}
     * on a single file that stays {@code LOCAL}) runs on coordinator {@code "single"} with {@code CoordinatorLoad}
     * for drivers and parallel workers, still reporting positive search/CPU load while leaving the data node at 0.
     */
    public void testExternalCsvReduceOnCoordinatorReportsSearchLoad() throws Exception {
        String dataNode = internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.csv"), csvRows(1_000));
        String dataset = registerDataset("csv_coord_reduce_load", StoragePath.fileUri(dir) + "/*.csv", Map.of("format", "csv"));
        String query = randomFrom("FROM " + dataset + " | STATS c = COUNT(*) BY k", "FROM " + dataset + " | SORT v DESC | LIMIT 100");
        assertCoordinatorExternalQueryReportsSearchLoad(dataNode, coordinator, query);
    }

    public void testExternalParquetStatsPushdownLeavesSearchLoadZero() throws Exception {
        internalCluster().startNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        Path dir = createTempDir();
        writeParquet(dir.resolve("a.parquet"), 1_000, 128);
        String dataset = registerDataset("parquet_stats_load", StoragePath.fileUri(dir) + "/*.parquet", Map.of());

        ThreadPool coordPool = internalCluster().getInstance(ThreadPool.class, coordinator);
        var coordWorkers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) coordPool.executor(EsqlPlugin.computePool());
        long coordAttributedBefore = coordWorkers.getAttributedTaskExecutionTime();

        try (
            var response = client(coordinator).execute(
                EsqlQueryAction.INSTANCE,
                syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(*)")
            ).actionGet()
        ) {
            assertThat(response.searchLoad().loadNanos(), equalTo(0L));
        }
        assertThat(coordWorkers.getAttributedTaskExecutionTime() - coordAttributedBefore, equalTo(0L));
    }

    private void assertCoordinatorExternalQueryReportsSearchLoad(String dataNode, String coordinator, String query) throws Exception {
        ThreadPool dataPool = internalCluster().getInstance(ThreadPool.class, dataNode);
        ThreadPool coordPool = internalCluster().getInstance(ThreadPool.class, coordinator);
        var dataWorkers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) dataPool.executor(EsqlPlugin.computePool());
        var dataIo = (TaskExecutionTimeTrackingEsThreadPoolExecutor) dataPool.executor(EsqlPlugin.externalBlobStorePool());
        var coordWorkers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) coordPool.executor(EsqlPlugin.computePool());
        var coordIo = (TaskExecutionTimeTrackingEsThreadPoolExecutor) coordPool.executor(EsqlPlugin.externalBlobStorePool());

        // Negative: an index-free coordinator query keeps load == null and leaves compute attribution at 0.
        long coordBeforeRow = coordWorkers.getAttributedTaskExecutionTime();
        try (var rowResponse = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest("ROW 1")).actionGet()) {
            assertThat(rowResponse.searchLoad().loadNanos(), equalTo(0L));
        }
        assertThat(coordWorkers.getAttributedTaskExecutionTime() - coordBeforeRow, equalTo(0L));

        long dataAttributedBefore = dataWorkers.getAttributedTaskExecutionTime();
        long dataIoAttributedBefore = dataIo.getAttributedTaskExecutionTime();
        long coordAttributedBefore = coordWorkers.getAttributedTaskExecutionTime();
        long coordIoAttributedBefore = coordIo.getAttributedTaskExecutionTime();

        try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query)).actionGet()) {
            assertThat(response.searchLoad().loadNanos(), greaterThan(0L));
            assertThat(response.searchLoad().cpuNanos(), greaterThan(0L));
            assertThat(response.searchLoad().cpuNanos(), lessThanOrEqualTo(response.searchLoad().loadNanos()));
        }

        assertBusy(() -> {
            assertThat(coordWorkers.getAttributedTaskExecutionTime() - coordAttributedBefore, greaterThan(0L));
            assertThat(coordIo.getAttributedTaskExecutionTime() - coordIoAttributedBefore, greaterThan(0L));
        });
        assertThat(dataWorkers.getAttributedTaskExecutionTime() - dataAttributedBefore, equalTo(0L));
        assertThat(dataIo.getAttributedTaskExecutionTime() - dataIoAttributedBefore, equalTo(0L));
    }

    /**
     * Data node: load and CPU on {@code DriverCompletionInfo} (copied onto the response). Coordinator
     * {@code "final"} compute has no load target.
     */
    private void assertExternalQueryReportsSearchLoad(String dataNode, String coordinator, String query) throws Exception {
        ThreadPool dataPool = internalCluster().getInstance(ThreadPool.class, dataNode);
        ThreadPool coordPool = internalCluster().getInstance(ThreadPool.class, coordinator);
        var dataWorkers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) dataPool.executor(EsqlPlugin.computePool());
        var dataIo = (TaskExecutionTimeTrackingEsThreadPoolExecutor) dataPool.executor(EsqlPlugin.externalBlobStorePool());
        var coordWorkers = (TaskExecutionTimeTrackingEsThreadPoolExecutor) coordPool.executor(EsqlPlugin.computePool());
        long dataAttributedBefore = dataWorkers.getAttributedTaskExecutionTime();
        long dataIoAttributedBefore = dataIo.getAttributedTaskExecutionTime();
        long coordAttributedBefore = coordWorkers.getAttributedTaskExecutionTime();

        try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query)).actionGet()) {
            assertThat(response.searchLoad().loadNanos(), greaterThan(0L));
            assertThat(response.searchLoad().cpuNanos(), greaterThan(0L));
            assertThat(response.searchLoad().cpuNanos(), lessThanOrEqualTo(response.searchLoad().loadNanos()));
        }

        assertBusy(() -> {
            assertThat(dataWorkers.getAttributedTaskExecutionTime() - dataAttributedBefore, greaterThan(0L));
            assertThat(dataIo.getAttributedTaskExecutionTime() - dataIoAttributedBefore, greaterThan(0L));
        });
        assertThat(coordWorkers.getAttributedTaskExecutionTime() - coordAttributedBefore, equalTo(0L));
    }

    private static String csvRows(int rows) {
        StringBuilder csv = new StringBuilder("k:keyword,v:long\n");
        for (int i = 0; i < rows; i++) {
            csv.append("k").append(i % 10).append(',').append(i).append('\n');
        }
        return csv.toString();
    }

    /**
     * A batch whose only search context fails to open completes on the task that acquired it, which then acquires the next
     * batch. That acquisition is charged to the next batch.
     */
    public void testNextBatchAcquiredOnTheSameTaskIsChargedToItsBatch() {
        internalCluster().startNode();
        AcquisitionsPlugin.ACQUISITIONS.clear();
        // an explicit refresh interval, so that the shards never wait for a refresh and acquire on the same task
        Settings settings = indexSettings(1, 0).put("index.refresh_interval", "-1").build();
        // without @timestamp, its shard runs first
        assertAcked(prepareCreate(AcquisitionsPlugin.FAILS_TO_OPEN).setSettings(settings).setMapping("v", "type=long"));
        assertAcked(prepareCreate(AcquisitionsPlugin.OPENS).setSettings(settings).setMapping("@timestamp", "type=date", "v", "type=long"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(prepareIndex(AcquisitionsPlugin.FAILS_TO_OPEN).setSource("v", 1));
        bulk.add(prepareIndex(AcquisitionsPlugin.OPENS).setSource("@timestamp", "2026-01-01", "v", 2));
        assertNoFailures(bulk.get());

        var request = syncEsqlQueryRequest("FROM " + AcquisitionsPlugin.FAILS_TO_OPEN + "," + AcquisitionsPlugin.OPENS + " | LIMIT 10");
        request.allowPartialResults(true);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), 1).build()));
        request.acceptedPragmaRisks(true);
        try (var response = client().execute(EsqlQueryAction.INSTANCE, request).actionGet()) {
            assertTrue(response.isPartial());
        }

        List<Acquisition> acquisitions = List.copyOf(AcquisitionsPlugin.ACQUISITIONS);
        assertThat(
            acquisitions.stream().map(Acquisition::index).toList(),
            contains(AcquisitionsPlugin.FAILS_TO_OPEN, AcquisitionsPlugin.OPENS)
        );
        Acquisition failed = acquisitions.get(0);
        Acquisition opened = acquisitions.get(1);
        assertSame(failed.thread(), opened.thread());
        assertNotSame(failed.charging().load(), opened.charging().load());
    }

    private record Acquisition(String index, Thread thread, QueryLoad.Charging charging) {}

    /**
     * Records the target charged when a search context of its indices acquires its searcher, and fails it for
     * {@link #FAILS_TO_OPEN}.
     */
    public static class AcquisitionsPlugin extends Plugin {
        static final String FAILS_TO_OPEN = "fails_to_open";
        static final String OPENS = "opens";
        static final Queue<Acquisition> ACQUISITIONS = new ConcurrentLinkedQueue<>();

        @Override
        public void onIndexModule(IndexModule module) {
            String index = module.getIndex().getName();
            if (index.equals(FAILS_TO_OPEN) || index.equals(OPENS)) {
                module.setReaderWrapper(indexService -> reader -> {
                    // only the acquisitions of the data node compute run charged to a query load
                    QueryLoad.Charging charging = QueryLoad.Charging.running();
                    if (charging != null) {
                        ACQUISITIONS.add(new Acquisition(index, Thread.currentThread(), charging));
                        if (index.equals(FAILS_TO_OPEN)) {
                            throw new IllegalStateException("fails to open");
                        }
                    }
                    return reader;
                });
            }
        }
    }

    private static long chargedToShards(String node) {
        long charged = 0;
        for (IndexService indexService : internalCluster().getInstance(IndicesService.class, node)) {
            for (IndexShard shard : indexService) {
                charged += shard.shardSearchStats().totalSearchLoadNanos();
            }
        }
        return charged;
    }

    /**
     * The CPU time charged to {@code index} is part of its search load.
     */
    private static void assertCpuIsPartOfTheLoad(String index) {
        SearchStats.Stats stats = indicesAdmin().prepareStats(index)
            .setSearch(true)
            .get()
            .getIndex(index)
            .getTotal()
            .getSearch()
            .getTotal();
        assertThat(stats.getSearchCpuRate(), greaterThan(0.0));
        assertThat(stats.getSearchCpuRate(), lessThanOrEqualTo(stats.getSearchLoadRate()));
    }

    private static double searchLoad(String index) {
        return indicesAdmin().prepareStats(index)
            .setSearch(true)
            .get()
            .getIndex(index)
            .getTotal()
            .getSearch()
            .getTotal()
            .getSearchLoadRate();
    }
}
