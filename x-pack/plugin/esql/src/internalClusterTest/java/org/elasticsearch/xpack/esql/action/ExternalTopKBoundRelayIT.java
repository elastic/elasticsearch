/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.Scheduler.ScheduledCancellable;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.ExternalDispatchInspector;
import org.elasticsearch.xpack.esql.plugin.NextExternalSplitsRequest;
import org.elasticsearch.xpack.esql.plugin.NextExternalSplitsResponse;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TopKRelayBound;
import org.junit.After;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Multi-worker TopK leading-key bound relay over the external split broker pull RPC.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2, numClientNodes = 1, supportsDedicatedMasters = false)
public class ExternalTopKBoundRelayIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 20;
    private static final int ROWS_PER_FILE = 100;
    private static final int PAGE_SIZE = 2;
    private static final long HOT_BASE = 100_000L;
    private static final int MAX_HOT_PULLS = 6;
    private static final TimeValue GATE_TIMEOUT = TimeValue.timeValueSeconds(10);

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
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
        clearAllTransportRules();
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(Settings.builder().putNull(PlannerSettings.CROSS_NODE_TOPK_BOUND_ENABLED.getKey()))
            .get();
        CountingStorageProvider.reset();
    }

    public void testMultiWorkerDescRelaysBoundAndSkipsColdSplits() throws Exception {
        runSkewedDescScenario("topk_relay_desc", null, false);
    }

    public void testKillSwitchOffDisablesRelay() throws Exception {
        runSkewedDescScenario("topk_relay_kill", Boolean.FALSE, false);
    }

    public void testAllowPartialResultsDisablesRelay() throws Exception {
        runSkewedDescScenario("topk_relay_partial", null, true);
    }

    private void runSkewedDescScenario(String datasetName, @Nullable Boolean killSwitchOverride, boolean allowPartialResults)
        throws Exception {
        if (killSwitchOverride != null) {
            setRelayEnabled(killSwitchOverride);
        }
        boolean killSwitchEnabled = killSwitchOverride == null ? true : killSwitchOverride;
        String dataset = registerHiveSkewedDataset(datasetName, FILES, true);
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        boolean expectRelay = killSwitchEnabled && allowPartialResults == false;
        String query = "FROM " + dataset + " | SORT id DESC | KEEP id, payload | LIMIT 5";
        List<List<Object>> rows;
        Set<String> scanNodes;
        long coldRowsEmitted;
        long coldBudget;
        boolean sawRelayedToCold;
        try (GateState gate = gateColdWorker(coordinator, b -> b.longValue() >= HOT_BASE, expectRelay == false)) {
            try (EsqlQueryResponse response = runProfiled(coordinator, query, allowPartialResults, pagedReducers())) {
                rows = getValuesList(response);
                scanNodes = externalScanNodeNames(response);
                assertThat("both workers must participate in the paged TopN scan", scanNodes.size(), equalTo(2));
                String coldNode = coldNodeName(scanNodes, gate.hotNodeName());
                coldRowsEmitted = externalRowsEmittedOnNode(response, coldNode);
                coldBudget = gate.seedSplitsFor(coldNode) * (long) ROWS_PER_FILE;
                sawRelayedToCold = gate.sawRelayedToCold();
            }
        }
        assertThat(rows.size(), equalTo(5));
        for (List<Object> row : rows) {
            assertThat(((Number) row.get(0)).longValue(), equalTo(HOT_BASE));
        }
        if (expectRelay) {
            assertTrue("broker must relay hot bound to cold worker", sawRelayedToCold);
            assertThat(
                "cold worker must skip dominated splits beyond its seed splits (budget=" + coldBudget + ")",
                coldRowsEmitted,
                lessThanOrEqualTo(coldBudget)
            );
        } else {
            assertFalse("disabled relay must not deliver bound to cold worker", sawRelayedToCold);
            assertThat(
                "disabled relay must scan cold splits beyond its seed splits (budget=" + coldBudget + ")",
                coldRowsEmitted,
                greaterThan(coldBudget)
            );
        }
        awaitAllBreakersZero();
    }

    public void testMultiWorkerAscRelaysBoundAndSkipsColdSplits() throws Exception {
        String dataset = registerHiveSkewedDataset("topk_relay_asc", FILES, false);
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        String query = "FROM " + dataset + " | SORT id ASC | KEEP id, payload | LIMIT 5";
        List<List<Object>> rows;
        Set<String> scanNodes;
        long coldRowsEmitted;
        long coldBudget;
        boolean sawRelayedToCold;
        try (GateState gate = gateColdWorker(coordinator, b -> b.longValue() == 0L, false)) {
            try (EsqlQueryResponse response = runProfiled(coordinator, query, false, pagedReducers())) {
                rows = getValuesList(response);
                scanNodes = externalScanNodeNames(response);
                assertThat("both workers must participate in the paged TopN scan", scanNodes.size(), equalTo(2));
                String coldNode = coldNodeName(scanNodes, gate.hotNodeName());
                coldRowsEmitted = externalRowsEmittedOnNode(response, coldNode);
                coldBudget = gate.seedSplitsFor(coldNode) * (long) ROWS_PER_FILE;
                sawRelayedToCold = gate.sawRelayedToCold();
            }
        }
        assertThat(rows.size(), equalTo(5));
        for (List<Object> row : rows) {
            assertThat(((Number) row.get(0)).longValue(), equalTo(0L));
        }
        assertTrue("broker must relay hot ASC bound to cold worker", sawRelayedToCold);
        assertThat(
            "cold worker must skip dominated ASC splits beyond its seed splits (budget=" + coldBudget + ")",
            coldRowsEmitted,
            lessThanOrEqualTo(coldBudget)
        );
        awaitAllBreakersZero();
    }

    public void testMultiWorkerStringRelaysBoundAndSkipsColdSplits() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < FILES; f++) {
            final boolean isHot = f == 0;
            final int fileIdx = f;
            String keyDir = isHot ? "zzz" : String.format(Locale.ROOT, "a%02d", f);
            Path partDir = dir.resolve(String.format(Locale.ROOT, "d=%02d", f)).resolve("key=" + keyDir);
            Files.createDirectories(partDir);
            writeParquet(
                partDir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 id; }",
                ROWS_PER_FILE,
                1024 * 1024,
                (g, i) -> g.add("id", fileIdx * (long) ROWS_PER_FILE + i)
            );
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // glob contains /**/
        String glob = CountingStorageProvider.location(dir) + "/**/*.parquet";
        String dataset = registerDataset(
            "topk_relay_str",
            glob,
            Map.of("format", "parquet", "partition_detection", "hive", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        String query = "FROM " + dataset + " | SORT key DESC | KEEP key, id | LIMIT 5";
        List<List<Object>> rows;
        Set<String> scanNodes;
        long coldRowsEmitted;
        long coldBudget;
        boolean sawRelayedToCold;
        try (GateState gate = gateColdWorker(coordinator, b -> b.bytesValue().utf8ToString().equals("zzz"), false)) {
            try (EsqlQueryResponse response = runProfiled(coordinator, query, false, pagedReducers())) {
                rows = getValuesList(response);
                scanNodes = externalScanNodeNames(response);
                assertThat(scanNodes.size(), equalTo(2));
                String coldNode = coldNodeName(scanNodes, gate.hotNodeName());
                coldRowsEmitted = externalRowsEmittedOnNode(response, coldNode);
                coldBudget = gate.seedSplitsFor(coldNode) * (long) ROWS_PER_FILE;
                sawRelayedToCold = gate.sawRelayedToCold();
            }
        }
        assertThat(rows.size(), equalTo(5));
        for (List<Object> row : rows) {
            assertThat(row.get(0), equalTo("zzz"));
        }
        assertTrue("broker must relay hot string bound to cold worker", sawRelayedToCold);
        assertThat(
            "cold worker must skip dominated string splits beyond its seed splits (budget=" + coldBudget + ")",
            coldRowsEmitted,
            lessThanOrEqualTo(coldBudget)
        );
        awaitAllBreakersZero();
    }

    public void testTiesAtBoundArePreserved() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < FILES; f++) {
            final int fileIdx = f;
            final boolean isHot = f == 0;
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 grp; required int64 id; }",
                10,
                1024 * 1024,
                (g, i) -> {
                    if (isHot) {
                        // Hot seed file fills LIMIT 6 with grp=999 so the broker relays bound 999,
                        // while larger secondary keys let cold-file ties win in the final top 6.
                        g.add("grp", 999L);
                        g.add("id", 1_000L + i);
                    } else {
                        g.add("grp", i == 0 ? 999L : (long) i);
                        g.add("id", fileIdx * 10L + i);
                    }
                }
            );
        }
        String dataset = registerDataset(
            "topk_relay_ties",
            CountingStorageProvider.location(dir) + "/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        String query = "FROM " + dataset + " | SORT grp DESC, id ASC | LIMIT 6";
        List<List<Object>> pagedRows;
        Set<String> scanNodes;
        boolean sawRelayedToCold;
        try (GateState gate = gateColdWorker(coordinator, b -> b.longValue() == 999L, false)) {
            try (EsqlQueryResponse response = runProfiled(coordinator, query, false, pagedReducers())) {
                pagedRows = getValuesList(response);
                scanNodes = externalScanNodeNames(response);
                sawRelayedToCold = gate.sawRelayedToCold();
            }
        }
        assertThat(scanNodes.size(), equalTo(2));
        assertTrue("broker must relay tied leading-key bound to cold worker", sawRelayedToCold);
        assertThat(
            pagedRows,
            equalTo(
                List.of(
                    List.of(999L, 10L),
                    List.of(999L, 20L),
                    List.of(999L, 30L),
                    List.of(999L, 40L),
                    List.of(999L, 50L),
                    List.of(999L, 60L)
                )
            )
        );
        awaitAllBreakersZero();
    }

    public void testNullsFirstAndNullsLastPreserved() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < FILES; f++) {
            final int fileIdx = f;
            final boolean isHot = f == 0;
            final long base = isHot ? HOT_BASE : f * (long) ROWS_PER_FILE;
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { optional int64 id; required int64 seq; }",
                10,
                1024 * 1024,
                (g, i) -> {
                    if (i != 0) {
                        g.add("id", base + i);
                    }
                    g.add("seq", fileIdx * 10L + i);
                }
            );
        }
        String datasetFirst = registerDataset(
            "topk_relay_nulls_first",
            CountingStorageProvider.location(dir) + "/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        // Separate dataset so the second query does not reuse a cached full listing from the first.
        String datasetLast = registerDataset(
            "topk_relay_nulls_last",
            CountingStorageProvider.location(dir) + "/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = coordinatorNode();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        boolean sawRelayedFirst;
        try (GateState gate = gateColdWorker(coordinator, b -> b.longValue() >= HOT_BASE, false)) {
            try (
                EsqlQueryResponse first = runProfiled(
                    coordinator,
                    "FROM " + datasetFirst + " | SORT id DESC NULLS FIRST | LIMIT 5",
                    false,
                    pagedReducers()
                )
            ) {
                assertThat(externalScanNodeNames(first).size(), equalTo(2));
                List<List<Object>> rows = getValuesList(first);
                assertThat(rows.size(), equalTo(5));
                for (List<Object> row : rows) {
                    assertNull("all top 5 rows under NULLS FIRST must be null", row.get(0));
                }
                sawRelayedFirst = gate.sawRelayedToCold();
            }
        }
        assertTrue("broker must relay non-null bound to cold worker under NULLS FIRST", sawRelayedFirst);

        clearAllTransportRules();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        boolean sawRelayedLast;
        try (GateState gate = gateColdWorker(coordinator, b -> b.longValue() >= HOT_BASE, false)) {
            try (
                EsqlQueryResponse last = runProfiled(
                    coordinator,
                    "FROM " + datasetLast + " | SORT id DESC NULLS LAST | LIMIT 5",
                    false,
                    pagedReducers()
                )
            ) {
                assertThat(externalScanNodeNames(last).size(), equalTo(2));
                List<List<Object>> rows = getValuesList(last);
                assertThat(
                    rows,
                    equalTo(
                        List.of(
                            List.of(HOT_BASE + 9, 9L),
                            List.of(HOT_BASE + 8, 8L),
                            List.of(HOT_BASE + 7, 7L),
                            List.of(HOT_BASE + 6, 6L),
                            List.of(HOT_BASE + 5, 5L)
                        )
                    )
                );
                sawRelayedLast = gate.sawRelayedToCold();
            }
        }
        assertTrue("broker must relay non-null bound to cold worker under NULLS LAST", sawRelayedLast);
        awaitAllBreakersZero();
    }

    public void testSingleWorkerDisablesRelay() throws Exception {
        String dataset = registerSkewedParquetDataset("topk_relay_single", FILES, ROWS_PER_FILE, true);
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        AtomicBoolean sawPull = new AtomicBoolean();
        MockTransportService.getInstance(coordinator)
            .addRequestHandlingBehavior(ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME, (handler, request, channel, task) -> {
                sawPull.set(true);
                dispatch(handler, request, channel, task);
            });

        QueryPragmas singleWorker = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "local").build());
        try (EsqlQueryResponse response = runProfiled(coordinator, "FROM " + dataset + " | SORT id DESC | LIMIT 5", false, singleWorker)) {
            assertThat(getValuesList(response), equalTo(expectedTop5Desc()));
            assertFalse("single-worker execution must not use broker relay", sawPull.get());
        }
        awaitAllBreakersZero();
    }

    public void testSoleRemoteWorkerOptOutDisablesRelay() throws Exception {
        String dataset = registerSkewedParquetDataset("topk_relay_sole_remote", FILES, ROWS_PER_FILE, true);
        internalCluster().stopRandomDataNode();
        String coordinator = coordinatorNode();
        assertBusy(
            () -> assertThat(
                client(coordinator).admin().cluster().prepareState(TEST_REQUEST_TIMEOUT).get().getState().nodes().getDataNodes().size(),
                equalTo(1)
            )
        );
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);

        AtomicInteger pullCount = new AtomicInteger();
        AtomicBoolean sawRequestBound = new AtomicBoolean();
        AtomicBoolean sawResponseBound = new AtomicBoolean();
        MockTransportService.getInstance(coordinator)
            .addRequestHandlingBehavior(ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME, (handler, request, channel, task) -> {
                pullCount.incrementAndGet();
                if (request instanceof NextExternalSplitsRequest req && req.topKBound() != null) {
                    sawRequestBound.set(true);
                }
                TransportChannel wrapped = new TransportChannel() {
                    @Override
                    public void sendResponse(TransportResponse message) {
                        if (message instanceof NextExternalSplitsResponse resp && resp.topKBound() != null) {
                            sawResponseBound.set(true);
                        }
                        channel.sendResponse(message);
                    }

                    @Override
                    public void sendResponse(Exception exception) {
                        channel.sendResponse(exception);
                    }

                    @Override
                    public String getProfileName() {
                        return channel.getProfileName();
                    }

                    @Override
                    public TransportVersion getVersion() {
                        return channel.getVersion();
                    }
                };
                dispatch(handler, request, wrapped, task);
            });

        try (
            EsqlQueryResponse response = runProfiled(
                coordinator,
                "FROM " + dataset + " | SORT id DESC | LIMIT 5",
                false,
                QueryPragmas.EMPTY
            )
        ) {
            assertThat(getValuesList(response), equalTo(expectedTop5Desc()));
            assertThat("sole remote worker must pull multiple batches from the broker", pullCount.get(), greaterThanOrEqualTo(2));
            assertFalse("sole remote worker must not send TopK bounds on pulls", sawRequestBound.get());
            assertFalse("broker must not return TopK bounds for a sole remote worker", sawResponseBound.get());
        }
        awaitAllBreakersZero();
    }

    public void testWidenedDateColumnResultsUnchanged() throws Exception {
        Path dir = createTempDir();
        // Even files store DATETIME (millis); odd files store DATE_NANOS (nanos), widened by union_by_name.
        long baseMillis = Instant.parse("2025-01-01T00:00:00Z").toEpochMilli();
        for (int f = 0; f < FILES; f++) {
            final int fileIdx = f;
            final boolean useNanos = (f % 2) == 1;
            String schema = useNanos
                ? "message test { required int64 ts (TIMESTAMP(NANOS, true)); required int64 id; }"
                : "message test { required int64 ts (TIMESTAMP(MILLIS, true)); required int64 id; }";
            writeParquet(dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)), schema, 10, 1024 * 1024, (g, i) -> {
                long ms = baseMillis + (fileIdx * 10L + i) * 1_000L;
                g.add("ts", useNanos ? ms * 1_000_000L : ms);
                g.add("id", fileIdx * 10L + i);
            });
        }
        String dataset = registerDataset(
            "topk_relay_dt_widened",
            CountingStorageProvider.location(dir) + "/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "union_by_name", "partition_sample_size", FILES)
        );
        String coordinator = coordinatorNode();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        String query = "FROM " + dataset + " | SORT ts DESC | LIMIT 5";
        List<List<Object>> pagedRows;
        boolean sawRelayedToCold;
        try (GateState gate = gateColdWorker(coordinator, null, true)) {
            try (EsqlQueryResponse response = runProfiled(coordinator, query, false, pagedReducers())) {
                pagedRows = getValuesList(response);
                assertThat(externalScanNodeNames(response).size(), equalTo(2));
                sawRelayedToCold = gate.sawRelayedToCold();
            }
        }
        clearAllTransportRules();
        try (EsqlQueryResponse eager = runProfiled(coordinator, query, false, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
        assertFalse("union_by_name sampling all files dispatches eagerly without broker relay", sawRelayedToCold);
        awaitAllBreakersZero();
    }

    public void testLimitByNotRelayed() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < FILES; f++) {
            final int fileIdx = f;
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 grp; required int64 id; }",
                10,
                1024 * 1024,
                (g, i) -> {
                    g.add("grp", (long) (i % 3));
                    g.add("id", fileIdx * 10L + i);
                }
            );
        }
        String dataset = registerDataset(
            "topk_relay_limit_by",
            CountingStorageProvider.location(dir) + "/*.parquet",
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = coordinatorNode();
        AtomicBoolean sawBoundOnWire = new AtomicBoolean();
        MockTransportService.getInstance(coordinator)
            .addRequestHandlingBehavior(ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME, (handler, request, channel, task) -> {
                if (((NextExternalSplitsRequest) request).topKBound() != null) {
                    sawBoundOnWire.set(true);
                }
                dispatch(handler, request, channel, task);
            });
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(PAGE_SIZE);
        String query = "FROM " + dataset + " | SORT grp ASC, id DESC | LIMIT 2 BY grp | SORT grp ASC, id DESC";
        List<List<Object>> pagedRows;
        try (EsqlQueryResponse response = runProfiled(coordinator, query, false, pagedReducers())) {
            pagedRows = getValuesList(response);
        }
        try (EsqlQueryResponse eager = runProfiled(coordinator, query, false, eagerPragmas())) {
            assertThat(pagedRows, equalTo(getValuesList(eager)));
        }
        assertFalse("LIMIT BY queries must not relay TopK bounds", sawBoundOnWire.get());
        awaitAllBreakersZero();
    }

    private void setRelayEnabled(boolean enabled) {
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(Settings.builder().put(PlannerSettings.CROSS_NODE_TOPK_BOUND_ENABLED.getKey(), enabled))
            .get();
    }

    private void clearAllTransportRules() {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
    }

    private GateState gateColdWorker(String coordinator, @Nullable Predicate<TopKRelayBound> isHotBound, boolean allowPullCountFallback) {
        MockTransportService coordTransport = MockTransportService.getInstance(coordinator);
        Object lock = new Object();
        AtomicReference<String> hotHop = new AtomicReference<>();
        AtomicReference<String> hotNodeName = new AtomicReference<>();
        AtomicBoolean sawRelayedToCold = new AtomicBoolean();
        AtomicBoolean released = new AtomicBoolean();
        List<Runnable> deferred = new ArrayList<>();
        Map<String, Integer> pullCounts = new ConcurrentHashMap<>();
        Map<String, Integer> seedSplitsByNode = new ConcurrentHashMap<>();

        // Identify the exact worker hop and node that received part-0000.parquet and record each
        // worker's initial seed split count before any pull RPC can arrive.
        for (String node : internalCluster().getNodeNames()) {
            if (node.equals(coordinator)) {
                continue;
            }
            MockTransportService workerTransport = MockTransportService.getInstance(node);
            coordTransport.addSendBehavior(workerTransport, (connection, requestId, action, request, options) -> {
                ExternalDispatchInspector.DispatchInfo info = ExternalDispatchInspector.dispatchInfo(request, "part-0000.parquet");
                if (info != null) {
                    seedSplitsByNode.merge(node, info.splitCount(), Integer::sum);
                    if (info.containsSuffix()) {
                        hotHop.compareAndSet(null, info.sessionId());
                        hotNodeName.compareAndSet(null, node);
                    }
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }

        AtomicReference<ScheduledCancellable> timeoutRef = new AtomicReference<>();
        Runnable releaseAll = () -> {
            List<Runnable> toRun;
            synchronized (lock) {
                if (released.compareAndSet(false, true) == false) {
                    return;
                }
                ScheduledCancellable future = timeoutRef.getAndSet(null);
                if (future != null) {
                    future.cancel();
                }
                toRun = new ArrayList<>(deferred);
                deferred.clear();
            }
            var executor = coordTransport.getThreadPool().executor(ThreadPool.Names.SEARCH);
            for (Runnable r : toRun) {
                executor.execute(r);
            }
        };

        // Release deferred cold pulls once the hot bound is published (or, for disabled-relay controls
        // only, after MAX_HOT_PULLS hot pulls), bounded by GATE_TIMEOUT to prevent hangs on test failure.
        timeoutRef.set(
            coordTransport.getThreadPool()
                .schedule(releaseAll, GATE_TIMEOUT, coordTransport.getThreadPool().executor(ThreadPool.Names.SEARCH))
        );

        coordTransport.addRequestHandlingBehavior(ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME, (handler, request, channel, task) -> {
            NextExternalSplitsRequest pull = (NextExternalSplitsRequest) request;
            String hop = pull.hopSessionId();
            boolean isHotHop = hop.equals(hotHop.get());
            TransportChannel wrapped = new TransportChannel() {
                @Override
                public String getProfileName() {
                    return channel.getProfileName();
                }

                @Override
                public void sendResponse(TransportResponse message) {
                    if (isHotHop == false && message instanceof NextExternalSplitsResponse r && r.topKBound() != null) {
                        sawRelayedToCold.set(true);
                    }
                    channel.sendResponse(message);
                }

                @Override
                public void sendResponse(Exception exception) {
                    channel.sendResponse(exception);
                }

                @Override
                public TransportVersion getVersion() {
                    return channel.getVersion();
                }
            };
            if (isHotHop) {
                int count = pullCounts.merge(hop, 1, Integer::sum);
                TopKRelayBound bound = pull.topKBound();
                boolean hotBoundReady = isHotBound != null ? (bound != null && isHotBound.test(bound)) : bound != null;
                boolean shouldRelease = hotBoundReady || (allowPullCountFallback && count >= MAX_HOT_PULLS);
                // Dispatch hot worker first so broker records any offered bound before releasing cold pulls.
                dispatch(handler, request, wrapped, task);
                if (shouldRelease) {
                    releaseAll.run();
                }
                return;
            }
            Runnable run = () -> dispatch(handler, request, wrapped, task);
            boolean defer;
            synchronized (lock) {
                defer = released.get() == false;
                if (defer) {
                    deferred.add(run);
                }
            }
            if (defer == false) {
                run.run();
            }
        });

        return new GateState(hotNodeName, sawRelayedToCold, seedSplitsByNode, releaseAll);
    }

    private record GateState(
        AtomicReference<String> hotNodeRef,
        AtomicBoolean sawRelayedToColdRef,
        Map<String, Integer> seedSplitsByNode,
        Runnable releaseAll
    ) implements AutoCloseable {

        String hotNodeName() {
            String node = hotNodeRef.get();
            assertNotNull("expected hot worker node holding part-0000.parquet", node);
            return node;
        }

        boolean sawRelayedToCold() {
            return sawRelayedToColdRef.get();
        }

        int seedSplitsFor(String node) {
            return seedSplitsByNode.getOrDefault(node, 0);
        }

        @Override
        public void close() {
            releaseAll.run();
        }
    }

    private static String coldNodeName(Set<String> scanNodes, String hotNode) {
        return scanNodes.stream().filter(n -> n.equals(hotNode) == false).findFirst().orElseThrow();
    }

    private static void dispatch(
        TransportRequestHandler<TransportRequest> handler,
        TransportRequest request,
        TransportChannel channel,
        Task task
    ) {
        try {
            handler.messageReceived(request, channel, task);
        } catch (Exception e) {
            channel.sendResponse(e);
        }
    }

    private String coordinatorNode() {
        String coordinator = internalCluster().getNodeNameThat(
            settings -> DiscoveryNode.canContainData(settings) == false && DiscoveryNode.isMasterNode(settings) == false
        );
        assertNotNull("expected coordinating-only node", coordinator);
        return coordinator;
    }

    private EsqlQueryResponse runProfiled(String coordinator, String query, boolean allowPartialResults, QueryPragmas pragmas) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query).allowPartialResults(allowPartialResults)
            .pragmas(pragmas)
            .acceptedPragmaRisks(true)
            .profile(true);
        return client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet();
    }

    private static QueryPragmas pagedReducers() {
        return new QueryPragmas(
            Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).put("task_concurrency", 1).build()
        );
    }

    private static QueryPragmas eagerPragmas() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
    }

    private static List<List<Object>> expectedTop5Desc() {
        return List.of(
            List.of(HOT_BASE + ROWS_PER_FILE - 1, (HOT_BASE + ROWS_PER_FILE - 1) * 10L),
            List.of(HOT_BASE + ROWS_PER_FILE - 2, (HOT_BASE + ROWS_PER_FILE - 2) * 10L),
            List.of(HOT_BASE + ROWS_PER_FILE - 3, (HOT_BASE + ROWS_PER_FILE - 3) * 10L),
            List.of(HOT_BASE + ROWS_PER_FILE - 4, (HOT_BASE + ROWS_PER_FILE - 4) * 10L),
            List.of(HOT_BASE + ROWS_PER_FILE - 5, (HOT_BASE + ROWS_PER_FILE - 5) * 10L)
        );
    }

    private static long externalRowsEmittedOnNode(EsqlQueryResponse response, String nodeName) {
        long total = 0;
        for (var driver : response.profile().drivers()) {
            if (nodeName.equals(driver.nodeName()) == false) {
                continue;
            }
            for (var op : driver.operators()) {
                if (op.operator().startsWith("ExternalDataSourceOperator")) {
                    total += op.status().rowsEmitted();
                }
            }
        }
        return total;
    }

    private void awaitAllBreakersZero() throws Exception {
        for (String node : internalCluster().getNodeNames()) {
            assertBusy(
                () -> assertThat(
                    "request breaker on [" + node + "] must return to 0",
                    internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST).getUsed(),
                    equalTo(0L)
                )
            );
        }
    }

    private String registerHiveSkewedDataset(String name, int fileCount, boolean desc) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            final boolean isHot = f == 0;
            final long idVal = desc
                ? (isHot ? HOT_BASE : f * (long) ROWS_PER_FILE)
                : (isHot ? 0L : HOT_BASE + (fileCount - f) * (long) ROWS_PER_FILE);
            Path partDir = dir.resolve(String.format(Locale.ROOT, "d=%02d", f)).resolve("id=" + idVal);
            Files.createDirectories(partDir);
            writeParquet(
                partDir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 payload; }",
                ROWS_PER_FILE,
                1024 * 1024,
                (g, i) -> g.add("payload", idVal * 10L + i)
            );
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // glob contains /**/
        String glob = CountingStorageProvider.location(dir) + "/**/*.parquet";
        return registerDataset(
            name,
            glob,
            Map.of("format", "parquet", "partition_detection", "hive", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
    }

    private String registerSkewedParquetDataset(String name, int fileCount, int rowsPerFile, boolean desc) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            final boolean isHot = f == 0;
            final long base = desc
                ? (isHot ? HOT_BASE : f * (long) rowsPerFile)
                : (isHot ? 0L : HOT_BASE + (fileCount - f) * (long) rowsPerFile);
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 id; required int64 payload; }",
                rowsPerFile,
                1024 * 1024,
                (g, i) -> {
                    long id = base + i;
                    g.add("id", id);
                    g.add("payload", id * 10L);
                }
            );
        }
        String glob = CountingStorageProvider.location(dir) + "/*.parquet";
        return registerDataset(name, glob, Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
    }
}
