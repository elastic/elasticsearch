/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.Constants;
import org.elasticsearch.Build;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.AbstractExternalDataSourceIT;
import org.elasticsearch.xpack.esql.action.EsqlPluginWithEnterpriseOrTrialLicense;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils;
import org.elasticsearch.xpack.esql.datasource.bzip2.Bzip2DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.http.HttpDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.lz4.Lz4DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.zstd.ZstdDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.querylog.EsqlLogProducer;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.test.ActivityLoggingUtils.getMessageData;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry.GA_TEXT_CODECS;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class EsqlQueryMetricsCollectorIT extends AbstractExternalDataSourceIT {

    /** Written by the SPI-instantiated collector; read by the test body. */
    static volatile Map<String, Long> lastMetrics;

    /** Number of times the collector fired; lets a test assert it fired exactly once, since {@link #lastMetrics} is last-write-wins. */
    static final AtomicInteger collectorCalls = new AtomicInteger();

    /** Views created by the current test, in creation order; deleted by {@link #deleteViews()}. */
    private final List<String> viewNames = new ArrayList<>();

    /** How the last query the collector was called for ended; written by the SPI-instantiated collector. */
    static volatile QueryMetricsListener.Outcome lastOutcome;

    /** Number of times the collector written the way billing is, without outcomes, was called. */
    static final AtomicInteger successOnlyCollectorCalls = new AtomicInteger();

    /** Wants every outcome. */
    public static final class CapturingCollector implements QueryMetricsListener {
        @Override
        public void onQueryCompleted(Map<String, Long> metrics) {
            throw new AssertionError("a listener that implements the outcome is called with the outcome");
        }

        @Override
        public void onQueryCompleted(Outcome outcome, Map<String, Long> metrics) {
            EsqlQueryMetricsCollectorIT.lastOutcome = outcome;
            EsqlQueryMetricsCollectorIT.lastMetrics = metrics;
            EsqlQueryMetricsCollectorIT.collectorCalls.incrementAndGet();
        }
    }

    /** Written the way the billing listener is: it knows nothing of outcomes, so it must only be called for queries that succeeded. */
    public static final class SuccessOnlyCollector implements QueryMetricsListener {
        @Override
        public void onQueryCompleted(Map<String, Long> metrics) {
            EsqlQueryMetricsCollectorIT.successOnlyCollectorCalls.incrementAndGet();
        }
    }

    /**
     * Drops in for {@link EsqlEnterpriseWithDatasourceExtensions} and additionally loads
     * {@link QueryMetricsListener} extensions by calling
     * {@link EsqlPlugin#loadMetricsCollectors}, which is suppressed in the base
     * {@link EsqlPluginWithEnterpriseOrTrialLicense} no-op override.
     */
    public static final class EsqlEnterpriseWithCollector extends EsqlPluginWithEnterpriseOrTrialLicense {
        @Override
        public void loadExtensions(ExtensiblePlugin.ExtensionLoader loader) {
            loadMetricsCollectors(loader);
        }
    }

    @Before
    protected void checkLocalSources() {
        // We're using local data source here, which needs the flag
        assumeTrue("requires local filesystem feature flag", HttpDataSourcePlugin.ESQL_EXTERNAL_DATASOURCES_LOCAL_FEATURE_FLAG.isEnabled());
    }

    /**
     * The collectors are loaded by every integration test that loads the metrics collectors, which run in the same JVM, so queries of
     * another test can leave their calls here: start from nothing, not only end with nothing.
     */
    @Before
    protected void resetCollectors() {
        clearLastMetrics();
    }

    @After
    protected void clearLastMetrics() {
        lastMetrics = null;
        lastOutcome = null;
        collectorCalls.set(0);
        successOnlyCollectorCalls.set(0);
    }

    /**
     * The cluster is suite-scoped and the registry cleanup only removes datasets and data sources, so views created by a
     * test are deleted here, newest first so an outer view goes before the inner view it references. Best-effort like
     * {@code cleanupRegistry}: one failed delete must neither leave the remaining views behind nor mask the test's own failure.
     */
    @After
    protected void deleteViews() {
        for (int i = viewNames.size() - 1; i >= 0; i--) {
            String viewName = viewNames.get(i);
            try {
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { viewName })
                ).actionGet(30, TimeUnit.SECONDS);
            } catch (ResourceNotFoundException ignored) {
                // already deleted
            } catch (Exception e) {
                logger.warn("view cleanup [{}] failed", viewName, e);
            }
        }
        viewNames.clear();
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(
            CsvDataSourcePlugin.class,
            NdJsonDataSourcePlugin.class,
            GzipDataSourcePlugin.class,
            Bzip2DataSourcePlugin.class,
            ZstdDataSourcePlugin.class,
            Lz4DataSourcePlugin.class,
            ParquetDataSourcePlugin.class
        );
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlEnterpriseWithDatasourceExtensions.class);
        plugins.add(EsqlEnterpriseWithCollector.class);
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    public void testMetricsCollectorCsv() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        String csv = createCsv(5);
        Files.writeString(dir.resolve("data.csv"), csv);

        String datasetName = registerDataset("metrics_test_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        try (var ignored = run(syncEsqlQueryRequest("FROM " + datasetName + " | LIMIT 10"), TIMEOUT)) {
            // run the query — result discarded, only the collector side-effect matters
        }

        assertReadCpuNanos("csv");
        assertSplitDiscoveryCpuNanos("csv");
        assertPlanningCpuNanos("csv");
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.CPU_NANOS), greaterThanOrEqualTo(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.DRIVER_NANOS), greaterThan(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.BYTES_READ), greaterThan(0L));
    }

    /**
     * The APM query CPU counter must report, per component, exactly the CPU values sent to the billing listener for the
     * same query, so the two paths cannot drift apart again (planning was once reported as wall time in APM).
     */
    public void testApmQueryCpuMatchesBilledCpu() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String datasetName = registerDataset("apm_cpu_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        TestTelemetryPlugin telemetry = internalCluster().getInstance(PluginsService.class)
            .filterPlugins(TestTelemetryPlugin.class)
            .findFirst()
            .get();
        telemetry.resetMeter();
        lastMetrics = null;
        try (var ignored = run(syncEsqlQueryRequest("FROM " + datasetName + " | LIMIT 10"), TIMEOUT)) {
            // run the query — result discarded, only the metrics side-effects matter
        }

        assertThat(lastMetrics, notNullValue());
        assertApmCpuMatchesBilled(telemetry, ExternalSourceMetrics.CPU_COMPONENT_EXECUTION, QueryMetricsListener.CPU_NANOS);
        assertApmCpuMatchesBilled(telemetry, ExternalSourceMetrics.CPU_COMPONENT_READ, QueryMetricsListener.READ_CPU_NANOS);
        assertApmCpuMatchesBilled(telemetry, ExternalSourceMetrics.CPU_COMPONENT_PLANNING, QueryMetricsListener.PLANNING_CPU_NANOS);
        assertApmCpuMatchesBilled(
            telemetry,
            ExternalSourceMetrics.CPU_COMPONENT_SPLIT_DISCOVERY,
            QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS
        );
    }

    /**
     * The query log carries the values metering received for the same query.
     */
    public void testQueryLogCarriesMeteredValues() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String datasetName = registerDataset("querylog_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        lastMetrics = null;
        Map<String, String> logged = queryLogOf("FROM " + datasetName + " | LIMIT 10");
        assertThat(lastMetrics, notNullValue());
        assertLoggedMatchesBilled(logged, QueryMetricsListener.PLANNING_CPU_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.SPLIT_DISCOVERY_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.CPU_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.READ_CPU_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.DRIVER_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.READ_NANOS);
        assertLoggedMatchesBilled(logged, QueryMetricsListener.BYTES_READ);
    }

    /** The query log names the datasets a query read and their data sources, next to the indices. */
    public void testQueryLogNamesDatasetsAndDataSources() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String datasetName = registerDataset("named_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        Map<String, String> logged = queryLogOf("FROM " + datasetName + " | LIMIT 10");
        assertThat(logged.get(EsqlLogProducer.DATASETS_FIELD), equalTo(datasetName));
        assertThat(logged.get(EsqlLogProducer.DATA_SOURCES_FIELD), equalTo("test_ds"));
    }

    /** Runs a query and returns the query log entry it wrote. */
    private Map<String, String> queryLogOf(String query) {
        Logger queryLog = LogManager.getLogger(QueryLogging.QUERY_LOGGER_NAME);
        Level originalLevel = queryLog.getLevel();
        AccumulatingMockAppender appender = new AccumulatingMockAppender("query_log_appender");
        appender.start();
        Loggers.addAppender(queryLog, appender);
        Loggers.setLevel(queryLog, Level.TRACE);
        ActivityLoggingUtils.enableLoggers();
        try {
            try (var ignored = run(syncEsqlQueryRequest(query), TIMEOUT)) {
                // run the query — result discarded, only the logging side-effect matters
            }
            return getMessageData(appender.getLastEventAndReset());
        } finally {
            ActivityLoggingUtils.disableLoggers();
            Loggers.removeAppender(queryLog, appender);
            appender.stop();
            Loggers.setLevel(queryLog, originalLevel);
        }
    }

    private static void assertLoggedMatchesBilled(Map<String, String> logged, String billingKey) {
        long billed = lastMetrics.get(billingKey);
        assertThat("billed " + billingKey + " > 0", billed, greaterThan(0L));
        assertThat("logged " + billingKey, logged.get(EsqlLogProducer.PROFILE_PREFIX + billingKey), equalTo(Long.toString(billed)));
    }

    private static void assertApmCpuMatchesBilled(TestTelemetryPlugin telemetry, String component, String billingKey) {
        long apm = telemetry.getLongCounterMeasurement(ExternalSourceMetrics.QUERY_CPU_TOTAL)
            .stream()
            .filter(m -> component.equals(m.attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
        // recordQueryCpu skips zero components, so a billed 0 would make the equality below hold trivially.
        long billed = lastMetrics.get(billingKey);
        assertThat("billed " + billingKey + " > 0", billed, greaterThan(0L));
        assertThat("APM cpu.total{component=" + component + "} equals billed " + billingKey, apm, equalTo(billed));
    }

    /**
     * {@code LIMIT 0} folds the plan to empty before split discovery, so nothing is scanned, but the source was resolved
     * during planning and that work must still be metered.
     */
    public void testMetricsCollectorExternalSourceScanningNothing() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));

        String datasetName = registerDataset("metrics_limit0_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        try (var ignored = run(syncEsqlQueryRequest("FROM " + datasetName + " | LIMIT 0"), TIMEOUT)) {}

        assertThat("metrics must be set", lastMetrics, notNullValue());
        assertThat("collector must fire exactly once", collectorCalls.get(), equalTo(1));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
    }

    /**
     * An external source behind a view is only visible once the view is expanded, and {@code LIMIT 0} scans nothing:
     * the view must still be metered.
     */
    public void testMetricsCollectorExternalSourceInViewScanningNothing() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String datasetName = registerDataset("metrics_view_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        putView(new View("metrics_view", "FROM " + datasetName));

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_view | LIMIT 0"), TIMEOUT)) {}

        assertThat("metrics must be set", lastMetrics, notNullValue());
        assertThat("collector must fire exactly once", collectorCalls.get(), equalTo(1));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
    }

    /** The external source is two views deep, and {@code LIMIT 0} scans nothing: the nested view must still be metered. */
    public void testMetricsCollectorExternalSourceInNestedViewScanningNothing() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String datasetName = registerDataset("metrics_nested_view_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        putView(new View("metrics_inner_view", "FROM " + datasetName));
        putView(new View("metrics_outer_view", "FROM metrics_inner_view"));

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_outer_view | LIMIT 0"), TIMEOUT)) {}

        assertThat("metrics must be set", lastMetrics, notNullValue());
        assertThat("collector must fire exactly once", collectorCalls.get(), equalTo(1));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
    }

    /** A view over an index only touches no external source: it must not be metered, even though it is expanded like any view. */
    public void testMetricsCollectorIndexOnlyViewNotMetered() throws Exception {
        createIndex("metrics_view_index");
        client().prepareIndex("metrics_view_index").setId("1").setSource("a", 1).setRefreshPolicy(IMMEDIATE).get();
        putView(new View("metrics_index_view", "FROM metrics_view_index"));

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_index_view | LIMIT 0"), TIMEOUT)) {}

        assertThat(lastMetrics, nullValue());
        assertThat(collectorCalls.get(), equalTo(0));
    }

    /**
     * A partition filter that matches no file: split discovery runs and returns no splits, so nothing is scanned, but the
     * listing and partition matching must still be metered.
     */
    public void testMetricsCollectorExternalSourceAllPartitionsPruned() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path root = createTempDir();
        for (int year : new int[] { 2024, 2025 }) {
            Path dir = root.resolve("year=" + year);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("data.csv"), createCsv(5));
        }
        String datasetName = registerDataset(
            "metrics_pruned_ds",
            StoragePath.fileUri(root) + "/*/*.csv",
            Map.of("format", "csv", "partition_detection", "hive")
        );

        try (var ignored = run(syncEsqlQueryRequest("FROM " + datasetName + " | WHERE year == 1999 | LIMIT 10"), TIMEOUT)) {}

        assertThat("metrics must be set", lastMetrics, notNullValue());
        assertThat("collector must fire exactly once", collectorCalls.get(), equalTo(1));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
    }

    /** NdJson plain file — exercises the single-pass NdJson reader path. */
    public void testMetricsCollectorNdJson() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        String ndjson = createNdjson(5);
        Files.writeString(dir.resolve("data.ndjson"), ndjson);

        registerDataset("metrics_ndjson_ds", dir.resolve("data.ndjson").toUri().toString(), Map.of());

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_ndjson_ds | LIMIT 10"), TIMEOUT)) {}

        assertReadCpuNanos("ndjson");
        assertSplitDiscoveryCpuNanos("ndjson");
        assertPlanningCpuNanos("ndjson");
    }

    public void testMetricsCollectorStreamingNdJson() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.ndjson"), createNdjson(100));

        registerDataset("metrics_streaming_ndjson_ds", dir.resolve("data.ndjson").toUri().toString(), Map.of());

        var subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        StreamQueryTestUtils.executeStreamRequest(
            client(),
            syncEsqlQueryRequest("FROM metrics_streaming_ndjson_ds | LIMIT 200"),
            subscriber
        );
        assertThat(subscriber.rowCount.get(), greaterThan(0));

        assertReadCpuNanos("streaming-ndjson");
        assertSplitDiscoveryCpuNanos("streaming-ndjson");
        assertPlanningCpuNanos("streaming-ndjson");
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.CPU_NANOS), greaterThanOrEqualTo(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.DRIVER_NANOS), greaterThan(0L));
    }

    /**
     * @param splittable true for codecs that use {@code SPLITTABLE_OR_INDEXED_COMPRESSED} (e.g. bzip2), which run the full parse on
     *                   the producer thread so both {@code read_nanos} and {@code read_cpu_nanos} are populated; false for
     *                   {@code STREAM_ONLY_COMPRESSED} (e.g. zstd, gzip), where the producer only polls a queue and
     *                   {@code read_nanos} is near-zero.
     */
    private void assertCompressedDataset(String name, CheckedBiConsumer<Path, String, IOException> writer, boolean splittable)
        throws IOException {
        assumeTrue("Codec disabled in release", Build.current().isSnapshot() || GA_TEXT_CODECS.contains(name));
        Path dir = createTempDir();
        lastMetrics = null;
        // CSV
        String csv = createCsv(100);
        writer.accept(dir.resolve("data.csv." + name), csv);

        registerDataset("metrics_csv_ds_" + name, dir.resolve("data.csv." + name).toUri().toString(), Map.of());

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_csv_ds_" + name + " | LIMIT 200"), TIMEOUT)) {}

        if (splittable) {
            assertReadCpuNanos(name + "-csv");
        } else {
            assertThat(name + "-csv: metrics must be set", lastMetrics, notNullValue());
            assertThat(name + "-csv: read_cpu_nanos > 0", lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS), greaterThan(0L));
        }
        assertSplitDiscoveryCpuNanos(name + "-csv");

        lastMetrics = null;
        // NDJSON
        String ndjson = createNdjson(100);
        writer.accept(dir.resolve("data.ndjson." + name), ndjson);

        registerDataset("metrics_ndjson_ds_" + name, dir.resolve("data.ndjson." + name).toUri().toString(), Map.of());

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_ndjson_ds_" + name + " | LIMIT 200"), TIMEOUT)) {}

        if (splittable) {
            assertReadCpuNanos(name + "-ndjson");
        } else {
            assertThat(name + "-ndjson: metrics must be set", lastMetrics, notNullValue());
            assertThat(name + "-ndjson: read_cpu_nanos > 0", lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS), greaterThan(0L));
        }
        assertSplitDiscoveryCpuNanos(name + "-ndjson");
    }

    record CompressionTestCase(CheckedBiConsumer<Path, String, IOException> writer, boolean splittable) {}

    private static final Map<String, CompressionTestCase> COMPRESSION_TESTS = Map.of(
        "bz2",
        // bzip2: SPLITTABLE_OR_INDEXED_COMPRESSED — producer thread does the full parse, so read_nanos is populated
        new CompressionTestCase(AbstractExternalDataSourceIT::writeBzip2, true),
        // gzip/zstd/lz4: STREAM_ONLY_COMPRESSED — producer only polls the streaming coordinator queue, read_nanos is near-zero
        "gzip",
        new CompressionTestCase(AbstractExternalDataSourceIT::writeGzipped, false),
        "zstd",
        new CompressionTestCase(AbstractExternalDataSourceIT::writeZstd, false),
        "lz4",
        new CompressionTestCase(AbstractExternalDataSourceIT::writeLz4, false)
    );

    /**
     * Covers all three compression dispatch modes across both CSV and NDJSON:
     * <ul>
     *   <li><b>bzip2</b> ({@code SPLITTABLE_OR_INDEXED_COMPRESSED}): falls back to single-threaded
     *       {@code CompressionDelegatingFormatReader.read()}. The producer thread runs the full format parse
     *       directly, so both {@code read_nanos} and {@code read_cpu_nanos} are populated.</li>
     *   <li><b>gzip / zstd / lz4</b> ({@code STREAM_ONLY_COMPRESSED}): routes through
     *       {@link org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator}. The producer
     *       thread only polls the result queue, so {@code read_nanos} is near-zero; {@code read_cpu_nanos}
     *       captures the real CPU via the coordinator's background-thread accumulator.</li>
     * </ul>
     */
    public void testMetricsCompression() throws IOException {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        var codecNames = new HashSet<>(GA_TEXT_CODECS);
        codecNames.removeAll(COMPRESSION_TESTS.keySet());
        // All release codecs should be present in the compression tests
        assertTrue("All release codecs should be present in the compression tests, missing: " + codecNames, codecNames.isEmpty());
        for (var testCase : COMPRESSION_TESTS.entrySet()) {
            assertCompressedDataset(testCase.getKey(), testCase.getValue().writer, testCase.getValue().splittable);
        }
    }

    /**
     * Bracket multi-value CSV — exercises {@code SEGMENTABLE_UNCOMPRESSED_SEQUENTIAL} via
     * {@link org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator} from an uncompressed input.
     * <p>
     * Default CSV has {@code quoting=true} (CsvRecordSplitter, supportsStridedProbing=false → SEQUENTIAL). Brackets mode
     * additionally sets {@code supportsProvenProbing()=false}, so the sequential dispatcher falls through to the streaming
     * coordinator instead of ParallelParsingCoordinator. This is the only uncompressed path through that coordinator.
     * <p>
     * Same as the gzip tests, {@code read_nanos} is near-zero on the producer thread; only {@code read_cpu_nanos} is asserted.
     */
    public void testMetricsCollectorBracketsCsv() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        StringBuilder csv = new StringBuilder("id:integer,tags:keyword\n");
        for (int i = 0; i < 100; i++) {
            csv.append(i).append(",[tag_a_").append(i).append(",tag_b_").append(i).append("]\n");
        }
        Files.writeString(dir.resolve("data.csv"), csv.toString());

        registerDataset("metrics_brackets_csv_ds", dir.resolve("data.csv").toUri().toString(), Map.of("multi_value_syntax", "brackets"));

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_brackets_csv_ds | LIMIT 200"), TIMEOUT)) {}

        assertThat("brackets-csv: metrics must be set", lastMetrics, notNullValue());
        assertThat("brackets-csv: read_cpu_nanos > 0", lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS), greaterThan(0L));
        assertSplitDiscoveryCpuNanos("brackets-csv");
    }

    private static String createNdjson(int x) {
        StringBuilder ndjson = new StringBuilder();
        for (int i = 0; i < x; i++) {
            ndjson.append("{\"emp_no\":").append(i).append(",\"name\":\"name_").append(i).append("\"}\n");
        }
        return ndjson.toString();
    }

    private void putView(View view) {
        assertAcked(client().execute(PutViewAction.INSTANCE, new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, view)));
        viewNames.add(view.name());
    }

    private static String createCsv(int x) {
        StringBuilder csv = new StringBuilder("emp_no:integer,name:keyword\n");
        for (int i = 0; i < x; i++) {
            csv.append(i).append(",name_").append(i).append('\n');
        }
        return csv.toString();
    }

    /** Parquet file — exercises the Parquet format reader path. */
    public void testMetricsCollectorParquet() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        writeParquet(dir.resolve("data.parquet"), 100, 1024);

        registerDataset("metrics_parquet_ds", dir.resolve("data.parquet").toUri().toString(), Map.of());

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_parquet_ds | LIMIT 200"), TIMEOUT)) {}

        assertReadCpuNanos("parquet");
        assertSplitDiscoveryCpuNanos("parquet");
    }

    /**
     * Multi-file dataset — exercises the BoundedParallelGather path
     * where each file's split discovery runs on an executor thread (Change 2 CPU accounting).
     * Uses a glob URI so {@code FileSplitProvider} receives multiple file tasks and spawns BPG workers.
     */
    public void testMetricsCollectorMultiFileCsv() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        for (int i = 0; i < 3; i++) {
            Files.writeString(dir.resolve("data_" + i + ".csv"), createCsv(20));
        }

        registerDataset("metrics_multifile_csv_ds", StoragePath.fileUri(dir) + "/*.csv", Map.of("format", "csv"));

        try (var ignored = run(syncEsqlQueryRequest("FROM metrics_multifile_csv_ds | LIMIT 200"), TIMEOUT)) {}

        assertSplitDiscoveryCpuNanos("multifile-csv");
    }

    public void testNoCollectionWithoutExternalData() throws Exception {
        try (var ignored = run(syncEsqlQueryRequest("ROW a=1 | LIMIT 10"), TIMEOUT)) {
            // run the query — result discarded, only the collector side-effect matters
        }

        assertThat(lastMetrics, nullValue());

        // An index-only query scans data but touches no external source, so it must not be metered either.
        createIndex("test");
        client().prepareIndex("test").setId("1").setSource("a", 1).setRefreshPolicy(IMMEDIATE).get();
        try (var ignored = run(syncEsqlQueryRequest("FROM test | LIMIT 10"), TIMEOUT)) {
            // run the query — result discarded, only the collector side-effect matters
        }

        assertThat(lastMetrics, nullValue());
    }

    public void testWarmAggregate() throws Exception {
        Path dir = createTempDir();
        StringBuilder csv = new StringBuilder("emp_no:integer,salary:long\n");
        for (int i = 0; i < 5; i++) {
            csv.append(i).append(",").append(50000 + i).append('\n');
        }
        Files.writeString(dir.resolve("data.csv"), csv.toString());

        String ds = registerDataset("warm_agg_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        // Cold scan: populates the stats cache (row count, column stats).
        lastMetrics = null;
        try (var ignored = run(syncEsqlQueryRequest("FROM " + ds + " | LIMIT 200"), TIMEOUT)) {}
        assertThat("cold scan must be metered", lastMetrics, notNullValue());

        // Warm aggregate: answered from cached stats, so splitsScanned stays 0,
        // but the analyzed plan still contains an ExternalRelation, so the gate
        // in collectMetrics() (externalSource) fires.
        lastMetrics = null;
        try (var ignored = run(syncEsqlQueryRequest("FROM " + ds + " | STATS COUNT(*)"), TIMEOUT)) {}
        assertThat("warm COUNT(*) over external source must be metered", lastMetrics, notNullValue());
    }

    /**
     * Verifies that successive queries against the same CSV dataset do not accumulate
     * {@code read_cpu_nanos} across query boundaries. Each query gets its own
     * {@link org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceBuffer}, which owns the
     * {@code ExternalReadCounters} that back {@code read_cpu_nanos}.
     */
    public void testCsvReadNanosIsolatedBetweenQueries() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(1000));
        String dataset = registerDataset("csv_counter_isolation_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));
        assertCounterIsolatedBetweenQueries("FROM " + dataset + " | LIMIT 1000", "csv");
    }

    /**
     * Verifies that successive queries against the same NdJson dataset do not accumulate
     * {@code read_cpu_nanos} across query boundaries, and that the registry singleton's counters
     * remain zero.
     */
    public void testNdJsonReadNanosIsolatedBetweenQueries() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.ndjson"), createNdjson(1000));
        String dataset = registerDataset("ndjson_counter_isolation_ds", dir.resolve("data.ndjson").toUri().toString(), Map.of());
        assertCounterIsolatedBetweenQueries("FROM " + dataset + " | LIMIT 1000", "ndjson");
    }

    /**
     * Verifies that successive queries against the same Parquet dataset do not accumulate
     * {@code read_nanos} or {@code read_cpu_nanos} across query boundaries. Each query gets its own
     * {@link org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceBuffer}, which owns the
     * {@code ExternalReadCounters} that back {@code read_nanos} and {@code read_cpu_nanos}.
     *
     * <p>The assertion {@code Q_10 < 5 * Q_1} catches the geometric growth from accumulation
     * (Q_10 ≈ 10 * Q_1) while tolerating normal timing variance (up to 5×).
     */
    public void testParquetReadNanosIsolatedBetweenQueries() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path dir = createTempDir();
        // Small row-group size creates multiple splits so the slice-queue path records read_nanos
        // synchronously before query completion, making it reliably non-zero.
        writeParquet(dir.resolve("data.parquet"), 2000, 512);
        String dataset = registerDataset("counter_isolation_ds", dir.resolve("data.parquet").toUri().toString(), Map.of());
        assertCounterIsolatedBetweenQueries("FROM " + dataset + " | LIMIT 2000", "parquet");
    }

    /**
     * Runs {@code query} ten times and asserts that {@code read_cpu_nanos} is positive on each run
     * and does not grow by more than 5× from the first to the last query (which would indicate
     * counter accumulation across queries). Also verifies that the registry singleton for
     * {@code readerName} has zero counters after the runs.
     */
    private void assertCounterIsolatedBetweenQueries(String query, String readerName) throws Exception {
        int numQueries = 10;
        long[] readNanos = new long[numQueries];
        long[] readCpuNanos = new long[numQueries];
        for (int i = 0; i < numQueries; i++) {
            lastMetrics = null;
            try (var ignored = run(syncEsqlQueryRequest(query), TIMEOUT)) {}
            assertThat("query " + i + ": metrics must be collected", lastMetrics, notNullValue());
            Long rn = lastMetrics.get(QueryMetricsListener.READ_NANOS);
            Long rcn = lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS);
            assertThat("query " + i + ": read_nanos must be positive", rn, greaterThan(0L));
            assertThat("query " + i + ": read_cpu_nanos must be positive", rcn, greaterThan(0L));
            readNanos[i] = rn;
            readCpuNanos[i] = rcn;
        }
        assertIsolated("read_nanos", readNanos, numQueries);
        assertIsolated("read_cpu_nanos", readCpuNanos, numQueries);
    }

    private static void assertIsolated(String metric, long[] values, int numQueries) {
        long factor = numQueries / 2;
        // Use minimum of the last queries, to not fail on a single outlier
        long tailMin = LongStream.of(values).skip(factor).min().getAsLong();
        // The tail minimum is ~(numQueries / 2 + 1) * Q_1 under accumulation, so numQueries / 2 stays just below that.
        long maxAllowed = Math.max(values[0], TimeUnit.MILLISECONDS.toNanos(1)) * factor;
        assertTrue(
            metric
                + ": min of last "
                + (numQueries - factor)
                + " queries="
                + tailMin
                + " must be < "
                + maxAllowed
                + " ("
                + factor
                + " * max(Q_1="
                + values[0]
                + ", 1ms)); a larger value indicates counter accumulation across queries",
            tailMin < maxAllowed
        );
    }

    /** Asserts that {@code split_discovery_cpu_nanos} is populated and does not exceed {@code split_discovery_nanos}. */
    private void assertSplitDiscoveryCpuNanos(String format) {
        assertThat(format + ": metrics must be set", lastMetrics, notNullValue());
        assertThat(format + ": split_discovery_nanos > 0", lastMetrics.get(QueryMetricsListener.SPLIT_DISCOVERY_NANOS), greaterThan(0L));
        assertThat(
            format + ": split_discovery_cpu_nanos > 0",
            lastMetrics.get(QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS),
            greaterThan(0L)
        );
    }

    /**
     * Planning CPU is measured (positive) and bounded by planning wall time across all cores: the resolver's
     * per-file fan-out can run planning on several threads at once, but never more CPU than the cores allow.
     */
    private void assertPlanningCpuNanos(String format) {
        assertThat(format + ": metrics must be set", lastMetrics, notNullValue());
        Long planningCpuNanos = lastMetrics.get(QueryMetricsListener.PLANNING_CPU_NANOS);
        assertThat(format + ": planning_cpu_nanos > 0", planningCpuNanos, greaterThan(0L));
        assertThat(
            format + ": planning CPU cannot exceed planning wall time across all cores",
            planningCpuNanos,
            lessThanOrEqualTo(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS) * Runtime.getRuntime().availableProcessors())
        );
    }

    /** Asserts that {@code read_cpu_nanos} is populated and does not exceed {@code read_nanos}. */
    private void assertReadCpuNanos(String format) {
        assertThat(format + ": metrics must be set", lastMetrics, notNullValue());
        assertThat(format + ": read_nanos > 0", lastMetrics.get(QueryMetricsListener.READ_NANOS), greaterThan(0L));
        assertThat(format + ": read_cpu_nanos > 0", lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS), greaterThan(0L));
    }

    /**
     * A CSV whose header declares an integer column and whose row [badRow] is not an integer: a scan fails on it, after reading
     * the rows before.
     */
    private Path writeCsvWithBadRow(int badRow, int rows) throws IOException {
        Path dir = createTempDir();
        StringBuilder csv = new StringBuilder("emp_no:integer\n");
        for (int i = 0; i < rows; i++) {
            csv.append(i == badRow ? "not_a_number" : Integer.toString(i)).append('\n');
        }
        Files.writeString(dir.resolve("bad.csv"), csv);
        return dir.resolve("bad.csv");
    }

    /**
     * A query that fails halfway through the scan is metered, with the work it did before it failed and the outcome that tells a
     * consumer not to bill it: its planning, its split discovery and what its drivers read.
     */
    public void testFailedQueryMidScanIsMetered() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path file = writeCsvWithBadRow(20_000, 40_000);
        String dataset = registerDataset("metrics_failing_ds", file.toUri().toString(), Map.of("format", "csv"));

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS s = SUM(emp_no)"), TIMEOUT)) {
                // the scan must fail on the malformed row
            }
        });

        assertThat("collector must fire exactly once", collectorCalls.get(), equalTo(1));
        assertThat(lastOutcome, equalTo(QueryMetricsListener.Outcome.FAILED));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_NANOS), greaterThan(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.PLANNING_CPU_NANOS), greaterThan(0L));
        assertThat(lastMetrics.get(QueryMetricsListener.SPLIT_DISCOVERY_NANOS), greaterThan(0L));
        assertThat(
            "what the drivers read before the failure is reported",
            lastMetrics.get(QueryMetricsListener.READ_CPU_NANOS),
            greaterThan(0L)
        );
        assertThat(lastMetrics.get(QueryMetricsListener.DRIVER_NANOS), greaterThan(0L));
    }

    /**
     * The CPU of a query that failed is in an APM counter of its own, with its outcome, equal to what the listener was given, and
     * not in the one that matches what is billed.
     */
    public void testApmCpuOfAFailedQueryIsNotPartOfTheBilledCounter() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path file = writeCsvWithBadRow(20_000, 40_000);
        String dataset = registerDataset("metrics_apm_failing_ds", file.toUri().toString(), Map.of("format", "csv"));
        TestTelemetryPlugin telemetry = internalCluster().getInstance(PluginsService.class)
            .filterPlugins(TestTelemetryPlugin.class)
            .findFirst()
            .get();
        telemetry.resetMeter();

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS s = SUM(emp_no)"), TIMEOUT)) {
                // the scan must fail on the malformed row
            }
        });

        assertThat(lastOutcome, equalTo(QueryMetricsListener.Outcome.FAILED));
        assertThat("what is billed is not affected", telemetry.getLongCounterMeasurement(ExternalSourceMetrics.QUERY_CPU_TOTAL), empty());
        assertUnsuccessfulApmCpuMatches(
            telemetry,
            ExternalSourceMetrics.CPU_COMPONENT_PLANNING,
            ExternalSourceMetrics.OUTCOME_FAILURE,
            QueryMetricsListener.PLANNING_CPU_NANOS
        );
        assertUnsuccessfulApmCpuMatches(
            telemetry,
            ExternalSourceMetrics.CPU_COMPONENT_READ,
            ExternalSourceMetrics.OUTCOME_FAILURE,
            QueryMetricsListener.READ_CPU_NANOS
        );
        assertThat(
            "nothing is recorded for the other outcome",
            telemetry.getLongCounterMeasurement(ExternalSourceMetrics.QUERY_UNSUCCESSFUL_CPU_TOTAL)
                .stream()
                .filter(m -> ExternalSourceMetrics.OUTCOME_CANCELLED.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
                .toList(),
            empty()
        );
    }

    private static void assertUnsuccessfulApmCpuMatches(
        TestTelemetryPlugin telemetry,
        String component,
        String outcome,
        String listenerKey
    ) {
        long apm = telemetry.getLongCounterMeasurement(ExternalSourceMetrics.QUERY_UNSUCCESSFUL_CPU_TOTAL)
            .stream()
            .filter(m -> outcome.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .filter(m -> component.equals(m.attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
        long reported = lastMetrics.get(listenerKey);
        assertThat("reported " + listenerKey + " > 0", reported, greaterThan(0L));
        assertThat("APM cpu.unsuccessful.total{" + outcome + "," + component + "} equals reported " + listenerKey, apm, equalTo(reported));
    }

    /** The billing listener does not know about outcomes: it is called for the query that succeeded and not for the one that failed. */
    public void testListenerThatIgnoresOutcomesIsOnlyCalledForSuccess() throws Exception {
        assumeFalse("Windows has bad timer resolution, metrics are not accurate", Constants.WINDOWS);
        Path file = writeCsvWithBadRow(100, 200);
        String failing = registerDataset("metrics_failing_ds", file.toUri().toString(), Map.of("format", "csv"));
        Path dir = createTempDir();
        Files.writeString(dir.resolve("data.csv"), createCsv(5));
        String succeeding = registerDataset("metrics_succeeding_ds", dir.resolve("data.csv").toUri().toString(), Map.of("format", "csv"));

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM " + failing + " | STATS s = SUM(emp_no)"), TIMEOUT)) {
                // the scan must fail on the malformed row
            }
        });
        assertThat(collectorCalls.get(), equalTo(1));
        assertThat(lastOutcome, equalTo(QueryMetricsListener.Outcome.FAILED));
        assertThat("not called for a query that failed", successOnlyCollectorCalls.get(), equalTo(0));

        try (var ignored = run(syncEsqlQueryRequest("FROM " + succeeding + " | LIMIT 10"), TIMEOUT)) {
            // run the query — result discarded, only the collector side-effect matters
        }
        assertThat(collectorCalls.get(), equalTo(2));
        assertThat(lastOutcome, equalTo(QueryMetricsListener.Outcome.SUCCESS));
        assertThat("called for a query that succeeded", successOnlyCollectorCalls.get(), equalTo(1));
    }

    /** A query that fails before it reads anything, in the analysis, is not metered unless it resolved an external source. */
    public void testQueryThatFailsBeforeResolvingAnExternalSourceIsNotMetered() throws Exception {
        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM no_such_dataset_or_index | LIMIT 10"), TIMEOUT)) {
                // the query must fail
            }
        });
        assertThat(collectorCalls.get(), equalTo(0));
        assertThat(lastMetrics, nullValue());
    }
}
