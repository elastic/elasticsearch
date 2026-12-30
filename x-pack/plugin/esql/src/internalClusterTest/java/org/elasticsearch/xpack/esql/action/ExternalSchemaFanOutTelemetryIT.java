/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A refused schema fan-out stops the per-file metadata reads of a multi-file gather, and the node metrics must say
 * so without a log level being raised. Two CSV datasets of the same file count differ only in schema width: the
 * narrow one fits the schema budget and its gather resolves every file; the wide one overruns it, the refusal
 * counter moves, and the gather resolves no more files than there are metadata-read permits.
 * <p>
 * The stop needs every one of: a cacheable provider (local files are), {@code first_file_wins} (what
 * {@code registerLocalFileDataset} stores), an aggregate that wants statistics ({@code STATS COUNT(*)}), a complete
 * listing, a cold CSV footer with no row count (so the fold dies at the anchor), and an error mode other than
 * {@code skip_row} (CSV fails fast by default). Change one and the wide dataset reads every file.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalSchemaFanOutTelemetryIT extends AbstractExternalDataSourceIT {

    /** More files than permits, so the bound is not met by the file count alone. */
    private static final int FILE_COUNT = 24;
    /** The node's in-flight metadata-read cap; the setting's floor, so the memory bound cannot lower it. */
    private static final int PERMITS = 4;
    private static final int NARROW_COLUMNS = 2;
    /** Wide enough that FILE_COUNT entries overrun the schema slice of the cache below by a large margin. */
    private static final int WIDE_COLUMNS = 400;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put("esql.external.cache.size", "1mb")
            .put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), PERMITS)
            .build();
    }

    public void testRefusedFanOutIsVisibleAndBoundsMetadataReads() throws Exception {
        // Narrow first, so its admitted entries are not competing with a wide anchor already in the cache.
        assertGather(registerCsvDataset("fan_out_narrow", NARROW_COLUMNS), false);
        assertGather(registerCsvDataset("fan_out_wide", WIDE_COLUMNS), true);
    }

    private void assertGather(String dataset, boolean expectRefused) {
        resetMeters();
        long refusedBefore = usageRefused();
        try (var response = run("FROM " + dataset + " | STATS COUNT(*)")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) FILE_COUNT))));
        }
        // Precondition from the surface that predates the metrics: the sizing fell on the intended side.
        assertThat("refusal for [" + dataset + "] per usageStats", usageRefused() - refusedBefore, equalTo(expectRefused ? 1L : 0L));

        List<Measurement> scanned = histograms(ExternalSourceMetrics.DISCOVERY_FILES_SCANNED);
        assertThat(scanned, hasSize(1));
        assertThat(scanned.get(0).getLong(), equalTo((long) FILE_COUNT));
        List<Measurement> resolved = histograms(ExternalSourceMetrics.DISCOVERY_METADATA_FILES_RESOLVED);
        assertThat(resolved, hasSize(1));
        assertThat("joins the discovery pass it follows", resolved.get(0).attributes(), equalTo(scanned.get(0).attributes()));
        List<Measurement> refused = counters(ExternalSourceMetrics.DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL);
        if (expectRefused) {
            assertThat(refused, hasSize(1));
            assertThat(refused.get(0).getLong(), equalTo(1L));
            assertThat(refused.get(0).attributes(), equalTo(scanned.get(0).attributes()));
            assertThat("a refused gather is bounded by the permits", resolved.get(0).getLong(), lessThanOrEqualTo((long) PERMITS));
            assertThat("and, sized from the anchor, stops at it", resolved.get(0).getLong(), equalTo(1L));
        } else {
            assertThat(refused, hasSize(0));
            assertThat("an admitted gather resolves every file", resolved.get(0).getLong(), equalTo((long) FILE_COUNT));
        }
    }

    /** {@link #FILE_COUNT} one-row CSV files of {@code columns} long columns, registered as a first_file_wins dataset. */
    private String registerCsvDataset(String name, int columns) throws Exception {
        Path dir = createTempDir();
        String header = IntStream.range(0, columns).mapToObj(c -> "c" + c).collect(Collectors.joining(","));
        for (int i = 0; i < FILE_COUNT; i++) {
            String row = IntStream.range(0, columns).mapToObj(Integer::toString).collect(Collectors.joining(","));
            Files.writeString(dir.resolve("part" + i + ".csv"), header + "\n" + row + "\n");
        }
        return registerLocalFileDataset(name, StoragePath.fileUri(dir) + "/*.csv", Map.of("format", "csv"));
    }

    private long usageRefused() {
        PlanExecutor planExecutor = internalCluster().getInstance(PlanExecutor.class, internalCluster().getMasterName());
        return ((Number) planExecutor.cacheService().usageStats().get("schema_fan_out.refused")).longValue();
    }

    private List<TestTelemetryPlugin> telemetryPlugins() {
        List<TestTelemetryPlugin> plugins = new ArrayList<>();
        for (String node : internalCluster().getNodeNames()) {
            internalCluster().getInstance(PluginsService.class, node).filterPlugins(TestTelemetryPlugin.class).forEach(plugins::add);
        }
        return plugins;
    }

    private void resetMeters() {
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);
    }

    private List<Measurement> histograms(String name) {
        return telemetryPlugins().stream().flatMap(p -> p.getLongHistogramMeasurement(name).stream()).toList();
    }

    private List<Measurement> counters(String name) {
        return telemetryPlugins().stream().flatMap(p -> p.getLongCounterMeasurement(name).stream()).toList();
    }
}
