/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.Constants;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.http.HttpDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.dataset.CloseDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.DeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.OpenDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.datasource.CloseDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.DataSourceService;
import org.elasticsearch.xpack.esql.datasources.datasource.DeleteDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.OpenDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceTelemetryVocabulary.Type;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * End-to-end integration for the ES|QL external-data-source operational metrics
 * ({@link ExternalSourceMetrics}, the {@code es.esql.datasources.*} family). This is the
 * {@code TestTelemetryPlugin}-on-a-real-cluster precedent ({@code S3BlobStoreRepositoryMetricsTests} /
 * {@code SnapshotMetricsIT} / {@code TelemetryIT}) that the holder-unit coverage lacks: it runs a REAL
 * external scan of a local CSV fixture via {@code FROM <dataset>} on a real cluster and asserts the whole
 * metric pipeline actually fires with the expected values and attributes.
 *
 * <p>It merges two sibling patterns: {@link FromDatasetIT} (register a data source + a file-backed dataset
 * through the CRUD API, then run {@code FROM <dataset>}) and {@link TelemetryIT} (add
 * {@link TestTelemetryPlugin} to {@code nodePlugins()}, pull each node's plugin via {@link PluginsService},
 * and read {@link Measurement}s). The DataSourceModule wires {@link ExternalSourceMetrics} to
 * {@code services.telemetryProvider().getMeterRegistry()}, which is the {@link TestTelemetryPlugin}'s
 * recording registry, so the production {@code recordX} call sites land in the recorder.
 *
 * <p>The metric families fire on different nodes — storage/parse on the data node, discovery/query at the
 * coordinator — so every assertion aggregates each node's {@link TestTelemetryPlugin} measurements. The
 * cluster is single-node (like {@link FromDatasetIT}) so coordinator and data node coincide and the values
 * are deterministic, but the aggregation helpers are node-count agnostic and hold for a larger cluster.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalSourceTelemetryIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    /** What a dataset pointing at a file that does not exist is categorised as. */
    private static final String EXPECTED_MISSING_FILE_ERROR_TYPE = "discovery";
    private static final int EXPECTED_MISSING_FILE_ERROR_TYPE_INDEX = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf(
        EXPECTED_MISSING_FILE_ERROR_TYPE
    );

    /** Minimal pass-through validator registered for type {@code test}; accepts any resource scheme (mirrors {@link FromDatasetIT}). */
    public static final class TestDataSourcePlugin extends Plugin implements DataSourcePlugin {
        @Override
        public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
            return Map.of("test", new TestValidator());
        }
    }

    private static final class TestValidator implements DataSourceValidator {
        @Override
        public String type() {
            return "test";
        }

        @Override
        public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
            Map<String, DataSourceSetting> out = new HashMap<>();
            for (Map.Entry<String, Object> e : datasourceSettings.entrySet()) {
                out.put(e.getKey(), new DataSourceSetting(e.getValue(), e.getKey().startsWith("secret_")));
            }
            return out;
        }

        @Override
        public Map<String, Object> validateDataset(
            Map<String, DataSourceSetting> datasourceSettings,
            String resource,
            Map<String, Object> datasetSettings
        ) {
            return datasetSettings == null ? Map.of() : new HashMap<>(datasetSettings);
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(HttpDataSourcePlugin.class);
        plugins.add(CsvDataSourcePlugin.class);
        plugins.add(GzipDataSourcePlugin.class);
        plugins.add(NdJsonDataSourcePlugin.class);
        plugins.add(TestDataSourcePlugin.class);
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    /** Determinism over planner-regression diversity: a plain scan, no random pragmas, so parse.rows is exact. */
    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .putList(ExternalSourceSettings.LOCAL_ALLOWED_PATHS.getKey(), createTempDir().getParent().toString())
            .build();
    }

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires dataset-in-from-command capability", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("requires local filesystem feature flag", HttpDataSourcePlugin.ESQL_EXTERNAL_DATASOURCES_LOCAL_FEATURE_FLAG.isEnabled());
    }

    /** SUITE-scoped cluster: names every dataset/data source a test body PUTs so {@link #cleanup} can drop them between methods. */
    private static final Set<String> CREATED_DATASETS = Set.of(
        "emp_glob",
        "emp_missing",
        "emp_gz",
        "emp_crud",
        "emp_dep",
        "emp_iae",
        "emp_cpu",
        "emp_bad_row",
        "emp_dup_header",
        "emp_client_ok",
        "emp_client_bad",
        "emp_fmt_csv",
        "emp_fmt_nd",
        "emp_closed"
    );
    private static final Set<String> CREATED_DATASOURCES = Set.of(
        "ds",
        "ds_cpu",
        "ds_crud",
        "ds_max",
        "ds_dep",
        "ds_iae",
        "ds_bad_row",
        "ds_dup_header",
        "ds_client",
        "ds_fmt",
        "ds_closed"
    );

    @After
    public void cleanup() throws Exception {
        for (String ds : CREATED_DATASETS) {
            try {
                client().execute(DeleteDatasetAction.INSTANCE, new DeleteDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { ds }))
                    .get(30, TimeUnit.SECONDS);
            } catch (ResourceNotFoundException ignored) {
                // never created by this method
            } catch (Exception e) {
                logger.warn("dataset cleanup [{}] failed", ds, e);
            }
        }
        for (String name : CREATED_DATASOURCES) {
            try {
                client().execute(
                    DeleteDataSourceAction.INSTANCE,
                    new DeleteDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { name })
                ).get(30, TimeUnit.SECONDS);
            } catch (ResourceNotFoundException ignored) {
                // never created by this method
            } catch (Exception e) {
                logger.warn("data source cleanup [{}] failed", name, e);
            }
        }
    }

    /**
     * A real external scan proves the whole pipeline metric family fires with the expected values/attributes.
     * A two-file glob dataset is used deliberately: discovery ({@code discovery.*}) is only recorded on the
     * multi-file resolution path (single-file resolution skips glob listing), so the glob is what lets the
     * discovery instruments be asserted end-to-end. The fixture has 10 rows total (6 + 4) across two files.
     */
    public void testExternalScanFiresPipelineMetrics() throws Exception {
        Path dir = createTempDir();
        // Two CSV files, identical schema, 6 + 4 = 10 data rows total.
        StringBuilder f1 = new StringBuilder("emp_no:integer,first_name:keyword\n");
        for (int i = 0; i < 6; i++) {
            f1.append(i).append(",name_").append(i).append('\n');
        }
        StringBuilder f2 = new StringBuilder("emp_no:integer,first_name:keyword\n");
        for (int i = 6; i < 10; i++) {
            f2.append(i).append(",name_").append(i).append('\n');
        }
        Files.writeString(dir.resolve("part-1.csv"), f1.toString());
        Files.writeString(dir.resolve("part-2.csv"), f2.toString());

        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds", "test", null, new HashMap<>())
            )
        );
        // Glob resource so resolution takes the multi-file discovery path.
        String globResource = dir.toUri() + "*.csv";
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(TIMEOUT, TIMEOUT, "emp_glob", "ds", globResource, null, new HashMap<>(Map.of("format", "csv")))
            )
        );

        // Snapshot accumulator before the query so assertions use deltas (SUITE-scoped cluster).
        long parseRowsBefore = clusterTotal(DataSourceUsageAccumulator::parseRows);
        long parseRowsCsvBefore = clusterTotal(a -> a.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV));
        long storageRequestsBefore = clusterTotal(a -> a.storageRequests(Type.LOCAL));
        long storageBytesReadBefore = clusterTotal(a -> a.storageBytesRead(Type.LOCAL));
        long queriesSuccessBefore = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS));
        long queriesFailureBefore = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE));
        long filesScannedBucketBefore = clusterTotal(a -> a.discoveryFilesScanned(1));
        long discoveryFailuresBefore = clusterTotal(DataSourceUsageAccumulator::discoveryFailures);

        // Isolate: only this query's measurements should be present on any node.
        resetAllMeters();

        int returnedRows;
        try (var response = run(syncEsqlQueryRequest("FROM emp_glob | SORT emp_no"), TIMEOUT)) {
            returnedRows = getValuesList(response).size();
        }
        assertThat("the scan must return every fixture row", returnedRows, equalTo(10));

        collectAllMeters();
        assertNoSchemeAttribute();

        // --- discovery (coordinator), multi-file listing path ---
        Measurement filesScanned = singleForType(histograms(ExternalSourceMetrics.DISCOVERY_FILES_SCANNED), "local");
        assertThat("discovery.files_scanned must record the two-file listing", filesScanned.getLong(), equalTo(2L));
        Measurement bytesListed = singleForType(histograms(ExternalSourceMetrics.DISCOVERY_BYTES_LISTED), "local");
        assertThat(
            "discovery.bytes_listed must be the size of the two listed files",
            bytesListed.getLong(),
            equalTo(Files.size(dir.resolve("part-1.csv")) + Files.size(dir.resolve("part-2.csv")))
        );
        assertThat(
            "discovery.duration must be recorded (value may be sub-ms)",
            forType(histograms(ExternalSourceMetrics.DISCOVERY_DURATION), "local"),
            not(hasSize(0))
        );

        // --- parse (data node): exactly the rows the scan produced, tagged type=local (file folded) and format=csv ---
        assertThat(
            "parse.rows.total must equal the number of rows scanned with {type=local, format=csv}",
            counterTotalForTypeAndFormat(ExternalSourceMetrics.PARSE_ROWS_TOTAL, "local", "csv"),
            equalTo(10L)
        );
        assertThat(
            "parse.duration must be recorded with {type=local, format=csv}",
            forTypeAndFormat(histograms(ExternalSourceMetrics.PARSE_DURATION), "local", "csv"),
            not(hasSize(0))
        );
        assertThat(
            "parse.splits_scanned must be recorded with {type=local, format=csv}",
            forTypeAndFormat(histograms(ExternalSourceMetrics.PARSE_SPLITS_SCANNED), "local", "csv"),
            not(hasSize(0))
        );
        assertThat(
            "time_to_first_row must be recorded with {type=local, format=csv}",
            forTypeAndFormat(histograms(ExternalSourceMetrics.QUERY_TIME_TO_FIRST_ROW), "local", "csv"),
            not(hasSize(0))
        );

        // --- query level (coordinator): exactly one successful external-source query ---
        assertThat(
            "queries.total{outcome=success} must be exactly 1",
            counterTotalForOutcome(ExternalSourceMetrics.QUERIES_TOTAL, ExternalSourceMetrics.OUTCOME_SUCCESS),
            equalTo(1L)
        );
        assertThat(
            "queries.total{outcome=failure} must not fire for a successful query",
            counterTotalForOutcome(ExternalSourceMetrics.QUERIES_TOTAL, ExternalSourceMetrics.OUTCOME_FAILURE),
            equalTo(0L)
        );
        assertThat(
            "query.duration must be recorded for the success outcome",
            forOutcome(histograms(ExternalSourceMetrics.QUERY_DURATION), ExternalSourceMetrics.OUTCOME_SUCCESS),
            not(hasSize(0))
        );
        // A clean success trips neither the discovery-failure nor the breaker counter.
        assertThat("no discovery failures on a clean scan", counterTotal(ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL), equalTo(0L));

        // storage read layer (data node), tagged with the canonical local type (file:// folded)
        assertThat(
            "storage.requests.total must fire for type=local (file folded)",
            counterTotalForType(ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL, "local"),
            greaterThan(0L)
        );
        assertThat(
            "storage.bytes_read.total must fire for type=local (file folded)",
            counterTotalForType(ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL, "local"),
            greaterThan(0L)
        );

        // ---- phone-home accumulator (DataSourceUsageAccumulator) — delta assertions ----
        // The accumulator is never reset (it is a lifetime counter), so compare fresh readings
        // against the before-values captured above.
        assertThat(
            "phone-home: parse.rows must increase by 10",
            clusterTotal(DataSourceUsageAccumulator::parseRows) - parseRowsBefore,
            equalTo(10L)
        );
        assertThat(
            "phone-home: parse.rows.by_format.csv must increase by 10",
            clusterTotal(a -> a.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV)) - parseRowsCsvBefore,
            equalTo(10L)
        );
        assertThat(
            "phone-home: storage.requests (local type) must fire",
            clusterTotal(a -> a.storageRequests(Type.LOCAL)) - storageRequestsBefore,
            greaterThan(0L)
        );
        assertThat(
            "phone-home: storage.bytes_read (local type) must fire",
            clusterTotal(a -> a.storageBytesRead(Type.LOCAL)) - storageBytesReadBefore,
            greaterThan(0L)
        );
        assertThat(
            "phone-home: queries.total (success outcome) must increase by 1",
            clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS)) - queriesSuccessBefore,
            equalTo(1L)
        );
        assertThat(
            "phone-home: queries.total (failure outcome) must not fire for a successful query",
            clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE)) - queriesFailureBefore,
            equalTo(0L)
        );
        assertThat(
            "phone-home: discovery.files_scanned bucket for 2 files must be populated",
            clusterTotal(a -> a.discoveryFilesScanned(1)) - filesScannedBucketBefore,  // COUNT_THRESHOLDS[1]=10, so 2 files → bucket 1
                                                                                       // (lt_10)
            greaterThan(0L)
        );
        assertThat(
            "phone-home: no discovery failures on a clean scan",
            clusterTotal(DataSourceUsageAccumulator::discoveryFailures) - discoveryFailuresBefore,
            equalTo(0L)
        );
    }

    /**
     * A real discovery failure proves the failure-side counter fires. The dataset points at a single
     * nonexistent file, so resolution throws while listing/reading it, the resolver records
     * {@code discovery.failures.total}, and the query surfaces the error. Because resolution fails during
     * analysis — before the analyzed plan carries the external-source flag — the coordinator's
     * {@code queries.total{outcome=failure}} is intentionally NOT bumped (that counter only covers queries
     * that reached execution with a resolved external source; see {@link ExternalSourceMetrics#QUERIES_TOTAL}).
     * The discovery-side counter is what owns a resolution failure, and that is what this asserts.
     */
    public void testFailingExternalScanFiresDiscoveryFailure() throws Exception {
        Path dir = createTempDir();
        // A concrete single-file resource that does not exist: resolution opens it and throws.
        String missingResource = dir.resolve("does-not-exist.csv").toUri().toString();

        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_missing",
                    "ds",
                    missingResource,
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );

        // Snapshot before so delta assertions are order-independent.
        long discoveryFailuresBefore = clusterTotal(DataSourceUsageAccumulator::discoveryFailures);
        long discoveryFailuresOfTypeBefore = clusterTotal(a -> a.discoveryFailures(EXPECTED_MISSING_FILE_ERROR_TYPE_INDEX));
        long queriesSuccessBefore = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS));

        resetAllMeters();

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM emp_missing | LIMIT 10"), TIMEOUT)) {
                // resolution of the missing file must fail before any rows are produced
            }
        });

        collectAllMeters();

        assertThat(
            "discovery.failures.total must fire when resolution of a missing file fails",
            counterTotal(ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL),
            greaterThanOrEqualTo(1L)
        );
        // The failure says why, not just that: the missing file is a client error, categorised as such, on the local type.
        List<Measurement> discoveryFailures = counters(ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL);
        assertThat(discoveryFailures, not(empty()));
        for (Measurement failure : discoveryFailures) {
            assertThat(failure.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
            assertThat(failure.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo(EXPECTED_MISSING_FILE_ERROR_TYPE));
            assertThat(failure.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        }
        // The resolution never reached execution with a resolved external source, so the coordinator's
        // per-query success counter must stay untouched.
        assertThat(
            "a resolution failure must not record a successful query",
            counterTotalForOutcome(ExternalSourceMetrics.QUERIES_TOTAL, ExternalSourceMetrics.OUTCOME_SUCCESS),
            equalTo(0L)
        );

        // ---- phone-home accumulator — delta assertions ----
        assertThat(
            "phone-home: discovery.failures must increase when resolution of a missing file fails",
            clusterTotal(DataSourceUsageAccumulator::discoveryFailures) - discoveryFailuresBefore,
            greaterThanOrEqualTo(1L)
        );
        assertThat(
            "phone-home: discovery.failures.by_error_type must increase for the category of the failure",
            clusterTotal(a -> a.discoveryFailures(EXPECTED_MISSING_FILE_ERROR_TYPE_INDEX)) - discoveryFailuresOfTypeBefore,
            greaterThanOrEqualTo(1L)
        );
        assertThat(
            "phone-home: queries.total (success) must not increase for a resolution failure",
            clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS)) - queriesSuccessBefore,
            equalTo(0L)
        );
    }

    /**
     * A query that resolves fine but fails while scanning says why it failed: the failure series of
     * {@code queries.total} / {@code query.duration.histogram} carries {@code error_type} and the HTTP status, and the
     * phone-home failures-by-error-type counters add up to the failure outcome.
     */
    public void testFailingExternalQueryCarriesErrorTypeAndStatus() throws Exception {
        Path dir = createTempDir();
        // The header declares an integer column, the second row is not an integer.
        Files.writeString(dir.resolve("bad.csv"), "emp_no:integer\n1\nnot_a_number\n3\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_bad_row", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_bad_row",
                    "ds_bad_row",
                    dir.resolve("bad.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        long failuresBefore = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE));
        long byTypeBefore = clusterTotal(IT_SUM_OF_QUERY_FAILURES);
        resetAllMeters();

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM emp_bad_row | STATS s = SUM(emp_no)"), TIMEOUT)) {
                // the scan must fail on the malformed row
            }
        });
        collectAllMeters();

        List<Measurement> failed = counters(ExternalSourceMetrics.QUERIES_TOTAL).stream()
            .filter(m -> ExternalSourceMetrics.OUTCOME_FAILURE.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .toList();
        assertThat(failed, hasSize(1));
        // KNOWN GAP: the CSV reader reports a malformed data row as a plain IllegalArgumentException, which carries no typed
        // condition, so it is counted as "other" rather than "format" (see testMalformedHeaderIsADiscoveryFailureOfTypeFormat for
        // a failure that is typed). Pinned on purpose: when the reader starts tagging row failures as malformed data this
        // assertion has to move to "format".
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        List<Measurement> failedDurations = histograms(ExternalSourceMetrics.QUERY_DURATION).stream()
            .filter(m -> ExternalSourceMetrics.OUTCOME_FAILURE.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .toList();
        assertThat(failedDurations, hasSize(1));
        assertThat(failedDurations.get(0).attributes(), equalTo(failed.get(0).attributes()));
        long failuresAfter = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE));
        assertThat(failuresAfter - failuresBefore, equalTo(1L));
        assertThat(clusterTotal(IT_SUM_OF_QUERY_FAILURES) - byTypeBefore, equalTo(1L));
    }

    /**
     * A query refused because its dataset's data source is closed fails in dataset resolution, before analysis could flag it as an
     * external-source query. It must still be metered, under its own {@code closed} category, not under {@code other}.
     */
    public void testQueryRefusedForAClosedDataSourceIsCountedAsClosed() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("e.csv"), "emp_no:integer\n1\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_closed", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_closed",
                    "ds_closed",
                    dir.resolve("e.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        assertAcked(
            client().execute(
                CloseDataSourceAction.INSTANCE,
                new CloseDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_closed" })
            )
        );
        int closed = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf("closed");
        long closedBefore = clusterTotal(a -> a.queryFailures(closed));
        long failuresBefore = clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE));
        resetAllMeters();

        Exception e = expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM emp_closed | LIMIT 1"), TIMEOUT)) {
                // the dataset is refused before anything is read
            }
        });
        collectAllMeters();

        assertThat(e.getMessage(), containsString("dataset [emp_closed] is closed"));
        List<Measurement> failed = counters(ExternalSourceMetrics.QUERIES_TOTAL).stream()
            .filter(m -> ExternalSourceMetrics.OUTCOME_FAILURE.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .toList();
        assertThat(failed, hasSize(1));
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("closed"));
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        assertThat(clusterTotal(a -> a.queryFailures(closed)) - closedBefore, equalTo(1L));
        assertThat(clusterTotal(a -> a.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE)) - failuresBefore, equalTo(1L));

        assertAcked(
            client().execute(
                OpenDataSourceAction.INSTANCE,
                new OpenDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_closed" })
            )
        );
    }

    /**
     * The same for a dataset written in the query: its data source is refused while the source function is bound,
     * before the dataset rewrite runs, and the refusal is still counted under {@code closed}.
     */
    public void testInlineReadRefusedForAClosedDataSourceIsCountedAsClosed() throws Exception {
        assumeTrue("requires the DATASET source function", EsqlCapabilities.Cap.DATASET_SOURCE_FUNCTION.isEnabled());
        Path dir = createTempDir();
        Files.writeString(dir.resolve("e.csv"), "emp_no:integer\n1\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_closed_inline", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                CloseDataSourceAction.INSTANCE,
                new CloseDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_closed_inline" })
            )
        );
        int closed = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf("closed");
        long closedBefore = clusterTotal(a -> a.queryFailures(closed));
        resetAllMeters();

        String query = "FROM DATASET(\"ds_closed_inline\", \"" + dir.resolve("e.csv").toUri() + "\") | LIMIT 1";
        Exception e = expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest(query), TIMEOUT)) {
                // the data source is refused before anything is read
            }
        });
        collectAllMeters();

        assertThat(e.getMessage(), containsString("data source [ds_closed_inline] is closed"));
        List<Measurement> failed = counters(ExternalSourceMetrics.QUERIES_TOTAL).stream()
            .filter(m -> ExternalSourceMetrics.OUTCOME_FAILURE.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .toList();
        assertThat(failed, hasSize(1));
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("closed"));
        assertThat(clusterTotal(a -> a.queryFailures(closed)) - closedBefore, equalTo(1L));

        assertAcked(
            client().execute(
                OpenDataSourceAction.INSTANCE,
                new OpenDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_closed_inline" })
            )
        );
    }

    /**
     * The same as for a closed data source, for a dataset closed on its own: the data source stays open, only the dataset is
     * refused, and the refusal is still counted under {@code closed}.
     */
    public void testQueryRefusedForAClosedDatasetIsCountedAsClosed() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("e.csv"), "emp_no:integer\n1\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_closed", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_closed",
                    "ds_closed",
                    dir.resolve("e.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        assertAcked(
            client().execute(CloseDatasetAction.INSTANCE, new CloseDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "emp_closed" }))
        );
        int closed = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf("closed");
        long closedBefore = clusterTotal(a -> a.queryFailures(closed));
        resetAllMeters();

        Exception e = expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM emp_closed | LIMIT 1"), TIMEOUT)) {
                // the dataset is refused before anything is read
            }
        });
        collectAllMeters();

        assertThat(e.getMessage(), containsString("dataset [emp_closed] is closed"));
        List<Measurement> failed = counters(ExternalSourceMetrics.QUERIES_TOTAL).stream()
            .filter(m -> ExternalSourceMetrics.OUTCOME_FAILURE.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .toList();
        assertThat(failed, hasSize(1));
        assertThat(failed.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("closed"));
        assertThat(clusterTotal(a -> a.queryFailures(closed)) - closedBefore, equalTo(1L));

        assertAcked(
            client().execute(OpenDatasetAction.INSTANCE, new OpenDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "emp_closed" }))
        );
    }

    /**
     * A query is labelled with the storage type and format of the external sources it read: a CSV dataset gives {@code local} and
     * {@code csv}, and a query over a CSV and an NDJSON dataset gives {@code mixed} on the format. The labels are on the
     * by-source instruments ({@code queries.by_source.total} and {@code query.by_source.duration.histogram}), and the same
     * labels reach the phone-home {@code queries.by_type} and {@code queries.by_format} counters.
     */
    public void testQueryStorageTypeAndFormatLabels() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("a.csv"), "emp_no:integer\n1\n2\n3\n");
        Files.writeString(dir.resolve("b.ndjson"), "{\"emp_no\":4}\n{\"emp_no\":5}\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_fmt", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_fmt_csv",
                    "ds_fmt",
                    dir.resolve("a.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_fmt_nd",
                    "ds_fmt",
                    dir.resolve("b.ndjson").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "ndjson"))
                )
            )
        );

        int csv = DataSourceUsageAccumulator.FORMAT_NAMES.indexOf("csv");
        int mixedFormat = DataSourceUsageAccumulator.FORMAT_COUNT;
        int local = Type.LOCAL.ordinal();
        long csvBefore = clusterTotal(a -> a.queriesByFormat(csv, DataSourceUsageAccumulator.OUTCOME_SUCCESS));
        long mixedBefore = clusterTotal(a -> a.queriesByFormat(mixedFormat, DataSourceUsageAccumulator.OUTCOME_SUCCESS));
        long localBefore = clusterTotal(a -> a.queriesByStorageType(local, DataSourceUsageAccumulator.OUTCOME_SUCCESS));

        resetAllMeters();

        try (var response = run(syncEsqlQueryRequest("FROM emp_fmt_csv | LIMIT 10"), TIMEOUT)) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        try (var response = run(syncEsqlQueryRequest("FROM emp_fmt_csv, emp_fmt_nd | LIMIT 100"), TIMEOUT)) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }

        collectAllMeters();

        List<Measurement> totals = counters(ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL);
        List<Measurement> csvQueries = totals.stream()
            .filter(m -> "csv".equals(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE)))
            .toList();
        assertThat("one query read only the csv dataset", csvQueries, hasSize(1));
        assertThat(csvQueries.get(0).attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
        List<Measurement> mixedQueries = totals.stream()
            .filter(m -> ExternalSourceMetrics.MIXED.equals(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE)))
            .toList();
        assertThat("one query read a csv and an ndjson dataset, so its format is mixed", mixedQueries, hasSize(1));
        assertThat(mixedQueries.get(0).attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
        List<Measurement> mixedDurations = histograms(ExternalSourceMetrics.QUERY_BY_SOURCE_DURATION).stream()
            .filter(m -> ExternalSourceMetrics.MIXED.equals(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE)))
            .toList();
        assertThat(mixedDurations, hasSize(1));

        assertThat(clusterTotal(a -> a.queriesByFormat(csv, DataSourceUsageAccumulator.OUTCOME_SUCCESS)) - csvBefore, equalTo(1L));
        assertThat(
            clusterTotal(a -> a.queriesByFormat(mixedFormat, DataSourceUsageAccumulator.OUTCOME_SUCCESS)) - mixedBefore,
            equalTo(1L)
        );
        assertThat(clusterTotal(a -> a.queriesByStorageType(local, DataSourceUsageAccumulator.OUTCOME_SUCCESS)) - localBefore, equalTo(2L));
    }

    /**
     * Queries are attributed to a client from the {@code X-elastic-product-origin} header: a Kibana origin is {@code kibana},
     * a request without the header is {@code none}, and any other origin is {@code other}. The label is on both the APM
     * query instruments (for success and failure alike) and the phone-home {@code queries.by_client} counters.
     */
    public void testQueryClientFollowsProductOriginHeader() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("ok.csv"), "emp_no:integer\n1\n2\n3\n");
        // The second row is not an integer, so a SUM over this dataset fails at execution.
        Files.writeString(dir.resolve("bad.csv"), "emp_no:integer\n1\nnot_a_number\n3\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_client", "test", null, new HashMap<>())
            )
        );
        for (String name : List.of("ok", "bad")) {
            assertAcked(
                client().execute(
                    PutDatasetAction.INSTANCE,
                    new PutDatasetAction.Request(
                        TIMEOUT,
                        TIMEOUT,
                        "emp_client_" + name,
                        "ds_client",
                        dir.resolve(name + ".csv").toUri().toString(),
                        null,
                        new HashMap<>(Map.of("format", "csv"))
                    )
                )
            );
        }

        int kibana = DataSourceUsageAccumulator.CLIENT_NAMES.indexOf(DataSourceUsageAccumulator.CLIENT_KIBANA);
        int none = DataSourceUsageAccumulator.CLIENT_NAMES.indexOf(DataSourceUsageAccumulator.CLIENT_NONE);
        int other = DataSourceUsageAccumulator.CLIENT_NAMES.indexOf(DataSourceUsageAccumulator.CLIENT_OTHER);
        long kibanaBefore = clusterTotal(a -> a.queriesByClient(kibana));
        long noneBefore = clusterTotal(a -> a.queriesByClient(none));
        long otherBefore = clusterTotal(a -> a.queriesByClient(other));

        resetAllMeters();

        // Each request runs on its own stashed thread context, so the origin header of one does not leak into the next.
        ThreadContext threadContext = client().threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "kibana");
            try (var response = run(syncEsqlQueryRequest("FROM emp_client_ok | LIMIT 10"), TIMEOUT)) {
                assertThat(getValuesList(response).size(), equalTo(3));
            }
            expectThrows(Exception.class, () -> {
                try (var ignoredResponse = run(syncEsqlQueryRequest("FROM emp_client_bad | STATS s = SUM(emp_no)"), TIMEOUT)) {
                    // the scan must fail on the malformed row
                }
            });
        }
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            try (var ignoredResponse = run(syncEsqlQueryRequest("FROM emp_client_ok | LIMIT 10"), TIMEOUT)) {}
        }
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "curl/8.4.0");
            try (var ignoredResponse = run(syncEsqlQueryRequest("FROM emp_client_ok | LIMIT 10"), TIMEOUT)) {}
        }

        collectAllMeters();

        // APM: the query total and the duration histogram carry the same client label; the kibana series holds one success and
        // one failure, and the other two queries are split between none and other.
        List<Measurement> totals = counters(ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(forClient(totals, ExternalSourceMetrics.CLIENT_KIBANA), hasSize(2));
        List<Measurement> kibanaFailures = forOutcome(
            forClient(totals, ExternalSourceMetrics.CLIENT_KIBANA),
            ExternalSourceMetrics.OUTCOME_FAILURE
        );
        assertThat("the kibana failure is labelled with the same client as the kibana success", kibanaFailures, hasSize(1));
        // The expectThrows above accepts any exception, so also require that this is the failure the query produced: a failed
        // external-source query always carries its category and HTTP status.
        assertThat(kibanaFailures.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), notNullValue());
        assertThat(kibanaFailures.get(0).attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), notNullValue());
        assertThat(forOutcome(forClient(totals, ExternalSourceMetrics.CLIENT_NONE), ExternalSourceMetrics.OUTCOME_SUCCESS), hasSize(1));
        assertThat(forOutcome(forClient(totals, ExternalSourceMetrics.CLIENT_OTHER), ExternalSourceMetrics.OUTCOME_SUCCESS), hasSize(1));
        List<Measurement> durations = histograms(ExternalSourceMetrics.QUERY_DURATION);
        assertThat(forClient(durations, ExternalSourceMetrics.CLIENT_KIBANA), hasSize(2));
        assertThat(forClient(durations, ExternalSourceMetrics.CLIENT_NONE), hasSize(1));
        assertThat(forClient(durations, ExternalSourceMetrics.CLIENT_OTHER), hasSize(1));

        // Phone-home: the same split, counted per client over both outcomes.
        assertThat(clusterTotal(a -> a.queriesByClient(kibana)) - kibanaBefore, equalTo(2L));
        assertThat(clusterTotal(a -> a.queriesByClient(none)) - noneBefore, equalTo(1L));
        assertThat(clusterTotal(a -> a.queriesByClient(other)) - otherBefore, equalTo(1L));
    }

    /**
     * A failure that carries a typed condition keeps its category: a CSV whose header repeats a column name is rejected as
     * malformed data while the schema is resolved, so it is a discovery failure of type {@code format} (400), on both the
     * APM counter and the phone-home counters.
     */
    public void testMalformedHeaderIsADiscoveryFailureOfTypeFormat() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("dup.csv"), "emp_no:integer,emp_no:integer\n1,2\n");
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_dup_header", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_dup_header",
                    "ds_dup_header",
                    dir.resolve("dup.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        int formatIndex = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf("format");
        long formatBefore = clusterTotal(a -> a.discoveryFailures(formatIndex));
        resetAllMeters();

        expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM emp_dup_header | LIMIT 10"), TIMEOUT)) {
                // the duplicate header must be rejected before any rows are produced
            }
        });
        collectAllMeters();

        List<Measurement> discoveryFailures = counters(ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL);
        assertThat(discoveryFailures, hasSize(1));
        assertThat(discoveryFailures.get(0).attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("format"));
        assertThat(discoveryFailures.get(0).attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        assertThat(clusterTotal(a -> a.discoveryFailures(formatIndex)) - formatBefore, equalTo(1L));
    }

    private static final ToLongFunction<DataSourceUsageAccumulator> IT_SUM_OF_QUERY_FAILURES = a -> {
        long sum = 0;
        for (int i = 0; i < DataSourceUsageAccumulator.ERROR_TYPE_COUNT; i++) {
            sum += a.queryFailures(i);
        }
        return sum;
    };

    /**
     * A {@code local} dataset whose format is inferred from a compound {@code .csv.gz} extension (no
     * explicit {@code format}) must be accepted by production CRUD and readable on the query path.
     * PUT includes a CSV-only key ({@code header_row}) so registration fails unless
     * {@code FileDataSourceValidator} delegates extension inference to the live registry.
     *
     * <p>This test asserts CRUD acceptance, a successful scan, {@code PARSE_ROWS_TOTAL} on
     * {@code {type=local, format=csv}}, and that the coordinator registry resolves the same object
     * as {@code csv}.
     */
    public void testInferredCompoundExtensionDatasetIsQueryable() throws Exception {
        Path gz = createTempDir().resolve("data.csv.gz");
        byte[] csv = "emp_no:integer,first_name:keyword\n1,ann\n".getBytes(StandardCharsets.UTF_8);
        try (GZIPOutputStream out = new GZIPOutputStream(Files.newOutputStream(gz))) {
            out.write(csv);
        }
        String resource = gz.toUri().toString();

        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds", "local", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(TIMEOUT, TIMEOUT, "emp_gz", "ds", resource, null, new HashMap<>(Map.of("header_row", true)))
            )
        );

        resetAllMeters();
        int returnedRows;
        try (var response = run(syncEsqlQueryRequest("FROM emp_gz"), TIMEOUT)) {
            returnedRows = getValuesList(response).size();
        }
        assertThat("the scan must return the gzipped fixture row", returnedRows, equalTo(1));

        collectAllMeters();
        assertThat(
            "parse.rows.total must fire with {type=local, format=csv}",
            counterTotalForTypeAndFormat(ExternalSourceMetrics.PARSE_ROWS_TOTAL, "local", "csv"),
            equalTo(1L)
        );

        FormatReaderRegistry registry = null;
        for (String node : internalCluster().getNodeNames()) {
            PlanExecutor planExecutor = internalCluster().getInstance(PlanExecutor.class, node);
            if (planExecutor.dataSourceModule() != null) {
                registry = planExecutor.dataSourceModule().formatReaderRegistry();
                break;
            }
        }
        assertNotNull("no node has a DataSourceModule format reader registry", registry);
        assertThat(
            "query-path registry must infer csv from the compound extension",
            FormatNameResolver.resolveFormatName(null, resource, registry),
            equalTo("csv")
        );
    }

    /**
     * Dedicated CRUD telemetry: created for both kinds, updated after a changed-description PUT,
     * nothing after an identical dataset PUT, deleted after an in-body delete, and exactly one
     * rejected for an unknown-type PUT. Uses deltas because the accumulator is never reset.
     */
    public void testConfigChangesRecordCreatedUpdatedDeletedRejected() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("part.csv"), "emp_no:integer\n1\n");
        String resource = dir.resolve("part.csv").toUri().toString();

        long dsCreatedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_CREATED)
        );
        long dsUpdatedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_UPDATED)
        );
        long dsDeletedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_DELETED)
        );
        long dsRejectedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED)
        );
        long setCreatedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_CREATED)
        );
        long setUpdatedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_UPDATED)
        );
        long setDeletedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_DELETED)
        );
        long setRejectedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED)
        );
        int unknownTypeReason = DataSourceUsageAccumulator.REJECT_REASON_NAMES.indexOf("unknown_type");
        long dsUnknownTypeBefore = clusterTotal(a -> a.configRejected(DataSourceUsageAccumulator.KIND_DATASOURCE, unknownTypeReason));
        long dsUnknownTypeChangesBefore = clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, Type.UNKNOWN));

        resetAllMeters();

        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_crud", "test", "first", new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_crud",
                    "ds_crud",
                    resource,
                    "first",
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_crud", "test", "second", new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_crud",
                    "ds_crud",
                    resource,
                    "second",
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        // Identical dataset PUT is a documented no-op and must not record a change.
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_crud",
                    "ds_crud",
                    resource,
                    "second",
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );
        assertAcked(
            client().execute(DeleteDatasetAction.INSTANCE, new DeleteDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "emp_crud" }))
        );
        assertAcked(
            client().execute(
                DeleteDataSourceAction.INSTANCE,
                new DeleteDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_crud" })
            )
        );
        expectThrows(
            Exception.class,
            () -> client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_crud", "no_such_type", null, new HashMap<>())
            ).actionGet(TIMEOUT)
        );

        collectAllMeters();

        assertThat(
            "datasource created",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_CREATED))
                - dsCreatedBefore,
            equalTo(1L)
        );
        assertThat(
            "datasource updated",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_UPDATED))
                - dsUpdatedBefore,
            equalTo(1L)
        );
        assertThat(
            "datasource deleted",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_DELETED))
                - dsDeletedBefore,
            equalTo(1L)
        );
        assertThat(
            "exactly one rejected unknown-type PUT",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED))
                - dsRejectedBefore,
            equalTo(1L)
        );
        assertThat(
            "dataset created",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_CREATED))
                - setCreatedBefore,
            equalTo(1L)
        );
        assertThat(
            "dataset updated",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_UPDATED))
                - setUpdatedBefore,
            equalTo(1L)
        );
        assertThat(
            "dataset deleted",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_DELETED))
                - setDeletedBefore,
            equalTo(1L)
        );
        assertThat(
            "dataset rejected must not fire",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED))
                - setRejectedBefore,
            equalTo(0L)
        );

        assertThat("APM datasource created", apmConfigChanges("datasource", "created"), equalTo(1L));
        assertThat("APM datasource updated", apmConfigChanges("datasource", "updated"), equalTo(1L));
        assertThat("APM datasource deleted", apmConfigChanges("datasource", "deleted"), equalTo(1L));
        assertThat("APM dataset created", apmConfigChanges("dataset", "created"), equalTo(1L));
        assertThat("APM dataset updated", apmConfigChanges("dataset", "updated"), equalTo(1L));
        assertThat("APM dataset deleted", apmConfigChanges("dataset", "deleted"), equalTo(1L));
        assertThat("APM rejected observations", apmConfigChanges(null, "rejected"), equalTo(1L));
        assertThat(
            "unknown type clamps to unknown",
            counters(ExternalSourceMetrics.CONFIG_CHANGES_TOTAL).stream()
                .anyMatch(
                    m -> "rejected".equals(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE))
                        && "unknown".equals(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE))
                        && "unknown_type".equals(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE))
                        && "400".equals(m.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE))
                ),
            equalTo(true)
        );
        assertThat(
            "phone-home: the rejection is counted by reason",
            clusterTotal(a -> a.configRejected(DataSourceUsageAccumulator.KIND_DATASOURCE, unknownTypeReason)) - dsUnknownTypeBefore,
            equalTo(1L)
        );
        assertThat(
            // The "test" data source type of this IT is not in the telemetry vocabulary, so every change of it (created,
            // updated, deleted) and the rejected unknown-type PUT land on the clamped type.
            "phone-home: the changes are counted on the clamped type",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, Type.UNKNOWN)) - dsUnknownTypeChangesBefore,
            equalTo(4L)
        );
    }

    /**
     * Unknown-type PUT is refused in {@code putDataSource} before the task is submitted. Max-count
     * is thrown from the CAS task body and is the path that reaches {@code recordingListener.onFailure}.
     */
    public void testConfigChangesRecordMaxCountFromTaskBody() throws Exception {
        long rejectedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED)
        );
        resetAllMeters();
        assertAcked(
            clusterAdmin().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(Settings.builder().put(DataSourceService.MAX_DATA_SOURCES_COUNT_SETTING.getKey(), 0).build())
        );
        try {
            expectThrows(
                Exception.class,
                () -> client().execute(
                    PutDataSourceAction.INSTANCE,
                    new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_max", "test", null, new HashMap<>())
                ).actionGet(TIMEOUT)
            );
            collectAllMeters();
            assertThat(
                "phone-home max-count rejection",
                clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED))
                    - rejectedBefore,
                equalTo(1L)
            );
            assertThat(
                "APM max_count from task body",
                counters(ExternalSourceMetrics.CONFIG_CHANGES_TOTAL).stream()
                    .anyMatch(
                        m -> "rejected".equals(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE))
                            && "max_count".equals(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE))
                    ),
                equalTo(true)
            );
        } finally {
            assertAcked(
                clusterAdmin().prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .setPersistentSettings(Settings.builder().putNull(DataSourceService.MAX_DATA_SOURCES_COUNT_SETTING.getKey()).build())
            );
        }
    }

    /**
     * {@link org.elasticsearch.xpack.esql.datasources.DeclaredSchemaValidator} throws leftover
     * {@link IllegalArgumentException}, not {@link org.elasticsearch.common.ValidationException}.
     * After the dedicated IAE subtypes, that path must still be {@code validation}.
     */
    public void testConfigChangesRecordLeftoverIaeAsValidation() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("part.csv"), "emp_no:integer\n1\n");
        String resource = dir.resolve("part.csv").toUri().toString();
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_iae", "test", null, new HashMap<>())
            )
        );

        long rejectedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED)
        );
        resetAllMeters();
        Map<String, DatasetFieldMapping> properties = Map.of("loc", new DatasetFieldMapping("geo_point", null));
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, properties));
        expectThrows(
            Exception.class,
            () -> client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_iae",
                    "ds_iae",
                    resource,
                    null,
                    new HashMap<>(Map.of("format", "csv")),
                    mapping
                )
            ).actionGet(TIMEOUT)
        );
        collectAllMeters();
        assertThat(
            "phone-home leftover IAE is validation",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED))
                - rejectedBefore,
            equalTo(1L)
        );
        assertThat(
            "APM leftover IAE is validation",
            counters(ExternalSourceMetrics.CONFIG_CHANGES_TOTAL).stream()
                .anyMatch(
                    m -> "rejected".equals(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE))
                        && "dataset".equals(m.attributes().get(ExternalSourceMetrics.KIND_ATTRIBUTE))
                        && "validation".equals(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE))
                ),
            equalTo(true)
        );
    }

    /** Delete-with-dependents is the CAS path that used to swamp datasource {@code rejected} as {@code other}. */
    public void testConfigChangesRecordHasDependentsOnDelete() throws Exception {
        Path dir = createTempDir();
        Files.writeString(dir.resolve("part.csv"), "emp_no:integer\n1\n");
        String resource = dir.resolve("part.csv").toUri().toString();
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_dep", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(TIMEOUT, TIMEOUT, "emp_dep", "ds_dep", resource, null, new HashMap<>(Map.of("format", "csv")))
            )
        );

        long rejectedBefore = clusterTotal(
            a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED)
        );
        resetAllMeters();
        expectThrows(
            Exception.class,
            () -> client().execute(
                DeleteDataSourceAction.INSTANCE,
                new DeleteDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { "ds_dep" })
            ).actionGet(TIMEOUT)
        );
        collectAllMeters();
        assertThat(
            "phone-home has-dependents rejection",
            clusterTotal(a -> a.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED))
                - rejectedBefore,
            equalTo(1L)
        );
        assertThat(
            "APM has_dependents",
            counters(ExternalSourceMetrics.CONFIG_CHANGES_TOTAL).stream()
                .anyMatch(
                    m -> "rejected".equals(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE))
                        && "has_dependents".equals(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE))
                ),
            equalTo(true)
        );
    }

    /**
     * Verifies that per-component CPU counters fire for a successful external-source query even when
     * no {@link org.elasticsearch.xpack.core.esql.QueryMetricsListener} is installed (the NOOP case,
     * i.e. a non-Serverless deployment). This is the primary goal of the cpu_telemetry feature: APM
     * and phone-home counters must populate regardless of the billing listener.
     *
     * <p>Both the APM counter ({@link ExternalSourceMetrics#QUERY_CPU_TOTAL} broken down by
     * {@link ExternalSourceMetrics#CPU_COMPONENT_ATTRIBUTE}) and the phone-home accumulator
     * ({@link DataSourceUsageAccumulator#queryCpuNanos}) must increase after a scan.
     */
    public void testQueryCpuMetricsFireWithoutListener() throws Exception {
        assumeFalse("Windows has unreliable timer resolution; CPU counters may be zero", Constants.WINDOWS);
        Path dir = createTempDir();
        // 1000 rows: ensures measurable CPU time even on coarse-timer CI environments.
        StringBuilder csv = new StringBuilder("emp_no:integer,first_name:keyword\n");
        for (int i = 0; i < 1000; i++) {
            csv.append(i).append(",name_").append(i).append('\n');
        }
        Files.writeString(dir.resolve("cpu_test.csv"), csv.toString());

        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, "ds_cpu", "test", null, new HashMap<>())
            )
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "emp_cpu",
                    "ds_cpu",
                    dir.resolve("cpu_test.csv").toUri().toString(),
                    null,
                    new HashMap<>(Map.of("format", "csv"))
                )
            )
        );

        // snapshot before so delta assertions are order-independent (SUITE-scoped cluster)
        long execBefore = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION));
        long readBefore = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_READ));
        long planBefore = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_PLANNING));
        long splitBefore = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_SPLIT_DISCOVERY));

        resetAllMeters();

        try (var ignored = run(syncEsqlQueryRequest("FROM emp_cpu | LIMIT 2000"), TIMEOUT)) {}

        collectAllMeters();

        // A short driver can use less CPU than the thread clock can resolve.
        assertThat(
            "cpu.total{component=execution} >= 0",
            cpuComponentTotal(ExternalSourceMetrics.CPU_COMPONENT_EXECUTION),
            greaterThanOrEqualTo(0L)
        );
        assertThat("cpu.total{component=read} > 0", cpuComponentTotal(ExternalSourceMetrics.CPU_COMPONENT_READ), greaterThan(0L));
        assertThat("cpu.total{component=planning} > 0", cpuComponentTotal(ExternalSourceMetrics.CPU_COMPONENT_PLANNING), greaterThan(0L));
        assertThat(
            "cpu.total{component=split_discovery} > 0",
            cpuComponentTotal(ExternalSourceMetrics.CPU_COMPONENT_SPLIT_DISCOVERY),
            greaterThan(0L)
        );

        long execDelta = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION)) - execBefore;
        long readDelta = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_READ)) - readBefore;
        long planDelta = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_PLANNING)) - planBefore;
        long splitDelta = clusterTotal(a -> a.queryCpuNanos(DataSourceUsageAccumulator.CPU_SPLIT_DISCOVERY)) - splitBefore;

        assertThat("phone-home: cpu_nanos.execution >= 0", execDelta, greaterThanOrEqualTo(0L));
        assertThat("phone-home: cpu_nanos.read > 0", readDelta, greaterThan(0L));
        assertThat("phone-home: cpu_nanos.planning > 0", planDelta, greaterThan(0L));
        assertThat("phone-home: cpu_nanos.split_discovery > 0", splitDelta, greaterThan(0L));

        // APM and phone-home must agree: both sinks receive the same planning value from
        // ExternalSourceMetrics.recordQueryCpu, so their totals should match exactly.
        assertThat(
            "APM planning equals phone-home planning",
            cpuComponentTotal(ExternalSourceMetrics.CPU_COMPONENT_PLANNING),
            equalTo(planDelta)
        );
    }

    // ---- cross-node measurement helpers ----

    private List<TestTelemetryPlugin> telemetryPlugins(String node) {
        return internalCluster().getInstance(PluginsService.class, node).filterPlugins(TestTelemetryPlugin.class).toList();
    }

    private void resetAllMeters() {
        for (String node : internalCluster().getNodeNames()) {
            for (TestTelemetryPlugin plugin : telemetryPlugins(node)) {
                plugin.resetMeter();
            }
        }
    }

    private void collectAllMeters() {
        for (String node : internalCluster().getNodeNames()) {
            for (TestTelemetryPlugin plugin : telemetryPlugins(node)) {
                plugin.collect();
            }
        }
    }

    private long apmConfigChanges(String kind, String op) {
        return counters(ExternalSourceMetrics.CONFIG_CHANGES_TOTAL).stream()
            .filter(m -> kind == null || kind.equals(m.attributes().get(ExternalSourceMetrics.KIND_ATTRIBUTE)))
            .filter(m -> op.equals(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private List<Measurement> counters(String name) {
        List<Measurement> all = new ArrayList<>();
        for (String node : internalCluster().getNodeNames()) {
            for (TestTelemetryPlugin plugin : telemetryPlugins(node)) {
                all.addAll(plugin.getLongCounterMeasurement(name));
            }
        }
        return all;
    }

    private List<Measurement> histograms(String name) {
        List<Measurement> all = new ArrayList<>();
        for (String node : internalCluster().getNodeNames()) {
            for (TestTelemetryPlugin plugin : telemetryPlugins(node)) {
                all.addAll(plugin.getLongHistogramMeasurement(name));
            }
        }
        return all;
    }

    private long counterTotal(String name) {
        return counters(name).stream().mapToLong(Measurement::getLong).sum();
    }

    private long counterTotalForType(String name, String type) {
        return counters(name).stream()
            .filter(m -> type.equals(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private long counterTotalForTypeAndFormat(String name, String type, String format) {
        return counters(name).stream()
            .filter(
                m -> type.equals(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE))
                    && format.equals(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE))
            )
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private long counterTotalForOutcome(String name, String outcome) {
        return counters(name).stream()
            .filter(m -> outcome.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private long cpuComponentTotal(String component) {
        return counters(ExternalSourceMetrics.QUERY_CPU_TOTAL).stream()
            .filter(m -> component.equals(m.attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private static List<Measurement> forType(List<Measurement> measurements, String type) {
        return measurements.stream().filter(m -> type.equals(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE))).toList();
    }

    private static List<Measurement> forTypeAndFormat(List<Measurement> measurements, String type, String format) {
        return measurements.stream()
            .filter(
                m -> type.equals(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE))
                    && format.equals(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE))
            )
            .toList();
    }

    private static List<Measurement> forOutcome(List<Measurement> measurements, String outcome) {
        return measurements.stream().filter(m -> outcome.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE))).toList();
    }

    private static List<Measurement> forClient(List<Measurement> measurements, String client) {
        return measurements.stream().filter(m -> client.equals(m.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE))).toList();
    }

    private static Measurement singleForType(List<Measurement> measurements, String type) {
        List<Measurement> found = forType(measurements, type);
        assertThat("expected exactly one measurement for type [" + type + "]", found, hasSize(1));
        return found.get(0);
    }

    /**
     * Sums a single accumulator field across all cluster nodes that have a live
     * {@link DataSourceUsageAccumulator}. Using a per-field lambda keeps the SPI surface
     * clean — the accumulator has no cross-node merge method.
     */
    private long clusterTotal(ToLongFunction<DataSourceUsageAccumulator> fn) {
        long total = 0;
        boolean found = false;
        for (String node : internalCluster().getNodeNames()) {
            PlanExecutor planExecutor = internalCluster().getInstance(PlanExecutor.class, node);
            if (planExecutor.dataSourceModule() == null) {
                continue;
            }
            DataSourceUsageAccumulator acc = planExecutor.dataSourceModule().externalSourceMetrics().usageAccumulator();
            if (acc == null) {
                continue;
            }
            found = true;
            total += fn.applyAsLong(acc);
        }
        assertTrue("No node has a DataSourceModule with a non-null usageAccumulator", found);
        return total;
    }

    /**
     * Done-when pin: no instrument still carries the retired {@code es_datasource_scheme} attribute.
     */
    private void assertNoSchemeAttribute() {
        for (String name : List.of(
            ExternalSourceMetrics.DISCOVERY_FILES_SCANNED,
            ExternalSourceMetrics.DISCOVERY_BYTES_LISTED,
            ExternalSourceMetrics.DISCOVERY_DURATION,
            ExternalSourceMetrics.PARSE_ROWS_TOTAL,
            ExternalSourceMetrics.PARSE_DURATION,
            ExternalSourceMetrics.PARSE_SPLITS_SCANNED,
            ExternalSourceMetrics.QUERY_TIME_TO_FIRST_ROW,
            ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL,
            ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL,
            ExternalSourceMetrics.STORAGE_REQUESTS_DURATION,
            ExternalSourceMetrics.STORAGE_RETRIES_TOTAL,
            ExternalSourceMetrics.STORAGE_ERRORS_TOTAL,
            ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL,
            ExternalSourceMetrics.STORAGE_READ_STALL_DURATION,
            ExternalSourceMetrics.QUERIES_TOTAL,
            ExternalSourceMetrics.QUERY_DURATION,
            ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL,
            ExternalSourceMetrics.QUERY_BY_SOURCE_DURATION
        )) {
            for (Measurement m : counters(name)) {
                assertThat(
                    "instrument [" + name + "] must not carry es_datasource_scheme",
                    m.attributes().containsKey("es_datasource_scheme"),
                    equalTo(false)
                );
            }
            for (Measurement m : histograms(name)) {
                assertThat(
                    "instrument [" + name + "] must not carry es_datasource_scheme",
                    m.attributes().containsKey("es_datasource_scheme"),
                    equalTo(false)
                );
            }
        }
    }
}
