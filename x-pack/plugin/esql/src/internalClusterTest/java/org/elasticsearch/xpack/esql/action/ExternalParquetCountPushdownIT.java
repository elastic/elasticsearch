/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.RemovedParquetDatasetSettings;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Integration test verifying COUNT(*) pushdown for local Parquet files.
 * When pushdown fires, the data driver uses a LocalSourceExec (no Async operators)
 * instead of scanning all row groups through AsyncExternalSourceOperatorFactory.
 */
public class ExternalParquetCountPushdownIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testCountStarPushdown() throws Exception {
        int totalRows = 300;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset("count_pushdown", StoragePath.fileUri(parquetFile), Map.of());
            String query = "FROM " + dataset + " | STATS c = COUNT(*)";

            var request = syncEsqlQueryRequest(query);
            request.profile(true);

            try (var response = run(request)) {
                List<? extends ColumnInfo> columns = response.columns();
                assertThat(columns.size(), equalTo(1));
                assertThat(columns.get(0).name(), equalTo("c"));

                List<List<Object>> rows = getValuesList(response);
                assertThat(rows.size(), equalTo(1));
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));

                assertNoPushdownBypass(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testCountStarPushdownSingleRowGroup() throws Exception {
        int totalRows = 50;
        Path parquetFile = writeParquetFile(totalRows, totalRows + 1);
        try {
            String dataset = registerDataset("count_pushdown", StoragePath.fileUri(parquetFile), Map.of());
            String query = "FROM " + dataset + " | STATS c = COUNT(*)";

            var request = syncEsqlQueryRequest(query);
            request.profile(true);

            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));

                assertNoPushdownBypass(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testCountStarPushdownManyRowGroups() throws Exception {
        int totalRows = 1000;
        // rowGroupSize=50 bytes forces ~20 row groups for 1000 rows
        Path parquetFile = writeParquetFile(totalRows, 50);
        try {
            String dataset = registerDataset("count_pushdown", StoragePath.fileUri(parquetFile), Map.of());
            String query = "FROM " + dataset + " | STATS c = COUNT(*)";

            var request = syncEsqlQueryRequest(query);
            request.profile(true);

            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                long count = ((Number) rows.get(0).get(0)).longValue();
                assertThat(count, equalTo((long) totalRows));

                assertNoPushdownBypass(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testCountStarPushdownCoordinatorOnly() throws Exception {
        int totalRows = 500;
        Path parquetFile = writeParquetFile(totalRows, 80);
        try {
            String dataset = registerDataset("count_pushdown", StoragePath.fileUri(parquetFile), Map.of());
            String query = "FROM " + dataset + " | STATS c = COUNT(*)";

            var request = syncEsqlQueryRequest(query);
            request.profile(true);
            // Force the coordinator-only distribution strategy via the dedicated query pragma
            // (distribution is a query pragma, independent of the dataset's settings).
            request.pragmas(
                new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only").build())
            );
            request.acceptedPragmaRisks(true);

            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                long count = ((Number) rows.get(0).get(0)).longValue();
                assertThat(count, equalTo((long) totalRows));

                assertNoPushdownBypass(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * Stored {@code optimized_reader} / {@code late_materialization} keys must not fail
     * {@code FROM}: {@code DatasetRewriter} strips them before {@code ConfigKeyValidator}.
     * TestValidator stores raw settings, so this is the tolerated-legacy window after an upgrade.
     * A pushable {@code WHERE} pins that filtering is not suppressed: {@code COUNT(*)} alone
     * can be answered from footer stats even if row-level late-mat were off.
     */
    public void testStoredRemovedParquetDatasetSettingsAreToleratedOnFrom() throws Exception {
        int totalRows = 50;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset(
                "legacy_kill_switches",
                StoragePath.fileUri(parquetFile),
                Map.of(RemovedParquetDatasetSettings.OPTIMIZED_READER, false, RemovedParquetDatasetSettings.LATE_MATERIALIZATION, false)
            );
            String query = "FROM " + dataset + " | WHERE id < 10 | STATS c = COUNT(*)";
            var request = syncEsqlQueryRequest(query);

            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(10L));
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * End-to-end pin for the unknown-key rejection path. A query with a typo'd configuration key
     * must surface as an exception naming the typo and the recognised options,
     * proving the {@code ExternalSourceFactory.validateConfig} SPI hook fires before any read.
     */
    public void testUnknownConfigKeyIsRejectedAtPlanningTime() throws Exception {
        Path parquetFile = writeParquetFile(10, 100);
        try {
            // The typo'd key lives in the dataset's settings (the FROM-path equivalent of the EXTERNAL
            // WITH-clause); DatasetRewriter forwards it into the source config, where validateConfig
            // rejects it at planning time — before any read — exactly as the WITH-clause did.
            String dataset = registerDataset("count_pushdown", StoragePath.fileUri(parquetFile), Map.of("obviously_not_a_real_key", "x"));
            String query = "FROM " + dataset + " | STATS c = COUNT(*)";
            var request = syncEsqlQueryRequest(query);

            Exception e = expectThrows(Exception.class, () -> { run(request).close(); });
            // The validator's IAE is wrapped as ExternalClientException by mapResolveFailure; the key name
            // is preserved in the message. Walk the full chain in case wrapping changes in the future.
            Throwable matchingThrowable = null;
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t.getMessage() != null && t.getMessage().contains("obviously_not_a_real_key")) {
                    matchingThrowable = t;
                    break;
                }
            }
            assertNotNull("expected an exception mentioning 'obviously_not_a_real_key' in cause chain of: " + e, matchingThrowable);
            assertThat(matchingThrowable.getMessage(), containsString("unknown option"));
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * End-to-end regression for the {@code COUNT(<col>)} correctness bug: over an external Parquet
     * file with an all-null column whose {@code null_count} footer statistic is absent (written here
     * with per-column statistics disabled), {@code COUNT(always_null)} must return the non-null count
     * (0), not the row count (200). Because the null count is unknown from the footer, the aggregate
     * pushdown must decline and fall back to actually reading the column (an {@code External*} source
     * operator appears), whereas a column that does carry a {@code null_count} ({@code rare}) still
     * pushes down from statistics (served from a {@code LocalSourceExec}, no source read), and
     * {@code COUNT(*)} is unaffected.
     */
    public void testCountOverAllNullColumnWithoutNullCountStatFallsBackToZero() throws Exception {
        int totalRows = 200;
        int rareNonNull = 4;
        Path parquetFile = writeNullableParquetFile(totalRows, rareNonNull);
        try {
            String dataset = registerDataset("null_count_pushdown", StoragePath.fileUri(parquetFile), Map.of());

            // COUNT(always_null): null_count stat absent -> pushdown must decline and scan the column,
            // returning the true non-null count of 0 (the bug returned the row count, 200).
            try (var response = runCount(dataset, "non_null = COUNT(always_null)")) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(0L));
                assertPushdownBypassed(response);
            }

            // COUNT(rare): 196 of 200 null, null_count stat present -> pushdown fires from statistics
            // and returns rowCount - nullCount = 4.
            try (var response = runCount(dataset, "c = COUNT(rare)")) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) rareNonNull));
                assertPushdownFired(response);
            }

            // COUNT(*) is answered from the row count regardless and stays pushed down.
            try (var response = runCount(dataset, "c = COUNT(*)")) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
                assertPushdownFired(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    private EsqlQueryResponse runCount(String dataset, String statsClause) {
        var request = syncEsqlQueryRequest("FROM " + dataset + " | STATS " + statsClause);
        request.profile(true);
        return run(request);
    }

    /**
     * Covering range on {@code id} (required, no nulls) lets MATCH fire once {@code value_count} is
     * harvested, so MIN/MAX/COUNT fold from footer stats with no source scan.
     */
    public void testCoveringRangeFilterFoldsMinMaxCount() throws Exception {
        int totalRows = 300;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset("covering_range", StoragePath.fileUri(parquetFile), Map.of());
            String stats = "STATS mn = MIN(id), mx = MAX(id), c = COUNT(*)";
            assertCoveringMinMaxCount(dataset, stats, QueryBuilders.rangeQuery("id").gte(-1).lte(1000), null, 0L, 299L, 300L, 0L, null);
            assertCoveringMinMaxCount(dataset, stats, null, "WHERE mv_in_range(id, -1::long, 1000::long) | ", 0L, 299L, 300L, 0L, null);
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * Covering predicates besides {@code mv_in_range} also MATCH on a required scalar: equality on a
     * constant, {@code IN}, {@code IS NOT NULL}, and a single-sided comparison.
     */
    public void testCoveringEqualsInAndIsNotNullFold() throws Exception {
        int totalRows = 80;
        Path parquetFile = writeParquetFile(totalRows, 1024);
        try {
            String dataset = registerDataset("covering_other_preds", StoragePath.fileUri(parquetFile), Map.of());
            String stats = "STATS mn = MIN(id), mx = MAX(id), c = COUNT(*)";
            assertCoveringMinMaxCount(dataset, stats, null, "WHERE k == 7 | ", 0L, 79L, 80L, 0L, null);
            assertCoveringMinMaxCount(dataset, stats, null, "WHERE k IN (7, 99) | ", 0L, 79L, 80L, 0L, null);
            assertCoveringMinMaxCount(dataset, stats, null, "WHERE k IS NOT NULL | ", 0L, 79L, 80L, 0L, null);
            assertCoveringMinMaxCount(dataset, stats, null, "WHERE id >= -1 | ", 0L, 79L, 80L, 0L, null);
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * Issue #168379 repro: {@code STATS MIN/MAX(@timestamp), COUNT(*)} with a request {@code range}
     * filter {@code gte: 0, lt: 4102444800000, format: epoch_millis} covering every row. Folded
     * from footer stats ({@code documentsFound == 0}).
     */
    public void testCoveringTimestampRangeRequestFilterFoldsMinMaxCount() throws Exception {
        long start = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli();
        int totalRows = 60;
        Path parquetFile = writeTimestampParquetFile(totalRows, start);
        try {
            String dataset = registerDataset("covering_ts", StoragePath.fileUri(parquetFile), Map.of());
            String stats = "STATS min = MIN(`@timestamp`), max = MAX(`@timestamp`), count = COUNT(*)";
            long expectedMax = start + totalRows - 1;
            assertCoveringMinMaxCount(
                dataset,
                stats,
                QueryBuilders.rangeQuery("@timestamp").gte(0).lt(4_102_444_800_000L).format("epoch_millis"),
                null,
                start,
                expectedMax,
                totalRows,
                0L,
                null
            );
            assertFoldedAgg(
                dataset,
                "STATS c = COUNT(`@timestamp`)",
                QueryBuilders.rangeQuery("@timestamp").gte(0).lt(4_102_444_800_000L).format("epoch_millis"),
                null,
                (long) totalRows,
                0L,
                null
            );
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * Issue #168379 hybrid: three timestamp files, request {@code range} fully contains the first
     * two and straddles the third. MATCH files fold from footer stats; only the edge residual is
     * scanned ({@code documentsFound == 10}).
     */
    public void testCoveringTimestampRangeHybridFoldsMinMaxCount() throws Exception {
        long start = Instant.parse("2000-01-01T00:00:00Z").toEpochMilli();
        Path dir = createTempDir();
        List<Path> files = writeTimestampParquetFiles(dir, 3, 50, start);
        try {
            String dataset = registerDataset("hybrid_ts", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
            String stats = "STATS min = MIN(`@timestamp`), max = MAX(`@timestamp`), count = COUNT(*)";
            QueryPragmas coordinatorOnly = coordinatorOnly();
            long expectedMax = start + 109;
            assertCoveringMinMaxCount(
                dataset,
                stats,
                QueryBuilders.rangeQuery("@timestamp").gte(0).lt(start + 110).format("epoch_millis"),
                null,
                start,
                expectedMax,
                110L,
                10L,
                coordinatorOnly
            );
            assertFoldedAgg(
                dataset,
                "STATS c = COUNT(`@timestamp`)",
                QueryBuilders.rangeQuery("@timestamp").gte(0).lt(start + 110).format("epoch_millis"),
                null,
                110L,
                10L,
                coordinatorOnly
            );
        } finally {
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
        }
    }

    /**
     * A declared {@code @timestamp} renamed from an INT64 epoch-seconds {@code start} column, over three files
     * (first_file_wins, cold cache, so only the anchor's types are captured at resolution). A WHERE covering every
     * row folds MIN/MAX/COUNT from per-file footer stats: each sibling's own footer proves its column type.
     */
    public void testDeclaredEpochSecondCoveringRangeFoldsAcrossFiles() throws Exception {
        String dataset = registerDeclaredEpochTree("declared_epoch_cover", List.of(StartType.INT64, StartType.INT64, StartType.INT64));
        assertCoveringMinMaxCount(
            dataset,
            "STATS mn = MIN(`@timestamp`), mx = MAX(`@timestamp`), c = COUNT(*)",
            null,
            COVERING_YEAR_WHERE,
            epochTreeMillis(0, 0),
            epochTreeMillis(2, EPOCH_TREE_ROWS - 1),
            3L * EPOCH_TREE_ROWS,
            0L,
            null
        );
        assertFoldedAgg(dataset, "STATS c = COUNT(*)", null, COVERING_YEAR_WHERE, 3L * EPOCH_TREE_ROWS, 0L, null);
    }

    /**
     * Same as {@link #testDeclaredEpochSecondCoveringRangeFoldsAcrossFiles} but one sibling stores {@code start} as
     * INT32: the anchor reads it widened to INT64, so its seconds still rescale exactly and the file folds.
     */
    public void testDeclaredEpochSecondInt32SiblingStillFolds() throws Exception {
        String dataset = registerDeclaredEpochTree("declared_epoch_int32", List.of(StartType.INT64, StartType.INT64, StartType.INT32));
        assertCoveringMinMaxCount(
            dataset,
            "STATS mn = MIN(`@timestamp`), mx = MAX(`@timestamp`), c = COUNT(*)",
            null,
            COVERING_YEAR_WHERE,
            epochTreeMillis(0, 0),
            epochTreeMillis(2, EPOCH_TREE_ROWS - 1),
            3L * EPOCH_TREE_ROWS,
            0L,
            null
        );
    }

    /**
     * The upper bound cuts the last file: the first two files MATCH and fold, only the straddling file is scanned
     * ({@code documentsFound} is that file's matching residual).
     */
    public void testDeclaredEpochSecondStraddlingFileScansOnlyThatFile() throws Exception {
        String dataset = registerDeclaredEpochTree("declared_epoch_straddle", List.of(StartType.INT64, StartType.INT64, StartType.INT64));
        int kept = 10;
        String where = "WHERE `@timestamp` >= \"2024-01-01T00:00:00Z\" AND `@timestamp` < \""
            + Instant.ofEpochMilli(epochTreeMillis(2, kept))
            + "\" | ";
        assertCoveringMinMaxCount(
            dataset,
            "STATS mn = MIN(`@timestamp`), mx = MAX(`@timestamp`), c = COUNT(*)",
            null,
            where,
            epochTreeMillis(0, 0),
            epochTreeMillis(2, kept - 1),
            2L * EPOCH_TREE_ROWS + kept,
            kept,
            coordinatorOnly()
        );
    }

    /**
     * One sibling stores {@code start} as a string, whose footer bounds are not epoch ticks: that file stays
     * poisoned and is scanned, while the INT64 files still fold. Results match a full scan.
     */
    public void testDeclaredEpochSecondUnprovableSiblingScansOnlyThatFile() throws Exception {
        String dataset = registerDeclaredEpochTree("declared_epoch_string", List.of(StartType.INT64, StartType.INT64, StartType.STRING));
        assertCoveringMinMaxCount(
            dataset,
            "STATS mn = MIN(`@timestamp`), mx = MAX(`@timestamp`), c = COUNT(*)",
            null,
            COVERING_YEAR_WHERE,
            epochTreeMillis(0, 0),
            epochTreeMillis(2, EPOCH_TREE_ROWS - 1),
            3L * EPOCH_TREE_ROWS,
            EPOCH_TREE_ROWS,
            coordinatorOnly()
        );
    }

    /**
     * Six 50-row files (one split each). Range {@code id >= 50 AND id <= 150} MISSes files 0-49 /
     * 200-249 / 250-299, MATCHes 50-99 and 100-149, and straddles 150-199. Hybrid folds MATCH
     * files from footer stats and scans only the edge residual ({@code documentsFound == 1})
     * while COUNT stays 101. Also pins {@code COUNT(id)} / {@code MIN} / {@code MAX} alone.
     */
    public void testStraddlingRangeFilterHybridFoldsMatchFiles() throws Exception {
        Path dir = createTempDir();
        List<Path> files = writeParquetFiles(dir, 6, 50);
        try {
            String dataset = registerDataset("straddle_range", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
            String stats = "STATS mn = MIN(id), mx = MAX(id), c = COUNT(*)";
            // Coordinator-only keeps MATCH + AMBIGUOUS splits in one assignment so hybrid,
            // not a MATCH-only node fold, is what reports documentsFound=1.
            QueryPragmas coordinatorOnly = coordinatorOnly();
            assertCoveringMinMaxCount(
                dataset,
                stats,
                QueryBuilders.rangeQuery("id").gte(50).lte(150),
                null,
                50L,
                150L,
                101L,
                1L,
                coordinatorOnly
            );
            assertCoveringMinMaxCount(
                dataset,
                stats,
                null,
                "WHERE mv_in_range(id, 50::long, 150::long) | ",
                50L,
                150L,
                101L,
                1L,
                coordinatorOnly
            );
            assertFoldedAgg(
                dataset,
                "STATS c = COUNT(*)",
                QueryBuilders.rangeQuery("id").gte(50).lte(150),
                null,
                101L,
                1L,
                coordinatorOnly
            );
            assertFoldedAgg(
                dataset,
                "STATS c = COUNT(id)",
                QueryBuilders.rangeQuery("id").gte(50).lte(150),
                null,
                101L,
                1L,
                coordinatorOnly
            );
            assertFoldedAgg(dataset, "STATS mn = MIN(id)", QueryBuilders.rangeQuery("id").gte(50).lte(150), null, 50L, 1L, coordinatorOnly);
            assertFoldedAgg(
                dataset,
                "STATS mx = MAX(id)",
                QueryBuilders.rangeQuery("id").gte(50).lte(150),
                null,
                150L,
                1L,
                coordinatorOnly
            );
        } finally {
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
        }
    }

    /**
     * Mixed MATCH+AMBIGUOUS plus per-agg {@code COUNT(*) WHERE} beside an unfiltered {@code COUNT(*)}.
     * A lone {@code COUNT(*) WHERE} rewrites to a covering filter and can fold; the pair keeps the
     * agg filter, so hybrid must refuse the MATCH page and scan remaining splits.
     * {@code documentsFound} is the 101 rows that pass the range, not the hybrid edge residual of 1.
     */
    public void testStraddlePlusCountWhereScansRemainingSplits() throws Exception {
        Path dir = createTempDir();
        List<Path> files = writeParquetFiles(dir, 6, 50);
        try {
            String dataset = registerDataset("straddle_count_where", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
            var request = syncEsqlQueryRequest(
                "FROM " + dataset + " | WHERE mv_in_range(id, 50::long, 150::long)" + " | STATS c = COUNT(*) WHERE id < 100, t = COUNT(*)"
            );
            request.profile(true);
            request.pragmas(coordinatorOnly());
            request.acceptedPragmaRisks(true);
            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(rows.size(), equalTo(1));
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(50L));
                assertThat(((Number) rows.get(0).get(1)).longValue(), equalTo(101L));
                assertThat(
                    "COUNT(*) WHERE must scan remaining splits, not the hybrid MATCH residual",
                    response.documentsFound(),
                    equalTo(101L)
                );
                assertPushdownBypassed(response);
            }
        } finally {
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
        }
    }

    public void testCoveringRangePlusCountWhereBypassesPushdown() throws Exception {
        int totalRows = 300;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset("covering_count_where", StoragePath.fileUri(parquetFile), Map.of());
            var request = syncEsqlQueryRequest(
                "FROM " + dataset + " | WHERE mv_in_range(id, -1::long, 1000::long) | STATS c = COUNT(*) WHERE id < 10"
            );
            request.profile(true);
            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(rows.size(), equalTo(1));
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(10L));
                assertThat(response.documentsFound(), greaterThan(0L));
                assertPushdownBypassed(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testLimitBeforeStatsScans() throws Exception {
        int totalRows = 300;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset("limit_before_stats", StoragePath.fileUri(parquetFile), Map.of());
            var request = syncEsqlQueryRequest("FROM " + dataset + " | LIMIT 50 | STATS c = COUNT(*)");
            request.profile(true);
            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(50L));
                assertPushdownBypassed(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testLimitAfterCoveringStatsStillFolds() throws Exception {
        int totalRows = 300;
        Path parquetFile = writeParquetFile(totalRows, 100);
        try {
            String dataset = registerDataset("limit_after_stats", StoragePath.fileUri(parquetFile), Map.of());
            var request = syncEsqlQueryRequest(
                "FROM " + dataset + " | WHERE mv_in_range(id, -1::long, 1000::long) | STATS c = COUNT(*) | LIMIT 1"
            );
            request.profile(true);
            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(rows.size(), equalTo(1));
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
                assertThat(response.documentsFound(), equalTo(0L));
                assertPushdownFired(response);
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    public void testNarrowRangePrunesToOneFileAndScans() throws Exception {
        Path dir = createTempDir();
        List<Path> files = writeParquetFiles(dir, 6, 50);
        try {
            String dataset = registerDataset("narrow_range", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
            assertCoveringMinMaxCount(
                dataset,
                "STATS mn = MIN(id), mx = MAX(id), c = COUNT(*)",
                QueryBuilders.rangeQuery("id").gte(60).lte(80),
                null,
                60L,
                80L,
                21L,
                21L,
                coordinatorOnly()
            );
        } finally {
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
        }
    }

    /**
     * Covering range on a nullable long: {@code matchableColumn} refuses MATCH because
     * {@code null_count != 0}, so the query still scans even though min/max contain the
     * predicate. Uses integer bounds (not DOUBLE) so a NaN-hidden-range refusal cannot
     * masquerade as the null-count fallback. Residual filter emits the 4 non-null rows
     * ({@code documentsFound == 4}); a later "covering min/max is MATCH" fold would drop
     * this to 0 and answer {@code COUNT(*) == 200}.
     */
    public void testCoveringRangeOnNullableColumnStillScans() throws Exception {
        int totalRows = 200;
        int rareNonNull = 4;
        Path parquetFile = writeNullableLongParquetFile(totalRows, rareNonNull);
        try {
            String dataset = registerDataset("nullable_covering", StoragePath.fileUri(parquetFile), Map.of());
            String stats = "STATS mn = MIN(rare), mx = MAX(rare), c = COUNT(*)";
            assertCoveringMinMaxCount(
                dataset,
                stats,
                QueryBuilders.rangeQuery("rare").gte(-1).lte(100),
                null,
                0L,
                3L,
                4L,
                rareNonNull,
                null
            );
            assertCoveringMinMaxCount(
                dataset,
                stats,
                null,
                "WHERE mv_in_range(rare, -1::long, 100::long) | ",
                0L,
                3L,
                4L,
                rareNonNull,
                null
            );
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * {@code ts} is read from the file column {@code start}. The anchor file has {@code start}; the other file has no
     * {@code start} but its own, unrelated column named {@code ts}. A scan reads {@code start} in both, so that file's
     * {@code ts} is null on every row. MIN, MAX and COUNT of {@code ts} answered from statistics must agree with the
     * scan rather than answer from the other file's {@code ts} column. The WHERE cases classify each file against its
     * own split statistics, so they check that the other file's own {@code ts} column does not reach that
     * classification; the case with no WHERE answers from the dataset-level statistics and is a control.
     */
    public void testRenamedColumnStatsIgnoreAnUnrelatedColumnOfTheSameName() throws Exception {
        Path root = createTempDir().resolve("rename_shadow");
        Files.createDirectories(root);
        writeParquet(root.resolve("a.parquet"), "message test { required int64 id; required int64 start; }", 3, 1024 * 1024, (g, i) -> {
            g.add("id", (long) i);
            g.add("start", 100L * (i + 1));
        });
        writeParquet(root.resolve("b.parquet"), "message test { required int64 id; required int64 ts; }", 3, 1024 * 1024, (g, i) -> {
            g.add("id", (long) (3 + i));
            g.add("ts", 7L + i);
        });
        LinkedHashMap<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("ts", new DatasetFieldMapping("long", "start"));
        String dataset = registerNonStrictDataset(
            "rename_shadow",
            StoragePath.fileUri(root) + "/*.parquet",
            properties,
            // Sorted by name so a.parquet, which carries the rename's source, is the anchor.
            Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name")
        );

        // The scan: ts is start's values in a.parquet and null in b.parquet.
        try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | SORT id | KEEP ts"))) {
            assertThat(
                getValuesList(response),
                equalTo(List.of(List.of(100L), List.of(200L), List.of(300L), nullRow(), nullRow(), nullRow()))
            );
        }
        // Control: with no WHERE, the answer comes from the dataset-level fold, where start's family overwrites the
        // shadow's under ts. The WHERE cases are classified against each file's own split statistics.
        assertRenamedStats(dataset, "", 100L, 300L, 3L);
        assertRenamedStats(dataset, "WHERE ts < 1000 | ", 100L, 300L, 3L);
        assertRenamedStats(dataset, "WHERE ts < 50 | ", null, null, 0L);
    }

    private static List<Object> nullRow() {
        List<Object> row = new ArrayList<>(1);
        row.add(null);
        return row;
    }

    private void assertRenamedStats(String dataset, String wherePrefix, Long expectedMin, Long expectedMax, long expectedCount) {
        try (
            var response = run(
                syncEsqlQueryRequest("FROM " + dataset + " | " + wherePrefix + "STATS mn = MIN(ts), mx = MAX(ts), c = COUNT(ts)")
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(wherePrefix, rows.size(), equalTo(1));
            assertThat(wherePrefix + "MIN(ts)", rows.get(0).get(0), equalTo(expectedMin));
            assertThat(wherePrefix + "MAX(ts)", rows.get(0).get(1), equalTo(expectedMax));
            assertThat(wherePrefix + "COUNT(ts)", ((Number) rows.get(0).get(2)).longValue(), equalTo(expectedCount));
        }
    }

    private void assertCoveringMinMaxCount(
        String dataset,
        String statsClause,
        QueryBuilder requestFilter,
        String wherePrefix,
        Object expectedMin,
        Object expectedMax,
        long expectedCount,
        long expectedDocumentsFound,
        QueryPragmas pragmas
    ) {
        String prefix = wherePrefix == null ? "" : wherePrefix;
        var request = syncEsqlQueryRequest("FROM " + dataset + " | " + prefix + statsClause);
        request.profile(true);
        if (requestFilter != null) {
            request.filter(requestFilter);
        }
        if (pragmas != null) {
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true);
        }
        try (var response = run(request)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(asNumber(rows.get(0).get(0)), equalTo(asNumber(expectedMin)));
            assertThat(asNumber(rows.get(0).get(1)), equalTo(asNumber(expectedMax)));
            assertThat(((Number) rows.get(0).get(2)).longValue(), equalTo(expectedCount));
            assertThat(
                "documentsFound pins scanned rows after MISS (0 = full MATCH fold; mixed hybrid = edge residual only)",
                response.documentsFound(),
                equalTo(expectedDocumentsFound)
            );
            if (expectedDocumentsFound == 0L) {
                assertPushdownFired(response);
            } else {
                assertPushdownBypassed(response);
            }
        }
    }

    private void assertFoldedAgg(
        String dataset,
        String statsClause,
        QueryBuilder requestFilter,
        String wherePrefix,
        Object expectedValue,
        long expectedDocumentsFound,
        QueryPragmas pragmas
    ) {
        String prefix = wherePrefix == null ? "" : wherePrefix;
        var request = syncEsqlQueryRequest("FROM " + dataset + " | " + prefix + statsClause);
        request.profile(true);
        if (requestFilter != null) {
            request.filter(requestFilter);
        }
        if (pragmas != null) {
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true);
        }
        try (var response = run(request)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(asNumber(rows.get(0).get(0)), equalTo(asNumber(expectedValue)));
            assertThat(response.documentsFound(), equalTo(expectedDocumentsFound));
            if (expectedDocumentsFound == 0L) {
                assertPushdownFired(response);
            } else {
                assertPushdownBypassed(response);
            }
        }
    }

    private static Number asNumber(Object value) {
        if (value instanceof String s) {
            return Instant.parse(s).toEpochMilli();
        }
        return (Number) value;
    }

    /**
     * Asserts that no Async* operator appears in any driver profile.
     * When pushdown fires, the plan is a LocalSourceExec — there is no
     * AsyncExternalSourceOperatorFactory executing file reads.
     * <p>
     * Weaker than {@link #assertPushdownFired}, which matches the actual {@code External*} profile
     * operator names; prefer that for new assertions. This helper stays for the COUNT(*) tests below.
     */
    private static void assertNoPushdownBypass(EsqlQueryResponse response) {
        var profile = response.profile();
        assertNotNull("profile must be present (request had profile=true)", profile);

        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                assertFalse(
                    "expected no Async* operators (pushdown should have fired) but found: " + op.operator(),
                    op.operator().startsWith("Async")
                );
            }
        }
    }

    /**
     * Inverse of {@link #assertNoPushdownBypass}: asserts the query actually read the external source,
     * proving the aggregate pushdown declined rather than being answered from statistics. When
     * pushdown fires the source is replaced by a {@code LocalSourceExec} and no {@code External*}
     * operator runs; when it declines the file is scanned via an {@code AsyncExternalSourceOperator}
     * or a synchronous {@code ExternalSourceOperator}/{@code ExternalFieldExtractOperator} (which
     * one depends on the chosen distribution). Match on the {@code External} substring to stay robust
     * across those shapes. Used for the unknown-{@code null_count} case.
     */
    private static void assertPushdownBypassed(EsqlQueryResponse response) {
        var profile = response.profile();
        assertNotNull("profile must be present (request had profile=true)", profile);

        boolean readSource = false;
        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                if (op.operator().contains("External")) {
                    readSource = true;
                }
            }
        }
        assertTrue("expected an External* source operator (pushdown must decline for an unknown null_count)", readSource);
    }

    /**
     * Stronger complement of {@link #assertPushdownBypassed} for the "pushdown fired" controls: when
     * the aggregate is answered from statistics the {@code ExternalSourceExec} is replaced by a
     * {@code LocalSourceExec}, so no {@code External*} source operator runs at all. This observes the
     * actual profile operator names ({@code ExternalDataSourceOperator} / {@code ExternalSourceOperator}
     * / {@code ExternalFieldExtractOperator}) rather than the {@code Async*} class-name proxy.
     */
    private static void assertPushdownFired(EsqlQueryResponse response) {
        var profile = response.profile();
        assertNotNull("profile must be present (request had profile=true)", profile);

        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                assertFalse(
                    "expected pushdown from statistics (no source read) but found: " + op.operator(),
                    op.operator().contains("External")
                );
            }
        }
    }

    private static QueryPragmas coordinatorOnly() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only").build());
    }

    private static final int EPOCH_TREE_ROWS = 50;
    private static final LocalDate EPOCH_TREE_FIRST_DAY = LocalDate.of(2024, 6, 15);
    private static final String COVERING_YEAR_WHERE =
        "WHERE `@timestamp` >= \"2024-01-01T00:00:00Z\" AND `@timestamp` < \"2025-01-01T00:00:00Z\" | ";

    /** Physical type of the {@code start} epoch-seconds column in one file of {@link #registerDeclaredEpochTree}. */
    private enum StartType {
        INT64("required int64 start;"),
        INT32("required int32 start;"),
        STRING("required binary start (UTF8);");

        private final String field;

        StartType(String field) {
            this.field = field;
        }
    }

    /** Epoch millis of row {@code row} in file {@code file}: one day folder per file, one row per minute. */
    private static long epochTreeMillis(int file, int row) {
        return epochTreeSeconds(file, row) * 1000L;
    }

    private static long epochTreeSeconds(int file, int row) {
        return EPOCH_TREE_FIRST_DAY.plusDays(file).atStartOfDay().toEpochSecond(ZoneOffset.UTC) + row * 60L;
    }

    /**
     * Hive day tree, one {@link #EPOCH_TREE_ROWS}-row file per day, registered non-strict with
     * {@code @timestamp: {type: date, path: start, format: epoch_second}} and a day partition spec on it. Each test
     * writes fresh files, so the schema/stats caches are cold and only the anchor file's types are captured.
     */
    private String registerDeclaredEpochTree(String name, List<StartType> types) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int f = 0; f < types.size(); f++) {
            LocalDate day = EPOCH_TREE_FIRST_DAY.plusDays(f);
            Path dir = root.resolve("year=" + day.getYear())
                .resolve(String.format(Locale.ROOT, "month=%02d", day.getMonthValue()))
                .resolve(String.format(Locale.ROOT, "day=%02d", day.getDayOfMonth()));
            Files.createDirectories(dir);
            StartType type = types.get(f);
            int file = f;
            writeParquet(
                dir.resolve("f.parquet"),
                "message test { required int32 id; " + type.field + " }",
                EPOCH_TREE_ROWS,
                1024 * 1024,
                (g, i) -> {
                    g.add("id", file * EPOCH_TREE_ROWS + i);
                    long seconds = epochTreeSeconds(file, i);
                    switch (type) {
                        case INT64 -> g.add("start", seconds);
                        case INT32 -> g.add("start", Math.toIntExact(seconds));
                        case STRING -> g.add("start", Long.toString(seconds));
                    }
                }
            );
        }
        LinkedHashMap<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("@timestamp", DatasetFieldMapping.withFormat("date", "start", "epoch_second"));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.parquet";
        return registerNonStrictDataset(
            name,
            glob,
            properties,
            Map.of(
                "schema_resolution",
                "first_file_wins",
                "partition_detection",
                "hive",
                "partition_spec",
                "year(@timestamp), month(@timestamp), day(@timestamp)"
            )
        );
    }

    private Path writeParquetFile(int rowCount, int rowGroupSize) throws IOException {
        return writeParquetFile(createTempDir().resolve("pushdown_test.parquet"), 0, rowCount, rowGroupSize);
    }

    /**
     * Six (or {@code fileCount}) files of {@code rowsPerFile} rows, ids contiguous across files.
     * Each file is one split so MISS/MATCH/AMBIGUOUS line up on file boundaries.
     */
    private List<Path> writeParquetFiles(Path dir, int fileCount, int rowsPerFile) throws IOException {
        List<Path> files = new java.util.ArrayList<>(fileCount);
        for (int f = 0; f < fileCount; f++) {
            files.add(writeParquetFile(dir.resolve("g" + f + ".parquet"), f * rowsPerFile, rowsPerFile, ParquetWriter.DEFAULT_BLOCK_SIZE));
        }
        return files;
    }

    private Path writeParquetFile(Path target, int startId, int rowCount, int rowGroupSize) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 id; required int64 k; required binary name (UTF8); required int32 value; }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                int id = startId + i;
                Group g = factory.newGroup();
                g.add("id", (long) id);
                g.add("k", 7L);
                g.add("name", "row_" + id);
                g.add("value", id * 10);
                writer.write(g);
            }
        }

        Files.write(target, baos.toByteArray());
        return target;
    }

    private Path writeTimestampParquetFile(int rowCount, long startMillis) throws IOException {
        return writeTimestampParquetFile(createTempDir().resolve("timestamp_pushdown.parquet"), rowCount, startMillis);
    }

    private List<Path> writeTimestampParquetFiles(Path dir, int fileCount, int rowsPerFile, long startMillis) throws IOException {
        List<Path> files = new java.util.ArrayList<>(fileCount);
        for (int f = 0; f < fileCount; f++) {
            files.add(writeTimestampParquetFile(dir.resolve("ts" + f + ".parquet"), rowsPerFile, startMillis + (long) f * rowsPerFile));
        }
        return files;
    }

    private Path writeTimestampParquetFile(Path target, int rowCount, long startMillis) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("@timestamp")
            .named("test_schema");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("@timestamp", startMillis + i);
                writer.write(g);
            }
        }
        Files.write(target, baos.toByteArray());
        return target;
    }

    /**
     * Writes a single-row-group file with three columns: {@code id} (no nulls), {@code rare}
     * ({@code rowCount - rareNonNull} nulls, statistics on) and {@code always_null} (all null,
     * statistics <b>disabled</b> so its footer carries no {@code null_count}). This reproduces the
     * mixed situation from the bug report where only {@code always_null} lacks the statistic.
     */
    private Path writeNullableParquetFile(int rowCount, int rareNonNull) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 id; optional double rare; optional double always_null; }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                // Disable statistics only for always_null so its footer omits null_count, while
                // id and rare keep theirs.
                .withStatisticsEnabled("always_null", false)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if (i < rareNonNull) {
                    g.add("rare", (double) i);
                }
                // always_null: never assigned -> all rows null.
                writer.write(g);
            }
        }

        Path tempFile = createTempDir().resolve("null_count_test.parquet");
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }

    /**
     * Same mixed-null layout as {@link #writeNullableParquetFile} but {@code rare} is {@code int64},
     * so a covering range MATCH can only be refused by {@code null_count}, not by floating-point NaN
     * bounds.
     */
    private Path writeNullableLongParquetFile(int rowCount, int rareNonNull) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 id; optional int64 rare; optional double always_null; }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withStatisticsEnabled("always_null", false)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                if (i < rareNonNull) {
                    g.add("rare", (long) i);
                }
                writer.write(g);
            }
        }

        Path tempFile = createTempDir().resolve("nullable_long_covering.parquet");
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }
}
