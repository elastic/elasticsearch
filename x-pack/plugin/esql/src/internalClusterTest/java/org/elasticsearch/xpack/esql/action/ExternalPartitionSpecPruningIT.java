/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.LocalSourceOperator;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A {@code partition_spec} overlay projects a file-column filter onto Hive path keys.
 * Rows and {@code files_scanned} are both asserted: a row count cannot tell a dropped
 * file from a never-matching one, and a file count cannot tell a correct answer from
 * a lucky one. The projection path must still scan the pruned file set; {@code COUNT(*)}
 * may fold from partition/footer stats under RECHECK (zero files scanned) or else
 * scan the same pruned set.
 */
public class ExternalPartitionSpecPruningIT extends AbstractExternalDataSourceIT {

    private static final int[] YEARS = { 2024, 2025 };
    private static final int[] MONTHS = { 1, 6 };
    private static final int[] DAYS = { 1, 15 };
    private static final int TOTAL_FILES = 8;

    private static final Instant MARCH_15_2024 = Instant.parse("2024-03-15T00:00:00Z");
    private static final Instant JAN_1_2025 = Instant.parse("2025-01-01T00:00:00Z");

    private static final String[] REGIONS = { "US", "EU", "AP" };

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Before
    @After
    public void resetCountingStorageProvider() {
        CountingStorageProvider.reset();
    }

    public void testAtTimestampSpecPrunesLikeTs() throws Exception {
        String dataset = registerAtTimestampTree("spec_at_timestamp");
        assertPrune(
            dataset,
            "WHERE `@timestamp` > \"" + MARCH_15_2024 + "\"::datetime",
            6,
            idsWhere((y, m, d) -> folderStart(y, m, d).isAfter(MARCH_15_2024))
        );
    }

    // docs example 4
    public void testMillisTsRangeCrossingYearKeepsLaterMonths() throws Exception {
        // 2024-01 folders sit entirely before March 15; 2024-06 and all of 2025 overlap.
        String dataset = registerMillisTree("spec_ms_cross");
        assertPrune(
            dataset,
            "WHERE ts > \"" + MARCH_15_2024 + "\"::datetime",
            6,
            idsWhere((y, m, d) -> folderStart(y, m, d).isAfter(MARCH_15_2024))
        );
    }

    // docs example 4, open lower bound only
    public void testMillisTsRangeFromNextYearDropsPriorYear() throws Exception {
        String dataset = registerMillisTree("spec_ms_year");
        assertPrune(dataset, "WHERE ts >= \"" + JAN_1_2025 + "\"::datetime", 4, idsWhere((y, m, d) -> y == 2025));
    }

    // docs example 5
    public void testSecondsStartRangeCrossingYear() throws Exception {
        String dataset = registerSecondsTree("spec_sec_cross");
        assertPrune(
            dataset,
            "WHERE start > " + MARCH_15_2024.getEpochSecond(),
            6,
            idsWhere((y, m, d) -> folderStart(y, m, d).isAfter(MARCH_15_2024))
        );
    }

    // docs example 3
    public void testIdentityRemapPrunesRegion() throws Exception {
        String dataset = registerRegionTree("spec_remap");
        assertPrune(dataset, "WHERE region == \"EU\"", 3, 1, List.of(1L));
    }

    // docs example 2
    public void testIdentityYearStillPrunesWithSpecPresent() throws Exception {
        String dataset = registerMillisTree("spec_ident_year");
        assertPrune(dataset, "WHERE year == 2024", 4, idsWhere((y, m, d) -> y == 2024));
    }

    // docs example 6, DATE_EXTRACT literal form
    public void testDateExtractLiteralOnPathKeyStillPrunes() throws Exception {
        String dataset = registerMillisTree("spec_extract_year");
        assertPrune(dataset, "WHERE year == DATE_EXTRACT(\"year\", \"" + JAN_1_2025 + "\"::datetime)", 4, idsWhere((y, m, d) -> y == 2025));
    }

    // docs example 6
    public void testYearLiteralFoldPrunes() throws Exception {
        String dataset = registerMillisTree("spec_year_fold");
        assertPrune(dataset, "WHERE year == YEAR(\"2024-01-01\")", 4, idsWhere((y, m, d) -> y == 2024));
    }

    // Same listing fold as docs example 6, on month.
    public void testMonthLiteralFoldPrunes() throws Exception {
        String dataset = registerMillisTree("spec_month_fold");
        assertPrune(dataset, "WHERE month == MONTH(\"2024-06-15\")", 4, idsWhere((y, m, d) -> m == 6));
    }

    // docs example 7
    public void testYearOfTsInvertsThroughSpec() throws Exception {
        String dataset = registerMillisTree("spec_year_invert");
        assertPrune(dataset, "WHERE YEAR(ts) > 2024", 4, idsWhere((y, m, d) -> y == 2025));
    }

    // docs example 7, no spec. Invert does not skip folders.
    public void testYearOfTsWithoutSpecScansAllFiles() throws Exception {
        String dataset = registerMillisTreeWithoutSpec("spec_year_nospec");
        assertPrune(dataset, "WHERE YEAR(ts) > 2024", TOTAL_FILES, idsWhere((y, m, d) -> y == 2025));
    }

    // docs example 11
    public void testTemplateRenamedKeysRangePrunes() throws Exception {
        String dataset = registerTemplateYyyTree("spec_yyy_mo");
        List<Long> ids = new ArrayList<>();
        for (int year : YEARS) {
            for (int month : MONTHS) {
                if (year == 2024 && month == 1) {
                    continue;
                }
                ids.add((long) (year * 100 + month));
            }
        }
        Collections.sort(ids);
        assertPrune(dataset, "WHERE ts > \"" + MARCH_15_2024 + "\"::datetime", 4, 3, ids);
    }

    // docs example 8
    public void testMonthOfTsIsCyclicFullScan() throws Exception {
        String dataset = registerMillisTree("spec_month_cyclic");
        assertPrune(dataset, "WHERE MONTH(ts) == 6", TOTAL_FILES, idsWhere((y, m, d) -> m == 6));
    }

    // Not a shadow proof. WHERE ts > 0 after EVAL ts = id is true for every id and for every
    // datetime after 1970, so 8 files either way. Do not cite this as a docs example.
    public void testEvalShadowsTsDoesNotPrune() throws Exception {
        String dataset = registerMillisTree("spec_shadow");
        assertPrune(dataset, "EVAL ts = id | WHERE ts > 0", TOTAL_FILES, idsWhere((y, m, d) -> true));
    }

    // docs example 9
    public void testUnmatchedBindDoesNotPrune() throws Exception {
        String dataset = registerYyyTree("spec_unmatched");
        assertPrune(
            dataset,
            "WHERE ts > \"" + MARCH_15_2024 + "\"::datetime",
            TOTAL_FILES,
            idsWhere((y, m, d) -> folderStart(y, m, d).isAfter(MARCH_15_2024))
        );
    }

    // docs example 10
    public void testWrongUnitDoesNotFalsePrune() throws Exception {
        // start is unix seconds; spec default epoch_millis reads 1.71e9 as 1970. Warning, full scan, rows still correct.
        String dataset = registerSecondsTreeWrongUnit("spec_wrong_unit");
        assertPrune(
            dataset,
            "WHERE start > " + MARCH_15_2024.getEpochSecond(),
            TOTAL_FILES,
            idsWhere((y, m, d) -> folderStart(y, m, d).isAfter(MARCH_15_2024))
        );
    }

    // docs lead example: AWS Hive-compatible hourly Parquet (CSV stand-in)
    public void testAwsHiveHourlySecondsRangeInsideOneHour() throws Exception {
        String dataset = registerAwsHiveHourlySecondsTree("spec_aws_hive_hourly");
        long start = Instant.parse("2024-06-16T00:00:00Z").getEpochSecond();
        long end = Instant.parse("2024-06-16T00:30:00Z").getEpochSecond();
        assertPrune(dataset, "WHERE start >= " + start + " AND start < " + end, 4, 2, List.of(2L, 3L));
    }

    // docs text-layout example: literal vpcflowlogs, space delimiter, headerless start via path
    public void testAwsTextLayoutHeaderlessSecondsRangeInsideOneDay() throws Exception {
        String dataset = registerAwsTextLayoutHeaderlessSecondsTree("spec_aws_text_headerless");
        long start = Instant.parse("2024-06-16T00:00:00Z").getEpochSecond();
        long end = Instant.parse("2024-06-16T00:30:00Z").getEpochSecond();
        long t2 = Instant.parse("2024-06-16T00:05:00Z").getEpochSecond();
        long t3 = Instant.parse("2024-06-16T00:20:00Z").getEpochSecond();
        assertPrune(dataset, "WHERE start >= " + start + " AND start < " + end, 4, 2, List.of(t2, t3), "start");
    }

    // docs example 10, exclusive upper bound must not empty the scan
    public void testWrongUnitLessThanDoesNotEmptyScan() throws Exception {
        String dataset = registerSecondsTreeWrongUnit("spec_wrong_unit_lt");
        assertPrune(
            dataset,
            "WHERE start < " + MARCH_15_2024.getEpochSecond(),
            TOTAL_FILES,
            idsWhere((y, m, d) -> folderStart(y, m, d).getEpochSecond() < MARCH_15_2024.getEpochSecond())
        );
    }

    /**
     * ES|QL reads {@code "2025-06"} as 2025-06-01, but the spec's projection cannot parse that spelling. The {@code OR}
     * becomes {@code ts IN ("2025-01-15", "2025-06")} at dataset resolution, and that {@code IN} must not narrow the
     * listing to the one value that parses, or the 2025-06-01 row is lost.
     */
    public void testOrWithADateSpellingTheSpecCannotParseKeepsItsFolder() throws Exception {
        String dataset = registerMillisTree("spec_or_short_date");
        assertPrune(dataset, "WHERE ts == \"2025-01-15\" OR ts == \"2025-06\"", 2, List.of(20250115L, 20250601L));
    }

    /** The same {@code IN} written by hand: a value the projection cannot parse leaves the whole list unrestricted. */
    public void testInWithADateSpellingTheSpecCannotParseKeepsItsFolder() throws Exception {
        String dataset = registerMillisTree("spec_in_short_date");
        assertPrune(dataset, "WHERE ts IN (\"2025-01-15\", \"2025-06\")", 2, List.of(20250115L, 20250601L));
    }

    private void assertPrune(String dataset, String filterClause, int expectedFilesScanned, List<Long> expectedIds) {
        assertPrune(dataset, filterClause, TOTAL_FILES, expectedFilesScanned, expectedIds, "id");
    }

    private void assertPrune(String dataset, String filterClause, int totalFiles, int expectedFilesScanned, List<Long> expectedIds) {
        assertPrune(dataset, filterClause, totalFiles, expectedFilesScanned, expectedIds, "id");
    }

    private void assertPrune(
        String dataset,
        String filterClause,
        int totalFiles,
        int expectedFilesScanned,
        List<Long> expectedIds,
        String keepColumn
    ) {
        internalCluster().ensureAtLeastNumDataNodes(2);

        List<List<Object>> rows = runPruned(
            dataset,
            filterClause + " | KEEP " + keepColumn + " | SORT " + keepColumn + " ASC",
            totalFiles,
            expectedFilesScanned
        );
        List<Long> actualIds = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat(
            "[" + filterClause + "] must return exactly the matching rows, dropping none and inventing none",
            actualIds,
            equalTo(expectedIds)
        );

        List<List<Object>> counted = runCount(dataset, filterClause, totalFiles, expectedFilesScanned);
        assertThat("expect a single count row", counted.size(), equalTo(1));
        assertThat(
            "[" + filterClause + "] the aggregate path must agree with the projection path",
            ((Number) counted.get(0).get(0)).longValue(),
            equalTo((long) expectedIds.size())
        );
    }

    private List<List<Object>> runPruned(String dataset, String tail, int totalFiles, int expectedFilesScanned) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        String query = "FROM " + dataset + " | " + tail;
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        try (var response = run(request)) {
            var profile = response.getExecutionInfo().queryProfile();
            if (tail.contains("COUNT(*)")) {
                // KEEP harvests CSV stripe stats. COUNT(*) on the same pruned set then:
                // - cold-scans the survivors (filesScanned == expected, scan operator present), or
                // - skip-discovery / LocalRelation fold (filesScanned == 0, no scan operator), or
                // - discovery records survivors then PushStats folds (filesScanned == expected, no
                // operator; warm counter stays 0 because the fragment is no longer
                // Aggregate->ExternalRelation). Never more files than the prune budget.
                assertThat(
                    "[" + tail + "] COUNT(*) must not scan more than " + expectedFilesScanned + " of " + totalFiles + " files",
                    profile.filesScanned(),
                    lessThanOrEqualTo(expectedFilesScanned)
                );
            } else {
                if (expectedFilesScanned > 0) {
                    assertThat(
                        "[" + query + "] external scan must run on a data node via the distributed fragment path",
                        externalScanNodeNames(response).size(),
                        greaterThanOrEqualTo(1)
                    );
                }
                assertThat(
                    "[" + tail + "] must scan exactly " + expectedFilesScanned + " of " + totalFiles + " files",
                    profile.filesScanned(),
                    equalTo(expectedFilesScanned)
                );
            }
            return getValuesList(response);
        }
    }

    /**
     * Like {@link #runPruned} for {@code STATS COUNT(*)}: the count may fold from stats or still
     * execute with the same pruned file set. Discovery can count files before the data-node fold,
     * so a positive file count does not necessarily imply a physical external scan.
     */
    private List<List<Object>> runCount(String dataset, String filterClause, int totalFiles, int expectedFilesScannedIfNotFolded) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        String query = "FROM " + dataset + " | " + filterClause + " | STATS c = COUNT(*)";
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        try (var response = run(request)) {
            int filesScanned = response.getExecutionInfo().queryProfile().filesScanned();
            assertThat(
                "[" + filterClause + "] COUNT(*) must fold (0 scans) or prune to " + expectedFilesScannedIfNotFolded + " of " + totalFiles,
                filesScanned,
                either(equalTo(0)).or(equalTo(expectedFilesScannedIfNotFolded))
            );
            if (filesScanned > 0) {
                // LocalSourceOperator has no status, so pair its name with the same data driver's
                // zero-I/O profile rather than accepting a local operator beside an external scan.
                boolean dataNodeMetadataFold = response.profile()
                    .drivers()
                    .stream()
                    .filter(driver -> driver.description().equals("data"))
                    .filter(
                        driver -> driver.operators()
                            .stream()
                            .allMatch(
                                operator -> operator.bytesRead() == 0
                                    && (operator.status() instanceof AsyncExternalSourceOperator.Status) == false
                            )
                    )
                    .flatMap(driver -> driver.operators().stream())
                    .anyMatch(operator -> operator.operator().equals(LocalSourceOperator.class.getSimpleName()));
                assertTrue(
                    "COUNT(*) must execute an external scan or a metadata fold on a data node",
                    externalScanNodeNames(response).isEmpty() == false || dataNodeMetadataFold
                );
            }
            return getValuesList(response);
        }
    }

    private String registerAtTimestampTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeColumnFile(root, year, month, day, "@timestamp");
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of("partition_detection", "hive", "partition_spec", "year(@timestamp), month(@timestamp), day(@timestamp)")
        );
    }

    private String registerMillisTree(String name) throws IOException {
        return registerMillisLayout(name, Map.of("partition_detection", "hive", "partition_spec", "year(ts), month(ts), day(ts)"));
    }

    private String registerMillisTreeWithoutSpec(String name) throws IOException {
        return registerMillisLayout(name, Map.of("partition_detection", "hive"));
    }

    private String registerMillisLayout(String name, Map<String, Object> settings) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeMillisFile(root, year, month, day);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(name, glob, settings);
    }

    private String registerTemplateYyyTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                Path dir = root.resolve(Integer.toString(year)).resolve(pad2(month));
                Files.createDirectories(dir);
                String ts = LocalDate.of(year, month, 1).atStartOfDay().toInstant(ZoneOffset.UTC).toString();
                Files.writeString(
                    dir.resolve("f.csv"),
                    "id:integer,ts:datetime\n" + (year * 100 + month) + "," + ts + "\n",
                    StandardCharsets.UTF_8
                );
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of("partition_detection", "template", "partition_path", "{yyy}/{mo}", "partition_spec", "yyy=year(ts), mo=month(ts)")
        );
    }

    /**
     * AWS Hive-compatible hourly tree matching the public VPC Flow Logs example.
     * The time-picker PR reuses this tree (mapping + request filter on top).
     */
    private String registerAwsHiveHourlySecondsTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        Path hiveRoot = root.resolve("AWSLogs")
            .resolve("aws-account-id=123456789012")
            .resolve("aws-service=vpcflowlogs")
            .resolve("aws-region=us-east-1");
        writeHiveHourlyFile(hiveRoot, 2024, 6, 15, 23, "f.csv", 1, Instant.parse("2024-06-15T23:10:00Z"));
        writeHiveHourlyFile(hiveRoot, 2024, 6, 16, 0, "a.csv", 2, Instant.parse("2024-06-16T00:05:00Z"));
        writeHiveHourlyFile(hiveRoot, 2024, 6, 16, 0, "b.csv", 3, Instant.parse("2024-06-16T00:20:00Z"));
        writeHiveHourlyFile(hiveRoot, 2024, 6, 16, 1, "f.csv", 4, Instant.parse("2024-06-16T01:00:00Z"));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of(
                "partition_detection",
                "hive",
                "partition_spec",
                "year(start, epoch_second), month(start, epoch_second), day(start, epoch_second), hour(start, epoch_second)"
            )
        );
    }

    private static void writeHiveHourlyFile(Path hiveRoot, int year, int month, int day, int hour, String fileName, int id, Instant start)
        throws IOException {
        Path dir = hiveRoot.resolve("year=" + year)
            .resolve("month=" + pad2(month))
            .resolve("day=" + pad2(day))
            .resolve("hour=" + pad2(hour));
        Files.createDirectories(dir);
        Files.writeString(
            dir.resolve(fileName),
            "id:integer,start:long\n" + id + "," + start.getEpochSecond() + "\n",
            StandardCharsets.UTF_8
        );
    }

    /**
     * AWS text-layout tree matching the public headerless CSV VPC example: literal {@code vpcflowlogs},
     * space delimiter, {@code header_row} false, {@code start} bound by {@code path}.
     */
    private String registerAwsTextLayoutHeaderlessSecondsTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        Path logs = root.resolve("AWSLogs").resolve("123456789012").resolve("vpcflowlogs").resolve("us-east-1");
        writeTextLayoutFile(logs, 2024, 6, 15, "f.csv", 1, Instant.parse("2024-06-15T23:10:00Z"));
        writeTextLayoutFile(logs, 2024, 6, 16, "a.csv", 2, Instant.parse("2024-06-16T00:05:00Z"));
        writeTextLayoutFile(logs, 2024, 6, 16, "b.csv", 3, Instant.parse("2024-06-16T00:20:00Z"));
        writeTextLayoutFile(logs, 2024, 6, 17, "f.csv", 4, Instant.parse("2024-06-17T01:00:00Z"));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        LinkedHashMap<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("start", new DatasetFieldMapping("long", "col10"));
        return registerNonStrictDataset(
            name,
            glob,
            properties,
            Map.of(
                "format",
                "csv",
                "delimiter",
                " ",
                "header_row",
                false,
                "partition_path",
                "{account}/vpcflowlogs/{region}/{year}/{month}/{day}",
                "partition_spec",
                "year(start, epoch_second), month(start, epoch_second), day(start, epoch_second)"
            )
        );
    }

    private static void writeTextLayoutFile(Path regionRoot, int year, int month, int day, String fileName, int id, Instant start)
        throws IOException {
        Path dir = regionRoot.resolve(Integer.toString(year)).resolve(pad2(month)).resolve(pad2(day));
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(fileName), vpcHeaderlessRow(id, start), StandardCharsets.UTF_8);
    }

    private String registerSecondsTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeSecondsFile(root, year, month, day);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of(
                "partition_detection",
                "hive",
                "partition_spec",
                "year(start, epoch_second), month(start, epoch_second), day(start, epoch_second)"
            )
        );
    }

    private String registerSecondsTreeWrongUnit(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeSecondsFile(root, year, month, day);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of("partition_detection", "hive", "partition_spec", "year(start), month(start), day(start)")
        );
    }

    private String registerYyyTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    Path dir = root.resolve("yyy=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
                    Files.createDirectories(dir);
                    writeMillisRow(dir, year, month, day, "ts");
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(name, glob, Map.of("partition_detection", "hive", "partition_spec", "year(ts)"));
    }

    private String registerRegionTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int i = 0; i < REGIONS.length; i++) {
            Path dir = root.resolve("aws-region=" + REGIONS[i]);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("f.csv"), "id:integer,region:keyword\n" + i + "," + REGIONS[i] + "\n", StandardCharsets.UTF_8);
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(name, glob, Map.of("partition_detection", "hive", "partition_spec", "aws-region=region"));
    }

    private static void writeMillisFile(Path root, int year, int month, int day) throws IOException {
        writeColumnFile(root, year, month, day, "ts");
    }

    private static void writeColumnFile(Path root, int year, int month, int day, String timeColumn) throws IOException {
        Path dir = root.resolve("year=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
        Files.createDirectories(dir);
        writeMillisRow(dir, year, month, day, timeColumn);
    }

    private static void writeMillisRow(Path dir, int year, int month, int day, String timeColumn) throws IOException {
        String ts = folderStart(year, month, day).toString();
        Files.writeString(
            dir.resolve("f.csv"),
            "id:integer," + timeColumn + ":datetime\n" + idFor(year, month, day) + "," + ts + "\n",
            StandardCharsets.UTF_8
        );
    }

    private static void writeSecondsFile(Path root, int year, int month, int day) throws IOException {
        Path dir = root.resolve("year=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
        Files.createDirectories(dir);
        long start = folderStart(year, month, day).getEpochSecond();
        Files.writeString(
            dir.resolve("f.csv"),
            "id:integer,start:long\n" + idFor(year, month, day) + "," + start + "\n",
            StandardCharsets.UTF_8
        );
    }

    private static List<Long> idsWhere(PartitionPredicate predicate) {
        List<Long> ids = new ArrayList<>();
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    if (predicate.test(year, month, day)) {
                        ids.add((long) idFor(year, month, day));
                    }
                }
            }
        }
        Collections.sort(ids);
        return ids;
    }

    @FunctionalInterface
    private interface PartitionPredicate {
        boolean test(int year, int month, int day);
    }

    private static Instant folderStart(int year, int month, int day) {
        return LocalDate.of(year, month, day).atStartOfDay().toInstant(ZoneOffset.UTC);
    }

    private static int idFor(int year, int month, int day) {
        return year * 10000 + month * 100 + day;
    }

    private static String pad2(int v) {
        return v < 10 ? "0" + v : Integer.toString(v);
    }

    /** Default VPC Flow Logs v2 layout so {@code start} is {@code col10}. Only {@code start} is declared
     * (non-strict overlay), matching the docs PUT.
     */
    private static String vpcHeaderlessRow(int id, Instant start) {
        long epoch = start.getEpochSecond();
        return "2 123456789012 eni-aaaaaaaa 10.0.0.1 10.0.0.2 12345 80 6 1 " + id + " " + epoch + " " + (epoch + 1) + " ACCEPT OK\n";
    }

    public void testCompositeAllSixLayoutsAndYmdhmWithSpecPruning() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        record LayoutCase(
            String name,
            String template,
            String spec,
            String globSuffix,
            String[] folders,
            String[] timestamps,
            String filterClause,
            List<Long> expectedIds
        ) {}
        List<LayoutCase> cases = List.of(
            new LayoutCase(
                "comp_dt_ymd",
                "dt={year}-{month}-{day}",
                "year(ts), month(ts), day(ts)",
                "/*/*.csv",
                new String[] { "dt=2026-08-28", "dt=2026-08-29", "dt=2026-08-30" },
                new String[] { "2026-08-28T12:00:00Z", "2026-08-29T12:00:00Z", "2026-08-30T12:00:00Z" },
                "WHERE ts >= \"2026-08-29T00:00:00Z\" AND ts < \"2026-08-30T00:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_dt_ymdh",
                "dt={year}-{month}-{day}-{hour}",
                "year(ts), month(ts), day(ts), hour(ts)",
                "/*/*.csv",
                new String[] { "dt=2026-08-29-10", "dt=2026-08-29-11", "dt=2026-08-30-00" },
                new String[] { "2026-08-29T10:15:00Z", "2026-08-29T11:15:00Z", "2026-08-30T00:15:00Z" },
                "WHERE ts >= \"2026-08-29T11:00:00Z\" AND ts < \"2026-08-29T12:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_bare_ymd",
                "{year}-{month}-{day}",
                "year(ts), month(ts), day(ts)",
                "/*/*.csv",
                new String[] { "2026-08-28", "2026-08-29", "2026-08-30" },
                new String[] { "2026-08-28T12:00:00Z", "2026-08-29T12:00:00Z", "2026-08-30T12:00:00Z" },
                "WHERE ts >= \"2026-08-29T00:00:00Z\" AND ts < \"2026-08-30T00:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_compact_ymd",
                "{year}{month}{day}",
                "year(ts), month(ts), day(ts)",
                "/*/*.csv",
                new String[] { "20260828", "20260829", "20260830" },
                new String[] { "2026-08-28T12:00:00Z", "2026-08-29T12:00:00Z", "2026-08-30T12:00:00Z" },
                "WHERE ts >= \"2026-08-29T00:00:00Z\" AND ts < \"2026-08-30T00:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_compact_ymdh",
                "{year}{month}{day}{hour}",
                "year(ts), month(ts), day(ts), hour(ts)",
                "/*/*.csv",
                new String[] { "2026082910", "2026082911", "2026083000" },
                new String[] { "2026-08-29T10:15:00Z", "2026-08-29T11:15:00Z", "2026-08-30T00:15:00Z" },
                "WHERE ts >= \"2026-08-29T11:00:00Z\" AND ts < \"2026-08-29T12:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_ymd_slash_h",
                "{year}-{month}-{day}/{hour}",
                "year(ts), month(ts), day(ts), hour(ts)",
                "/*/*/*.csv",
                new String[] { "2026-08-29/10", "2026-08-29/11", "2026-08-30/00" },
                new String[] { "2026-08-29T10:15:00Z", "2026-08-29T11:15:00Z", "2026-08-30T00:15:00Z" },
                "WHERE ts >= \"2026-08-29T11:00:00Z\" AND ts < \"2026-08-29T12:00:00Z\"",
                List.of(2L)
            ),
            new LayoutCase(
                "comp_prefixed_ymdhm",
                "y={year}/m={month}/d={day}/h={hour}/m={minute}",
                "year(ts), month(ts), day(ts), hour(ts)",
                "/*/*/*/*/*/*.csv",
                new String[] { "y=2026/m=08/d=29/h=10/m=15", "y=2026/m=08/d=29/h=11/m=30", "y=2026/m=08/d=30/h=00/m=45" },
                new String[] { "2026-08-29T10:15:00Z", "2026-08-29T11:30:00Z", "2026-08-30T00:45:00Z" },
                "WHERE ts >= \"2026-08-29T11:00:00Z\" AND ts < \"2026-08-29T12:00:00Z\"",
                List.of(2L)
            )
        );
        for (LayoutCase lc : cases) {
            Path root = createTempDir().resolve(lc.name());
            for (int i = 0; i < lc.folders().length; i++) {
                Path dir = root.resolve(lc.folders()[i]);
                Files.createDirectories(dir);
                Files.writeString(
                    dir.resolve("f.csv"),
                    "id:integer,ts:datetime\n" + (i + 1) + "," + lc.timestamps()[i] + "\n",
                    StandardCharsets.UTF_8
                );
            }
            String glob = StoragePath.fileUri(root) + lc.globSuffix();
            String dataset = registerDataset(
                lc.name(),
                glob,
                Map.of("partition_detection", "template", "partition_path", lc.template(), "partition_spec", lc.spec())
            );
            assertPrune(dataset, lc.filterClause(), 3, 1, lc.expectedIds());
            if ("comp_prefixed_ymdhm".equals(lc.name())) {
                List<List<Object>> monthMinute = runPruned(dataset, lc.filterClause() + " | KEEP id, month, minute | SORT id ASC", 3, 1);
                assertEquals(List.of(List.of(2, 8, 30)), monthMinute);
            }
        }
    }

    public void testCompositeWhereLagLeadAndRequestFilterPruning() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Path root = createTempDir().resolve("comp_lag_lead_rf");
        String[] folders = { "dt=2026-08-29-09", "dt=2026-08-29-10", "dt=2026-08-29-11", "dt=2026-08-29-12" };
        String[] times = { "2026-08-29T09:15:00Z", "2026-08-29T10:15:00Z", "2026-08-29T11:15:00Z", "2026-08-29T12:15:00Z" };
        for (int i = 0; i < folders.length; i++) {
            Path dir = root.resolve(folders[i]);
            Files.createDirectories(dir);
            Files.writeString(
                dir.resolve("f.csv"),
                "id:integer,@timestamp:datetime\n" + (i + 1) + "," + times[i] + "\n",
                StandardCharsets.UTF_8
            );
        }
        String glob = StoragePath.fileUri(root) + "/*/*.csv";
        String datasetLagLead = registerDataset(
            "comp_lag_lead",
            glob,
            Map.of(
                "partition_detection",
                "template",
                "partition_path",
                "dt={year}-{month}-{day}-{hour}",
                "partition_spec",
                "year(@timestamp), month(@timestamp), day(@timestamp), hour(@timestamp), lag(@timestamp, 1h), lead(@timestamp, 1h)"
            )
        );
        // [10:00, 11:00) + lag(1h) + lead(1h) widens folder scan to 09, 10, 11 (3 of 4 files), skipping 12.
        assertPrune(
            datasetLagLead,
            "WHERE @timestamp >= \"2026-08-29T10:00:00Z\" AND @timestamp < \"2026-08-29T11:00:00Z\"",
            4,
            3,
            List.of(2L)
        );

        String datasetRf = registerDataset(
            "comp_rf",
            glob,
            Map.of(
                "partition_detection",
                "template",
                "partition_path",
                "dt={year}-{month}-{day}-{hour}",
                "partition_spec",
                "year(@timestamp), month(@timestamp), day(@timestamp), hour(@timestamp)"
            )
        );
        List<List<Object>> rfRows = runPrunedWithFilter(
            datasetRf,
            "KEEP id | SORT id ASC",
            QueryBuilders.rangeQuery("@timestamp").gte("2026-08-29T10:05:00Z").lt("2026-08-29T10:45:00Z"),
            4,
            1
        );
        assertEquals(List.of(List.of(2)), rfRows);

        // Libra P2 4984948914: projected partition_spec hints do NOT splice dt=* and keep non-matching sibling folders
        // whose physical file column satisfies the WHERE filter.
        Path specSiblingRoot = createTempDir().resolve("comp_spec_sibling");
        String[] specFolders = { "dt=2026-08-28", "dt=2026-08-29", "other" };
        String[] specTimes = { "2026-08-28T12:00:00Z", "2026-08-29T12:00:00Z", "2026-08-29T13:00:00Z" };
        for (int i = 0; i < specFolders.length; i++) {
            Path dir = specSiblingRoot.resolve(specFolders[i]);
            Files.createDirectories(dir);
            Files.writeString(
                dir.resolve("f.csv"),
                "id:integer,ts:datetime\n" + (i + 1) + "," + specTimes[i] + "\n",
                StandardCharsets.UTF_8
            );
        }
        String specSiblingDs = registerDataset(
            "comp_spec_sibling_ds",
            StoragePath.fileUri(specSiblingRoot) + "/*/*.csv",
            Map.of(
                "partition_detection",
                "template",
                "partition_path",
                "dt={year}-{month}-{day}",
                "partition_spec",
                "year(ts), month(ts), day(ts)",
                "file_exclusions",
                List.of()
            )
        );
        List<List<Object>> specSiblingRows = runPruned(
            specSiblingDs,
            "WHERE ts >= \"2026-08-29T00:00:00Z\" AND ts < \"2026-08-30T00:00:00Z\" | KEEP id, year | SORT id ASC",
            3,
            2
        );
        assertEquals(List.of(List.of(2, 2026), Arrays.asList(3, null)), specSiblingRows);
    }

    public void testCompositeAutoRegistrationRejectedAndHiveLegacyKeepsDt() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Path root = createTempDir().resolve("comp_auto_legacy");
        Path dir = root.resolve("dt=2026-08-29");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("f.csv"), "id:integer\n1\n", StandardCharsets.UTF_8);
        String glob = StoragePath.fileUri(root) + "/*/*.csv";

        Exception rejected = expectThrows(
            Exception.class,
            () -> registerLocalFileDataset(
                "comp_auto_bad",
                glob,
                Map.of("partition_detection", "auto", "partition_path", "dt={year}-{month}-{day}")
            )
        );
        assertThat(rejected.getMessage(), containsString("template"));

        // A pre-existing stored AUTO dataset with a composite partition_path keeps legacy Hive columns (dt).
        String storedAutoDs = registerDataset(
            "comp_auto_stored_legacy",
            glob,
            Map.of("partition_detection", "auto", "partition_path", "dt={year}-{month}-{day}")
        );
        List<List<Object>> autoRows = runPruned(storedAutoDs, "KEEP id, dt", 1, 1);
        assertEquals(List.of(List.of(1, "2026-08-29")), autoRows);
    }

    public void testCompositeStrayTemporaryAndBadFolderKeepsGoodRowsAndEmitsSingleWarning() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Path root = createTempDir().resolve("comp_stray");
        String[] folders = { "dt=2026-08-28", "dt=2026-08-29", "dt=bad", "_temporary" };
        for (int i = 0; i < folders.length; i++) {
            Path dir = root.resolve(folders[i]);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("f.csv"), "id:integer\n" + (i + 1) + "\n", StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(root) + "/*/*.csv"; // countfs:// via SPI CountingDataSourcePlugin
        String dataset = registerDataset(
            "comp_stray_ds",
            glob,
            Map.of("partition_detection", "template", "partition_path", "dt={year}-{month}-{day}", "file_exclusions", List.of())
        );

        // Filtered query rewrites * to dt=* (skipping _temporary), prunes dt=2026-08-28, and keeps dt=bad as safe superset (2 of 4 files).
        List<List<Object>> filtered = runPruned(
            dataset,
            "WHERE year == 2026 AND day == 29 | KEEP id, year, month, day | SORT id ASC",
            4,
            2
        );
        assertEquals(List.of(List.of(2, 2026, 8, 29)), filtered);

        // Unfiltered query returns all 4 rows (good rows keep columns, stray folders read null) + 1 bounded warning.
        CountingStorageProvider.reset();
        List<String> warnings = new CopyOnWriteArrayList<>();
        List<List<Object>> allRows = runCapturingWarnings("FROM " + dataset + " | KEEP id, year | SORT id ASC", warnings);
        assertEquals(List.of(List.of(1, 2026), List.of(2, 2026), Arrays.asList(3, null), Arrays.asList(4, null)), allRows);
        assertThat(warnings, hasSize(1));
        assertThat(warnings, hasItem(containsString("did not match")));
        assertThat(CountingStorageProvider.listingPasses() + CountingStorageProvider.childListings(), greaterThan(0L));

        // Warm-cache repeat query hits the listing cache (zero new LIST calls) and still emits 1 warning.
        CountingStorageProvider.reset();
        List<String> warmWarnings = new CopyOnWriteArrayList<>();
        List<List<Object>> warmRows = runCapturingWarnings("FROM " + dataset + " | KEEP id, year | SORT id ASC", warmWarnings);
        assertEquals(allRows, warmRows);
        assertThat(CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(CountingStorageProvider.backendListingPages(), equalTo(0L));
        assertThat(CountingStorageProvider.childListings(), equalTo(0L));
        assertThat(warmWarnings, hasSize(1));
        assertThat(warmWarnings, hasItem(containsString("did not match")));
    }

    public void testCompositeMixedUnrelatedPredicatePreservesNullBoundRowAndOverCapQuery() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Path root = createTempDir().resolve("comp_mixed_p1");
        String[] paths = { "us/dt=2026-08", "us/_temporary", "eu/dt=2026-08" };
        for (int i = 0; i < paths.length; i++) {
            Path dir = root.resolve(paths[i]);
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("f.csv"), "id:integer\n" + (i + 1) + "\n", StandardCharsets.UTF_8);
        }
        String glob = StoragePath.fileUri(root) + "/*/*/*.csv";
        String dataset = registerDataset(
            "comp_mixed_p1_ds",
            glob,
            Map.of("partition_detection", "template", "partition_path", "{region}/dt={year}-{month}", "file_exclusions", List.of())
        );
        // Unrelated WHERE region == "us" must NOT splice dt=* and must preserve the us/_temporary null-bound row.
        List<List<Object>> usRows = runPruned(dataset, "WHERE region == \"us\" | KEEP id, region, year, month | SORT id ASC", 3, 2);
        assertEquals(List.of(List.of(1, "us", 2026, 8), Arrays.asList(2, "us", null, null)), usRows);

        // Over-cap (>8 placeholders) query path degrades leniently to Literal without failing.
        String overCapTemplate = "{a}-{b}-{c}-{d}-{e}-{f}-{g}-{h}-{i}";
        String overCapDs = registerDataset(
            "comp_over_cap_ds",
            glob,
            Map.of("partition_detection", "template", "partition_path", overCapTemplate, "file_exclusions", List.of())
        );
        assertEquals(List.of(List.of(1), List.of(2), List.of(3)), runPruned(overCapDs, "KEEP id | SORT id ASC", 3, 3));
        if (EsqlCapabilities.Cap.EXTERNAL_COMMAND.isEnabled()) {
            try (
                var response = run(
                    syncEsqlQueryRequest(
                        "EXTERNAL \""
                            + glob
                            + "\" WITH {\"partition_detection\":\"template\",\"partition_path\":\""
                            + overCapTemplate
                            + "\"} | KEEP id | SORT id ASC"
                    )
                )
            ) {
                assertEquals(List.of(List.of(1), List.of(3)), getValuesList(response));
            }
        }

        // Libra P2 4984948897: composite mismatch stays eligible as a schema-inference anchor when all dirs prune.
        Path anchorRoot = createTempDir().resolve("comp_anchor_only");
        Path anchorDir = anchorRoot.resolve("us/other");
        Files.createDirectories(anchorDir);
        Files.writeString(anchorDir.resolve("f.csv"), "id:integer\n1\n", StandardCharsets.UTF_8);
        String anchorDs = registerDataset(
            "comp_anchor_only_ds",
            StoragePath.fileUri(anchorRoot) + "/*/*/*.csv",
            Map.of("partition_detection", "template", "partition_path", "{region}/dt={year}-{month}", "file_exclusions", List.of())
        );
        try (var response = run(syncEsqlQueryRequest("FROM " + anchorDs + " | WHERE region == \"eu\" | KEEP id, region, year"))) {
            assertEquals(List.of(), getValuesList(response));
        }
    }

    private List<List<Object>> runPrunedWithFilter(
        String dataset,
        String tail,
        QueryBuilder filter,
        int totalFiles,
        int expectedFilesScanned
    ) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        var request = syncEsqlQueryRequest("FROM " + dataset + " | " + tail);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        request.filter(filter);
        try (var response = run(request)) {
            assertThat(
                "[" + tail + "] must scan exactly " + expectedFilesScanned + " of " + totalFiles + " files",
                response.getExecutionInfo().queryProfile().filesScanned(),
                equalTo(expectedFilesScanned)
            );
            return getValuesList(response);
        }
    }

    private List<List<Object>> runCapturingWarnings(String query, List<String> warnings) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<List<List<Object>>> rows = new AtomicReference<>();
        String coordinator = internalCluster().getNodeNames()[0];
        ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator).getThreadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query), new ActionListener<>() {
                @Override
                public void onResponse(EsqlQueryResponse response) {
                    try {
                        rows.set(getValuesList(response));
                        threadContext.getResponseHeaders()
                            .getOrDefault("Warning", List.of())
                            .stream()
                            .filter(w -> w.contains("did not match"))
                            .forEach(warnings::add);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    failure.set(e);
                    latch.countDown();
                }
            });
            assertTrue("query did not complete within timeout", latch.await(30, TimeUnit.SECONDS));
        }
        if (failure.get() != null) {
            throw failure.get();
        }
        return rows.get();
    }
}
