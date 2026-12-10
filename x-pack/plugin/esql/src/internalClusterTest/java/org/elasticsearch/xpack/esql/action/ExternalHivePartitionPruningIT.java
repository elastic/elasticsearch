/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.common.xcontent.ChunkedToXContent.wrapAsToXContent;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;

/**
 * Verifies that filtering a Hive-partitioned external dataset on a partition column reads only the matching partition
 * folders, and returns exactly the matching rows.
 *
 * <p>A {@code FROM <dataset>} is wrapped in a {@code FragmentExec}, so the coordinator physical-plan walk never reaches
 * a top-level {@code ExternalSourceExec}; discovery runs on the <em>fragment</em> path
 * ({@code discoverSplitsFromFragments}), which lowers each {@code ExternalRelation} in isolation and would drop the
 * {@code Filter} ancestor. {@code SplitDiscoveryPhase.guardedRelations} recovers the partition conjunct before that
 * lowering so {@code FileSplitProvider.matchesPartitionFilters} can prune. Most tests here force distribution
 * ({@code external_distribution=round_robin} across {@code >=2} data nodes) and assert the external scan ran on a data
 * node, so the fragment path is genuinely exercised rather than a coordinator-local warm-fold; a control
 * ({@link #testCsvYearPrunesUndistributed}) checks pruning without forcing distribution.
 *
 * <p>Routing the conjunct to the matcher is necessary but not sufficient — the matcher itself has to compare partition
 * values correctly, and two cases return <em>wrong rows</em> rather than merely slow ones:
 * a keyword partition value (a Java {@code String}) compared against an ES|QL literal (a Lucene {@code BytesRef}) must
 * normalize through {@code BytesRefs.toString}, or {@code region == "US"} prunes every file and returns nothing; and a
 * filter over a downstream-generated column that merely shares a partition column's name (an {@code EVAL year = ...}
 * shadowing the path's {@code year}) must be bound by {@code NameId}, or it prunes on the path value and silently drops
 * matching rows. A numeric {@code year/month/day} matrix exercises neither, which is why
 * {@link #testCsvKeywordPartitionEqualityPrunes} and {@link #testCsvEvalShadowsPartitionColumnNoWrongPrune} carry the
 * weight here.
 *
 * <p><b>Fixture.</b> A three-dimension Hive tree {@code year=YYYY/month=MM/day=DD/f.<ext>}, over
 * years {@code {2024,2025}} × months {@code {01,06}} × days {@code {01,15}} = <b>8 single-row files</b>. Each file
 * carries one row whose {@code id} data column is {@code YYYYMMDD} (see {@link #idFor}), so every row is uniquely
 * identifiable and a partial filter prunes to a <em>subset of several</em> files, not always one:
 * {@code year==2025} spans 4 files, {@code month==06} spans 4, {@code year==2025 AND month==06} spans 2, the full
 * 3-part spec spans 1.
 *
 * <p><b>Every case is asserted in both directions</b> (see {@link #assertPrune}): the exact surviving rows, against a
 * Java oracle over the fixture — which catches a file wrongly pruned away — <em>and</em> {@code files_scanned} from the
 * profile, which catches a filter that does not prune when it should. Neither alone is enough: a row count cannot tell a
 * dropped row from a never-matching one, and a file count cannot tell a correct answer from a lucky one.
 *
 * <p>Cases that expect <em>fewer</em> files than the fixture holds assert that pruning fired. Cases that expect the full
 * count are the opposite guard — they pin that a CSV data-column filter, an un-evaluable {@code OR} arm, or a row-derived
 * column does <em>not</em> prune, so they fail if pruning is ever drawn too wide. Parquet data-column filters
 * <em>do</em> drop files whose footer min/max cannot overlap the predicate.
 */
public class ExternalHivePartitionPruningIT extends AbstractExternalDataSourceIT {

    private static final int[] YEARS = { 2024, 2025 };
    private static final int[] MONTHS = { 1, 6 };
    private static final int[] DAYS = { 1, 15 };
    private static final int TOTAL_FILES = 8; // 2 x 2 x 2, one single-row file each

    /** The region fixture's three single-row files, each id fixed to its folder so the expected row is unambiguous. */
    private static final String[] REGIONS = { "US", "EU", "AP" };
    private static final long US_ID = 0L;

    private static final int SIGNED_ZERO_FILES = 3;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class, ParquetDataSourcePlugin.class);
    }

    // -- Single-dimension partial pushdown: leading, middle, and deepest dimension --

    // -- The out-of-band DSL request filter: what a Kibana time picker and filter pills send --
    // Each case mirrors a WHERE case above, sent as a request filter instead. The filter translates to the multivalue
    // comparison functions, and the matcher is format-independent, so text datasets prune files as parquet does.

    public void testParquetRequestFilterTermPrunesToFourFiles() throws Exception {
        assertPruneFilter(
            registerTree("pq_rf_term", "parquet"),
            QueryBuilders.termQuery("year", 2025),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y == 2025)
        );
    }

    public void testCsvRequestFilterTermPrunesToFourFiles() throws Exception {
        assertPruneFilter(
            registerTree("csv_rf_term", "csv"),
            QueryBuilders.termQuery("year", 2025),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y == 2025)
        );
    }

    public void testParquetRequestFilterTermsPrunesToFourFiles() throws Exception {
        assertPruneFilter(
            registerTree("pq_rf_terms", "parquet"),
            QueryBuilders.termsQuery("year", List.of(2024)),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y == 2024)
        );
    }

    public void testParquetRequestFilterOneSidedIntegerRangePrunes() throws Exception {
        // A one-sided range on an integer column is clamped to the type's extreme and emitted as a closed mv_in_range.
        assertPruneFilter(
            registerTree("pq_rf_gte", "parquet"),
            QueryBuilders.rangeQuery("year").gte(2025),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y >= 2025)
        );
    }

    public void testParquetRequestFilterExclusiveRangePrunes() throws Exception {
        // month > 1 keeps only month=6; the exclusive bound is made inclusive (2) before it reaches the matcher.
        assertPruneFilter(
            registerTree("pq_rf_gt", "parquet"),
            QueryBuilders.rangeQuery("month").gt(1),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> m > 1)
        );
    }

    public void testParquetRequestFilterTwoTimeDimensionsPruneToTwoFiles() throws Exception {
        // A time range AND a second time dimension — the combination the picker and a pill produce together.
        assertPruneFilter(
            registerTree("pq_rf_and", "parquet"),
            QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("month").gt(1)).filter(QueryBuilders.termQuery("year", 2025)),
            TOTAL_FILES,
            2,
            idsWhere((y, m, d) -> m > 1 && y == 2025)
        );
    }

    public void testCsvRequestFilterTwoTimeDimensionsPruneToTwoFiles() throws Exception {
        assertPruneFilter(
            registerTree("csv_rf_and", "csv"),
            QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("month").gt(1)).filter(QueryBuilders.termQuery("year", 2025)),
            TOTAL_FILES,
            2,
            idsWhere((y, m, d) -> m > 1 && y == 2025)
        );
    }

    public void testParquetRequestFilterTimePlusDataColumnPrunesFiles() throws Exception {
        // year=2025 keeps 4 files; id > 20250200 then drops the two January files whose max id is 20250115.
        assertPruneFilter(
            registerTree("pq_rf_mixed", "parquet"),
            QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("year", 2025)).filter(QueryBuilders.rangeQuery("id").gt(20250200)),
            TOTAL_FILES,
            2,
            idsWhere((y, m, d) -> y == 2025 && idFor(y, m, d) > 20250200)
        );
    }

    public void testParquetRequestFilterMustNotTermPrunesTheExcludedYear() throws Exception {
        assertPruneFilter(
            registerTree("pq_rf_not_term", "parquet"),
            QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("year", 2024)),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y != 2024)
        );
    }

    public void testParquetRequestFilterMustNotRangePrunesThePartitionOnTheBound() throws Exception {
        // must_not range year > 2024 is NOT mv_in_range(year, 2025, MAX). The year=2025 files sit exactly on the lower
        // bound; every row in them fails the filter, so they must be pruned rather than scanned for nothing.
        assertPruneFilter(
            registerTree("pq_rf_not_range", "parquet"),
            QueryBuilders.boolQuery().mustNot(QueryBuilders.rangeQuery("year").gt(2024)),
            TOTAL_FILES,
            4,
            idsWhere((y, m, d) -> y <= 2024)
        );
    }

    public void testParquetRequestFilterCaseInsensitiveTermScansEveryFile() throws Exception {
        // A case_insensitive term becomes mv_contains(TO_LOWER(region), "eu"). Partition values hold the original case,
        // so it must prune nothing — all three files scanned — while the retained filter still returns the EU row.
        assertPruneFilter(
            registerRegionTree("pq_rf_ci", "parquet"),
            QueryBuilders.termQuery("region", "eu").caseInsensitive(true),
            REGIONS.length,
            REGIONS.length,
            List.of(1L)
        );
    }

    public void testParquetRequestFilterExactKeywordTermPrunesToOneFile() throws Exception {
        // The positive control for the case above: the same value, case-sensitive, prunes to the one matching file.
        assertPruneFilter(
            registerRegionTree("pq_rf_kw", "parquet"),
            QueryBuilders.termQuery("region", "EU"),
            REGIONS.length,
            1,
            List.of(1L)
        );
    }

    public void testCsvYearOnlyPrunesToFourFiles() throws Exception {
        // Leading dimension. year=2025 spans months {01,06} x days {01,15} = 4 files.
        assertPrune("csv_year", "csv", "WHERE year == 2025", 4, idsWhere((y, m, d) -> y == 2025));
    }

    public void testParquetYearOnlyPrunesToFourFiles() throws Exception {
        assertPrune("pq_year", "parquet", "WHERE year == 2025", 4, idsWhere((y, m, d) -> y == 2025));
    }

    public void testCsvMonthOnlyPrunesNonLeadingDimension() throws Exception {
        // Non-leading dimension. month=06 spans years {2024,2025} x days {01,15} = 4 files.
        assertPrune("csv_month", "csv", "WHERE month == 6", 4, idsWhere((y, m, d) -> m == 6));
    }

    public void testParquetMonthOnlyPrunesNonLeadingDimension() throws Exception {
        assertPrune("pq_month", "parquet", "WHERE month == 6", 4, idsWhere((y, m, d) -> m == 6));
    }

    public void testCsvDayOnlyPrunesDeepestDimension() throws Exception {
        // Deepest dimension. day=15 spans years {2024,2025} x months {01,06} = 4 files.
        assertPrune("csv_day", "csv", "WHERE day == 15", 4, idsWhere((y, m, d) -> d == 15));
    }

    public void testParquetDayOnlyPrunesDeepestDimension() throws Exception {
        assertPrune("pq_day", "parquet", "WHERE day == 15", 4, idsWhere((y, m, d) -> d == 15));
    }

    // -- Multi-dimension conjunctive pushdown: 2-of-3 and full spec --

    public void testCsvYearAndMonthPrunesToTwoFiles() throws Exception {
        // 2-of-3 subset. year=2025 AND month=06 spans days {01,15} = 2 files.
        assertPrune("csv_ym", "csv", "WHERE year == 2025 AND month == 6", 2, idsWhere((y, m, d) -> y == 2025 && m == 6));
    }

    public void testParquetYearAndMonthPrunesToTwoFiles() throws Exception {
        assertPrune("pq_ym", "parquet", "WHERE year == 2025 AND month == 6", 2, idsWhere((y, m, d) -> y == 2025 && m == 6));
    }

    public void testCsvFullSpecPrunesToOneFile() throws Exception {
        // Full 3-part spec pins exactly one file.
        assertPrune(
            "csv_ymd",
            "csv",
            "WHERE year == 2025 AND month == 6 AND day == 15",
            1,
            idsWhere((y, m, d) -> y == 2025 && m == 6 && d == 15)
        );
    }

    public void testParquetFullSpecPrunesToOneFile() throws Exception {
        assertPrune(
            "pq_ymd",
            "parquet",
            "WHERE year == 2025 AND month == 6 AND day == 15",
            1,
            idsWhere((y, m, d) -> y == 2025 && m == 6 && d == 15)
        );
    }

    // -- Range + IN on a partition column --

    public void testCsvYearInMatchingBothYearsScansAll() throws Exception {
        // IN over both existing years matches every folder -> no prune (8 files), rows still correct.
        assertPrune("csv_in2", "csv", "WHERE year IN (2024, 2025)", TOTAL_FILES, idsWhere((y, m, d) -> y == 2024 || y == 2025));
    }

    public void testCsvYearInSingleYearPrunesToFour() throws Exception {
        // IN over a single existing year prunes to that year's 4 files.
        assertPrune("csv_in1", "csv", "WHERE year IN (2025)", 4, idsWhere((y, m, d) -> y == 2025));
    }

    public void testCsvMonthRangePrunesToSubset() throws Exception {
        // month > 1 keeps only month=06 -> 4 files.
        assertPrune("csv_mrange", "csv", "WHERE month > 1", 4, idsWhere((y, m, d) -> m > 1));
    }

    public void testParquetMonthRangePrunesToSubset() throws Exception {
        assertPrune("pq_mrange", "parquet", "WHERE month > 1", 4, idsWhere((y, m, d) -> m > 1));
    }

    // -- Mixed partition + data column: partition prunes folders, data column stays a row filter --

    public void testCsvYearPlusDataColumnDoesNotOverPrune() throws Exception {
        // year=2025 prunes to its 4 files; the id>N conjunct must NOT further prune files (id is a data column,
        // not path-derived) — it only filters rows. So files_scanned stays 4 while the surviving rows reflect both
        // conjuncts. 2025 file ids are 20250101, 20250115, 20250601, 20250615; id > 20250200 keeps the two June rows.
        assertPrune(
            "csv_mixed",
            "csv",
            "WHERE year == 2025 AND id > 20250200",
            4,
            idsWhere((y, m, d) -> y == 2025 && idFor(y, m, d) > 20250200)
        );
    }

    public void testParquetYearPlusDataColumnPrunesFiles() throws Exception {
        // year=2025 keeps 4 files; footer min/max on id then drops January, leaving the two June files.
        assertPrune(
            "pq_mixed",
            "parquet",
            "WHERE year == 2025 AND id > 20250200",
            2,
            idsWhere((y, m, d) -> y == 2025 && idFor(y, m, d) > 20250200)
        );
    }

    // -- Data-column filters: CSV has no per-split stats so it still scans every file; Parquet drops MISS files --

    public void testCsvDataColumnOnlyFilterScansAllFiles() throws Exception {
        // id is a data column present in every file; CSV splits carry no min/max, so filtering on it must
        // scan ALL 8 files. Exactly one row matches.
        assertPrune("csv_data", "csv", "WHERE id == 20250615", TOTAL_FILES, idsWhere((y, m, d) -> idFor(y, m, d) == 20250615));
    }

    public void testParquetDataColumnOnlyFilterPrunesToMatchingFile() throws Exception {
        assertPrune("pq_data", "parquet", "WHERE id == 20250615", 1, idsWhere((y, m, d) -> idFor(y, m, d) == 20250615));
    }

    public void testParquetDataColumnZeroMatchPrunesToNoFiles() throws Exception {
        assertPrune("pq_data_zero", "parquet", "WHERE id == 1", 0, idsWhere((y, m, d) -> idFor(y, m, d) == 1));
    }

    public void testParquetMvInRangeDataColumnPrunesToMatchingFile() throws Exception {
        assertPrune(
            "pq_data_range",
            "parquet",
            "WHERE mv_in_range(id, 20250615, 20250615)",
            1,
            idsWhere((y, m, d) -> idFor(y, m, d) == 20250615)
        );
    }

    // -- Zero-match: a partition filter matching no folder prunes to the empty set (not an error, not a full scan) --

    public void testCsvZeroMatchPrunesToNoFiles() throws Exception {
        // year=2099 matches no folder, so every file is pruned: nothing scanned, no rows.
        assertPrune("csv_zero", "csv", "WHERE year == 2099", 0, idsWhere((y, m, d) -> y == 2099));
    }

    public void testParquetZeroMatchPrunesToNoFiles() throws Exception {
        assertPrune("pq_zero", "parquet", "WHERE year == 2099", 0, idsWhere((y, m, d) -> y == 2099));
    }

    /**
     * Perf guard for elastic/elasticsearch#153873: a partition filter that prunes <em>every</em> file must make the
     * read path scan nothing, not read the whole dataset only to drop every row in a downstream row filter. The
     * {@code files_scanned == 0} the tests above assert does not prove this on its own — that counter reports
     * <em>survivors</em>, so it was already {@code 0} before the fix while the scan operator still opened all
     * {@link #TOTAL_FILES} files. This pins the real I/O the operator performed: no split total and no bytes read,
     * asserted on both the {@code round_robin} and {@code coordinator_only} distribution strategies (a fully-pruned
     * query short-circuits to coordinator-local under either, so the swap must reach both paths).
     */
    public void testZeroMatchPruneReadsNothing() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        for (String distribution : List.of("round_robin", "coordinator_only")) {
            String dataset = registerTree("csv_prune_io_" + distribution, "csv");

            QueryPragmas pragmas = new QueryPragmas(
                Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution).build()
            );
            var request = syncEsqlQueryRequest("FROM " + dataset + " | WHERE year == 1999 | KEEP id");
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true); // pragmas are rejected on non-snapshot builds without this
            request.profile(true);

            try (var response = run(request)) {
                assertThat("[" + distribution + "] a zero-match partition filter must return no rows", getValuesList(response), empty());
                assertThat(
                    "[" + distribution + "] the pruned-away files must not be scanned",
                    response.getExecutionInfo().queryProfile().filesScanned(),
                    equalTo(0)
                );
                List<AsyncExternalSourceOperator.Status> statuses = externalScanStatuses(response);
                assertThat(
                    "[" + distribution + "] the scan operator must run so its zero-I/O can be asserted (not vacuously skipped)",
                    statuses,
                    not(empty())
                );
                for (AsyncExternalSourceOperator.Status status : statuses) {
                    assertEquals("[" + distribution + "] exhaustively-pruned read must total no splits", 0, status.splitsTotal());
                    assertEquals("[" + distribution + "] exhaustively-pruned read must read no bytes", 0L, status.bytesRead());
                }
            }
        }
    }

    /**
     * A wide tree under {@code max_discovered_files=5} must not throw when every folder is pruned: one inference
     * anchor is listed, the row filter yields zero rows, and the scan opens nothing.
     */
    public void testAllPrunedListsOneAnchorUnderLowCap() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 5));
        try {
            for (String distribution : List.of("round_robin", "coordinator_only")) {
                assertAllPrunedZeroRows(
                    registerWideTree("csv_anchor_" + distribution, "csv", Map.of()),
                    "WHERE month == 5 AND day == 1",
                    distribution
                );
                assertAllPrunedZeroRows(registerWideTree("csv_pfx_" + distribution, "csv", Map.of()), "WHERE year == 2099", distribution);
            }
            assertAllPrunedZeroRows(
                registerWideTree("csv_anchor_ffw", "csv", Map.of("schema_resolution", "first_file_wins")),
                "WHERE month == 5 AND day == 1",
                "coordinator_only"
            );
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    private void assertAllPrunedZeroRows(String dataset, String filterClause, String distribution) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution).build());
        String[] tails = {
            filterClause + " | STATS COUNT(*)",
            filterClause + " | STATS MIN(id), MAX(id)",
            filterClause + " | KEEP * | LIMIT 10",
            filterClause + " | STATS COUNT(*) BY month",
            filterClause + " | LIMIT 0" };
        for (String tail : tails) {
            var request = syncEsqlQueryRequest("FROM " + dataset + " | " + tail);
            request.pragmas(pragmas);
            request.acceptedPragmaRisks(true);
            request.profile(true);
            try (var response = run(request)) {
                List<List<Object>> rows = getValuesList(response);
                if (tail.endsWith("STATS COUNT(*)")) {
                    assertThat("[" + distribution + " " + tail + "]", rows.size(), equalTo(1));
                    assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(0L));
                } else if (tail.contains("MIN(id)")) {
                    assertThat(rows.size(), equalTo(1));
                    assertNull(rows.get(0).get(0));
                    assertNull(rows.get(0).get(1));
                } else {
                    assertThat("[" + distribution + " " + tail + "] no rows", rows, empty());
                }
                if (tail.endsWith("LIMIT 0")) {
                    List<String> names = response.columns().stream().map(c -> c.name()).toList();
                    assertThat(names, hasItems("month", "day"));
                    Map<String, String> types = new LinkedHashMap<>();
                    response.columns().forEach(c -> types.put(c.name(), c.type().esType()));
                    assertEquals("integer", types.get("month"));
                    assertEquals("integer", types.get("day"));
                }
                assertThat(
                    "[" + distribution + " " + tail + "] filesScanned",
                    response.getExecutionInfo().queryProfile().filesScanned(),
                    equalTo(0)
                );
                List<AsyncExternalSourceOperator.Status> statuses = externalScanStatuses(response);
                if (tail.endsWith("LIMIT 0") == false) {
                    assertThat(
                        "[" + distribution + " " + tail + "] scan operator must run so its zero-I/O can be asserted",
                        statuses,
                        not(empty())
                    );
                }
                for (AsyncExternalSourceOperator.Status status : statuses) {
                    assertEquals(0, status.splitsTotal());
                    assertEquals(0L, status.bytesRead());
                }
            }
        }
    }

    // -- NOT-EQUALS on a partition column: prunes the excluded folder, keeps the rest --

    public void testCsvNotEqualsPrunesExcludedYear() throws Exception {
        // year != 2024 drops 2024's 4 files, keeps 2025's 4 files.
        assertPrune("csv_ne", "csv", "WHERE year != 2024", 4, idsWhere((y, m, d) -> y != 2024));
    }

    public void testParquetNotEqualsPrunesExcludedYear() throws Exception {
        assertPrune("pq_ne", "parquet", "WHERE year != 2024", 4, idsWhere((y, m, d) -> y != 2024));
    }

    // -- OR over partition-only arms: prunes to exactly the union of the named folders (nullableOr TRUE/FALSE path) --

    public void testCsvOrOfPartitionArmsPrunesToUnion() throws Exception {
        // (year=2024 AND month=01) OR (year=2025 AND month=06): each named (year,month) folder spans days {01,15},
        // so the union is 4 files across the two folders.
        assertPrune(
            "csv_or",
            "csv",
            "WHERE (year == 2024 AND month == 1) OR (year == 2025 AND month == 6)",
            4,
            idsWhere((y, m, d) -> (y == 2024 && m == 1) || (y == 2025 && m == 6))
        );
    }

    public void testParquetOrOfPartitionArmsPrunesToUnion() throws Exception {
        assertPrune(
            "pq_or",
            "parquet",
            "WHERE (year == 2024 AND month == 1) OR (year == 2025 AND month == 6)",
            4,
            idsWhere((y, m, d) -> (y == 2024 && m == 1) || (y == 2025 && m == 6))
        );
    }

    // -- OR with a data-column arm: the un-evaluable arm forces keep-on-null -> no file may be pruned --

    public void testCsvOrWithDataColumnDoesNotPrune() throws Exception {
        // year=2025 OR id==20240101 : the id arm cannot be evaluated at partition time, so nullableOr(FALSE, null)
        // == null for the 2024 files -> keep. No file may be pruned -> files_scanned == 8. The surviving rows are
        // year 2025's four, plus the single 2024 row whose id matches.
        assertPrune(
            "csv_or_data",
            "csv",
            "WHERE year == 2025 OR id == 20240101",
            TOTAL_FILES,
            idsWhere((y, m, d) -> y == 2025 || idFor(y, m, d) == 20240101)
        );
    }

    public void testParquetOrWithDataColumnDoesNotPrune() throws Exception {
        assertPrune(
            "pq_or_data",
            "parquet",
            "WHERE year == 2025 OR id == 20240101",
            TOTAL_FILES,
            idsWhere((y, m, d) -> y == 2025 || idFor(y, m, d) == 20240101)
        );
    }

    // -- Keyword/string partition column: equality + range must prune correctly (BytesRef literal vs String value) --

    public void testCsvKeywordPartitionEqualityPrunes() throws Exception {
        // region partitions {US, EU, AP}. region == "US" must prune to exactly the US file. The literal is a BytesRef;
        // the partition value is a Java String — a raw toString() compare would see hex and never match.
        String dataset = registerRegionTree("csv_kw_eq", "csv");
        assertPruneRegion(dataset, "WHERE region == \"US\"", 1, List.of(US_ID));
    }

    public void testParquetKeywordPartitionEqualityPrunes() throws Exception {
        String dataset = registerRegionTree("pq_kw_eq", "parquet");
        assertPruneRegion(dataset, "WHERE region == \"US\"", 1, List.of(US_ID));
    }

    public void testParquetMatchOnKeywordPartitionScansAll() throws Exception {
        // Pruning does not understand MATCH, so every folder is scanned and the runtime match filters the rows.
        String dataset = registerRegionTree("pq_kw_match", "parquet");
        assertPruneRegion(dataset, "WHERE MATCH(region, \"US\")", 3, List.of(US_ID));
    }

    public void testCsvMatchOnIntegerPartitionScansAll() throws Exception {
        assertPrune("csv_match", "csv", "WHERE MATCH(year, 2025)", TOTAL_FILES, idsWhere((y, m, d) -> y == 2025));
    }

    public void testCsvKeywordPartitionEqualityIsCaseSensitive() throws Exception {
        // Lowercase "us" must NOT match the uppercase US folder: keyword equality is byte-exact. Every folder pruned
        // -> 0 files, 0 rows.
        String dataset = registerRegionTree("csv_kw_case", "csv");
        assertPruneRegion(dataset, "WHERE region == \"us\"", 0, List.of());
    }

    public void testCsvKeywordPartitionRangePrunes() throws Exception {
        // region >= "M" keeps only US ('U'=0x55 >= 'M'=0x4D); EU ('E'=0x45) and AP ('A'=0x41) are < "M" -> dropped.
        String dataset = registerRegionTree("csv_kw_range", "csv");
        assertPruneRegion(dataset, "WHERE region >= \"M\"", 1, List.of(US_ID));
    }

    public void testParquetKeywordPartitionRangePrunes() throws Exception {
        String dataset = registerRegionTree("pq_kw_range", "parquet");
        assertPruneRegion(dataset, "WHERE region >= \"M\"", 1, List.of(US_ID));
    }

    // -- Shadowed/generated column named like a partition: EVAL redefines `year`, filter must use the ROW value --

    public void testCsvEvalShadowsPartitionColumnNoWrongPrune() throws Exception {
        // EVAL year = id % 10000 redefines `year` to the row-derived MMDD (0615 for both June-15 files, across BOTH
        // path years 2024 and 2025). WHERE year == 615 must therefore return BOTH June-15 rows. If the seed prunes by
        // the PATH partition `year` (a name-only match), no folder equals 615, everything is pruned, and the query
        // silently returns nothing. The generated `year` is not a partition column, so NO file may be pruned either.
        String dataset = registerTree("csv_shadow", "csv");
        assertPrune(
            dataset,
            "EVAL year = id % 10000 | WHERE year == 615",
            TOTAL_FILES,
            TOTAL_FILES,
            idsWhere((y, m, d) -> idFor(y, m, d) % 10000 == 615)
        );
    }

    public void testParquetEvalShadowsPartitionColumnNoWrongPrune() throws Exception {
        String dataset = registerTree("pq_shadow", "parquet");
        assertPrune(
            dataset,
            "EVAL year = id % 10000 | WHERE year == 615",
            TOTAL_FILES,
            TOTAL_FILES,
            idsWhere((y, m, d) -> idFor(y, m, d) % 10000 == 615)
        );
    }

    // -- A filter below a row-selecting node must NOT prune: LIMIT does not commute with WHERE --

    /**
     * {@code SORT id | LIMIT 4 | WHERE year == 2025} means: take the four lowest-id rows — 2024's, since every 2024 id
     * sorts below every 2025 id — and filter them <em>afterwards</em>. None is from 2025, so the correct answer is
     * <b>no rows at all</b>. Were the {@code WHERE} used to prune first, the 2024 files would be skipped, the
     * {@code LIMIT} window would refill from the 2025 files, and the query would return four rows nobody asked for.
     *
     * <p><b>What this test does and does not prove.</b> It pins the user-visible answer; it does <em>not</em>
     * discriminate {@code SplitDiscoveryPhase}'s seed guard, and passes with that guard removed. {@code LIMIT} is a
     * pipeline breaker, so the fragment ends beneath it and the filter never enters the fragment body that split
     * discovery walks — the seed cannot leak here today. The guard is defence in depth against that boundary moving;
     * the unit test {@code testGuardedRelationsDoesNotSeedPastLimit} is what actually holds it in place. This test is
     * here so that if the boundary ever does move, the wrong answer is caught at the query level rather than shipped.
     */
    public void testFilterAboveLimitMustNotPrune() throws Exception {
        String dataset = registerTree("csv_limit", "csv");
        assertPrune(dataset, "SORT id ASC | LIMIT 4 | WHERE year == 2025", TOTAL_FILES, TOTAL_FILES, List.of());
    }

    /**
     * The complement: with the filter <em>below</em> the limit, {@code WHERE} genuinely runs first, so it sits inside
     * the fragment and must still prune. Pins that keeping the seed away from cardinality-sensitive nodes has not
     * simply switched pruning off whenever a {@code LIMIT} appears in the query.
     */
    public void testFilterBelowLimitStillPrunes() throws Exception {
        String dataset = registerTree("csv_limit_below", "csv");
        assertPrune(dataset, "WHERE year == 2025 | SORT id ASC | LIMIT 4", TOTAL_FILES, 4, idsWhere((y, m, d) -> y == 2025));
    }

    // -- Keyed glob: the folder-LISTING layer. These are the only tests here where the glob rewrite is live. --

    /**
     * Positive control. On a glob that names its partition keys, a partition filter rewrites the glob itself, so the
     * non-matching folders are never enumerated. This must keep working — the guards below restrict when a hint may be
     * trusted, and a guard drawn too wide would silently turn every keyed dataset back into a full listing.
     */
    public void testKeyedGlobPrunesTheListing() throws Exception {
        String dataset = registerKeyedTree("csv_keyed", "csv");
        assertPrune(dataset, "WHERE year == 2025", TOTAL_FILES, 4, idsWhere((y, m, d) -> y == 2025));
    }

    /**
     * {@code city=New%20York} is the on-disk spelling of New York. An IN must return that row and Paris, and not
     * Berlin, on both a keyed {@code city=*} glob and a {@code **} glob.
     */
    public void testKeyedCityInKeepsPercentEncodedFolder() throws Exception {
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String dataset = registerCityTree("csv_city_keyed", "/city=*/**/*.csv");
        assertPrune(dataset, "WHERE city IN (\"New York\", \"Paris\")", 3, 2, List.of(1L, 2L));
    }

    public void testGlobstarCityInKeepsPercentEncodedFolder() throws Exception {
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String dataset = registerCityTree("csv_city_globstar", "/**/*.csv");
        assertPrune(dataset, "WHERE city IN (\"New York\", \"Paris\")", 3, 2, List.of(1L, 2L));
    }

    /** Same, across all three keys, so every segment of the glob is rewritten. */
    public void testKeyedGlobPrunesOnAllThreeKeys() throws Exception {
        String dataset = registerKeyedTree("csv_keyed_full", "csv");
        assertPrune(
            dataset,
            "WHERE year == 2025 AND month == 6 AND day == 15",
            TOTAL_FILES,
            1,
            idsWhere((y, m, d) -> y == 2025 && m == 6 && d == 15)
        );
    }

    /**
     * An {@code OR} over partition columns narrows the listing to a superset of the folders its branches name: the
     * product of one union per column. The whole filter is one {@code OR} with no conjunct the branches share, so the
     * optimizer leaves an {@code OR} for split discovery too. The unions are {@code year IN (2025, 2023)},
     * {@code month IN (1, 7)} and {@code day IN (1, 15)}. The fixture has no 2023 and no month 7, so the listing holds the
     * two {@code 2025/month=1} files, one more than the single file the {@code OR} matches. With
     * {@code max_discovered_files} at two, between that one file and all eight, dropping the year or the month union
     * lists four files and fails, and ignoring the {@code OR} lists all eight.
     */
    public void testKeyedGlobOrOfPartitionArmsNarrowsTheListing() throws Exception {
        String dataset = registerKeyedTree("csv_keyed_or", "csv");
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 2));
        try {
            assertPrune(
                dataset,
                "WHERE (year == 2025 AND month == 1 AND day == 1) OR (year == 2023 AND month == 7 AND day == 15)",
                TOTAL_FILES,
                1,
                idsWhere((y, m, d) -> y == 2025 && m == 1 && d == 1)
            );
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    /**
     * A glob of bare {@code *} levels names no partition key, but the folders do. The listing must drop the files a
     * partition filter excludes before they count: with {@code max_discovered_files} at two, counting all eight fails.
     */
    public void testBareStarGlobFiltersTheListingBeforeTheCap() throws Exception {
        String dataset = registerTree("csv_bare_star", "csv", "/*/*/*/*.csv");
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 2));
        try {
            assertPrune(dataset, "WHERE year == 2025 AND month == 6", TOTAL_FILES, 2, idsWhere((y, m, d) -> y == 2025 && m == 6));
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    /**
     * Two hours of one day, asked for as a {@code FORK} and as an {@code OR}, on a day that is not first in key order.
     * Resolution lists once for the dataset with the hints every branch shares, which stop at the day, and it only
     * wants a {@code partition_sample_size} sample. The day holds twelve files against a {@code max_discovered_files}
     * of six, and the first keys of the tree belong to the day before: a sample that comes back empty and is then
     * listed again without its bound enumerates the whole day and fails the query on files it never reads.
     */
    public void testSameDayBranchesOnALaterDayResolveUnderALowCap() throws Exception {
        assumeTrue("requires FORK", EsqlCapabilities.Cap.FORK_V9.isEnabled());
        Path root = createTempDir().resolve("csv_hourly");
        for (int day : List.of(17, 18)) {
            for (int hour = 0; hour < 12; hour++) {
                Path dir = root.resolve("year=2026").resolve("month=11").resolve("day=" + day).resolve("hour=" + pad2(hour));
                Files.createDirectories(dir);
                writeRow(dir, day * 100 + hour, "csv");
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        String dataset = registerDataset(
            "csv_hourly",
            glob,
            Map.of("partition_detection", "hive", "schema_resolution", "first_file_wins", "partition_sample_size", 2)
        );
        // The same tree behind a glob with no key= segment, no bare * level and no globstar: no walk and no value
        // filter in the drain, so a closed range is applied by the folder post-filter. The day before must not fill
        // the sample, and the folders outside the range must not count toward the cap in split discovery either.
        String flatDataset = registerDataset(
            "csv_hourly_flat",
            StoragePath.fileUri(root) + "/y*/m*/d*/h*/*.csv",
            Map.of("partition_detection", "hive", "schema_resolution", "first_file_wins", "partition_sample_size", 2)
        );
        String day = "year == 2026 AND month == 11 AND day == 18";
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 6));
        try {
            for (String tail : List.of(
                "FORK (WHERE " + day + " AND hour == 5) (WHERE " + day + " AND hour == 7)",
                "WHERE " + day + " | FORK (WHERE hour == 5) (WHERE hour == 7)",
                "WHERE " + day + " AND (hour == 5 OR hour == 7)"
            )) {
                try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | " + tail + " | KEEP id | SORT id"))) {
                    List<Long> ids = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
                    assertThat("[" + tail + "]", ids, equalTo(List.of(1805L, 1807L)));
                }
            }
            String range = "day >= 18 AND day <= 18 AND hour >= ";
            String flatTail = "FORK (WHERE " + range + "5 AND hour <= 5) (WHERE " + range + "7 AND hour <= 7)";
            try (var response = run(syncEsqlQueryRequest("FROM " + flatDataset + " | " + flatTail + " | KEEP id | SORT id"))) {
                List<Long> ids = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
                assertThat("[flat glob]", ids, equalTo(List.of(1805L, 1807L)));
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    /**
     * A branch that pins {@code year} with two spellings of one number still matches the {@code year=2025} folder, as
     * ES|QL compares them numerically. The branch must keep its value in the union, or the listing narrows to 2024 and
     * the 2025 rows are lost.
     */
    public void testKeyedGlobOrBranchWithTwoNumericSpellingsKeepsItsFolders() throws Exception {
        String dataset = registerKeyedTree("csv_keyed_or_spellings", "csv");
        assertPrune(
            dataset,
            "WHERE (year == 2025 AND year == 2025.0) OR year == 2024",
            TOTAL_FILES,
            TOTAL_FILES,
            idsWhere((y, m, d) -> true)
        );
    }

    /**
     * The listing layer's cardinality guard, end to end. {@code SORT id | LIMIT 4 | WHERE year == 2025} takes the four
     * lowest ids — all from 2024 — and filters them afterwards, so the answer is <b>no rows</b>. If the hint were
     * allowed to rewrite the glob, only 2025's folders would be listed, the limit window would refill from them, and
     * the query would return four rows nobody asked for.
     *
     * <p>Unlike its {@code **}-glob twin, this one genuinely discriminates the guard: remove it and the query returns
     * four rows.
     */
    public void testKeyedGlobMustNotPruneListingAboveLimit() throws Exception {
        String dataset = registerKeyedTree("csv_keyed_limit", "csv");
        assertPrune(dataset, "SORT id ASC | LIMIT 4 | WHERE year == 2025", TOTAL_FILES, TOTAL_FILES, List.of());
    }

    /**
     * The listing layer's shadow guard, end to end. {@code EVAL year = id % 10000} redefines {@code year} as a row
     * value; {@code WHERE year == 615} must match the two June-15 rows. If the hint were trusted, the glob would be
     * rewritten to {@code year=615/}, which matches no folder — historically an outright "matched no files" error.
     */
    public void testKeyedGlobMustNotPruneListingOnShadowedColumn() throws Exception {
        String dataset = registerKeyedTree("csv_keyed_shadow", "csv");
        assertPrune(
            dataset,
            "EVAL year = id % 10000 | WHERE year == 615",
            TOTAL_FILES,
            TOTAL_FILES,
            idsWhere((y, m, d) -> idFor(y, m, d) % 10000 == 615)
        );
    }

    // -- End-to-end: pruning must be visible to a user, in the rendered profile JSON --

    /**
     * The full stack in one assertion: a real Hive-partitioned query runs distributed, the partition filter prunes
     * files, and the counters survive all the way out to the {@code profile} block of the response body a client
     * actually receives. Every other test here reads the profile as an in-process object, which never exercises the
     * XContent rendering — so a counter that is collected correctly but never serialized would pass all of them.
     * {@code files_scanned} in the rendered body is the number a client sees, and it is the number asserted here.
     */
    public void testPruningIsVisibleInRenderedProfileJson() throws Exception {
        String dataset = registerTree("csv_profile_e2e", "csv");
        internalCluster().ensureAtLeastNumDataNodes(2);

        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        var request = syncEsqlQueryRequest("FROM " + dataset + " | WHERE year == 2025 | KEEP id | SORT id ASC");
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);

        try (var response = run(request)) {
            // The rows a client sees: exactly year 2025's four, none dropped by pruning.
            List<Long> ids = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
            assertThat(ids, equalTo(idsWhere((y, m, d) -> y == 2025)));

            // The profile a client sees. 4 of the 8 files opened, the other 4 skipped without being read.
            String json = Strings.toString(wrapAsToXContent(response), true, false);
            assertThat(
                "the rendered profile must show only the 4 matching files were opened",
                json,
                containsString("\"files_scanned\" : 4")
            );
        }
    }

    // -- Control: the SAME filter must prune without the round_robin pragma forcing distribution --

    /**
     * Not a different code path — every {@code FROM <dataset>} goes through the fragment path. This just drops the
     * {@code round_robin} pragma the other tests use, pinning that pruning does not depend on it.
     */
    public void testCsvYearPrunesUndistributed() throws Exception {
        String dataset = registerTree("csv_coord", "csv");
        String query = "FROM " + dataset + " | WHERE year == 2025 | KEEP id | SORT id ASC";
        try (var response = run(syncEsqlQueryRequest(query).profile(true))) {
            List<Long> ids = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
            assertThat("the same rows must come back without the distribution pragma", ids, equalTo(idsWhere((y, m, d) -> y == 2025)));
            assertThat(
                "the partition filter must prune to the 4 matching files here too",
                response.getExecutionInfo().queryProfile().filesScanned(),
                equalTo(4)
            );
        }
    }

    // -- Signed zero: the engine compares doubles with ==, under which -0.0 and 0.0 are equal --
    // A pruner that orders -0.0 before 0.0 drops a zero folder that the filter matches, and nothing downstream can bring
    // the file back. The fixture is registerSignedZeroTree: d=-0e0 holds id 0, d=0e0 holds id 1, d=1e5 holds id 2.

    public void testCsvNegativeZeroPartitionIsNotPrunedByEqualsZero() throws Exception {
        assertSignedZeroEquality(registerSignedZeroTree("csv_signed_zero", "csv", false), SIGNED_ZERO_FILES);
    }

    public void testParquetNegativeZeroPartitionIsNotPrunedByEqualsZero() throws Exception {
        // id is a data column: parquet footer min/max drops the two non-zero files. CSV cannot.
        assertSignedZeroEquality(registerSignedZeroTree("pq_signed_zero", "parquet", false), 1);
    }

    /**
     * Every comparison operator against both zero literals. The {@code **} glob leads the listing walk, so both pruning
     * layers decide here. {@code IN} has its own test, {@link #testCsvSignedZeroInAnswersAsAnUnprunableQueryDoes}.
     */
    public void testCsvSignedZeroPartitionAcrossComparisonOperators() throws Exception {
        String dataset = registerSignedZeroTree("csv_signed_zero_ops", "csv", false);
        for (String zero : List.of("0.0", "-0.0")) {
            assertPrune(dataset, "WHERE d == " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPrune(dataset, "WHERE d >= " + zero, SIGNED_ZERO_FILES, 3, List.of(0L, 1L, 2L));
            assertPrune(dataset, "WHERE d <= " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPrune(dataset, "WHERE d != " + zero, SIGNED_ZERO_FILES, 1, List.of(2L));
            assertPrune(dataset, "WHERE d > " + zero, SIGNED_ZERO_FILES, 1, List.of(2L));
            assertPrune(dataset, "WHERE d < " + zero, SIGNED_ZERO_FILES, 0, List.of());
            assertPrune(dataset, "WHERE NOT d != " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPrune(dataset, "WHERE NOT d > " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPrune(dataset, "WHERE NOT d < " + zero, SIGNED_ZERO_FILES, 3, List.of(0L, 1L, 2L));
        }
    }

    /**
     * A glob naming {@code d=*} takes the textual rewrite instead of the walk. The rewrite spells {@code d == 0.0} as
     * {@code d=0.0}, which matches no folder here, so it must fall back to the full listing rather than an empty one.
     */
    public void testCsvKeyedGlobKeepsTheNegativeZeroFolder() throws Exception {
        String dataset = registerSignedZeroTree("csv_signed_zero_keyed", "csv", true);
        for (String zero : List.of("0.0", "-0.0")) {
            assertPrune(dataset, "WHERE d == " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPrune(dataset, "WHERE d >= " + zero, SIGNED_ZERO_FILES, 3, List.of(0L, 1L, 2L));
            assertPrune(dataset, "WHERE d <= " + zero, SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
        }
    }

    /** A request filter on {@code d} arrives as the multivalue comparison functions, which share the comparator. */
    public void testCsvRequestFilterKeepsBothZeroFolders() throws Exception {
        String dataset = registerSignedZeroTree("csv_signed_zero_rf", "csv", false);
        for (double zero : new double[] { 0.0, -0.0 }) {
            assertPruneFilter(dataset, QueryBuilders.termQuery("d", zero), SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPruneFilter(dataset, QueryBuilders.termsQuery("d", new double[] { zero, 7.0 }), SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
            assertPruneFilter(dataset, QueryBuilders.rangeQuery("d").gte(zero).lte(zero), SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
        }
    }

    /**
     * The engine's {@code IN} orders doubles with {@code Double.compare}, so unlike {@code ==} it tells the zeros apart.
     * Pruning must not change its answer either way: each query must return what the same predicate over
     * {@code d * 1.0} returns, which no layer can prune. {@code NOT IN} is the case that lost the {@code d=-0e0} row.
     */
    public void testCsvSignedZeroInAnswersAsAnUnprunableQueryDoes() throws Exception {
        assertSignedZeroInMatchesUnprunable(registerSignedZeroTree("csv_signed_zero_in", "csv", false));
    }

    public void testParquetSignedZeroInAnswersAsAnUnprunableQueryDoes() throws Exception {
        assertSignedZeroInMatchesUnprunable(registerSignedZeroTree("pq_signed_zero_in", "parquet", false));
    }

    private void assertSignedZeroInMatchesUnprunable(String dataset) {
        for (String zero : List.of("0.0", "-0.0")) {
            for (String predicate : List.of(
                "%s IN (" + zero + ", 7.0)",
                "NOT %s IN (" + zero + ", 7.0)",
                "%s NOT IN (" + zero + ", 7.0)"
            )) {
                String unprunable = "WHERE " + String.format(Locale.ROOT, predicate, "(d * 1.0)");
                List<List<Object>> rows = runPruned(dataset, unprunable + " | KEEP id | SORT id ASC", SIGNED_ZERO_FILES, SIGNED_ZERO_FILES);
                List<Long> expected = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
                assertThat("[" + unprunable + "] the oracle must select something", expected, not(empty()));
                // The opposite-sign zero folder is unknown and kept, the equal one is decided, d=1e5 is decided.
                assertPrune(dataset, "WHERE " + String.format(Locale.ROOT, predicate, "d"), SIGNED_ZERO_FILES, 2, expected);
            }
        }
    }

    /**
     * The zero folders are readable and the non-zero folder answers its own equality, so an empty answer to
     * {@code d == 0.0} can only come from pruning.
     */
    private void assertSignedZeroEquality(String dataset, int expectedIdFilesScanned) {
        assertPrune(dataset, "WHERE id == 0", SIGNED_ZERO_FILES, expectedIdFilesScanned, List.of(0L));
        assertPrune(dataset, "WHERE d == 100000.0", SIGNED_ZERO_FILES, 1, List.of(2L));
        assertPrune(dataset, "WHERE d == 0.0", SIGNED_ZERO_FILES, 2, List.of(0L, 1L));
    }

    /**
     * Registers {@code d=-0e0}, {@code d=0e0} and {@code d=1e5}, one single-row file each, with ids 0, 1 and 2. The
     * zeros are spelled in exponent form, which types {@code d} as {@code DOUBLE}. {@code keyedGlob} names {@code d=*}
     * in the glob, which takes the textual rewrite instead of the listing walk; the default {@code **} glob is the one
     * the walk narrows.
     */
    private String registerSignedZeroTree(String name, String format, boolean keyedGlob) throws IOException {
        Path root = createTempDir().resolve(name);
        String[] folders = { "-0e0", "0e0", "1e5" };
        for (int i = 0; i < folders.length; i++) {
            Path dir = root.resolve("d=" + folders[i]);
            Files.createDirectories(dir);
            writeRow(dir, i, format);
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + (keyedGlob ? "/d=*/**/*." : "/**/*.") + format;
        return registerDataset(name, glob, Map.of("partition_detection", "hive"));
    }

    /** An empty Hive folder {@code k=} is the value {@code ""}. {@code k == "x"} returns the other file. */
    public void testCsvEmptyPartitionFolderFilters() throws Exception {
        String name = "csv_empty_k";
        Path root = createTempDir().resolve(name);
        Path empty = root.resolve("k=");
        Path valued = root.resolve("k=x");
        Files.createDirectories(empty);
        Files.createDirectories(valued);
        Files.writeString(empty.resolve("f.csv"), "id\n1\n", StandardCharsets.UTF_8);
        Files.writeString(valued.resolve("f.csv"), "id\n2\n", StandardCharsets.UTF_8);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        String dataset = registerDataset(name, glob, Map.of("partition_detection", "hive"));

        try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | WHERE k == \"x\" | KEEP id"))) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(((Number) rows.get(0).get(0)).intValue(), equalTo(2));
        }
    }

    /** {@code price=1.5} is a partition value. A filter on {@code year} returns both prices. */
    public void testCsvDottedPricePartitionValue() throws Exception {
        String name = "csv_dotted_price";
        Path root = createTempDir().resolve(name);
        Path decimal = root.resolve("year=2024").resolve("price=1.5");
        Path integral = root.resolve("year=2024").resolve("price=2");
        Files.createDirectories(decimal);
        Files.createDirectories(integral);
        Files.writeString(decimal.resolve("f1.csv"), "v\n1\n", StandardCharsets.UTF_8);
        Files.writeString(integral.resolve("f2.csv"), "v\n2\n", StandardCharsets.UTF_8);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        String dataset = registerDataset(name, glob, Map.of("partition_detection", "hive"));

        try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | WHERE year == 2024 | KEEP v, price | SORT v"))) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(2));
            assertThat(((Number) rows.get(0).get(0)).intValue(), equalTo(1));
            assertThat(((Number) rows.get(0).get(1)).doubleValue(), equalTo(1.5));
            assertThat(((Number) rows.get(1).get(0)).intValue(), equalTo(2));
            assertThat(((Number) rows.get(1).get(1)).doubleValue(), equalTo(2.0));
        }
    }

    /** Registers the 8-file {@code year/month/day} fixture and asserts the filter's pruning + rows. */
    private void assertPrune(String name, String format, String filterClause, int expectedFilesScanned, List<Long> expectedIds)
        throws IOException {
        assertPrune(registerTree(name, format), filterClause, TOTAL_FILES, expectedFilesScanned, expectedIds);
    }

    /**
     * The bidirectional pruning assertion, run against a pre-registered dataset. Pruning is only correct if it is right
     * in <em>both</em> directions, so every case is checked both ways:
     *
     * <ul>
     *   <li><b>Rows (correctness).</b> The query must return exactly {@code expectedIds} — the ids computed by
     *       {@link #idsWhere}, an oracle that evaluates the same predicate in plain Java over the known fixture,
     *       independently of ES|QL. This is what catches pruning that drops a file it should have kept: a row-count
     *       check cannot, because a lost row and a never-matching row produce the same number.</li>
     *   <li><b>Files (the optimization).</b> Exactly {@code expectedFilesScanned} of the fixture's {@code totalFiles}
     *       may be opened — the filter must narrow the scan to the matching partitions.</li>
     * </ul>
     *
     * <p>Both are asserted on <b>both plan shapes</b>: the projection path ({@code KEEP id | SORT id}) and the aggregate
     * path ({@code STATS COUNT(*)}), which lower differently. A covering data-column MATCH lets COUNT fold from
     * footer stats ({@code files_scanned == 0}); the projection path still opens the surviving files. A filter that
     * pruned correctly under one and wrongly under the other would otherwise slip through.
     */
    private void assertPrune(String dataset, String filterClause, int totalFiles, int expectedFilesScanned, List<Long> expectedIds) {
        internalCluster().ensureAtLeastNumDataNodes(2);

        // Projection path: assert the exact surviving rows, not merely how many.
        List<List<Object>> rows = runPruned(dataset, filterClause + " | KEEP id | SORT id ASC", totalFiles, expectedFilesScanned);
        List<Long> actualIds = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat(
            "[" + filterClause + "] must return exactly the matching rows, dropping none and inventing none",
            actualIds,
            equalTo(expectedIds)
        );

        // Aggregate path: same filter, different lowering (and the shape the warm short-circuit lives on).
        List<List<Object>> counted = runPruned(dataset, filterClause + " | STATS c = COUNT(*)", totalFiles, expectedFilesScanned);
        assertThat("expect a single count row", counted.size(), equalTo(1));
        assertThat(
            "[" + filterClause + "] the aggregate path must agree with the projection path",
            ((Number) counted.get(0).get(0)).longValue(),
            equalTo((long) expectedIds.size())
        );
    }

    /**
     * Runs {@code FROM <dataset> | <tail>} distributed across {@code >=2} data nodes and asserts the file accounting:
     * the scan ran on a data node (so the fragment path is genuinely exercised), exactly {@code expectedFilesScanned}
     * files were opened, and every candidate file is accounted for as either scanned or pruned. Returns the rows.
     */
    private List<List<Object>> runPruned(String dataset, String tail, int totalFiles, int expectedFilesScanned) {
        return runPruned(dataset, tail, null, totalFiles, expectedFilesScanned);
    }

    /**
     * {@link #runPruned} with an optional out-of-band request {@code filter} — the DSL a Kibana time picker and filter
     * pills send alongside the query. It is translated and grafted as an ordinary {@code Filter} above the dataset
     * leaf, so from there it must prune exactly as the equivalent {@code WHERE} does.
     */
    private List<List<Object>> runPruned(
        String dataset,
        String tail,
        @Nullable QueryBuilder requestFilter,
        int totalFiles,
        int expectedFilesScanned
    ) {
        // round_robin distributes every surviving split to a data node regardless of plan shape, so the read lowers
        // through a FragmentExec and split discovery runs on the fragment path (discoverSplitsFromFragments).
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());

        String query = "FROM " + dataset + " | " + tail;
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true); // pragmas are rejected on non-snapshot builds without this
        request.profile(true);
        if (requestFilter != null) {
            request.filter(requestFilter);
        }
        try (var response = run(request)) {
            var profile = response.getExecutionInfo().queryProfile();
            int scanNodes = externalScanNodeNames(response).size();
            // COUNT(*) over a covering MATCH folds from footer stats: no data-node scan.
            // files_scanned may still report the pruned listing count. Projection still scans.
            boolean statsFold = tail.contains("STATS") && scanNodes == 0;
            // The node set cannot be required to be >= 2: once pruning succeeds the surviving split set may fit one
            // node. A non-empty scan-node set proves the external scan ran on a data node (distributed fragment
            // operator), not a coordinator-local warm-fold. A fully-pruned query, and a MATCH-folded COUNT,
            // scan nowhere at all, so there is no node to assert on.
            if (expectedFilesScanned > 0 && statsFold == false) {
                assertThat("external scan must run on a data node via the distributed fragment path", scanNodes, greaterThanOrEqualTo(1));
            }

            if (statsFold) {
                assertThat(
                    "[" + tail + "] COUNT(*) must fold (0) or prune to " + expectedFilesScanned + " of " + totalFiles,
                    profile.filesScanned(),
                    either(equalTo(0)).or(equalTo(expectedFilesScanned))
                );
            } else {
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
     * {@link #assertPrune} with the predicate sent as a DSL request filter instead of a {@code WHERE} clause: the same
     * bidirectional check — exact rows against the independent oracle, exact {@code files_scanned} — on both plan
     * shapes. The request filter translates to the multivalue comparison functions ({@code term} to {@code mv_contains},
     * {@code terms} to {@code mv_intersects}, an integer {@code range} to {@code mv_in_range}), so this is what proves the
     * partition matcher prunes on them end to end rather than merely classifying them.
     */
    private void assertPruneFilter(
        String dataset,
        QueryBuilder requestFilter,
        int totalFiles,
        int expectedFilesScanned,
        List<Long> expectedIds
    ) {
        internalCluster().ensureAtLeastNumDataNodes(2);
        List<List<Object>> rows = runPruned(dataset, "KEEP id | SORT id ASC", requestFilter, totalFiles, expectedFilesScanned);
        List<Long> actualIds = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat("[" + requestFilter + "] must return exactly the matching rows", actualIds, equalTo(expectedIds));

        List<List<Object>> counted = runPruned(dataset, "STATS c = COUNT(*)", requestFilter, totalFiles, expectedFilesScanned);
        assertThat("expect a single count row", counted.size(), equalTo(1));
        assertThat(
            "[" + requestFilter + "] the aggregate path must agree with the projection path",
            ((Number) counted.get(0).get(0)).longValue(),
            equalTo((long) expectedIds.size())
        );
    }

    /** Region-fixture variant of {@link #assertPrune}: 3 single-row files ({@code region} in {@code US, EU, AP}). */
    private void assertPruneRegion(String dataset, String filterClause, int expectedFilesScanned, List<Long> expectedIds) {
        assertPrune(dataset, filterClause, 3, expectedFilesScanned, expectedIds);
    }

    /**
     * The ids the fixture must yield for a predicate, evaluated in plain Java over the known {@code year/month/day}
     * tree. An oracle independent of the engine under test: the expected rows are derived from the fixture's
     * definition, not from what ES|QL happens to return.
     */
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

    /** A predicate over one fixture file's partition triple, used to derive the expected rows. */
    @FunctionalInterface
    private interface PartitionPredicate {
        boolean test(int year, int month, int day);
    }

    /**
     * Three city folders, one row each: {@code New%20York} (id 1), {@code Paris} (id 2), {@code Berlin} (id 3).
     * {@code globSuffix} is appended to the directory URI and must contain {@code **} so the local provider recurses.
     */
    private String registerCityTree(String name, String globSuffix) throws IOException {
        Path root = createTempDir().resolve(name);
        writeCity(root, "New%20York", 1);
        writeCity(root, "Paris", 2);
        writeCity(root, "Berlin", 3);
        String glob = StoragePath.fileUri(root) + globSuffix;
        return registerDataset(name, glob, Map.of("partition_detection", "hive"));
    }

    private static void writeCity(Path root, String folderValue, int id) throws IOException {
        Path dir = root.resolve("city=" + folderValue);
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("f.csv"), "id\n" + id + "\n", StandardCharsets.UTF_8);
    }

    /**
     * The same 8-file tree, registered with a glob that <em>names</em> its partition keys — {@code year=*},
     * {@code month=*}, {@code day=*} — instead of hiding them behind a bare {@code **}.
     *
     * <p>This is the shape that reaches the listing layer. {@code GlobExpander.rewriteSegment} only rewrites a segment
     * spelled exactly {@code key=*}, so on the {@code **} glob every other test here uses, the rewrite is inert and the
     * folders are always listed — only the read layer prunes. With the keys named, a partition hint rewrites the glob
     * and the non-matching folders are never <em>enumerated</em>, which is a pruning decision taken before a
     * {@code FileList} exists and which nothing downstream can undo. That is why the guards have to hold here too.
     *
     * <p>Two fixture details are load-bearing. The glob keeps a recursive wildcard and a concrete extension — the local
     * file provider only recurses for globs containing one, and the format is inferred from the extension. And the
     * month/day segments are written <em>unpadded</em>
     * ({@code month=6}, not {@code month=06}) because the rewrite spells a hint's value with {@code String.valueOf} —
     * {@code month == 6} would rewrite to {@code month=6} and match no zero-padded folder at all.
     */
    private String registerKeyedTree(String name, String format) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    Path dir = root.resolve("year=" + year).resolve("month=" + month).resolve("day=" + day);
                    Files.createDirectories(dir);
                    writeRow(dir, idFor(year, month, day), format);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's trailing '/**' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/year=*/month=*/day=*/**/*." + format;
        return registerDataset(name, glob, Map.of("partition_detection", "hive"));
    }

    /**
     * {@code year=2026/month={07,08,09}/day=01..12/} (36 files) plus {@code _SUCCESS} per month. Glob keyed under
     * {@code year=2026/} so {@code year == 2099} is prefix-bound (flat) while {@code month == 5} walks.
     */
    private String registerWideTree(String name, String format, Map<String, Object> extraSettings) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int month : List.of(7, 8, 9)) {
            Path monthDir = root.resolve("year=2026").resolve("month=" + pad2(month));
            Files.createDirectories(monthDir);
            Files.writeString(monthDir.resolve("_SUCCESS"), "", StandardCharsets.UTF_8);
            for (int day = 1; day <= 12; day++) {
                writeFile(root, 2026, month, day, format);
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/year=2026/month=*/**/*." + format;
        Map<String, Object> settings = new HashMap<>();
        settings.put("partition_detection", "hive");
        settings.putAll(extraSettings);
        return registerDataset(name, glob, settings);
    }

    /** {@link #registerTree(String, String, String)} behind a recursive glob. */
    private String registerTree(String name, String format) throws IOException {
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globSuffix = "/**/*." + format;
        return registerTree(name, format, globSuffix);
    }

    /**
     * Registers the 8-file {@code year/month/day} Hive tree for the given format ({@code csv} or {@code parquet}),
     * one single-row file per {@code (year, month, day)} triple, each row's {@code id} = {@link #idFor}, behind
     * {@code globSuffix} appended to the directory URI. Returns the registered dataset name.
     */
    private String registerTree(String name, String format, String globSuffix) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeFile(root, year, month, day, format);
                }
            }
        }
        return registerDataset(name, StoragePath.fileUri(root) + globSuffix, Map.of("partition_detection", "hive"));
    }

    /**
     * Registers a single-dimension {@code region=<STR>} Hive tree with three single-row files ({@code US}, {@code EU},
     * {@code AP}). The names are case-distinct so they don't collapse on a case-insensitive filesystem (macOS APFS),
     * while a separate equality test ({@link #testCsvKeywordPartitionEqualityIsCaseSensitive}) pins byte-exact keyword
     * matching. Each file's {@code id} is a small int so {@code COUNT(*)} is well-defined. The partition column type is
     * KEYWORD, so its value rides as a Java String while the query literal is a BytesRef — the exact mismatch the
     * keyword-comparison fix addresses.
     */
    private String registerRegionTree(String name, String format) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int i = 0; i < REGIONS.length; i++) {
            // id == index into REGIONS, so US is 0 (US_ID), EU is 1, AP is 2. Pinning the value to the folder is what
            // lets the keyword tests assert *which* row came back, not merely how many.
            final int rowId = i;
            Path dir = root.resolve("region=" + REGIONS[i]);
            Files.createDirectories(dir);
            if (format.equals("csv")) {
                Files.writeString(dir.resolve("f.csv"), "id\n" + rowId + "\n", StandardCharsets.UTF_8);
            } else {
                writeParquet(dir.resolve("f.parquet"), "message test { required int32 id; }", 1, 1024, (g, i2) -> g.add("id", rowId));
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*." + format;
        return registerDataset(name, glob, Map.of("partition_detection", "hive"));
    }

    /**
     * The single {@code id} data value for the file at {@code (year, month, day)}: {@code YYYYMMDD} as an int, so it
     * is unique per file, orderable, and decodes the partition triple by eye (e.g. {@code 20250615}).
     */
    private static int idFor(int year, int month, int day) {
        return year * 10000 + month * 100 + day;
    }

    /** Zero-pads a one- or two-digit partition segment value to two digits (e.g. {@code 1 -> "01"}, {@code 15 -> "15"}). */
    private static String pad2(int v) {
        return v < 10 ? "0" + v : Integer.toString(v);
    }

    /** Writes {@code root/year=YYYY/month=MM/day=DD/f.<format>} carrying one row with a single {@code id} column. */
    private static void writeFile(Path root, int year, int month, int day, String format) throws IOException {
        Path dir = root.resolve("year=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
        Files.createDirectories(dir);
        writeRow(dir, idFor(year, month, day), format);
    }

    /** Writes {@code dir/f.<format>} carrying one row with a single {@code id} column. */
    private static void writeRow(Path dir, int id, String format) throws IOException {
        if (format.equals("csv")) {
            Files.writeString(dir.resolve("f.csv"), "id\n" + id + "\n", StandardCharsets.UTF_8);
        } else {
            // One row, one int32 id column. rowGroupSize 1024 keeps it a single row group -> one split.
            writeParquet(dir.resolve("f.parquet"), "message test { required int32 id; }", 1, 1024, (g, i) -> g.add("id", id));
        }
    }
}
