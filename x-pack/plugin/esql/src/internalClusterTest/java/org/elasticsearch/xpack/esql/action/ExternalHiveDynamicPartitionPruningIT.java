/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Hive left + ES-index right: pins that an inlined {@code WHERE year IN (FROM index)} subquery
 * prunes Hive partition folders the same way a literal {@code year IN (2025)} does.
 *
 * <p>Not dataset × dataset subquery. The right side is an ES index of integer {@code year} values —
 * the same producer shape as {@code FromDatasetSubqueryIT.testInSubqueryMainDatasetSubqueryIndex}.
 * The static twin {@link ExternalHivePartitionPruningIT} already owns literal {@code year IN (2025)}.
 *
 * <p>Fixture matches that static IT: eight single-row CSV files under
 * {@code year=YYYY/month=MM/day=DD}, years {@code {2024,2025}} × months {@code {01,06}} × days
 * {@code {01,15}}. Each file's {@code id} is {@code YYYYMMDD}.
 */
public class ExternalHiveDynamicPartitionPruningIT extends AbstractExternalDataSourceIT {

    private static final int[] YEARS = { 2024, 2025 };
    private static final int[] MONTHS = { 1, 6 };
    private static final int[] DAYS = { 1, 15 };
    private static final int TOTAL_FILES = 8;

    private final List<String> createdIndices = new ArrayList<>();

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    @Before
    public void requireInSubquery() {
        assumeTrue("Requires WHERE IN subquery support", EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITHOUT_VIEW.isEnabled());
        // Once per test. assertPrune runs projection and STATS back to back; checking membership
        // inside runPruned would repeat the spin-up on the second call.
        internalCluster().ensureAtLeastNumDataNodes(2);
    }

    @After
    public void deleteCreatedIndices() {
        for (String index : createdIndices) {
            try {
                client().admin().indices().prepareDelete(index).get();
            } catch (Exception e) {
                logger.warn("index cleanup [{}] failed", index, e);
            }
        }
        createdIndices.clear();
    }

    public void testSemiPrune() throws Exception {
        String dataset = registerTree("csv_semi");
        createYearIndex("wanted_years", 2025);

        assertPrune(dataset, "WHERE year IN (FROM wanted_years | KEEP year)", 4, idsWhere(y -> y == 2025));
    }

    /**
     * Aliased partition column: {@code EVAL y = year | WHERE y IN (FROM wanted_years)} leaves the substituted
     * {@code Filter(y IN (...))} above {@code Project(year AS y)} until the coordinator runs
     * {@code postSubstitutionFilterPushdown()}. Without that pass, coordinator discovery cannot bind {@code y}
     * by {@code NameId} to the Hive {@code year} partition and opens all 8 files even though the worker returns
     * only the 4 rows from 2025.
     */
    public void testAliasedPartitionColumnSemiPrune() throws Exception {
        String dataset = registerTree("csv_semi_aliased");
        createYearIndex("wanted_years", 2025);

        assertPrune(dataset, "EVAL y = year | WHERE y IN (FROM wanted_years | KEEP year)", 4, idsWhere(y -> y == 2025));
    }

    /**
     * Stacked aliases across multiple {@code EVAL}s converge in a single {@code postSubstitutionFilterPushdown()}
     * invocation so the substituted {@code In} filter reaches the Hive scan.
     */
    public void testStackedAliasSemiPrune() throws Exception {
        String dataset = registerTree("csv_semi_stacked_alias");
        createYearIndex("wanted_years", 2025);

        assertPrune(dataset, "EVAL a = year | EVAL b = a | WHERE b IN (FROM wanted_years | KEEP year)", 4, idsWhere(y -> y == 2025));
    }

    /**
     * Two sibling {@code IN} subqueries over aliased partition columns combine and push both predicates down to
     * Hive discovery in one post-substitution pass.
     */
    public void testTwoSubqueriesAliasedSemiPrune() throws Exception {
        String dataset = registerTree("csv_semi_two_subqueries");
        createYearIndex("wanted_years", 2025);
        createIntegerFieldIndex("wanted_months", "month", 6);

        assertPrune(
            dataset,
            "EVAL y = year, m = month | WHERE y IN (FROM wanted_years | KEEP year) AND m IN (FROM wanted_months | KEEP month)",
            2,
            idsWhere((y, m, d) -> y == 2025 && m == 6)
        );
    }

    /**
     * A nested intermediate subplan whose own {@code IN} subquery already completed runs
     * {@code postSubstitutionFilterPushdown()} once it becomes runnable, so the intermediate Hive scan prunes too.
     */
    public void testNestedIntermediateSubPlanAliasedSemiPrune() throws Exception {
        String dataset = registerTree("csv_semi_nested_subplan");
        createYearIndex("wanted_years", 2025);
        createIntegerFieldIndex("wanted_ids", "id", 20240101, 20250101, 20250615);

        String query = "FROM wanted_ids | WHERE id IN (FROM "
            + dataset
            + " | EVAL y = year | WHERE y IN (FROM wanted_years | KEEP year) | KEEP id) | SORT id ASC";
        var request = syncEsqlQueryRequest(query);
        request.pragmas(roundRobin());
        request.acceptedPragmaRisks(true);
        request.profile(true);
        try (var response = run(request, TIMEOUT)) {
            assertThat(response.getExecutionInfo().queryProfile().filesScanned(), equalTo(4));
            assertThat(splitsProcessed(response), equalTo(4));
            List<Long> actualIds = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
            assertThat(actualIds, equalTo(List.of(20250101L, 20250615L)));
        }
    }

    /**
     * Read errors and warnings apply only to files the query actually reads (the same rule literal partition
     * filters follow). A structurally malformed CSV record well past {@code schema_sample_size} in an excluded
     * {@code year=2024} file must neither emit a warning under {@code skip_row} nor fail under {@code fail_fast}
     * when dynamic pruning skips that partition.
     */
    public void testExcludedPartitionMalformedCsvPastSchemaInference() throws Exception {
        Path root = createTempDir().resolve("csv_pruned_malformed");
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    Path dir = root.resolve("year=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
                    Files.createDirectories(dir);
                    StringBuilder csv = new StringBuilder("id,tag\n");
                    if (year == 2024 && month == 1 && day == 1) {
                        // Well past schema_sample_size=5, followed by a structurally malformed short record.
                        for (int i = 0; i < 50; i++) {
                            csv.append(idFor(year, month, day)).append(",ok\n");
                        }
                        csv.append(idFor(year, month, day)).append('\n');
                    } else {
                        csv.append(idFor(year, month, day)).append(",ok\n");
                    }
                    Files.writeString(dir.resolve("f.csv"), csv.toString(), StandardCharsets.UTF_8);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        String skipDataset = registerDataset(
            "csv_pruned_malformed_skip",
            glob,
            Map.of("partition_detection", "hive", "schema_sample_size", 5, "error_mode", "skip_row", "max_errors", 10)
        );
        String failDataset = registerDataset(
            "csv_pruned_malformed_fail",
            glob,
            Map.of("partition_detection", "hive", "schema_sample_size", 5, "error_mode", "fail_fast")
        );
        createYearIndex("wanted_years", 2025);

        // Baseline control: reading the 2024 partition directly hits the malformed row past schema inference.
        CapturedResult baselineSkip = runAndCapture("FROM " + skipDataset + " | WHERE year == 2024 | STATS c = COUNT(*)", roundRobin());
        assertThat(baselineSkip.warnings(), hasItem(containsString("missing trailing fields")));
        Exception baselineFailure = expectThrows(
            Exception.class,
            () -> run(syncEsqlQueryRequest("FROM " + failDataset + " | WHERE year == 2024 | STATS c = COUNT(*)"), TIMEOUT).close()
        );
        assertThat(ExceptionsHelper.stackTrace(baselineFailure), containsString("missing trailing fields"));

        List<Long> expected2025 = idsWhere(y -> y == 2025);
        CapturedResult skipResult = runAndCapture(
            "FROM " + skipDataset + " | EVAL y = year | WHERE y IN (FROM wanted_years | KEEP year) | KEEP id | SORT id ASC | LIMIT 100",
            roundRobin()
        );
        List<Long> skipIds = skipResult.rows().stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat(skipIds, equalTo(expected2025));
        assertThat(
            "excluded partition file must not emit read warnings",
            skipResult.warnings(),
            not(hasItem(containsString("missing trailing fields")))
        );
        assertThat(
            "excluded partition file must not emit skip warnings",
            skipResult.warnings(),
            not(hasItem(containsString("cannot be read")))
        );
        assertThat("excluded partition file must not be named in warnings", skipResult.warnings(), not(hasItem(containsString("f.csv"))));
        assertThat(skipResult.filesScanned(), equalTo(4));
        assertThat(skipResult.splitsProcessed(), equalTo(4));

        var failRequest = syncEsqlQueryRequest(
            "FROM " + failDataset + " | EVAL y = year | WHERE y IN (FROM wanted_years | KEEP year) | KEEP id | SORT id ASC | LIMIT 100"
        );
        failRequest.pragmas(roundRobin());
        failRequest.acceptedPragmaRisks(true);
        failRequest.profile(true);
        try (var response = run(failRequest, TIMEOUT)) {
            List<Long> actualIds = getValuesList(response).stream().map(row -> ((Number) row.get(0)).longValue()).toList();
            assertThat(actualIds, equalTo(expected2025));
            assertThat(response.getExecutionInfo().queryProfile().filesScanned(), equalTo(4));
            assertThat(splitsProcessed(response), equalTo(4));
        }
    }

    public void testSemiBothYearsScansAll() throws Exception {
        String dataset = registerTree("csv_semi_both");
        createYearIndex("wanted_years", 2024, 2025);

        assertPrune(dataset, "WHERE year IN (FROM wanted_years | KEEP year)", TOTAL_FILES, idsWhere(y -> y == 2024 || y == 2025));
    }

    /**
     * {@code testSemiBothYearsScansAll} lists both folder years, so that IN list drops nothing.
     * A second value that matches no folder must still drop {@code year=2024}.
     */
    public void testSemiPartialInListPrunes() throws Exception {
        String dataset = registerTree("csv_semi_partial");
        createYearIndex("wanted_years", 2025, 2099);

        assertPrune(dataset, "WHERE year IN (FROM wanted_years | KEEP year)", 4, idsWhere(y -> y == 2025));
    }

    public void testAntiPrune() throws Exception {
        String dataset = registerTree("csv_anti");
        createYearIndex("wanted_years", 2025);

        assertPrune(dataset, "WHERE year NOT IN (FROM wanted_years | KEEP year)", 4, idsWhere(y -> y == 2024));
    }

    /**
     * Every right value is NULL. SEMI short-circuits to an empty {@code LocalRelation}
     * ({@link org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin#buildShortCircuitPlan}),
     * same observable as empty IN: no Hive scan.
     */
    public void testSemiNullRightIsEmpty() throws Exception {
        String dataset = registerTree("csv_semi_null");
        createIntegerFieldIndex("wanted_years", "year", true);

        assertPrune(dataset, "WHERE year IN (FROM wanted_years | KEEP year)", 0, List.of());
    }

    /**
     * Any NULL on the right makes {@code NOT IN} unknown for every left row, even when a non-null year is
     * also present. ANTI short-circuits to empty; it must not return the 2024 complement of 2025.
     */
    public void testAntiNullRightIsEmpty() throws Exception {
        String dataset = registerTree("csv_anti_null");
        createIntegerFieldIndex("wanted_years", "year", true, 2025);

        assertPrune(dataset, "WHERE year NOT IN (FROM wanted_years | KEEP year)", 0, List.of());
    }

    /**
     * Folders are {@code month=06}. The index supplies integer {@code 6}. The padded spelling must still
     * match and drop {@code month=01}.
     */
    public void testMonthIntegerMatchesZeroPaddedFolder() throws Exception {
        String dataset = registerTree("csv_month_pad");
        createIntegerFieldIndex("wanted_months", "month", 6);

        assertPrune(dataset, "WHERE month IN (FROM wanted_months | KEEP month)", 4, idsWhere((y, m, d) -> m == 6));
    }

    /**
     * Empty IN is not L1. {@code SemiJoin.buildEmptyRightSidePlan} replaces the left with an empty
     * {@code LocalRelation}, so the Hive relation never runs. Pin {@code filesScanned() == 0}.
     */
    public void testEmptySemiIsLocalRelationNotL1() throws Exception {
        String dataset = registerTree("csv_empty_semi");
        createYearIndex("wanted_years");

        assertPrune(dataset, "WHERE year IN (FROM wanted_years | KEEP year)", 0, List.of());
    }

    /**
     * Today's contract, not a goal: forcing the hash-join path via
     * {@code in_subquery_hash_join_threshold=0} resets the pruning seed at {@code Join} (not
     * row-preserving), so the query full-scans all 8 files and still returns the four 2025 ids.
     */
    public void testHashJoinFailOpen() throws Exception {
        String dataset = registerTree("csv_hash_join");
        createYearIndex("wanted_years", 2025);

        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin")
                .put(QueryPragmas.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getKey(), 0)
                .build()
        );
        List<Long> expectedIds = idsWhere(y -> y == 2025);
        List<List<Object>> rows = runPruned(
            dataset,
            "WHERE year IN (FROM wanted_years | KEEP year) | KEEP id | SORT id ASC",
            TOTAL_FILES,
            pragmas
        );
        List<Long> actualIds = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat(actualIds, equalTo(expectedIds));
    }

    public void testDataColumnFailOpen() throws Exception {
        String dataset = registerTree("csv_data_col");
        createIdIndex("wanted_ids", 20250615);

        assertPrune(dataset, "WHERE id IN (FROM wanted_ids | KEEP id)", TOTAL_FILES, idsWhere((y, m, d) -> idFor(y, m, d) == 20250615));
    }

    /**
     * Projection path and STATS path. They lower differently; empty IN + STATS has crashed before,
     * and NOT IN / full-scan IN can disagree with the projection count the same way.
     */
    private void assertPrune(String dataset, String filterClause, int expectedFilesScanned, List<Long> expectedIds) {
        List<List<Object>> rows = runPruned(dataset, filterClause + " | KEEP id | SORT id ASC", expectedFilesScanned, roundRobin());
        List<Long> actualIds = rows.stream().map(row -> ((Number) row.get(0)).longValue()).toList();
        assertThat(
            "[" + filterClause + "] must return exactly the matching rows, dropping none and inventing none",
            actualIds,
            equalTo(expectedIds)
        );

        List<List<Object>> counted = runPruned(dataset, filterClause + " | STATS c = COUNT(*)", expectedFilesScanned, roundRobin());
        assertThat("expect a single count row", counted.size(), equalTo(1));
        assertThat(
            "[" + filterClause + "] the aggregate path must agree with the projection path",
            ((Number) counted.get(0).get(0)).longValue(),
            equalTo((long) expectedIds.size())
        );
    }

    private List<List<Object>> runPruned(String dataset, String tail, int expectedFilesScanned, QueryPragmas pragmas) {
        String query = "FROM " + dataset + " | " + tail;
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        try (var response = run(request, TIMEOUT)) {
            if (expectedFilesScanned > 0) {
                assertThat(
                    "external scan must run on a data node via the distributed fragment path",
                    externalScanNodeNames(response).size(),
                    greaterThanOrEqualTo(1)
                );
                assertThat(
                    "[" + tail + "] read-side splitsProcessed must match expected files",
                    splitsProcessed(response),
                    equalTo(expectedFilesScanned)
                );
                assertThat(
                    "[" + tail + "] read-side bytesRead must be positive",
                    externalScanStatuses(response).stream().mapToLong(AsyncExternalSourceOperator.Status::bytesRead).sum(),
                    greaterThan(0L)
                );
            } else {
                // Inverse of ExternalHivePartitionPruningIT.testZeroMatchPruneReadsNothing: L1 exhaustive
                // prune still starts a scan operator with 0 splits. Empty SEMI and a NULL short-circuit
                // replace the left with LocalRelation, so no Hive scan runs at all.
                assertThat("left replaced by LocalRelation; no Hive scan node", externalScanNodeNames(response), empty());
                assertThat(
                    "LocalRelation must not start an external scan (that would be L1 exhaustive prune)",
                    externalScanStatuses(response),
                    empty()
                );
            }

            var profile = response.getExecutionInfo().queryProfile();
            assertThat(
                "[" + tail + "] must scan exactly " + expectedFilesScanned + " of " + TOTAL_FILES + " files",
                profile.filesScanned(),
                equalTo(expectedFilesScanned)
            );
            return getValuesList(response);
        }
    }

    private static int splitsProcessed(EsqlQueryResponse response) {
        int processed = 0;
        for (var status : externalScanStatuses(response)) {
            processed += status.splitsProcessed();
        }
        return processed;
    }

    private record CapturedResult(List<List<Object>> rows, List<String> warnings, int filesScanned, int splitsProcessed) {}

    private CapturedResult runAndCapture(String query, QueryPragmas pragmas) throws Exception {
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        PlainActionFuture<CapturedResult> future = new PlainActionFuture<>();
        client(coordinator.getName()).execute(EsqlQueryAction.INSTANCE, request, future.map(response -> {
            ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator.getName())
                .getThreadPool()
                .getThreadContext();
            List<String> warnings = List.copyOf(threadContext.getResponseHeaders().getOrDefault("Warning", List.of()));
            return new CapturedResult(
                getValuesList(response),
                warnings,
                response.getExecutionInfo().queryProfile().filesScanned(),
                splitsProcessed(response)
            );
        }));
        return future.actionGet(30, TimeUnit.SECONDS);
    }

    private static QueryPragmas roundRobin() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
    }

    private void createYearIndex(String name, int... years) {
        createIntegerFieldIndex(name, "year", years);
    }

    private void createIdIndex(String name, int id) {
        createIntegerFieldIndex(name, "id", id);
    }

    private void createIntegerFieldIndex(String name, String field, int... values) {
        createIntegerFieldIndex(name, field, false, values);
    }

    /** {@code includeNull} indexes one document whose field is JSON null, so the subquery yields NULL. */
    private void createIntegerFieldIndex(String name, String field, boolean includeNull, int... values) {
        assertAcked(client().admin().indices().prepareCreate(name).setMapping(field, "type=integer"));
        createdIndices.add(name);
        for (int value : values) {
            client().prepareIndex(name).setSource(field, value).get();
        }
        if (includeNull) {
            client().prepareIndex(name).setSource("{\"" + field + "\":null}", XContentType.JSON).get();
        }
        client().admin().indices().prepareRefresh(name).get();
        ensureGreen(name);
    }

    private static List<Long> idsWhere(YearPredicate predicate) {
        return idsWhere((y, m, d) -> predicate.test(y));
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
    private interface YearPredicate {
        boolean test(int year);
    }

    @FunctionalInterface
    private interface PartitionPredicate {
        boolean test(int year, int month, int day);
    }

    private String registerTree(String name) throws IOException {
        Path root = createTempDir().resolve(name);
        for (int year : YEARS) {
            for (int month : MONTHS) {
                for (int day : DAYS) {
                    writeFile(root, year, month, day);
                }
            }
        }
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.csv";
        return registerDataset(name, glob, Map.of("partition_detection", "hive"));
    }

    private static int idFor(int year, int month, int day) {
        return year * 10000 + month * 100 + day;
    }

    private static String pad2(int v) {
        return v < 10 ? "0" + v : Integer.toString(v);
    }

    private static void writeFile(Path root, int year, int month, int day) throws IOException {
        Path dir = root.resolve("year=" + year).resolve("month=" + pad2(month)).resolve("day=" + pad2(day));
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("f.csv"), "id\n" + idFor(year, month, day) + "\n", StandardCharsets.UTF_8);
    }
}
