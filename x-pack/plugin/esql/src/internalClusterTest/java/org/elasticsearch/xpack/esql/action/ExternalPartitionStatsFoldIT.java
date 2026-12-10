/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.HivePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * COUNT/MIN/MAX over a hive-partitioned Parquet dataset fold from footers when the filter
 * names a partition column. A {@code SUM} twin forces a scan; the folded aggregates must match it.
 */
public class ExternalPartitionStatsFoldIT extends AbstractExternalDataSourceIT {

    private static final String DAY = "2026-12-01";
    private static final String OTHER = "2026-12-02";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    public void testPartitionFilterFoldsFromFooters() throws Exception {
        String dataset = registerTree();
        String folded = "FROM " + dataset + " | WHERE date == \"" + DAY + "\" | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts)";
        String scanned = "FROM "
            + dataset
            + " | WHERE date == \""
            + DAY
            + "\" | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts), s = SUM(id)";

        try (var footers = runProfiled(folded); var scan = runProfiled(scanned)) {
            List<Object> fromFooters = row(footers);
            List<Object> fromScan = row(scan);
            assertThat(((Number) fromFooters.get(0)).longValue(), equalTo(6L));
            assertThat(((Number) fromFooters.get(1)).longValue(), equalTo(10L));
            assertThat(((Number) fromFooters.get(2)).longValue(), equalTo(110L));
            assertThat(longs(fromFooters), equalTo(longs(fromScan.subList(0, 3))));
            assertNoDataRows(footers);
        }
    }

    public void testNullPartitionIsNullFoldsAndEqualityMissesIt() throws Exception {
        String dataset = registerTree();
        String folded = "FROM " + dataset + " | WHERE date IS NULL | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts)";
        try (var response = runProfiled(folded)) {
            List<Object> values = row(response);
            assertThat(((Number) values.get(0)).longValue(), equalTo(1L));
            assertThat(((Number) values.get(1)).longValue(), equalTo(90L));
            assertThat(((Number) values.get(2)).longValue(), equalTo(90L));
            assertNoDataRows(response);
        }
    }

    public void testMixedFilterFoldsMatchRowGroupsOnly() throws Exception {
        String dataset = registerTree();
        String where = "WHERE date == \"" + DAY + "\" AND ts > 50";
        String folded = "FROM " + dataset + " | " + where + " | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts)";
        String scanned = "FROM " + dataset + " | " + where + " | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts), s = SUM(id)";

        try (var foldedResponse = runProfiled(folded); var scannedResponse = runProfiled(scanned)) {
            List<Object> fromFold = row(foldedResponse);
            List<Object> fromScan = row(scannedResponse);
            // match.parquet (100, 110) folds; amb.parquet contributes 80; null timestamps do not pass.
            assertThat(((Number) fromFold.get(0)).longValue(), equalTo(3L));
            assertThat(((Number) fromFold.get(1)).longValue(), equalTo(80L));
            assertThat(((Number) fromFold.get(2)).longValue(), equalTo(110L));
            assertThat(longs(fromFold), equalTo(longs(fromScan.subList(0, 3))));
            long foldedRows = externalRows(foldedResponse);
            long scannedRows = externalRows(scannedResponse);
            assertThat(foldedRows, greaterThan(0L));
            assertThat(foldedRows, lessThan(scannedRows));
            assertThat(hasLocalSource(foldedResponse), equalTo(true));
        }
    }

    /**
     * {@code date == day OR ts > 1000} is not a partition-only predicate, so listing keeps the other-date
     * file and the hive default. The fold drops both (neither timestamp clears 1000) and answers the
     * day files from footers. The empty file has no row-group stats and is the only scan, emitting nothing.
     */
    public void testOrDropsFilesTheListerKeeps() throws Exception {
        String dataset = registerTree();
        String where = "WHERE date == \"" + DAY + "\" OR ts > 1000";
        String folded = "FROM " + dataset + " | " + where + " | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts)";
        String scanned = "FROM " + dataset + " | " + where + " | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts), s = SUM(id)";

        try (var foldedResponse = runProfiled(folded); var scannedResponse = runProfiled(scanned)) {
            List<Object> fromFold = row(foldedResponse);
            List<Object> fromScan = row(scannedResponse);
            assertThat(((Number) fromFold.get(0)).longValue(), equalTo(6L));
            assertThat(((Number) fromFold.get(1)).longValue(), equalTo(10L));
            assertThat(((Number) fromFold.get(2)).longValue(), equalTo(110L));
            assertThat(longs(fromFold), equalTo(longs(fromScan.subList(0, 3))));
            assertNoDataRows(foldedResponse);
            assertThat(externalRows(scannedResponse), greaterThan(0L));
        }
    }

    public void testUndecidablePartitionFunctionScans() throws Exception {
        String dataset = registerTree();
        String query = "FROM " + dataset + " | WHERE TO_LOWER(date) == \"" + DAY + "\" | STATS c = COUNT(*), lo = MIN(ts), hi = MAX(ts)";
        try (var response = runProfiled(query)) {
            List<Object> values = row(response);
            assertThat(((Number) values.get(0)).longValue(), equalTo(6L));
            assertThat(((Number) values.get(1)).longValue(), equalTo(10L));
            assertThat(((Number) values.get(2)).longValue(), equalTo(110L));
            assertThat(readsExternal(response), equalTo(true));
        }
    }

    private EsqlQueryResponse runProfiled(String query) {
        internalCluster().ensureAtLeastNumDataNodes(2);
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
        var request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        request.profile(true);
        return run(request);
    }

    private static List<Object> row(EsqlQueryResponse response) {
        List<List<Object>> rows = getValuesList(response);
        assertThat(rows.size(), equalTo(1));
        return rows.get(0);
    }

    private static List<Long> longs(List<Object> values) {
        return values.stream().map(v -> v == null ? null : ((Number) v).longValue()).toList();
    }

    /** Footer fold: a {@code LocalSource} answers the stats, and no external operator emits a data row. */
    private static void assertNoDataRows(EsqlQueryResponse response) {
        assertThat(externalRows(response), equalTo(0L));
        assertThat(hasLocalSource(response), equalTo(true));
    }

    private static long externalRows(EsqlQueryResponse response) {
        long rows = 0;
        var profile = response.profile();
        assertNotNull(profile);
        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                if (op.operator().startsWith("ExternalDataSource")) {
                    rows += op.rowsEmitted();
                }
            }
        }
        return rows;
    }

    private static boolean hasLocalSource(EsqlQueryResponse response) {
        var profile = response.profile();
        assertNotNull(profile);
        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                if (op.operator().startsWith("LocalSource")) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean readsExternal(EsqlQueryResponse response) {
        var profile = response.profile();
        assertNotNull(profile);
        for (var driver : profile.drivers()) {
            for (var op : driver.operators()) {
                if (op.operator().contains("External")) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code date=2026-12-01} holds a covering file, an overlapping file, an empty file and an all-null
     * {@code ts} file. {@code date=2026-12-02} and the hive default partition must not be counted by
     * {@code date == "2026-12-01"}.
     */
    private String registerTree() throws IOException {
        Path root = createTempDir().resolve("partition-stats");
        writeRows(root.resolve("date=" + DAY).resolve("match.parquet"), new long[] { 100, 110 }, new int[] { 1, 2 });
        writeRows(root.resolve("date=" + DAY).resolve("amb.parquet"), new long[] { 10, 80 }, new int[] { 3, 4 });
        writeRows(root.resolve("date=" + OTHER).resolve("other.parquet"), new long[] { 100 }, new int[] { 5 });
        writeRows(
            root.resolve("date=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION).resolve("default.parquet"),
            new long[] { 90 },
            new int[] { 6 }
        );
        Path day = root.resolve("date=" + DAY);
        Files.createDirectories(day);
        writeParquet(day.resolve("empty.parquet"), "message m { required int32 id; required int64 ts; }", 0, 1024, (g, i) -> {});
        writeParquet(
            day.resolve("nulls.parquet"),
            "message m { required int32 id; optional int64 ts; }",
            2,
            1024,
            (g, i) -> g.add("id", 7 + i)
        );
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.parquet";
        return registerDataset("partition_stats", glob, Map.of("partition_detection", "hive"));
    }

    private static void writeRows(Path target, long[] ts, int[] ids) throws IOException {
        Files.createDirectories(target.getParent());
        writeParquet(target, "message m { required int32 id; required int64 ts; }", ts.length, 1024, (g, i) -> {
            g.add("id", ids[i]);
            g.add("ts", ts[i]);
        });
    }
}
