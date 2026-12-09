/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * MIN/MAX/COUNT_DISTINCT of hive partition columns, and COUNT(*) BY those columns, are answered from
 * the listing and footer row counts. A flat parquet file with the same values is the scan oracle.
 * An empty file and the hive null sentinel must not change the result, and a data filter scans only
 * the splits the footer cannot decide.
 */
public class ExternalParquetPartitionAggregateFoldIT extends AbstractExternalDataSourceIT {

    private static final String HIVE_SCHEMA = "message test { required int32 v; }";
    private static final String FLAT_SCHEMA = "message test { optional int32 month; optional binary service (UTF8); "
        + "optional binary dt (UTF8); required int32 v; }";

    private int fixtureSeq;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    public void testPartitionAggregatesMatchAScan() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Fixture fixture = writeFixture();

        assertFolded(
            fixture,
            "STATS min = MIN(month), max = MAX(month), d = COUNT_DISTINCT(month)",
            "integer month folds as 2 and 10, and the empty month=7 file is not a value"
        );
        assertFolded(fixture, "STATS min = MIN(dt), max = MAX(dt)", "the empty file's later date does not win MAX");
        assertFolded(fixture, "STATS d = COUNT_DISTINCT(service)", "the empty-only service is not a distinct value");
        assertFolded(fixture, "STATS c = COUNT(*) BY month, service", "row counts sum per partition, including the null month");
    }

    public void testDataFilterScansOnlyTheMixedFile() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Fixture fixture = writeFixture();
        String pipeline = "WHERE v > 0 | STATS c = COUNT(*) BY month";

        var request = syncEsqlQueryRequest("FROM " + fixture.hive + " | " + pipeline);
        request.profile(true);
        try (var response = run(request)) {
            assertThat(sortedRows(response), equalTo(rows(fixture.flat, pipeline)));
            assertThat("only the mixed file is scanned", splitsProcessed(response), equalTo(1));
            assertThat(response.documentsFound(), greaterThan(0L));
        }
    }

    public void testPartitionFilterDropsMisses() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        Fixture fixture = writeFixture();
        // month=2 is a miss. month=10 folds. The null month is undecidable, so that one file is scanned.
        String pipeline = "WHERE month > 2 | STATS c = COUNT(*) BY month";
        var request = syncEsqlQueryRequest("FROM " + fixture.hive + " | " + pipeline);
        request.profile(true);
        try (var response = run(request)) {
            assertThat(sortedRows(response), equalTo(rows(fixture.flat, pipeline)));
            assertThat("only the null month is scanned", splitsProcessed(response), equalTo(1));
            assertThat(response.documentsFound(), equalTo(4L));
        }
    }

    private void assertFolded(Fixture fixture, String pipeline, String reason) {
        var request = syncEsqlQueryRequest("FROM " + fixture.hive + " | " + pipeline);
        request.profile(true);
        try (var response = run(request)) {
            assertTrue(reason + ": no data-page scan", externalScanNodeNames(response).isEmpty());
            assertThat(reason, response.documentsFound(), equalTo(0L));
            assertThat(reason, sortedRows(response), equalTo(rows(fixture.flat, pipeline)));
        }
    }

    private List<List<Object>> rows(String dataset, String pipeline) {
        try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | " + pipeline))) {
            return sortedRows(response);
        }
    }

    private static int splitsProcessed(EsqlQueryResponse response) {
        int processed = 0;
        for (var status : externalScanStatuses(response)) {
            processed += status.splitsProcessed();
        }
        return processed;
    }

    private static List<List<Object>> sortedRows(EsqlQueryResponse response) {
        List<List<Object>> rows = new ArrayList<>();
        for (List<Object> row : getValuesList(response)) {
            List<Object> normalized = new ArrayList<>(row.size());
            for (Object value : row) {
                normalized.add(value instanceof Number number ? number.longValue() : value);
            }
            rows.add(normalized);
        }
        rows.sort(ExternalParquetPartitionAggregateFoldIT::compareRows);
        return rows;
    }

    private static int compareRows(List<Object> left, List<Object> right) {
        for (int i = 0; i < left.size(); i++) {
            int cmp = compare(left.get(i), right.get(i));
            if (cmp != 0) {
                return cmp;
            }
        }
        return 0;
    }

    private static int compare(Object left, Object right) {
        if (left == right) {
            return 0;
        }
        if (left == null) {
            return -1;
        }
        if (right == null) {
            return 1;
        }
        if (left instanceof Long l && right instanceof Long r) {
            return Long.compare(l, r);
        }
        return left.toString().compareTo(right.toString());
    }

    private Fixture writeFixture() throws Exception {
        Path root = createTempDir().resolve("partition_fold");
        Path hive = root.resolve("hive");
        writeHive(hive.resolve("month=2/service=api/dt=2024-01-02/a.parquet"), 3, 5);
        writeHive(hive.resolve("month=10/service=api/dt=2024-01-10/b.parquet"), 1, 5);
        writeHive(hive.resolve("month=2/service=web/dt=2024-01-02/c.parquet"), 2, 5);
        writeHive(hive.resolve("month=__HIVE_DEFAULT_PARTITION__/service=api/dt=2024-01-02/d.parquet"), 4, 5);
        writeHive(hive.resolve("month=7/service=gone/dt=2024-07-01/empty.parquet"), 0, 5);
        Path mixed = hive.resolve("month=10/service=batch/dt=2024-01-10/mix.parquet");
        Files.createDirectories(mixed.getParent());
        writeParquet(mixed, HIVE_SCHEMA, 4, 1024, (g, i) -> g.add("v", i < 2 ? -1 : 5));

        List<Object[]> flatRows = List.of(
            row(2, "api", "2024-01-02", 5),
            row(2, "api", "2024-01-02", 5),
            row(2, "api", "2024-01-02", 5),
            row(10, "api", "2024-01-10", 5),
            row(2, "web", "2024-01-02", 5),
            row(2, "web", "2024-01-02", 5),
            row(null, "api", "2024-01-02", 5),
            row(null, "api", "2024-01-02", 5),
            row(null, "api", "2024-01-02", 5),
            row(null, "api", "2024-01-02", 5),
            row(10, "batch", "2024-01-10", -1),
            row(10, "batch", "2024-01-10", -1),
            row(10, "batch", "2024-01-10", 5),
            row(10, "batch", "2024-01-10", 5)
        );
        Path flat = root.resolve("flat.parquet");
        writeParquet(flat, FLAT_SCHEMA, flatRows.size(), 1024, (g, i) -> {
            Object[] values = flatRows.get(i);
            if (values[0] != null) {
                g.add("month", (Integer) values[0]);
            }
            g.add("service", (String) values[1]);
            g.add("dt", (String) values[2]);
            g.add("v", (Integer) values[3]);
        });

        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(hive) + "/**/*.parquet";
        String suffix = Integer.toString(fixtureSeq++);
        String hiveDataset = registerDataset("partition_fold_hive_" + suffix, glob, Map.of("partition_detection", "hive"));
        String flatDataset = registerDataset("partition_fold_flat_" + suffix, StoragePath.fileUri(flat), Map.of());
        return new Fixture(hiveDataset, flatDataset);
    }

    private static void writeHive(Path target, int rows, int value) throws Exception {
        Files.createDirectories(target.getParent());
        writeParquet(target, HIVE_SCHEMA, rows, 1024, (g, i) -> g.add("v", value));
    }

    private static Object[] row(Integer month, String service, String dt, int value) {
        return new Object[] { month, service, dt, value };
    }

    private record Fixture(String hive, String flat) {}
}
