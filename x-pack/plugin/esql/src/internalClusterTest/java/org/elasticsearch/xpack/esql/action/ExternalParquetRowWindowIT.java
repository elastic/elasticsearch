/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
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

/**
 * A pruned scan that leaves fewer row groups than drivers cuts each into row windows. The windows of a group must
 * count its rows once, also for a file that projects no column and is read by the count-only iterator.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1)
public class ExternalParquetRowWindowIT extends AbstractExternalDataSourceIT {

    private static final int ROWS = 40_000;
    private static final int ONE_GROUP = 64 * 1024 * 1024;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    /**
     * {@code b.parquet} has no {@code x}. Under {@code union_by_name} its projection is empty and the residual filter
     * keeps every row, so each of its windows goes through the count-only iterator.
     */
    public void testUnionByNameCountOnlyWindows() throws Exception {
        String dataset = registerDataset("row_windows", writeFiles(), Map.of("schema_resolution", "union_by_name"));
        assertThat("each group is cut in two", countHundredPlusB(dataset), equalTo(4));
    }

    /** A {@code max_errors} budget is charged per split, so a budgeted read keeps each group whole. */
    public void testErrorBudgetKeepsGroupsWhole() throws Exception {
        String dataset = registerDataset(
            "row_windows_budget",
            writeFiles(),
            Map.of("schema_resolution", "union_by_name", "error_mode", "skip_row", "max_errors", 1)
        );
        assertThat(countHundredPlusB(dataset), equalTo(2));
    }

    private String writeFiles() throws IOException {
        Path dir = createTempDir().resolve("row_windows");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("a.parquet"), "message test { required int64 x; required int64 y; }", ROWS, ONE_GROUP, (g, row) -> {
            g.add("x", (long) row);
            g.add("y", (long) row);
        });
        writeParquet(dir.resolve("b.parquet"), "message test { required int64 y; }", ROWS, ONE_GROUP, (g, row) -> g.add("y", (long) row));
        return StoragePath.fileUri(dir) + "/*.parquet";
    }

    /** Asserts the count (100 rows of {@code a} plus all of {@code b}) and returns the number of splits scanned. */
    private int countHundredPlusB(String dataset) {
        String query = "FROM " + dataset + " | WHERE COALESCE(x, 0) < 100 | STATS c = COUNT(*)";
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 8).build());
        EsqlQueryRequest request = syncEsqlQueryRequest(query).pragmas(pragmas).acceptedPragmaRisks(true);
        request.profile(true);
        try (EsqlQueryResponse response = run(request, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS + 100))));
            return response.getExecutionInfo().queryProfile().splitsScanned();
        }
    }
}
