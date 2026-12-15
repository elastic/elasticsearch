/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;

/**
 * Queries over a {@code union_by_name} dataset whose files hold {@code x} as a number in one and a list of structs in the
 * other. The merged column is unsupported, so it reads as null for the rows of both files, and the files' other columns and
 * row counts are not affected.
 * <p>
 * Pinned to one data node: {@code file://} datasets are read from each data node's local filesystem.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class ExternalParquetUnionByNameKindConflictIT extends AbstractExternalDataSourceIT {

    private String dataset;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    @Before
    public void writeFixtureAndRegister() throws Exception {
        Path dir = createTempDir();
        writeParquet(dir.resolve("a.parquet"), "message a { required int64 id; optional int64 x; }", 3, 100, (g, i) -> {
            g.add("id", (long) i);
            g.add("x", 100L + i);
        });
        writeParquet(dir.resolve("b.parquet"), """
            message b {
              required int64 id;
              optional group x (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 ttl;
                  }
                }
              }
            }
            """, 3, 100, (g, i) -> {
            g.add("id", 10L + i);
            g.addGroup("x").addGroup("list").addGroup("element").add("ttl", (long) i);
        });
        // The reader follows the .parquet extension; the resolution must be explicit, see AbstractExternalDataSourceIT.
        dataset = registerDataset("kind_conflict", StoragePath.fileUri(dir) + "/*.parquet", Map.of("schema_resolution", "union_by_name"));
    }

    public void testConflictingColumnReadsAsNullBesideTheOthers() {
        assertRows(
            "FROM " + dataset + " | SORT id | KEEP id, x",
            List.of(row(0L, null), row(1L, null), row(2L, null), row(10L, null), row(11L, null), row(12L, null))
        );
    }

    /** With only that column asked for, the file that has it as a number has no column left to read, and keeps its rows. */
    public void testConflictingColumnAloneKeepsEveryRow() {
        try (var response = run("FROM " + dataset + " | KEEP x")) {
            assertThat(response.columns().get(0).outputType(), equalTo("unsupported"));
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(6));
            for (List<Object> row : rows) {
                assertNull(row.get(0));
            }
        }
    }

    public void testFilterOnAnotherColumn() {
        assertRows("FROM " + dataset + " | WHERE id >= 2 AND id <= 10 | SORT id | KEEP x, id", List.of(row(null, 2L), row(null, 10L)));
    }

    public void testCountsAreNotAffected() {
        assertRows("FROM " + dataset + " | STATS n = COUNT(*), m = MAX(id)", List.of(row(6L, 12L)));
    }

    /** The statistics of the file that has the column as a number count its values, but every row reads as null. */
    public void testStatisticsOfTheConflictingColumnAreNotUsed() {
        assertRows("FROM " + dataset + " | STATS c = COUNT(x), n = COUNT(*)", List.of(row(0L, 6L)));
        assertRows("FROM " + dataset + " | WHERE id >= 1 | STATS c = COUNT(x)", List.of(row(0L)));
        assertRows("FROM " + dataset + " | WHERE x IS NULL | STATS n = COUNT(*)", List.of(row(6L)));
        assertRows("FROM " + dataset + " | WHERE x IS NOT NULL | STATS n = COUNT(*)", List.of(row(0L)));
        assertRows("FROM " + dataset + " | STATS n = COUNT(*) WHERE x IS NULL", List.of(row(6L)));
    }

    /** A null check on the conflicting column must not skip the file that has it as a number. */
    public void testNullCheckOnTheConflictingColumnSkipsNoFile() {
        List<List<Object>> all = List.of(row(0L), row(1L), row(2L), row(10L), row(11L), row(12L));
        assertRows("FROM " + dataset + " | WHERE x IS NULL | SORT id | KEEP id", all);
        assertRows("FROM " + dataset + " | WHERE NOT (x IS NOT NULL) | SORT id | KEEP id", all);
        assertRows("FROM " + dataset + " | WHERE x IS NULL AND id >= 2 | SORT id | KEEP id", all.subList(2, 6));
        assertRows("FROM " + dataset + " | WHERE x IS NOT NULL | KEEP id", List.of());
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private void assertRows(String query, List<List<Object>> expected) {
        try (var response = run(query)) {
            assertThat(query, getValuesList(response), equalTo(expected));
        }
    }
}
