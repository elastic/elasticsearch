/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetReaderStatus;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

/**
 * {@code NESTED_EXPAND} over a real Parquet file: the commands it refuses before it, the plan a data node runs, and the row
 * groups a condition on a parent column still skips. The file has 2000 rows sorted by {@code id}, in row groups of about 100
 * rows, and row {@code id} has {@code id % 3} elements.
 */
public class ExternalParquetNestedExpandPlanIT extends AbstractExternalDataSourceIT {

    private static final String SCHEMA = """
        message m {
          required int64 id;
          optional binary name (UTF8);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary sku (UTF8);
                optional int64 qty;
              }
            }
          }
        }
        """;

    private static final int ROWS = 2000;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
    }

    private String registerSorted(String name) throws IOException {
        Path file = writeParquet(createTempDir().resolve(name + ".parquet"), SCHEMA, ROWS, 1, (g, r) -> {
            g.add("id", (long) r);
            g.add("name", "n" + r);
            Group items = g.addGroup("items");
            for (int k = 0; k < r % 3; k++) {
                items.addGroup("list").addGroup("element").append("sku", "s" + k).append("qty", r * 10L + k);
            }
        });
        return registerDataset(name, StoragePath.fileUri(file), Map.of());
    }

    /** Commands the expansion of a dataset cannot run after, each refused with a message that names it. */
    public void testCommandsRefusedBeforeTheExpansion() throws Exception {
        String ds = registerSorted("refused");
        assertRefused("FROM " + ds + " | SORT id | NESTED_EXPAND items", "[SORT id] cannot run before [NESTED_EXPAND items] on a dataset");
        assertRefused("FROM " + ds + " | SORT id | LIMIT 2 | NESTED_EXPAND items", "cannot run before [NESTED_EXPAND items] on a dataset");
        assertRefused(
            "FROM " + ds + " | MV_EXPAND name | NESTED_EXPAND items",
            "[MV_EXPAND name] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused(
            "FROM " + ds + " | SAMPLE 0.5 | NESTED_EXPAND items",
            "[SAMPLE 0.5] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused("FROM " + ds + " | STATS c = COUNT(*) BY id | NESTED_EXPAND items", "Unknown column [items]");
        assertRefused("FROM " + ds + " | NESTED_EXPAND items | KEEP items", "Unknown column [items]");
        assertRefused("FROM " + ds + " | KEEP id | NESTED_EXPAND items", "Unknown column [items]");
    }

    /**
     * The plan a data node runs, read from the profile: the scan expands the list itself and takes the limit, and no
     * separate expansion is left above it. EXPLAIN of a dataset query reports only the coordinator's plans, so it cannot
     * show this.
     */
    public void testTheScanExpandsTheList() throws Exception {
        String ds = registerSorted("profiled");
        String limit = localPlans("FROM " + ds + " | NESTED_EXPAND items | LIMIT 5", 5);
        assertThat(limit, containsString("[expand=items]"));
        assertThat(limit, containsString("[limit=5]"));
        assertThat(limit, not(containsString("NestedExpandExec")));

        String parentFilter = localPlans("FROM " + ds + " | NESTED_EXPAND items | WHERE id >= 1990 | KEEP id, items.qty", 13);
        assertThat(parentFilter, containsString("[expand=items]"));
        assertThat(parentFilter, not(containsString("NestedExpandExec")));

        String count = localPlans("FROM " + ds + " | NESTED_EXPAND items | STATS c = COUNT(*)", 1);
        assertThat(count, containsString("[expand=items]"));
        assertThat(count, not(containsString("[matchInitial]")));
    }

    /**
     * A condition on {@code id} reads the same row groups and splits with the expansion as without it: the expansion reads
     * every page of a row group it keeps, but not a row group the statistics rule out.
     */
    public void testAParentConditionSkipsTheSameRowGroups() throws Exception {
        String ds = registerSorted("pruned");
        // Rows 1500..1999: each gives max(id % 3, 1) rows
        long expanded = 0;
        for (int r = 1500; r < ROWS; r++) {
            expanded += Math.max(r % 3, 1);
        }
        // Row r is named "n" + r: 10 names of 2 characters, 90 of 3, 900 of 4 and 1000 of 5, the last from n1000 on
        long[] all = rowGroups("FROM " + ds + " | STATS s = SUM(LENGTH(name))", List.of(10L * 2 + 90L * 3 + 900L * 4 + 1000L * 5));
        long[] without = rowGroups("FROM " + ds + " | WHERE id >= 1500 | STATS s = SUM(LENGTH(name))", List.of(2500L));
        logger.info("row groups kept, looked at and splits: all {}, with a condition {}", Arrays.toString(all), Arrays.toString(without));
        // Each row group is a split of its own, and the splits the statistics rule out are not scanned
        assertThat("the condition scans fewer splits than the whole file", without[2], lessThan(all[2]));
        for (String query : List.of(
            "FROM " + ds + " | WHERE id >= 1500 | NESTED_EXPAND items | STATS c = COUNT(*), s = SUM(LENGTH(name))",
            "FROM " + ds + " | NESTED_EXPAND items | WHERE id >= 1500 | STATS c = COUNT(*), s = SUM(LENGTH(name))"
        )) {
            long[] with = rowGroups(query, List.of(expanded, expanded * 5));
            assertThat(query + ": row groups kept, looked at and splits", with, equalTo(without));
        }
    }

    /**
     * Runs {@code query} with a profile, asserts its one row, and gives the row groups kept and looked at, summed over every
     * scan, and the splits scanned.
     */
    private long[] rowGroups(String query, List<Object> expectedRow) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (var response = run(request)) {
            assertThat(query, getValuesList(response), equalTo(List.of(expectedRow)));
            long kept = 0;
            long total = 0;
            for (var driver : response.profile().drivers()) {
                for (var op : driver.operators()) {
                    if (op.status() instanceof AsyncExternalSourceOperator.Status s
                        && s.formatReader() instanceof ParquetReaderStatus parquet) {
                        kept += parquet.rowGroupsKept();
                        total += parquet.rowGroupsTotal();
                    }
                }
            }
            return new long[] { kept, total, response.getExecutionInfo().queryProfile().splitsScanned() };
        }
    }

    /** Runs {@code query} with a profile, asserts how many rows it returns, and gives every plan in the profile. */
    private String localPlans(String query, int expectedRows) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (var response = run(request)) {
            assertThat(query, getValuesList(response).size(), equalTo(expectedRows));
            return response.profile().plans().stream().map(p -> p.description() + ": " + p.planTree()).collect(Collectors.joining("\n"));
        }
    }

    private void assertRefused(String query, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> run(syncEsqlQueryRequest(query)).close());
        assertThat(query, e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }
}
