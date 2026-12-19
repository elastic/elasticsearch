/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * {@code NESTED_EXPAND} on three data nodes over one file of many row groups, cut into range splits by a small
 * {@code target_split_size}, next to several small files. Row {@code id} of the large file has {@code id % 4} elements, and
 * every row whose {@code id} is a multiple of 1000 has 3000, more than a batch.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 3)
public class ExternalParquetNestedExpandSplitIT extends AbstractExternalDataSourceIT {

    private static final String SCHEMA = """
        message m {
          required int64 id;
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

    private static final int LARGE_ROWS = 6000;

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

    private static int elements(long id) {
        return id >= 100_000 ? (int) (id % 3) + 1 : id % 1000 == 0 && id > 0 ? 3000 : (int) (id % 4);
    }

    public void testRangeSplitsOfOneFileOnSeveralNodes() throws Exception {
        Path dir = createTempDir().resolve("split");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("large.parquet"), SCHEMA, LARGE_ROWS, 8 * 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, elements(r));
        });
        List<Long> ids = new ArrayList<>();
        for (int r = 0; r < LARGE_ROWS; r++) {
            ids.add((long) r);
        }
        for (int f = 0; f < 4; f++) {
            long base = 100_000L + f * 100;
            writeParquet(dir.resolve("small-" + f + ".parquet"), SCHEMA, 20, 1024, (g, r) -> {
                g.add("id", base + r);
                addItems(g, base + r, elements(base + r));
            });
            for (int r = 0; r < 20; r++) {
                ids.add(base + r);
            }
        }
        String dataset = registerDataset("split", glob(dir), Map.of("target_split_size", "16kb"));
        String expand = "FROM " + dataset + " | NESTED_EXPAND items";

        // Rows, element rows and the sum of qty for each parent
        TreeMap<Long, List<Object>> byId = new TreeMap<>();
        long total = 0;
        for (long id : ids) {
            int n = elements(id);
            long sum = 0;
            for (int k = 0; k < n; k++) {
                sum += id * 10 + k;
            }
            byId.put(id, Arrays.asList((long) Math.max(n, 1), (long) n, n == 0 ? null : sum, id));
            total += Math.max(n, 1);
        }
        assertRows(
            expand + " | STATS c = COUNT(*), q = COUNT(items.qty), s = SUM(items.qty) BY id | SORT id | LIMIT 10000",
            new ArrayList<>(byId.values())
        );
        assertRows(expand + " | STATS c = COUNT(*)", List.of(List.of(total)));
        assertRows("FROM " + dataset + " | STATS c = COUNT(*)", List.of(List.of((long) ids.size())));

        // Top-N on the parent key, and on the parent key then an element field
        long last = ids.stream().max(Comparator.naturalOrder()).orElseThrow();
        assertThat(elements(last), equalTo(3));
        assertRows(
            expand + " | SORT id DESC, items.qty DESC | LIMIT 3 | KEEP id, items.qty",
            List.of(row(last, last * 10 + 2), row(last, last * 10 + 1), row(last, last * 10))
        );
        assertRows(expand + " | WHERE id < 100000 | SORT id DESC | LIMIT 3 | KEEP id", List.of(row(5999L), row(5999L), row(5999L)));
        assertRows(expand + " | SORT id, items.qty | LIMIT 3 | KEEP id, items.qty", List.of(row(0L, null), row(1L, 10L), row(2L, 20L)));

        // A long row with a limit inside it, read wherever its range split went. Rows 2999, 3000 and 3001 have 3, 3000 and 1
        // elements; row 3000's last qty is 30000 + 2999.
        assertRows(expand + " | WHERE id == 3000 | LIMIT 2500 | STATS c = COUNT(*)", List.of(List.of(2500L)));
        assertRows(
            expand + " | WHERE id >= 2999 AND id <= 3001 | STATS c = COUNT(*), mn = MIN(items.qty), mx = MAX(items.qty)",
            List.of(row(3004L, 29990L, 32999L))
        );
        for (int limit : new int[] { 1, 999, 3001, 12000 }) {
            assertRows(expand + " | LIMIT " + limit + " | STATS c = COUNT(*)", List.of(List.of(Math.min(limit, total))));
        }

        // The large file was cut into several splits and the scan ran on more than one node
        EsqlQueryRequest profiled = request(expand + " | STATS c = COUNT(*)");
        profiled.profile(true);
        try (var response = run(profiled, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(total))));
            int splits = externalScanStatuses(response).stream().mapToInt(s -> s.splitsTotal()).sum();
            assertThat("the large file must be cut into ranges", splits, greaterThan(5));
            assertThat("the scan must run on several data nodes", externalScanNodeNames(response).size(), greaterThanOrEqualTo(2));
        }
    }

    /** Adds {@code count} elements to {@code items}: element {@code k} has {@code sku = "s<k>"} and {@code qty = id * 10 + k}. */
    private static void addItems(Group group, long id, int count) {
        Group items = group.addGroup("items");
        for (int k = 0; k < count; k++) {
            items.addGroup("list").addGroup("element").append("sku", "s" + k).append("qty", id * 10 + k);
        }
    }

    private static String glob(Path dir) {
        String uri = StoragePath.fileUri(dir);
        return (uri.endsWith("/") ? uri : uri + "/") + "*.parquet";
    }

    /** A request that reads the dataset's files on every data node. */
    private static EsqlQueryRequest request(String query) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
        request.acceptedPragmaRisks(true);
        return request;
    }

    private void assertRows(String query, List<List<Object>> expected) {
        try (var response = run(request(query), TIMEOUT)) {
            assertThat(query, getValuesList(response), equalTo(expected));
        }
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }
}
