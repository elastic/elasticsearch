/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;

/**
 * {@code NESTED_EXPAND} over datasets whose files disagree, and under each error mode. A limit is counted in rows of the
 * expansion, so it must still be met when the rows of a file are dropped or give no elements.
 */
public class ExternalParquetNestedExpandFilesIT extends AbstractExternalDataSourceIT {

    private static final String ITEMS = """
        optional group items (LIST) {
          repeated group list {
            optional group element {
              optional binary sku (UTF8);
              optional int64 qty;
            }
          }
        }
        """;

    private static final String WITH_ITEMS = "message m { required int64 id; optional binary name (UTF8); " + ITEMS + " }";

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

    /**
     * Every row of the first file has a {@code name} that the declared {@code long} cannot read, and three elements. Under
     * {@code skip_row} those rows and their elements are dropped, and the limit is met from the next files, whose rows have two
     * elements each. A row is dropped only when its {@code name} is read, so every query reads it.
     */
    public void testSkipRowWithALimitWhenTheFirstFileIsAllDropped() throws Exception {
        Path dir = createTempDir().resolve("skip_first");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 5, 1024, (g, r) -> {
            g.add("id", (long) r);
            g.add("name", "x");
            addItems(g, r, 3);
        });
        List<List<Object>> good = new ArrayList<>();
        for (int f = 1; f < 3; f++) {
            int base = f * 100;
            writeParquet(dir.resolve("part-" + f + ".parquet"), WITH_ITEMS, 5, 1024, (g, r) -> {
                g.add("id", (long) base + r);
                g.add("name", String.valueOf(base + r));
                addItems(g, base + r, 2);
            });
            for (int r = 0; r < 5; r++) {
                long id = base + r;
                good.add(row(id, id, id * 10));
                good.add(row(id, id, id * 10 + 1));
            }
        }
        String dataset = registerNonStrictDataset(
            "skip_first",
            glob(dir),
            nameAsLong(),
            Map.of("error_mode", "skip_row", "schema_resolution", "first_file_wins", "file_sort_by", "name")
        );
        String expand = "FROM " + dataset + " | NESTED_EXPAND items";
        assertRows("FROM " + dataset + " | STATS n = COUNT(name)", List.of(List.of(10L)));
        assertRows(expand + " | STATS c = COUNT(*), n = COUNT(name)", List.of(row(20L, 20L)));
        assertRows(expand + " | STATS c = COUNT(*) BY id, name | STATS parents = COUNT(*)", List.of(List.of(10L)));
        for (int limit : new int[] { 1, 5, 10, 15, 20, 25 }) {
            long expected = Math.min(limit, 20);
            assertRows(expand + " | LIMIT " + limit + " | STATS c = COUNT(*), n = COUNT(name)", List.of(row(expected, expected)));
            List<List<Object>> rows = rows(expand + " | LIMIT " + limit + " | KEEP id, name, items.qty");
            assertThat("limit " + limit, rows, hasSize((int) expected));
            assertThat("limit " + limit, rows, everyItem(in(good)));
        }
        assertRows(expand + " | SORT id, items.qty | LIMIT 3 | KEEP id, name, items.qty", good.subList(0, 3));
        assertRows(
            "FROM " + dataset + " | LIMIT 5 | NESTED_EXPAND items | LIMIT 5 | STATS c = COUNT(*), n = COUNT(name)",
            List.of(row(5L, 5L))
        );
        assertRows(expand + " | WHERE items.qty > 0 | LIMIT 7 | STATS c = COUNT(*), n = COUNT(name)", List.of(row(7L, 7L)));
    }

    /**
     * The first file gives the dataset an unsigned {@code qty}. Every element of every row of the next 40 files has a negative
     * {@code qty}, which an unsigned long cannot hold, so under {@code skip_row} each of those rows gives no row at all, though
     * no column outside the list fails. The limit is met from the first and last files, whose rows have two elements each. The
     * dropped rows are spread over more files than split discovery plans at once, so a discovery that counted them towards
     * the limit would stop before the last file.
     */
    public void testSkipRowWithALimitWhenEveryElementOfAFileIsDropped() throws Exception {
        Path dir = createTempDir().resolve("skip_elements");
        Files.createDirectories(dir);
        int badFiles = 40;
        int badRows = 10;
        List<String> good = new ArrayList<>();
        writeQuantities(dir.resolve("part-00.parquet"), true, 0, 1, good);
        for (int f = 1; f <= badFiles; f++) {
            writeQuantities(dir.resolve(String.format(Locale.ROOT, "part-%02d.parquet", f)), false, f * 100L, badRows, null);
        }
        writeQuantities(dir.resolve("part-99.parquet"), true, 10_000, 5, good);
        String dataset = registerDataset(
            "skip_elements",
            glob(dir),
            Map.of("error_mode", "skip_row", "schema_resolution", "first_file_wins", "file_sort_by", "name")
        );
        String expand = "FROM " + dataset + " | NESTED_EXPAND items";
        // The limits run first: a query that reads every file caches its splits, and discovery skips no file it has cached
        for (int limit : new int[] { 1, 2, 3, 5, 11, 12, 13, badFiles * badRows, 1000 }) {
            int expected = Math.min(limit, good.size());
            for (String query : List.of(
                expand + " | KEEP id, items.qty | LIMIT " + limit,
                "FROM " + dataset + " | WHERE id >= 0 | NESTED_EXPAND items | KEEP id, items.qty | LIMIT " + limit
            )) {
                List<String> rows = rows(query).stream().map(r -> r.get(0) + ":" + r.get(1)).toList();
                assertThat(query, rows, hasSize(expected));
                assertThat(query, rows, everyItem(in(good)));
            }
        }
        assertRows(expand + " | STATS c = COUNT(*), q = COUNT(items.qty)", List.of(row(12L, 12L)));
        assertRows("FROM " + dataset + " | STATS c = COUNT(*)", List.of(List.of(6L + badFiles * badRows)));
    }

    /**
     * Writes {@code rows} rows from id {@code base}, each with two elements. An unsigned file has {@code qty = id * 10 + k},
     * a signed one {@code qty = -1 - k}. Adds each element of an unsigned file to {@code good} as {@code "id:qty"}.
     */
    private static void writeQuantities(Path file, boolean unsigned, long base, int rows, @Nullable List<String> good) throws Exception {
        String qty = unsigned ? "optional int64 qty (UINT_64);" : "optional int64 qty;";
        String schema = "message m { required int64 id; optional group items (LIST) { repeated group list { optional group element { "
            + qty
            + " } } } }";
        writeParquet(file, schema, rows, 1024, (g, r) -> {
            long id = base + r;
            g.add("id", id);
            Group items = g.addGroup("items");
            for (int k = 0; k < 2; k++) {
                items.addGroup("list").addGroup("element").append("qty", unsigned ? id * 10 + k : -1L - k);
            }
        });
        if (good != null) {
            for (int r = 0; r < rows; r++) {
                long id = base + r;
                good.add(id + ":" + (id * 10));
                good.add(id + ":" + (id * 10 + 1));
            }
        }
    }

    /**
     * One file: the first 100 rows cannot be read and have up to 3000 elements each, so the dropped elements go over many
     * batches; the last 10 rows can and have two elements each.
     */
    public void testSkipRowWithALimitWhenTheFirstRowsOfAFileAreDropped() throws Exception {
        Path file = writeParquet(createTempDir().resolve("skip_rows.parquet"), WITH_ITEMS, 110, 64 * 1024, (g, r) -> {
            g.add("id", (long) r);
            boolean bad = r < 100;
            g.add("name", bad ? "x" + r : String.valueOf(r));
            addItems(g, r, bad ? (r * 37) % 3000 : 2);
        });
        String dataset = registerNonStrictDataset("skip_rows", StoragePath.fileUri(file), nameAsLong(), Map.of("error_mode", "skip_row"));
        String expand = "FROM " + dataset + " | NESTED_EXPAND items";
        assertRows("FROM " + dataset + " | STATS n = COUNT(name), mn = MIN(id)", List.of(row(10L, 100L)));
        assertRows(expand + " | STATS c = COUNT(*), n = COUNT(name), mn = MIN(id)", List.of(row(20L, 20L, 100L)));
        for (int limit : new int[] { 1, 15, 20, 21 }) {
            long expected = Math.min(limit, 20);
            assertRows(
                expand + " | LIMIT " + limit + " | STATS c = COUNT(*), n = COUNT(name), mn = MIN(id)",
                List.of(row(expected, expected, 100L))
            );
        }
        // The sort's threshold on id must not let a dropped row's elements through
        assertRows(
            expand + " | SORT id, items.qty | LIMIT 3 | KEEP id, name, items.qty",
            List.of(row(100L, 100L, 1000L), row(100L, 100L, 1001L), row(101L, 101L, 1010L))
        );
    }

    /** The same file under {@code fail_fast}, the default, and under {@code null_field}. */
    public void testFailFastAndNullField() throws Exception {
        Path file = writeParquet(createTempDir().resolve("modes.parquet"), WITH_ITEMS, 6, 1024, (g, r) -> {
            g.add("id", (long) r);
            g.add("name", r == 4 ? "x" : String.valueOf(r));
            addItems(g, r, r % 3);
        });
        registerNonStrictDataset("modes_fail", StoragePath.fileUri(file), nameAsLong(), Map.of());
        Exception e = expectThrows(
            Exception.class,
            () -> run(syncEsqlQueryRequest("FROM modes_fail | NESTED_EXPAND items | LIMIT 100")).close()
        );
        assertThat(e.getMessage(), containsString("cannot read [keyword] as [long]"));

        registerNonStrictDataset("modes_null", StoragePath.fileUri(file), nameAsLong(), Map.of("error_mode", "null_field"));
        // Row r has r % 3 elements, so rows 0 and 3 give one row of nulls each; row 4 reads a null name for its one element
        assertRows(
            "FROM modes_null | NESTED_EXPAND items | STATS c = COUNT(*), q = COUNT(items.qty), names = COUNT(name)",
            List.of(row(8L, 6L, 7L))
        );
        assertRows("FROM modes_null | NESTED_EXPAND items | WHERE name IS NULL | KEEP id, items.qty", List.of(row(4L, 40L)));
        assertRows("FROM modes_null | NESTED_EXPAND items | LIMIT 3 | STATS c = COUNT(*)", List.of(List.of(3L)));
    }

    /** Under {@code strict} two files of the same schema read as one. */
    public void testStrictWithTheSameSchema() throws Exception {
        Path dir = createTempDir().resolve("strict_same");
        Files.createDirectories(dir);
        for (int f = 0; f < 2; f++) {
            int base = f * 10;
            writeParquet(dir.resolve("part-" + f + ".parquet"), WITH_ITEMS, 3, 1024, (g, r) -> {
                g.add("id", (long) base + r);
                addItems(g, base + r, r);
            });
        }
        String dataset = registerDataset("strict_same", glob(dir), Map.of("schema_resolution", "strict"));
        assertRows(
            "FROM " + dataset + " | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty",
            List.of(row(0L, null), row(1L, 10L), row(2L, 20L), row(2L, 21L), row(10L, null), row(11L, 110L), row(12L, 120L), row(12L, 121L))
        );
    }

    /** Under {@code strict} a file without the list is a schema the dataset does not have, and the query fails. */
    public void testStrictWithAFileWithoutTheList() throws Exception {
        Path dir = createTempDir().resolve("strict_missing");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, 1);
        });
        writeParquet(dir.resolve("part-1.parquet"), "message m { required int64 id; optional binary name (UTF8); }", 2, 1024, (g, r) -> {
            g.add("id", 10L + r);
        });
        String dataset = registerDataset("strict_missing", glob(dir), Map.of("schema_resolution", "strict"));
        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM " + dataset + " | NESTED_EXPAND items")).close());
        assertThat(e.getMessage(), containsString("part-1.parquet"));
    }

    /**
     * Under {@code first_file_wins} the first file has the list and the second does not: the second file's rows each give one
     * row with null element fields. When the first file lacks the list, the dataset has no {@code items} to expand.
     */
    public void testFirstFileWins() throws Exception {
        Path dir = createTempDir().resolve("ffw");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, 2);
        });
        writeParquet(dir.resolve("part-1.parquet"), "message m { required int64 id; optional binary name (UTF8); }", 2, 1024, (g, r) -> {
            g.add("id", 10L + r);
        });
        String dataset = registerDataset("ffw", glob(dir), Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name"));
        List<List<Object>> expected = List.of(row(0L, 0L), row(0L, 1L), row(1L, 10L), row(1L, 11L), row(10L, null), row(11L, null));
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty", expected);
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | STATS c = COUNT(*)", List.of(List.of(6L)));
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | LIMIT 5 | STATS c = COUNT(*)", List.of(List.of(5L)));

        Path reversed = createTempDir().resolve("ffw_reversed");
        Files.createDirectories(reversed);
        Files.copy(dir.resolve("part-1.parquet"), reversed.resolve("part-0.parquet"));
        Files.copy(dir.resolve("part-0.parquet"), reversed.resolve("part-1.parquet"));
        String other = registerDataset(
            "ffw_reversed",
            glob(reversed),
            Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name")
        );
        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest("FROM " + other + " | NESTED_EXPAND items")).close());
        assertThat(e.getMessage(), containsString("Unknown column [items]"));
    }

    /** An empty file and a file of only null lists next to a file with elements. */
    public void testAnEmptyFileAndAFileOfNullLists() throws Exception {
        Path dir = createTempDir().resolve("empty_and_null");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 0, 1024, (g, r) -> {});
        writeParquet(dir.resolve("part-1.parquet"), WITH_ITEMS, 4, 1024, (g, r) -> g.add("id", 10L + r));
        writeParquet(dir.resolve("part-2.parquet"), WITH_ITEMS, 2, 1024, (g, r) -> {
            g.add("id", 20L + r);
            addItems(g, 20L + r, 3);
        });
        for (String resolution : List.of("first_file_wins", "union_by_name", "strict")) {
            String dataset = registerDataset(
                "empty_and_null_" + resolution,
                glob(dir),
                resolution.equals("first_file_wins")
                    ? Map.of("schema_resolution", resolution, "file_sort_by", "name")
                    : Map.of("schema_resolution", resolution)
            );
            String expand = "FROM " + dataset + " | NESTED_EXPAND items";
            assertRows(expand + " | STATS c = COUNT(*), q = COUNT(items.qty), s = SUM(items.qty)", List.of(row(10L, 6L, 1236L)));
            assertRows(expand + " | WHERE items.qty IS NULL | KEEP id | SORT id", List.of(row(10L), row(11L), row(12L), row(13L)));
            assertRows(expand + " | LIMIT 6 | STATS c = COUNT(*)", List.of(List.of(6L)));
        }
    }

    /**
     * One file's {@code items} is a list of numbers, the other's a list of structs. Under {@code union_by_name} the merged
     * {@code items} is not a list of structs, and the expansion is refused. Under {@code first_file_wins} with the list of
     * structs first, the file of numbers cannot be read as that list: each of its rows gives one row of nulls, with a warning.
     */
    public void testAListOfNumbersNextToAListOfStructs() throws Exception {
        Path dir = createTempDir().resolve("scalar_list");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, 2);
        });
        writeParquet(
            dir.resolve("part-1.parquet"),
            "message m { required int64 id; optional group items (LIST) { repeated group list { optional int64 element; } } }",
            2,
            1024,
            (g, r) -> {
                g.add("id", 10L + r);
                Group items = g.addGroup("items");
                items.addGroup("list").append("element", 7L);
                items.addGroup("list").append("element", 8L);
            }
        );
        String query = "FROM %s | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty";
        String ubn = registerDataset("scalar_list_ubn", glob(dir), Map.of("schema_resolution", "union_by_name"));
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run(request(String.format(Locale.ROOT, query, ubn))).close()
        );
        assertThat(e.getMessage(), containsString("NESTED_EXPAND cannot read [items]: it is not a list of structs"));

        String ffw = registerDataset("scalar_list_ffw", glob(dir), Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name"));
        List<List<Object>> expected = List.of(row(0L, 0L), row(0L, 1L), row(1L, 10L), row(1L, 11L), row(10L, null), row(11L, null));
        List<String> warnings = warnings(String.format(Locale.ROOT, query, ffw), expected);
        assertThat(warnings, hasItem(containsString("part-1.parquet")));
    }

    /**
     * {@code COUNT(*)} over the expansion when one file lacks the list: that file counts its rows, and the other its rows of
     * the expansion. Run twice, so the second run reads what the first cached.
     */
    public void testCountWhenOneFileLacksTheList() throws Exception {
        Path dir = createTempDir().resolve("count_mixed");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), WITH_ITEMS, 100, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, r % 4);
        });
        writeParquet(dir.resolve("part-1.parquet"), "message m { required int64 id; optional binary name (UTF8); }", 50, 1024, (g, r) -> {
            g.add("id", 1000L + r);
        });
        // Rows with r % 4 == 0 give one row of nulls; the others r % 4 rows: 25 * (1 + 1 + 2 + 3) = 175, then 50 more
        String dataset = registerDataset("count_mixed", glob(dir), Map.of("schema_resolution", "union_by_name"));
        for (int run = 0; run < 2; run++) {
            assertRows("FROM " + dataset + " | NESTED_EXPAND items | STATS c = COUNT(*)", List.of(List.of(225L)));
            assertRows("FROM " + dataset + " | NESTED_EXPAND items | STATS c = COUNT(*), i = COUNT(id)", List.of(row(225L, 225L)));
            assertRows(
                "FROM " + dataset + " | NESTED_EXPAND items | STATS c = COUNT(*) BY big = id >= 1000 | SORT big",
                List.of(row(175L, false), row(50L, true))
            );
            assertRows("FROM " + dataset + " | STATS c = COUNT(*)", List.of(List.of(150L)));
        }
    }

    private static LinkedHashMap<String, DatasetFieldMapping> nameAsLong() {
        LinkedHashMap<String, DatasetFieldMapping> declared = new LinkedHashMap<>();
        declared.put("name", new DatasetFieldMapping("long", null));
        return declared;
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

    private static EsqlQueryRequest request(String query) {
        return syncEsqlQueryRequest(query);
    }

    private List<List<Object>> rows(String query) {
        try (var response = run(request(query), TIMEOUT)) {
            return getValuesList(response);
        }
    }

    private void assertRows(String query, List<List<Object>> expected) {
        assertThat(query, rows(query), equalTo(expected));
    }

    /** Runs {@code query} on a random node, asserts its rows, and returns the {@code Warning} headers of its response. */
    private List<String> warnings(String query, List<List<Object>> expected) throws Exception {
        String coordinator = internalCluster().getRandomNodeName();
        List<String> warnings = new CopyOnWriteArrayList<>();
        AtomicReference<List<List<Object>>> rows = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query), ActionListener.wrap(response -> {
            try {
                rows.set(getValuesList(response));
                ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator)
                    .getThreadPool()
                    .getThreadContext();
                warnings.addAll(threadContext.getResponseHeaders().getOrDefault("Warning", List.of()));
            } finally {
                latch.countDown();
            }
        }, e -> {
            failure.set(e);
            latch.countDown();
        }));
        assertTrue("query did not complete in time", latch.await(30, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw new AssertionError("the query failed", failure.get());
        }
        assertThat(query, rows.get(), equalTo(expected));
        return warnings;
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }
}
