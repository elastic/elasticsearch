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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

/**
 * {@code NESTED_EXPAND} of a Parquet list of structs on two data nodes, over datasets of several files, so that each node
 * reads some of them and gets the expansion in its plan from the coordinator.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 2)
public class ExternalParquetNestedExpandDistributedIT extends AbstractExternalDataSourceIT {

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

    /** Row {@code r} of a file has {@code r % 3} elements; element {@code k} of row {@code id} has {@code qty = id * 10 + k}. */
    public void testOneRowPerElementAcrossFiles() throws Exception {
        Path dir = createTempDir().resolve("across");
        List<List<Object>> expected = writeAcrossFiles(dir);
        String dataset = registerDataset("across", glob(dir), Map.of());
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty | LIMIT 1000", expected);
        // The scan, which expands the list, ran on both data nodes, so at least one of them got the plan over the wire
        EsqlQueryRequest profiled = request("FROM " + dataset + " | NESTED_EXPAND items | KEEP id, items.qty | LIMIT 1000");
        profiled.profile(true);
        try (var response = run(profiled, TIMEOUT)) {
            assertThat(getValuesList(response), hasSize(expected.size()));
            assertThat("the scan must run on both data nodes", externalScanNodeNames(response).size(), greaterThanOrEqualTo(2));
        }
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | STATS c = COUNT(*)", List.of(List.of((long) expected.size())));
        assertRows(
            "FROM " + dataset + " | NESTED_EXPAND items | WHERE items.qty IS NOT NULL | STATS c = COUNT(*)",
            List.of(List.of(expected.stream().filter(r -> r.get(1) != null).count()))
        );
    }

    /**
     * {@code FORK}, a subquery and {@code LOOKUP JOIN} over the expansion, with the files read on both data nodes, which get
     * the expansion in their plans from the coordinator.
     */
    public void testOtherCommandsAcrossFiles() throws Exception {
        Path dir = createTempDir().resolve("other_commands");
        List<List<Object>> expected = writeAcrossFiles(dir);
        String dataset = registerDataset("other_commands", glob(dir), Map.of());

        List<List<Object>> forked = new ArrayList<>(expected.stream().map(r -> row(r.get(0), r.get(1), "fork1")).toList());
        forked.add(row(0L, null, "fork2"));
        forked.add(row(1L, null, "fork2"));
        assertRowsReadOnBothNodes(
            "FROM "
                + dataset
                + " | FORK (NESTED_EXPAND items | KEEP id, items.qty) (WHERE id < 2 | KEEP id)"
                + " | SORT _fork, id, items.qty | KEEP id, items.qty, _fork | LIMIT 1000",
            forked
        );
        assertRowsReadOnBothNodes(
            "FROM (FROM " + dataset + " | NESTED_EXPAND items | KEEP id, items.qty) | SORT id, items.qty | LIMIT 1000",
            expected
        );

        assertAcked(
            indicesAdmin().prepareCreate("lk")
                .setSettings(Settings.builder().put("index.mode", "lookup").put("index.number_of_shards", 1))
                .setMapping("id", "type=long", "note", "type=keyword")
        );
        prepareIndex("lk").setSource("id", 1L, "note", "one").get();
        prepareIndex("lk").setSource("id", 13L, "note", "thirteen").get();
        refresh("lk");
        Map<Long, String> notes = Map.of(1L, "one", 13L, "thirteen");
        assertRowsReadOnBothNodes(
            "FROM "
                + dataset
                + " | NESTED_EXPAND items | LOOKUP JOIN lk ON id | SORT id, items.qty | KEEP id, items.qty, note"
                + " | LIMIT 1000",
            expected.stream().map(r -> row(r.get(0), r.get(1), notes.get((Long) r.get(0)))).toList()
        );
    }

    /** A declared mapping reads the parent column {@code name}, a string in the files, as a number on both data nodes. */
    public void testDeclaredMappingAcrossFiles() throws Exception {
        Path dir = createTempDir().resolve("declared");
        Files.createDirectories(dir);
        List<List<Object>> expected = new ArrayList<>();
        for (int f = 0; f < 6; f++) {
            int base = f * 10;
            writeParquet(
                dir.resolve("part-" + f + ".parquet"),
                "message m { required int64 id; optional binary name (UTF8); " + ITEMS + " }",
                10,
                1024,
                (g, r) -> {
                    long id = base + r;
                    g.add("id", id);
                    g.add("name", String.valueOf(id * 2));
                    addItems(g, id, 1);
                }
            );
            for (int r = 0; r < 10; r++) {
                long id = base + r;
                expected.add(row(id, id * 2, id * 10));
            }
        }
        LinkedHashMap<String, DatasetFieldMapping> declared = new LinkedHashMap<>();
        declared.put("name", new DatasetFieldMapping("long", null));
        String dataset = registerNonStrictDataset("declared", glob(dir), declared, Map.of());
        assertColumns(
            "FROM " + dataset + " | NESTED_EXPAND items | KEEP id, name, items.qty",
            List.of("id:LONG", "name:LONG", "items.qty:LONG")
        );
        assertRowsReadOnBothNodes("FROM " + dataset + " | NESTED_EXPAND items | SORT id | KEEP id, name, items.qty | LIMIT 1000", expected);
    }

    /**
     * Some files have a column {@code b} that the others lack, and a condition on {@code id} is given to the reader. Each
     * file's columns are matched to the scan's by name, although the expansion changed the scan's columns.
     */
    public void testFilesWithOtherColumnsAndAConditionOnAParentColumn() throws Exception {
        Path dir = createTempDir().resolve("other_columns");
        Files.createDirectories(dir);
        List<List<Object>> expected = new ArrayList<>();
        for (int f = 0; f < 4; f++) {
            boolean hasB = f % 2 == 0;
            int base = f * 10;
            String b = "b" + f;
            String schema = "message m { required int64 id; " + (hasB ? "optional binary b (UTF8); " : "") + ITEMS + " }";
            writeParquet(dir.resolve("part-" + f + ".parquet"), schema, 10, 1024, (g, r) -> {
                long id = base + r;
                g.add("id", id);
                if (hasB) {
                    g.add("b", b);
                }
                addItems(g, id, 2);
            });
            for (int r = 0; r < 10; r++) {
                long id = base + r;
                if (id > 5) {
                    expected.add(row(id, hasB ? b : null, id * 10));
                    expected.add(row(id, hasB ? b : null, id * 10 + 1));
                }
            }
        }
        String dataset = registerDataset("other_columns", glob(dir), Map.of("schema_resolution", "union_by_name"));
        String before = "FROM " + dataset + " | WHERE id > 5 | NESTED_EXPAND items";
        String after = "FROM " + dataset + " | NESTED_EXPAND items | WHERE id > 5";
        for (String start : List.of(before, after)) {
            assertRows(start + " | SORT id, items.qty | KEEP id, b, items.qty | LIMIT 1000", expected);
            // No element column is read, so the scan reads only b
            assertRows(start + " | STATS c = COUNT(*) BY b | SORT b", List.of(row(8L, "b0"), row(20L, "b2"), row(40L, null)));
        }
    }

    /** A file without the list gives one row for each of its rows, with null element columns. */
    public void testAFileWithoutTheList() throws Exception {
        Path dir = createTempDir().resolve("no_list");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), "message m { required int64 id; " + ITEMS + " }", 3, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, 2);
        });
        writeParquet(dir.resolve("part-1.parquet"), "message m { required int64 id; }", 3, 1024, (g, r) -> g.add("id", 10L + r));
        String dataset = registerDataset("no_list", glob(dir), Map.of("schema_resolution", "union_by_name"));
        List<List<Object>> expected = List.of(
            row(0L, 0L),
            row(0L, 1L),
            row(1L, 10L),
            row(1L, 11L),
            row(2L, 20L),
            row(2L, 21L),
            row(10L, null),
            row(11L, null),
            row(12L, null)
        );
        assertRows("FROM " + dataset + " | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty", expected);
    }

    /**
     * The first file has only empty lists. Each of its rows still gives a row, so a limit is met from it alone. With a
     * condition on an element column above the expansion, the rows come from the other files.
     */
    public void testAFirstFileOfEmptyListsUnderALimit() throws Exception {
        Path dir = createTempDir().resolve("empty_first");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), "message m { required int64 id; " + ITEMS + " }", 20, 1024, (g, r) -> {
            g.add("id", (long) r);
            g.addGroup("items");
        });
        for (int f = 1; f < 3; f++) {
            int base = f * 100;
            writeParquet(dir.resolve("part-" + f + ".parquet"), "message m { required int64 id; " + ITEMS + " }", 5, 1024, (g, r) -> {
                g.add("id", (long) base + r);
                addItems(g, base + r, 1);
            });
        }
        String dataset = registerDataset("empty_first", glob(dir), Map.of());
        List<List<Object>> all = new ArrayList<>();
        for (long id = 0; id < 20; id++) {
            all.add(row(id, null));
        }
        for (long id : new long[] { 100, 101, 102, 103, 104, 200, 201, 202, 203, 204 }) {
            all.add(row(id, id * 10));
        }
        for (int limit : new int[] { 5, 20, 25, 30, 40 }) {
            List<List<Object>> rows = rows("FROM " + dataset + " | NESTED_EXPAND items | LIMIT " + limit + " | KEEP id, items.qty");
            assertThat("limit " + limit, rows, hasSize(Math.min(limit, all.size())));
            // Each row at most once, so a limit of all the rows or more returns each of them
            List<List<Object>> left = new ArrayList<>(all);
            for (List<Object> row : rows) {
                assertTrue("limit " + limit + ": " + row + " is not one of the rows left", left.remove(row));
            }
        }
        List<List<Object>> withQty = rows(
            "FROM " + dataset + " | NESTED_EXPAND items | WHERE items.qty IS NOT NULL | LIMIT 5 | KEEP items.qty"
        );
        assertThat(withQty, hasSize(5));
        for (List<Object> row : withQty) {
            assertThat(row.getFirst(), notNullValue());
        }
    }

    /** Two files give the element field {@code qty} different types. */
    public void testFilesThatDisagreeOnAnElementFieldsType() throws Exception {
        Path dir = createTempDir().resolve("widened");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), itemsWithQty("int32"), 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            g.addGroup("items").addGroup("list").addGroup("element").append("qty", r);
        });
        writeParquet(dir.resolve("part-1.parquet"), itemsWithQty("int64"), 2, 1024, (g, r) -> {
            g.add("id", 10L + r);
            g.addGroup("items").addGroup("list").addGroup("element").append("qty", 100L + r);
        });
        String dataset = registerDataset("widened", glob(dir), Map.of("schema_resolution", "union_by_name"));
        assertColumns("FROM " + dataset + " | NESTED_EXPAND items | KEEP id, items.qty", List.of("id:LONG", "items.qty:LONG"));
        assertRows(
            "FROM " + dataset + " | NESTED_EXPAND items | SORT id | KEEP id, items.qty",
            List.of(row(0L, 0L), row(1L, 1L), row(10L, 100L), row(11L, 101L))
        );
    }

    /**
     * One file has {@code qty} as an integer and another as a string. The two types merge to a keyword, and the file whose
     * {@code qty} is an integer reads null for it, with a warning. A top-level column of these two types would read the integers
     * as text.
     */
    public void testFilesWithANumberAndAStringForAnElementField() throws Exception {
        Path dir = createTempDir().resolve("number_and_string");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), itemsWithQty("int64"), 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            g.addGroup("items").addGroup("list").addGroup("element").append("qty", 100L + r);
        });
        writeParquet(dir.resolve("part-1.parquet"), itemsWithQty("binary"), 2, 1024, (g, r) -> {
            g.add("id", 10L + r);
            g.addGroup("items").addGroup("list").addGroup("element").append("qty", "s" + r);
        });
        String dataset = registerDataset("number_and_string", glob(dir), Map.of("schema_resolution", "union_by_name"));
        String query = "FROM " + dataset + " | NESTED_EXPAND items | SORT id | KEEP id, items.qty";
        assertColumns(query, List.of("id:LONG", "items.qty:KEYWORD"));
        assertRows(query, List.of(row(0L, null), row(1L, null), row(10L, "s0"), row(11L, "s1")));
        List<String> warnings = warnings(query, 4);
        assertThat(warnings, hasItem(containsString("Some columns in [part-0.parquet] have a type the query cannot read; returning null")));
        assertThat(warnings, hasItem(containsString("column [items.qty]: [long] in the file, [keyword] in the query")));
    }

    /**
     * A sort on a parent column with a limit far below the rows read: the reader gets the sort's threshold on {@code id} while
     * it expands. Row {@code id} has one element when {@code id} is even and two when it is odd.
     */
    public void testSortOnAParentColumnWithALimit() throws Exception {
        Path dir = createTempDir().resolve("top");
        Files.createDirectories(dir);
        int files = 4;
        int rowsPerFile = 2000;
        for (int f = 0; f < files; f++) {
            int base = f * rowsPerFile;
            writeParquet(
                dir.resolve("part-" + f + ".parquet"),
                "message m { required int64 id; " + ITEMS + " }",
                rowsPerFile,
                8 * 1024,
                (g, r) -> {
                    long id = base + r;
                    g.add("id", id);
                    addItems(g, id, (int) (id % 2) + 1);
                }
            );
        }
        String dataset = registerDataset("top", glob(dir), Map.of());
        long last = files * rowsPerFile - 1;
        List<List<Object>> rows = new ArrayList<>(
            rows("FROM " + dataset + " | NESTED_EXPAND items | SORT id DESC | LIMIT 3 | KEEP id, items.qty")
        );
        rows.sort(Comparator.comparing((List<Object> r) -> (Long) r.get(0)).thenComparing(r -> (Long) r.get(1)));
        assertThat(rows, equalTo(List.of(row(last - 1, (last - 1) * 10), row(last, last * 10), row(last, last * 10 + 1))));
        assertRows(
            "FROM " + dataset + " | NESTED_EXPAND items | SORT id DESC, items.qty DESC | LIMIT 3 | KEEP id, items.qty",
            List.of(row(last, last * 10 + 1), row(last, last * 10), row(last - 1, (last - 1) * 10))
        );
    }

    /**
     * Under {@code first_file_wins} the second file has a top-level column literally named {@code items.sku}, which the first
     * file, and so the dataset's schema, lacks. The element field of that name is read from both files.
     */
    public void testALaterFileWithATopLevelColumnNamedLikeAnElementField() throws Exception {
        Path dir = createTempDir().resolve("dotted");
        Files.createDirectories(dir);
        writeParquet(dir.resolve("part-0.parquet"), "message m { required int64 id; " + ITEMS + " }", 2, 1024, (g, r) -> {
            g.add("id", (long) r);
            addItems(g, r, 1);
        });
        writeParquet(
            dir.resolve("part-1.parquet"),
            "message m { required int64 id; optional int64 items.sku; " + ITEMS + " }",
            2,
            1024,
            (g, r) -> {
                g.add("id", 10L + r);
                g.add("items.sku", 7L);
                addItems(g, 10L + r, 1);
            }
        );
        String dataset = registerDataset("dotted", glob(dir), Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name"));
        String query = "FROM " + dataset + " | NESTED_EXPAND items | SORT id | KEEP id, items.sku, items.qty";
        assertColumns(query, List.of("id:LONG", "items.sku:KEYWORD", "items.qty:LONG"));
        assertRows(query, List.of(row(0L, "s0", 0L), row(1L, "s0", 10L), row(10L, "s0", 100L), row(11L, "s0", 110L)));
    }

    /**
     * Writes six files of ten rows to {@code dir}: row {@code r} of a file has {@code r % 3} elements, and element {@code k}
     * of row {@code id} has {@code qty = id * 10 + k}. Returns {@code id} and {@code items.qty} of every element row, sorted.
     */
    private static List<List<Object>> writeAcrossFiles(Path dir) throws IOException {
        Files.createDirectories(dir);
        int files = 6;
        int rowsPerFile = 10;
        List<List<Object>> expected = new ArrayList<>();
        for (int f = 0; f < files; f++) {
            int base = f * rowsPerFile;
            writeParquet(
                dir.resolve("part-" + f + ".parquet"),
                "message m { required int64 id; " + ITEMS + " }",
                rowsPerFile,
                1024,
                (g, r) -> {
                    long id = base + r;
                    g.add("id", id);
                    addItems(g, id, r % 3);
                }
            );
            for (int r = 0; r < rowsPerFile; r++) {
                long id = base + r;
                if (r % 3 == 0) {
                    expected.add(row(id, null));
                }
                for (int k = 0; k < r % 3; k++) {
                    expected.add(row(id, id * 10 + k));
                }
            }
        }
        return expected;
    }

    /** Asserts the rows of {@code query}, and from its profile that both data nodes read the dataset's files. */
    private void assertRowsReadOnBothNodes(String query, List<List<Object>> expected) {
        EsqlQueryRequest request = request(query);
        request.profile(true);
        try (var response = run(request, TIMEOUT)) {
            assertThat(query, getValuesList(response), equalTo(expected));
            assertThat(query + ": the scan must run on both data nodes", externalScanNodeNames(response).size(), greaterThanOrEqualTo(2));
        }
    }

    private static String itemsWithQty(String type) {
        String qty = type.equals("binary") ? "optional binary qty (UTF8);" : "optional " + type + " qty;";
        return "message m { required int64 id; optional group items (LIST) { repeated group list { optional group element { "
            + qty
            + " } } } }";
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

    private List<List<Object>> rows(String query) {
        try (var response = run(request(query), TIMEOUT)) {
            return getValuesList(response);
        }
    }

    private void assertRows(String query, List<List<Object>> expected) {
        assertThat(query, rows(query), equalTo(expected));
    }

    private void assertColumns(String query, List<String> expected) {
        try (var response = run(request(query), TIMEOUT)) {
            assertThat(query, response.columns().stream().map(c -> c.name() + ":" + c.type()).toList(), equalTo(expected));
        }
    }

    /**
     * Runs {@code query} on a random node and returns the {@code Warning} headers of its response, asserting the row count
     * first so that a query that returned nothing cannot pass for one that warned.
     */
    private List<String> warnings(String query, int expectedRows) throws Exception {
        String coordinator = internalCluster().getRandomNodeName();
        List<String> warnings = new CopyOnWriteArrayList<>();
        AtomicReference<Integer> rows = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        client(coordinator).execute(EsqlQueryAction.INSTANCE, request(query), ActionListener.wrap(response -> {
            try {
                rows.set(getValuesList(response).size());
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
        assertThat("rows returned", rows.get(), equalTo(expectedRows));
        return warnings;
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }
}
