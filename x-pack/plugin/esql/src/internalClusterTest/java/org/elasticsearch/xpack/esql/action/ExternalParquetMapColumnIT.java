/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * End-to-end regression for the Parquet MAP footer-stats crash. A Parquet {@code MAP<K,V>} has two
 * physical leaves ({@code m.key_value.key}, {@code m.key_value.value}) that the flattener collapses to
 * the same logical name; folding their heterogeneously typed footer stats into one entry threw a
 * {@link ClassCastException} in metadata extraction, surfacing as an HTTP 500 before type resolution —
 * so even {@code STATS COUNT(*)} over a file containing a MAP column failed. This test writes a file
 * with a MAP column alongside a scalar and a LIST control and asserts the queries succeed.
 * <p>
 * It also reads lists of structs, which read as null as a column, and with {@code NESTED_EXPAND} give one row per element.
 */
public class ExternalParquetMapColumnIT extends AbstractExternalDataSourceIT implements EnrichClusterPluginSupport {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return addEnrichPlugins(new ArrayList<>(super.nodePlugins()));
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return enrichNodeSettings(super.nodeSettings(nodeOrdinal, otherSettings));
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testCountStarOverMapColumnDoesNotCrash() throws Exception {
        int totalRows = 200;
        Path parquetFile = writeMapParquetFile(totalRows);
        try {
            String dataset = registerDataset("map_column", StoragePath.fileUri(parquetFile), Map.of());

            // COUNT(*): before the fix this failed with a 500 during metadata extraction of the MAP leaves.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(*)"))) {
                List<? extends ColumnInfo> columns = response.columns();
                assertThat(columns.size(), equalTo(1));
                assertThat(columns.get(0).name(), equalTo("c"));
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
            }

            // The sibling scalar column still reads.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | KEEP id | STATS mx = MAX(id)"))) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) (totalRows - 1)));
            }

            // The LIST control column still reads.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(tags)"))) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * A list of structs and a map are columns of type {@code unsupported} that read as null, whatever passes them through.
     */
    public void testListAndMapColumnsReadAsNull() throws Exception {
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());

        assertColumnsAndRows(
            "FROM lists | SORT id",
            List.of("id:LONG", "answers:UNSUPPORTED", "m:UNSUPPORTED"),
            List.of(Arrays.asList(0L, null, null), Arrays.asList(1L, null, null))
        );
        assertColumnsAndRows(
            "FROM lists | WHERE id > 0 | SORT id | LIMIT 5 | KEEP answers",
            List.of("answers:UNSUPPORTED"),
            List.of(Collections.singletonList(null))
        );
        assertColumnsAndRows(
            "FROM lists | RENAME answers AS a | SORT id | KEEP a, id",
            List.of("a:UNSUPPORTED", "id:LONG"),
            List.of(Arrays.asList(null, 0L), Arrays.asList(null, 1L))
        );
        assertColumnsAndRows(
            "FROM lists | MV_EXPAND answers | SORT id | KEEP id, answers",
            List.of("id:LONG", "answers:UNSUPPORTED"),
            List.of(Arrays.asList(0L, null), Arrays.asList(1L, null))
        );
    }

    /** The command finds the list in a real file's schema and gives one row for each element. */
    public void testNestedExpandReturnsOneRowPerElement() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());

        assertColumnsAndRows(
            "FROM lists | NESTED_EXPAND answers | SORT id, answers.type | KEEP id, answers.type, answers.ttl",
            List.of("id:LONG", "answers.type:KEYWORD", "answers.ttl:INTEGER"),
            List.of(List.of(0L, "A", 0), List.of(0L, "CNAME", 0), List.of(1L, "A", 1), List.of(1L, "CNAME", 1))
        );
        // Nothing is read for these, so they have an answer at once
        for (String query : List.of(
            "FROM lists | NESTED_EXPAND answers | KEEP id, answers.type, answers.ttl | LIMIT 0",
            "FROM lists | NESTED_EXPAND answers | KEEP id, answers.type, answers.ttl | WHERE false",
            "FROM lists | LIMIT 0 | NESTED_EXPAND answers | KEEP id, answers.type, answers.ttl"
        )) {
            assertColumnsAndRows(query, List.of("id:LONG", "answers.type:KEYWORD", "answers.ttl:INTEGER"), List.of());
        }
        assertRefused("FROM lists | NESTED_EXPAND m", "NESTED_EXPAND cannot read [m]: it is not a list of structs");
    }

    /** Only element columns, with a null for a null list, an empty list and a null element. */
    public void testNestedExpandKeepsElementColumns() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | KEEP items.sku | SORT items.sku",
            List.of("items.sku:KEYWORD"),
            List.of(List.of("x"), List.of("y"), List.of("z"), row((Object) null), row((Object) null), row((Object) null))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | SORT id, items.qty | KEEP id, name, items.sku, items.qty",
            List.of("id:LONG", "name:KEYWORD", "items.sku:KEYWORD", "items.qty:LONG"),
            ALL_ROWS
        );
    }

    public void testNestedExpandThenWhereOnAnElementColumn() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | WHERE items.qty > 1 | SORT id | KEEP id, items.sku",
            List.of("id:LONG", "items.sku:KEYWORD"),
            List.of(List.of(1L, "y"), List.of(4L, "z"))
        );
    }

    /** A condition on a parent column gives the same rows before the expansion and after it. */
    public void testNestedExpandWithWhereOnAParentColumn() throws Exception {
        registerItems();
        List<List<Object>> expected = List.of(row(3L, null), row(4L, 3L), row(4L, null));
        for (String query : List.of(
            "FROM items | WHERE id >= 3 | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty",
            "FROM items | NESTED_EXPAND items | WHERE id >= 3 | SORT id, items.qty | KEEP id, items.qty"
        )) {
            assertColumnsAndRows(query, List.of("id:LONG", "items.qty:LONG"), expected);
        }
    }

    /**
     * A condition on a partition column narrows the listing after the expansion as it does before it. With
     * {@code max_discovered_files} at one, listing both folders fails the query while its source is resolved.
     */
    public void testPartitionFilterAfterNestedExpandNarrowsTheListing() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        Path root = createTempDir().resolve("hive_items");
        writeHiveItems(root.resolve("year=2024"), 1L);
        writeHiveItems(root.resolve("year=2025"), 2L);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = StoragePath.fileUri(root) + "/**/*.parquet";
        registerDataset("hive_items", glob, Map.of("partition_detection", "hive"));
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 1));
        try {
            String tail = " | SORT items.qty | KEEP id, items.qty";
            Exception e = expectThrows(
                Exception.class,
                () -> run(syncEsqlQueryRequest("FROM hive_items | NESTED_EXPAND items" + tail)).close()
            );
            Throwable cause = ExceptionsHelper.unwrapCause(e);
            assertThat(cause.getMessage(), containsString("discovered too many files"));
            // Raised by the listing that resolves the source, not by the scan
            assertTrue(
                Arrays.stream(cause.getStackTrace())
                    .anyMatch(
                        f -> f.getClassName().equals(ExternalSourceResolver.class.getName())
                            && f.getMethodName().equals("withDatasetContext")
                    )
            );
            List<List<Object>> expected = List.of(row(1L, 1L), row(1L, 2L));
            for (String query : List.of(
                "FROM hive_items | WHERE year == 2024 | NESTED_EXPAND items" + tail,
                "FROM hive_items | NESTED_EXPAND items | WHERE year == 2024" + tail
            )) {
                assertColumnsAndRows(query, List.of("id:LONG", "items.qty:LONG"), expected);
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    /** Writes one row {@code id} with two elements in {@code items}, {@code qty} 1 and 2, to a file in {@code dir}. */
    private static void writeHiveItems(Path dir, long id) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int64 id;
              optional group items (LIST) {
                repeated group list {
                  optional group element {
                    optional int64 qty;
                  }
                }
              }
            }
            """);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group row = new SimpleGroupFactory(schema).newGroup().append("id", id);
            Group items = row.addGroup("items");
            items.addGroup("list").addGroup("element").append("qty", 1L);
            items.addGroup("list").addGroup("element").append("qty", 2L);
            writer.write(row);
        }
        Files.createDirectories(dir);
        Files.write(dir.resolve("data.parquet"), baos.toByteArray());
    }

    /**
     * A limit counts element rows. Without a sort any of them will do, but each at most once, so a limit of all the rows or
     * more returns each of them.
     */
    public void testNestedExpandThenLimit() throws Exception {
        registerItems();
        List<List<Object>> all = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();
        for (int limit : new int[] { 1, 2, 5, 6, 100 }) {
            assertSomeOf("FROM items | NESTED_EXPAND items | LIMIT " + limit + " | KEEP id, items.qty", Math.min(limit, all.size()), all);
        }
    }

    /** {@code COUNT(*)} counts element rows, and a count of an element column its values. */
    public void testNestedExpandThenStats() throws Exception {
        registerItems();
        assertColumnsAndRows("FROM items | NESTED_EXPAND items | STATS c = COUNT(*)", List.of("c:LONG"), List.of(List.of(6L)));
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS c = COUNT(*), q = COUNT(items.qty)",
            List.of("c:LONG", "q:LONG"),
            List.of(List.of(6L, 3L))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS c = COUNT(*) BY id | SORT id",
            List.of("c:LONG", "id:LONG"),
            List.of(List.of(2L, 1L), List.of(1L, 2L), List.of(1L, 3L), List.of(2L, 4L))
        );
    }

    /**
     * {@code MIN}, {@code MAX} and {@code COUNT_DISTINCT} of parent columns answer as without the expansion, which the
     * optimizer removes. Rows 2 and 3, with a null and an empty list, count: with {@code COUNT(*)} the expansion stays and
     * gives the same values. Without the expansion the file statistics answer {@code MIN} and {@code MAX}, and nothing is
     * scanned.
     */
    public void testNestedExpandThenSetAggregateOfParentColumns() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS mn = MIN(id), mx = MAX(id), d = COUNT_DISTINCT(id), c = COUNT(*)",
            List.of("mn:LONG", "mx:LONG", "d:LONG", "c:LONG"),
            List.of(List.of(1L, 4L, 4L, 6L))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS mn = MIN(id), mx = MAX(id), d = COUNT_DISTINCT(id)",
            List.of("mn:LONG", "mx:LONG", "d:LONG"),
            List.of(List.of(1L, 4L, 4L))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS mx = MAX(id) BY name | SORT name",
            List.of("mx:LONG", "name:KEYWORD"),
            List.of(List.of(1L, "a"), List.of(2L, "b"), List.of(3L, "c"), List.of(4L, "d"))
        );
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM items | NESTED_EXPAND items | STATS mn = MIN(id), mx = MAX(id)");
        request.profile(true);
        try (var response = run(request)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(1L, 4L))));
            assertThat("no scan", externalScanNodeNames(response), empty());
            assertThat(response.documentsFound(), equalTo(0L));
        }
    }

    public void testNestedExpandThenSortOnAnElementColumnWithLimit() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | SORT items.qty DESC NULLS LAST | LIMIT 2 | KEEP id, items.qty",
            List.of("id:LONG", "items.qty:LONG"),
            List.of(List.of(4L, 3L), List.of(1L, 2L))
        );
    }

    public void testSecondNestedExpandIsRefused() throws Exception {
        registerItems();
        assertRefused(
            "FROM items | NESTED_EXPAND items | NESTED_EXPAND events",
            "a query can expand one column of a dataset, not both [items] and [events]"
        );
    }

    /** An element field that is itself a list cannot be read, so it is null on every row. */
    public void testAnElementFieldThatIsAListReadsNull() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.tags",
            List.of("id:LONG", "items.tags:UNSUPPORTED"),
            ALL_ROWS.stream().map(r -> row(r.get(0), null)).toList()
        );
    }

    /**
     * The expansion in a branch of {@code FORK}, under {@code INLINE STATS}, {@code LOOKUP JOIN} and {@code IN}, inside a
     * subquery, and inside a view. Each moves into the dataset's scan where it is read.
     */
    public void testNestedExpandInOtherCommands() throws Exception {
        registerItems();
        createLookupIndex();
        List<String> idAndQty = List.of("id:LONG", "items.qty:LONG");
        List<List<Object>> rows = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();

        List<List<Object>> forkRows = new ArrayList<>(rows.stream().map(r -> row(r.get(0), r.get(1), "fork1")).toList());
        forkRows.add(row(1L, null, "fork2"));
        assertColumnsAndRows(
            "FROM items | FORK (NESTED_EXPAND items | KEEP id, items.qty) (WHERE id == 1 | KEEP id) | SORT _fork, id, items.qty",
            List.of("id:LONG", "items.qty:LONG", "_fork:KEYWORD"),
            forkRows
        );
        List<List<Object>> twoColumns = new ArrayList<>(rows.stream().map(r -> row(r.get(0), r.get(1), "fork1", null)).toList());
        twoColumns.addAll(List.of(row(1L, null, "fork2", 100L), row(2L, null, "fork2", null), row(3L, null, "fork2", null)));
        twoColumns.add(row(4L, null, "fork2", null));
        assertColumnsAndRows(
            "FROM items | FORK (NESTED_EXPAND items | KEEP id, items.qty) (NESTED_EXPAND events | KEEP id, events.start)"
                + " | SORT _fork, id, items.qty",
            List.of("id:LONG", "items.qty:LONG", "_fork:KEYWORD", "events.start:LONG"),
            twoColumns
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | INLINE STATS c = COUNT(*) BY id | SORT id, items.qty | KEEP id, items.qty, c",
            List.of("id:LONG", "items.qty:LONG", "c:LONG"),
            List.of(row(1L, 1L, 2L), row(1L, 2L, 2L), row(2L, null, 1L), row(3L, null, 1L), row(4L, 3L, 2L), row(4L, null, 2L))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | LOOKUP JOIN lk ON id | SORT id, items.qty | KEEP id, items.qty, note",
            List.of("id:LONG", "items.qty:LONG", "note:KEYWORD"),
            List.of(
                row(1L, 1L, "one"),
                row(1L, 2L, "one"),
                row(2L, null, null),
                row(3L, null, null),
                row(4L, 3L, "four"),
                row(4L, null, "four")
            )
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | WHERE id IN (FROM lk | KEEP id) | SORT id, items.qty | KEEP id, items.qty",
            idAndQty,
            List.of(row(1L, 1L), row(1L, 2L), row(4L, 3L), row(4L, null))
        );
        assertColumnsAndRows(
            "FROM lk | WHERE id IN (FROM items | NESTED_EXPAND items | WHERE items.qty > 2 | KEEP id) | KEEP id, note",
            List.of("id:LONG", "note:KEYWORD"),
            List.of(row(4L, "four"))
        );
        assertColumnsAndRows("FROM (FROM items | NESTED_EXPAND items | KEEP id, items.qty) | SORT id, items.qty", idAndQty, rows);
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled()) {
            assertColumnsAndRows(
                "FROM lk | LEFT OUTER JOIN (FROM items | NESTED_EXPAND items | KEEP id, items.sku) ON id | SORT id, items.sku",
                List.of("id:LONG", "note:KEYWORD", "items.sku:KEYWORD"),
                List.of(row(1L, "one", "x"), row(1L, "one", "y"), row(4L, "four", "z"), row(4L, "four", null))
            );
        }
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new View("expanded_view", "FROM items | NESTED_EXPAND items | KEEP id, items.qty")
                )
            )
        );
        try {
            assertColumnsAndRows("FROM expanded_view | SORT id, items.qty", idAndQty, rows);
            // A request filter keeps the view as a merge of one branch, above the expansion
            EsqlQueryRequest filtered = syncEsqlQueryRequest("FROM expanded_view | SORT id, items.qty");
            filtered.filter(QueryBuilders.rangeQuery("id").gte(3));
            try (var response = run(filtered)) {
                assertThat(getValuesList(response), equalTo(List.of(row(3L, null), row(4L, 3L), row(4L, null))));
            }
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { "expanded_view" })
                )
            );
        }
    }

    /**
     * The list is found through a view. Without a request filter the view is inlined, so the query reads the dataset. A request
     * filter keeps the view as a merge of one branch, and the expansion cannot move through that merge.
     */
    public void testNestedExpandOfAFilteredViewIsRefused() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View("lists_view", "FROM lists | WHERE id >= 0"))
            )
        );
        try {
            assertColumnsAndRows(
                "FROM lists_view | NESTED_EXPAND answers | SORT id, answers.type | KEEP id, answers.type",
                List.of("id:LONG", "answers.type:KEYWORD"),
                List.of(List.of(0L, "A"), List.of(0L, "CNAME"), List.of(1L, "A"), List.of(1L, "CNAME"))
            );
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM lists_view | NESTED_EXPAND answers");
            assertRefused(
                request.filter(QueryBuilders.rangeQuery("id").gte(0)),
                "[NESTED_EXPAND answers] cannot expand a column read through the view [lists_view] yet"
            );
        } finally {
            assertAcked(
                client().execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { "lists_view" })
                )
            );
        }
    }

    /** Commands after the expansion run on its rows: {@code FORK}, {@code MV_EXPAND}, {@code SAMPLE} and {@code CHANGE_POINT}. */
    public void testCommandsAfterTheExpansion() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | FORK (WHERE items.qty > 1) (WHERE id == 1) | SORT _fork, id, items.qty"
                + " | KEEP _fork, id, items.qty",
            List.of("_fork:KEYWORD", "id:LONG", "items.qty:LONG"),
            List.of(row("fork1", 1L, 2L), row("fork1", 4L, 3L), row("fork2", 1L, 1L), row("fork2", 1L, 2L))
        );

        List<List<Object>> mvExpanded = new ArrayList<>();
        for (List<Object> r : ALL_ROWS) {
            mvExpanded.add(row(r.get(0), r.get(3), r.get(1)));
            mvExpanded.add(row(r.get(0), r.get(3), "z"));
        }
        String mvExpand = "FROM items | NESTED_EXPAND items | EVAL t = MV_APPEND(name, \"z\") | MV_EXPAND t";
        assertColumnsAndRows(
            mvExpand + " | SORT id, items.qty, t | KEEP id, items.qty, t",
            List.of("id:LONG", "items.qty:LONG", "t:KEYWORD"),
            mvExpanded
        );
        assertSomeOf(mvExpand + " | LIMIT 3 | KEEP id, items.qty, t", 3, mvExpanded);

        List<List<Object>> idAndQty = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();
        // Each run keeps each of the six rows with a chance of a half, so ten runs without a row are a failure, not chance
        int sampled = 0;
        for (int run = 0; run < 10 && sampled == 0; run++) {
            sampled = assertSomeOf("FROM items | NESTED_EXPAND items | SAMPLE 0.5 | KEEP id, items.qty", -1, idAndQty);
        }
        assertThat("SAMPLE 0.5 returned no rows in ten runs", sampled, greaterThan(0));

        // Too few rows for a change point, so each row is kept with none
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | SORT id | LIMIT 100 | CHANGE_POINT items.qty ON id | SORT id, items.qty"
                + " | KEEP id, items.qty, type, pvalue",
            List.of("id:LONG", "items.qty:LONG", "type:KEYWORD", "pvalue:DOUBLE"),
            ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3), null, null)).toList()
        );
    }

    /**
     * {@code ENRICH} after the expansion runs on its rows when the policy is read here or on any node. A remote policy is
     * refused for any dataset, and {@code ENRICH} before the expansion is refused.
     */
    public void testEnrichBeforeAndAfterTheExpansion() throws Exception {
        registerItems();
        setupEnrichPolicy(client(), "items_policy", 5);
        try {
            List<List<Object>> enriched = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3), "enrich_" + r.get(0))).toList();
            for (String policy : List.of("items_policy", "_any:items_policy", "_coordinator:items_policy")) {
                assertColumnsAndRows(
                    "FROM items | NESTED_EXPAND items | ENRICH " + policy + " ON id | SORT id, items.qty | KEEP id, items.qty, enrich_name",
                    List.of("id:LONG", "items.qty:LONG", "enrich_name:KEYWORD"),
                    enriched
                );
            }
            assertRefused(
                "FROM items | NESTED_EXPAND items | ENRICH _remote:items_policy ON id",
                "ENRICH with remote policy can't be executed after [FROM items]"
            );
            assertRefused(
                "FROM items | ENRICH items_policy ON id | NESTED_EXPAND items",
                "[ENRICH items_policy ON id] cannot run before [NESTED_EXPAND items] on a dataset"
            );
        } finally {
            deleteEnrichPolicy(client(), "items_policy");
        }
    }

    /** Shapes refused with a message naming what is not supported. */
    public void testShapesThatAreRefused() throws Exception {
        registerItems();
        createLookupIndex();
        assertRefused("TS items | NESTED_EXPAND items | STATS c = COUNT(*)", "TS command is not supported for datasets");
        assertRefused(
            "FROM items | WHERE NESTED_ANY(items, items.qty > 1) | NESTED_EXPAND items",
            "NESTED_ANY is not supported over a dataset"
        );
        // The expansion replaced the list, so there is no column to look into
        assertRefused("FROM items | NESTED_EXPAND items | WHERE NESTED_ANY(items, items.qty > 1)", "Unknown column [items]");
        assertRefused(
            "FROM lk, items | NESTED_EXPAND items",
            "NESTED_EXPAND cannot read [items]: it is not a list of structs, or it comes from a FORK, a JOIN subquery or several"
                + " sources"
        );
        assertRefused(
            "FROM items | LIMIT 2 | NESTED_EXPAND items | LIMIT 5",
            "[LIMIT 2] cannot run before [NESTED_EXPAND items] on a dataset"
        );
        assertRefused(
            "FROM items | NESTED_EXPAND items | WHERE QSTR(\"items.sku:x\")",
            "[QSTR] function cannot be used after NESTED_EXPAND"
        );
        assertRefused("FROM items | NESTED_EXPAND items | WHERE KQL(\"items.sku:x\")", "[KQL] function cannot be used after NESTED_EXPAND");
    }

    /** A subquery holding the expansion next to an index in one {@code FROM}. */
    public void testExpansionInASubqueryNextToAnIndex() throws Exception {
        registerItems();
        createLookupIndex();
        List<List<Object>> expected = new ArrayList<>();
        for (List<Object> r : ALL_ROWS) {
            expected.add(row(r.get(0), r.get(3), null));
        }
        expected.add(row(1L, null, "one"));
        expected.add(row(4L, null, "four"));
        expected.sort(
            Comparator.comparing((List<Object> r) -> (Long) r.get(0))
                .thenComparing(r -> (Long) r.get(1), Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(r -> (String) r.get(2), Comparator.nullsLast(Comparator.naturalOrder()))
        );
        assertColumnsAndRows(
            "FROM lk, (FROM items | NESTED_EXPAND items | KEEP id, items.qty) | SORT id, items.qty, note | KEEP id, items.qty, note",
            List.of("id:LONG", "items.qty:LONG", "note:KEYWORD"),
            expected
        );
    }

    /** Commands before the expansion that it can move below: a large enough limit, {@code EVAL} and {@code RENAME}. */
    public void testCommandsBeforeTheExpansion() throws Exception {
        registerItems();
        List<List<Object>> idAndQty = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();
        assertSomeOf("FROM items | LIMIT 5 | NESTED_EXPAND items | LIMIT 5 | KEEP id, items.qty", 5, idAndQty);
        assertColumnsAndRows(
            "FROM items | EVAL x = id + 1 | NESTED_EXPAND items | SORT x, items.qty | KEEP x, items.qty",
            List.of("x:LONG", "items.qty:LONG"),
            ALL_ROWS.stream().map(r -> row((Long) r.get(0) + 1, r.get(3))).toList()
        );
        assertColumnsAndRows(
            "FROM items | RENAME items AS i | NESTED_EXPAND i | SORT id, i.qty | KEEP id, i.qty",
            List.of("id:LONG", "i.qty:LONG"),
            idAndQty
        );
        assertColumnsAndRows(
            "FROM items | RENAME id AS j | NESTED_EXPAND items | SORT j, items.qty | KEEP j, items.qty",
            List.of("j:LONG", "items.qty:LONG"),
            idAndQty
        );
    }

    /** {@code DISSECT}, {@code GROK} and {@code URI_PARTS} after the expansion parse an element column on each element row. */
    public void testParsingCommandsAfterTheExpansion() throws Exception {
        registerItems();
        List<String> columns = List.of("id:LONG", "items.qty:LONG", "a:KEYWORD");
        List<List<Object>> skus = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3), r.get(2))).toList();
        for (String parse : List.of("DISSECT items.sku \"%{a}\"", "GROK items.sku \"%{WORD:a}\"")) {
            assertColumnsAndRows(
                "FROM items | NESTED_EXPAND items | " + parse + " | SORT id, items.qty | KEEP id, items.qty, a",
                columns,
                skus
            );
        }
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | EVAL u = CONCAT(\"http://h/\", items.sku) | URI_PARTS p = u | SORT id, items.qty"
                + " | KEEP id, items.qty, p.path",
            List.of("id:LONG", "items.qty:LONG", "p.path:KEYWORD"),
            ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3), r.get(2) == null ? null : "/" + r.get(2))).toList()
        );
    }

    /** {@code DISSECT}, {@code GROK} and {@code URI_PARTS} before the expansion parse a parent column, which each element row keeps. */
    public void testParsingCommandsBeforeTheExpansion() throws Exception {
        registerItems();
        List<String> columns = List.of("id:LONG", "a:KEYWORD", "items.qty:LONG");
        List<List<Object>> names = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(1), r.get(3))).toList();
        for (String parse : List.of("DISSECT name \"%{a}\"", "GROK name \"%{WORD:a}\"")) {
            assertColumnsAndRows(
                "FROM items | " + parse + " | NESTED_EXPAND items | SORT id, items.qty | KEEP id, a, items.qty",
                columns,
                names
            );
        }
        assertColumnsAndRows(
            "FROM items | EVAL u = CONCAT(\"http://h/\", name) | URI_PARTS p = u | NESTED_EXPAND items | SORT id, items.qty"
                + " | KEEP id, p.path, items.qty",
            List.of("id:LONG", "p.path:KEYWORD", "items.qty:LONG"),
            ALL_ROWS.stream().map(r -> row(r.get(0), "/" + r.get(1), r.get(3))).toList()
        );
    }

    /**
     * {@code MIN} and {@code MAX} after the expansion are of element rows, not of the file's statistics, which have no
     * element column. A group by an element column has a group for each of its values.
     */
    public void testStatsAfterTheExpansion() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS mn = MIN(items.qty), mx = MAX(items.qty), top = MAX(id), low = MIN(id)",
            List.of("mn:LONG", "mx:LONG", "top:LONG", "low:LONG"),
            List.of(row(1L, 3L, 4L, 1L))
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | STATS c = COUNT(*), q = MAX(items.qty) BY items.sku | SORT items.sku",
            List.of("c:LONG", "q:LONG", "items.sku:KEYWORD"),
            List.of(row(1L, 1L, "x"), row(1L, 2L, "y"), row(1L, 3L, "z"), row(3L, null, null))
        );
    }

    /** {@code LIMIT 1 BY id} after the expansion keeps one element row of each parent row. */
    public void testLimitByAfterTheExpansion() throws Exception {
        registerItems();
        List<List<Object>> idAndQty = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();
        try (var response = run(syncEsqlQueryRequest("FROM items | NESTED_EXPAND items | LIMIT 1 BY id | SORT id | KEEP id, items.qty"))) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.stream().map(r -> r.get(0)).toList(), equalTo(List.of(1L, 2L, 3L, 4L)));
            for (List<Object> r : rows) {
                assertThat(idAndQty, hasItem(r));
            }
        }
    }

    /**
     * File metadata columns with the expansion: each element row has its file's name, and the record reference of its parent
     * row, so the elements of one row share it and are told from those of another.
     */
    public void testFileMetadataWithTheExpansion() throws Exception {
        registerItems();
        assertColumnsAndRows(
            "FROM items METADATA _file.name | NESTED_EXPAND items | SORT id, items.qty | KEEP id, _file.name, items.qty",
            List.of("id:LONG", "_file.name:KEYWORD", "items.qty:LONG"),
            ALL_ROWS.stream().map(r -> row(r.get(0), "items.parquet", r.get(3))).toList()
        );
        Map<Object, Object> parentRefs = new HashMap<>();
        try (var response = run(syncEsqlQueryRequest("FROM items METADATA _file.record_ref | SORT id | KEEP id, _file.record_ref"))) {
            for (List<Object> r : getValuesList(response)) {
                assertThat(r.get(1), notNullValue());
                parentRefs.put(r.get(0), r.get(1));
            }
        }
        assertThat(new HashSet<>(parentRefs.values()), hasSize(4));
        assertColumnsAndRows(
            "FROM items METADATA _file.record_ref | NESTED_EXPAND items | SORT id, items.qty | KEEP id, items.qty, _file.record_ref",
            List.of("id:LONG", "items.qty:LONG", "_file.record_ref:LONG"),
            ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3), parentRefs.get(r.get(0)))).toList()
        );
    }

    /** An element column can be renamed and dropped after the expansion like any other column. */
    public void testRenameAndDropOfAnElementColumnAfterTheExpansion() throws Exception {
        registerItems();
        List<List<Object>> idAndQty = ALL_ROWS.stream().map(r -> row(r.get(0), r.get(3))).toList();
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | RENAME items.qty AS q | SORT id, q | KEEP id, q",
            List.of("id:LONG", "q:LONG"),
            idAndQty
        );
        assertColumnsAndRows(
            "FROM items | NESTED_EXPAND items | DROP name, items.sku, items.tags, events | SORT id, items.qty",
            List.of("id:LONG", "items.qty:LONG"),
            idAndQty
        );
    }

    /** Full-text functions on an element column match the element's own value. */
    public void testFullTextFunctionsOnAnElementColumn() throws Exception {
        registerItems();
        for (String condition : List.of("MATCH(items.sku, \"y\")", "items.sku : \"y\"", "MATCH_PHRASE(items.sku, \"y\")")) {
            assertColumnsAndRows(
                "FROM items | NESTED_EXPAND items | WHERE " + condition + " | KEEP id, items.sku",
                List.of("id:LONG", "items.sku:KEYWORD"),
                List.of(row(1L, "y"))
            );
        }
    }

    /** A dataset partitioned in directories: the partition column is a parent column of each element row. */
    public void testHivePartitionedDataset() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        Path root = createTempDir().resolve("partitioned");
        for (int p = 1; p <= 2; p++) {
            Path dir = root.resolve("p=" + p);
            Files.createDirectories(dir);
            long base = p * 10L;
            writeParquet(dir.resolve("part.parquet"), "message m { required int64 id; " + ITEMS_LIST + " }", 2, 1024, (g, r) -> {
                g.add("id", base + r);
                Group items = g.addGroup("items");
                for (int k = 0; k <= r; k++) {
                    items.addGroup("list").addGroup("element").append("sku", "s" + k).append("qty", base + r + k);
                }
            });
        }
        // Every file in every partition directory
        String files = "**/*.parquet";
        registerDataset("partitioned", StoragePath.fileUri(root) + "/" + files, Map.of());
        List<String> columns = List.of("p:INTEGER", "id:LONG", "items.qty:LONG");
        List<List<Object>> all = List.of(
            row(1, 10L, 10L),
            row(1, 11L, 11L),
            row(1, 11L, 12L),
            row(2, 20L, 20L),
            row(2, 21L, 21L),
            row(2, 21L, 22L)
        );
        assertColumnsAndRows("FROM partitioned | NESTED_EXPAND items | SORT id, items.qty | KEEP p, id, items.qty", columns, all);
        for (String query : List.of(
            "FROM partitioned | WHERE p == 2 | NESTED_EXPAND items | SORT id, items.qty | KEEP p, id, items.qty",
            "FROM partitioned | NESTED_EXPAND items | WHERE p == 2 | SORT id, items.qty | KEEP p, id, items.qty"
        )) {
            assertColumnsAndRows(query, columns, all.subList(3, 6));
        }
        assertColumnsAndRows(
            "FROM partitioned | NESTED_EXPAND items | STATS c = COUNT(*) BY p | SORT p",
            List.of("c:LONG", "p:INTEGER"),
            List.of(row(3L, 1), row(3L, 2))
        );
    }

    /**
     * A declared mapping reads the parent column {@code name} as a number. The third row's {@code x} cannot be read: by
     * default the query fails, under {@code null_field} it reads null, and under {@code skip_row} the row and so its elements
     * are dropped.
     */
    public void testDeclaredMappingAndErrorModes() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        Path file = writeParquet(
            createTempDir().resolve("numbers.parquet"),
            "message m { required int64 id; optional binary name (UTF8); " + ITEMS_LIST + " }",
            4,
            1024,
            (g, r) -> {
                g.add("id", r + 1L);
                g.add("name", r == 2 ? "x" : String.valueOf(r * 10));
                g.addGroup("items").addGroup("list").addGroup("element").append("sku", "s" + r).append("qty", r * 10L);
            }
        );
        LinkedHashMap<String, DatasetFieldMapping> declared = new LinkedHashMap<>();
        declared.put("name", new DatasetFieldMapping("long", null));
        String query = "FROM %s | NESTED_EXPAND items | SORT id | KEEP id, name, items.qty";
        List<String> columns = List.of("id:LONG", "name:LONG", "items.qty:LONG");

        registerNonStrictDataset("numbers", StoragePath.fileUri(file), declared, Map.of());
        Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest(String.format(Locale.ROOT, query, "numbers"))).close());
        assertThat(e.getMessage(), containsString("column [name]: cannot read [keyword] as [long]: Cannot parse number [x]"));

        registerNonStrictDataset("numbers_null", StoragePath.fileUri(file), declared, Map.of("error_mode", "null_field"));
        assertColumnsAndRows(
            String.format(Locale.ROOT, query, "numbers_null"),
            columns,
            List.of(row(1L, 0L, 0L), row(2L, 10L, 10L), row(3L, null, 20L), row(4L, 30L, 30L))
        );

        registerNonStrictDataset("numbers_skip", StoragePath.fileUri(file), declared, Map.of("error_mode", "skip_row"));
        assertColumnsAndRows(
            String.format(Locale.ROOT, query, "numbers_skip"),
            columns,
            List.of(row(1L, 0L, 0L), row(2L, 10L, 10L), row(4L, 30L, 30L))
        );
    }

    /**
     * One file's element holds {@code code} inside a struct {@code meta}, the other's a field named {@code meta.code}. Both
     * are the element field {@code items.meta.code}, as a document's {@code {"meta": {"code": 11}}} and
     * {@code {"meta.code": 22}} are the one field of an index: whichever file the schema comes from, the two are read as
     * one field, and a file whose field has another type reads null with a warning. Merging the schemas finds two fields
     * at that path, which is a field whose type cannot be told, and a strict schema refuses files that differ.
     */
    public void testElementFieldWithADotInItsNameInOneFile() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        String query = "FROM %s | NESTED_EXPAND items | SORT id | KEEP id, items.qty, items.meta.code";
        for (boolean structFirst : List.of(true, false)) {
            Path dir = writeStructAndDottedFiles("optional int64 meta.code;", 22L, structFirst);
            String suffix = structFirst ? "_struct_first" : "_dotted_first";

            String first = registerDataset("first" + suffix, StoragePath.fileUri(dir) + "/*.parquet", schemaResolution("first_file_wins"));
            Outcome read = outcome(String.format(Locale.ROOT, query, first));
            assertThat(read.columns(), equalTo(List.of("id:LONG", "items.qty:LONG", "items.meta.code:LONG")));
            assertThat(read.rows(), equalTo(List.of(row(1L, 1L, 11L), row(2L, 2L, 22L))));
            assertThat(read.warnings(), equalTo(List.of()));

            String union = registerDataset("union" + suffix, StoragePath.fileUri(dir) + "/*.parquet", schemaResolution("union_by_name"));
            Outcome merged = outcome(String.format(Locale.ROOT, query, union));
            assertThat(merged.columns(), equalTo(List.of("id:LONG", "items.qty:LONG", "items.meta.code:UNSUPPORTED")));
            assertThat(merged.rows(), equalTo(List.of(row(1L, 1L, null), row(2L, 2L, null))));
            assertThat(merged.warnings(), equalTo(List.of()));

            String strict = registerDataset("strict" + suffix, StoragePath.fileUri(dir) + "/*.parquet", schemaResolution("strict"));
            Exception e = expectThrows(Exception.class, () -> run(syncEsqlQueryRequest(String.format(Locale.ROOT, query, strict))).close());
            String structFile = structFirst ? "a.parquet" : "b.parquet";
            String dottedFile = structFirst ? "b.parquet" : "a.parquet";
            assertThat(e.getMessage(), containsString("[" + dottedFile + "] has no column [items.meta], which [" + structFile + "] has"));
        }
    }

    /** Where the field named {@code meta.code} has another type, the file whose type the schema does not have reads null. */
    public void testElementFieldWithADotInItsNameOfAnotherType() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        String query = "FROM %s | NESTED_EXPAND items | SORT id | KEEP id, items.qty, items.meta.code";
        for (boolean structFirst : List.of(true, false)) {
            Path dir = writeStructAndDottedFiles("optional binary meta.code (UTF8);", "v22", structFirst);
            String name = registerDataset(
                "typed" + (structFirst ? "_struct_first" : "_dotted_first"),
                StoragePath.fileUri(dir) + "/*.parquet",
                schemaResolution("first_file_wins")
            );
            Outcome read = outcome(String.format(Locale.ROOT, query, name));
            if (structFirst) {
                assertThat(read.columns(), equalTo(List.of("id:LONG", "items.qty:LONG", "items.meta.code:LONG")));
                assertThat(read.rows(), equalTo(List.of(row(1L, 1L, 11L), row(2L, 2L, null))));
            } else {
                assertThat(read.columns(), equalTo(List.of("id:LONG", "items.qty:LONG", "items.meta.code:KEYWORD")));
                assertThat(read.rows(), equalTo(List.of(row(1L, 1L, null), row(2L, 2L, "v22"))));
            }
            String reason = structFirst
                ? "column [items.meta.code]: [keyword] in the file, [long] in the query"
                : "column [items.meta.code]: [long] in the file, [keyword] in the query";
            assertThat(read.warnings(), hasItem(containsString("Some columns in [b.parquet] have a type the query cannot read")));
            assertThat(read.warnings(), hasItem(containsString(reason)));
        }
    }

    /** With {@code first_file_wins}, files in order of name, so the schema is {@code a.parquet}'s. */
    private static Map<String, Object> schemaResolution(String mode) {
        return mode.equals("first_file_wins")
            ? Map.of("schema_resolution", mode, "file_sort_by", "name")
            : Map.of("schema_resolution", mode);
    }

    /**
     * Writes {@code a.parquet} and {@code b.parquet}. The file with the struct has {@code id} 1 and {@code meta.code} 11, and
     * is {@code a.parquet} when {@code structFirst}; the one with {@code dottedField} has {@code id} 2 and {@code dottedValue}.
     */
    private Path writeStructAndDottedFiles(String dottedField, Object dottedValue, boolean structFirst) throws IOException {
        Path dir = createTempDir().resolve("dotted");
        Files.createDirectories(dir);
        String struct = "message m { required int64 id; " + elementWith("optional group meta { optional int64 code; }") + " }";
        writeParquet(dir.resolve(structFirst ? "a.parquet" : "b.parquet"), struct, 1, 1024, (g, r) -> {
            g.add("id", 1L);
            Group element = g.addGroup("items").addGroup("list").addGroup("element");
            element.add("qty", 1L);
            element.addGroup("meta").add("code", 11L);
        });
        String dotted = "message m { required int64 id; " + elementWith(dottedField) + " }";
        writeParquet(dir.resolve(structFirst ? "b.parquet" : "a.parquet"), dotted, 1, 1024, (g, r) -> {
            g.add("id", 2L);
            Group element = g.addGroup("items").addGroup("list").addGroup("element");
            element.add("qty", 2L);
            if (dottedValue instanceof Long value) {
                element.add("meta.code", value);
            } else {
                element.add("meta.code", (String) dottedValue);
            }
        });
        return dir;
    }

    private static String elementWith(String fields) {
        return "optional group items (LIST) { repeated group list { optional group element { optional int64 qty; " + fields + " } } }";
    }

    /** @param warnings the warnings about reading a column, without those about settings or limits */
    private record Outcome(List<String> columns, List<List<Object>> rows, List<String> warnings) {}

    /** Runs {@code query} on a node and returns what it answered along with its warnings. */
    private Outcome outcome(String query) throws InterruptedException {
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Outcome> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        client(coordinator.getName()).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query), ActionListener.wrap(response -> {
            try {
                ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator.getName())
                    .getThreadPool()
                    .getThreadContext();
                List<String> warnings = threadContext.getResponseHeaders()
                    .getOrDefault("Warning", List.of())
                    .stream()
                    .filter(w -> w.contains("column [") || w.contains("returning null"))
                    .toList();
                List<String> columns = response.columns().stream().map(c -> c.name() + ":" + c.type()).toList();
                result.set(new Outcome(columns, getValuesList(response), warnings));
            } finally {
                latch.countDown();
            }
        }, e -> {
            failure.set(e);
            latch.countDown();
        }));
        assertTrue("query did not complete within timeout", latch.await(1, TimeUnit.MINUTES));
        if (failure.get() != null) {
            throw new AssertionError(query, failure.get());
        }
        return result.get();
    }

    private static final String ITEMS_LIST = """
        optional group items (LIST) {
          repeated group list {
            optional group element {
              optional binary sku (UTF8);
              optional int64 qty;
            }
          }
        }
        """;

    /**
     * Asserts the query returns {@code size} rows, or at most all of them for {@code -1}, each one of {@code all} and none
     * more often than {@code all} has it. Returns the number of rows.
     */
    private int assertSomeOf(String query, int size, List<List<Object>> all) {
        try (var response = run(syncEsqlQueryRequest(query))) {
            List<List<Object>> rows = getValuesList(response);
            if (size >= 0) {
                assertThat(query, rows, hasSize(size));
            } else {
                assertThat(query, rows.size(), lessThanOrEqualTo(all.size()));
            }
            List<List<Object>> left = new ArrayList<>(all);
            for (List<Object> r : rows) {
                assertTrue(query + ": " + r + " is not one of the rows left of " + all, left.remove(r));
            }
            return rows.size();
        }
    }

    /** A lookup index {@code lk} with {@code id} and {@code note}: {@code 1, one} and {@code 4, four}. */
    private void createLookupIndex() {
        assertAcked(
            indicesAdmin().prepareCreate("lk")
                .setSettings(Settings.builder().put("index.mode", "lookup").put("index.number_of_shards", 1))
                .setMapping("id", "type=long", "note", "type=keyword")
        );
        prepareIndex("lk").setSource("id", 1L, "note", "one").get();
        prepareIndex("lk").setSource("id", 4L, "note", "four").get();
        refresh("lk");
    }

    /**
     * Every row of {@code items}, sorted by {@code id} and {@code items.qty}: {@code id}, {@code name}, {@code items.sku} and
     * {@code items.qty}.
     */
    private static final List<List<Object>> ALL_ROWS = List.of(
        row(1L, "a", "x", 1L),
        row(1L, "a", "y", 2L),
        row(2L, "b", null, null),
        row(3L, "c", null, null),
        row(4L, "d", "z", 3L),
        row(4L, "d", null, null)
    );

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    /**
     * Registers {@code items}: {@code id}, {@code name}, a list of structs {@code items} with {@code sku}, {@code qty} and a
     * list of keywords {@code tags}, and a list of structs {@code events} with {@code start}. Row 1 has two elements, row 2 a
     * null list, row 3 an empty list, and row 4 a null element and then one more.
     */
    private void registerItems() throws IOException {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
        MessageType schema = MessageTypeParser.parseMessageType(ITEMS_SCHEMA);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group one = factory.newGroup().append("id", 1L).append("name", "a");
            Group oneItems = one.addGroup("items");
            Group x = oneItems.addGroup("list").addGroup("element").append("sku", "x").append("qty", 1L);
            x.addGroup("tags").addGroup("list").append("element", "t1");
            oneItems.addGroup("list").addGroup("element").append("sku", "y").append("qty", 2L);
            one.addGroup("events").addGroup("list").addGroup("element").append("start", 100L);
            writer.write(one);
            writer.write(factory.newGroup().append("id", 2L).append("name", "b"));
            Group three = factory.newGroup().append("id", 3L).append("name", "c");
            three.addGroup("items");
            writer.write(three);
            Group four = factory.newGroup().append("id", 4L).append("name", "d");
            Group fourItems = four.addGroup("items");
            fourItems.addGroup("list");
            fourItems.addGroup("list").addGroup("element").append("sku", "z").append("qty", 3L);
            writer.write(four);
        }
        Path file = createTempDir().resolve("items.parquet");
        Files.write(file, baos.toByteArray());
        registerDataset("items", StoragePath.fileUri(file), Map.of());
    }

    static final String ITEMS_SCHEMA = """
        message test {
          required int64 id;
          optional binary name (UTF8);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary sku (UTF8);
                optional int64 qty;
                optional group tags (LIST) {
                  repeated group list {
                    optional binary element (UTF8);
                  }
                }
              }
            }
          }
          optional group events (LIST) {
            repeated group list {
              optional group element {
                optional int64 start;
              }
            }
          }
        }
        """;

    private void assertRefused(String query, String message) {
        assertRefused(syncEsqlQueryRequest(query), message);
    }

    private void assertRefused(EsqlQueryRequest request, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> run(request).close());
        assertThat(e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    private void assertColumnsAndRows(String query, List<String> columns, List<List<Object>> rows) {
        try (var response = run(syncEsqlQueryRequest(query))) {
            assertThat(response.columns().stream().map(c -> c.name() + ":" + c.type()).toList(), equalTo(columns));
            assertThat(getValuesList(response), equalTo(rows));
        }
    }

    private Path writeListOfStructsParquetFile() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int64 id;
              optional group answers (LIST) {
                repeated group list {
                  optional group element {
                    optional binary type (UTF8);
                    optional int32 ttl;
                  }
                }
              }
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int64 value;
                }
              }
            }
            """);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < 2; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                Group answers = g.addGroup("answers");
                answers.addGroup("list").addGroup("element").append("type", "A").append("ttl", i);
                answers.addGroup("list").addGroup("element").append("type", "CNAME").append("ttl", i);
                g.addGroup("m").addGroup("key_value").append("key", "k" + i).append("value", (long) i);
                writer.write(g);
            }
        }
        Path file = createTempDir().resolve("list_of_structs.parquet");
        Files.write(file, baos.toByteArray());
        return file;
    }

    private Path writeMapParquetFile(int rowCount) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int64 value;
                }
              }
              optional group tags (LIST) {
                repeated group list {
                  optional binary element (UTF8);
                }
              }
            }
            """);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                Group m = g.addGroup("m");
                m.addGroup("key_value").append("key", "k" + i).append("value", (long) (i * 10));
                m.addGroup("key_value").append("key", "j" + i).append("value", (long) (i * 10 + 1));
                Group tags = g.addGroup("tags");
                tags.addGroup("list").append("element", "t" + i);
                writer.write(g);
            }
        }

        Path tempFile = createTempDir().resolve("map_column_test.parquet");
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }
}
