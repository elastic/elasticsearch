/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.CsvSpecReader;
import org.elasticsearch.xpack.esql.SpecReader;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;

/**
 * Runs each query of {@code nested_expand.csv-spec} that reads {@code nested_orders} or {@code nested_notes} over the index,
 * and again over a Parquet dataset of the same data, and compares the answers. The two may differ only in the ways this
 * test allows: a dataset reads {@code text} as {@code keyword}, so a full-text function may match other rows; it keeps the
 * other list as an {@code unsupported} column; and it refuses some shapes the index runs, with a message on the list below.
 * Numbers are compared by value, so {@code integer} and {@code long} agree. Any other difference fails.
 */
public class ExternalParquetNestedExpandIndexParityIT extends AbstractExternalDataSourceIT {

    /** Refusals of a dataset query that the index runs, each a documented limit of the expansion over a dataset. */
    private static final List<String> ALLOWED_REFUSALS = List.of(
        "cannot run before [NESTED_EXPAND",
        "NESTED_ANY is not supported over a dataset",
        "a query can expand one column of a dataset",
        "function cannot be used after NESTED_EXPAND",
        // A keyword child takes no full-text options
        "option is not supported for [MATCH] on non-index-mapped, non-TEXT field"
    );

    private static final Pattern FULL_TEXT = Pattern.compile("\\b(MATCH|MATCH_PHRASE|QSTR|KQL)\\s*\\(|:\\s*\"", Pattern.CASE_INSENSITIVE);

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

    public void testIndexQueriesOverADataset() throws Exception {
        loadOrders();
        loadNotes();
        URL spec = getClass().getResource("/nested_expand.csv-spec");
        List<Object[]> cases = SpecReader.readScriptSpec(List.of(Objects.requireNonNull(spec)), CsvSpecReader::specParser);
        List<String> differences = new ArrayList<>();
        int equal = 0;
        int allowed = 0;
        int skipped = 0;
        for (Object[] c : cases) {
            String name = (String) c[2];
            CsvSpecReader.CsvTestCase testCase = (CsvSpecReader.CsvTestCase) c[4];
            String query = testCase.query.trim();
            if (readsOnlyTheNestedIndices(query) == false) {
                skipped++;
                continue;
            }
            String datasetQuery = query.replaceAll("\\bnested_orders\\b", "nested_orders_ds")
                .replaceAll("\\bnested_notes\\b", "nested_notes_ds");
            Answer index = answer(query);
            if (index.error != null) {
                // The index refuses it too, or needs something this cluster lacks
                skipped++;
                continue;
            }
            Answer dataset = answer(datasetQuery);
            String outcome;
            if (dataset.error != null) {
                if (ALLOWED_REFUSALS.stream().anyMatch(dataset.error::contains)) {
                    allowed++;
                    outcome = "refused as allowed: " + dataset.error;
                } else {
                    differences.add(name + ": the index answers, the dataset fails with [" + dataset.error + "]\n  " + datasetQuery);
                    outcome = "FAILED";
                }
            } else {
                String diff = compare(index, dataset);
                if (diff == null) {
                    equal++;
                    outcome = "equal";
                } else if (FULL_TEXT.matcher(query).find()) {
                    allowed++;
                    outcome = "full text over keyword differs: " + diff;
                } else {
                    differences.add(name + ": " + diff + "\n  " + datasetQuery);
                    outcome = "DIFFERENT";
                }
            }
            logger.info("parity [{}]: {}", name, outcome);
        }
        logger.info("parity: {} equal, {} allowed differences, {} skipped, {} differences", equal, allowed, skipped, differences.size());
        assertTrue("no query was compared", equal > 10);
        assertTrue("unexplained differences:\n" + String.join("\n", differences), differences.isEmpty());
    }

    private static boolean readsOnlyTheNestedIndices(String query) {
        if (query.startsWith("SET ") || query.contains("LOOKUP JOIN") || query.contains("ENRICH")) {
            return false;
        }
        var from = Pattern.compile("\\bFROM\\s+([^|()]+)").matcher(query);
        boolean any = false;
        while (from.find()) {
            for (String source : from.group(1).split(",")) {
                String s = source.trim();
                if (s.isEmpty()) {
                    continue;
                }
                if (s.equals("nested_orders") == false && s.equals("nested_notes") == false) {
                    return false;
                }
                any = true;
            }
        }
        return any;
    }

    private record Answer(List<String> columns, List<String> types, List<List<Object>> rows, String error) {}

    private Answer answer(String query) {
        try (var response = run(syncEsqlQueryRequest(query))) {
            List<String> columns = response.columns().stream().map(ColumnInfo::name).toList();
            List<String> types = response.columns().stream().map(ColumnInfo::outputType).toList();
            return new Answer(columns, types, getValuesList(response), null);
        } catch (Exception e) {
            return new Answer(null, null, null, e.getMessage());
        }
    }

    /**
     * The difference between the two answers, or {@code null} for none. A column only the dataset has must be
     * {@code unsupported} and is dropped. Values are compared as text after numbers are made longs, and rows as a sorted
     * list when the query does not sort.
     */
    private static String compare(Answer index, Answer dataset) {
        List<Integer> kept = new ArrayList<>();
        for (int i = 0; i < dataset.columns.size(); i++) {
            String column = dataset.columns.get(i);
            if (index.columns.contains(column)) {
                kept.add(i);
            } else if (dataset.types.get(i).equals("unsupported") == false) {
                return "the dataset has a column [" + column + "] of type [" + dataset.types.get(i) + "] the index lacks";
            }
        }
        List<String> columns = kept.stream().map(dataset.columns::get).toList();
        if (columns.equals(index.columns) == false) {
            return "columns " + index.columns + " over the index, " + dataset.columns + " over the dataset";
        }
        List<String> indexRows = index.rows.stream().map(r -> normalize(r, null)).toList();
        List<String> datasetRows = dataset.rows.stream().map(r -> normalize(r, kept)).toList();
        if (indexRows.equals(datasetRows)) {
            return null;
        }
        List<String> sortedIndex = indexRows.stream().sorted(Comparator.naturalOrder()).toList();
        List<String> sortedDataset = datasetRows.stream().sorted(Comparator.naturalOrder()).toList();
        if (sortedIndex.equals(sortedDataset)) {
            // Same rows in another order, which a query without a total sort allows
            return null;
        }
        return "rows " + indexRows + " over the index, " + datasetRows + " over the dataset";
    }

    private static String normalize(List<Object> row, List<Integer> kept) {
        List<String> values = new ArrayList<>();
        for (int i = 0; i < row.size(); i++) {
            if (kept != null && kept.contains(i) == false) {
                continue;
            }
            Object v = row.get(i);
            values.add(v instanceof Integer n ? String.valueOf(n.longValue()) : String.valueOf(v));
        }
        return String.join("|", values);
    }

    /** The rows of {@code nested_orders.csv}: order 1 has items a, b and event 10; order 2 none; order 3 item c, events 30, 31. */
    private void loadOrders() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate("nested_orders").setSettings(Settings.builder().put("index.number_of_shards", 1)).setMapping("""
                {"properties": {"id": {"type": "keyword"},
                  "items": {"type": "nested", "properties": {"sku": {"type": "keyword"}, "qty": {"type": "long"}}},
                  "events": {"type": "nested", "properties": {"start": {"type": "integer"}}}}}""")
        );
        BulkRequestBuilder bulk = client().prepareBulk("nested_orders").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(client().prepareIndex().setSource("""
            {"id": "1", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}], "events": [{"start": 10}]}""", XContentType.JSON));
        bulk.add(client().prepareIndex().setSource("{\"id\": \"2\"}", XContentType.JSON));
        bulk.add(client().prepareIndex().setSource("""
            {"id": "3", "items": [{"sku": "c", "qty": 5}], "events": [{"start": 30}, {"start": 31}]}""", XContentType.JSON));
        assertFalse(bulk.get().hasFailures());

        Path file = writeParquet(createTempDir().resolve("nested_orders.parquet"), """
            message m {
              optional binary id (UTF8);
              optional group items (LIST) { repeated group list { optional group element {
                optional binary sku (UTF8); optional int64 qty; } } }
              optional group events (LIST) { repeated group list { optional group element { optional int32 start; } } }
            }""", 3, 1024, (g, r) -> {
            switch (r) {
                case 0 -> {
                    g.add("id", "1");
                    Group items = g.addGroup("items");
                    items.addGroup("list").addGroup("element").append("sku", "a").append("qty", 1L);
                    items.addGroup("list").addGroup("element").append("sku", "b").append("qty", 2L);
                    g.addGroup("events").addGroup("list").addGroup("element").append("start", 10);
                }
                case 1 -> g.add("id", "2");
                case 2 -> {
                    g.add("id", "3");
                    g.addGroup("items").addGroup("list").addGroup("element").append("sku", "c").append("qty", 5L);
                    Group events = g.addGroup("events");
                    events.addGroup("list").addGroup("element").append("start", 30);
                    events.addGroup("list").addGroup("element").append("start", 31);
                }
                default -> throw new AssertionError(r);
            }
        });
        registerDataset("nested_orders_ds", StoragePath.fileUri(file), Map.of());
    }

    /** The rows of {@code nested_notes.csv}; {@code note} is {@code text} on the index and a string in the file. */
    private void loadNotes() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate("nested_notes").setSettings(Settings.builder().put("index.number_of_shards", 1)).setMapping("""
                {"properties": {"id": {"type": "keyword"}, "rank": {"type": "integer"},
                  "items": {"type": "nested", "properties": {"note": {"type": "text"}, "tag": {"type": "keyword"},
                    "qty": {"type": "integer"}, "flag": {"type": "boolean"}}}}}""")
        );
        record Note(String note, String tag, int qty, boolean flag) {}
        record Row(String id, Integer rank, List<Note> items) {}
        List<Row> rows = List.of(
            new Row("a", 1, List.of(new Note("hello world", "x1", 1, true), new Note("goodbye", "y", 2, false))),
            new Row("b", 2, List.of(new Note("say Hello there", "x2", 2, true))),
            new Row("c", null, null),
            new Row("d", 1, List.of(new Note("nothing", "x1", 1, false)))
        );
        BulkRequestBuilder bulk = client().prepareBulk("nested_notes").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (Row row : rows) {
            StringBuilder json = new StringBuilder("{\"id\": \"" + row.id() + "\"");
            if (row.rank() != null) {
                json.append(", \"rank\": ").append(row.rank());
            }
            if (row.items() != null) {
                json.append(", \"items\": [");
                for (int i = 0; i < row.items().size(); i++) {
                    Note n = row.items().get(i);
                    json.append(i == 0 ? "" : ", ")
                        .append(
                            String.format(
                                Locale.ROOT,
                                "{\"note\": \"%s\", \"tag\": \"%s\", \"qty\": %d, \"flag\": %s}",
                                n.note(),
                                n.tag(),
                                n.qty(),
                                n.flag()
                            )
                        );
                }
                json.append("]");
            }
            bulk.add(client().prepareIndex().setSource(json.append("}").toString(), XContentType.JSON));
        }
        assertFalse(bulk.get().hasFailures());

        Path file = writeParquet(createTempDir().resolve("nested_notes.parquet"), """
            message m {
              optional binary id (UTF8);
              optional int32 rank;
              optional group items (LIST) { repeated group list { optional group element {
                optional binary note (UTF8); optional binary tag (UTF8); optional int32 qty; optional boolean flag; } } }
            }""", rows.size(), 1024, (g, r) -> {
            Row row = rows.get(r);
            g.add("id", row.id());
            if (row.rank() != null) {
                g.add("rank", row.rank());
            }
            if (row.items() != null) {
                Group items = g.addGroup("items");
                for (Note n : row.items()) {
                    items.addGroup("list")
                        .addGroup("element")
                        .append("note", n.note())
                        .append("tag", n.tag())
                        .append("qty", n.qty())
                        .append("flag", n.flag());
                }
            }
        });
        registerDataset("nested_notes_ds", StoragePath.fileUri(file), Map.of());
    }
}
