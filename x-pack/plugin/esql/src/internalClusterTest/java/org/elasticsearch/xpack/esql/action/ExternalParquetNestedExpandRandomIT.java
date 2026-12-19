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
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * {@code NESTED_EXPAND} over random Parquet files, compared with the expansion computed here. Lists are null, empty, short
 * or up to 50,000 elements long; elements and their fields may be null; row groups and pages have random sizes, so a list
 * goes over several batches and a limit ends inside rows and row groups. The data comes from a seed that every assertion
 * message prints, and the queries from the test's own seed.
 */
public class ExternalParquetNestedExpandRandomIT extends AbstractExternalDataSourceIT {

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

    /** An element; {@code null} in a list is a null element. */
    private record Element(@Nullable String sku, @Nullable Long qty) {}

    /** A row of a file; {@code items} is {@code null} for a null list. */
    private record FileRow(long id, String name, @Nullable List<Element> items) {}

    /** A row of the expansion. */
    private record Expanded(long id, String name, @Nullable String sku, @Nullable Long qty) {
        List<Object> idSkuQty() {
            return Arrays.asList(id, sku, qty);
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND_DATASET.isEnabled());
    }

    public void testOneFile() throws IOException {
        runRandomQueries(1);
    }

    public void testSeveralFiles() throws IOException {
        runRandomQueries(between(2, 4));
    }

    private void runRandomQueries(int files) throws IOException {
        long dataSeed = randomLong();
        Random data = new Random(dataSeed);
        Path dir = createTempDir().resolve("random");
        Files.createDirectories(dir);
        List<FileRow> rows = new ArrayList<>();
        StringBuilder layout = new StringBuilder();
        int bigBudget = 120_000;
        long nextId = 0;
        for (int f = 0; f < files; f++) {
            int rowCount = 1 + data.nextInt(400);
            List<FileRow> fileRows = new ArrayList<>();
            for (int r = 0; r < rowCount; r++) {
                nextId += 1 + data.nextInt(3);
                int length = listLength(data, bigBudget);
                if (length > 100) {
                    bigBudget -= length;
                }
                fileRows.add(new FileRow(nextId, "n" + nextId, length < 0 ? null : elements(data, length)));
            }
            int rowGroupRows = 1 + data.nextInt(data.nextBoolean() ? 20 : 400);
            int pageSize = new int[] { 64, 256, 1024, 8 * 1024, 1024 * 1024 }[data.nextInt(5)];
            boolean dictionary = data.nextBoolean();
            write(dir.resolve(String.format(Locale.ROOT, "part-%02d.parquet", f)), fileRows, rowGroupRows, pageSize, dictionary);
            layout.append(
                String.format(Locale.ROOT, " [file %d: %d rows, %d rows a row group, %d byte pages]", f, rowCount, rowGroupRows, pageSize)
            );
            rows.addAll(fileRows);
        }
        List<Expanded> all = expand(rows);
        String context = "data seed [" + dataSeed + "]" + layout;
        logger.info("random NESTED_EXPAND over {} expanded rows, {}", all.size(), context);
        String dataset = registerDataset("random_expand", glob(dir), Map.of());
        String from = "FROM " + dataset;

        // Every row, by parent
        assertByParent(from + " | NESTED_EXPAND items", all, context);

        // A parent filter before or after the expansion
        for (int i = 0; i < 3; i++) {
            long lo = randomFrom(rows).id();
            long hi = lo + between(0, 200);
            Predicate<Expanded> inRange = e -> e.id() >= lo && e.id() < hi;
            String condition = "id >= " + lo + " AND id < " + hi;
            String query = randomBoolean()
                ? from + " | WHERE " + condition + " | NESTED_EXPAND items"
                : from + " | NESTED_EXPAND items | WHERE " + condition;
            assertByParent(query, all.stream().filter(inRange).toList(), context);
        }

        // The longest row alone, by name, which no statistics can prune on
        FileRow longest = rows.stream().max(Comparator.comparingInt(r -> r.items() == null ? -1 : r.items().size())).orElseThrow();
        assertByParent(
            from + " | WHERE name == \"" + longest.name() + "\" | NESTED_EXPAND items",
            all.stream().filter(e -> e.id() == longest.id()).toList(),
            context
        );

        // A limit, alone and after a parent filter
        for (int i = 0; i < 4; i++) {
            int limit = between(0, all.size() + 10);
            assertCount(from + " | NESTED_EXPAND items | LIMIT " + limit + " | STATS c = COUNT(*)", Math.min(limit, all.size()), context);
            long lo = randomFrom(rows).id();
            long n = all.stream().filter(e -> e.id() >= lo).count();
            String where = "WHERE id >= " + lo;
            String query = randomBoolean()
                ? from + " | " + where + " | NESTED_EXPAND items | LIMIT " + limit
                : from + " | NESTED_EXPAND items | " + where + " | LIMIT " + limit;
            assertCount(query + " | STATS c = COUNT(*)", Math.min(limit, n), context);
        }

        // The rows a limit returns are rows of the expansion
        for (int i = 0; i < 3; i++) {
            int limit = between(1, Math.min(all.size() + 10, 10_000));
            String query = from + " | NESTED_EXPAND items | LIMIT " + limit + " | KEEP id, items.sku, items.qty";
            assertRowsOf(query, Math.min(limit, all.size()), all.stream().map(Expanded::idSkuQty).toList(), context);
        }

        // A sort with a limit gives the first values of the sort key
        for (int i = 0; i < 4; i++) {
            assertTopN(from, all, context);
        }

        // A condition on an element field, with and without a limit
        for (int i = 0; i < 3; i++) {
            long threshold = randomLongBetween(-1_000_000_000L, 1_000_000_000L);
            List<Expanded> above = all.stream().filter(e -> e.qty() != null && e.qty() > threshold).toList();
            String query = from + " | NESTED_EXPAND items | WHERE items.qty > " + threshold;
            assertRows(
                query + " | STATS c = COUNT(*), s = SUM(items.qty)",
                List.of(Arrays.asList((long) above.size(), above.isEmpty() ? null : above.stream().mapToLong(Expanded::qty).sum())),
                context
            );
            int limit = between(0, above.size() + 5);
            assertCount(query + " | LIMIT " + limit + " | STATS c = COUNT(*)", Math.min(limit, above.size()), context);
            String sku = "s" + between(0, 5);
            long withSku = all.stream().filter(e -> sku.equals(e.sku())).count();
            assertCount(from + " | NESTED_EXPAND items | WHERE items.sku == \"" + sku + "\" | STATS c = COUNT(*)", withSku, context);
        }
    }

    /** -1 for a null list, else the number of elements: mostly a few, sometimes thousands. */
    private static int listLength(Random data, int bigBudget) {
        int kind = data.nextInt(100);
        if (kind < 10) {
            return -1;
        }
        if (kind < 20) {
            return 0;
        }
        if (kind < 23 && bigBudget > 1000) {
            return 1000 + data.nextInt(Math.min(50_000, bigBudget) - 999);
        }
        return 1 + data.nextInt(8);
    }

    private static List<Element> elements(Random data, int length) {
        List<Element> elements = new ArrayList<>(length);
        for (int k = 0; k < length; k++) {
            if (data.nextInt(100) < 5) {
                elements.add(null);
            } else {
                String sku = data.nextInt(10) == 0 ? null : "s" + data.nextInt(6);
                Long qty = data.nextInt(10) == 0 ? null : (long) (data.nextInt(2_000_000_001) - 1_000_000_000);
                elements.add(new Element(sku, qty));
            }
        }
        return elements;
    }

    /** One row per element; a null list, an empty list and a null element each give one row of nulls. */
    private static List<Expanded> expand(List<FileRow> rows) {
        List<Expanded> out = new ArrayList<>();
        for (FileRow row : rows) {
            if (row.items() == null || row.items().isEmpty()) {
                out.add(new Expanded(row.id(), row.name(), null, null));
                continue;
            }
            for (Element e : row.items()) {
                out.add(e == null ? new Expanded(row.id(), row.name(), null, null) : new Expanded(row.id(), row.name(), e.sku(), e.qty()));
            }
        }
        return out;
    }

    private static void write(Path target, List<FileRow> rows, int rowGroupRows, int pageSize, boolean dictionary) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupRowCountLimit(rowGroupRows)
                .withRowGroupSize(Long.MAX_VALUE)
                .withPageSize(pageSize)
                .withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1)
                .withDictionaryEncoding(dictionary)
                .build()
        ) {
            for (FileRow row : rows) {
                Group g = factory.newGroup().append("id", row.id()).append("name", row.name());
                if (row.items() != null) {
                    Group items = g.addGroup("items");
                    for (Element e : row.items()) {
                        Group list = items.addGroup("list");
                        if (e != null) {
                            Group element = list.addGroup("element");
                            if (e.sku() != null) {
                                element.append("sku", e.sku());
                            }
                            if (e.qty() != null) {
                                element.append("qty", e.qty());
                            }
                        }
                    }
                }
                writer.write(g);
            }
        }
        Files.write(target, baos.toByteArray());
    }

    /** Rows, element fields and the sum of {@code qty} for each parent, which is at most a few thousand rows. */
    private void assertByParent(String expandQuery, List<Expanded> expected, String context) {
        Map<Long, long[]> counts = new TreeMap<>();
        Map<Long, Long> sums = new HashMap<>();
        for (Expanded e : expected) {
            long[] c = counts.computeIfAbsent(e.id(), k -> new long[3]);
            c[0]++;
            c[1] += e.qty() == null ? 0 : 1;
            c[2] += e.sku() == null ? 0 : 1;
            if (e.qty() != null) {
                sums.merge(e.id(), e.qty(), Long::sum);
            }
        }
        List<List<Object>> rows = new ArrayList<>();
        counts.forEach((id, c) -> rows.add(Arrays.asList(c[0], c[1], c[2], sums.get(id), id)));
        assertRows(
            expandQuery
                + " | STATS c = COUNT(*), q = COUNT(items.qty), k = COUNT(items.sku), s = SUM(items.qty) BY id | SORT id | LIMIT 10000",
            rows,
            context
        );
    }

    private void assertTopN(String from, List<Expanded> all, String context) {
        String key = randomFrom("id", "items.qty", "name");
        boolean desc = randomBoolean();
        boolean nullsFirst = randomBoolean();
        int limit = between(1, 1000);
        Comparator<Object> values = (a, b) -> cast(a).compareTo(b);
        Comparator<Object> order = desc ? values.reversed() : values;
        // Nulls are placed as asked whatever the direction
        Comparator<Object> withNulls = (a, b) -> {
            if (a == null || b == null) {
                return a == b ? 0 : (a == null) == nullsFirst ? -1 : 1;
            }
            return order.compare(a, b);
        };
        List<Object> keys = all.stream().map(e -> switch (key) {
            case "id" -> (Object) e.id();
            case "items.qty" -> e.qty();
            case "name" -> e.name();
            default -> throw new AssertionError(key);
        }).sorted(withNulls).limit(limit).toList();
        String query = from
            + " | NESTED_EXPAND items | SORT "
            + key
            + (desc ? " DESC" : " ASC")
            + (nullsFirst ? " NULLS FIRST" : " NULLS LAST")
            + " | LIMIT "
            + limit
            + " | KEEP "
            + key
            + (key.equals("id") ? "" : ", id")
            + (key.equals("items.qty") ? "" : ", items.qty");
        QueryPragmas pragmas = pragmas();
        try (var response = run(request(query, pragmas))) {
            List<List<Object>> rows = getValuesList(response);
            String message = query + " with " + pragmas.getSettings() + ", " + context;
            assertThat(message, rows.stream().map(r -> r.get(0)).toList(), equalTo(keys));
        }
    }

    @SuppressWarnings("unchecked")
    private static Comparable<Object> cast(Object value) {
        return (Comparable<Object>) value;
    }

    private void assertRowsOf(String query, long size, List<List<Object>> all, String context) {
        QueryPragmas pragmas = pragmas();
        try (var response = run(request(query, pragmas))) {
            List<List<Object>> rows = getValuesList(response);
            String message = query + " with " + pragmas.getSettings() + ", " + context;
            assertThat(message, rows, hasSize((int) size));
            Map<List<Object>, Integer> left = new HashMap<>();
            for (List<Object> r : all) {
                left.merge(r, 1, Integer::sum);
            }
            for (List<Object> r : rows) {
                Integer n = left.get(r);
                assertTrue(message + ": a row that the data does not have, or has fewer times: " + r, n != null && n > 0);
                left.put(r, n - 1);
            }
        }
    }

    private void assertCount(String query, long expected, String context) {
        assertRows(query, List.of(List.of(expected)), context);
    }

    private void assertRows(String query, List<List<Object>> expected, String context) {
        QueryPragmas pragmas = pragmas();
        try (var response = run(request(query, pragmas))) {
            assertThat(query + " with " + pragmas.getSettings() + ", " + context, getValuesList(response), equalTo(expected));
        }
    }

    /** Random pragmas, among them small pages, and sometimes the files read on every data node. */
    private static QueryPragmas pragmas() {
        Settings.Builder settings = Settings.builder().put(randomPragmas().getSettings());
        if (canUseQueryPragmas() && randomBoolean()) {
            settings.put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin");
        }
        return new QueryPragmas(settings.build());
    }

    private static EsqlQueryRequest request(String query, QueryPragmas pragmas) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(pragmas);
        request.acceptedPragmaRisks(true);
        return request;
    }

    private static String glob(Path dir) {
        String uri = StoragePath.fileUri(dir);
        return (uri.endsWith("/") ? uri : uri + "/") + "*.parquet";
    }
}
