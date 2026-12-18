/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Two Parquet files that hold one column as any two of the kinds below, under each schema resolution. Every aggregate, filter
 * and sort must agree with the rows: these can be answered from file statistics or skip a file, and the statistics describe a
 * file's own column, not what the dataset reads it as. Where the files are merged or must be equal, the rows themselves must be
 * what the test wrote.
 * <p>
 * Which values are null, how many row groups a file has, whether the column is a struct's field, whether the files are
 * partitioned, and whether both nodes read are random for each pair.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2)
public class ExternalParquetColumnKindMatrixIT extends AbstractExternalDataSourceIT {

    private static final int ROWS_PER_FILE = 6;
    /** The type of a list of structs, which no query sees: the result leaves the column out, and nothing reads it as a value. */
    private static final String NESTED = "nested";

    /** How a file holds {@code x}, and the type a query sees when every file holds it so. */
    private enum Column {
        ABSENT("", null),
        INT("optional int32 %s;", "integer"),
        LONG("optional int64 %s;", "long"),
        DOUBLE("optional double %s;", "double"),
        STRING("optional binary %s (STRING);", "keyword"),
        BSON("optional binary %s (BSON);", "unsupported"),
        LIST_OF_VALUES("optional group %s (LIST) { repeated group list { optional int64 element; } }", "long"),
        LIST_OF_STRUCTS("optional group %s (LIST) { repeated group list { optional group element { optional int64 v; } } }", NESTED),
        MAP("optional group %s (MAP) { repeated group key_value { required binary key (STRING); optional int64 value; } }", "unsupported");

        private final String schema;
        private final String type;

        Column(String schema, String type) {
            this.schema = schema;
            this.type = type;
        }

        private boolean isReadable() {
            return type != null && type.equals("unsupported") == false && type.equals(NESTED) == false;
        }

        /** Writes row {@code i} and returns what was written, or {@code null} for what a query cannot see. */
        private Object write(Group g, String x, int i) {
            switch (this) {
                case ABSENT -> {
                    return null;
                }
                case INT -> {
                    g.add(x, i);
                    return i;
                }
                case LONG -> {
                    g.add(x, (long) i);
                    return (long) i;
                }
                case DOUBLE -> {
                    g.add(x, i + 0.5);
                    return i + 0.5;
                }
                case STRING -> {
                    g.add(x, "s" + i);
                    return "s" + i;
                }
                case BSON -> {
                    g.add(x, "b" + i);
                    return null;
                }
                case LIST_OF_VALUES -> {
                    Group list = g.addGroup(x);
                    list.addGroup("list").add("element", (long) i);
                    list.addGroup("list").add("element", i + 1L);
                    return List.of((long) i, i + 1L);
                }
                case LIST_OF_STRUCTS -> {
                    g.addGroup(x).addGroup("list").addGroup("element").add("v", (long) i);
                    return null;
                }
                case MAP -> {
                    g.addGroup(x).addGroup("key_value").append("key", "k").append("value", (long) i);
                    return null;
                }
            }
            throw new AssertionError(this);
        }
    }

    private enum Nulls {
        NONE,
        SOME,
        ALL
    }

    private record Row(long id, Object x, Long s) {}

    /** The column under test. {@code {x}} in the queries below. */
    private static final String NAME = "s.x";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return canUseQueryPragmas() == false || randomBoolean()
            ? QueryPragmas.EMPTY
            : new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build());
    }

    public void testUnionByName() throws Exception {
        forEachPair((name, first, second) -> {
            List<Row> written = new ArrayList<>();
            Map<String, Object> settings = new HashMap<>(Map.of("schema_resolution", "union_by_name"));
            registerDataset(name, writeFiles(first, second, written, settings), settings);
            String type = unionType(first, second);
            List<Row> rows = written.stream().map(r -> new Row(r.id, as(type, r.x), r.s)).toList();
            assertQueries(name, type, rows, settings);
            if (settings.containsKey("partition_detection") && second != Column.ABSENT) {
                // A partition filter chooses the files before their schemas are merged, so the column is what the second file has.
                String from = "FROM " + name + " | WHERE p == 2";
                List<Row> alone = written.stream().filter(r -> r.id >= 100).map(r -> new Row(r.id, as(second.type, r.x), r.s)).toList();
                long values = alone.stream().mapToLong(r -> values(r).size()).sum();
                if (second.type.equals(NESTED)) {
                    assertQuery(second.type, from + " | SORT id | KEEP id, " + NAME, ids(alone, r -> true));
                } else {
                    assertQuery(second.type, from + " | SORT id | KEEP id, " + NAME, alone.stream().map(r -> row(r.id, r.x)).toList());
                    assertQuery(second.type, from + " | STATS c = COUNT(" + NAME + ")", List.of(row(values)));
                    assertQuery(second.type, from + " AND " + NAME + " IS NULL | SORT id | KEEP id", ids(alone, r -> r.x == null));
                }
            }
            if (count(rows, r -> r.s != null) > 0) {
                assertQuery(
                    type,
                    "FROM " + name + " | SORT id | KEEP id, s, " + NAME,
                    rows.stream().map(r -> type.equals(NESTED) ? row(r.id, r.s) : row(r.id, r.s, r.x)).toList()
                );
                assertQuery(type, "FROM " + name + " | WHERE s IS NULL | SORT id | KEEP id", ids(rows, r -> r.s == null));
                assertQuery(type, "FROM " + name + " | STATS c = COUNT(s)", List.of(row(count(rows, r -> r.s != null))));
            }
        });
    }

    /** Equal files are read as one; any difference is refused, whichever file comes first. */
    public void testStrict() throws Exception {
        forEachPair((name, first, second) -> {
            List<Row> written = new ArrayList<>();
            Map<String, Object> settings = new HashMap<>(Map.of("schema_resolution", "strict"));
            registerDataset(name, writeFiles(first, second, written, settings), settings);
            // A list of plain values is a column of its values' type.
            boolean sameValues = "long".equals(first.type) && "long".equals(second.type);
            if (first == second || sameValues) {
                assertQueries(name, first.type, written, settings);
            } else {
                Exception e = expectThrows(Exception.class, () -> run("FROM " + name).close());
                assertThat(name, e.getMessage(), containsString("schema_resolution"));
            }
        });
    }

    /**
     * The second file is read as the first one's type, and what does not convert is null. Which values convert is not this
     * test's subject, so the expected rows are those of a query that only reads them.
     */
    public void testFirstFileWins() throws Exception {
        forEachPair((name, first, second) -> {
            if (first != Column.BSON && second == Column.BSON) {
                return; // A null check loses the rows of a file whose own type cannot be read.
            }
            Map<String, Object> settings = new HashMap<>(Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name"));
            registerDataset(name, writeFiles(first, second, new ArrayList<>(), settings), settings);
            if (first == Column.ABSENT) {
                Exception e = expectThrows(Exception.class, () -> run("FROM " + name + " | KEEP " + NAME).close());
                assertThat(name, e.getMessage(), containsString("Unknown column [" + NAME + "]"));
            } else {
                assertQueries(name, first.type, readRows(name), settings);
            }
        });
    }

    /** A declared type replaces what the files would have merged to, and is refused when no file has a value to read as it. */
    public void testDeclaredType() throws Exception {
        forEachPair((name, first, second) -> {
            if (first == Column.BSON || second == Column.BSON) {
                return; // A null check loses the rows of a file whose own type cannot be read.
            }
            String declared = randomFrom("long", "keyword");
            LinkedHashMap<String, DatasetFieldMapping> mapping = new LinkedHashMap<>();
            mapping.put(NAME, new DatasetFieldMapping(declared, null));
            Map<String, Object> settings = new HashMap<>(Map.of("schema_resolution", "union_by_name", "error_mode", "null_field"));
            registerNonStrictDataset(name, writeFiles(first, second, new ArrayList<>(), settings), mapping, settings);
            if (first.isReadable() || second.isReadable()) {
                assertQueries(name, declared, readRows(name), settings);
            } else {
                Exception e = expectThrows(Exception.class, () -> run("FROM " + name).close());
                assertThat(
                    name,
                    e.getMessage(),
                    containsString("declared type [" + declared + "] for column [" + NAME + "] cannot be read")
                );
            }
        });
    }

    private interface Pair {
        void accept(String name, Column first, Column second) throws Exception;
    }

    private void forEachPair(Pair pair) throws Exception {
        for (Column first : Column.values()) {
            for (Column second : Column.values()) {
                if (first != Column.ABSENT || second != Column.ABSENT) {
                    pair.accept((first + "_then_" + second).toLowerCase(Locale.ROOT), first, second);
                }
            }
        }
    }

    /** Writes the two files, the first one first by name, and adds the settings that go with the layout they got to {@code settings}. */
    private String writeFiles(Column first, Column second, List<Row> written, Map<String, Object> settings) throws Exception {
        // Under strict the files must have the same columns.
        boolean withS = settings.get("schema_resolution").equals("strict") == false;
        boolean partitioned = randomBoolean();
        if (partitioned) {
            settings.put("partition_detection", "hive");
        }
        Path dir = createTempDir();
        Path firstDir = partitioned ? Files.createDirectory(dir.resolve("p=1")) : dir;
        Path secondDir = partitioned ? Files.createDirectory(dir.resolve("p=2")) : dir;
        writeFile(firstDir.resolve("a.parquet"), first, 0, written, withS);
        writeFile(secondDir.resolve("b.parquet"), second, 100, written, withS);
        return StoragePath.fileUri(dir) + (partitioned ? "/*/*.parquet" : "/*.parquet");
    }

    /**
     * A file has the column under its full name or as the field {@code x} of a struct {@code s}, which is the same column. With
     * the full name it may have a column {@code s} as well.
     */
    private void writeFile(Path file, Column column, long firstId, List<Row> written, boolean withS) throws Exception {
        Nulls nulls = randomFrom(Nulls.values());
        boolean inStruct = column != Column.ABSENT && randomBoolean();
        boolean hasS = withS && inStruct == false && randomBoolean();
        // A row group of one byte holds as few rows as the writer allows; the other holds the whole file.
        int rowGroupSize = randomFrom(1, 1 << 20);
        String field = String.format(Locale.ROOT, column.schema, inStruct ? "x" : NAME);
        String schema = "message m { required int64 id; required int64 a; required int64 b; required int64 c; "
            + (inStruct ? "optional group s { " + field + " }" : field + (hasS ? " optional int64 s;" : ""))
            + " }";
        logger.info("[{}] has schema [{}], nulls [{}], row group size [{}]", file, schema, nulls, rowGroupSize);
        writeParquet(file, schema, ROWS_PER_FILE, rowGroupSize, (g, i) -> {
            long id = firstId + i;
            g.add("id", id);
            g.add("a", id + 1);
            g.add("b", id + 2);
            g.add("c", id + 3);
            if (hasS) {
                g.add("s", (long) i);
            }
            Object x = null;
            if (nulls == Nulls.NONE || (nulls == Nulls.SOME && i % 2 == 1)) {
                x = inStruct ? column.write(g.addGroup("s"), "x", i) : column.write(g, NAME, i);
            } else if (inStruct && i % 4 == 0) {
                // The struct is there and its field is not.
                g.addGroup("s");
            }
            written.add(new Row(firstId + i, x, hasS ? (long) i : null));
        });
    }

    private static String unionType(Column first, Column second) {
        if (first == Column.ABSENT || first == second) {
            return second.type;
        }
        if (second == Column.ABSENT || first.type.equals(second.type) && first.type.equals("unsupported") == false) {
            return first.type;
        }
        List<String> types = List.of(first.type, second.type);
        // A list of structs beside anything else is a column the files disagree on
        if (types.contains("unsupported") || types.contains(NESTED)) {
            return "unsupported";
        }
        if (types.contains("keyword")) {
            return "keyword";
        }
        return types.contains("double") ? "double" : "long";
    }

    private static Object as(String type, Object written) {
        if (written == null || type.equals("unsupported") || type.equals(NESTED)) {
            return null;
        }
        if (written instanceof List<?> list) {
            return list.stream().map(v -> as(type, v)).toList();
        }
        return switch (type) {
            case "keyword" -> written.toString();
            case "double" -> ((Number) written).doubleValue();
            case "long" -> ((Number) written).longValue();
            case "integer" -> ((Number) written).intValue();
            default -> throw new AssertionError(type);
        };
    }

    /** The rows as a query reads them; a list of structs is left out of the result, which is no value. */
    private List<Row> readRows(String name) {
        return query("FROM " + name + " | SORT id | KEEP id, " + NAME).stream()
            .map(r -> new Row((Long) r.get(0), r.size() > 1 ? r.get(1) : null, null))
            .toList();
    }

    private void assertQueries(String name, String type, List<Row> rows, Map<String, Object> settings) {
        assertThat(name, rows.size(), equalTo(2 * ROWS_PER_FILE));
        String from = "FROM " + name + " | ";
        if (type.equals(NESTED)) {
            assertNestedQueries(from, rows);
            return;
        }
        String sortedIds = " | SORT id | KEEP id";
        long notNull = count(rows, r -> r.x != null);
        long nulls = rows.size() - notNull;
        long values = rows.stream().flatMap(r -> values(r).stream()).count();

        Map<String, List<List<Object>>> expected = new LinkedHashMap<>();
        expected.put("SORT id | KEEP id, {x}", rows.stream().map(r -> row(r.id, r.x)).toList());
        // A file can have no other column the query asks for.
        expected.put("KEEP {x} | STATS n = COUNT(*)", List.of(row((long) rows.size())));
        // Enough columns beside the sort key to be read after the sort has chosen its rows. That read gives null for a number
        // the files' merged type has as a string.
        if (type.equals("keyword") == false) {
            expected.put(
                "SORT id DESC | LIMIT 5 | KEEP id, {x}, a, b, c",
                rows.reversed().stream().limit(5).map(r -> row(r.id, r.x, r.id + 1, r.id + 2, r.id + 3)).toList()
            );
        }
        expected.put("STATS c = COUNT({x})", List.of(row(values)));
        expected.put("STATS c = COUNT({x}), n = COUNT(*), m = MAX(id)", List.of(row(values, (long) rows.size(), 105L)));
        expected.put(
            "WHERE id >= 3 | STATS c = COUNT({x})",
            List.of(row(rows.stream().filter(r -> r.id >= 3).mapToLong(r -> values(r).size()).sum()))
        );
        expected.put("STATS n = COUNT(*) WHERE {x} IS NULL, m = COUNT(*) WHERE {x} IS NOT NULL", List.of(row(nulls, notNull)));
        expected.put("WHERE {x} IS NULL | STATS n = COUNT(*)", List.of(row(nulls)));
        expected.put("WHERE {x} IS NOT NULL | STATS n = COUNT(*)", List.of(row(notNull)));
        expected.put("RENAME {x} AS y | STATS c = COUNT(y)", List.of(row(values)));
        expected.put("RENAME {x} AS y | WHERE y IS NULL | STATS n = COUNT(*)", List.of(row(nulls)));
        expected.put(
            "STATS c = COUNT({x}) BY f = id >= 100 | SORT f | KEEP c",
            List.of(
                row(rows.stream().filter(r -> r.id < 100).mapToLong(r -> values(r).size()).sum()),
                row(rows.stream().filter(r -> r.id >= 100).mapToLong(r -> values(r).size()).sum())
            )
        );
        expected.put("WHERE {x} IS NULL" + sortedIds, ids(rows, r -> r.x == null));
        expected.put("WHERE {x} IS NOT NULL" + sortedIds, ids(rows, r -> r.x != null));
        expected.put("WHERE NOT ({x} IS NOT NULL)" + sortedIds, ids(rows, r -> r.x == null));
        expected.put("WHERE {x} IS NULL AND id >= 3" + sortedIds, ids(rows, r -> r.x == null && r.id >= 3));
        expected.put("WHERE {x} IS NULL OR id == 101" + sortedIds, ids(rows, r -> r.x == null || r.id == 101));
        expected.put("WHERE {x} IS NOT NULL OR id == 101" + sortedIds, ids(rows, r -> r.x != null || r.id == 101));

        if (type.equals("unsupported") == false) {
            boolean keyword = type.equals("keyword");
            String literal = keyword ? "\"3\"" : "3";
            // A comparison is null, so not true, for a row with several values.
            Function<Row, Integer> compared = r -> r.x == null || r.x instanceof List<?> ? null
                : keyword ? Integer.valueOf(r.x.toString().compareTo("3"))
                : Integer.valueOf(Double.compare(((Number) r.x).doubleValue(), 3));
            expected.put("WHERE {x} > " + literal + sortedIds, ids(rows, r -> compared.apply(r) != null && compared.apply(r) > 0));
            expected.put("WHERE {x} <= " + literal + sortedIds, ids(rows, r -> compared.apply(r) != null && compared.apply(r) <= 0));
            expected.put("WHERE {x} == " + literal + sortedIds, ids(rows, r -> compared.apply(r) != null && compared.apply(r) == 0));
            expected.put("WHERE {x} != " + literal + sortedIds, ids(rows, r -> compared.apply(r) != null && compared.apply(r) != 0));
            expected.put(
                "WHERE {x} > " + literal + " | STATS n = COUNT(*)",
                List.of(row(count(rows, r -> compared.apply(r) != null && compared.apply(r) > 0)))
            );
            List<Object> all = rows.stream().flatMap(r -> values(r).stream()).map(v -> (Object) v).sorted(VALUES).toList();
            Object min = all.isEmpty() ? null : all.getFirst();
            Object max = all.isEmpty() ? null : all.getLast();
            expected.put("STATS lo = MIN({x}), hi = MAX({x})", List.of(row(min, max)));
            expected.put(
                "WHERE id >= 100 | STATS hi = MAX({x})",
                List.of(
                    row(
                        rows.stream()
                            .filter(r -> r.id >= 100)
                            .flatMap(r -> values(r).stream())
                            .map(v -> (Object) v)
                            .max(VALUES)
                            .orElse(null)
                    )
                )
            );
            // The smallest value of a row decides its place when sorting ascending.
            expected.put(
                "SORT {x} ASC NULLS LAST, id | LIMIT 4 | KEEP id",
                rows.stream()
                    .sorted(
                        Comparator.comparing(
                            (Row r) -> values(r).stream().map(v -> (Object) v).min(VALUES).orElse(null),
                            Comparator.nullsLast(VALUES)
                        ).thenComparing(Row::id)
                    )
                    .limit(4)
                    .map(r -> row((Object) r.id))
                    .toList()
            );
        }

        if (settings.containsKey("partition_detection")) {
            List<Row> second = rows.stream().filter(r -> r.id >= 100).toList();
            long secondValues = second.stream().mapToLong(r -> values(r).size()).sum();
            expected.put(
                "STATS c = COUNT({x}), n = COUNT(*) BY p | SORT p | KEEP p, c, n",
                List.of(row(1, values - secondValues, (long) ROWS_PER_FILE), row(2, secondValues, (long) ROWS_PER_FILE))
            );
            expected.put("STATS n = COUNT(*) BY p | SORT p | KEEP n", List.of(row((long) ROWS_PER_FILE), row((long) ROWS_PER_FILE)));
            expected.put("WHERE p == 1 OR {x} IS NOT NULL | SORT id | KEEP id", ids(rows, r -> r.id < 100 || r.x != null));
            expected.put(
                "WHERE {x} IS NULL | STATS n = COUNT(*) BY p | SORT p | KEEP p, n",
                Stream.of(row(1, nulls - count(second, r -> r.x == null)), row(2, count(second, r -> r.x == null)))
                    .filter(r -> r.get(1).equals(0L) == false)
                    .toList()
            );
        }

        for (String query : shuffledList(new ArrayList<>(expected.keySet()))) {
            assertQuery(type, from + query.replace("{x}", NAME), expected.get(query));
        }
        // Again, on what the queries above left in the caches.
        for (String query : randomSubsetOf(5, expected.keySet())) {
            assertQuery(type, from + query.replace("{x}", NAME), expected.get(query));
        }
    }

    /** A list of structs is left out of the result, and reading it as a value is refused, as for an index's nested parent. */
    private void assertNestedQueries(String from, List<Row> rows) {
        assertQuery(NESTED, from + "SORT id | KEEP id, " + NAME, ids(rows, r -> true));
        assertQuery(NESTED, from + "KEEP " + NAME + " | STATS n = COUNT(*)", List.of(row((long) rows.size())));
        for (String read : List.of("STATS c = COUNT({x})", "WHERE {x} IS NULL | KEEP id", "MV_EXPAND {x} | KEEP id")) {
            String query = from + read.replace("{x}", NAME);
            Exception e = expectThrows(Exception.class, () -> run(query).close());
            assertThat(query, e.getMessage(), containsString("[" + NAME + "] is a nested collection [" + NAME + "]"));
        }
    }

    private void assertQuery(String type, String query, List<List<Object>> expected) {
        assertThat(NAME + " is [" + type + "]: " + query, query(query), equalTo(expected));
    }

    @SuppressWarnings("unchecked")
    private static final Comparator<Object> VALUES = (a, b) -> ((Comparable<Object>) a).compareTo(b);

    private static List<?> values(Row row) {
        return row.x == null ? List.of() : row.x instanceof List<?> list ? list : List.of(row.x);
    }

    private static long count(List<Row> rows, Predicate<Row> condition) {
        return rows.stream().filter(condition).count();
    }

    private static List<List<Object>> ids(List<Row> rows, Predicate<Row> condition) {
        return rows.stream().filter(condition).map(r -> row((Object) r.id)).toList();
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private List<List<Object>> query(String query) {
        try (var response = run(query)) {
            return getValuesList(response);
        } catch (Exception e) {
            throw new AssertionError("[" + query + "] failed", e);
        }
    }
}
