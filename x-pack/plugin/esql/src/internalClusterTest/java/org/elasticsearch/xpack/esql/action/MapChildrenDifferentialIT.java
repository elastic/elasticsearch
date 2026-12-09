/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;

/**
 * A differential test for the children of map-like columns, see {@code MapLike}. It runs each query twice and compares.
 * <p>
 * {@link #testQueriesMeanWhatTheyMeantWithoutChildren}: every query of a generated matrix runs once with the pragma
 * {@code flattened_keys=false}, where a name under a map follows {@code unmapped_fields} like any other, and once with
 * children. A query that fails
 * without children is free to mean anything. A query that succeeds must return the same with them, with four exceptions that are
 * deliberate:
 * <ul>
 *     <li>a {@code null} may become a value, where a name that nothing answered is now a child;</li>
 *     <li>the type {@code null} of such a name may become {@code keyword};</li>
 *     <li>under {@code unmapped_fields} of {@code load} or {@code load_all}, a value from {@code _source} may become the child of a
 *     map in scope that is not a field of the {@code FROM}, see {@link #sourceValueToChild};</li>
 *     <li>under {@code nullify}, {@code load} or {@code load_all}, a command that takes the name of a column, like {@code KEEP} or
 *     {@code RENAME}, fails for a name that is now a child, see {@link #childIsNotAColumn}.</li>
 * </ul>
 * The last two change results of released queries that are not {@code null}, and are what the model costs. Everything else is a
 * break. The matrix places a {@code flattened} field {@code attrs} wherever it can meet a name {@code attrs.<x>} that already meant
 * something: a mapped field of another index, a field that only {@code _source} holds, a column that the query computes, and a map
 * that a lookup index brings in.
 */
public class MapChildrenDifferentialIT extends AbstractEsqlIntegTestCase {

    private static final Logger logger = LogManager.getLogger(MapChildrenDifferentialIT.class);

    private enum Outcome {
        /** fails without keys: not a released query */
        FREE,
        SAME,
        NULL_TO_VALUE,
        /** an expression over a name whose null became a value, or whose null type became keyword */
        FOLLOWS_FROM_NULL_TO_VALUE,
        NULL_TYPE_TO_KEYWORD,
        /** under load, a value of _source became the child of a map in scope: a released non-null result changes */
        SOURCE_VALUE_TO_CHILD,
        /** the same columns and rows, in another column order: a child is a field of its index, where a nullified name came last */
        COLUMNS_REORDERED,
        /**
         * a command that takes the name of a column was given a name that is now a child, which is an expression and not a column: a
         * released query that returned a {@code null} or a value of {@code _source} is now an unknown column
         */
        CHILD_IS_NOT_A_COLUMN,
        BREAK_NOW_FAILS,
        BREAK_VALUE_CHANGED,
        BREAK_COLUMNS_CHANGED
    }

    private static final List<String> MODES = List.of("", "nullify", "load", "load_all");

    private static final List<String> SOURCES = List.of(
        "kw",
        "flat",
        "src",
        "plain",
        "kw, flat",
        "kw, src",
        "flat, src",
        "plain, flat",
        "kw, flat, src",
        "deep, flat",
        // a union is a union: the same indices as branches
        "kw, (FROM flat METADATA _index)",
        "plain, (FROM flat METADATA _index)",
        "(FROM flat METADATA _index), (FROM src METADATA _index)"
    );

    /**
     * A join does not take a child of a map in its {@code ON}. Before children existed, {@code unmapped_fields} decided for a name
     * there that no side has as a column: {@code nullify} made the key a {@code null}, so that the join matched nothing, and
     * {@code load} read it from {@code _source}, so that the join worked. Both queries are an unknown column now, because the name
     * could be the child of a map of one side of the join. This changes released queries, see {@code MapLike}.
     */
    public void testAJoinDoesNotTakeAChildInItsOn() {
        assumeTrue("requires keys of flattened fields", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        createIndex("lk_map", true, """
            "lname": {"type": "keyword"}, "matched": {"type": "keyword"}, "attrs": {"type": "flattened"}""");
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        index(bulk, "lk_map", """
            {"lname": "s1", "matched": "yes", "attrs": {"zone": "z"}}""");
        assertFalse(bulk.get().hasFailures());

        // The map is on the left, and the lookup index has a field of that name: the key was a null, and nothing matched
        String nullified = """
            SET unmapped_fields="nullify"; FROM flat | LOOKUP JOIN lk_kw ON attrs.host | KEEP id | SORT id | LIMIT 10""";
        Result without = run(nullified, false);
        assertNull(without.error, without.error);
        // [id] is the one of the lookup index after the join, and null for both rows of [flat]: nothing matched
        assertEquals(List.of(Arrays.asList((Object) null), Arrays.asList((Object) null)), without.rows);
        assertThat(run(nullified, true).error, containsString("Unknown column [attrs.host]"));

        // The map is on the right, and the left index has the name only in _source: the key was loaded, and the join matched
        String loaded = """
            SET unmapped_fields="load"; FROM src | LOOKUP JOIN lk_map ON attrs.host == lname | KEEP id, matched | SORT id | LIMIT 10""";
        without = run(loaded, false);
        assertNull(without.error, without.error);
        assertEquals(List.of(Arrays.asList(1, "yes"), Arrays.asList(5, null)), without.rows);
        assertThat(run(loaded, true).error, containsString("Unknown column [attrs.host]"));
    }

    /**
     * The most specific map in scope answers, and which one that is is decided when the query is planned, not per row. In
     * {@code deep} the field {@code attrs.sub} is flattened, and in {@code flat} it is a key of the flattened {@code attrs}: the name
     * {@code attrs.sub.x} is read from the column {@code attrs.sub}, which the rows of {@code flat} do not have.
     */
    public void testTheMostSpecificMapAnswersForEveryRow() {
        assumeTrue("requires keys of flattened fields", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        Result result = run(
            "FROM deep, flat METADATA _index | EVAL r = attrs.sub.x | KEEP _index, id, r | SORT _index, id | LIMIT 10",
            true
        );
        assertNull(result.error, result.error);
        assertEquals(List.of(Arrays.asList("deep", 1, "d1"), Arrays.asList("flat", 1, null), Arrays.asList("flat", 3, null)), result.rows);
    }

    /**
     * A column that holds several maps per row, here the maps of two documents collected by {@code VALUES}, has no single value to
     * read a child from: the child is {@code null}. Giving the values of the key from all the maps is a follow-up.
     */
    public void testAChildOfSeveralMapsIsNull() {
        assumeTrue("requires keys of flattened fields", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        Result result = run("FROM flat | STATS v = VALUES(attrs) | EVAL h = v.host | KEEP h | LIMIT 10", true);
        assertNull(result.error, result.error);
        assertEquals(List.of(Arrays.asList((Object) null)), result.rows);
    }

    private static final String RENAME_OF_A_CHILD = "| RENAME attrs.host AS h";

    /** Commands between the source and the read. They keep {@code _index} and {@code id}, which identify a row. */
    private static final List<String> MIDDLES = List.of(
        "",
        "| LOOKUP JOIN lk ON id",
        "| LOOKUP JOIN lk_kw ON id",
        "| RENAME attrs AS a",
        "| EVAL a = attrs",
        "| EVAL attrs = \"x\"",
        "| EVAL attrs.host = \"computed\"",
        "| EVAL a.host = \"computed\" | RENAME attrs AS a",
        "| KEEP _index, id, attrs",
        "| KEEP _index, id, attrs*",
        "| DROP attrs",
        RENAME_OF_A_CHILD,
        "| LOOKUP JOIN lk ON id | RENAME attrs AS a",
        "| EVAL attrs.host = \"computed\" | LOOKUP JOIN lk ON id",
        // branches that agree on their columns, and branches where only one has a column under the map. No row is in both
        // branches, so that the order of the rows is fixed
        "| FORK (WHERE id <= 1) (WHERE id > 1) | DROP _fork",
        "| FORK (WHERE id <= 1 | EVAL attrs.host = \"computed\") (WHERE id > 1) | DROP _fork",
        "| FORK (WHERE id <= 1 | EVAL attrs.count = 1) (WHERE id > 1) | DROP _fork"
    );

    private static final String DERIVED = " | EVAL r = /*derived*/ ";

    private static final List<String> NAMES = List.of("attrs.host", "attrs.zone", "attrs.count", "a.host", "a.zone", "attrs.sub.x");

    @Before
    public void createIndices() {
        createIndex("kw", false, """
            "id": {"type": "integer"}, "attrs": {"properties": {"host": {"type": "keyword"}, "count": {"type": "long"}}}""");
        createIndex("flat", false, """
            "id": {"type": "integer"}, "attrs": {"type": "flattened"}""");
        createIndex("deep", false, """
            "id": {"type": "integer"}, "attrs": {"properties": {"sub": {"type": "flattened"}}}""");
        createIndex("plain", false, """
            "id": {"type": "integer"}, "name": {"type": "keyword"}""");
        createIndex("lk", true, """
            "id": {"type": "integer"}, "attrs": {"type": "flattened"}""");
        createIndex("lk_kw", true, """
            "id": {"type": "integer"}, "attrs": {"properties": {"host": {"type": "keyword"}}}""");
        // dynamic: false, so that what is under [attrs] and [a] is only in _source
        assertAcked(
            client().admin().indices().prepareCreate("src").setSettings(Settings.builder().put("index.number_of_shards", 1)).setMapping("""
                {"dynamic": false, "properties": {"id": {"type": "integer"}}}""")
        );

        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        index(bulk, "kw", """
            {"id": 1, "attrs": {"host": "k1", "count": 5}}""");
        index(bulk, "kw", """
            {"id": 2, "attrs": {"host": "k2", "count": 7}}""");
        index(bulk, "flat", """
            {"id": 1, "attrs": {"host": "f1", "zone": "fz1", "count": "9", "sub": {"x": "fx1"}}}""");
        index(bulk, "flat", """
            {"id": 3, "attrs": {"host": "f3", "zone": "fz3"}}""");
        index(bulk, "deep", """
            {"id": 1, "attrs": {"sub": {"x": "d1"}}}""");
        index(bulk, "plain", """
            {"id": 1, "name": "p1"}""");
        index(bulk, "plain", """
            {"id": 4, "name": "p4"}""");
        index(bulk, "src", """
            {"id": 1, "attrs": {"host": "s1", "zone": "sz1", "count": 3}, "a": {"host": "literal"}}""");
        index(bulk, "src", """
            {"id": 5, "attrs": {"host": "s5"}}""");
        index(bulk, "lk", """
            {"id": 1, "attrs": {"host": "L1", "zone": "LZ1"}}""");
        index(bulk, "lk", """
            {"id": 2, "attrs": {"host": "L2"}}""");
        index(bulk, "lk_kw", """
            {"id": 1, "attrs": {"host": "LK1"}}""");
        assertFalse(bulk.get().hasFailures());
    }

    private void createIndex(String name, boolean lookup, String properties) {
        Settings.Builder settings = Settings.builder().put("index.number_of_shards", 1);
        if (lookup) {
            settings.put("index.mode", "lookup");
        }
        assertAcked(
            client().admin().indices().prepareCreate(name).setSettings(settings).setMapping("{\"properties\": {" + properties + "}}")
        );
    }

    private static void index(BulkRequestBuilder bulk, String index, String source) {
        bulk.add(new IndexRequest(index).source(source, XContentType.JSON));
    }

    public void testQueriesMeanWhatTheyMeantWithoutChildren() {
        assumeTrue("requires keys of flattened fields", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        Map<String, Map<Outcome, Integer>> summary = new TreeMap<>();
        List<String> breaks = new ArrayList<>();
        List<String> nullsToValues = new ArrayList<>();
        List<String> follows = new ArrayList<>();
        List<String> sourceValuesToChildren = new ArrayList<>();
        int followsByFailing = 0;
        int childrenThatAreNoColumns = 0;
        for (String mode : MODES) {
            Map<Outcome, Integer> counts = new EnumMap<>(Outcome.class);
            summary.put(mode.isEmpty() ? "default" : mode, counts);
            Outcome plainRead = null;
            for (String query : queries(mode)) {
                Result without = run(query, false);
                Result with = run(query, true);
                StringBuilder detail = new StringBuilder();
                Outcome outcome = compare(without, with, detail);
                if (outcome == Outcome.BREAK_NOW_FAILS && childIsNotAColumn(query, with.error)) {
                    // Also for the derived uses: with a middle that renames a child, every query of the matrix fails this way
                    outcome = Outcome.CHILD_IS_NOT_A_COLUMN;
                    childrenThatAreNoColumns++;
                    if (query.contains(DERIVED) == false) {
                        plainRead = outcome;
                    }
                } else if (query.contains(DERIVED)) {
                    // The plain read of the same name comes right before its derived uses. Where that read went from null to a
                    // value or from the null type to keyword, an expression over it changes with it, or stops type checking.
                    boolean readChanged = plainRead == Outcome.NULL_TO_VALUE || plainRead == Outcome.NULL_TYPE_TO_KEYWORD;
                    if (readChanged && (outcome == Outcome.BREAK_VALUE_CHANGED || outcome == Outcome.BREAK_NOW_FAILS)) {
                        if (outcome == Outcome.BREAK_NOW_FAILS) {
                            followsByFailing++;
                        }
                        detail.insert(0, "(" + outcome + ") ");
                        outcome = Outcome.FOLLOWS_FROM_NULL_TO_VALUE;
                        follows.add(query + "\n    " + detail);
                    }
                } else {
                    if (outcome == Outcome.BREAK_VALUE_CHANGED && sourceValueToChild(mode, query)) {
                        outcome = Outcome.SOURCE_VALUE_TO_CHILD;
                        sourceValuesToChildren.add(query + "\n    " + detail);
                    }
                    plainRead = outcome;
                }
                counts.merge(outcome, 1, Integer::sum);
                if (outcome.name().startsWith("BREAK")) {
                    breaks.add(outcome + ": " + query + "\n    " + detail);
                } else if (outcome == Outcome.NULL_TO_VALUE) {
                    nullsToValues.add(query + "\n    " + detail);
                }
            }
        }
        StringBuilder report = new StringBuilder("flattened keys bwc summary:\n");
        summary.forEach((mode, counts) -> report.append(String.format(Locale.ROOT, "  %-8s %s%n", mode, counts)));
        report.append("nulls that became values (").append(nullsToValues.size()).append("), first 40:\n");
        nullsToValues.stream().limit(40).forEach(q -> report.append("  ").append(q).append('\n'));
        report.append("follow from a null that became a value (")
            .append(follows.size())
            .append(", of which ")
            .append(followsByFailing)
            .append(" no longer type check), first 40:\n");
        follows.stream().limit(40).forEach(q -> report.append("  ").append(q).append('\n'));
        report.append("values of _source that became the child of a map in scope (").append(sourceValuesToChildren.size()).append("):\n");
        sourceValuesToChildren.forEach(q -> report.append("  ").append(q).append('\n'));
        report.append("children given to a command that takes a column: ").append(childrenThatAreNoColumns).append('\n');
        report.append("breaks (").append(breaks.size()).append("):\n");
        breaks.forEach(b -> report.append("  ").append(b).append('\n'));
        logger.info(report.toString());
        assertTrue(report.toString(), breaks.isEmpty());
    }

    /**
     * Whether {@code query} reads a name that {@code unmapped_fields="load"} takes from {@code _source} without children, and
     * that is under a map in scope with them: one that a {@code LOOKUP JOIN} brought in, or one that the query renamed or copied to
     * {@code a}. The map answers, whatever {@code _source} has under the name. When the map is a field of the {@code FROM} itself
     * and keeps its name, the released query is an error, so nothing changes there.
     */
    private static boolean sourceValueToChild(String mode, String query) {
        return mode.startsWith("load")
            && (query.contains("LOOKUP JOIN lk ON id") || query.contains("RENAME attrs AS a") || query.contains("EVAL a = attrs"));
    }

    /**
     * Whether {@code query} fails because it gives a child to a command that takes the name of a column: the {@code KEEP} at its end,
     * or the {@code RENAME} of {@code attrs.host} in its middle. A child that is not a column is an expression, and these commands
     * take no expression. Before children existed, {@code nullify} made such a name a {@code null} column and {@code load} read
     * it from {@code _source}.
     */
    private static boolean childIsNotAColumn(String query, String error) {
        for (String name : NAMES) {
            boolean named = query.contains(" | KEEP _index, id, " + name + " ")
                || (name.equals("attrs.host") && query.contains(RENAME_OF_A_CHILD));
            if (named && error.contains("Unknown column [" + name + "]") && error.contains("Found 1 problem")) {
                return true;
            }
        }
        return false;
    }

    private static List<String> queries(String mode) {
        String set = mode.isEmpty() ? "" : "SET unmapped_fields=\"" + mode + "\"; ";
        List<String> queries = new ArrayList<>();
        for (String source : SOURCES) {
            for (String middle : MIDDLES) {
                String head = set + "FROM " + source + " METADATA _index " + middle;
                String tail = " | SORT _index, id | LIMIT 100";
                // every column: a key must not show up as one
                queries.add(head + tail);
                for (String name : NAMES) {
                    queries.add(head + " | KEEP _index, id, " + name + tail);
                    queries.add(head + " | EVAL r = " + name + " | KEEP _index, id, r" + tail);
                    // typed uses, which a null accepts and a keyword does not
                    queries.add(head + DERIVED + name + " > 4 | KEEP _index, id, r" + tail);
                    queries.add(head + DERIVED + "COALESCE(" + name + ", 0) | KEEP _index, id, r" + tail);
                }
            }
        }
        return queries;
    }

    private static Result inOrderOf(Result result, List<String> names) {
        List<String> types = new ArrayList<>();
        List<List<Object>> rows = new ArrayList<>();
        result.rows.forEach(r -> rows.add(new ArrayList<>()));
        for (String name : names) {
            int column = result.names.indexOf(name);
            types.add(result.types.get(column));
            for (int r = 0; r < rows.size(); r++) {
                rows.get(r).add(result.rows.get(r).get(column));
            }
        }
        return new Result(names, types, rows, null);
    }

    private record Result(List<String> names, List<String> types, List<List<Object>> rows, String error) {}

    private Result run(String query, boolean keys) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.FLATTENED_KEYS.getKey(), keys).build()));
        try (EsqlQueryResponse response = run(request)) {
            List<String> names = new ArrayList<>();
            List<String> types = new ArrayList<>();
            for (ColumnInfoImpl column : response.columns()) {
                names.add(column.name());
                types.add(column.outputType());
            }
            return new Result(names, types, getValuesList(response), null);
        } catch (Exception e) {
            return new Result(null, null, null, String.valueOf(e.getMessage()));
        }
    }

    private static Outcome compare(Result without, Result with, StringBuilder detail) {
        if (without.error != null) {
            return Outcome.FREE;
        }
        if (with.error != null) {
            detail.append("now fails: ").append(firstLine(with.error));
            return Outcome.BREAK_NOW_FAILS;
        }
        if (without.names.equals(with.names) == false) {
            detail.append("columns ").append(without.names).append(" -> ").append(with.names);
            if (new HashSet<>(without.names).equals(new HashSet<>(with.names)) && without.names.size() == with.names.size()) {
                Outcome reordered = compare(without, inOrderOf(with, without.names), new StringBuilder());
                return reordered.name().startsWith("BREAK") ? Outcome.BREAK_COLUMNS_CHANGED : Outcome.COLUMNS_REORDERED;
            }
            return Outcome.BREAK_COLUMNS_CHANGED;
        }
        boolean typeChanged = false;
        for (int c = 0; c < without.types.size(); c++) {
            String before = without.types.get(c);
            String after = with.types.get(c);
            if (before.equals(after) == false) {
                if (before.equals("null") && after.equals("keyword")) {
                    typeChanged = true;
                } else {
                    detail.append("type of [").append(without.names.get(c)).append("] ").append(before).append(" -> ").append(after);
                    return Outcome.BREAK_COLUMNS_CHANGED;
                }
            }
        }
        if (without.rows.size() != with.rows.size()) {
            detail.append("rows ").append(without.rows.size()).append(" -> ").append(with.rows.size());
            return Outcome.BREAK_VALUE_CHANGED;
        }
        boolean nullToValue = false;
        for (int r = 0; r < without.rows.size(); r++) {
            List<Object> before = without.rows.get(r);
            List<Object> after = with.rows.get(r);
            for (int c = 0; c < before.size(); c++) {
                if (Objects.equals(before.get(c), after.get(c))) {
                    continue;
                }
                if (before.get(c) == null) {
                    if (nullToValue == false) {
                        detail.append(before).append(" -> ").append(after);
                    }
                    nullToValue = true;
                } else {
                    detail.setLength(0);
                    detail.append("row ").append(before).append(" -> ").append(after);
                    return Outcome.BREAK_VALUE_CHANGED;
                }
            }
        }
        if (nullToValue) {
            return Outcome.NULL_TO_VALUE;
        }
        return typeChanged ? Outcome.NULL_TYPE_TO_KEYWORD : Outcome.SAME;
    }

    private static String firstLine(String message) {
        String line = message.replace("\n", " / ");
        return line.length() > 300 ? line.substring(0, 300) : line;
    }
}
