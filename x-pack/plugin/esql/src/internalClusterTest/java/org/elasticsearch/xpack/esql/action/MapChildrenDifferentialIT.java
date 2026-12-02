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

/**
 * Two differential tests for the children of map-like columns, see {@code MapLike}. Each runs a query twice and compares.
 * <p>
 * {@link #testQueriesMeanWhatTheyMeantWithoutChildren}: every query of a generated matrix runs once with the pragma
 * {@code flattened_keys=false}, which is the behavior from before children existed, and once as it runs now. A query that fails
 * without children is free to mean anything. A query that succeeds must return the same with them, with three exceptions that are
 * deliberate: a {@code null} may become a value, where a name that nothing answered is now a child, the type {@code null} of
 * such a column may become {@code keyword}, and under {@code unmapped_fields} of {@code load} or {@code load_all} a value from
 * {@code _source} may become the child of a map in scope that is not a field of the {@code FROM}, see {@link #sourceValueToChild}.
 * The last one changes non-null results of released queries, and is what the model of this branch costs. Everything else is a
 * break. The matrix places a {@code flattened} field {@code attrs}
 * wherever it can meet a name {@code attrs.<x>} that already meant something: a mapped field of another index, a field that only
 * {@code _source} holds, a column that the query computes, and a map that a lookup index brings in.
 * <p>
 * {@link #testChildrenFollowLoad}: how far a child behaves like a field that {@code unmapped_fields="load"} loads. A query that
 * names {@code u.msg} runs against an index that only has it in {@code _source}, under {@code load} and without children, and
 * against an index with the same documents where {@code u} is a {@code flattened} field, in the default mode. The two differ
 * where the map is still in scope after the query dropped or renamed the child, see {@link #KNOWN_DIFFERENCES}. The query shapes
 * are those of {@code unmapped-load.csv-spec} for {@code FORK} and subqueries.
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
        "deep, flat"
    );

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
        "| RENAME attrs.host AS h",
        "| LOOKUP JOIN lk ON id | RENAME attrs AS a",
        "| EVAL attrs.host = \"computed\" | LOOKUP JOIN lk ON id"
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
        for (String mode : MODES) {
            Map<Outcome, Integer> counts = new EnumMap<>(Outcome.class);
            summary.put(mode.isEmpty() ? "default" : mode, counts);
            Outcome plainRead = null;
            for (String query : queries(mode)) {
                Result without = run(query, false);
                Result with = run(query, true);
                StringBuilder detail = new StringBuilder();
                Outcome outcome = compare(without, with, detail);
                if (query.contains(DERIVED)) {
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
        report.append("breaks (").append(breaks.size()).append("):\n");
        breaks.forEach(b -> report.append("  ").append(b).append('\n'));
        logger.info(report.toString());
        assertTrue(report.toString(), breaks.isEmpty());
    }

    /**
     * Whether {@code query} reads a name that {@code unmapped_fields="load"} took from {@code _source} before children existed, and
     * that is now under a map in scope: one that a {@code LOOKUP JOIN} brought in, or one that the query renamed or copied to
     * {@code a}. The map answers, whatever {@code _source} has under the name. When the map is a field of the {@code FROM} itself
     * and keeps its name, the released query is an error, so nothing changes there.
     */
    private static boolean sourceValueToChild(String mode, String query) {
        return mode.startsWith("load")
            && (query.contains("LOOKUP JOIN lk ON id") || query.contains("RENAME attrs AS a") || query.contains("EVAL a = attrs"));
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

    /** {@code $} is the index. Mapped: {@code id}, {@code msg}, {@code dur}. Under {@code u}: {@code msg}, {@code dur}, {@code mv}. */
    private static final List<String> LOAD_SHAPES = List.of(
        // no branches
        "FROM $ | KEEP id, u.msg | SORT id",
        "FROM $ | WHERE u.msg == \"x1\" | SORT id",
        "FROM $ | SORT id | LIMIT 2 | KEEP id, u.msg",
        "FROM $ | STATS c = COUNT(*) BY u.msg | SORT u.msg",
        "FROM $ | RENAME u.msg AS m | KEEP id, m | SORT id",
        "FROM $ | EVAL d = u.dur::LONG + 1 | KEEP id, d | SORT id",
        "FROM $ | DROP u.msg | SORT id",
        "FROM $ | MV_EXPAND u.mv | KEEP id, u.mv | SORT id, u.mv",
        "FROM $ | KEEP id, u.absent | SORT id",
        "FROM $ | LOOKUP JOIN lkp ON id | KEEP id, extra, u.msg | SORT id",
        // FORK
        "FROM $ | FORK (WHERE u.msg == \"x1\") (WHERE msg == \"a\") | KEEP _fork, id, msg, u.msg | SORT _fork, id",
        "FROM $ | FORK (WHERE u.msg == \"x1\") (WHERE msg == \"a\") | KEEP _fork, id, ms*, u.m* | SORT _fork, id",
        "FROM $ | FORK (WHERE u.msg == \"x1\") (WHERE msg == \"a\") | DROP dur | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\") (WHERE msg == \"b\") | KEEP _fork, id, u.msg | SORT _fork, id",
        "FROM $ | WHERE u.msg == \"x1\" OR u.msg == \"x2\" | FORK (WHERE msg == \"a\") (WHERE msg == \"b\") | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\") (WHERE msg == \"b\") | KEEP _fork, id, u.absent | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\" | EVAL tag = u.msg) (WHERE msg == \"b\") | KEEP _fork, id, tag | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\") (WHERE msg == \"b\") (WHERE msg == \"c\") | KEEP _fork, id, u.msg | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\") (WHERE msg == \"b\") | STATS c = COUNT(*) BY u.msg | SORT u.msg",
        "FROM $ | FORK (WHERE msg == \"a\") (WHERE msg == \"c\") | WHERE u.msg == \"x1\" | KEEP _fork, id | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\" | DROP u.msg) (WHERE msg == \"b\") | KEEP _fork, id, u.msg | SORT _fork, id",
        "FROM $ | WHERE msg == \"a\" | FORK (DROP u.msg) (WHERE true) | KEEP _fork, id, u.msg | SORT _fork, id",
        "FROM $ | FORK (DROP u.msg) (DROP u.msg) | SORT id, _fork",
        "FROM $ | FORK (DROP u.msg) (DROP u.m*) | SORT id, _fork",
        "FROM $ | FORK (WHERE u.msg == \"foo\") (WHERE true) | SORT id, _fork",
        "FROM $ | FORK (WHERE u.msg == \"x1\") (WHERE true) (WHERE true) | SORT id, _fork",
        "FROM $ | FORK (WHERE u.msg == \"x1\") (WHERE u.dur == \"20\") (WHERE true) | SORT id, _fork",
        "FROM $ | FORK (KEEP id, u.msg) (WHERE msg == \"a\") | KEEP _fork, id, u.msg | SORT _fork, id",
        "FROM $ | FORK (STATS c = COUNT(*) BY u.msg) (STATS d = MAX(dur)) | SORT _fork, u.msg",
        "FROM $ | FORK (STATS c = COUNT(*)) (STATS d = MAX(dur) BY u.msg) | SORT _fork, u.msg",
        "FROM $ | FORK (MV_EXPAND u.mv) (WHERE msg == \"a\") | KEEP _fork, id, u.mv | SORT _fork, id, u.mv",
        "FROM $ | FORK (EVAL n = MV_COUNT(u.mv)) (WHERE true) | KEEP _fork, id, n | SORT _fork, id",
        "FROM $ | FORK (DISSECT u.msg \"x%{n}\") (WHERE true) | KEEP _fork, id, n | SORT _fork, id",
        "FROM $ | FORK (WHERE msg == \"a\" | LOOKUP JOIN lkp ON id) (WHERE u.msg == \"x2\")"
            + " | KEEP _fork, id, u.msg, extra | SORT _fork, id",
        "FROM $ | FORK (WHERE u.dur::LONG > 0) (WHERE id > 0) | RENAME u.msg AS foo | STATS c = COUNT(*) BY foo | SORT foo",
        // subqueries
        "FROM (FROM $ | WHERE msg == \"a\" | KEEP id, u.msg), (FROM $ | WHERE msg == \"b\" | KEEP id) | KEEP id, u.msg | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"b\") | KEEP id, u.msg | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | KEEP id, u.msg), (FROM $ | WHERE msg == \"b\" | KEEP id) | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\"), (ROW synthetic = 99) | KEEP id, u.msg, synthetic | SORT synthetic, id",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"b\") | EVAL up = TO_UPPER(u.msg) | KEEP id, up | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"c\") | WHERE u.msg == \"x1\" | KEEP id | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"b\") | STATS c = COUNT(*) BY u.msg | SORT u.msg",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"b\"), (FROM $ | WHERE msg == \"c\")"
            + " | SORT u.msg DESC, id | KEEP id, u.msg",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | WHERE msg == \"b\") | EVAL d = u.dur::LONG + 1 | KEEP id, d | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | DROP u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.msg | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | DROP u.msg), (FROM $ | WHERE msg == \"b\") | KEEP i*, m* | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | DROP u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.m* | SORT id",
        "FROM (FROM $ | SORT u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.m* | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | RENAME u.msg AS renamed), (FROM $ | WHERE msg == \"b\") | KEEP id, u.msg, renamed | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | RENAME u.msg AS renamed), (FROM $ | WHERE msg == \"b\") | KEEP id, renamed | SORT id",
        "FROM (FROM $ | WHERE u.msg == \"x2\" | DROP u.msg), (FROM $ | WHERE msg == \"a\") | KEEP id, u.msg | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | EVAL tag = u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, tag | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | KEEP id, u.msg), (FROM $ | WHERE msg == \"b\") | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\" | DROP u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.dur | SORT id",
        "FROM (FROM $ | WHERE msg == \"a\"), (FROM $ | STATS c = COUNT(*)) | KEEP id, c, u.msg | SORT id",
        "FROM plain, (FROM $ | WHERE u.msg == \"x2\" OR msg == \"a\") | KEEP id, name, u.msg | SORT id, name",
        "FROM (FROM $ | EVAL d = u.dur::LONG + 1 | WHERE msg == \"a\" OR msg == \"b\" | KEEP id, d) | SORT id",
        "FROM (FROM $ | WHERE msg == \"c\" | MV_EXPAND u.mv) | KEEP id, u.mv | SORT u.mv",
        "FROM (FROM $ | EVAL n = MV_COUNT(u.mv) | KEEP id, n) | STATS total = SUM(n), rows = COUNT(*)",
        "FROM $ | WHERE u.msg IN (FROM (FROM $ | WHERE msg == \"a\" | KEEP u.msg), (FROM $ | WHERE msg == \"b\" | KEEP u.msg))"
            + " | KEEP id | SORT id"
    );

    private static final String SCOPE = "scope: a union asks every branch for a column that one branch has, and a branch with the map"
        + " answers; load adds a field named inside one subquery only to that subquery";

    private static final String STILL_IN_THE_MAP = "a DROP or a RENAME of a child takes the column away and leaves the map as it is, so"
        + " the name is still a child of the map; a loaded field is gone";

    /**
     * Shapes where a child does not behave as a loaded field does, with the reason.
     */
    private static final Map<String, String> KNOWN_DIFFERENCES = Map.of(
        "FROM (FROM $ | SORT u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.m* | SORT id",
        SCOPE,
        "FROM (FROM $ | WHERE msg == \"a\" | KEEP id, u.msg), (FROM $ | WHERE msg == \"b\") | SORT id",
        SCOPE,
        "FROM $ | FORK (WHERE msg == \"a\" | DROP u.msg) (WHERE msg == \"b\") | KEEP _fork, id, u.msg | SORT _fork, id",
        STILL_IN_THE_MAP,
        "FROM $ | WHERE msg == \"a\" | FORK (DROP u.msg) (WHERE true) | KEEP _fork, id, u.msg | SORT _fork, id",
        STILL_IN_THE_MAP,
        "FROM (FROM $ | WHERE msg == \"a\" | DROP u.msg), (FROM $ | WHERE msg == \"b\") | KEEP id, u.msg | SORT id",
        STILL_IN_THE_MAP,
        "FROM (FROM $ | WHERE msg == \"a\" | RENAME u.msg AS renamed), (FROM $ | WHERE msg == \"b\") | KEEP id, u.msg, renamed | SORT id",
        STILL_IN_THE_MAP,
        "FROM (FROM $ | WHERE u.msg == \"x2\" | DROP u.msg), (FROM $ | WHERE msg == \"a\") | KEEP id, u.msg | SORT id",
        STILL_IN_THE_MAP
    );

    public void testChildrenFollowLoad() {
        assumeTrue("requires keys of flattened fields", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        String mapped = """
            "id": {"type": "integer"}, "msg": {"type": "keyword"}, "dur": {"type": "long"}""";
        // dynamic: false, so that what is under [u] is only in _source
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("only_source")
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping("{\"dynamic\": false, \"properties\": {" + mapped + "}}")
        );
        createIndex("as_map", false, mapped + """
            , "u": {"type": "flattened"}""");
        createIndex("lkp", true, """
            "id": {"type": "integer"}, "extra": {"type": "keyword"}""");
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (String index : List.of("only_source", "as_map")) {
            // values are strings, single or sorted and distinct, so that _source and the doc values of a flattened field agree
            index(bulk, index, """
                {"id": 1, "msg": "a", "dur": 10, "u": {"msg": "x1", "dur": "10", "mv": ["m1", "m2"]}}""");
            index(bulk, index, """
                {"id": 2, "msg": "b", "dur": 20, "u": {"msg": "x2", "dur": "20"}}""");
            index(bulk, index, """
                {"id": 3, "msg": "c", "dur": 30, "u": {"msg": "x1", "mv": ["m3", "m4"]}}""");
            index(bulk, index, """
                {"id": 4, "msg": "a", "dur": 40}""");
        }
        index(bulk, "lkp", """
            {"id": 1, "extra": "e1"}""");
        assertFalse(bulk.get().hasFailures());

        List<String> mismatches = new ArrayList<>();
        List<String> known = new ArrayList<>();
        List<String> notLoadQueries = new ArrayList<>();
        int agree = 0;
        for (String shape : LOAD_SHAPES) {
            Result load = run("SET unmapped_fields=\"load\"; " + shape.replace("$", "only_source"), false);
            if (load.error != null) {
                notLoadQueries.add(shape + "\n    " + firstLine(load.error));
                continue;
            }
            Result children = withoutColumn(run(shape.replace("$", "as_map"), true), "u");
            String difference = null;
            if (children.error != null) {
                difference = "fails with children: " + firstLine(children.error);
            } else if (load.names.equals(children.names) == false) {
                difference = "columns " + load.names + " -> " + children.names;
            } else if (load.types.equals(children.types) == false) {
                difference = "types " + load.types + " -> " + children.types;
            } else if (load.rows.equals(children.rows) == false) {
                difference = "rows " + load.rows + " -> " + children.rows;
            }
            String reason = KNOWN_DIFFERENCES.get(shape);
            if (difference == null && reason == null) {
                agree++;
            } else if (difference != null && reason != null) {
                known.add(shape + "\n    " + difference + "\n    " + reason);
            } else if (difference != null) {
                mismatches.add(shape + "\n    " + difference);
            } else {
                mismatches.add(shape + "\n    is listed as a known difference and agrees now: remove it from the list");
            }
        }
        StringBuilder report = new StringBuilder("children follow load: ").append(agree)
            .append(" of ")
            .append(LOAD_SHAPES.size())
            .append(" shapes agree\n");
        report.append("not valid under load (").append(notLoadQueries.size()).append("):\n");
        notLoadQueries.forEach(q -> report.append("  ").append(q).append('\n'));
        report.append("known differences (").append(known.size()).append("):\n");
        known.forEach(k -> report.append("  ").append(k).append('\n'));
        report.append("mismatches (").append(mismatches.size()).append("):\n");
        mismatches.forEach(m -> report.append("  ").append(m).append('\n'));
        logger.info(report.toString());
        assertTrue(report.toString(), mismatches.isEmpty());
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

    /** The map itself is a column where {@code u} is a field, and is not where it is only in {@code _source}. */
    private static Result withoutColumn(Result result, String name) {
        if (result.error != null || result.names.contains(name) == false) {
            return result;
        }
        int column = result.names.indexOf(name);
        List<String> names = new ArrayList<>(result.names);
        List<String> types = new ArrayList<>(result.types);
        names.remove(column);
        types.remove(column);
        List<List<Object>> rows = new ArrayList<>();
        for (List<Object> row : result.rows) {
            List<Object> copy = new ArrayList<>(row);
            copy.remove(column);
            rows.add(copy);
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
