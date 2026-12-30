/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * A full-text function over a child of {@code NESTED_EXPAND} gives the rows a search of the child documents gives, so the mapping of
 * the field decides how it is analyzed, as it does inside {@code NESTED_ANY}.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 1)
public class NestedExpandFullTextIT extends AbstractEsqlIntegTestCase {
    @Before
    public void createNotes() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assertAcked(
            prepareCreate("notes").setSettings(
                Settings.builder()
                    .put("index.number_of_shards", randomIntBetween(1, 3))
                    .put("index.analysis.normalizer.folding.type", "custom")
                    .putList("index.analysis.normalizer.folding.filter", "lowercase")
            ).setMapping("""
                {"properties": {"id": {"type": "keyword"}, "title": {"type": "text"}, "items": {"type": "nested", "properties": {
                  "note": {"type": "text"},
                  "tag": {"type": "keyword"},
                  "folded": {"type": "keyword", "normalizer": "folding"},
                  "searched": {"type": "text", "search_analyzer": "whitespace"},
                  "gapless": {"type": "text", "position_increment_gap": 0}
                }}}}
                """)
        );
        index("a", """
            {"id": "a", "title": "alpha", "items": [
              {"note": "hello world", "tag": "x1", "folded": "Abc", "searched": "Hello", "gapless": ["red", "fox"]},
              {"note": "goodbye", "tag": "y"}]}""");
        index("b", """
            {"id": "b", "title": "beta", "items": [{"note": "say Hello there", "tag": "x2"}]}""");
        index("c", """
            {"id": "c", "title": "gamma"}""");
        index("d", """
            {"id": "d", "title": "delta", "items": [{"note": "nothing", "tag": "x1"}]}""");
        index("e", """
            {"id": "e", "title": "epsilon", "items": [{"tag": "q"}]}""");
        refresh("notes");
    }

    public void testMatchKeepsTheChildrenThatMatch() {
        assertRows("MATCH(items.note, \"hello\")", "items.note", row("a", "hello world"), row("b", "say Hello there"));
    }

    public void testMatchOnATextChildSearchesWithItsSearchAnalyzer() {
        assertRows("MATCH(items.searched, \"Hello\")", "items.searched");
        assertRows("MATCH(items.searched, \"hello\")", "items.searched", row("a", "Hello"));
    }

    public void testMatchOnAKeywordChildWithANormalizerNormalizesTheQuery() {
        assertRows("MATCH(items.folded, \"ABC\")", "items.folded", row("a", "abc"));
    }

    public void testMatchPhraseHonoursThePositionGapOfTheChild() {
        assertRows("MATCH_PHRASE(items.gapless, \"red fox\")", "items.gapless", row("a", List.of("red", "fox")));
    }

    public void testMatchOrAComparison() {
        assertRows("MATCH(items.searched, \"Hello\") OR id == \"b\"", "items.searched", row("b", null));
    }

    public void testMatchAfterKeep() {
        assertQuery(
            "NESTED_EXPAND items | KEEP id, items.note | WHERE MATCH(items.note, \"hello\") | SORT id",
            row("a", "hello world"),
            row("b", "say Hello there")
        );
    }

    public void testMatchAfterSort() {
        assertQuery(
            "NESTED_EXPAND items | SORT id | WHERE MATCH(items.note, \"hello\") | KEEP id, items.note",
            row("a", "hello world"),
            row("b", "say Hello there")
        );
    }

    public void testMatchOnARenamedChild() {
        assertQuery(
            "NESTED_EXPAND items | RENAME items.note AS n | WHERE MATCH(n, \"hello\") | KEEP id, n | SORT id",
            row("a", "hello world"),
            row("b", "say Hello there")
        );
    }

    public void testMatchOnACopyOfAChild() {
        assertQuery("NESTED_EXPAND items | EVAL s = items.folded | WHERE MATCH(s, \"ABC\") | KEEP id, s", row("a", "abc"));
    }

    public void testMatchOnAParentFieldOrAChildField() {
        assertRows(
            "MATCH(title, \"alpha\") OR MATCH(items.note, \"say\")",
            "items.note",
            row("a", "goodbye"),
            row("a", "hello world"),
            row("b", "say Hello there")
        );
    }

    public void testNotMatchKeepsTheRowsOfChildrenThatDoNotMatch() {
        assertRows(
            "NOT MATCH(items.note, \"hello\")",
            "items.note",
            row("a", "goodbye"),
            row("c", null),
            row("d", "nothing"),
            row("e", null)
        );
    }

    public void testMatchAndAComparisonOnAnotherChildField() {
        assertRows("MATCH(items.note, \"hello\") AND items.tag == \"x1\"", "items.tag", row("a", "x1"));
    }

    public void testMatchAndAComparisonOnAParentField() {
        assertRows("MATCH(items.note, \"hello\") AND id == \"b\"", "items.note", row("b", "say Hello there"));
    }

    public void testTopNAfterTheSearch() {
        assertQuery(
            "NESTED_EXPAND items | WHERE MATCH(items.note, \"hello\") | SORT id DESC | LIMIT 5 | KEEP id, items.note",
            row("b", "say Hello there"),
            row("a", "hello world")
        );
        assertQuery(
            "NESTED_EXPAND items | WHERE MATCH(items.note, \"hello\") OR MATCH(items.note, \"goodbye\") "
                + "| SORT items.note | LIMIT 2 | KEEP id, items.note",
            row("a", "goodbye"),
            row("a", "hello world")
        );
    }

    public void testScoredMatchKeepsTheRowsOfTheUnscoredQueryAndScoresThem() {
        List<List<Object>> rows = scored("MATCH(items.folded, \"ABC\")");
        assertThat(rows.stream().map(r -> r.get(0)).toList(), equalTo(List.of("a")));
        assertThat((Double) rows.get(0).get(1), greaterThan(0.0));
    }

    public void testScoredMatchSearchesWithTheSearchAnalyzerOfTheChild() {
        assertThat(scored("MATCH(items.searched, \"Hello\")"), equalTo(List.of()));
    }

    public void testBoostScalesTheScoreOfTheChildren() {
        double plain = (Double) scored("MATCH(items.note, \"goodbye\")").get(0).get(1);
        double boosted = (Double) scored("MATCH(items.note, \"goodbye\", {\"boost\": 3.0})").get(0).get(1);
        assertThat(boosted, closeTo(3 * plain, 1e-4));
    }

    public void testScorePredicateSeesTheScoreOfTheSearch() {
        assertThat(
            scored("MATCH(items.note, \"hello\") AND _score > 0.0").stream().map(r -> r.get(0)).toList(),
            equalTo(List.of("a", "b"))
        );
        assertThat(scored("MATCH(items.note, \"hello\") AND _score > 1000.0"), equalTo(List.of()));
    }

    public void testScorePredicateInTheSameDisjunctionAsTheSearch() {
        assertThat(scored("MATCH(items.folded, \"ABC\") OR _score > 1000.0").stream().map(r -> r.get(0)).toList(), equalTo(List.of("a")));
    }

    public void testScoredDisjunctionOfAParentFieldAndAChild() {
        List<List<Object>> rows = scored("MATCH(title, \"alpha\") OR MATCH(items.note, \"say\")");
        assertThat(rows.stream().map(r -> r.get(0)).toList(), equalTo(List.of("a", "a", "b")));
        assertThat((Double) rows.get(0).get(1), equalTo((Double) rows.get(1).get(1)));
        assertThat((Double) rows.get(2).get(1), greaterThan(0.0));
    }

    public void testScoredDisjunctionAddsTheScoreOfBothSides() {
        List<List<Object>> rows = scored("MATCH(title, \"alpha\") OR MATCH(items.note, \"hello\")");
        assertThat(rows.stream().map(r -> r.get(0)).toList(), equalTo(List.of("a", "a", "b")));
        double parentOnly = (Double) rows.get(0).get(1);
        double both = (Double) rows.get(1).get(1);
        assertThat(parentOnly, greaterThan(0.0));
        assertThat(both, greaterThan(parentOnly));
    }

    private List<List<Object>> scored(String condition) {
        String query = "FROM notes METADATA _score | NESTED_EXPAND items | WHERE " + condition + " | KEEP id, _score | SORT id, _score";
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response).stream().map(r -> (List<Object>) new ArrayList<Object>(r)).toList();
        }
    }

    public void testMatchOptionsOnAKeywordChildSearchTheChildDocuments() {
        assertRows("MATCH(items.folded, \"ABC\", {\"boost\": 3.0})", "items.folded", row("a", "abc"));
    }

    public void testSearchOfAColumnOfAnEarlierExpansionIsRefused() {
        assertAcked(prepareCreate("two").setMapping("""
            {"properties": {"id": {"type": "keyword"},
              "items": {"type": "nested", "properties": {"folded": {"type": "keyword"}}},
              "events": {"type": "nested", "properties": {"start": {"type": "long"}}}}}
            """));
        prepareIndex("two").setId("1").setSource("""
            {"id": "a", "items": [{"folded": "abc"}], "events": [{"start": 999}]}""", XContentType.JSON).get();
        refresh("two");
        String query = "FROM two | NESTED_EXPAND items | NESTED_EXPAND events "
            + "| WHERE MATCH(items.folded, \"abc\") OR events.start == 999 | KEEP id";
        Exception e = expectThrows(Exception.class, () -> run(query).close());
        assertThat(e.getMessage(), containsString("only the fields of the NESTED_EXPAND that directly precedes the WHERE"));
    }

    public void testSearchOutsideAWhereIsRefused() {
        for (String query : List.of(
            "FROM notes | NESTED_EXPAND items | STATS total = COUNT(*), matched = COUNT(*) WHERE MATCH(items.folded, \"ABC\")",
            "FROM notes METADATA _score | NESTED_EXPAND items | EVAL s = SCORE(MATCH(items.folded, \"ABC\")) | KEEP id, s"
        )) {
            Exception e = expectThrows(Exception.class, () -> run(query).close());
            assertThat(query, e.getMessage(), containsString("outside a WHERE"));
        }
    }

    public void testSearchOfAChildMappedAsDifferentTypesSearchesItsConvertedValues() {
        assertAcked(prepareCreate("typed_a").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"v": {"type": "keyword"}}}}}
            """));
        assertAcked(prepareCreate("typed_b").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"v": {"type": "long"}}}}}
            """));
        prepareIndex("typed_a").setId("1").setSource("""
            {"id": "a", "items": [{"v": "1"}]}""", XContentType.JSON).get();
        prepareIndex("typed_b").setId("1").setSource("""
            {"id": "b", "items": [{"v": 1}]}""", XContentType.JSON).get();
        refresh("typed_a", "typed_b");
        String bare = "FROM typed_a, typed_b | NESTED_EXPAND items | WHERE MATCH(items.v, \"1\") | KEEP id";
        Exception e = expectThrows(Exception.class, () -> run(bare).close());
        assertThat(e.getMessage(), containsString("Cannot use field [items.v] due to ambiguities being mapped as [2] incompatible types"));
        String keyword = "FROM typed_a, typed_b | NESTED_EXPAND items | WHERE MATCH(items.v::keyword, \"1\") | KEEP id | SORT id";
        try (EsqlQueryResponse response = run(keyword)) {
            assertThat(getValuesList(response), equalTo(List.of(row("a"), row("b"))));
        }
        String number = "FROM typed_a, typed_b | NESTED_EXPAND items | WHERE MATCH(items.v::long, 1) | KEEP id";
        Exception converted = expectThrows(Exception.class, () -> run(number).close());
        assertThat(
            converted.getMessage(),
            containsString("[MATCH] function cannot search [items.v]: only a field mapped as one type can be searched")
        );
    }

    public void testSearchOfAnExpressionOverAChildIsRefused() {
        for (String condition : List.of("MATCH(items.tag::keyword, \"x1\")", "MATCH(TO_STRING(items.tag), \"x1\")")) {
            String query = "FROM notes | NESTED_EXPAND items | WHERE " + condition + " | KEEP id";
            Exception e = expectThrows(Exception.class, () -> run(query).close());
            assertThat(query, e.getMessage(), containsString("only a field of an expanded nested field itself can be searched"));
        }
    }

    public void testSearchOfAComputedValueOverTwoExpansionsIsARuntimeSearch() {
        assertAcked(prepareCreate("pairs").setMapping("""
            {"properties": {"id": {"type": "keyword"},
              "items": {"type": "nested", "properties": {"sku": {"type": "keyword"}}},
              "events": {"type": "nested", "properties": {"start": {"type": "long"}}}}}
            """));
        prepareIndex("pairs").setId("1").setSource("""
            {"id": "a", "items": [{"sku": "abc"}], "events": [{"start": 999}]}""", XContentType.JSON).get();
        refresh("pairs");
        String query = "FROM pairs | NESTED_EXPAND items | NESTED_EXPAND events "
            + "| WHERE MATCH(CONCAT(items.sku, TO_STRING(events.start)), \"abc999\") | KEEP id";
        try (EsqlQueryResponse response = run(query)) {
            assertThat(getValuesList(response), equalTo(List.of(row("a"))));
        }
    }

    public void testSearchOfAKeyOfAFlattenedFieldIsRefused() {
        assumeTrue("flattened keys are behind a feature flag", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        assertAcked(prepareCreate("attrs_long").setMapping("""
            {"properties": {"items": {"type": "nested", "properties": {"attrs": {"properties": {"score": {"type": "long"}}}}}}}
            """));
        assertAcked(prepareCreate("attrs_flattened").setMapping("""
            {"properties": {"items": {"type": "nested", "properties": {"attrs": {"type": "flattened"}}}}}
            """));
        prepareIndex("attrs_long").setId("1").setSource("""
            {"items": [{"attrs": {"score": 7}}]}""", XContentType.JSON).get();
        prepareIndex("attrs_flattened").setId("1").setSource("""
            {"items": [{"attrs": {"score": "42"}}, {"attrs": {"score": "not-a-number"}}]}""", XContentType.JSON).get();
        refresh("attrs_long", "attrs_flattened");
        String query = "FROM attrs_long, attrs_flattened | NESTED_EXPAND items | WHERE MATCH(items.attrs.score, \"not-a-number\") "
            + "| KEEP items.attrs.score";
        Exception e = expectThrows(Exception.class, () -> run(query).close());
        assertThat(
            e.getMessage(),
            containsString("NESTED_EXPAND cannot search [items.attrs.score] with [MATCH]: it is a [keyword] field in [attrs_flattened")
        );
    }

    public void testSearchOfAKeyOfAFlattenedFieldOfAKeywordColumnSearchesIt() {
        assumeTrue("flattened keys are behind a feature flag", EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled());
        assertAcked(prepareCreate("labels_keyword").setMapping("""
            {"properties": {"items": {"type": "nested", "properties": {"attrs": {"properties": {"label": {"type": "keyword"}}}}}}}
            """));
        assertAcked(prepareCreate("labels_flattened").setMapping("""
            {"properties": {"items": {"type": "nested", "properties": {"attrs": {"type": "flattened"}}}}}
            """));
        prepareIndex("labels_keyword").setId("1").setSource("""
            {"items": [{"attrs": {"label": "red"}}, {"attrs": {"label": "blue"}}]}""", XContentType.JSON).get();
        prepareIndex("labels_flattened").setId("1").setSource("""
            {"items": [{"attrs": {"label": "red"}}, {"attrs": {"label": "green"}}]}""", XContentType.JSON).get();
        refresh("labels_keyword", "labels_flattened");
        String query = "FROM labels_* METADATA _index | NESTED_EXPAND items | WHERE MATCH(items.attrs.label, \"red\") "
            + "| KEEP _index, items.attrs.label | SORT _index";
        try (EsqlQueryResponse response = run(query)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("labels_flattened", "red"), List.of("labels_keyword", "red"))));
        }
    }

    public void testSearchOrOfAnEvalOverTheExpansionKeepsTheSearchOfTheChildDocuments() {
        assertQuery(
            "NESTED_EXPAND items | EVAL n = LENGTH(items.tag) | WHERE MATCH(items.note, \"hello\") OR n == 1 | KEEP id, n | SORT id, n",
            row("a", 1),
            row("a", 2),
            row("b", 2),
            row("e", 1)
        );
    }

    public void testMatchAfterALookupJoinSearchesTheChildDocuments() {
        assertAcked(
            prepareCreate("labels").setSettings(Settings.builder().put("index.mode", "lookup").put("index.number_of_shards", 1))
                .setMapping("""
                    {"properties": {"id": {"type": "keyword"}, "label": {"type": "keyword"}}}
                    """)
        );
        prepareIndex("labels").setId("a").setSource("""
            {"id": "a", "label": "first"}""", XContentType.JSON).get();
        prepareIndex("labels").setId("b").setSource("""
            {"id": "b", "label": "second"}""", XContentType.JSON).get();
        refresh("labels");
        assertQuery(
            "NESTED_EXPAND items | LOOKUP JOIN labels ON id | WHERE MATCH(items.note, \"hello\") | KEEP id, items.note, label | SORT id",
            row("a", "hello world", "first"),
            row("b", "say Hello there", "second")
        );
    }

    public void testParentDocumentsOfAnotherIndexWithAFieldOfTheChildsNameAreNotSearched() {
        assertAcked(prepareCreate("nested_idx").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "outer": {"properties": {
              "items": {"type": "nested", "properties": {"note": {"type": "text"}}}}}}}
            """));
        assertAcked(prepareCreate("flat_idx").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "outer": {"type": "object", "subobjects": false, "properties": {
              "items.note": {"type": "text"}}}}}
            """));
        prepareIndex("nested_idx").setId("1").setSource("""
            {"id": "a", "outer": {"items": [{"note": "hello"}]}}""", XContentType.JSON).get();
        prepareIndex("flat_idx").setId("1").setSource("""
            {"id": "b", "outer": {"items.note": "hello"}}""", XContentType.JSON).get();
        refresh("nested_idx", "flat_idx");
        String from = "FROM nested_idx, flat_idx METADATA _score | NESTED_EXPAND outer.items | WHERE ";
        String keep = " | KEEP id, outer.items.note | SORT id";
        try (EsqlQueryResponse response = run(from + "MATCH(outer.items.note, \"hello\")" + keep)) {
            assertThat(getValuesList(response), equalTo(List.of(row("a", "hello"))));
        }
        try (EsqlQueryResponse response = run(from + "NOT MATCH(outer.items.note, \"hello\")" + keep)) {
            assertThat(getValuesList(response), equalTo(List.of(row("b", null))));
        }
        try (EsqlQueryResponse response = run(from + "MATCH(outer.items.note, \"hello\") | KEEP id, _score | SORT id")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.stream().map(r -> r.get(0)).toList(), equalTo(List.of("a")));
            assertThat((Double) rows.get(0).get(1), greaterThan(0.0));
        }
    }

    public void testMatchAfterALimitIsRefused() {
        assertRefused("FROM notes | NESTED_EXPAND items | LIMIT 100 | WHERE MATCH(items.searched, \"Hello\") | KEEP id");
    }

    private void assertRefused(String query) {
        Exception e = expectThrows(Exception.class, () -> run(query).close());
        assertThat(query, e.getMessage(), containsString("[MATCH] function cannot be used after LIMIT"));
    }

    public void testChildrenAcrossPagesShardsSegmentsAndDeletedParentsKeepTheirRows() {
        assumeTrue("the page_size pragma is snapshot-only", Build.current().isSnapshot());
        assertAcked(
            prepareCreate("wide").setSettings(Settings.builder().put("index.number_of_shards", randomIntBetween(1, 3))).setMapping("""
                {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
                  "n": {"type": "integer"}, "note": {"type": "text"}}}}}
                """)
        );
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < 12; parent++) {
            StringBuilder children = new StringBuilder();
            int count = parent % 4 == 3 ? 9 : parent % 4;
            for (int child = 0; child < count; child++) {
                boolean matches = (parent + child) % 3 == 0;
                children.append(child == 0 ? "" : ",").append("{\"n\": ").append(child).append(", \"note\": \"");
                children.append(matches ? "match" : "other").append("\"}");
                if (matches && parent != 6) {
                    expected.add(row(String.format(Locale.ROOT, "p%02d", parent), child));
                }
            }
            prepareIndex("wide").setId("p" + parent)
                .setSource(
                    "{\"id\": \"" + String.format(Locale.ROOT, "p%02d", parent) + "\", \"items\": [" + children + "]}",
                    XContentType.JSON
                )
                .get();
            if (parent % 4 == 3) {
                refresh("wide");
            }
        }
        client().prepareDelete("wide", "p6").get();
        refresh("wide");
        String query = "FROM wide | NESTED_EXPAND items | WHERE MATCH(items.note, \"match\") | KEEP id, items.n | SORT id, items.n";
        try (
            EsqlQueryResponse response = run(
                syncEsqlQueryRequest(query).pragmas(new QueryPragmas(Settings.builder().put("page_size", between(1, 4)).build()))
            )
        ) {
            assertThat(query, getValuesList(response), equalTo(expected));
        }
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsRefused() {
        assertAcked(prepareCreate("rt").setMapping("""
            {"runtime": {"items.calc": {"type": "keyword"}},
             "properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "dynamic": false,
               "properties": {"qty": {"type": "long"}}}}}
            """));
        assertAcked(prepareCreate("mp").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested",
              "properties": {"qty": {"type": "long"}, "calc": {"type": "keyword"}}}}}
            """));
        for (String index : List.of("rt", "mp")) {
            prepareIndex(index).setId("1").setSource("""
                {"id": "a", "items": [{"qty": 1, "calc": "x"}]}""", XContentType.JSON).get();
        }
        refresh("rt", "mp");
        String query = "FROM rt, mp | NESTED_EXPAND items | WHERE MATCH(items.calc, \"x\") | KEEP id";
        Exception e = expectThrows(Exception.class, () -> run(query).close());
        assertThat(e.getMessage(), containsString("it is a runtime field in some indices and a field of nested [items] in others"));
    }

    private void assertQuery(String body, List<?>... expected) {
        String query = "FROM notes | " + body;
        try (EsqlQueryResponse response = run(query)) {
            assertThat(query, getValuesList(response), equalTo(List.of(expected)));
        }
    }

    private void assertRows(String condition, String field, List<?>... expected) {
        String query = "FROM notes | NESTED_EXPAND items | WHERE " + condition + " | KEEP id, " + field + " | SORT id, " + field;
        try (EsqlQueryResponse response = run(query)) {
            assertThat(query, getValuesList(response), equalTo(List.of(expected)));
        }
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private void index(String id, String source) {
        prepareIndex("notes").setId(id).setSource(source, XContentType.JSON).get();
    }
}
