/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A full-text function in a {@code NESTED_ANY} body gives the same parents whether Lucene runs it inside a nested query or on each
 * child document the children are read from, which {@code search.allow_expensive_queries: false} forces. Both are searches of the
 * index, so either way the mapping decides how the field is analyzed.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 1)
public class NestedAnyFullTextIT extends AbstractEsqlIntegTestCase {
    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), EsqlActionRuntimeFieldIT.TestRuntimeFieldPlugin.class);
    }

    @Before
    public void createNotes() {
        assumeTrue("NESTED_ANY needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assertAcked(
            prepareCreate("notes").setSettings(
                Settings.builder()
                    .put("index.number_of_shards", randomIntBetween(1, 3))
                    .put("index.analysis.normalizer.folding.type", "custom")
                    .putList("index.analysis.normalizer.folding.filter", "lowercase")
            ).setMapping("""
                {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
                  "note": {"type": "text"},
                  "tag": {"type": "keyword"},
                  "folded": {"type": "keyword", "normalizer": "folding"},
                  "searched": {"type": "text", "search_analyzer": "whitespace"},
                  "cased": {"type": "text", "analyzer": "whitespace"},
                  "gapless": {"type": "text", "position_increment_gap": 0}
                }}}}
                """)
        );
        index("a", """
              {"id": "a", "items": [
            {"note": "hello world", "tag": "x1", "folded": "Abc", "searched": "Hello", "cased": "Running", "gapless": ["red", "fox"]},
            {"note": "goodbye", "tag": "y"}]}""");
        index("b", """
            {"id": "b", "items": [{"note": "say Hello there", "tag": "x2"}]}""");
        index("c", """
            {"id": "c"}""");
        index("d", """
            {"id": "d", "items": [{"note": "nothing", "tag": "x1"}]}""");
        index("e", """
            {"id": "e", "items": [{"tag": "q"}]}""");
        index("f", """
            {"id": "f", "items": [{"note": ["hello", "world"], "tag": "m"}]}""");
        index("g", """
            {"id": "g", "items": [{"note": "Hello", "tag": "X1"}]}""");
        refresh("notes");
    }

    @After
    public void resetExpensiveQueries() {
        updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
    }

    public void testMatchOnATextChild() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"hello\"))", "a", "b", "f", "g");
    }

    public void testMatchIsCaseInsensitiveAsTheAnalyzerIs() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"HELLO\"))", "a", "b", "f", "g");
    }

    public void testMatchPhraseOnATextChildDoesNotSpanTheValuesOfAMultivaluedChild() {
        assertSameParents("NESTED_ANY(MATCH_PHRASE(items.note, \"hello world\"))", "a");
    }

    public void testMatchOperator() {
        assertSameParents("NESTED_ANY(items.note : \"hello\")", "a", "b", "f", "g");
    }

    public void testMatchOnAKeywordChildIsExact() {
        assertSameParents("NESTED_ANY(MATCH(items.tag, \"x1\"))", "a", "d");
    }

    public void testMatchWithAnOptionSearchesTheValuesOfAMultivaluedChildTogether() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"hello world\", {\"operator\": \"AND\"}))", "a", "f");
    }

    public void testNotMatchIsTrueForAChildWithoutTheField() {
        assertSameParents("NESTED_ANY(NOT MATCH(items.note, \"hello\"))", "a", "d", "e");
    }

    public void testNotNestedAnyOfMatchKeepsParentsWithoutAMatchingChildOrWithoutChildren() {
        assertSameParents("NOT NESTED_ANY(MATCH(items.note, \"hello\"))", "c", "d", "e");
    }

    public void testMatchAndAComparisonHoldForTheSameChild() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"hello\") AND items.tag == \"x1\")", "a");
    }

    public void testMatchBesideAConjunctLuceneDoesNotPush() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"hello\") AND LENGTH(items.tag) == 2)", "a", "b", "g");
    }

    public void testMatchInEval() {
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            assertRows(
                "FROM notes | EVAL h = NESTED_ANY(MATCH(items.note, \"hello\")) | KEEP id, h | SORT id",
                List.of(
                    List.of("a", true),
                    List.of("b", true),
                    List.of("c", false),
                    List.of("d", false),
                    List.of("e", false),
                    List.of("f", true),
                    List.of("g", true)
                )
            );
        }
    }

    public void testMatchOnAKeywordChildWithANormalizerNormalizesTheQuery() {
        assertSameParents("NESTED_ANY(MATCH(items.folded, \"ABC\"))", "a");
    }

    public void testMatchOnATextChildSearchesWithItsSearchAnalyzer() {
        assertSameParents("NESTED_ANY(MATCH(items.searched, \"Hello\"))");
    }

    public void testMatchOnATextChildUsesItsAnalyzer() {
        assertSameParents("NESTED_ANY(MATCH(items.cased, \"Running\"))", "a");
        assertSameParents("NESTED_ANY(MATCH(items.cased, \"running\"))");
    }

    public void testMatchPhraseHonoursThePositionGapOfTheChild() {
        assertSameParents("NESTED_ANY(MATCH_PHRASE(items.gapless, \"red fox\"))", "a");
    }

    public void testMatchAndAFunctionOfTheSameChild() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"hello\") AND LENGTH(items.note) > 5)", "a", "b");
    }

    public void testMatchOrAComparison() {
        assertSameParents("NESTED_ANY(MATCH(items.note, \"goodbye\") OR items.tag == \"q\")", "a", "e");
    }

    public void testMatchOnARuntimeFieldUnderTheNestedPathIsRefused() {
        assertAcked(prepareCreate("runtime_notes").setMapping("""
            {"runtime": {"items.calc": {"type": "keyword"}},
             "properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"qty": {"type": "long"}}}}}
            """));
        prepareIndex("runtime_notes").setId("a").setSource("""
            {"id": "a", "items": [{"calc": "x", "qty": 1}]}""", XContentType.JSON).get();
        refresh("runtime_notes");
        for (String query : List.of(
            "FROM runtime_notes | WHERE NESTED_ANY(MATCH(items.calc, \"x\")) | KEEP id",
            "FROM runtime_notes | EVAL h = NESTED_ANY(MATCH(items.calc, \"x\")) | KEEP id, h"
        )) {
            Exception e = expectThrows(Exception.class, () -> run(query).close());
            assertThat(query, e.getMessage(), containsString("Field [items.calc] is outside the nested scope"));
        }
    }

    public void testQueryStringOverANamedCollection() {
        assertSameParents("NESTED_ANY(items, QSTR(\"items.note:hello\"))", "a", "b", "f", "g");
    }

    public void testQueryStringWithAFoldableQuerySearchesTheChildren() {
        assertSameParents("NESTED_ANY(items, QSTR(CONCAT(\"items.note:\", \"hello\")))", "a", "b", "f", "g");
    }

    public void testQueryStringOnAKeywordChildIsExact() {
        assertSameParents("NESTED_ANY(items, QSTR(\"items.tag:x1\"))", "a", "d");
    }

    public void testQueryStringAndAComparisonHoldForTheSameChild() {
        assertSameParents("NESTED_ANY(QSTR(\"items.note:hello\") AND items.tag == \"x1\")", "a");
    }

    public void testQueryStringOnAFieldOutsideTheNestedObjectsIsRejected() {
        assertRejected("NESTED_ANY(items, QSTR(\"id:a\"))", "Field [id] is outside the nested scope");
    }

    public void testQueryStringWithoutAFieldIsRejected() {
        assertRejected("NESTED_ANY(items, QSTR(\"goodbye\"))", "NESTED_ANY requires QSTR to name each nested field it searches");
    }

    public void testQueryStringWithADefaultFieldOfTheNestedObjectsSearchesIt() {
        assertSameParents("NESTED_ANY(items, QSTR(\"goodbye\", {\"default_field\": \"items.note\"}))", "a");
    }

    public void testQueryStringOnARuntimeFieldIsRejected() {
        createRuntimeNotes();
        assertRejected("runtime_notes", "NESTED_ANY(items, QSTR(\"flag:const\"))", "Field [flag] is outside the nested scope");
        assertRejected("runtime_notes", "NESTED_ANY(items, QSTR(\"items.calc:x\"))", "Field [items.calc] is outside the nested scope");
    }

    public void testQueryStringBesideRuntimeFieldsItDoesNotSearchGivesTheSameParents() {
        createRuntimeNotes();
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            assertRows("FROM runtime_notes | WHERE NESTED_ANY(items, QSTR(\"items.qty:1\")) | KEEP id | SORT id", List.of(List.of("a")));
        }
    }

    public void testMatchOnAFlattenedKeyConvertedToAnotherTypeIsRefused() {
        createScores();
        String message =
            "NESTED_ANY cannot search [items.attrs.score] with [MATCH]: it is a key of a flattened field in [scores_flattened:";
        assertRejected("scores_*", "NESTED_ANY(MATCH(items.attrs.score, \"not-a-number\"))", message);
        String eval = "FROM scores_* | EVAL h = NESTED_ANY(MATCH(items.attrs.score, \"not-a-number\")) | KEEP id, h";
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            Exception e = expectThrows(Exception.class, () -> run(eval).close());
            assertThat(eval, e.getMessage(), containsString(message));
        }
    }

    public void testMatchOnAFlattenedKeyOfAKeywordColumnSearchesIt() {
        assumeTrue(
            "a key of a flattened field is a column only with the flattened keys feature flag",
            EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled()
        );
        createScores();
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            assertRows(
                "FROM scores_flattened | WHERE NESTED_ANY(MATCH(items.attrs.score, \"not-a-number\")) | KEEP id",
                List.of(List.of("f"))
            );
        }
    }

    public void testQueryStringOnAFlattenedKeyOfAKeywordColumnSearchesIt() {
        assumeTrue(
            "a key of a flattened field is a column only with the flattened keys feature flag",
            EsqlCapabilities.Cap.FLATTENED_KEYS.isEnabled()
        );
        createScores();
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            assertRows(
                "FROM scores_flattened | WHERE NESTED_ANY(items, QSTR(\"items.attrs.score:not-a-number\")) | KEEP id",
                List.of(List.of("f"))
            );
        }
    }

    public void testQueryStringOnAFlattenedKeyOutsideTheNestedObjectsIsRejected() {
        assertAcked(prepareCreate("labeled_notes").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "labels": {"type": "flattened"}, "items": {"type": "nested", "properties": {
              "note": {"type": "text"}}}}}
            """));
        prepareIndex("labeled_notes").setId("a").setSource("""
            {"id": "a", "labels": {"k": "v"}, "items": [{"note": "hello"}]}""", XContentType.JSON).get();
        refresh("labeled_notes");
        assertRejected("labeled_notes", "NESTED_ANY(items, QSTR(\"labels.k:v\"))", "Field [labels.k] is outside the nested scope");
    }

    /** {@code items.attrs.score} is a {@code long} in one index and a key of a {@code flattened} field in the other. */
    private void createScores() {
        assertAcked(prepareCreate("scores_long").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
              "attrs": {"properties": {"score": {"type": "long"}}}}}}}
            """));
        assertAcked(prepareCreate("scores_flattened").setMapping("""
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
              "attrs": {"type": "flattened"}}}}}
            """));
        prepareIndex("scores_long").setId("l").setSource("""
            {"id": "l", "items": [{"attrs": {"score": 42}}]}""", XContentType.JSON).get();
        prepareIndex("scores_flattened").setId("f").setSource("""
            {"id": "f", "items": [{"attrs": {"score": "not-a-number"}}]}""", XContentType.JSON).get();
        refresh("scores_long", "scores_flattened");
    }

    /** {@code flag} is a runtime field whose script emits the same value for every document it runs on. */
    private void createRuntimeNotes() {
        assertAcked(prepareCreate("runtime_notes").setMapping("""
            {"runtime": {
               "flag": {"type": "keyword", "script": {"source": "", "lang": "dummy"}},
               "items.calc": {"type": "keyword"}
             },
             "properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"qty": {"type": "long"}}}}}
            """));
        prepareIndex("runtime_notes").setId("a").setSource("""
            {"id": "a", "items": [{"calc": "x", "qty": 1}]}""", XContentType.JSON).get();
        prepareIndex("runtime_notes").setId("b").setSource("""
            {"id": "b", "items": [{"calc": "x", "qty": 2}]}""", XContentType.JSON).get();
        refresh("runtime_notes");
    }

    private void assertRejected(String condition, String message) {
        assertRejected("notes", condition, message);
    }

    private void assertRejected(String index, String condition, String message) {
        String query = "FROM " + index + " | WHERE " + condition + " | KEEP id";
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            Exception e = expectThrows(Exception.class, () -> run(query).close());
            assertThat(query, e.getMessage(), containsString(message));
        }
    }

    private void assertSameParents(String condition, String... expected) {
        List<List<Object>> rows = Arrays.stream(expected).map(id -> List.<Object>of(id)).toList();
        for (boolean expensive : new boolean[] { true, false }) {
            allowExpensiveQueries(expensive);
            assertRows("FROM notes | WHERE " + condition + " | KEEP id | SORT id", rows);
        }
    }

    private void allowExpensiveQueries(boolean allowed) {
        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), allowed));
    }

    private void assertRows(String query, List<List<Object>> expected) {
        try (EsqlQueryResponse response = run(query)) {
            assertThat(query, getValuesList(response), equalTo(expected));
        }
    }

    private void index(String id, String source) {
        prepareIndex("notes").setId(id).setSource(source, XContentType.JSON).get();
    }
}
