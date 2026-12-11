/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A full-text function in a {@code NESTED_ANY} body gives the same parents whether Lucene runs it as a nested query, which is the
 * mapping's own search, or the children are read and searched row by row, which {@code search.allow_expensive_queries: false}
 * forces. A child the row-by-row search cannot stand in for is refused there rather than searched differently.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 1)
public class NestedAnyFullTextIT extends AbstractEsqlIntegTestCase {
    @Before
    public void createNotes() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assertAcked(
            prepareCreate("notes").setSettings(
                Settings.builder()
                    .put("index.analysis.normalizer.folding.type", "custom")
                    .putList("index.analysis.normalizer.folding.filter", "lowercase")
            ).setMapping("""
                {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
                  "note": {"type": "text"},
                  "tag": {"type": "keyword"},
                  "folded": {"type": "keyword", "normalizer": "folding"},
                  "searched": {"type": "text", "search_analyzer": "whitespace"}
                }}}}
                """)
        );
        index(
            "a",
            """
                {"id": "a", "items": [{"note": "hello world", "tag": "x1", "folded": "Abc", "searched": "Hello"}, {"note": "goodbye", "tag": "y"}]}"""
        );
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

    public void testKeywordChildWithANormalizerIsSearchedByLuceneAndRefusedRowByRow() {
        String query = "FROM notes | WHERE NESTED_ANY(MATCH(items.folded, \"ABC\")) | KEEP id | SORT id";
        allowExpensiveQueries(true);
        assertRows(query, List.of(List.of("a")));
        allowExpensiveQueries(false);
        assertRefused(query, "NESTED_ANY cannot search [items.folded]");
    }

    public void testTextChildWithASearchAnalyzerIsSearchedByLuceneWithItAndRefusedRowByRow() {
        String query = "FROM notes | WHERE NESTED_ANY(MATCH(items.searched, \"Hello\")) | KEEP id | SORT id";
        allowExpensiveQueries(true);
        assertRows(query, List.of());
        allowExpensiveQueries(false);
        assertRefused(query, "NESTED_ANY cannot search [items.searched]");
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

    private void assertRefused(String query, String message) {
        Exception e = expectThrows(Exception.class, () -> run(query).close());
        assertThat(e.getMessage(), containsString(message));
    }

    private void index(String id, String source) {
        prepareIndex("notes").setId(id).setSource(source, XContentType.JSON).get();
    }
}
