/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.kql.KqlPlugin;
import org.junit.Before;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.common.collect.Iterators.toList;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.CoreMatchers.containsString;

//@TestLogging(value = "org.elasticsearch.xpack.esql:TRACE,org.elasticsearch.compute:TRACE", reason = "debug")
public class ScoreFunctionIT extends AbstractEsqlIntegTestCase {

    @Before
    public void setupIndex() {
        createAndPopulateIndex();
    }

    public void testPushingDownEvalWithScore() {
        var query = """
            FROM test
            | EVAL first_score = score(match(content, "dog")), s = [1]
            | LIMIT 2
            """;

        try (var resp = run(query)) {
            assertColumnTypes(resp.columns(), List.of("text", "integer", "double", "integer"));
            assertColumnNames(resp.columns(), List.of("content", "id", "first_score", "s"));
            var results = resp.values();
            final int expectedNumRows = 2;
            final int expectedNumColumns = 4;
            for (int i = 0; i < expectedNumRows; i++) {
                var row = toList(results.next());
                assertEquals(expectedNumColumns, row.size());
                for (var column : row) {
                    assertNotNull(column);
                }
            }
            if (results.hasNext()) {
                fail("Expected only 2 rows but got more");
            }
        }
    }

    public void testPushingDownEvalWithNestedScore() {
        var query = """
            FROM test
            | EVAL first_score = TO_INTEGER(0.2 + SCORE(MATCH(content, "dog")))
            | LIMIT 3
            """;

        try (var resp = run(query)) {
            assertColumnTypes(resp.columns(), List.of("text", "integer", "integer"));
            assertColumnNames(resp.columns(), List.of("content", "id", "first_score"));
            var results = resp.values();
            final int expectedRows = 3;
            final int expectedColumns = 3;
            for (int i = 0; i < expectedRows; i++) {
                var row = toList(results.next());
                assertEquals(expectedColumns, row.size());
                for (var column : row) {
                    assertNotNull(column);
                }
            }
            if (results.hasNext()) {
                fail("Expected only 2 rows but got more");
            }
        }
    }

    public void testScoreSingleNoMetadata() {
        var query = """
            FROM test
            | WHERE match(content, "fox") AND match(content, "brown")
            | EVAL first_score = score(match(content, "fox"))
            | KEEP id, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            assertValues(resp.values(), List.of(List.of(1, 1.156558871269226), List.of(6, 0.9114001989364624)));
        }
    }

    public void testScoreWithLimit() {
        var query = """
            FROM test
            | WHERE match(content, "fox") AND match(content, "brown")
            | EVAL first_score = score(match(content, "fox"))
            | KEEP id, first_score
            | SORT id
            | LIMIT 1
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            assertValues(resp.values(), List.of(List.of(1, 1.156558871269226)));
        }
    }

    public void testScoreAfterLimit() {
        var query = """
            FROM test
            | WHERE match(content, "fox") AND match(content, "brown")
            | LIMIT 1
            | EVAL first_score = score(match(content, "fox"))
            | KEEP id, first_score
            | SORT id
            """;

        var error = expectThrows(VerificationException.class, () -> run(query));
        assertThat(error.getMessage(), containsString("[SCORE] function cannot be used after LIMIT"));
    }

    public void testScoreQueryExpressions() {
        var query = """
            FROM test METADATA _score
            | WHERE match(content, "fox") AND match(content, "brown")
            | EVAL first_score = score(match(content, CONCAT("brown ", " fox")))
            | KEEP id, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            assertValues(resp.values(), List.of(List.of(1, 1.4274532794952393), List.of(6, 1.1248724460601807)));
        }
    }

    public void testDisjunctionWithFiltersNoMetadata() {
        var query = """
            FROM test
            | EVAL first_score = score((match(content, "fox") OR match(content, "brown")) AND id > 1)
            | WHERE match(content, "fox") AND match(content, "brown")
            | KEEP id, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            // id > 1 is false for the row with id 1, so the conjunction does not add the score of the searches in it
            assertValues(resp.values(), List.of(List.of(1, 0.0), List.of(6, 1.1248724162578583)));
        }
    }

    /**
     * The {@code LENGTH} keeps the filter out of Lucene, so the filter is scored in compute. Without expensive queries the
     * {@code NESTED_ANY} cannot be a nested Lucene query either, so it is evaluated per row by reading the children, which needs the
     * planner settings. The scorer of the {@code AND} evaluates it too, so it needs the same planner settings as the filter.
     */
    public void testScoredFilterWithNestedAnyInsideAnd() {
        assumeTrue("NESTED_ANY needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assertAcked(prepareCreate("nested_scores").setSettings(Settings.builder().put("index.number_of_shards", 1)).setMapping("""
            {"properties": {"id": {"type": "integer"}, "content": {"type": "text"},
              "items": {"type": "nested", "properties": {"qty": {"type": "integer"}}}}}
            """));
        prepareIndex("nested_scores").setId("1").setSource("""
            {"id": 1, "content": "This is a brown fox", "items": [{"qty": 1}, {"qty": 2}]}""", XContentType.JSON).get();
        prepareIndex("nested_scores").setId("2").setSource("""
            {"id": 2, "content": "This is a brown fox", "items": [{"qty": 1}]}""", XContentType.JSON).get();
        refresh("nested_scores");

        var query = """
            FROM nested_scores METADATA _score
            | WHERE (match(content, "fox") AND NESTED_ANY(items.qty > 1)) OR LENGTH(content) > 1000
            | KEEP id, _score
            | SORT id
            """;

        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), false));
        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score"));
            assertValues(resp.values(), List.of(List.of(1, 0.18232156336307526)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
        }
    }

    public void testScoreDifferentWhereMatch() {
        var query = """
            FROM test METADATA _score
            | EVAL first_score = score(match(content, "brown"))
            | WHERE match(content, "fox")
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.156558871269226, 0.2708943784236908), List.of(6, 0.9114001989364624, 0.21347221732139587))
            );
        }
    }

    public void testScoreDifferentWhereMatchNoMetadata() {
        var query = """
            FROM test
            | EVAL first_score = score(match(content, "brown"))
            | WHERE match(content, "fox")
            | KEEP id, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            assertValues(resp.values(), List.of(List.of(1, 0.2708943784236908), List.of(6, 0.21347221732139587)));
        }
    }

    public void testScoreInWhereWithMatch() {
        var query = """
            FROM test
            | WHERE score(match(content, "brown"))
            """;

        var error = expectThrows(VerificationException.class, () -> run(query));
        assertThat(error.getMessage(), containsString("[SCORE] function can't be used in WHERE"));
    }

    public void testScoreInWhereWithFilter() {
        var query = """
            FROM test
            | WHERE score(id > 0)
            """;

        var error = expectThrows(VerificationException.class, () -> run(query));
        assertThat(error.getMessage(), containsString("Condition expression needs to be boolean, found [DOUBLE]"));
    }

    public void testScoreNonFullTextFunction() {
        var query = """
            FROM test
            | EVAL meaningless = score(abs(-0.1))
            | KEEP id, meaningless
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "meaningless"));
            assertColumnTypes(resp.columns(), List.of("integer", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 0.0), List.of(2, 0.0), List.of(3, 0.0), List.of(4, 0.0), List.of(5, 0.0), List.of(6, 0.0))
            );
        }
    }

    public void testScoreMultipleWhereMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE match(content, "brown")
            | WHERE match(content, "fox")
            | EVAL first_score = score(match(content, "brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 0.2708943784236908), List.of(6, 1.1248724460601807, 0.21347221732139587))
            );
        }
    }

    public void testScoreMultipleWhereKqlMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE kql("brown")
            | WHERE match(content, "fox")
            | EVAL first_score = score(kql("brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 0.2708943784236908), List.of(6, 1.1248724460601807, 0.21347221732139587))
            );
        }
    }

    public void testScoreMultipleWhereQstrMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown")
            | WHERE match(content, "fox")
            | EVAL first_score = score(qstr("brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 0.2708943784236908), List.of(6, 1.1248724460601807, 0.21347221732139587))
            );
        }
    }

    public void testScoreSameWhereQstrAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") AND match(content, "fox")
            | EVAL first_score = score(qstr("brown") AND match(content, "fox"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 1.4274532496929169), List.of(6, 1.1248724460601807, 1.1248724162578583))
            );
        }
    }

    public void testScoreSingleWhereQstrAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") AND match(content, "fox")
            | EVAL first_score = score(qstr("brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 0.2708943784236908), List.of(6, 1.1248724460601807, 0.21347221732139587))
            );
        }
    }

    public void testScoreBothWhereQstrAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") AND match(content, "fox")
            | EVAL first_score = score(qstr("brown"))
            | EVAL second_score = score(match(content, "fox"))
            | KEEP id, _score, first_score, second_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score", "second_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 1.4274532794952393, 0.2708943784236908, 1.156558871269226),
                    List.of(6, 1.1248724460601807, 0.21347221732139587, 0.9114001989364624)
                )
            );
        }
    }

    public void testScoreSameWhereKqlAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE kql("brown") AND match(content, "fox")
            | EVAL first_score = score(kql("brown") AND match(content, "fox"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 1.4274532496929169), List.of(6, 1.1248724460601807, 1.1248724162578583))
            );
        }
    }

    public void testScoreSingleWhereKqlAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE kql("brown") AND match(content, "fox")
            | EVAL first_score = score(kql("brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(List.of(1, 1.4274532794952393, 0.2708943784236908), List.of(6, 1.1248724460601807, 0.21347221732139587))
            );
        }
    }

    public void testScoreBothWhereKqlAndMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE kql("brown") AND match(content, "fox")
            | EVAL first_score = score(kql("brown"))
            | EVAL second_score = score(match(content, "fox"))
            | KEEP id, _score, first_score, second_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score", "second_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 1.4274532794952393, 0.2708943784236908, 1.156558871269226),
                    List.of(6, 1.1248724460601807, 0.21347221732139587, 0.9114001989364624)
                )
            );
        }
    }

    public void testScoreSameWhereQstrORMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") OR match(content, "fox")
            | EVAL first_score = score(qstr("brown") OR match(content, "fox"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 1.4274532794952393, 1.4274532496929169),
                    List.of(2, 0.2708943784236908, 0.2708943784236908),
                    List.of(3, 0.2708943784236908, 0.2708943784236908),
                    List.of(4, 0.19301524758338928, 0.19301524758338928),
                    List.of(6, 1.1248724460601807, 1.1248724162578583)
                )
            );
        }
    }

    public void testScoreSingleWhereQstrORMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") OR match(content, "fox")
            | EVAL first_score = score(qstr("brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 1.4274532794952393, 0.2708943784236908),
                    List.of(2, 0.2708943784236908, 0.2708943784236908),
                    List.of(3, 0.2708943784236908, 0.2708943784236908),
                    List.of(4, 0.19301524758338928, 0.19301524758338928),
                    List.of(6, 1.1248724460601807, 0.21347221732139587)
                )
            );
        }
    }

    public void testScoreBothWhereQstrORMatch() {
        var query = """
            FROM test METADATA _score
            | WHERE qstr("brown") OR match(content, "fox")
            | EVAL first_score = score(qstr("brown"))
            | EVAL second_score = score(match(content, "fox"))
            | KEEP id, _score, first_score, second_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score", "second_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 1.4274532794952393, 0.2708943784236908, 1.156558871269226),
                    List.of(2, 0.2708943784236908, 0.2708943784236908, 0.0),
                    List.of(3, 0.2708943784236908, 0.2708943784236908, 0.0),
                    List.of(4, 0.19301524758338928, 0.19301524758338928, 0.0),
                    List.of(6, 1.1248724460601807, 0.21347221732139587, 0.9114001989364624)
                )
            );
        }
    }

    public void testSimpleScoreAlone() {
        var query = """
            FROM test METADATA _score
            | EVAL first_score = score(match(content, "brown"))
            | KEEP id, _score, first_score
            | SORT id
            """;

        try (var resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("id", "_score", "first_score"));
            assertColumnTypes(resp.columns(), List.of("integer", "double", "double"));
            assertValues(
                resp.values(),
                List.of(
                    List.of(1, 0.0, 0.2708943784236908),
                    List.of(2, 0.0, 0.2708943784236908),
                    List.of(3, 0.0, 0.2708943784236908),
                    List.of(4, 0.0, 0.19301524758338928),
                    List.of(5, 0.0, 0.0),
                    List.of(6, 0.0, 0.21347221732139587)
                )
            );
        }
    }

    private void createAndPopulateIndex() {
        var indexName = "test";
        var client = client().admin().indices();
        var CreateRequest = client.prepareCreate(indexName)
            .setSettings(Settings.builder().put("index.number_of_shards", 1))
            .setMapping("id", "type=integer", "content", "type=text");
        assertAcked(CreateRequest);
        client().prepareBulk()
            .add(new IndexRequest(indexName).id("1").source("id", 1, "content", "This is a brown fox"))
            .add(new IndexRequest(indexName).id("2").source("id", 2, "content", "This is a brown dog"))
            .add(new IndexRequest(indexName).id("3").source("id", 3, "content", "This dog is really brown"))
            .add(new IndexRequest(indexName).id("4").source("id", 4, "content", "The dog is brown but this document is very very long"))
            .add(new IndexRequest(indexName).id("5").source("id", 5, "content", "There is also a white cat"))
            .add(new IndexRequest(indexName).id("6").source("id", 6, "content", "The quick brown fox jumps over the lazy dog"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        ensureYellow(indexName);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), KqlPlugin.class);
    }
}
