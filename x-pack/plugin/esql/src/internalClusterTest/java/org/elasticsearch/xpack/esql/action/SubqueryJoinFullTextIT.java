/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.VerificationException;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Full-text functions after a {@code JOIN} on a subquery. A search of a left field runs against the left side's documents. A
 * subquery column can't be searched, as a field of a {@code LOOKUP JOIN} can't, unless the search is of computed values: a
 * conversion that changes how the values match, or a column that {@code FILLNULL} fills.
 */
public class SubqueryJoinFullTextIT extends AbstractEsqlIntegTestCase {

    /**
     * Short enough that a query which hangs fails the test instead of the suite.
     */
    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    private static final List<String> JOINS = List.of("LEFT OUTER", "INNER");

    @Before
    public void requireJoinOnSubquery() {
        assumeTrue("requires JOIN on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
    }

    @Before
    public void createIndices() {
        assertAcked(client().admin().indices().prepareCreate("data").setMapping("key", "type=keyword", "country", "type=text"));
        client().prepareBulk()
            .add(prepareIndex("data").setSource(Map.of("key", "us", "country", "United States")))
            .add(prepareIndex("data").setSource(Map.of("key", "uk", "country", "United Kingdom")))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
        assertAcked(client().admin().indices().prepareCreate("lookup").setMapping("key", "type=keyword", "info", "type=keyword"));
        client().prepareBulk()
            .add(prepareIndex("lookup").setSource(Map.of("key", "us", "info", "America")))
            .add(prepareIndex("lookup").setSource(Map.of("key", "uk", "info", "Britain")))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    public void testSearchOnLeftField() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | WHERE MATCH(country, "States")
            | KEEP key, country, info
            """, List.of(List.of("us", "United States", "America")));
    }

    /**
     * The search stays above the join: it also reads a subquery column, so it can't be pushed below the join.
     */
    public void testSearchOnLeftFieldOrSubqueryColumn() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | WHERE MATCH(country, "States") OR info == "Britain"
            | KEEP key
            | SORT key
            """, List.of(List.of("uk"), List.of("us")));
    }

    public void testSearchOnLeftFieldOrSubqueryColumnWithUnusedColumn() {
        createDataWithExtra();
        assertRowsForEachJoin("""
            FROM data_with_extra
            | %s JOIN (FROM lookup) ON key
            | WHERE MATCH(country, "States") OR info == "Britain"
            | KEEP key
            | SORT key
            """, List.of(List.of("uk"), List.of("us")));
    }

    public void testSearchOnLeftFieldOrSubqueryColumnAfterKeepAndSort() {
        createDataWithExtra();
        assertRowsForEachJoin("""
            FROM data_with_extra
            | %s JOIN (FROM lookup) ON key
            | KEEP key, country, info
            | SORT key DESC
            | WHERE NOT MATCH(country, "States") OR info == "America"
            | KEEP key
            | SORT key
            """, List.of(List.of("uk"), List.of("us")));
    }

    public void testSearchOnLeftFieldInAggregateFilterWithUnusedColumn() {
        createDataWithExtra();
        assertRowsForEachJoin("""
            FROM data_with_extra
            | %s JOIN (FROM lookup) ON key
            | STATS matched = COUNT(*) WHERE MATCH(country, "States"), all = COUNT(*)
            """, List.of(List.of(1L, 2L)));
    }

    public void testScoreOfSearchOnLeftFieldWithUnusedColumn() {
        createDataWithExtra();
        assertRowsForEachJoin("""
            FROM data_with_extra
            | %s JOIN (FROM lookup) ON key
            | EVAL matched = SCORE(MATCH(country, "States")) > 0
            | KEEP key, matched
            | SORT key
            """, List.of(List.of("uk", false), List.of("us", true)));
    }

    public void testSearchOnLeftFieldWhenSubqueryOutputsDocColumn() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup | EVAL _doc = info) ON key
            | WHERE MATCH(country, "States") OR _doc == "Britain"
            | KEEP key, country, _doc
            | SORT key
            """, List.of(List.of("uk", "United Kingdom", "Britain"), List.of("us", "United States", "America")));
    }

    public void testFieldExtractionWhenSubqueryOutputsDocColumn() {
        createDataWithExtra();
        assertRowsForEachJoin("""
            FROM data_with_extra
            | %s JOIN (FROM lookup | EVAL _doc = info) ON key
            | KEEP key, extra, _doc
            | SORT key
            """, List.of(List.of("uk", "b", "Britain"), List.of("us", "a", "America")));
    }

    private void createDataWithExtra() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("data_with_extra")
                .setMapping("key", "type=keyword", "country", "type=text", "extra", "type=keyword")
        );
        client().prepareBulk()
            .add(prepareIndex("data_with_extra").setSource(Map.of("key", "us", "country", "United States", "extra", "a")))
            .add(prepareIndex("data_with_extra").setSource(Map.of("key", "uk", "country", "United Kingdom", "extra", "b")))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    /**
     * A filter of one aggregate function only stays in the aggregation, above the join.
     */
    public void testSearchOnLeftFieldInAggregateFilter() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | STATS matched = COUNT(*) WHERE MATCH(country, "States"), all = COUNT(*)
            """, List.of(List.of(1L, 2L)));
    }

    public void testScoreOfSearchOnLeftField() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | EVAL matched = SCORE(MATCH(country, "States")) > 0
            | KEEP key, matched
            | SORT key
            """, List.of(List.of("uk", false), List.of("us", true)));
    }

    public void testSearchOnSubqueryColumnIsRejected() {
        assertRejectedForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | WHERE MATCH(info, "Britain")
            """, "[MATCH] function cannot operate on [info], supplied by a JOIN on a subquery [%s JOIN (FROM lookup) ON key]");
    }

    /**
     * The optimizer replaces the copy with the column it copies, and then rejects the search.
     */
    public void testSearchOnEvalCopyOfSubqueryColumnIsRejected() {
        assertRejectedForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | EVAL i = info
            | WHERE MATCH(i, "Britain")
            """, "[MATCH] function cannot operate on [info], supplied by a JOIN on a subquery [%s JOIN (FROM lookup) ON key]");
    }

    /**
     * The {@code LIMIT}s keep the search above the {@code FORK}, which merges the subquery's column of each branch.
     */
    public void testSearchOnSubqueryColumnAfterForkIsRejected() {
        assertRejectedForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | FORK (WHERE key == "us" | LIMIT 5) (WHERE key == "uk" | LIMIT 5)
            | WHERE MATCH(info, "Britain")
            """, "[MATCH] function cannot operate on [info], supplied by a JOIN on a subquery [%s JOIN (FROM lookup) ON key]");
    }

    /**
     * The optimizer would push the search into the branches of the {@code FORK}. It is rejected before that, naming the column the
     * query searches.
     */
    public void testSearchOnSubqueryColumnPushedIntoForkIsRejected() {
        assertRejectedForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | FORK (WHERE key == "us") (WHERE key == "uk")
            | WHERE MATCH(info, "Britain")
            """, "[MATCH] function cannot operate on [info], supplied by a JOIN on a subquery [%s JOIN (FROM lookup) ON key]");
    }

    /**
     * Each branch of the {@code FORK} outputs the copy, not the subquery column, so the search is of the values of each row, as for a
     * copy of a field of a {@code LOOKUP JOIN}.
     */
    public void testSearchOnEvalCopyOfSubqueryColumnAfterFork() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | EVAL i = info
            | FORK (WHERE key == "us" | LIMIT 5) (WHERE key == "uk" | LIMIT 5)
            | WHERE MATCH(i, "Britain")
            | KEEP key, i
            """, List.of(List.of("uk", "Britain")));
    }

    public void testSearchOnConvertedSubqueryColumn() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | WHERE MATCH(TO_TEXT(info), "Britain")
            | KEEP key, country, info
            """, List.of(List.of("uk", "United Kingdom", "Britain")));
    }

    public void testSearchOnFilledSubqueryColumn() {
        assertRowsForEachJoin("""
            FROM data
            | %s JOIN (FROM lookup) ON key
            | FILLNULL "none" ON info
            | WHERE MATCH(info, "Britain")
            | KEEP key, country, info
            """, List.of(List.of("uk", "United Kingdom", "Britain")));
    }

    /**
     * Runs {@code query} once for each join type, which replaces its {@code %s}.
     */
    private void assertRowsForEachJoin(String query, List<List<Object>> expected) {
        for (String join : JOINS) {
            String joinQuery = Strings.format(query, join);
            try (EsqlQueryResponse response = run(joinQuery, TIMEOUT)) {
                assertThat(joinQuery, getValuesList(response), equalTo(expected));
            }
        }
    }

    /**
     * Runs {@code query} once for each join type, which replaces the {@code %s} of both {@code query} and {@code error}.
     */
    private void assertRejectedForEachJoin(String query, String error) {
        for (String join : JOINS) {
            expectThrows(VerificationException.class, containsString(Strings.format(error, join)), () -> run(Strings.format(query, join)));
        }
    }
}
