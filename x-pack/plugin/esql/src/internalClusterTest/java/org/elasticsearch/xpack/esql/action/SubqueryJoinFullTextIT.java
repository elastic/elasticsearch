/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.WriteRequest;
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
 * subquery column can't be searched, as a field of a {@code LOOKUP JOIN} can't, unless a conversion asks for a search of its values.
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

    public void testSearchOnLeftFieldIsPushedBelowTheJoin() {
        for (String join : JOINS) {
            assertRows(
                join,
                "| WHERE match(country, \"States\") | KEEP key, country, info",
                List.of(List.of("us", "United States", "America"))
            );
        }
    }

    /**
     * The search stays above the join: it also reads a subquery column, so it can't be pushed below the join.
     */
    public void testSearchOnLeftFieldOrSubqueryColumn() {
        for (String join : JOINS) {
            assertRows(
                join,
                "| WHERE match(country, \"States\") OR info == \"Britain\" | KEEP key | SORT key",
                List.of(List.of("uk"), List.of("us"))
            );
        }
    }

    /**
     * A filter of one aggregate function only stays in the aggregation, above the join.
     */
    public void testSearchOnLeftFieldInAggregateFilter() {
        for (String join : JOINS) {
            assertRows(join, "| STATS matched = COUNT(*) WHERE match(country, \"States\"), all = COUNT(*)", List.of(List.of(1L, 2L)));
        }
    }

    public void testScoreOfSearchOnLeftField() {
        for (String join : JOINS) {
            assertRows(
                join,
                "| EVAL matched = SCORE(match(country, \"States\")) > 0 | KEEP key, matched | SORT key",
                List.of(List.of("uk", false), List.of("us", true))
            );
        }
    }

    public void testSearchOnSubqueryColumnIsRejected() {
        for (String join : JOINS) {
            for (String commands : List.of("| WHERE match(info, \"Britain\")", "| EVAL i = info | WHERE match(i, \"Britain\")")) {
                VerificationException e = expectThrows(VerificationException.class, () -> run(query(join, commands)));
                assertThat(e.getMessage(), containsString("supplied by a JOIN on a subquery [" + join + " JOIN"));
            }
        }
    }

    public void testSearchOnComputedSubqueryColumn() {
        for (String join : JOINS) {
            for (String commands : List.of(
                "| WHERE match(TO_TEXT(info), \"Britain\")",
                "| FILLNULL \"none\" ON info | WHERE match(info, \"Britain\")"
            )) {
                assertRows(join, commands + " | KEEP key, country, info", List.of(List.of("uk", "United Kingdom", "Britain")));
            }
        }
    }

    private void assertRows(String join, String commands, List<List<Object>> expected) {
        try (EsqlQueryResponse response = run(query(join, commands), TIMEOUT)) {
            assertThat(join + " " + commands, getValuesList(response), equalTo(expected));
        }
    }

    private static String query(String join, String commands) {
        return "FROM data | " + join + " JOIN (FROM lookup) ON key " + commands;
    }
}
