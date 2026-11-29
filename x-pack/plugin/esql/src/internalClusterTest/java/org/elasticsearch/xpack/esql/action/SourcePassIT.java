/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.startsWith;

/**
 * Every {@code WHERE} must return the same rows whether the filter runs as a separate step after the source or, with the
 * {@code source_pass} pragma, the source evaluates it on each batch of docs. The index has several shards and segments, and fields that are
 * missing, multivalued or zero in some docs, so null, multivalue and warning handling is compared too.
 */
public class SourcePassIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "source_pass";
    private static final int DOCS = 600;

    @BeforeClass
    public static void requireASnapshotBuild() {
        assumeTrue("the source_pass pragma is only allowed in snapshot builds", Build.current().isSnapshot());
    }

    @Before
    public void populate() {
        client().admin()
            .indices()
            .prepareCreate(INDEX)
            .setSettings(Settings.builder().put("index.number_of_shards", between(1, 3)))
            .setMapping("id", "type=integer", "a", "type=integer", "b", "type=integer", "k", "type=keyword", "mv", "type=integer")
            .get();
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS; i++) {
            Map<String, Object> doc = new HashMap<>();
            doc.put("id", i);
            if (randomInt(9) != 0) {
                doc.put("a", randomIntBetween(0, 50));
            }
            if (randomInt(9) != 0) {
                doc.put("b", randomIntBetween(0, 50));
            }
            if (randomInt(4) != 0) {
                doc.put("k", randomFrom("x", "y", "zz", "wwww"));
            }
            if (randomInt(5) == 0) {
                doc.put("mv", List.of(randomIntBetween(0, 50), randomIntBetween(0, 50)));
            } else if (randomInt(5) != 0) {
                doc.put("mv", randomIntBetween(0, 50));
            }
            bulk.add(client().prepareIndex(INDEX).setSource(doc));
            if (i % 200 == 199) {
                assertFalse(bulk.get().hasFailures());
                client().admin().indices().prepareFlush(INDEX).get();
                bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            }
        }
        assertThat(bulk.numberOfActions(), equalTo(0));
    }

    public void testAFilterBetweenTwoFields() {
        sameRows("WHERE a > b");
    }

    public void testAFilterBetweenTwoFieldsBesideALuceneQuery() {
        sameRows("WHERE a > b AND k == \"x\"");
    }

    public void testAnArithmeticFilter() {
        sameRows("WHERE a + b > 40");
    }

    public void testAMultivaluedFieldNeverPasses() {
        sameRows("WHERE mv > a");
    }

    public void testANegatedFilter() {
        sameRows("WHERE NOT (a > b)");
    }

    public void testADisjunction() {
        sameRows("WHERE a > b OR k == \"x\"");
    }

    public void testAFunctionOverAKeyword() {
        sameRows("WHERE LENGTH(k) > 1 AND a < b");
    }

    public void testADivisionByZeroIsNull() {
        sameRows("WHERE a / b > 1");
    }

    public void testAnIsNullCheckBesideAComparison() {
        sameRows("WHERE a > b AND mv IS NOT NULL");
    }

    public void testStatsOverAFilter() {
        sameRows("WHERE a > b | STATS c = COUNT(*), s = SUM(a), m = MAX(b)");
    }

    public void testGroupedStatsOverAFilter() {
        sameRows("WHERE a > b | STATS c = COUNT(*) BY k | SORT k");
    }

    public void testTheColumnsTheFilterLoadedAreEmittedByTheSource() {
        sameRows("WHERE a > b | KEEP id, a, b");
    }

    public void testNothingReadsAFieldAgainWhenTheFilterLoadedEveryOutputField() {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + INDEX + " | WHERE a > b | KEEP a, b");
        request.profile(true);
        request.pragmas(pragmas(true));
        List<String> operators = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    operators.add(operator.operator());
                }
            }
        }
        assertTrue(operators.stream().anyMatch(operator -> operator.startsWith("LuceneSourceOperator")));
        assertTrue(operators.stream().noneMatch(operator -> operator.startsWith("ValuesSourceReaderOperator")));
    }

    public void testACountOverTheFilterMatchesTheSeparateFilter() {
        sameRows("WHERE a > b | STATS c = COUNT(*)");
    }

    public void testACountOverTheFilterBesideALuceneQueryMatchesTheSeparateFilter() {
        sameRows("WHERE a > b AND k == \"x\" | STATS c = COUNT(*)");
    }

    public void testACountOverTheFilterRunsOnTheCountSource() {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + INDEX + " | WHERE a > b | STATS c = COUNT(*)");
        request.profile(true);
        request.pragmas(pragmas(true));
        List<String> operators = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    operators.add(operator.operator());
                }
            }
        }
        assertTrue(operators.stream().anyMatch(operator -> operator.startsWith("LuceneCountOperator")));
        assertTrue(operators.stream().noneMatch(operator -> operator.startsWith("LuceneSourceOperator")));
    }

    public void testSeveralConjunctsOnDifferentFieldsMatchTheSeparateFilter() {
        sameRows("WHERE a > 10 AND a * b > 400 AND LENGTH(k) > 1");
    }

    public void testAConjunctThatRejectsEverythingStopsTheRest() {
        sameRows("WHERE a > 1000 AND a / b > 1");
    }

    public void testAConjunctWithNullsAndAnotherWithMultivaluesMatchTheSeparateFilter() {
        sameRows("WHERE mv > 5 AND a > b AND a IS NOT NULL");
    }

    public void testSeveralConjunctsBesideALuceneQueryMatchTheSeparateFilter() {
        sameRows("WHERE k == \"x\" AND a > 10 AND a * b > 400");
    }

    public void testAGroupedCountOverSeveralConjunctsMatchesTheSeparateFilter() {
        sameRows("WHERE a > 10 AND a * b > 400 | STATS c = COUNT(*), s = SUM(b) BY k | SORT k");
    }

    public void testAnEvalOverTwoFieldsBeforeAStats() {
        samePipeline("WHERE a > b | EVAL x = a + b | STATS c = COUNT(*), s = SUM(x)");
    }

    public void testAnEvalAndAFieldTheStatsReadsToo() {
        samePipeline("WHERE a > b | EVAL x = a + b | STATS s = SUM(x), m = MAX(a), t = SUM(b)");
    }

    public void testAFieldOnlyTheEvalReadsAndTheStatsReadsToo() {
        samePipeline("WHERE a > b | EVAL x = id + 1 | STATS s = SUM(x), m = MAX(id)");
    }

    public void testAnEvalBesideALuceneQuery() {
        samePipeline("WHERE k == \"x\" AND a > b | EVAL x = a + b | STATS s = SUM(x)");
    }

    public void testAnEvalOverNullsAndMultivalues() {
        samePipeline("WHERE a > b | EVAL x = mv + 1, y = a - b | STATS sx = SUM(x), cx = COUNT(x), sy = SUM(y)");
    }

    public void testADivisionByZeroInAnEvalIsNull() {
        samePipeline("WHERE a > b | EVAL x = a / (a - a) | STATS c = COUNT(x), n = COUNT(*)");
    }

    public void testSeveralAliasesOfOneEval() {
        samePipeline("WHERE a > b | EVAL x = a + 1, y = b * 2 | STATS sx = SUM(x), sy = SUM(y)");
    }

    public void testAnEvalThatShadowsAField() {
        samePipeline("WHERE a > b | EVAL a = a + 100 | STATS s = SUM(a), c = COUNT(*)");
    }

    public void testAnEvalBeforeAGroupedStats() {
        samePipeline("WHERE a > b | EVAL x = a + b | STATS s = SUM(x), c = COUNT(*) BY k | SORT k");
    }

    public void testAnEvalBeforeATopN() {
        samePipeline("WHERE a > b | EVAL x = a * b | SORT x DESC, id | LIMIT 20 | KEEP id, x");
    }

    public void testAnEvalThatComputesAKeyword() {
        samePipeline("WHERE a > b | EVAL u = TO_UPPER(k) | STATS c = COUNT(*) BY u | SORT u");
    }

    public void testAnEvalThatFieldExtractionRunsAsABlockLoaderFunction() {
        samePipeline("WHERE a > b | EVAL n = LENGTH(k) | STATS s = SUM(n)");
    }

    public void testAnEvalOverRowsThatNeverPass() {
        samePipeline("WHERE a > b AND a < b | EVAL x = a + b | STATS c = COUNT(x), s = SUM(x)");
    }

    public void testAnEvalOverEveryRow() {
        samePipeline("WHERE a >= 0 AND b >= 0 AND a + b >= 0 | EVAL x = a + b | STATS c = COUNT(*), s = SUM(x)");
    }

    public void testAFilterOverAnEvalAboveTheSource() {
        samePipeline("WHERE a > b | EVAL x = a + b | WHERE x > 40 | STATS c = COUNT(*), s = SUM(x)");
    }

    public void testASecondEvalOverTheFirst() {
        samePipeline("WHERE a > b | EVAL x = a + b | EVAL y = x * 2 | STATS s = SUM(y)");
    }

    public void testTheSourceComputesTheEval() {
        String query = "FROM " + INDEX + " | WHERE a > b | EVAL x = a + b | SORT x DESC, id | LIMIT 20 | KEEP id, x";
        assertTrue(operators(query, false).stream().anyMatch(operator -> operator.startsWith("EvalOperator")));
        List<String> withTheTree = operators(query, true);
        assertTrue(withTheTree.stream().anyMatch(operator -> operator.startsWith("LuceneSourceOperator")));
        assertTrue(withTheTree.stream().noneMatch(operator -> operator.startsWith("EvalOperator")));
    }

    public void testAnUngroupedStatsOfSeveralAggregates() {
        samePipeline("WHERE a > b | STATS s = SUM(a), c = COUNT(*), m = MAX(b), n = MIN(b), v = AVG(a), cb = COUNT(b)");
    }

    public void testAnUngroupedStatsOverNullsAndMultivalues() {
        samePipeline("WHERE a > b | STATS s = SUM(mv), c = COUNT(mv), m = MIN(mv), x = MAX(mv)");
    }

    public void testAnUngroupedStatsOverAKeyword() {
        samePipeline("WHERE a > b | STATS m = MAX(k), c = COUNT(k)");
    }

    public void testAnUngroupedStatsWithFilteredAggregates() {
        samePipeline("WHERE a > b | STATS s = SUM(a) WHERE b > 10, c = COUNT(*) WHERE k == \"x\"");
    }

    public void testAnUngroupedStatsOverAnEvalAndAField() {
        samePipeline("WHERE a > b | EVAL x = a + b | STATS s = SUM(x), m = MAX(a), c = COUNT(*)");
    }

    public void testAnUngroupedStatsOverRowsThatNeverPass() {
        samePipeline("WHERE a > b AND a < b | STATS s = SUM(a), c = COUNT(a), m = MAX(b)");
    }

    public void testAnUngroupedStatsBesideALuceneQuery() {
        samePipeline("WHERE k == \"x\" AND a > b | STATS s = SUM(a), m = MAX(id)");
    }

    public void testAnUngroupedStatsIsAggregatedByTheSource() {
        String query = "FROM " + INDEX + " | WHERE a > b | STATS s = SUM(a), m = MAX(b)";
        List<List<String>> drivers = operatorsByDriver(query, true);
        assertTrue(drivers.stream().anyMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAggregatingOperator"))));
        for (List<String> operators : drivers) {
            if (operators.stream().anyMatch(o -> o.startsWith("LuceneAggregatingOperator"))) {
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("LuceneSourceOperator")));
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("AggregationOperator")));
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("ValuesSourceReaderOperator")));
            }
        }
        assertTrue(
            operatorsByDriver(query, false).stream().noneMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAgg")))
        );
    }

    public void testAGroupedStatsIsAggregatedByTheSource() {
        String query = "FROM " + INDEX + " | WHERE a > b | STATS s = SUM(a) BY k";
        List<List<String>> drivers = operatorsByDriver(query, true);
        assertTrue(drivers.stream().anyMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAggregatingOperator"))));
        for (List<String> operators : drivers) {
            if (operators.stream().anyMatch(o -> o.startsWith("LuceneAggregatingOperator"))) {
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("LuceneSourceOperator")));
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("HashAggregationOperator")));
                assertTrue(operators.stream().noneMatch(o -> o.startsWith("ValuesSourceReaderOperator")));
            }
        }
    }

    public void testAGroupedStatsByAKeyword() {
        samePipeline("WHERE a > b | STATS s = SUM(a), c = COUNT(*), m = MAX(b) BY k | SORT k");
    }

    public void testAGroupedStatsByALongWithNulls() {
        samePipeline("WHERE a > b | STATS c = COUNT(*), s = SUM(id) BY a | SORT a");
    }

    public void testAGroupedStatsByTwoKeys() {
        samePipeline("WHERE a > b | STATS c = COUNT(*), m = MAX(id) BY k, a | SORT k, a");
    }

    public void testAGroupedStatsByAMultivaluedField() {
        samePipeline("WHERE a > b | STATS c = COUNT(*), s = SUM(a) BY mv | SORT mv");
    }

    public void testAGroupedStatsByAComputedColumn() {
        samePipeline("WHERE a > b | EVAL g = a / 10 | STATS c = COUNT(*), s = SUM(b) BY g | SORT g");
    }

    public void testAGroupedStatsOfAKeywordAggregate() {
        samePipeline("WHERE a > b | STATS m = MAX(k), c = COUNT(k) BY a | SORT a");
    }

    public void testAGroupedStatsWithFilteredAggregates() {
        samePipeline("WHERE a > b | STATS s = SUM(a) WHERE b > 10, c = COUNT(*) WHERE k == \"x\" BY k | SORT k");
    }

    public void testAGroupedStatsOverRowsThatNeverPass() {
        samePipeline("WHERE a > b AND a < b | STATS c = COUNT(*), s = SUM(a) BY k | SORT k");
    }

    public void testAGroupedStatsBesideALuceneQuery() {
        samePipeline("WHERE k == \"x\" AND a > b | STATS c = COUNT(*), m = MAX(id) BY a | SORT a");
    }

    public void testAGroupedStatsFollowedByATopOfTheGroups() {
        samePipeline("WHERE a > b | STATS s = SUM(id) BY a | SORT s DESC | LIMIT 5");
    }

    public void testNestedDocsAreNotReturnedByAFilterTheSourceEvaluates() {
        String nested = "nested_docs";
        client().admin()
            .indices()
            .prepareCreate(nested)
            .setSettings(Settings.builder().put("index.number_of_shards", between(1, 2)))
            .setMapping("a", "type=integer", "b", "type=integer", "cat", "type=keyword", "items", "type=nested")
            .get();
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 200; i++) {
            Map<String, Object> doc = new HashMap<>();
            doc.put("a", randomIntBetween(0, 10));
            doc.put("b", randomIntBetween(0, 10));
            if (randomBoolean()) {
                doc.put("cat", randomFrom("x", "y"));
            }
            doc.put("items", List.of(Map.of("x", randomInt(5)), Map.of("x", randomInt(5))));
            bulk.add(client().prepareIndex(nested).setSource(doc));
        }
        assertFalse(bulk.get().hasFailures());

        sameRowsIn(nested, "WHERE a * b > 5 OR cat IS NULL | STATS c = COUNT(*)");
        sameRowsIn(nested, "WHERE a * b > 5 OR cat IS NULL | KEEP a, b, cat | SORT a, b, cat | LIMIT 500");
    }

    public void testADocAFilteredAliasHidesIsNotReturnedByAFilterTheSourceEvaluates() {
        assertAcked(
            client().admin()
                .indices()
                .prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAlias(INDEX, "only_x", QueryBuilders.termQuery("k", "x"))
        );

        sameRowsIn("only_x", "WHERE a * b > 5 OR k IS NULL | STATS c = COUNT(*)");
        sameRowsIn("only_x", "WHERE a * b > 5 OR k IS NULL | KEEP id | SORT id | LIMIT 500");
    }

    public void testTheRequestFilterStillNarrowsAFilterTheSourceEvaluates() {
        String query = "FROM " + INDEX + " | WHERE a * b > 5 | STATS c = COUNT(*)";
        List<List<Object>> expected = rowsWithFilter(query, false);
        assertThat(rowsWithFilter(query, true), equalTo(expected));
        assertThat((long) expected.get(0).get(0) < (long) rows(query, false).get(0).get(0), equalTo(true));
    }

    public void testALimitStopsTheSourceEarly() {
        String query = "FROM " + INDEX + " | WHERE a > b | LIMIT 7 | STATS c = COUNT(*)";
        long matching = (long) rows("FROM " + INDEX + " | WHERE a > b | STATS c = COUNT(*)", false).get(0).get(0);
        List<List<Object>> expected = List.of(List.of(Math.min(7L, matching)));
        assertThat(rows(query, false), equalTo(expected));
        assertThat(rows(query, true), equalTo(expected));
    }

    public void testNoRowsPass() {
        sameRows("WHERE a > b AND a < b");
    }

    public void testEveryRowPasses() {
        sameRows("WHERE a >= 0 AND b >= 0 AND a + b >= 0");
    }

    public void testTheSourceEvaluatesTheFilter() {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM " + INDEX + " | WHERE a > b | KEEP id");
        request.profile(true);
        request.pragmas(pragmas(true));
        Set<String> queries = new TreeSet<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof LuceneSourceOperator.Status status) {
                        queries.addAll(status.processedQueries());
                    }
                }
            }
        }
        assertThat(queries.size(), greaterThan(0));
        assertThat(queries, hasItem(startsWith("SourcePassQuery[")));
    }

    public void testOrdersFilteredByAKeywordAndAProductAreCounted() {
        String orders = "orders";
        client().admin()
            .indices()
            .prepareCreate(orders)
            .setSettings(Settings.builder().put("index.number_of_shards", between(1, 3)))
            .setMapping("status", "type=keyword", "qty", "type=integer", "price", "type=double")
            .get();
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        long expected = 0;
        for (int i = 0; i < DOCS; i++) {
            String status = randomFrom("active", "closed", "pending");
            int qty = randomIntBetween(1, 20);
            double price = randomIntBetween(1, 30);
            bulk.add(client().prepareIndex(orders).setSource("status", status, "qty", qty, "price", price));
            if (status.equals("active") && qty * price > 100) {
                expected++;
            }
        }
        assertFalse(bulk.get().hasFailures());
        String query = "FROM orders | WHERE status == \"active\" AND qty * price > 100 | STATS c = COUNT(*)";

        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas(true));
        Set<String> queries = new TreeSet<>();
        try (EsqlQueryResponse response = run(request)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(expected))));
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof LuceneSourceOperator.Status status) {
                        queries.addAll(status.processedQueries());
                    }
                }
            }
        }
        assertThat(queries, hasItem(startsWith("SourcePassQuery[")));
        assertThat(rows(query, false), equalTo(List.of(List.of(expected))));
    }

    private void sameRows(String where) {
        String suffix = where.contains("STATS") ? "" : " | KEEP id | SORT id | LIMIT 1000";
        String query = "FROM " + INDEX + " | " + where + suffix;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
    }

    private void sameRowsIn(String source, String pipeline) {
        String query = "FROM " + source + " | " + pipeline;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
    }

    private List<List<Object>> rowsWithFilter(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.filter(QueryBuilders.rangeQuery("id").lt(DOCS / 2));
        request.pragmas(pragmas(tree));
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            getValuesList(response).forEach(rows::add);
            return rows;
        }
    }

    private void samePipeline(String pipeline) {
        String query = "FROM " + INDEX + " | " + pipeline;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
    }

    private List<List<String>> operatorsByDriver(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas(tree));
        List<List<String>> drivers = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                drivers.add(driver.operators().stream().map(OperatorStatus::operator).toList());
            }
        }
        return drivers;
    }

    private List<String> operators(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas(tree));
        List<String> operators = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    operators.add(operator.operator());
                }
            }
        }
        return operators;
    }

    private List<List<Object>> rows(String query, boolean tree) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.pragmas(pragmas(tree));
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            getValuesList(response).forEach(rows::add);
            return rows;
        }
    }

    private static QueryPragmas pragmas(boolean tree) {
        Settings.Builder settings = Settings.builder().put("source_pass", tree);
        if (randomBoolean()) {
            settings.put("data_partitioning", randomFrom("shard", "segment", "doc"));
        }
        if (randomBoolean()) {
            settings.put("page_size", between(1, 64));
        }
        if (randomBoolean()) {
            settings.put("task_concurrency", between(1, 4));
        }
        return new QueryPragmas(settings.build());
    }
}
