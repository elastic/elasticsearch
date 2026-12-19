/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.lucene.pass.PassProfile;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.compute.operator.ParallelHashAggregationOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.kql.KqlPlugin;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Every {@code WHERE} must return the same rows whether the filter runs as a separate step after the source or, with the
 * {@code source_pass} pragma, the source evaluates it on each batch of docs. The index has several shards and segments, and fields that are
 * missing, multivalued or zero in some docs, so null, multivalue and warning handling is compared too.
 */
public class SourcePassIT extends AbstractEsqlIntegTestCase {
    private static final String INDEX = "source_pass";
    private static final String DELETED_DOCS = "source_pass_deleted_docs";
    private static final int DOCS = 600;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), KqlPlugin.class);
    }

    @BeforeClass
    public static void requireSnapshotBuild() {
        assumeTrue("the source_pass pragma is snapshot-only", Build.current().isSnapshot());
    }

    @Before
    public void populate() {
        client().admin()
            .indices()
            .prepareCreate(INDEX)
            .setSettings(Settings.builder().put("index.number_of_shards", between(1, 3)))
            .setMapping(
                "id",
                "type=integer",
                "a",
                "type=integer",
                "b",
                "type=integer",
                "k",
                "type=keyword",
                "mv",
                "type=integer",
                "t",
                "type=text",
                "g",
                "type=geo_point"
            )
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
            if (randomInt(4) != 0) {
                doc.put("t", randomFrom("the quick brown fox", "a lazy dog", "quick dog", "brown lazy fox jumps"));
            }
            if (randomInt(4) != 0) {
                doc.put("g", "POINT(" + randomIntBetween(-50, 50) + " " + randomIntBetween(-50, 50) + ")");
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

    public void testANegatedDisjunctionOverAResidualAndAKeywordMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (a > b OR k == \"x\")");
    }

    public void testANegatedConjunctionOverAResidualAndAKeywordMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (a > b AND k == \"x\")");
    }

    public void testANegatedKeywordEqualityNeverReturnsADocWithoutTheField() {
        sameRows("WHERE NOT (k == \"x\")");
        sameRows("WHERE NOT (k == \"x\") AND a > b");
    }

    public void testANegatedKeywordInListMatchesTheSeparateFilter() {
        sameRows("WHERE NOT k IN (\"x\", \"y\")");
        sameRows("WHERE NOT k IN (\"x\", \"y\") AND a > b");
    }

    public void testANegatedConjunctionOfTwoComparisonsMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (a > 10 AND b > a)");
    }

    public void testADoubleNegationMatchesTheSeparateFilter() {
        sameRows("WHERE NOT NOT (a > b)");
        sameRows("WHERE NOT NOT (k == \"x\") AND a > b");
    }

    public void testANegatedFunctionLuceneCanRunMatchesTheSeparateFilter() {
        sameRows("WHERE NOT STARTS_WITH(k, \"x\")");
        sameRows("WHERE NOT k LIKE \"x*\" AND a > b");
    }

    public void testANegatedFunctionLuceneCannotRunMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (LENGTH(k) > 1)");
        sameRows("WHERE NOT (LENGTH(k) > 1 OR a > b)");
    }

    public void testANegatedMultivaluedComparisonMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (mv > a)");
        sameRows("WHERE NOT (mv > 10) AND a > b");
        sameRows("WHERE NOT (mv > 10 OR k == \"x\")");
    }

    public void testANegatedIsNullMatchesTheSeparateFilter() {
        sameRows("WHERE NOT (a IS NULL) AND a > b");
        sameRows("WHERE NOT (k IS NOT NULL OR a > b)");
    }

    public void testANegatedFilterNeverRaisesAWarningTheSeparateFilterDoesNot() throws Exception {
        for (String where : List.of(
            "NOT (a / b > 1 OR ABS(a) > 100)",
            "NOT (a / b > 1 AND k == \"x\")",
            "NOT (mv > a) AND 10 / a > 1",
            "NOT (10 / a > 1 OR k == \"x\")"
        )) {
            String query = "FROM " + INDEX + " | WHERE " + where + " | STATS c = COUNT(*)";
            assertThat(where, rows(query, true), equalTo(rows(query, false)));
            assertThat(where, warnings(query, true), everyItem(is(in(warnings(query, false)))));
        }
    }

    public void testANegatedKeywordEqualityLeavesOutTheDocsWithoutTheFieldWhereLuceneAloneWouldKeepThem() {
        List<Object> missing = firstColumn(rows("FROM " + INDEX + " | WHERE k IS NULL | KEEP id | SORT id | LIMIT 1000", true));
        assertThat(missing, is(not(empty())));
        for (String where : List.of("NOT (k == \"x\")", "NOT (k == \"x\") AND a > b", "NOT (k == \"x\" OR a > b)")) {
            for (boolean pass : new boolean[] { true, false }) {
                List<Object> ids = firstColumn(rows("FROM " + INDEX + " | WHERE " + where + " | KEEP id | SORT id | LIMIT 1000", pass));
                assertThat(where, ids, is(not(empty())));
                for (Object id : missing) {
                    assertThat(where, ids, not(hasItem(id)));
                }
            }
        }
    }

    private static List<Object> firstColumn(List<List<Object>> rows) {
        return rows.stream().map(row -> row.get(0)).toList();
    }

    public void testAFilterOnAComputedColumnMatchesTheSeparateFilter() {
        sameRows("EVAL c = a + 1 | WHERE c > b | KEEP id, c | SORT id | LIMIT 1000");
        sameRows("EVAL c = a * 2, d = c - b | WHERE d > 3 | KEEP id, d | SORT id | LIMIT 1000");
        sameRows("EVAL c = a + 1 | WHERE k == \"x\" AND c > b | KEEP id, c | SORT id | LIMIT 1000");
        sameRows("EVAL c = LENGTH(k) | WHERE c > 1 AND a < b | STATS n = COUNT(*)");
    }

    public void testAFilterOnAComputedColumnNeverRaisesAWarningTheSeparateFilterDoesNot() throws Exception {
        for (String pipeline : List.of("EVAL c = 10 / a | WHERE c > b", "EVAL c = mv + 1 | WHERE c > a AND 10 / b > 1")) {
            String query = "FROM " + INDEX + " | " + pipeline + " | KEEP id, c | SORT id | LIMIT 1000";
            assertThat(pipeline, rows(query, true), equalTo(rows(query, false)));
            List<String> separate = warnings(query, false);
            assertThat(pipeline, separate, is(not(empty())));
            assertThat(pipeline, warnings(query, true), everyItem(is(in(separate))));
        }
    }

    public void testAFilterOnATextFieldMatchesTheSeparateFilter() {
        sameRows("WHERE LENGTH(t) > a");
        sameRows("WHERE t == \"quick dog\" OR a > b");
    }

    public void testAFilterOnAGeoPointMatchesTheSeparateFilter() {
        sameRows("WHERE ST_X(g) > a");
        sameRows("WHERE ST_Y(g) < b AND k == \"x\"");
    }

    public void testAFilterOnMetadataFieldsMatchesTheSeparateFilter() {
        sameRowsIn(INDEX + " METADATA _id, _index, _version", "WHERE LENGTH(_id) > a OR _version > b | KEEP id | SORT id | LIMIT 1000");
        sameRowsIn(INDEX + " METADATA _index", "WHERE LENGTH(_index) > a | KEEP id | SORT id | LIMIT 1000");
    }

    public void testAFilterOnARelationColumnMatchesTheSeparateFilter() {
        sameRowsIn(INDEX + " METADATA _class, _name", "WHERE _class == \"index\" AND a > b | KEEP id | SORT id | LIMIT 1000");
        sameRowsIn(INDEX + " METADATA _class, _name", "WHERE _name == \"" + INDEX + "\" OR a > b | KEEP id | SORT id | LIMIT 1000");
    }

    public void testAFullTextFunctionBesideAResidualInAnOrMatchesTheSeparateFilter() {
        for (String where : List.of(
            "MATCH(t, \"quick\") OR a > b",
            "t : \"dog\" OR a > b",
            "MATCH_PHRASE(t, \"lazy dog\") OR a > b",
            "QSTR(\"t:quick\") OR a > b",
            "KQL(\"t:quick\") OR a > b",
            "NOT (MATCH(t, \"quick\") OR a > b)",
            "(MATCH(t, \"fox\") OR a > b) AND k == \"x\""
        )) {
            sameRows("WHERE " + where);
            assertThat(
                where,
                sourceQueries("FROM " + INDEX + " | WHERE " + where + " | KEEP id", pragmas(true)),
                hasItem(startsWith("SourcePass["))
            );
        }
    }

    public void testInASnapshotBuildTheSourceEvaluatesTheFilterWithoutThePragma() {
        assertThat(sourceQueries("FROM " + INDEX + " | WHERE a > b | KEEP id", null), hasItem(startsWith("SourcePass[")));
    }

    public void testAFilterLuceneRunsEntirelyKeepsItsSortedAndCountingSources() {
        for (String query : List.of(
            "FROM " + INDEX + " | WHERE k == \"x\" | SORT id | LIMIT 5 | KEEP id",
            "FROM " + INDEX + " | WHERE k == \"x\" | STATS c = COUNT(*)"
        )) {
            assertThat(query, rows(query, true), equalTo(rows(query, false)));
            assertThat(query, operators(query, pragmas(true)), equalTo(operators(query, pragmas(false))));
            assertThat(query, sourceQueries(query, pragmas(true)), not(hasItem(startsWith("SourcePass["))));
        }
    }

    private Set<String> sourceQueries(String query, @Nullable QueryPragmas pragmas) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        if (pragmas != null) {
            request.pragmas(pragmas);
        }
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
        return queries;
    }

    public void testTheProfileShowsWhatEachStageOfThePassDid() {
        String query = "FROM " + INDEX + " | WHERE a > b AND ABS(a) > 10 | KEEP id | LIMIT 1000";
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas(true));
        List<PassProfile.Status> passes = new ArrayList<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    if (operator.status() instanceof LuceneSourceOperator.Status status && status.sourcePass() != null) {
                        passes.add(status.sourcePass());
                    }
                }
            }
        }
        assertThat(passes, not(empty()));
        long kept = 0;
        for (PassProfile.Status pass : passes) {
            List<PassProfile.Stage> stages = pass.stages();
            for (int i = 1; i < stages.size(); i++) {
                assertThat(stages.toString(), stages.get(i).docsIn(), equalTo(stages.get(i - 1).docsOut()));
            }
            if (stages.isEmpty() == false) {
                kept += stages.getLast().docsOut();
            }
        }
        assertThat((long) rows(query, true).size(), equalTo(kept));
    }

    private Set<String> operators(String query, QueryPragmas pragmas) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(pragmas);
        Set<String> operators = new TreeSet<>();
        try (EsqlQueryResponse response = run(request)) {
            for (DriverProfile driver : response.profile().drivers()) {
                for (OperatorStatus operator : driver.operators()) {
                    operators.add(operator.operator().replaceAll("\\[.*", ""));
                }
            }
        }
        return operators;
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

    public void testAGroupedCountOverSeveralConjunctsMatchesTheSeparateFilter() {
        sameRows("WHERE a > 10 AND a * b > 400 | STATS c = COUNT(*), s = SUM(b) BY k | SORT k");
    }

    public void testACountOfOneRunsOnTheCountSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(1)", "LuceneCountOperator");
    }

    public void testACountWithAnAggregateFilterRunsOnTheCountSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(*) WHERE k == \"x\"", "LuceneCountOperator");
    }

    public void testTwoCountsRunOnTheCountSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(*), d = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverAFilterThatDividesByZeroRunsOnTheCountSource() {
        assertCountSource("WHERE a / b > 1 | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverAFilterOnAMultivaluedFieldRunsOnTheCountSource() {
        assertCountSource("WHERE mv > a | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverADisjunctionRunsOnTheCountSource() {
        assertCountSource("WHERE a > b OR k == \"x\" | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverAFullTextFunctionBesideAResidualInAnOrRunsOnTheCountSource() {
        assertCountSource("WHERE MATCH(t, \"quick\") OR a > b | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverANegatedFilterRunsOnTheCountSource() {
        assertCountSource("WHERE NOT (a > b) | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountBesideALuceneQueryRunsOnTheCountSource() {
        assertCountSource("WHERE a > b AND k == \"x\" | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOverAFilterThatRejectsEverythingRunsOnTheCountSource() {
        assertCountSource("WHERE a > b AND a < b | STATS c = COUNT(*)", "LuceneCountOperator");
    }

    public void testACountOfAFieldStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(a)", "LuceneAggregatingOperator");
    }

    public void testACountOfAMultivaluedFieldStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(mv)", "LuceneAggregatingOperator");
    }

    public void testACountBesideAnotherAggregateStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(*), s = SUM(a)", "LuceneAggregatingOperator");
    }

    public void testAGroupedCountStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT(*) BY k | SORT k", "LuceneAggregatingOperator");
    }

    public void testADistinctCountStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | STATS c = COUNT_DISTINCT(k)", "LuceneAggregatingOperator");
    }

    public void testALimitBeforeTheCountStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | LIMIT 10 | STATS c = COUNT(*)", "LuceneSourceOperator");
    }

    public void testAnMvExpandBeforeTheCountStaysOnTheRowSource() {
        assertCountSource("WHERE a > b | MV_EXPAND mv | STATS c = COUNT(*)", "LuceneSourceOperator");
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

    public void testAFilterFreeEvalBeforeAStats() {
        samePipeline("EVAL x = a + b | STATS c = COUNT(*), s = SUM(x), m = MAX(a)");
    }

    public void testAFilterFreeEvalBeforeAGroupedStats() {
        samePipeline("EVAL x = a + b | STATS s = SUM(x), c = COUNT(*) BY k | SORT k");
    }

    public void testAFilterFreeEvalBeforeAStatsIsAggregatedByTheSource() {
        for (String stats : List.of("STATS s = SUM(x)", "STATS s = SUM(x), c = COUNT(*), m = MAX(a) BY k")) {
            String query = "FROM " + INDEX + " | EVAL x = a * 2 + b | " + stats;
            List<List<String>> drivers = operatorsByDriver(query, true);
            assertTrue(drivers.stream().anyMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAggregatingOperator"))));
            assertTrue(drivers.stream().flatMap(List::stream).noneMatch(o -> o.startsWith("EvalOperator")));
            assertTrue(
                operatorsByDriver(query, false).stream().noneMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAgg")))
            );
            assertThat(stats, sorted(rows(query, true)), equalTo(sorted(rows(query, false))));
        }
    }

    public void testAStatsWithNothingForThePassToDoIsNotAggregatedByTheSource() {
        String query = "FROM " + INDEX + " | STATS s = SUM(a) BY k";
        assertTrue(
            operatorsByDriver(query, true).stream().noneMatch(operators -> operators.stream().anyMatch(o -> o.startsWith("LuceneAgg")))
        );
        assertThat(sorted(rows(query, true)), equalTo(sorted(rows(query, false))));
    }

    public void testAFilterFreeEvalOverNullsAndMultivalues() {
        samePipeline("EVAL x = mv + 1, y = a - b | STATS sx = SUM(x), cx = COUNT(x), sy = SUM(y)");
    }

    public void testADivisionByZeroInAFilterFreeEvalIsNull() {
        samePipeline("EVAL x = a / (a - a) | STATS c = COUNT(x), n = COUNT(*)");
    }

    public void testAFilterFreeEvalBesideALuceneQuery() {
        samePipeline("WHERE k == \"x\" | EVAL x = a + b | STATS s = SUM(x), m = MAX(id)");
    }

    public void testAFilterFreeEvalBeforeATopN() {
        samePipeline("EVAL x = a * b | SORT x DESC, id | LIMIT 20 | KEEP id, x");
    }

    public void testACountAboveAFilterFreeEvalIsUnchanged() {
        samePipeline("EVAL x = a + b | STATS c = COUNT(*)");
    }

    public void testAFilterFreeEvalOverDeletedDocs() {
        assertCountSource("EVAL x = a + b | STATS c = COUNT(*), s = SUM(x)", "LuceneAggregatingOperator");
    }

    public void testTheSourceComputesAFilterFreeEval() {
        String query = "FROM " + INDEX + " | EVAL x = a + b | STATS s = SUM(x)";
        assertTrue(operators(query, false).stream().anyMatch(operator -> operator.startsWith("EvalOperator")));
        List<String> withThePass = operators(query, true);
        assertTrue(withThePass.stream().anyMatch(operator -> operator.startsWith("LuceneAggregatingOperator")));
        assertTrue(withThePass.stream().noneMatch(operator -> operator.startsWith("EvalOperator")));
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

    public void testAGroupingAboveThePartitioningThresholdIsAggregatedByTheSourceAndPartitionsItsOutput() {
        String dataNode = randomFrom(clusterService().state().nodes().getDataNodes().values()).getName();
        String index = "source_pass_partitioned";
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(Settings.builder().put("index.routing.allocation.require._name", dataNode).put("index.number_of_shards", 2))
                .setMapping("id", "type=integer", "a", "type=integer", "b", "type=integer")
        );
        int docs = between(2000, 4000);
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < docs; i++) {
            bulk.add(client().prepareIndex(index).setSource("id", i, "a", i % 3, "b", i % 2));
        }
        assertFalse(bulk.get().hasFailures());
        String query = "FROM " + index + " | WHERE a > b | STATS c = COUNT(*), s = SUM(a) BY id | SORT id | LIMIT " + docs;

        List<List<Object>> expected = null;
        for (boolean tree : new boolean[] { false, true }) {
            EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
            request.profile(true);
            request.acceptedPragmaRisks(true);
            request.pragmas(
                new QueryPragmas(
                    Settings.builder()
                        .put("source_pass", tree)
                        .put(PlannerSettings.AGG_PARTITIONING_COUNT_THRESHOLD.getKey(), docs / 8)
                        .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 1)
                        .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1)
                        .build()
                )
            );
            try (
                EsqlQueryResponse response = client(dataNode).execute(EsqlQueryAction.INSTANCE, request).actionGet(TimeValue.THIRTY_SECONDS)
            ) {
                int partitionedBlocksReceived = 0;
                boolean aggregatedBySource = false;
                for (DriverProfile driver : response.profile().drivers()) {
                    for (OperatorStatus operator : driver.operators()) {
                        aggregatedBySource |= operator.operator().startsWith("LuceneAggregatingOperator");
                        if (driver.description().contains("final") && operator.status() instanceof HashAggregationOperator.Status status) {
                            for (var extra : status.extraFields()) {
                                if (extra instanceof ParallelHashAggregationOperator.PartitioningStatus partitioning) {
                                    partitionedBlocksReceived += partitioning.partitionedBlocksReceived();
                                }
                            }
                        }
                    }
                }
                assertThat(aggregatedBySource, equalTo(tree));
                assertThat(partitionedBlocksReceived, greaterThan(0));
                List<List<Object>> rows = new ArrayList<>();
                getValuesList(response).forEach(rows::add);
                if (expected == null) {
                    expected = rows;
                } else {
                    assertThat(rows, equalTo(expected));
                }
            }
        }
        assertThat(expected.size(), greaterThan(0));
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

    /**
     * Random pipelines over the fields of the index: comparisons, arithmetic that can divide by zero, null checks, keyword functions,
     * multivalued and missing fields, and nested {@code AND}, {@code OR} and {@code NOT}, alone, behind an {@code EVAL} or in front of
     * a {@code STATS}. With the pass each returns the rows it returns without, and raises no warning it does not raise without.
     */
    public void testRandomPipelinesMatchTheSeparateOperators() throws Exception {
        for (int i = 0; i < 25; i++) {
            String query = "FROM " + INDEX + " | " + randomPipeline();
            assertThat(query, rows(query, true), equalTo(rows(query, false)));
            assertThat(query, warnings(query, true), everyItem(is(in(warnings(query, false)))));
        }
    }

    private static String randomPipeline() {
        return switch (between(0, 4)) {
            case 0 -> "WHERE " + randomPredicate(3, List.of()) + " | KEEP id | SORT id | LIMIT 1000";
            case 1 -> "EVAL c = " + randomNumber(2, List.of()) + " | WHERE " + randomPredicate(3, List.of("c")) + " | KEEP id, c | SORT id";
            case 2 -> "WHERE " + randomPredicate(3, List.of()) + " | STATS n = COUNT(*)";
            case 3 -> "WHERE " + randomPredicate(3, List.of()) + " | STATS n = COUNT(*), s = SUM(a), m = MAX(b) BY k | SORT k";
            case 4 -> "EVAL c = "
                + randomNumber(2, List.of())
                + " | WHERE "
                + randomPredicate(3, List.of("c"))
                + " | STATS s = SUM(c) BY k | SORT k";
            default -> throw new AssertionError();
        };
    }

    private static String randomPredicate(int depth, List<String> computed) {
        if (depth > 0 && randomBoolean()) {
            return switch (between(0, 2)) {
                case 0 -> "(" + randomPredicate(depth - 1, computed) + " AND " + randomPredicate(depth - 1, computed) + ")";
                case 1 -> "(" + randomPredicate(depth - 1, computed) + " OR " + randomPredicate(depth - 1, computed) + ")";
                case 2 -> "NOT (" + randomPredicate(depth - 1, computed) + ")";
                default -> throw new AssertionError();
            };
        }
        return switch (between(0, 4)) {
            case 0 -> randomNumber(1, computed) + randomFrom(" > ", " >= ", " < ", " <= ", " == ", " != ") + randomNumber(1, computed);
            case 1 -> randomNumber(1, computed) + randomFrom(" IS NULL", " IS NOT NULL");
            case 2 -> "k " + randomFrom("== \"x\"", "!= \"zz\"", "IN (\"x\", \"wwww\")", "LIKE \"w*\"", "IS NULL", "IS NOT NULL");
            case 3 -> "STARTS_WITH(k, \"w\")";
            case 4 -> "LENGTH(k) " + randomFrom("> 1", "== 2");
            default -> throw new AssertionError();
        };
    }

    private static String randomNumber(int depth, List<String> computed) {
        if (depth > 0 && randomBoolean()) {
            return switch (between(0, 2)) {
                case 0 -> "("
                    + randomNumber(depth - 1, computed)
                    + randomFrom(" + ", " - ", " * ", " / ", " % ")
                    + randomNumber(depth - 1, computed)
                    + ")";
                case 1 -> "ABS(" + randomNumber(depth - 1, computed) + ")";
                case 2 -> "COALESCE(" + randomNumber(depth - 1, computed) + ", " + between(0, 50) + ")";
                default -> throw new AssertionError();
            };
        }
        List<String> leaves = new ArrayList<>(List.of("a", "b", "mv", "id", Integer.toString(between(0, 50))));
        leaves.addAll(computed);
        return randomFrom(leaves);
    }

    public void testAConjunctNeverRaisesAWarningTheSeparateFilterDoesNot() throws Exception {
        for (String where : List.of(
            "a / b > 1 AND ABS(a) > 100",
            "mv > a AND ABS(a) > 100",
            "a > b + 100 AND 10 / a > 1",
            "a > b AND mv > a AND 10 / a > 1"
        )) {
            String query = "FROM " + INDEX + " | WHERE " + where + " | STATS c = COUNT(*)";
            assertThat(where, rows(query, true), equalTo(rows(query, false)));
            List<String> separate = warnings(query, false);
            assertThat(where, separate, is(not(empty())));
            assertThat(where, warnings(query, true), everyItem(is(in(separate))));
        }
    }

    public void testAnAggregationRaisesTheWarningsTheSeparatePipelineDoes() throws Exception {
        for (String stats : List.of(
            "STATS s = SUM(10 / (a - b))",
            "STATS s = SUM(a) WHERE 10 / (a - b) > 1",
            "STATS s = SUM(10 / (a - b)) BY k",
            "STATS s = SUM(mv + a), c = COUNT(*)",
            "STATS s = SUM(a) WHERE mv > 10 BY k"
        )) {
            String query = "FROM " + INDEX + " | WHERE a >= b | " + stats;
            List<List<Object>> expected = rows(query, false);
            List<String> separate = warnings(query, false);
            assertThat(stats, separate, is(not(empty())));
            assertThat(stats, sorted(rows(query, true)), equalTo(sorted(expected)));
            assertThat(stats, new TreeSet<>(warnings(query, true)), equalTo(new TreeSet<>(separate)));
        }
    }

    public void testNoRowsPass() {
        sameRows("WHERE a > b AND a < b");
    }

    public void testEveryRowPasses() {
        sameRows("WHERE a >= 0 AND b >= 0 AND a + b >= 0");
    }

    public void testTheSourceEvaluatesTheFilter() {
        Set<String> queries = sourceQueries("FROM " + INDEX + " | WHERE a > b | KEEP id", pragmas(true));
        assertThat(queries.size(), greaterThan(0));
        assertThat(queries, hasItem(startsWith("SourcePass[")));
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
        assertThat(queries, hasItem(startsWith("SourcePass[")));
        assertThat(rows(query, false), equalTo(List.of(List.of(expected))));
    }

    private List<String> warnings(String query, boolean pass) throws Exception {
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());
        List<String> warnings = new CopyOnWriteArrayList<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.pragmas(pragmas(pass));
        client(coordinator.getName()).execute(EsqlQueryAction.INSTANCE, request, ActionListener.wrap(response -> {
            try {
                getValuesList(response);
                ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator.getName())
                    .getThreadPool()
                    .getThreadContext();
                for (String header : threadContext.getResponseHeaders().getOrDefault("Warning", List.of())) {
                    String warning = HeaderWarning.extractWarningValueFromWarningHeader(header, false);
                    if (warning.startsWith("Line ")) {
                        warnings.add(warning);
                    }
                }
            } finally {
                done.countDown();
            }
        }, e -> {
            failure.set(e);
            done.countDown();
        }));
        assertTrue("the query did not complete", done.await(30, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw failure.get();
        }
        return warnings;
    }

    private void assertCountSource(String pipeline, String sourceOperator) {
        populateDeletedDocs();
        String query = "FROM " + DELETED_DOCS + " | " + pipeline;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
        List<String> operators = operators(query, true);
        for (String candidate : List.of("LuceneCountOperator", "LuceneAggregatingOperator", "LuceneSourceOperator")) {
            assertThat(
                candidate,
                operators.stream().anyMatch(operator -> operator.startsWith(candidate)),
                is(candidate.equals(sourceOperator))
            );
        }
    }

    private void populateDeletedDocs() {
        client().admin()
            .indices()
            .prepareCreate(DELETED_DOCS)
            .setSettings(Settings.builder().put("index.number_of_shards", between(1, 3)))
            .setMapping("a", "type=integer", "b", "type=integer", "k", "type=keyword", "mv", "type=integer", "t", "type=text")
            .get();
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS; i++) {
            Map<String, Object> doc = new HashMap<>();
            doc.put("t", randomFrom("the quick brown fox", "a lazy dog", "quick dog", "brown lazy fox jumps"));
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
            bulk.add(client().prepareIndex(DELETED_DOCS).setId("d" + i).setSource(doc));
            if (i % 200 == 199) {
                assertFalse(bulk.get().hasFailures());
                client().admin().indices().prepareFlush(DELETED_DOCS).get();
                bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            }
        }
        BulkRequestBuilder deletes = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS; i += 7) {
            deletes.add(client().prepareDelete(DELETED_DOCS, "d" + i));
        }
        assertFalse(deletes.get().hasFailures());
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

    private static List<String> sorted(List<List<Object>> rows) {
        return rows.stream().map(Object::toString).sorted().toList();
    }

    private void sameRows(String where) {
        String suffix = where.contains("STATS") || where.contains("LIMIT") ? "" : " | KEEP id | SORT id | LIMIT 1000";
        String query = "FROM " + INDEX + " | " + where + suffix;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
    }

    private void sameRowsIn(String source, String pipeline) {
        String query = "FROM " + source + " | " + pipeline;
        List<List<Object>> expected = rows(query, false);
        assertThat(rows(query, true), equalTo(expected));
    }

    private List<List<Object>> rowsWithFilter(String query, boolean pass) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.filter(QueryBuilders.rangeQuery("id").lt(DOCS / 2));
        request.pragmas(pragmas(pass));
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

    private List<List<Object>> rows(String query, boolean pass) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.pragmas(pragmas(pass));
        try (EsqlQueryResponse response = run(request)) {
            List<List<Object>> rows = new ArrayList<>();
            getValuesList(response).forEach(rows::add);
            return rows;
        }
    }

    private static QueryPragmas pragmas(boolean pass) {
        Settings.Builder settings = Settings.builder().put("source_pass", pass);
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
