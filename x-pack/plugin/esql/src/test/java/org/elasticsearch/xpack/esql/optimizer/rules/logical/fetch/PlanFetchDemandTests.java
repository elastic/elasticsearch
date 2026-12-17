/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Runs {@link PlanFetch#demand} on real optimized logical plans, as {@code PlanFetch} sees them in the last batch of the
 * logical optimizer.
 */
public class PlanFetchDemandTests extends ESTestCase {

    /** A filter column is read before the cut only, so it never crosses the exchange. */
    public void testSortKeyKept() {
        assertDemand("FROM idx | WHERE x > 1 | SORT ts DESC | LIMIT 10 | KEEP a, b, ts", List.of("ts"), List.of("a", "b"));
    }

    /** The cut reads the sort key, so it crosses the exchange even though the query does not return it. */
    public void testSortKeyNotKept() {
        assertDemand("FROM idx | SORT ts | LIMIT 10 | KEEP a", List.of("ts"), List.of("a"));
    }

    public void testPlainLimitDefersEverything() {
        assertDemand("FROM idx | LIMIT 10 | KEEP a, b", List.of(), List.of("a", "b"));
    }

    /** A value computed before the cut crosses as a value. Its input is read before the cut only. */
    public void testEvalBeforeTheCut() {
        assertDemand("FROM idx | EVAL z = a + 1 | SORT ts | LIMIT 10 | KEEP z, b", List.of("ts", "z"), List.of("b"));
    }

    /** A column an {@code EVAL} before the cut reads is loaded before the cut anyway, so it crosses as a value. */
    public void testEvalInputThatCrossesStaysEager() {
        assertDemand("FROM idx | EVAL z = a + 1 | SORT ts | LIMIT 10 | KEEP a, z, b", List.of("a", "ts", "z"), List.of("b"));
    }

    /**
     * A sort key computed from a column is an {@code EVAL} before the cut. The data node loads the column for it, so the
     * column crosses as a value and the fetch doesn't read it a second time.
     */
    public void testColumnOfAComputedSortKeyStaysEager() {
        PlanFetch.Demand demand = demand("FROM idx | SORT a + 1 | LIMIT 10 | KEEP a, b");
        assertThat("eager", namedByTheUser(demand.eager()), equalTo(List.of("a")));
        assertThat("deferred", names(demand.deferred()), equalTo(List.of("b")));
    }

    /** Any command before the cut that reads a column loads it on the data node, not only {@code EVAL}. */
    public void testColumnADissectBeforeTheCutReadsStaysEager() {
        assertDemand("FROM idx | DISSECT b \"%{p} %{q}\" | SORT p | LIMIT 10 | KEEP b, q, a", List.of("b", "p", "q"), List.of("a"));
    }

    /** {@code MV_EXPAND} before the cut computes the expanded column on the data node, so it crosses as a value. */
    public void testExpandedColumnStaysEager() {
        assertDemand("FROM idx | MV_EXPAND b | SORT ts | LIMIT 10 | KEEP a, b", List.of("b", "ts"), List.of("a"));
    }

    /**
     * The loader may compute {@code LENGTH(b)} itself and never read {@code b}, so {@code b} is still fetched.
     */
    public void testFieldOfAFunctionTheLoaderMayComputeIsDeferred() {
        assertDemand("FROM idx | EVAL l = LENGTH(b) | SORT ts | LIMIT 10 | KEEP b, l", List.of("l", "ts"), List.of("b"));
    }

    /** The loader can't compute {@code LENGTH} of a computed string, so the expression reads the column. */
    public void testFunctionOfAnExpressionReadsItsColumns() {
        assertDemand("FROM idx | EVAL l = LENGTH(CONCAT(b, \"!\")) | SORT ts | LIMIT 10 | KEEP b, l", List.of("b", "l", "ts"), List.of());
    }

    /** Lucene usually answers a filter without loading values, so a filtered column is still fetched. */
    public void testFilteredColumnIsDeferred() {
        assertDemand("FROM idx | WHERE a > 1 | SORT ts | LIMIT 10 | KEEP a, b", List.of("ts"), List.of("a", "b"));
    }

    /** A filter after the cut reads its field after the cut, so the field is loaded for the surviving rows only. */
    public void testFilterAfterTheCut() {
        assertDemand("FROM idx | SORT ts | LIMIT 10 | WHERE a > 0 | KEEP b", List.of("ts"), List.of("a", "b"));
    }

    public void testRenameAfterTheCut() {
        assertDemand("FROM idx | SORT ts | LIMIT 10 | RENAME a AS renamed | KEEP renamed", List.of("ts"), List.of("a"));
    }

    /** {@code _score} is computed by the query and cannot be loaded from a document, it stays eager. */
    public void testScoreStaysEager() {
        assertDemand(
            "FROM idx METADATA _score | WHERE MATCH(kw, \"q\") | SORT _score DESC | LIMIT 10 | KEEP a, _score",
            List.of("_score"),
            List.of("a")
        );
    }

    public void testSource() {
        assertDemand("FROM idx METADATA _source | SORT ts | LIMIT 10 | KEEP _source", List.of("ts"), List.of("_source"));
    }

    private static void assertDemand(String query, List<String> eager, List<String> deferred) {
        PlanFetch.Demand demand = demand(query);
        assertThat("eager", names(demand.eager()), equalTo(eager));
        assertThat("deferred", names(demand.deferred()), equalTo(deferred));
    }

    private static PlanFetch.Demand demand(String query) {
        LogicalPlan plan = plan(query);
        assertThat(plan.toString(), plan.collect(EsRelation.class), hasSize(1));
        UnaryPlan cut = cutOf(plan);
        DocLineage.Lineage lineage = DocLineage.ofCut(cut);
        assertThat(plan.toString(), lineage, instanceOf(DocLineage.Traced.class));
        return PlanFetch.demand(plan, cut, (DocLineage.Traced) lineage);
    }

    /** The cut closest to the relation that isn't local. {@code collect} lists the commands from the root down. */
    private static UnaryPlan cutOf(LogicalPlan plan) {
        List<LogicalPlan> cuts = plan.collect(
            node -> (node instanceof TopN topN && topN.local() == false) || (node instanceof Limit limit && limit.local() == false)
        );
        assertThat(plan.toString(), cuts.isEmpty(), equalTo(false));
        return (UnaryPlan) cuts.getLast();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).sorted().toList();
    }

    /** Leaves out the columns the planner adds, like a computed sort key, whose names it generates. */
    private static List<String> namedByTheUser(List<Attribute> attributes) {
        return names(attributes).stream().filter(name -> name.startsWith(Attribute.SYNTHETIC_ATTRIBUTE_NAME_PREFIX) == false).toList();
    }

    private static LogicalPlan plan(String query) {
        Analyzer analyzer = EsqlTestUtils.analyzer()
            .addIndex(EsIndexGenerator.esIndex("idx", mapping(), Map.of("idx", IndexMode.STANDARD)))
            .minimumTransportVersion(TransportVersion.current())
            .buildAnalyzer();
        // the plan PlanFetch receives, so the rule itself must leave it eager
        EsqlFlags eager = EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED);
        return new TestPlannerOptimizer(EsqlTestUtils.TEST_CFG, analyzer, eager).logicalPlan(query);
    }

    private static Map<String, EsField> mapping() {
        return Map.of(
            "a",
            new EsField("a", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "b",
            new EsField("b", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "kw",
            new EsField("kw", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "ts",
            new EsField("ts", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "x",
            new EsField("x", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }
}
