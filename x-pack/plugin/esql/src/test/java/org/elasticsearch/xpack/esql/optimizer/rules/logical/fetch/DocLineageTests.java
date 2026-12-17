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
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * Runs {@link DocLineage} on real optimized logical plans, as {@code PlanFetch} sees them in the last batch of the
 * logical optimizer. Each test traces one kind of command.
 */
public class DocLineageTests extends ESTestCase {

    /** The relation gives every column {@link Fetchability} accepts. {@code _score} is computed by the query. */
    public void testTheRelationLoadsEveryFetchableColumn() {
        LogicalPlan plan = plan(
            "FROM idx METADATA _source, _score | WHERE MATCH(kw, \"q\") | SORT _score DESC | LIMIT 10 | KEEP a, _source, _score"
        );
        List<String> loadable = loadable(DocLineage.of(single(plan, EsRelation.class)));
        assertThat(loadable, hasItems("a", "_source"));
        assertThat(loadable, not(hasItem("_score")));
    }

    /** From the {@code EVAL} on, the data node has loaded {@code a} for every row, so the fetch would read it twice. */
    public void testACommandThatReadsAColumnEndsItsTrace() {
        LogicalPlan plan = plan("FROM idx | EVAL z = a + 1 | SORT ts | LIMIT 10 | KEEP a, z, b");
        assertThat(loadable(DocLineage.of(single(plan, EsRelation.class))), hasItem("a"));
        List<String> atTheEval = loadable(DocLineage.of(single(plan, Eval.class)));
        assertThat(atTheEval, hasItem("b"));
        assertThat(atTheEval, not(hasItem("a")));
        assertThat("a computed column has no document to load it from", atTheEval, not(hasItem("z")));
    }

    /** Lucene usually answers a filter without loading values, so the filtered column stays loadable. */
    public void testAFilterReadsNoValues() {
        LogicalPlan plan = plan("FROM idx | WHERE a > 1 | SORT ts | LIMIT 10 | KEEP a, b");
        assertThat(loadable(DocLineage.of(single(plan, Filter.class))), hasItems("a", "b"));
    }

    /** The loader may compute {@code LENGTH(b)} itself and never read {@code b}. */
    public void testAFieldTheLoaderMayComputeStaysLoadable() {
        LogicalPlan plan = plan("FROM idx | EVAL l = LENGTH(b) | SORT ts | LIMIT 10 | KEEP b, l");
        List<String> atTheEval = loadable(DocLineage.of(single(plan, Eval.class)));
        assertThat(atTheEval, hasItem("b"));
        assertThat(atTheEval, not(hasItem("l")));
    }

    /** The coordinator sorts on the values of the sort key, so it crosses the exchange as a value. */
    public void testTheCutReadsItsSortKey() {
        LogicalPlan plan = plan("FROM idx | SORT ts | LIMIT 10 | KEEP a, ts");
        TopN cut = single(plan, TopN.class);
        assertThat(loadable(DocLineage.of(cut.child())), hasItem("ts"));
        List<String> atTheCut = loadable(DocLineage.ofCut(cut));
        assertThat(atTheCut, hasItem("a"));
        assertThat(atTheCut, not(hasItem("ts")));
    }

    /** Each row of an aggregation summarizes several documents. */
    public void testAnAggregationLosesTheTrace() {
        LogicalPlan plan = plan("FROM idx | STATS m = MAX(a) BY b | SORT b | LIMIT 10");
        assertThat(lost(DocLineage.ofCut(single(plan, TopN.class))), equalTo("[Aggregate] runs before the cut"));
    }

    /** A merge combines the rows of several plans, which the trace doesn't follow yet. */
    public void testAMergeLosesTheTrace() {
        LogicalPlan plan = plan("FROM idx | FORK (WHERE a > 1 | LIMIT 5) (WHERE x > 1 | LIMIT 5) | SORT ts | LIMIT 10 | KEEP b, ts");
        List<TopN> cuts = plan.collect(TopN.class);
        assertThat(plan.toString(), cuts.isEmpty(), equalTo(false));
        assertThat(lost(DocLineage.ofCut(cuts.getFirst())), equalTo("[Fork] combines several plans"));
    }

    private static List<String> loadable(DocLineage.Lineage lineage) {
        assertThat(lineage.toString(), lineage, instanceOf(DocLineage.Traced.class));
        return ((DocLineage.Traced) lineage).loadable().stream().map(Attribute::name).sorted().toList();
    }

    private static String lost(DocLineage.Lineage lineage) {
        assertThat(lineage.toString(), lineage, instanceOf(DocLineage.Lost.class));
        return ((DocLineage.Lost) lineage).reason();
    }

    private static <T extends LogicalPlan> T single(LogicalPlan plan, Class<T> type) {
        List<T> nodes = plan.collect(type);
        assertThat(plan.toString(), nodes, hasSize(1));
        return nodes.getFirst();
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
