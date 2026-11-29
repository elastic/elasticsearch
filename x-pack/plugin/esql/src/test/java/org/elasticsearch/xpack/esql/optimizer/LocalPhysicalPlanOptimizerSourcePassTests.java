/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * With the {@code source_pass} pragma the part of a {@code WHERE} that Lucene cannot run moves out of the plan and
 * into the source, which evaluates it on each batch of docs. Without it, and wherever the source cannot take the filter, the
 * plan keeps its {@link FilterExec}.
 */
public class LocalPhysicalPlanOptimizerSourcePassTests extends AbstractLocalPhysicalPlanOptimizerTests {
    private TestPlannerOptimizer withTree;

    public LocalPhysicalPlanOptimizerSourcePassTests(String name, Configuration config) {
        super(name, config);
    }

    @Before
    public void planWithTheTreeOn() {
        Configuration on = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("source_pass", true).build()));
        withTree = new TestPlannerOptimizer(on, makeAnalyzer("mapping-basic.json"));
    }

    public void testASourceWithoutAResidualCarriesNothingEvenWhenItsOutputHoldsFields() {
        FieldAttribute field = TestUtils.getFieldAttribute("round_to_tag", DataType.DATETIME);
        EsQueryExec source = new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            List.of(field),
            null,
            null,
            null,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );

        assertThat(source.carriedColumns(), is(empty()));
        assertThat(source.withResidualFilter(Literal.TRUE).carriedColumns(), contains(field));
    }

    public void testAFilterBetweenTwoFieldsMovesIntoTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), instanceOf(GreaterThan.class));
        assertThat(source.residualFilter().toString(), is("emp_no > salary"));
    }

    public void testFieldsOnlyTheFilterReadsAreNotExtractedAfterTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | keep first_name");

        assertThat(source(plan).residualFilter(), notNullValue());
        assertThat(extracted(plan), contains("first_name"));
    }

    public void testAFieldTheFilterReadsAndTheQueryKeepsIsCarriedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertThat(source(plan).residualFilter(), notNullValue());
        assertThat(carried(plan), containsInAnyOrder("emp_no", "salary"));
        assertThat(extracted(plan), is(empty()));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testOnlyTheFieldsTheFilterReadsAreCarried() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | keep emp_no, first_name");

        assertThat(carried(plan), contains("emp_no"));
        assertThat(extracted(plan), contains("first_name"));
    }

    public void testNothingIsCarriedWhenTheQueryKeepsNoFieldTheFilterReads() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | keep first_name");

        assertThat(carried(plan), is(empty()));
    }

    public void testWithoutAResidualNothingIsCarried() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > 10 | keep emp_no");

        assertThat(source(plan).residualFilter(), nullValue());
        assertThat(carried(plan), is(empty()));
        assertThat(extracted(plan), contains("emp_no"));
    }

    public void testWhatLuceneCanRunStaysInTheQueryAndTheRestMovesToTheResidual() {
        PhysicalPlan plan = withTree.plan("from test | where first_name == \"foo\" and emp_no > salary | keep first_name");

        EsQueryExec source = source(plan);
        assertThat(source.query(), notNullValue());
        assertThat(source.query().toString(), containsString("first_name"));
        assertThat(source.residualFilter().toString(), is("emp_no > salary"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testAFilterLuceneRunsEntirelyLeavesNoResidual() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > 10 | keep emp_no");

        assertThat(source(plan).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testWithoutThePragmaTheFilterStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testALimitAboveTheFilterStopsTheSourceAndItsColumnsAreCarried() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | limit 10 | keep emp_no");

        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), notNullValue());
        assertThat(source.limit(), notNullValue());
        assertThat(source.limit().fold(FoldContext.small()), is(10));
        assertThat(carried(plan), contains("emp_no"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testACountOverTheFilterRunsOnTheCountSourceAndKeepsTheResidual() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats c = count(*)");

        List<EsStatsQueryExec> stats = plan.collect(EsStatsQueryExec.class);
        assertThat(stats, hasSize(1));
        assertThat(stats.get(0).residualFilter(), notNullValue());
        assertThat(stats.get(0).residualFilter().toString(), is("emp_no > salary"));
        assertFalse(plan.anyMatch(EsQueryExec.class::isInstance));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testWithoutThePragmaACountOverTheFilterIsNotPushedToTheSource() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | stats c = count(*)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testAnAggregateThatIsNotACountKeepsTheSourceAndItsResidual() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats s = sum(emp_no)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(source(plan).residualFilter(), notNullValue());
    }

    public void testAGroupedCountKeepsTheSourceAndItsResidual() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats c = count(*) by languages");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(source(plan).residualFilter(), notNullValue());
    }

    public void testASortOverTheFilterIsNotPushedIntoTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | sort emp_no | limit 10 | keep emp_no");

        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), notNullValue());
        assertTrue(source.sorts() == null || source.sorts().isEmpty());
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
    }

    public void testAFilterAboveAnEvalStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | eval x = salary + 1 | where emp_no > x | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFilterThatReadsScoreStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test metadata _score | where emp_no > salary and _score > 0 | keep emp_no, _score");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    private static EsQueryExec source(PhysicalPlan plan) {
        List<EsQueryExec> sources = new ArrayList<>();
        plan.forEachDown(EsQueryExec.class, sources::add);
        assertThat(sources, hasSize(1));
        return sources.get(0);
    }

    private static List<String> carried(PhysicalPlan plan) {
        return source(plan).carriedColumns().stream().map(Attribute::name).toList();
    }

    private static List<String> extracted(PhysicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            for (Attribute attribute : extract.attributesToExtract()) {
                names.add(attribute.name());
            }
        });
        return names;
    }
}
