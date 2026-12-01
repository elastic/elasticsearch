/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryLoadedColumnsToSource;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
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
    private TestPlannerOptimizer withPass;

    public LocalPhysicalPlanOptimizerSourcePassTests(String name, Configuration config) {
        super(name, config);
    }

    @Before
    public void planWithThePassOn() {
        Configuration on = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("source_pass", true).build()));
        withPass = new TestPlannerOptimizer(on, makeAnalyzer("mapping-basic.json"));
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

    public void testASourceRunsAPassWhenItEvaluatesAResidualOrIsMadeToRunOne() {
        EsQueryExec plain = sourceHolding(TestUtils.getFieldAttribute("round_to_tag", DataType.DATETIME));

        assertThat(plain.runsPass(), is(false));
        assertThat(plain.withResidualFilter(Literal.TRUE).runsPass(), is(true));
        EsQueryExec withoutResidual = plain.withPass();
        assertThat(withoutResidual.runsPass(), is(true));
        assertThat(withoutResidual.residualFilter(), nullValue());
    }

    public void testAPassKeepsRunningWhateverElseChangesTheSource() {
        EsQueryExec pass = sourceHolding(TestUtils.getFieldAttribute("round_to_tag", DataType.DATETIME)).withPass();

        assertThat(pass.withLimit(new Literal(Source.EMPTY, 10, DataType.INTEGER)).runsPass(), is(true));
        assertThat(pass.withSorts(List.of()).runsPass(), is(true));
        assertThat(pass.withQuery(new MatchAllQueryBuilder()).runsPass(), is(true));
        assertThat(pass.withCarriedColumns(List.of()).runsPass(), is(true));
        assertThat(pass.withPass(), is(pass));
    }

    public void testASourceThatRunsAPassWithoutAResidualCarriesTheFieldsOfItsOutput() {
        FieldAttribute field = TestUtils.getFieldAttribute("round_to_tag", DataType.DATETIME);
        EsQueryExec plain = sourceHolding(field);

        assertThat(plain.carriedColumns(), is(empty()));
        assertThat(plain.withPass().carriedColumns(), contains(field));
    }

    public void testAPassWithoutAResidualHasNothingTheFilterReadToCarry() {
        FieldAttribute field = TestUtils.getFieldAttribute("emp_no", DataType.INTEGER);
        FieldExtractExec extract = new FieldExtractExec(
            Source.EMPTY,
            sourceHolding().withPass(),
            List.of(field),
            MappedFieldType.FieldExtractPreference.NONE
        );
        LocalPhysicalOptimizerContext context = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            config,
            FoldContext.small(),
            SearchStats.EMPTY
        );

        assertThat(new CarryLoadedColumnsToSource().apply(extract, context), is(extract));
    }

    public void testWithThePragmaOnAPushableStatsWithoutAResidualKeepsItsNativeShape() {
        for (String query : List.of(
            "from test | stats c = count(*)",
            "from test | where emp_no > 10 | stats c = count(*)",
            "from test | stats m = min(emp_no)",
            "from test | stats m = max(emp_no)",
            "from test | stats c = count(emp_no)"
        )) {
            PhysicalPlan on = withPass.plan(query);

            assertThat(query, shape(on), equalTo(shape(plannerOptimizer.plan(query))));
            on.forEachDown(EsQueryExec.class, source -> assertThat(query, source.runsPass(), is(false)));
        }
    }

    public void testWithThePragmaOnAnUngroupedCountWithoutAResidualRunsOnTheStatsSource() {
        for (String query : List.of("from test | stats c = count(*)", "from test | where emp_no > 10 | stats c = count(*)")) {
            assertThat(query, withPass.plan(query).collect(EsStatsQueryExec.class), hasSize(1));
        }
    }

    public void testAFilterBetweenTwoFieldsMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), instanceOf(GreaterThan.class));
        assertThat(source.residualFilter().toString(), is("emp_no > salary"));
    }

    public void testFieldsOnlyTheFilterReadsAreNotExtractedAfterTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | keep first_name");

        assertThat(source(plan).residualFilter(), notNullValue());
        assertThat(extracted(plan), contains("first_name"));
    }

    public void testAFieldTheFilterReadsAndTheQueryKeepsIsCarriedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertThat(source(plan).residualFilter(), notNullValue());
        assertThat(carried(plan), containsInAnyOrder("emp_no", "salary"));
        assertThat(extracted(plan), is(empty()));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testOnlyTheFieldsTheFilterReadsAreCarried() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | keep emp_no, first_name");

        assertThat(carried(plan), contains("emp_no"));
        assertThat(extracted(plan), contains("first_name"));
    }

    public void testNothingIsCarriedWhenTheQueryKeepsNoFieldTheFilterReads() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | keep first_name");

        assertThat(carried(plan), is(empty()));
    }

    public void testWithoutAResidualNothingIsCarried() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > 10 | keep emp_no");

        assertThat(source(plan).residualFilter(), nullValue());
        assertThat(carried(plan), is(empty()));
        assertThat(extracted(plan), contains("emp_no"));
    }

    public void testWhatLuceneCanRunStaysInTheQueryAndTheRestMovesToTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | where first_name == \"foo\" and emp_no > salary | keep first_name");

        EsQueryExec source = source(plan);
        assertThat(source.query(), notNullValue());
        assertThat(source.query().toString(), containsString("first_name"));
        assertThat(source.residualFilter().toString(), is("emp_no > salary"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testAFilterLuceneRunsEntirelyLeavesNoResidual() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > 10 | keep emp_no");

        assertThat(source(plan).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testWithoutThePragmaTheFilterStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | keep emp_no, salary");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testALimitAboveTheFilterStopsTheSourceAndItsColumnsAreCarried() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | limit 10 | keep emp_no");

        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), notNullValue());
        assertThat(source.limit(), notNullValue());
        assertThat(source.limit().fold(FoldContext.small()), is(10));
        assertThat(carried(plan), contains("emp_no"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testASortOverTheFilterIsNotPushedIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | sort emp_no | limit 10 | keep emp_no");

        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), notNullValue());
        assertTrue(source.sorts() == null || source.sorts().isEmpty());
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
    }

    public void testAFilterAboveAnEvalStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where emp_no > x | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFilterThatReadsScoreStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test metadata _score | where emp_no > salary and _score > 0 | keep emp_no, _score");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testANegatedLeafLuceneCanRunStaysEntirelyInTheQuery() {
        for (String where : List.of(
            "NOT (first_name == \"x\")",
            "NOT first_name IN (\"a\", \"b\")",
            "NOT first_name LIKE \"a*\"",
            "NOT first_name RLIKE \"a.*\"",
            "NOT starts_with(first_name, \"a\")",
            "NOT (first_name IS NULL)",
            "NOT NOT (first_name == \"x\")",
            "NOT (emp_no > 10 OR salary > 20)",
            "NOT (first_name == \"x\" OR last_name == \"y\")"
        )) {
            PhysicalPlan plan = withPass.plan("from test | where " + where + " | keep emp_no");
            assertThat(where, source(plan).query(), notNullValue());
            assertThat(where, source(plan).residualFilter(), nullValue());
            assertFalse(where, plan.anyMatch(FilterExec.class::isInstance));
        }
    }

    public void testANegatedLeafKeepsTheSingleValueGuardSoADocWithoutTheFieldIsNotKept() {
        PhysicalPlan plan = withPass.plan("from test | where NOT (first_name == \"x\") | keep emp_no");

        String query = source(plan).query().toString();
        assertThat(query, containsString("esql_single_value"));
        assertThat(query, containsString("must_not"));
    }

    public void testANegatedComparisonBetweenTwoFieldsRunsAsTheNegatedExpressionInTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | where NOT (emp_no > salary) | keep emp_no, salary");

        assertThat(source(plan).query(), nullValue());
        assertThat(source(plan).residualFilter(), instanceOf(Not.class));
        assertThat(source(plan).residualFilter().toString(), is("NOT (emp_no > salary)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testADoubleNegationOverAResidualRunsWithoutTheNegations() {
        PhysicalPlan plan = withPass.plan("from test | where NOT NOT (emp_no > salary) | keep emp_no, salary");

        assertThat(source(plan).residualFilter().toString(), is("emp_no > salary"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testANegatedFunctionLuceneCannotRunRunsInTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | where NOT (length(first_name) > salary) | keep emp_no");

        assertThat(source(plan).query(), nullValue());
        assertThat(source(plan).residualFilter(), notNullValue());
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testANegatedResidualBesideALeafLuceneCanRunSplitsIntoTheQueryAndTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | where NOT (emp_no > salary) and first_name == \"x\" | keep emp_no, salary");

        assertThat(source(plan).query().toString(), containsString("first_name"));
        assertThat(source(plan).residualFilter().toString(), is("NOT (emp_no > salary)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testANegatedCompositeMixingAResidualWithAnyLeafMovesIntoTheSourceAsAWhole() {
        for (String where : List.of(
            "NOT (emp_no > salary OR first_name == \"x\")",
            "NOT (emp_no > salary AND first_name == \"x\")",
            "NOT (emp_no > 10 AND salary > emp_no)",
            "NOT (emp_no > salary OR NOT first_name == \"x\")"
        )) {
            PhysicalPlan plan = withPass.plan("from test | where " + where + " | keep emp_no, salary");
            assertThat(where, source(plan).residualFilter(), notNullValue());
            assertFalse(where, plan.anyMatch(FilterExec.class::isInstance));
        }
    }

    public void testANegatedRecheckTranslationLeavesNothingNativeAndRunsInTheResidual() {
        PhysicalPlan plan = withPass.plan(
            "from test | where NOT mv_in_range(double, 1.0, 2.0) | keep integer",
            singleValueStats(),
            makeAnalyzer("mapping-all-types.json")
        );

        assertThat(source(plan).query(), nullValue());
        assertThat(source(plan).residualFilter().toString(), is("NOT mv_in_range(double, 1.0, 2.0)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testARecheckTranslationKeepsItsRangeInTheQueryAndRechecksInTheResidual() {
        PhysicalPlan plan = withPass.plan(
            "from test | where mv_in_range(double, 1.0, 2.0) | keep integer",
            singleValueStats(),
            makeAnalyzer("mapping-all-types.json")
        );

        assertThat(source(plan).query().toString(), containsString("range"));
        assertThat(source(plan).residualFilter().toString(), is("mv_in_range(double, 1.0, 2.0)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testANegatedExactRangeTranslationIsEntirelyNative() {
        PhysicalPlan plan = withPass.plan(
            "from test | where NOT mv_in_range(integer, 1, 2) | keep integer",
            singleValueStats(),
            makeAnalyzer("mapping-all-types.json")
        );

        assertThat(source(plan).query().toString(), containsString("must_not"));
        assertThat(source(plan).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    private static SearchStats singleValueStats() {
        return new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean isSingleValue(FieldAttribute.FieldName field) {
                return true;
            }
        };
    }

    private static List<String> shape(PhysicalPlan plan) {
        List<String> classes = new ArrayList<>();
        plan.forEachDown(node -> classes.add(node.getClass().getSimpleName()));
        return classes;
    }

    private static EsQueryExec sourceHolding(Attribute... attributes) {
        return new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            List.of(attributes),
            null,
            null,
            null,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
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
