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
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryLoadedColumnsToSource;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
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
import static org.hamcrest.Matchers.hasItem;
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
            PhysicalPlan on = withTree.plan(query);

            assertThat(query, shape(on), equalTo(shape(plannerOptimizer.plan(query))));
            on.forEachDown(EsQueryExec.class, source -> assertThat(query, source.runsPass(), is(false)));
        }
    }

    public void testWithThePragmaOnAnUngroupedCountWithoutAResidualRunsOnTheStatsSource() {
        for (String query : List.of("from test | stats c = count(*)", "from test | where emp_no > 10 | stats c = count(*)")) {
            assertThat(query, withTree.plan(query).collect(EsStatsQueryExec.class), hasSize(1));
        }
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

    public void testAnEvalOverFieldsMovesIntoTheSourceAsAComputedColumn() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).output().stream().map(Attribute::name).toList(), hasItem("x"));
    }

    public void testTheComputedColumnsComeAfterTheCarriedColumns() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x), m = max(emp_no), t = sum(salary)"
        );

        List<String> output = source(plan).output().stream().map(Attribute::name).toList();
        assertThat(output.subList(output.size() - 3, output.size()), containsInAnyOrder("emp_no", "salary", "x"));
        assertThat(output.get(output.size() - 1), is("x"));
        assertThat(carried(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testFieldsOnlyTheEvalReadsAreNotExtractedAfterTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), is(empty()));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAFieldTheEvalReadsAndTheFilterDoesNotIsReadByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = languages + 1 | stats s = sum(x)");

        assertThat(computed(plan), contains("x"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAFieldOnlyTheEvalReadsAndTheQueryKeepsIsCarriedByTheSource() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | eval x = languages + 1 | stats s = sum(x), m = max(languages)"
        );

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAnUngroupedAggregationOfFieldsTheFilterDoesNotReadHasThemCarriedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats s = sum(languages), m = max(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(carried(plan), contains("languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAnAggregationOverAnEvalAndAFieldHasBothSuppliedByTheSource() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x), m = max(languages)"
        );

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
    }

    public void testAGroupedAggregationHasItsKeyAndItsFieldsCarriedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats s = sum(languages) by first_name");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(carried(plan), containsInAnyOrder("first_name", "languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAGroupingByAComputedColumnIsSuppliedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval g = emp_no / 10 | stats s = sum(salary) by g");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("g"));
        assertThat(carried(plan), contains("salary"));
    }

    public void testAGroupingByAFieldTheSourceCannotLoadKeepsItsFieldExtraction() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats c = count(*) by gender");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testAGroupingByACategorizeAliasKeepsItsFieldExtraction() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats c = count(*) by category = categorize(first_name)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testAnAggregationOverAFieldTheSourceCannotLoadKeepsItsFieldExtraction() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats v = values(gender)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testWithoutAResidualAnAggregationKeepsItsFieldExtraction() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > 10 | stats s = sum(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
        assertThat(carried(plan), is(empty()));
    }

    public void testWithoutThePragmaAnAggregationKeepsItsFieldExtraction() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | stats s = sum(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testAnAggregationOverAFilterFreeEvalAndAFieldIsSuppliedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + salary | stats s = sum(x), m = max(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(source(plan).runsPass(), is(true));
        assertThat(source(plan).residualFilter(), is(nullValue()));
        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAGroupedAggregationOverAFilterFreeEvalIsSuppliedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | eval g = emp_no / 10 | stats s = sum(salary) by g");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("g"));
        assertThat(carried(plan), contains("salary"));
    }

    public void testAnAggregationDoesNotStartAPassWhenNothingElseDoes() {
        PhysicalPlan plan = withTree.plan("from test | stats s = sum(languages) by first_name");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
        assertThat(source(plan).runsPass(), is(false));
    }

    public void testSeveralAliasesOverFieldsMoveTogether() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | eval x = emp_no + 1, y = salary * 2 | stats sx = sum(x), sy = sum(y)"
        );

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x", "y"));
    }

    public void testAnEvalWhoseAliasReadsAnotherAliasStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = emp_no + 1, y = x * 2 | stats sy = sum(y)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalOverAFieldTheSourceCannotLoadStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = length(gender) | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalThatFieldExtractionRunsAsABlockLoaderFunctionIsNotComputedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = length(first_name) | stats s = sum(x)");

        assertThat(computed(plan), is(empty()));
    }

    public void testAFilterFreeEvalMovesIntoTheSourceAndStartsAPass() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + salary | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).residualFilter(), nullValue());
        assertTrue(source(plan).runsPass());
    }

    public void testAFilterFreeEvalWhoseFilterLuceneRunsMovesIntoTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > 10 | eval x = emp_no + 1 | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFieldOnlyAFilterFreeEvalAndTheStatsReadIsCarriedByTheSource() {
        PhysicalPlan plan = withTree.plan("from test | eval x = languages + 1 | stats s = sum(x), m = max(languages)");

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAFilterFreeEvalBelowATopNMovesIntoTheSource() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + salary | sort x | limit 10 | keep x");

        assertThat(computed(plan), contains("x"));
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
    }

    public void testAFilterFreeEvalWithNeitherAStatsNorATopNFollowingItStaysAboveTheLimit() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + 1 | keep x");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalWhoseAliasReadsAnotherAliasStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + 1, y = x * 2 | stats sy = sum(y)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalOverAFieldTheSourceCannotLoadStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | eval x = length(gender) | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalAboveASortStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | sort emp_no | limit 10 | eval x = salary + 1 | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalOverASourceThatScoresStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test metadata _score | eval x = emp_no + 1 | stats s = sum(x), m = max(_score)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testWithoutThePragmaAFilterFreeEvalStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | eval x = emp_no + salary | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterOverAFilterFreeComputedColumnStaysAboveTheSource() {
        PhysicalPlan plan = withTree.plan("from test | eval x = salary + 1 | where emp_no > x | stats s = sum(emp_no)");

        assertThat(computed(plan), contains("x"));
        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testACountAboveAFilterFreeEvalKeepsTheNativeCount() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + 1 | stats c = count(*)");

        List<EsStatsQueryExec> stats = plan.collect(EsStatsQueryExec.class);
        assertThat(stats, hasSize(1));
        assertThat(stats.get(0).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(EsQueryExec.class::isInstance));
        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
    }

    public void testACountBesideAnAggregateOverAFilterFreeEvalCountsInTheRowSource() {
        PhysicalPlan plan = withTree.plan("from test | eval x = emp_no + 1 | stats c = count(*), s = sum(x)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
    }

    public void testWithoutThePragmaAnEvalStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAboveALimitStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | limit 10 | eval x = emp_no + salary | stats s = sum(x)");

        assertThat(source(plan).limit(), notNullValue());
        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAboveASortStaysInThePlan() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | sort emp_no | limit 10 | eval x = salary + 1 | stats s = sum(x)"
        );

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAFilterOverAComputedColumnStaysAboveTheSource() {
        PhysicalPlan plan = withTree.plan(
            "from test | where emp_no > salary | eval x = salary + 1 | where emp_no > x | stats s = sum(emp_no)"
        );

        assertThat(computed(plan), contains("x"));
        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter().toString(), is("emp_no > salary"));
    }

    public void testAnEvalThatReadsAMetadataFieldStaysInThePlan() {
        PhysicalPlan plan = withTree.plan(
            "from test metadata _index | where emp_no > salary | eval x = concat(_index, \"a\") | stats m = max(x)"
        );

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAfterAnAggregationStaysInThePlan() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | stats s = sum(salary) | eval x = s + 1");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalBelowATopNMovesIntoTheSource() {
        PhysicalPlan plan = withTree.plan("from test | where emp_no > salary | eval x = emp_no + salary | sort x | limit 10 | keep x");

        assertThat(computed(plan), contains("x"));
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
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

    private static AggregateExec aggregateOverTheSource(PhysicalPlan plan) {
        List<AggregateExec> aggregates = new ArrayList<>();
        plan.forEachDown(AggregateExec.class, aggregate -> {
            if (aggregate.child() instanceof EsQueryExec || aggregate.child() instanceof FieldExtractExec) {
                aggregates.add(aggregate);
            }
        });
        assertThat(aggregates, hasSize(1));
        return aggregates.get(0);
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

    private static List<String> computed(PhysicalPlan plan) {
        return source(plan).computedColumns().stream().map(Alias::name).toList();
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
