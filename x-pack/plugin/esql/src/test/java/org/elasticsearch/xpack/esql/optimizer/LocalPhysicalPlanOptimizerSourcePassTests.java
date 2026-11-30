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
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryLoadedColumnsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushResidualToSourcePass;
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
    private static final FieldAttribute EMP_NO = TestUtils.getFieldAttribute("emp_no", DataType.INTEGER);
    private static final FieldAttribute SALARY = TestUtils.getFieldAttribute("salary", DataType.INTEGER);

    private TestPlannerOptimizer withPass;
    private Configuration passOn;

    public LocalPhysicalPlanOptimizerSourcePassTests(String name, Configuration config) {
        super(name, config);
    }

    @Before
    public void planWithThePassOn() {
        passOn = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("source_pass", true).build()));
        withPass = new TestPlannerOptimizer(passOn, makeAnalyzer("mapping-basic.json"));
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

    public void testALimitBelowTheFilterStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | limit 10 | where emp_no > salary | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFilterOverATextFieldStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where gender == first_name | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFullTextFunctionInAFilterLuceneCannotRunStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where match(first_name, \"a\") or emp_no > salary | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFilterIsTakenByASourceOnlyWhenItHasNoSortLimitTimeSeriesTagsOrSecondQuery() {
        Expression condition = new GreaterThan(Source.EMPTY, EMP_NO, SALARY, null);
        List<EsQueryExec.QueryBuilderAndTags> plain = List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()));

        assertThat(filtered(IndexMode.STANDARD, plain, condition), instanceOf(EsQueryExec.class));
        assertThat(((EsQueryExec) filtered(IndexMode.STANDARD, plain, condition)).residualFilter(), is(condition));
        assertThat(filtered(IndexMode.TIME_SERIES, plain, condition), instanceOf(FilterExec.class));
        assertThat(
            filtered(IndexMode.STANDARD, List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of("tag"))), condition),
            instanceOf(FilterExec.class)
        );
        assertThat(
            filtered(IndexMode.STANDARD, List.of(plain.get(0), new EsQueryExec.QueryBuilderAndTags(null, List.of())), condition),
            instanceOf(FilterExec.class)
        );
    }

    public void testASourceWithALimitKeepsTheFilterAboveIt() {
        EsQueryExec limited = sourceHolding(EMP_NO, SALARY).withLimit(new Literal(Source.EMPTY, 10, DataType.INTEGER));
        Expression condition = new GreaterThan(Source.EMPTY, EMP_NO, SALARY, null);

        PhysicalPlan plan = new PushResidualToSourcePass().apply(new FilterExec(Source.EMPTY, limited, condition), contextWithThePassOn());

        assertThat(plan, instanceOf(FilterExec.class));
    }

    public void testAFilterOnAFieldTypeTheSourceCannotLoadStaysInThePlan() {
        for (DataType type : List.of(DataType.TEXT, DataType.GEO_POINT, DataType.CARTESIAN_SHAPE, DataType.COUNTER_LONG)) {
            FieldAttribute unloadable = TestUtils.getFieldAttribute("f", type);
            EsQueryExec source = sourceHolding(EMP_NO, unloadable);

            PhysicalPlan plan = new PushResidualToSourcePass().apply(
                new FilterExec(Source.EMPTY, source, new GreaterThan(Source.EMPTY, EMP_NO, unloadable, null)),
                contextWithThePassOn()
            );

            assertThat(type.toString(), plan, instanceOf(FilterExec.class));
        }
        for (DataType type : List.of(DataType.KEYWORD, DataType.IP, DataType.VERSION, DataType.DATETIME, DataType.BOOLEAN)) {
            FieldAttribute loadable = TestUtils.getFieldAttribute("f", type);

            PhysicalPlan plan = new PushResidualToSourcePass().apply(
                new FilterExec(Source.EMPTY, sourceHolding(EMP_NO, loadable), new GreaterThan(Source.EMPTY, EMP_NO, loadable, null)),
                contextWithThePassOn()
            );

            assertThat(type.toString(), plan, instanceOf(EsQueryExec.class));
        }
    }

    public void testANestedPredicateStaysInThePlan() {
        Expression nested = new NestedPredicate(Source.EMPTY, "items", Literal.TRUE, List.of(), List.of(), null, EsqlTestUtils.TEST_CFG);
        List<EsQueryExec.QueryBuilderAndTags> plain = List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()));

        assertThat(filtered(IndexMode.STANDARD, plain, nested), instanceOf(FilterExec.class));
        assertThat(filtered(IndexMode.STANDARD, plain, Literal.TRUE), instanceOf(EsQueryExec.class));
    }

    public void testASecondFilterIsCombinedWithTheResidualTheSourceHolds() {
        Expression first = new GreaterThan(Source.EMPTY, EMP_NO, SALARY, null);
        Expression second = new GreaterThan(Source.EMPTY, SALARY, EMP_NO, null);
        EsQueryExec holding = sourceHolding(EMP_NO, SALARY).withResidualFilter(first);

        PhysicalPlan moved = new PushResidualToSourcePass().apply(new FilterExec(Source.EMPTY, holding, second), contextWithThePassOn());

        assertThat(((EsQueryExec) moved).residualFilter(), is(Predicates.combineAnd(List.of(first, second))));
    }

    private PhysicalPlan filtered(IndexMode mode, List<EsQueryExec.QueryBuilderAndTags> queries, Expression condition) {
        EsQueryExec source = new EsQueryExec(Source.EMPTY, "test", mode, List.of(EMP_NO, SALARY), null, null, null, queries);
        return new PushResidualToSourcePass().apply(new FilterExec(Source.EMPTY, source, condition), contextWithThePassOn());
    }

    private LocalPhysicalOptimizerContext contextWithThePassOn() {
        return new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            passOn,
            FoldContext.small(),
            SearchStats.EMPTY
        );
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
