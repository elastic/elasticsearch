/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.Build;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryAggregatedColumnsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.CarryLoadedColumnsToSource;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushResidualToSourcePass;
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

    public void testACountOverTheFilterRunsOnTheCountSourceAndKeepsTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats c = count(*)");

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
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats s = sum(emp_no)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(source(plan).residualFilter(), notNullValue());
    }

    public void testAGroupedCountKeepsTheSourceAndItsResidual() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats c = count(*) by languages");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(source(plan).residualFilter(), notNullValue());
    }

    public void testASortOverTheFilterIsNotPushedIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | sort emp_no | limit 10 | keep emp_no");

        EsQueryExec source = source(plan);
        assertThat(source.residualFilter(), notNullValue());
        assertTrue(source.sorts() == null || source.sorts().isEmpty());
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
    }

    public void testAFilterOnAComputedColumnMovesIntoTheSourceWithTheColumnsDefinition() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where emp_no > x | keep emp_no, x");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
        assertThat(carried(plan), contains("emp_no"));
        assertThat(extracted(plan), is(empty()));
        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
    }

    public void testAColumnComputedFromAnotherComputedColumnIsReplacedInTurn() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1, y = x * 2 | where emp_no > y | keep emp_no, y");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testTheConjunctsOfAFilterOnAComputedColumnSplitBetweenTheQueryAndTheResidual() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where first_name == \"foo\" and emp_no > x | keep emp_no, x");

        assertThat(source(plan).query().toString(), containsString("first_name"));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testWithoutThePragmaAFilterOnAComputedColumnStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | eval x = salary + 1 | where emp_no > x | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFilterOnAMetadataFieldMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test metadata _index, _version | where length(_index) > _version | keep emp_no");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter().toString(), is("length(_index) > _version"));
    }

    public void testAFilterOnATextFieldMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where concat(job, first_name) != last_name | keep emp_no");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter().toString(), is("concat(job, first_name) != last_name"));
    }

    public void testAFilterOnAGeoPointMovesIntoTheSource() {
        PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-airports.json"))
            .plan("from test | where st_x(location) > scalerank | keep abbrev", EsqlTestUtils.TEST_SEARCH_STATS);

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter().toString(), is("st_x(location) > scalerank"));
    }

    public void testAFilterOnFieldsOfEveryLoadableTypeMovesIntoTheSource() {
        for (String field : List.of(
            "boolean",
            "byte",
            "date",
            "date_nanos",
            "double",
            "float",
            "half_float",
            "scaled_float",
            "integer",
            "ip",
            "keyword",
            "long",
            "unsigned_long",
            "short",
            "text",
            "version",
            "wildcard"
        )) {
            String query = "from test | where mv_count(" + field + ") > integer | keep integer";
            PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
            assertFalse(query, plan.anyMatch(FilterExec.class::isInstance));
            assertThat(query, source(plan).residualFilter(), notNullValue());
        }
    }

    public void testAFullTextFunctionBesideAResidualInAnOrMovesIntoTheSource() {
        for (String where : List.of(
            "match(first_name, \"foo\") or emp_no > salary",
            "first_name : \"foo\" or emp_no > salary",
            "match_phrase(first_name, \"foo\") or emp_no > salary",
            "qstr(\"first_name: foo\") or emp_no > salary",
            "kql(\"first_name: foo\") or emp_no > salary"
        )) {
            PhysicalPlan plan = withPass.plan("from test | where " + where + " | keep emp_no");
            assertFalse(where, plan.anyMatch(FilterExec.class::isInstance));
            assertTrue(where, source(plan).residualFilter().anyMatch(FullTextFunction.class::isInstance));
        }
    }

    public void testAFullTextFunctionOverAFieldThatIsNotIndexedStaysInThePlan() {
        SearchStats notIndexed = new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean isIndexed(FieldAttribute.FieldName field) {
                return field.string().equals("first_name") == false;
            }
        };
        PhysicalPlan plan = withPass.plan("from test | where match(first_name, \"foo\") or emp_no > salary | keep emp_no", notIndexed);

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFullTextFunctionThatSearchesTheValuesOfARowStaysInThePlan() {
        PhysicalPlan plan = withPass.plan(
            "from test | eval n = concat(first_name, last_name) | where match(n, \"foo\") or emp_no > salary | keep emp_no"
        );

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAScoreOrKnnBesideAResidualStaysInThePlan() {
        for (String pipeline : List.of(
            "eval s = score(match(text, \"foo\")) | where s > 1.0 or integer > long",
            "where knn(dense_vector, [0, 1, 2]) or integer > long"
        )) {
            PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
                .plan("from test | " + pipeline + " | keep integer", EsqlTestUtils.TEST_SEARCH_STATS);
            assertTrue(pipeline, plan.anyMatch(FilterExec.class::isInstance));
            assertThat(pipeline, source(plan).residualFilter(), nullValue());
        }
    }

    public void testAColumnSomeIndicesMayNotMapOrOfAnUnsupportedTypeKeepsTheFilterInThePlan() {
        for (FieldAttribute field : List.of(
            new FieldAttribute(Source.EMPTY, "unmapped", new PotentiallyUnmappedKeywordEsField("unmapped")),
            new FieldAttribute(Source.EMPTY, "unsupported", new UnsupportedEsField("unsupported", List.of("x")))
        )) {
            FilterExec filter = new FilterExec(Source.EMPTY, sourceHolding(field), new IsNotNull(Source.EMPTY, field));

            assertThat(field.name(), new PushResidualToSourcePass().apply(filter, contextWithThePassOn()), is(filter));
        }
    }

    public void testARelationColumnIsReplacedByItsValueAndNeverLoaded() {
        PhysicalPlan plan = withPass.plan("from test metadata _class, _name | where _class == \"index\" and emp_no > salary | keep emp_no");

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testARelationColumnTheFilterReadsDirectlyKeepsTheFilterInThePlan() {
        for (String name : List.of(MetadataAttribute.RELATION_CLASS, MetadataAttribute.RELATION_NAME)) {
            MetadataAttribute relation = new MetadataAttribute(Source.EMPTY, name, DataType.KEYWORD, false);
            FilterExec filter = new FilterExec(Source.EMPTY, sourceHolding(relation), new IsNotNull(Source.EMPTY, relation));

            assertThat(name, new PushResidualToSourcePass().apply(filter, contextWithThePassOn()), is(filter));
        }
    }

    public void testAFunctionTheFieldLoadComputesKeepsTheFilterInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where length(first_name) > salary | keep emp_no");

        assertTrue(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAMetadataColumnALoaderReadsMovesIntoTheSourceButScoresDoNot() {
        MetadataAttribute id = new MetadataAttribute(Source.EMPTY, "_id", DataType.KEYWORD, false);
        MetadataAttribute score = new MetadataAttribute(Source.EMPTY, MetadataAttribute.SCORE, DataType.DOUBLE, false);
        FilterExec onId = new FilterExec(Source.EMPTY, sourceHolding(id), new IsNotNull(Source.EMPTY, id));
        FilterExec onScore = new FilterExec(Source.EMPTY, sourceHolding(score), new IsNotNull(Source.EMPTY, score));

        assertThat(new PushResidualToSourcePass().apply(onId, contextWithThePassOn()), instanceOf(EsQueryExec.class));
        assertThat(new PushResidualToSourcePass().apply(onScore, contextWithThePassOn()), is(onScore));
    }

    public void testInASnapshotBuildThePassIsOnWithoutThePragma() {
        assumeTrue("the pass is on by default only in snapshot builds", Build.current().isSnapshot());
        Configuration defaults = EsqlTestUtils.configuration(QueryPragmas.EMPTY);
        PhysicalPlan plan = new TestPlannerOptimizer(defaults, makeAnalyzer("mapping-basic.json")).plan(
            "from test | where emp_no > salary | keep emp_no"
        );

        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(source(plan).residualFilter(), notNullValue());
    }

    public void testWithThePragmaOnAFilterLuceneRunsEntirelyKeepsTheSortAndLimitInTheSource() {
        String query = "from test | where emp_no > 10 | sort emp_no | limit 5 | keep emp_no";
        PhysicalPlan on = withPass.plan(query);

        assertThat(shape(on), equalTo(shape(plannerOptimizer.plan(query))));
        EsQueryExec source = source(on);
        assertThat(source.sorts(), hasSize(1));
        assertThat(source.limit().fold(FoldContext.small()), is(5));
        assertThat(source.runsPass(), is(false));
    }

    public void testWithThePragmaOnAFilterLuceneRunsEntirelyKeepsTheLimitInTheSource() {
        String query = "from test | where emp_no > 10 | limit 5 | keep emp_no";
        PhysicalPlan on = withPass.plan(query);

        assertThat(shape(on), equalTo(shape(plannerOptimizer.plan(query))));
        assertThat(source(on).limit().fold(FoldContext.small()), is(5));
        assertThat(source(on).runsPass(), is(false));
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
        PhysicalPlan plan = withPass.plan("from test | where NOT (concat(first_name, last_name) == job) | keep emp_no");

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
        PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where NOT mv_in_range(double, 1.0, 2.0) | keep integer", singleValueStats());

        assertThat(source(plan).query(), nullValue());
        assertThat(source(plan).residualFilter().toString(), is("NOT mv_in_range(double, 1.0, 2.0)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testARecheckTranslationKeepsItsRangeInTheQueryAndRechecksInTheResidual() {
        PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where mv_in_range(double, 1.0, 2.0) | keep integer", singleValueStats());

        assertThat(source(plan).query().toString(), containsString("range"));
        assertThat(source(plan).residualFilter().toString(), is("mv_in_range(double, 1.0, 2.0)"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    public void testANegatedExactRangeTranslationIsEntirelyNative() {
        PhysicalPlan plan = withPass.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where NOT mv_in_range(integer, 1, 2) | keep integer", singleValueStats());

        assertThat(source(plan).query().toString(), containsString("must_not"));
        assertThat(source(plan).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
    }

    private static LocalPhysicalOptimizerContext contextWithThePassOn() {
        return new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("source_pass", true).build())),
            FoldContext.small(),
            EsqlTestUtils.TEST_SEARCH_STATS
        );
    }

    private static SearchStats singleValueStats() {
        return new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean isSingleValue(FieldAttribute.FieldName field) {
                return true;
            }
        };
    }

    public void testAnEvalOverFieldsMovesIntoTheSourceAsAComputedColumn() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).output().stream().map(Attribute::name).toList(), hasItem("x"));
    }

    public void testTheComputedColumnsComeAfterTheCarriedColumns() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x), m = max(emp_no), t = sum(salary)"
        );

        List<String> output = source(plan).output().stream().map(Attribute::name).toList();
        assertThat(output.subList(output.size() - 3, output.size()), containsInAnyOrder("emp_no", "salary", "x"));
        assertThat(output.get(output.size() - 1), is("x"));
        assertThat(carried(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testFieldsOnlyTheEvalReadsAreNotExtractedAfterTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), is(empty()));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAFieldTheEvalReadsAndTheFilterDoesNotIsReadByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = languages + 1 | stats s = sum(x)");

        assertThat(computed(plan), contains("x"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAFieldOnlyTheEvalReadsAndTheQueryKeepsIsCarriedByTheSource() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | eval x = languages + 1 | stats s = sum(x), m = max(languages)"
        );

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAnUngroupedAggregationOfFieldsTheFilterDoesNotReadHasThemCarriedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats s = sum(languages), m = max(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(carried(plan), contains("languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAnAggregationOverAnEvalAndAFieldHasBothSuppliedByTheSource() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x), m = max(languages)"
        );

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
    }

    public void testAGroupedAggregationHasItsKeyAndItsFieldsCarriedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats s = sum(languages) by first_name");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(carried(plan), containsInAnyOrder("first_name", "languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAGroupingByAComputedColumnIsSuppliedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval g = emp_no / 10 | stats s = sum(salary) by g");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("g"));
        assertThat(carried(plan), contains("salary"));
    }

    public void testAGroupingByAFieldTheSourceCannotLoadKeepsItsFieldExtraction() {
        for (FieldAttribute field : fieldsTheSourceCannotLoad()) {
            AggregateExec aggregate = aggregateOverAnExtraction(field, List.of(field));

            assertThat(field.name(), new CarryAggregatedColumnsToSource().apply(aggregate, contextWithThePassOn()), is(aggregate));
        }
    }

    public void testAGroupingByACategorizeAliasKeepsItsFieldExtraction() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats c = count(*) by category = categorize(first_name)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testAnAggregationOverAFieldTheSourceCannotLoadKeepsItsFieldExtraction() {
        for (FieldAttribute field : fieldsTheSourceCannotLoad()) {
            AggregateExec aggregate = aggregateOverAnExtraction(field, List.of());

            assertThat(field.name(), new CarryAggregatedColumnsToSource().apply(aggregate, contextWithThePassOn()), is(aggregate));
        }
    }

    public void testWithoutAResidualAnAggregationKeepsItsFieldExtraction() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > 10 | stats s = sum(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
        assertThat(carried(plan), is(empty()));
    }

    public void testWithoutThePragmaAnAggregationKeepsItsFieldExtraction() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | stats s = sum(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
    }

    public void testAnAggregationOverAFilterFreeEvalAndAFieldIsSuppliedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + salary | stats s = sum(x), m = max(languages)");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(source(plan).runsPass(), is(true));
        assertThat(source(plan).residualFilter(), is(nullValue()));
        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertFalse(plan.anyMatch(FieldExtractExec.class::isInstance));
    }

    public void testAGroupedAggregationOverAFilterFreeEvalIsSuppliedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | eval g = emp_no / 10 | stats s = sum(salary) by g");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(EsQueryExec.class));
        assertThat(computed(plan), contains("g"));
        assertThat(carried(plan), contains("salary"));
    }

    public void testAnAggregationDoesNotStartAPassWhenNothingElseDoes() {
        PhysicalPlan plan = withPass.plan("from test | stats s = sum(languages) by first_name");

        assertThat(aggregateOverTheSource(plan).child(), instanceOf(FieldExtractExec.class));
        assertThat(source(plan).runsPass(), is(false));
    }

    public void testSeveralAliasesOverFieldsMoveTogether() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | eval x = emp_no + 1, y = salary * 2 | stats sx = sum(x), sy = sum(y)"
        );

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x", "y"));
    }

    public void testAnEvalWhoseAliasReadsAnotherAliasStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = emp_no + 1, y = x * 2 | stats sy = sum(y)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalOverAFieldTheSourceCannotLoadStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = length(gender) | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalThatFieldExtractionRunsAsABlockLoaderFunctionIsNotComputedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = length(first_name) | stats s = sum(x)");

        assertThat(computed(plan), is(empty()));
    }

    public void testAFilterFreeEvalMovesIntoTheSourceAndStartsAPass() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + salary | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).residualFilter(), nullValue());
        assertTrue(source(plan).runsPass());
    }

    public void testAFilterFreeEvalWhoseFilterLuceneRunsMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > 10 | eval x = emp_no + 1 | stats s = sum(x)");

        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(source(plan).residualFilter(), nullValue());
    }

    public void testAFieldOnlyAFilterFreeEvalAndTheStatsReadIsCarriedByTheSource() {
        PhysicalPlan plan = withPass.plan("from test | eval x = languages + 1 | stats s = sum(x), m = max(languages)");

        assertThat(computed(plan), contains("x"));
        assertThat(carried(plan), contains("languages"));
        assertThat(extracted(plan), is(empty()));
    }

    public void testAFilterFreeEvalBelowATopNMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + salary | sort x | limit 10 | keep x");

        assertThat(computed(plan), contains("x"));
        assertTrue(plan.anyMatch(TopNExec.class::isInstance));
    }

    public void testAFilterFreeEvalWithNeitherAStatsNorATopNFollowingItStaysAboveTheLimit() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + 1 | keep x");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalWhoseAliasReadsAnotherAliasStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + 1, y = x * 2 | stats sy = sum(y)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalOverAFieldTheSourceCannotLoadStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | eval x = length(gender) | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalAboveASortStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | sort emp_no | limit 10 | eval x = salary + 1 | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterFreeEvalOverASourceThatScoresStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test metadata _score | eval x = emp_no + 1 | stats s = sum(x), m = max(_score)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testWithoutThePragmaAFilterFreeEvalStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | eval x = emp_no + salary | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertFalse(source(plan).runsPass());
    }

    public void testAFilterOverAFilterFreeComputedColumnIsInlinedAndTheEvalMovesIn() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where emp_no > x | stats s = sum(emp_no)");

        assertThat(computed(plan), contains("x"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testACountAboveAFilterFreeEvalKeepsTheNativeCount() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + 1 | stats c = count(*)");

        List<EsStatsQueryExec> stats = plan.collect(EsStatsQueryExec.class);
        assertThat(stats, hasSize(1));
        assertThat(stats.get(0).residualFilter(), nullValue());
        assertFalse(plan.anyMatch(EsQueryExec.class::isInstance));
        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
    }

    public void testACountBesideAnAggregateOverAFilterFreeEvalCountsInTheRowSource() {
        PhysicalPlan plan = withPass.plan("from test | eval x = emp_no + 1 | stats c = count(*), s = sum(x)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
    }

    public void testWithoutThePragmaAnEvalStaysInThePlan() {
        PhysicalPlan plan = plannerOptimizer.plan("from test | where emp_no > salary | eval x = emp_no + salary | stats s = sum(x)");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAboveALimitStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | limit 10 | eval x = emp_no + salary | stats s = sum(x)");

        assertThat(source(plan).limit(), notNullValue());
        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAboveASortStaysInThePlan() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | sort emp_no | limit 10 | eval x = salary + 1 | stats s = sum(x)"
        );

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testACountAboveAFilterOnAComputedColumnCountsInTheSourceWithTheInlinedFilter() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where emp_no > x | stats c = count(*)");

        List<EsStatsQueryExec> stats = plan.collect(EsStatsQueryExec.class);
        assertThat(stats, hasSize(1));
        assertThat(
            stats.get(0).residualFilter().references().stream().map(Attribute::name).toList(),
            containsInAnyOrder("emp_no", "salary")
        );
        assertFalse(plan.anyMatch(EsQueryExec.class::isInstance));
        assertFalse(plan.anyMatch(EvalExec.class::isInstance));
    }

    public void testACountBesideAnAggregateOverAFilteredComputedColumnCountsInTheRowSource() {
        PhysicalPlan plan = withPass.plan("from test | eval x = salary + 1 | where emp_no > x | stats c = count(*), s = sum(x)");

        assertFalse(plan.anyMatch(EsStatsQueryExec.class::isInstance));
        assertThat(computed(plan), contains("x"));
        assertThat(residualReads(plan), containsInAnyOrder("emp_no", "salary"));
    }

    public void testAFilterOverAComputedColumnJoinsTheResidualAndTheEvalMovesIn() {
        PhysicalPlan plan = withPass.plan(
            "from test | where emp_no > salary | eval x = salary + 1 | where emp_no > x | stats s = sum(emp_no)"
        );

        assertThat(computed(plan), contains("x"));
        assertFalse(plan.anyMatch(FilterExec.class::isInstance));
        List<Expression> conjuncts = Predicates.splitAnd(source(plan).residualFilter());
        assertThat(conjuncts, hasSize(2));
        assertThat(conjuncts.get(1).references().stream().map(Attribute::name).toList(), containsInAnyOrder("emp_no", "salary"));
    }

    public void testAnEvalThatReadsAMetadataFieldStaysInThePlan() {
        PhysicalPlan plan = withPass.plan(
            "from test metadata _index | where emp_no > salary | eval x = concat(_index, \"a\") | stats m = max(x)"
        );

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalAfterAnAggregationStaysInThePlan() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | stats s = sum(salary) | eval x = s + 1");

        assertTrue(plan.anyMatch(EvalExec.class::isInstance));
        assertThat(computed(plan), is(empty()));
    }

    public void testAnEvalBelowATopNMovesIntoTheSource() {
        PhysicalPlan plan = withPass.plan("from test | where emp_no > salary | eval x = emp_no + salary | sort x | limit 10 | keep x");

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

    private static List<FieldAttribute> fieldsTheSourceCannotLoad() {
        return List.of(
            new FieldAttribute(Source.EMPTY, "unmapped", new PotentiallyUnmappedKeywordEsField("unmapped")),
            new FieldAttribute(Source.EMPTY, "unsupported", new UnsupportedEsField("unsupported", List.of("x")))
        );
    }

    private static AggregateExec aggregateOverAnExtraction(FieldAttribute field, List<Attribute> groupings) {
        FieldExtractExec extract = new FieldExtractExec(
            Source.EMPTY,
            sourceHolding().withPass(),
            List.of(field),
            MappedFieldType.FieldExtractPreference.NONE
        );
        return new AggregateExec(
            Source.EMPTY,
            extract,
            groupings,
            List.of(new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, field))),
            AggregatorMode.SINGLE,
            List.of(),
            null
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

    private static List<String> residualReads(PhysicalPlan plan) {
        return source(plan).residualFilter().references().stream().map(Attribute::name).toList();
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
