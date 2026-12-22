/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.StdDev;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledTimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class ReplaceSampledStatsBySampleAndStatsTests extends ESTestCase {

    public void testReplace_count_initialMode() {
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(count), List.of(), AggregatorMode.INITIAL, 0.5);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        // COUNT and its bucket must be sample-corrected.
        assertThat(eval.fields(), hasSize(2));
        AggregateExec aggExec = assertAggregate(eval.child(), sampledAgg);
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), instanceOf(EsQueryExec.class));
    }

    public void testReplace_countAndStddev_initialMode() {
        FieldAttribute empNo = fieldAttribute("emp_no", DataType.INTEGER);
        Alias count = countApproximateAlias(empNo);
        Alias stddev = new Alias(Source.EMPTY, "stddev", new StdDev(Source.EMPTY, empNo));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(count, stddev), List.of(), AggregatorMode.INITIAL, 0.3);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        // COUNT and its bucket must be sample-corrected.
        assertThat(eval.fields(), hasSize(2));
        AggregateExec aggExec = assertAggregate(eval.child(), sampledAgg);
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
    }

    public void testReplace_countAndSum_initialMode() {
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        FieldAttribute salary = fieldAttribute("salary", DataType.INTEGER);
        Alias sum = new Alias(Source.EMPTY, "sum", new Sum(Source.EMPTY, salary));
        FieldAttribute dept = fieldAttribute("dept", DataType.KEYWORD);
        EvalExec evalExec = new EvalExec(
            Source.EMPTY,
            esQueryExec(),
            List.of(new Alias(Source.EMPTY, "x", new Literal(Source.EMPTY, 1, DataType.INTEGER)))
        );
        SampledAggregateExec sampledAgg = sampledAggregate(evalExec, List.of(count, sum), List.of(dept), AggregatorMode.INITIAL, 0.5);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        // COUNT and SUM and their buckets must be sample-corrected.
        assertThat(eval.fields(), hasSize(4));
        AggregateExec aggExec = assertAggregate(eval.child(), sampledAgg);
        assertThat(aggExec.child(), instanceOf(EvalExec.class));
        EvalExec resultEval = (EvalExec) aggExec.child();
        assertThat(resultEval.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) resultEval.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), instanceOf(EsQueryExec.class));
    }

    public void testReplace_stdDev_initialMode() {
        FieldAttribute empNo = fieldAttribute("emp_no", DataType.INTEGER);
        Alias stddev = new Alias(Source.EMPTY, "stddev", new StdDev(Source.EMPTY, empNo));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(stddev), List.of(), AggregatorMode.INITIAL, 0.3);

        PhysicalPlan result = applyRule(sampledAgg);

        AggregateExec aggExec = assertAggregate(result, sampledAgg);
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
    }

    public void testReplace_count_singleMode() {
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(count), List.of(), AggregatorMode.SINGLE, 0.5);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        assertThat(eval.fields(), hasSize(2));
        assertThat(eval.child(), instanceOf(AggregateExec.class));
        AggregateExec aggExec = (AggregateExec) eval.child();
        assertThat(aggExec.getMode(), is(AggregatorMode.SINGLE));
        assertThat(aggExec.groupings(), is(sampledAgg.groupings()));
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), instanceOf(EsQueryExec.class));
    }

    public void testReplace_countAndStddev_singleMode() {
        FieldAttribute empNo = fieldAttribute("emp_no", DataType.INTEGER);
        Alias count = countApproximateAlias(empNo);
        Alias stddev = new Alias(Source.EMPTY, "stddev", new StdDev(Source.EMPTY, empNo));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(count, stddev), List.of(), AggregatorMode.SINGLE, 0.3);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        // Only COUNT and its bucket need correction; STDDEV and its bucket do not.
        assertThat(eval.fields(), hasSize(2));
        assertThat(eval.child(), instanceOf(AggregateExec.class));
        AggregateExec aggExec = (AggregateExec) eval.child();
        assertThat(aggExec.getMode(), is(AggregatorMode.SINGLE));
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), instanceOf(EsQueryExec.class));
    }

    public void testReplace_stdDev_singleMode() {
        FieldAttribute empNo = fieldAttribute("emp_no", DataType.INTEGER);
        Alias stddev = new Alias(Source.EMPTY, "stddev", new StdDev(Source.EMPTY, empNo));
        SampledAggregateExec sampledAgg = sampledAggregate(esQueryExec(), List.of(stddev), List.of(), AggregatorMode.SINGLE, 0.3);

        PhysicalPlan result = applyRule(sampledAgg);

        // No sample correction needed for STDDEV, so no Project/Eval wrapper.
        AggregateExec aggExec = assertAggregate(result, sampledAgg);
        assertThat(aggExec.child(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) aggExec.child();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), instanceOf(EsQueryExec.class));
    }

    public void testReplace_join_initialMode() {
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        EsQueryExec left = esQueryExec();
        EsQueryExec right = esQueryExec();
        LookupJoinExec lookupJoin = lookupJoinExec(left, right);
        SampledAggregateExec sampledAgg = sampledAggregate(lookupJoin, List.of(count), List.of(), AggregatorMode.INITIAL, 0.5);

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result, instanceOf(ProjectExec.class));
        ProjectExec project = (ProjectExec) result;
        assertThat(project.child(), instanceOf(EvalExec.class));
        EvalExec eval = (EvalExec) project.child();
        // COUNT and its bucket must be sample-corrected.
        assertThat(eval.fields(), hasSize(2));
        AggregateExec aggExec = assertAggregate(eval.child(), sampledAgg);
        assertThat(aggExec.child(), instanceOf(LookupJoinExec.class));
        LookupJoinExec lookupJoinExec = (LookupJoinExec) aggExec.child();
        assertThat(lookupJoinExec.left(), instanceOf(SampleExec.class));
        SampleExec sampleExec = (SampleExec) lookupJoinExec.left();
        assertThat(sampleExec.probability(), is(sampledAgg.sampleProbability()));
        assertThat(sampleExec.child(), equalTo(left));
        assertThat(lookupJoinExec.right(), equalTo(right));
    }

    public void testReplace_timeSeries_samplesTimeSeriesInFragment() {
        // The aggregate after a sampled time-series aggregate, which runs FINAL on the coordinator and continues in
        // a fragment on the data nodes. Both parts are sampled time-series aggregates.
        MetadataAttribute tsid = tsid();
        EsRelation relation = EsqlTestUtils.relation(IndexMode.TIME_SERIES).withAttributes(List.of(tsid));
        Expression probability = Literal.fromDouble(Source.EMPTY, 0.25);
        long seed = randomLong();
        SampledTimeSeriesAggregate fragmentAggregate = new SampledTimeSeriesAggregate(
            Source.EMPTY,
            new Filter(Source.EMPTY, relation, Literal.TRUE),
            List.of(tsid),
            List.of(tsid),
            null,
            fieldAttribute("@timestamp", DataType.DATETIME),
            TimeSeriesAggregate.Origin.TS_COMMAND,
            probability,
            randomLong(),
            false
        );
        SampledTimeSeriesAggregateExec timeSeriesAggregate = sampledTimeSeriesAggregateExec(
            new ExchangeExec(Source.EMPTY, new FragmentExec(fragmentAggregate)),
            tsid,
            probability,
            randomLong()
        );
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        SampledAggregateExec sampledAgg = sampledAggregate(
            timeSeriesAggregate,
            List.of(count),
            List.of(),
            AggregatorMode.SINGLE,
            0.25,
            seed
        );

        PhysicalPlan result = applyRule(sampledAgg);

        // The sampled time-series aggregates are replaced by regular ones.
        assertThat(result.anyMatch(SampledTimeSeriesAggregateExec.class::isInstance), is(false));
        TimeSeriesAggregateExec timeSeriesAggregateResult = result.collect(TimeSeriesAggregateExec.class).getFirst();
        assertThat(
            timeSeriesAggregateResult,
            equalTo(timeSeriesAggregate.withoutSampling().replaceChild(timeSeriesAggregateResult.child()))
        );
        FragmentExec fragment = result.collect(FragmentExec.class).getFirst();
        assertThat(fragment.fragment().getClass(), equalTo(TimeSeriesAggregate.class));

        // Whole time series are sampled at the source, instead of rows.
        assertThat(result.anyMatch(SampleExec.class::isInstance), is(false));
        assertThat(fragment.fragment().anyMatch(Sample.class::isInstance), is(false));
        Filter userFilter = (Filter) ((TimeSeriesAggregate) fragment.fragment()).child();
        assertThat(userFilter.child(), instanceOf(Filter.class));
        Filter sampleFilter = (Filter) userFilter.child();
        assertThat(sampleFilter.child(), equalTo(relation));
        assertTimeSeriesSample(sampleFilter.condition(), tsid, probability, seed);

        // The aggregate corrects for the sampling of time series.
        assertCorrectedWith(result, probability);
    }

    public void testReplace_timeSeries_samplesTimeSeriesWithoutFragment() {
        // In a physical plan, like on a data node, the source doesn't output _tsid yet. The time series are still
        // sampled at the source, by the _tsid the time-series aggregate groups by, which is extracted later.
        MetadataAttribute tsid = tsid();
        EsQueryExec source = new EsQueryExec(Source.EMPTY, "test", IndexMode.TIME_SERIES, List.of(), null, null, null, List.of());
        Expression probability = Literal.fromDouble(Source.EMPTY, 0.25);
        long seed = randomLong();
        SampledTimeSeriesAggregateExec timeSeriesAggregate = sampledTimeSeriesAggregateExec(
            new EvalExec(Source.EMPTY, source, List.of()),
            tsid,
            probability,
            randomLong()
        );
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        SampledAggregateExec sampledAgg = sampledAggregate(
            timeSeriesAggregate,
            List.of(count),
            List.of(),
            AggregatorMode.SINGLE,
            0.25,
            seed
        );

        PhysicalPlan result = applyRule(sampledAgg);

        assertThat(result.anyMatch(SampledTimeSeriesAggregateExec.class::isInstance), is(false));
        assertThat(result.anyMatch(SampleExec.class::isInstance), is(false));
        FilterExec sampleFilter = result.collect(FilterExec.class).getFirst();
        assertThat(sampleFilter.child(), equalTo(source));
        assertTimeSeriesSample(sampleFilter.condition(), tsid, probability, seed);
        assertCorrectedWith(result, probability);
    }

    public void testReplace_timeSeries_rejectsUnsampledTimeSeriesAggregate() {
        // A time-series aggregate below a sampled aggregate is always a SampledTimeSeriesAggregateExec. Sampling rows
        // below a regular one would change the value of each time series, so a regular one is a planning bug.
        TimeSeriesAggregateExec timeSeriesAggregate = new TimeSeriesAggregateExec(
            Source.EMPTY,
            esQueryExec(),
            List.of(tsid()),
            List.of(tsid()),
            AggregatorMode.FINAL,
            List.of(),
            null,
            null
        );
        Alias count = countApproximateAlias(Literal.keyword(Source.EMPTY, "*"));
        SampledAggregateExec sampledAgg = sampledAggregate(timeSeriesAggregate, List.of(count), List.of(), AggregatorMode.SINGLE, 0.5);

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> applyRule(sampledAgg));
        assertThat(e.getMessage(), equalTo("time-series aggregate isn't sampled"));
    }

    private static MetadataAttribute tsid() {
        return new MetadataAttribute(Source.EMPTY, MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, false);
    }

    private static void assertTimeSeriesSample(Expression condition, MetadataAttribute tsid, Expression probability, long seed) {
        // TSID_HASH(_tsid, seed) < probability
        assertThat(condition, instanceOf(LessThan.class));
        LessThan lessThan = (LessThan) condition;
        assertThat(lessThan.right(), is(probability));
        assertThat(lessThan.left(), instanceOf(TsidHash.class));
        TsidHash hash = (TsidHash) lessThan.left();
        assertThat(hash.tsid(), equalTo(tsid));
        // The seed of the sampled aggregate, which is picked once on the coordinator, so that all nodes keep
        // the same time series.
        assertThat(hash.seed(), is(Literal.fromLong(Source.EMPTY, seed)));
    }

    /**
     * Asserts that the COUNT, the first aggregate, is corrected with the given sample probability.
     */
    private static void assertCorrectedWith(PhysicalPlan result, Expression probability) {
        assertThat(result, instanceOf(ProjectExec.class));
        EvalExec eval = (EvalExec) ((ProjectExec) result).child();
        assertThat(eval.fields().getFirst().child().anyMatch(probability::equals), is(true));
    }

    private static SampledTimeSeriesAggregateExec sampledTimeSeriesAggregateExec(
        PhysicalPlan child,
        MetadataAttribute tsid,
        Expression probability,
        long seed
    ) {
        return new SampledTimeSeriesAggregateExec(
            Source.EMPTY,
            child,
            List.of(tsid),
            List.of(tsid),
            AggregatorMode.FINAL,
            List.of(),
            null,
            null,
            probability,
            seed
        );
    }

    private static PhysicalPlan applyRule(SampledAggregateExec sampledAgg) {
        return new ReplaceSampledStatsBySampleAndStats(() -> {}).apply(sampledAgg);
    }

    private static AggregateExec assertAggregate(PhysicalPlan plan, SampledAggregateExec sampledAgg) {
        assertThat(plan, instanceOf(AggregateExec.class));
        AggregateExec aggExec = (AggregateExec) plan;
        assertThat(aggExec.aggregates(), is(sampledAgg.aggregates()));
        assertThat(aggExec.groupings(), is(sampledAgg.groupings()));
        assertThat(aggExec.getMode(), is(sampledAgg.getMode()));
        assertThat(aggExec.intermediateAttributes(), hasSize(sampledAgg.intermediateAttributes().size()));
        for (int i = 0; i < aggExec.intermediateAttributes().size(); i++) {
            assertThat(aggExec.intermediateAttributes().get(i).children(), is(sampledAgg.intermediateAttributes().get(i).children()));
        }
        return aggExec;
    }

    private static SampledAggregateExec sampledAggregate(
        PhysicalPlan child,
        List<? extends NamedExpression> originalAggregates,
        List<? extends Expression> groupings,
        AggregatorMode mode,
        double probability
    ) {
        return sampledAggregate(child, originalAggregates, groupings, mode, probability, randomLong());
    }

    private static SampledAggregateExec sampledAggregate(
        PhysicalPlan child,
        List<? extends NamedExpression> originalAggregates,
        List<? extends Expression> groupings,
        AggregatorMode mode,
        double probability,
        long seed
    ) {
        List<NamedExpression> allAggregates = withBuckets(originalAggregates);
        return new SampledAggregateExec(
            Source.EMPTY,
            child,
            groupings,
            allAggregates,
            originalAggregates,
            new Literal(Source.EMPTY, probability, DataType.DOUBLE),
            seed,
            mode,
            AbstractPhysicalOperationProviders.intermediateAttributes(allAggregates, groupings),
            AbstractPhysicalOperationProviders.intermediateAttributes(originalAggregates, groupings),
            null
        );
    }

    /**
     * Returns the original aggregates, followed by a bucket aggregate for each of them.
     */
    private static List<NamedExpression> withBuckets(List<? extends NamedExpression> originalAggregates) {
        List<NamedExpression> allAggregates = new ArrayList<>(originalAggregates);
        for (NamedExpression agg : originalAggregates) {
            allAggregates.add(
                new Alias(
                    Source.EMPTY,
                    agg.name() + "_bucket",
                    ((AggregateFunction) agg.children().getFirst()).withFilter(new Equals(Source.EMPTY, Literal.TRUE, Literal.TRUE))
                )
            );
        }
        return allAggregates;
    }

    private static EsQueryExec esQueryExec() {
        return new EsQueryExec(Source.EMPTY, "test", IndexMode.STANDARD, List.of(), null, null, null, List.of());
    }

    private static LookupJoinExec lookupJoinExec(PhysicalPlan left, PhysicalPlan right) {
        return new LookupJoinExec(Source.EMPTY, left, right, List.of(), List.of(), List.of(), null);
    }

    private static Alias countApproximateAlias(Expression field) {
        return new Alias(Source.EMPTY, "count", new CountApproximate(Source.EMPTY, field));
    }

    private static FieldAttribute fieldAttribute(String name, DataType type) {
        return new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            name,
            new EsField(name, type, new HashMap<>(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }
}
