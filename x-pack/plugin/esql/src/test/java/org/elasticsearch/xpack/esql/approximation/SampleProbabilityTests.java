/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.aggregate.StdDev;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.ConfidenceInterval;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;

public class SampleProbabilityTests extends ApproximationTestCase {

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /**
     * The placeholder will always be substituted with a concrete non-null double before execution.
     * It must not be treated as nullable by optimizer rules (e.g. FoldNull, PropagateNullable).
     */
    public void testPlaceHolderIsNotNullable() {
        var placeholder = new SampleProbability.PlaceHolder(Source.EMPTY, randomInt());
        assertThat(placeholder.nullable(), equalTo(Nullability.FALSE));
    }

    /**
     * With sampling, only the placeholders are replaced by the probability, and the plan stays approximate.
     */
    public void testSubstitute() {
        LogicalPlan plan = approximationPlan("FROM test | STATS SUM(emp_no)");
        int confidenceIntervals = count(plan, ConfidenceInterval.class);
        assertThat(confidenceIntervals, greaterThan(0));
        double probability = randomDoubleBetween(1e-6, 1.0, true);

        plan = SampleProbability.substitute(plan, sampleProbability(plan), probability, false);

        assertThat(count(plan, SampleProbability.PlaceHolder.class), equalTo(0));
        assertThat(plan, hasPlan(SampledAggregate.class, withProbability(probability), withAggs(Sum.class)));
        assertThat(plan, not(hasPlan(Aggregate.class)));
        assertThat(count(plan, ConfidenceInterval.class), equalTo(confidenceIntervals));
    }

    /**
     * Without sampling, the plan becomes exact: the sampled aggregate becomes a regular aggregate, each confidence
     * interval becomes a zero-width interval around the exact value, and the bucket columns are pruned.
     */
    public void testSubstituteWithoutSampling() {
        LogicalPlan plan = approximationPlan("FROM test | STATS SUM(emp_no)");
        int confidenceIntervals = count(plan, ConfidenceInterval.class);
        assertThat(confidenceIntervals, greaterThan(0));
        assertThat(bucketColumns(plan), not(empty()));

        plan = SampleProbability.substitute(plan, sampleProbability(plan), 1.0, false);

        assertThat(count(plan, SampleProbability.PlaceHolder.class), equalTo(0));
        assertThat(plan, not(hasPlan(SampledAggregate.class)));
        assertThat(plan, hasPlan(Aggregate.class, withAggs(Sum.class)));
        assertThat(count(plan, ConfidenceInterval.class), equalTo(0));
        // The cases that computed the buckets are pruned with them, so the only ones left are the zero-width intervals
        assertThat(count(plan, Case.class), equalTo(confidenceIntervals));
        assertThat(bucketColumns(plan), empty());
    }

    /**
     * Without sampling, a sampled time-series aggregate becomes a regular time-series aggregate.
     */
    public void testSubstituteWithoutSamplingTimeSeries() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        LogicalPlan plan = approximationPlan("TS k8s | STATS SUM(RATE(network.total_bytes_in))");
        assertThat(plan, hasPlan(SampledTimeSeriesAggregate.class));

        plan = SampleProbability.substitute(plan, sampleProbability(plan), 1.0, false);

        assertThat(count(plan, SampleProbability.PlaceHolder.class), equalTo(0));
        assertThat(plan, not(hasPlan(SampledTimeSeriesAggregate.class)));
        assertThat(plan, hasPlan(TimeSeriesAggregate.class));
        assertThat(count(plan, ConfidenceInterval.class), equalTo(0));
    }

    private static Expression sampleProbability(LogicalPlan plan) {
        return plan.collect(SampledAggregate.class).getFirst().sampleProbability();
    }

    /**
     * Each fork branch gets its own probability, and only the given placeholder is substituted. A branch without sampling
     * becomes exact, and a branch with sampling stays approximate.
     */
    public void testSubstituteInForkBranch() {
        assumeTrue("needs approximation fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        LogicalPlan plan = approximationPlan(
            "FROM test | FORK (WHERE emp_no > 42 | STATS SUM(emp_no)) (WHERE emp_no <= 42 | STATS STD_DEV(emp_no))"
        );
        double probability = randomDoubleBetween(1e-6, 1.0, true);
        List<LogicalPlan> placeHolderBranches = plan.collect(MergePlan.class).getFirst().children();

        plan = SampleProbability.substitute(plan, sampleProbability(placeHolderBranches.get(0)), 1.0, true);

        assertThat(plan, hasPlan(Aggregate.class, withAggs(Sum.class)));
        assertThat(plan, not(hasPlan(SampledAggregate.class, withAggs(Sum.class))));
        assertThat(plan, hasPlan(SampledAggregate.class, withAggs(StdDev.class)));
        assertThat(count(plan, SampleProbability.PlaceHolder.class), greaterThan(0));

        plan = SampleProbability.substitute(plan, sampleProbability(placeHolderBranches.get(1)), probability, true);

        assertThat(count(plan, SampleProbability.PlaceHolder.class), equalTo(0));
        assertThat(plan, hasPlan(Aggregate.class, withAggs(Sum.class)));
        assertThat(plan, hasPlan(SampledAggregate.class, withProbability(probability), withAggs(StdDev.class)));
    }

    private static LogicalPlan approximationPlan(String query) {
        LogicalPlan plan = getLogicalPlan(query);
        return ApproximationPlan.get(
            plan,
            ApproximationVerifier.verifyPlanOrThrow(plan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
    }

    /**
     * The number of expressions of the given class in the plan.
     */
    private static int count(LogicalPlan plan, Class<? extends Expression> expressionClass) {
        List<Expression> found = new ArrayList<>();
        plan.forEachExpressionDown(expressionClass, found::add);
        return found.size();
    }

    /**
     * The names of the per-bucket columns that {@link ApproximationPlan} adds to compute the confidence intervals.
     */
    private static List<String> bucketColumns(LogicalPlan plan) {
        String bucketPart = Attribute.SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR + ApproximationPlan.BUCKET_NAME_PART
            + Attribute.SYNTHETIC_ATTRIBUTE_NAME_SEPARATOR;
        List<String> names = new ArrayList<>();
        plan.forEachExpressionDown(NamedExpression.class, named -> {
            if (named.name().contains(bucketPart)) {
                names.add(named.name());
            }
        });
        return names;
    }
}
