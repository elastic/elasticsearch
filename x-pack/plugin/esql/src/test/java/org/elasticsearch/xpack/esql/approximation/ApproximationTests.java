/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class ApproximationTests extends ApproximationTestCase {

    public void testPlans_noData() {
        // This test simulates a source count of 0.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 0, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(0));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_smallDataNoFilters() {
        // This test simulates a source count of 1_000.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 1000, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_largeDataNoFilters() {
        // This test simulates a source count of 10^9.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^9.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        // No filtering, so no more subplans.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan should have sampling with probability 10^5 / 10^9.
        assertThat(mainPlan, not(hasPlan(Aggregate.class)));
        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(Sum.class)));
    }

    /**
     * COUNT of a counter field is approximated like COUNT of any other field.
     */
    public void testPlans_countOfCounter() {
        LogicalPlan originalPlan = getLogicalPlan("FROM k8s | STATS COUNT(network.total_bytes_in)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);
        approximation.firstSubPlan();
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));

        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(CountApproximate.class)));
        List<CountApproximate> counts = new ArrayList<>();
        mainPlan.forEachExpressionDown(CountApproximate.class, counts::add);
        assertFalse(counts.isEmpty());
        for (CountApproximate count : counts) {
            assertTrue(count.toString(), count.typeResolved().resolved());
        }
    }

    public void testPlans_largeDataAfterFiltering() {
        // This test simulates a source count of 10^12, and a filtered count of 10^9.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | WHERE emp_no < 1 | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^12.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000_000L));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^12.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-8), withAggs(CountApproximate.class)));

        // Sampled-corrected filtered count of 10^9 (so actual count of 10), so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-5), withAggs(CountApproximate.class)));

        // Sampled-corrected filtered count of 10^9 (so actual count of 10_000), so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan should have sampling with probability 10^5 / 10^9.
        assertThat(mainPlan, hasPlan(Filter.class));
        assertThat(mainPlan, not(hasPlan(Aggregate.class)));
        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(Sum.class)));
    }

    public void testPlans_smallDataAfterFiltering() {
        // This test simulates a source count of 10^18, and a filtered count of 100.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | WHERE emp_no < 1 | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^18.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000_000_000_000L));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^18.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-14), withAggs(CountApproximate.class)));

        // Filtered count of 0, so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(0));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-10), withAggs(CountApproximate.class)));

        // Filtered count of 0, so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(0));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-6), withAggs(CountApproximate.class)));

        // Filtered count of 0, so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(0));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-2), withAggs(CountApproximate.class)));

        // Filtered count of 0, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(0));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, hasPlan(Filter.class));
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_smallDataBeforeFiltering() {
        // This test simulates a source count of 1_000, and a filtered count of 10.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | WHERE gender == \"X\" | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 1000, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, hasPlan(Filter.class));
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_smallDataBeforeMvExpanding() {
        // This test simulates a source count of 1_000, and an irrelevant mv_expanded count

        LogicalPlan originalPlan = getLogicalPlan("FROM test | MV_EXPAND emp_no | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(MvExpand.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 1000, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, hasPlan(MvExpand.class));
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_largeDataAfterMvExpandAndFilter() {
        // This test simulates a source count of 10^9, and an mv_expanded/filtered count of 10^12.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | MV_EXPAND emp_no | WHERE emp_no > 1 | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(MvExpand.class)));
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^9.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(MvExpand.class));
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-5), withAggs(CountApproximate.class)));

        // Sampled-corrected filtered count of 10^12, so use the minimum sample probability.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000_000L));

        // The main plan should have sampling with probability 10^5/10^9.
        assertThat(mainPlan, hasPlan(MvExpand.class));
        assertThat(mainPlan, not(hasPlan(Aggregate.class)));
        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(Sum.class)));
    }

    public void testPlans_sampleProbabilityThreshold_noFilter() {
        // This test simulates a source count of 500_000, which leads to a sample probability of 0.5,
        // which is above the threshold, so no sampling should be applied.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 500_000, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(500_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_sampleProbabilityThreshold_withFilter() {
        // This test simulates a source count of 10^12, and a filtered count of 200_000.
        // This leads to a sample probability of 0.2, which is above the threshold,
        // so no sampling should be applied.

        LogicalPlan originalPlan = getLogicalPlan("FROM test | WHERE emp_no > 1 | STATS SUM(emp_no)");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^12.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000_000L));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^12.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-8), withAggs(CountApproximate.class)));

        // Sampled filtered count of 0, so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(0));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^12.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(CountApproximate.class)));

        // Sampled filtered count of 20, which would next to a sample probability of 0.2,
        // which is above the threshold, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(20));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^12.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, hasPlan(Filter.class));
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    public void testPlans_timeSeries_smallDataNoFilters() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        // This test simulates a source count of 1_000.

        LogicalPlan originalPlan = getLogicalPlan("TS k8s | STATS SUM(RATE(network.total_bytes_in))");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count, on a regular source.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, not(hasPlan(TimeSeriesAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));
        assertThat(subplan, hasPlan(EsRelation.class, relation -> relation.indexMode() == IndexMode.STANDARD));

        // Source count of 1000, so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan shouldn't have any sampling.
        assertThat(mainPlan, not(hasPlan(SampledAggregate.class)));
        assertThat(mainPlan, not(hasPlan(SampledTimeSeriesAggregate.class)));
        assertThat(mainPlan, hasPlan(TimeSeriesAggregate.class));
        assertThat(mainPlan, hasPlan(Aggregate.class, withAggs(Sum.class)));
    }

    /**
     * The rows without any value of the aggregated metrics are filtered out before the time-series aggregate
     * (see IgnoreNullMetrics), so the rows reaching it are counted with that filter.
     */
    public void testPlans_timeSeries_largeDataSparseMetrics() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        // This test simulates a source count of 10^9, of which 10^8 rows have a value of the metric.

        LogicalPlan originalPlan = getLogicalPlan("TS k8s | STATS SUM(RATE(network.total_bytes_in))");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count, on a regular source.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, not(hasPlan(TimeSeriesAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));
        assertThat(subplan, hasPlan(EsRelation.class, relation -> relation.indexMode() == IndexMode.STANDARD));

        // Source count of 10^9. Only the rows with a value of the metric reach the time-series aggregate, so start
        // with a count plan with sampling with probability 10^4 / 10^9, that counts those rows, on a regular source.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class, filter -> filter.condition() instanceof IsNotNull));
        assertThat(subplan, not(hasPlan(TimeSeriesAggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-5), withAggs(CountApproximate.class)));
        assertThat(subplan, hasPlan(EsRelation.class, relation -> relation.indexMode() == IndexMode.STANDARD));

        // Sampled-corrected count of 10^8 (so actual count of 1000), so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(100_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(CountApproximate.class)));

        // Sampled-corrected count of 10^8 (so actual count of 10_000), so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(100_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan should sample time series in the time-series aggregate with probability 10^5 / 10^8, instead
        // of 10^5 / 10^9 when counting all source rows. The aggregate after it has the same probability, and corrects
        // for the sampling of time series.
        assertThat(mainPlan, not(hasPlan(TimeSeriesAggregate.class)));
        assertThat(mainPlan, hasPlan(SampledTimeSeriesAggregate.class, withTimeSeriesProbability(1e-3)));
        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-3), withAggs(Sum.class)));
    }

    public void testPlans_timeSeries_largeDataAfterFiltering() {
        assumeTrue("needs approximation of time series", EsqlCapabilities.Cap.APPROXIMATION_TIME_SERIES.isEnabled());
        // This test simulates a source count of 10^12, and a filtered count of 10^9.

        LogicalPlan originalPlan = getLogicalPlan("TS k8s | WHERE cluster == \"prod\" | STATS SUM(RATE(network.total_bytes_in))");
        LogicalPlan mainPlan = ApproximationPlan.get(
            originalPlan,
            ApproximationVerifier.verifyPlanOrThrow(originalPlan, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        ApproximationDriver approximation = ApproximationDriver.create(mainPlan, ApproximationSettings.DEFAULT);

        // The first subplan should be the source count.
        LogicalPlan subplan = approximation.firstSubPlan();
        assertThat(subplan, not(hasPlan(Filter.class)));
        assertThat(subplan, not(hasPlan(SampledAggregate.class)));
        assertThat(subplan, hasPlan(Aggregate.class, withAggs(Count.class)));

        // Source count of 10^12.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000_000L));
        // There's filtering, so start with a count plan with sampling with probability 10^4 / 10^12. It counts the
        // rows that reach the time-series aggregate (with a value of the metric), on a regular source.
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(Filter.class));
        assertThat(subplan, hasPlan(Filter.class, filter -> filter.condition() instanceof IsNotNull));
        assertThat(subplan, not(hasPlan(Aggregate.class)));
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-8), withAggs(CountApproximate.class)));
        assertThat(subplan, hasPlan(EsRelation.class, relation -> relation.indexMode() == IndexMode.STANDARD));

        // Sampled-corrected filtered count of 10^9 (so actual count of 10), so increase the sample probability.
        approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, hasPlan(SampledAggregate.class, withProbability(1e-5), withAggs(CountApproximate.class)));

        // Sampled-corrected filtered count of 10^9 (so actual count of 10_000), so no more subplans.
        mainPlan = approximation.newMainPlan(mainPlan, newCountResult(1_000_000_000));
        subplan = approximation.firstSubPlan();
        assertThat(subplan, nullValue());

        // The main plan should sample time series in the time-series aggregate with probability 10^5 / 10^9. The aggregate
        // after it has the same probability, and corrects for the sampling of time series.
        assertThat(mainPlan, hasPlan(Filter.class));
        assertThat(mainPlan, not(hasPlan(TimeSeriesAggregate.class)));
        assertThat(mainPlan, hasPlan(SampledTimeSeriesAggregate.class, withTimeSeriesProbability(1e-4)));
        assertThat(mainPlan, hasPlan(SampledAggregate.class, withProbability(1e-4), withAggs(Sum.class)));
    }
}
