/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Length;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;

import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * The aggregates of a {@code TS} {@code STATS} can read its groupings, next to an aggregate function and inside one. The optimizer
 * checks that every plan here only reads columns that its input has, which is what used to fail.
 */
public class TimeSeriesGroupingInAggregatesTests extends AbstractLogicalPlanOptimizerTests {

    public TimeSeriesGroupingInAggregatesTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * The dimension does not exist between the two passes, so the expression has to be evaluated above {@link UnpackDims}.
     */
    public void testDimensionIsReadAfterUnpacking() {
        LogicalPlan plan = planStats("m = max(rate(network.total_cost)) + LENGTH(pod) BY pod");

        assertOutput(plan, "m", "pod");
        List<Eval> evals = plan.collect(Eval.class)
            .stream()
            .filter(eval -> eval.fields().stream().anyMatch(field -> field.anyMatch(Length.class::isInstance)))
            .toList();
        assertThat(evals, hasSize(1));
        assertThat(evals.getFirst().collect(UnpackDims.class), hasSize(1));
        assertThat(evals.getFirst().fields().stream().map(Alias::name).toList(), equalTo(List.of("m")));
    }

    public void testDimensionNextToDefaultTimeSeriesAggregation() {
        assertOutput(planStats("m = max(network.cost) + LENGTH(pod) BY pod"), "m", "pod");
    }

    public void testRenamedDimension() {
        assertOutput(planStats("m = max(rate(network.total_cost)) + LENGTH(p) BY p = pod"), "m", "p");
    }

    /**
     * The dimension is only packed once, but both names have to be readable.
     */
    public void testDimensionGroupedUnderTwoNames() {
        assertOutput(planStats("m = CONCAT(x, y), n = max(network.cost) BY x = pod, y = pod"), "m", "n", "x", "y");
    }

    public void testExpressionOverDimension() {
        assertOutput(planStats("m = max(rate(network.total_cost)) + LENGTH(p) BY p = TO_UPPER(pod)"), "m", "p");
    }

    public void testNonDimension() {
        assertOutput(planStats("m = max(rate(network.total_cost)) + LENGTH(event) BY event"), "m", "event");
    }

    public void testTimeBucket() {
        String bucket = randomFrom("TBUCKET(1h)", "BUCKET(@timestamp, 1h)", "DATE_TRUNC(1h, @timestamp)");
        assertOutput(planStats("m = max(rate(network.total_cost)) + b::long BY b = " + bucket), "m", "b");
    }

    public void testAllKindsOfGroupingsTogether() {
        LogicalPlan plan = planStats(
            "m = max(rate(network.total_cost)) + LENGTH(pod) + LENGTH(event) + LENGTH(c) + b::long, n = avg(network.cost) "
                + "BY pod, event, c = TO_UPPER(cluster), b = TBUCKET(1h)"
        );
        assertOutput(plan, "m", "n", "pod", "event", "c", "b");
    }

    public void testWithout() {
        assertOutput(planStats("m = max(rate(network.total_cost)) + LENGTH(w) BY w = WITHOUT(pod)"), "m", "w");
    }

    /**
     * An expression over a grouping alone is not a bare time-series aggregation, which would add an implicit {@code _timeseries}.
     */
    public void testExpressionOverGroupingWithoutAggregateFunction() {
        assertOutput(planStats("m = LENGTH(pod), n = max(network.cost) BY pod"), "m", "n", "pod");
        assertOutput(planStats("m = LENGTH(pod) BY pod"), "m", "pod");
    }

    public void testBareTimeSeriesAggregationNextToDimensionIsStillRejected() {
        var error = expectThrows(IllegalArgumentException.class, () -> planStats("m = rate(network.total_cost) + LENGTH(pod) BY pod"));
        assertThat(error.getMessage(), containsString("Only grouping functions are supported"));
    }

    public void testGroupingInsideAggregateFunction() {
        assertOutput(planStats("m = COUNT(p) BY p = TO_UPPER(pod)"), "m", "p");
        assertOutput(planStats("m = COUNT(p) BY p = pod"), "m", "p");
    }

    public void testTimeBucketInsideAggregateFunction() {
        String bucket = randomFrom("TBUCKET(1h)", "BUCKET(@timestamp, 1h)", "DATE_TRUNC(1h, @timestamp)");
        assertOutput(planStats("m = COUNT(b) BY b = " + bucket), "m", "b");
    }

    public void testWithoutInsideAggregateFunction() {
        assertOutput(planStats("m = COUNT(w) BY w = WITHOUT(pod)"), "m", "w");
        assertOutput(planStats("m = COUNT(_timeseries) BY WITHOUT(pod)"), "m", "_timeseries");
    }

    public void testWithoutInInlineFilter() {
        assertOutput(planStats("m = max(network.cost) + LENGTH(w) WHERE w IS NOT NULL BY w = WITHOUT(pod)"), "m", "w");
    }

    /**
     * A histogram bucket is a range, which has no default time-series aggregation.
     */
    public void testHistogramBucketInsideAggregateFunctionIsRejected() {
        var error = expectThrows(
            VerificationException.class,
            () -> optimizeMetricsQuery(
                "TS exp_histo_sample | STATS c = COUNT(responseTime, b), m = COUNT(b) BY b = BUCKET(responseTime, 1)"
            )
        );
        assertThat(error.getMessage(), containsString("found value [b] type [double_range]"));
    }

    /**
     * There is no aggregate function to push the filter into, so the translation would drop it.
     */
    public void testInlineFilterWithoutAggregateFunctionIsRejected() {
        var error = expectThrows(VerificationException.class, () -> planStats("len = LENGTH(pod) WHERE false BY pod"));
        assertThat(
            error.getMessage(),
            containsString("WHERE clause allowed only for aggregate functions, none found in [len = LENGTH(pod) WHERE false]")
        );
    }

    public void testGroupingInInlineFilter() {
        assertOutput(planStats("m = max(network.cost) + LENGTH(p) WHERE p == \"ONE\" BY p = TO_UPPER(pod)"), "m", "p");
    }

    private LogicalPlan planStats(String stats) {
        return optimizeMetricsQuery("TS k8s | STATS " + stats);
    }

    private LogicalPlan optimizeMetricsQuery(String query) {
        return logicalOptimizer.optimize(metricsAnalyzer().query(query));
    }

    private static void assertOutput(LogicalPlan plan, String... names) {
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of(names)));
    }
}
