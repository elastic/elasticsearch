/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;

import java.util.EnumSet;

/**
 * Golden tests for the analyzer rule that reads a field mapped as {@code aggregate_metric_double} in some indices and as a
 * numeric in the others, here {@code network.eth0.tx} of {@code k8s-downsampled} and {@code k8s}, as one type under
 * aggregations and comparisons. Each test declares the rule with {@code expectRewriteRule}, which also exports the calls it
 * makes valid for Kibana. Kibana reads the current version, so the tests plan at that version only.
 */
public class ImplicitCastAggregateMetricDoublesGoldenTests extends GoldenTestCase {
    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.ANALYSIS);
    private static final String RULE = "ImplicitCastAggregateMetricDoubles";

    private void stats(String call) {
        rewrite("FROM k8s,k8s-downsampled | STATS r = " + call);
    }

    private void tsStats(String call) {
        rewrite("TS k8s,k8s-downsampled | STATS r = " + call);
    }

    private void where(String condition) {
        rewrite("FROM k8s,k8s-downsampled | WHERE " + condition);
    }

    private void rewrite(String query) {
        builder(query).stages(STAGES).transportVersion(TransportVersion.current()).expectRewriteRule(RULE).run();
    }

    public void testAbsent() {
        stats("absent(network.eth0.tx)");
    }

    public void testAvg() {
        stats("avg(network.eth0.tx)");
    }

    public void testAvgAfterTs() {
        tsStats("avg(network.eth0.tx)");
    }

    public void testCount() {
        stats("count(network.eth0.tx)");
    }

    public void testCountDistinct() {
        stats("count_distinct(network.eth0.tx)");
    }

    public void testMax() {
        stats("max(network.eth0.tx)");
    }

    public void testMedian() {
        stats("median(network.eth0.tx)");
    }

    public void testMedianAbsoluteDeviation() {
        stats("median_absolute_deviation(network.eth0.tx)");
    }

    public void testMin() {
        stats("min(network.eth0.tx)");
    }

    public void testPercentile() {
        stats("percentile(network.eth0.tx, 50)");
    }

    public void testPresent() {
        stats("present(network.eth0.tx)");
    }

    public void testStdDev() {
        stats("std_dev(network.eth0.tx)");
    }

    public void testSum() {
        stats("sum(network.eth0.tx)");
    }

    public void testValues() {
        stats("values(network.eth0.tx)");
    }

    public void testVariance() {
        stats("variance(network.eth0.tx)");
    }

    public void testAbsentOverTime() {
        tsStats("absent_over_time(network.eth0.tx)");
    }

    public void testAvgOverTime() {
        tsStats("avg_over_time(network.eth0.tx)");
    }

    public void testChanges() {
        tsStats("changes(network.eth0.tx)");
    }

    public void testCountDistinctOverTime() {
        tsStats("count_distinct_over_time(network.eth0.tx)");
    }

    public void testCountOverTime() {
        tsStats("count_over_time(network.eth0.tx)");
    }

    public void testDelta() {
        tsStats("delta(network.eth0.tx)");
    }

    public void testDeriv() {
        tsStats("deriv(network.eth0.tx)");
    }

    public void testFirstOverTime() {
        tsStats("first_over_time(network.eth0.tx)");
    }

    public void testIdelta() {
        tsStats("idelta(network.eth0.tx)");
    }

    public void testLastOverTime() {
        tsStats("last_over_time(network.eth0.tx)");
    }

    public void testMaxOverTime() {
        tsStats("max_over_time(network.eth0.tx)");
    }

    public void testMinOverTime() {
        tsStats("min_over_time(network.eth0.tx)");
    }

    public void testPercentileOverTime() {
        tsStats("percentile_over_time(network.eth0.tx, 50)");
    }

    public void testPresentOverTime() {
        tsStats("present_over_time(network.eth0.tx)");
    }

    public void testStddevOverTime() {
        tsStats("stddev_over_time(network.eth0.tx)");
    }

    public void testSumOverTime() {
        tsStats("sum_over_time(network.eth0.tx)");
    }

    public void testVarianceOverTime() {
        tsStats("variance_over_time(network.eth0.tx)");
    }

    public void testEquals() {
        where("network.eth0.tx == 0");
    }

    public void testGreaterThan() {
        where("network.eth0.tx > 0");
    }

    public void testGreaterThanInEval() {
        rewrite("FROM k8s,k8s-downsampled | EVAL r = network.eth0.tx > 0 | KEEP r");
    }

    public void testGreaterThanOrEqual() {
        where("network.eth0.tx >= 0");
    }

    public void testLessThan() {
        where("network.eth0.tx < 0");
    }

    public void testLessThanOrEqual() {
        where("network.eth0.tx <= 0");
    }

    public void testNotEquals() {
        where("network.eth0.tx != 0");
    }
}
