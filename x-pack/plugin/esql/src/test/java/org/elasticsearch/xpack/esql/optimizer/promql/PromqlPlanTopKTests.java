/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class PromqlPlanTopKTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanTopKTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void assumeTopkEnabled() {
        assumeTrue("Requires PROMQL_TOPK capability", EsqlCapabilities.Cap.PROMQL_TOPK.isEnabled());
        assumeTrue("Requires PROMQL_BOTTOMK capability", EsqlCapabilities.Cap.PROMQL_BOTTOMK.isEnabled());
    }

    public void testTopkProducesDescendingTopNBy() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(topk(2, network.bytes_in))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.order(), hasSize(1));
        assertThat(topNBy.order().get(0).direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(((Number) topNBy.limitPerGroup().fold(FoldContext.small())).intValue(), equalTo(2));
    }

    public void testBottomkProducesAscendingTopNBy() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(bottomk(2, network.bytes_in))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.order(), hasSize(1));
        assertThat(topNBy.order().get(0).direction(), equalTo(Order.OrderDirection.ASC));
        assertThat(((Number) topNBy.limitPerGroup().fold(FoldContext.small())).intValue(), equalTo(2));
    }

    /** Prometheus converts k with an integer cast: {@code topk(1.5, v)} keeps one series and {@code topk(0.5, v)} none. */
    public void testFractionalKIsTruncated() {
        for (var kAndLimit : List.of(Map.entry("1.5", 1), Map.entry("2.9", 2), Map.entry("0.5", 0), Map.entry("2", 2))) {
            for (String function : List.of("topk", "bottomk", "limitk")) {
                String promql = function + "(" + kAndLimit.getKey() + ", network.bytes_in)";
                var plan = logicalOptimizerWithLatestVersion.optimize(
                    planPromql("PROMQL index=k8s step=1h result=(" + promql + ")", false)
                );
                var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
                assertThat(promql, ((Number) topNBy.limitPerGroup().fold(FoldContext.small())).intValue(), equalTo(kAndLimit.getValue()));
            }
        }
    }

    /** A k below one keeps no series however far below: the limit is zero, also where an integer cast of k overflows. */
    public void testKBelowOneKeepsNothing() {
        for (String k : List.of("0", "-0.5", "-1", "-9999999999", "-1e19", "-Inf")) {
            for (String function : List.of("topk", "bottomk", "limitk")) {
                String promql = function + "(" + k + ", network.bytes_in)";
                var plan = logicalOptimizerWithLatestVersion.optimize(
                    planPromql("PROMQL index=k8s step=1h result=(" + promql + ")", false)
                );
                var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
                assertThat(promql, topNBy.limitPerGroup().fold(FoldContext.small()), equalTo(0));
            }
        }
    }

    /**
     * Prometheus keeps every series when k exceeds their number, such as {@code bottomk(9999999999, v)}. {@link TopNBy}
     * reserves memory for its limit in every step and partition, so a k above the result set size limit of time series
     * queries is translated without the {@link TopNBy} and with a warning: every series is kept. That covers a k above
     * the integer range, which the limit of the {@link TopNBy} cannot hold.
     */
    public void testKAboveResultSetSizeLimitKeepsEverySeries() {
        int limit = EsqlTestUtils.TEST_CFG.resultTruncationMaxSize(true);
        for (String function : List.of("topk", "bottomk", "limitk")) {
            for (String k : List.of(Integer.toString(limit + 1), "2147483647", "2147483648", "9999999999", "1e15", "9223372036854773760")) {
                for (String grouping : List.of("", " by (pod)", " by (does_not_exist)")) {
                    String promql = function + "(" + k + ", network.bytes_in)" + grouping;
                    var plan = logicalOptimizerWithLatestVersion.optimize(
                        planPromql("PROMQL index=k8s step=1h result=(" + promql + ")", false)
                    );
                    assertWarnings(kAboveLimitWarning(function, k));
                    assertThat(promql, plan.collect(TopNBy.class), empty());
                    assertThat(promql, plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
                }
            }
            // The largest k that is still a limit.
            String promql = function + "(" + limit + ", network.bytes_in)";
            var plan = logicalOptimizerWithLatestVersion.optimize(planPromql("PROMQL index=k8s step=1h result=(" + promql + ")", false));
            var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
            assertThat(promql, topNBy.limitPerGroup().fold(FoldContext.small()), equalTo(limit));
        }
    }

    /** Without its {@link TopNBy}, a k above the limit has the output of a smaller k, also under an aggregation. */
    public void testKAboveResultSetSizeLimitKeepsOutputOfSmallerK() {
        for (String promql : List.of(
            "%s(%s, network.bytes_in)",
            "%s(%s, network.bytes_in) by (pod)",
            "%s(%s, sum by (pod) (network.bytes_in))",
            "count(%s(%s, network.bytes_in))",
            "sum by (cluster) (%s(%s, network.bytes_in) by (pod))"
        )) {
            for (String function : List.of("topk", "bottomk", "limitk")) {
                var ranked = planPromql("PROMQL index=k8s step=1h result=(" + Strings.format(promql, function, "2") + ")");
                var kept = planPromql("PROMQL index=k8s step=1h result=(" + Strings.format(promql, function, "9999999999") + ")");
                assertWarnings(kAboveLimitWarning(function, "9999999999"));
                assertThat(promql, ranked.collect(TopNBy.class), hasSize(1));
                assertThat(promql, kept.collect(TopNBy.class), empty());
                assertThat(
                    promql,
                    kept.output().stream().map(a -> a.name() + ":" + a.dataType()).toList(),
                    equalTo(ranked.output().stream().map(a -> a.name() + ":" + a.dataType()).toList())
                );
            }
        }
    }

    /** The limit of k is the result set size limit that the query runs with, not a constant. */
    public void testKAboveConfiguredResultSetSizeLimit() {
        var configuration = new ConfigurationBuilder(EsqlTestUtils.TEST_CFG).resultTruncationMaxSizeTimeseries(100).build();
        for (String function : List.of("topk", "bottomk", "limitk")) {
            var kept = tsAnalyzer().configuration(configuration)
                .query("PROMQL index=k8s step=1h result=(" + function + "(101, network.bytes_in))");
            assertWarnings(function + ": k [101] is above the result set size limit [100]; every series is kept");
            assertThat(function, kept.collect(TopNBy.class), empty());
            var ranked = tsAnalyzer().configuration(configuration)
                .query("PROMQL index=k8s step=1h result=(" + function + "(100, network.bytes_in))");
            var topNBy = as(ranked.collect(TopNBy.class).get(0), TopNBy.class);
            assertThat(function, topNBy.limitPerGroup().fold(FoldContext.small()), equalTo(100));
        }
    }

    private static String kAboveLimitWarning(String function, String k) {
        int limit = EsqlTestUtils.TEST_CFG.resultTruncationMaxSize(true);
        return function + ": k [" + k + "] is above the result set size limit [" + limit + "]; every series is kept";
    }

    /** Like Prometheus, a NaN k fails the query whatever the input: {@code Parameter value is NaN}. */
    public void testNaNKRejected() {
        for (String function : List.of("topk", "bottomk", "limitk")) {
            for (String vector : List.of("network.bytes_in", "non_existent")) {
                var e = expectThrows(
                    VerificationException.class,
                    () -> planPromql("PROMQL index=k8s step=1h result=(" + function + "(NaN, " + vector + "))", true)
                );
                assertThat(e.getMessage(), containsString("k in call to function [" + function + "] must not be NaN"));
            }
        }
    }

    /**
     * Like Prometheus, a k that overflows its integer cast fails the query: {@code Scalar value 1e+19 overflows int64}.
     * The smallest such k is the largest double below {@code 2^63}; the double below that one keeps every series.
     */
    public void testKOverflowingInt64Rejected() {
        for (String function : List.of("topk", "bottomk", "limitk")) {
            for (String k : List.of("9223372036854774784", "9223372036854775807", "1e19", "Inf")) {
                var e = expectThrows(
                    VerificationException.class,
                    () -> planPromql("PROMQL index=k8s step=1h result=(" + function + "(" + k + ", network.bytes_in))", true)
                );
                assertThat(e.getMessage(), containsString("k [" + k + "] in call to function [" + function + "] overflows int64"));
            }
        }
    }

    public void testStringKRejected() {
        for (String function : List.of("topk", "bottomk", "limitk")) {
            var e = expectThrows(
                VerificationException.class,
                () -> planPromql("PROMQL index=k8s step=1h result=(" + function + "(\"2\", network.bytes_in))", true)
            );
            assertThat(e.getMessage(), containsString("expected numeric k in call to function [" + function + "]"));
        }
    }

    /**
     * Unlike {@code sum(...)}, whose {@code NONE} grouping collapses every series into a single scalar, {@code topk}'s
     * ranking only trims the series count - the winning series keep their full label identity.
     */
    public void testTopkBareKeepsFullSeriesIdentity() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(topk(2, network.bytes_in))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    public void testBottomkBareKeepsFullSeriesIdentity() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(bottomk(2, network.bytes_in))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    /**
     * {@code topk(...) by (pod)} partitions the ranking by {@code pod} but, unlike {@code sum(...) by (pod)}, does
     * not drop every other label from the output - the winning series keep their full identity. The partition
     * itself needs {@code pod} resolved as a concrete column alongside the {@code _timeseries} full-identity key.
     */
    public void testTopkByGroupingPartitionsByLabelAndKeepsFullIdentity() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(topk(2, network.bytes_in) by (pod))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.groupings().stream().map(g -> g instanceof Attribute a ? a.name() : g.toString()).toList(), hasItem("pod"));
    }

    public void testTopkByGroupingOnlyMaterializesPartitionLabel() {
        var plan = planPromql("PROMQL index=k8s step=1h result=(topk(2, network.bytes_in) by (pod))", false);

        var dimensions = plan.collect(TimeSeriesAggregate.class)
            .stream()
            .flatMap(aggregate -> packedDims(aggregate.aggregates()).stream())
            .map(e -> e instanceof Attribute attribute ? attribute.name() : e.toString())
            .toList();
        assertThat(dimensions, equalTo(List.of(MetadataAttribute.TIMESERIES, "pod")));
    }

    public void testBottomkByGroupingPartitionsByLabelAndKeepsFullIdentity() {
        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(bottomk(2, network.bytes_in) by (pod))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.groupings().stream().map(g -> g instanceof Attribute a ? a.name() : g.toString()).toList(), hasItem("pod"));
    }

    public void testTopkWithoutGroupingNotYetSupported() {
        var e = expectThrows(
            VerificationException.class,
            () -> planPromql("PROMQL index=k8s step=1h result=(topk(2, network.bytes_in) without (pod))", true)
        );
        assertThat(e.getMessage(), containsString("topk"));
    }

    public void testBottomkWithoutGroupingNotYetSupported() {
        var e = expectThrows(
            VerificationException.class,
            () -> planPromql("PROMQL index=k8s step=1h result=(bottomk(2, network.bytes_in) without (pod))", true)
        );
        assertThat(e.getMessage(), containsString("bottomk"));
    }

    /**
     * {@code topk} over an already-aggregated vector (e.g. {@code sum by}) must wrap the passthrough value in
     * {@link Values} in the outer aggregate. Without that, physical planning drops the bare attribute from the
     * layout and fails with {@code can't find input for [topk(...)]}.
     */
    public void testTopkOverSumByWrapsPassthroughInValues() {
        assumeTrue("Requires FIX_PROMQL_TOPK_OVER_AGGREGATE capability", EsqlCapabilities.Cap.FIX_PROMQL_TOPK_OVER_AGGREGATE.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(topk(2, sum by (pod) (network.bytes_in)))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        Aggregate outer = as(topNBy.child().collect(Aggregate.class).get(0), Aggregate.class);
        NamedExpression valueAgg = outer.aggregates().get(0);
        assertThat(Alias.unwrap(valueAgg), instanceOf(Values.class));
    }

    public void testBottomkOverSumByWrapsPassthroughInValues() {
        assumeTrue("Requires FIX_PROMQL_TOPK_OVER_AGGREGATE capability", EsqlCapabilities.Cap.FIX_PROMQL_TOPK_OVER_AGGREGATE.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(bottomk(2, sum by (pod) (network.bytes_in)))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        Aggregate outer = as(topNBy.child().collect(Aggregate.class).get(0), Aggregate.class);
        NamedExpression valueAgg = outer.aggregates().get(0);
        assertThat(Alias.unwrap(valueAgg), instanceOf(Values.class));
    }

    public void testLimitkProducesEmptyOrderTopNBy() {
        assumeTrue("Requires PROMQL_LIMITK capability", EsqlCapabilities.Cap.PROMQL_LIMITK.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(limitk(2, network.bytes_in))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.order(), hasSize(0));
        assertThat(((Number) topNBy.limitPerGroup().fold(FoldContext.small())).intValue(), equalTo(2));
    }

    /**
     * Unlike {@code topk}/{@code bottomk} which rank by value, {@code limitk} keeps the first-k series in storage
     * order - the winning series still keep their full label identity.
     */
    public void testLimitkBareKeepsFullSeriesIdentity() {
        assumeTrue("Requires PROMQL_LIMITK capability", EsqlCapabilities.Cap.PROMQL_LIMITK.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(limitk(2, network.bytes_in))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    public void testLimitkByGroupingPartitionsByLabelAndKeepsFullIdentity() {
        assumeTrue("Requires PROMQL_LIMITK capability", EsqlCapabilities.Cap.PROMQL_LIMITK.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(limitk(2, network.bytes_in) by (pod))", false)
        );

        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.order(), hasSize(0));
        assertThat(topNBy.groupings().stream().map(g -> g instanceof Attribute a ? a.name() : g.toString()).toList(), hasItem("pod"));
    }

    public void testLimitkWithoutGroupingNotYetSupported() {
        assumeTrue("Requires PROMQL_LIMITK capability", EsqlCapabilities.Cap.PROMQL_LIMITK.isEnabled());

        var e = expectThrows(
            VerificationException.class,
            () -> planPromql("PROMQL index=k8s step=1h result=(limitk(2, network.bytes_in) without (pod))", true)
        );
        assertThat(e.getMessage(), containsString("limitk"));
    }

    public void testLimitkOverSumByWrapsPassthroughInValues() {
        assumeTrue("Requires PROMQL_LIMITK capability", EsqlCapabilities.Cap.PROMQL_LIMITK.isEnabled());
        assumeTrue("Requires FIX_PROMQL_TOPK_OVER_AGGREGATE capability", EsqlCapabilities.Cap.FIX_PROMQL_TOPK_OVER_AGGREGATE.isEnabled());

        var plan = logicalOptimizerWithLatestVersion.optimize(
            planPromql("PROMQL index=k8s step=1h result=(limitk(2, sum by (pod) (network.bytes_in)))", false)
        );

        var topNBy = as(plan.collect(TopNBy.class).get(0), TopNBy.class);
        assertThat(topNBy.order(), hasSize(0));
        Aggregate outer = as(topNBy.child().collect(Aggregate.class).get(0), Aggregate.class);
        NamedExpression valueAgg = outer.aggregates().get(0);
        assertThat(Alias.unwrap(valueAgg), instanceOf(Values.class));
    }
}
