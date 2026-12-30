/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataFilter;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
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

    /** A {@code without} partition is a packing derived after the per-series aggregate, which takes the container functions. */
    public void testTopkWithoutGrouping() {
        String query = "PROMQL index=k8s step=1h result=(topk(2, network.bytes_in) without (pod))";
        if (containerFunctions()) {
            planPromql(query);
        } else {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("topk"));
        }
    }

    /** A {@code without} partition is a packing derived after the per-series aggregate, which takes the container functions. */
    public void testBottomkWithoutGrouping() {
        String query = "PROMQL index=k8s step=1h result=(bottomk(2, network.bytes_in) without (pod))";
        if (containerFunctions()) {
            planPromql(query);
        } else {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("bottomk"));
        }
    }

    /** Over a {@code by} aggregate a {@code without} partitions by the aggregate's labels but the listed ones. */
    public void testTopkWithoutOverByPartitionsByTheRemainingLabels() {
        String query = "PROMQL index=k8s step=1h result=(topk without (pod) (1, sum by (cluster, pod) (network.bytes_in)))";
        if (containerFunctions() == false) {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("topk"));
            return;
        }
        var topNBy = as(planPromql(query, false).collect(TopNBy.class).getFirst(), TopNBy.class);
        assertThat(groupingNames(topNBy), equalTo(List.of("step", "cluster")));
    }

    /** Over a {@code without} aggregate a {@code without} partitions by the aggregate's packing, which leaves out both. */
    public void testTopkWithoutOverWithoutPartitionsByTheChildPacking() {
        String query = "PROMQL index=k8s step=1h result=(topk without (pod) (1, sum without (region) (network.bytes_in)))";
        if (containerFunctions() == false) {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("topk"));
            return;
        }
        LogicalPlan plan = planPromql(query, false);
        var topNBy = as(plan.collect(TopNBy.class).getFirst(), TopNBy.class);
        // the child's label container already leaves region out: the partition leaves pod out of it
        assertThat(groupingNames(topNBy), equalTo(List.of("step", TranslationContext.SIGNATURE)));
        assertThat(partitionLeavesOut(plan), equalTo(List.of("pod")));
    }

    /**
     * A result column may take any name, one like a label container's too: the partition a {@code topk without} ranks within
     * is a key of its own name, so the ranking still orders by the value and partitions by the labels without {@code pod}.
     */
    public void testTopkWithoutRanksAValueNamedLikeALabelContainer() {
        assumeTrue("topk without requires the label container functions", containerFunctions());
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1h `_timeseries$pod`=(topk without (pod) (1, network.cost))", false);
        var topNBy = as(plan.collect(TopNBy.class).getFirst(), TopNBy.class);
        assertThat(groupingNames(topNBy), equalTo(List.of("step", TranslationContext.SIGNATURE)));
        assertThat(as(topNBy.order().getFirst().child(), Attribute.class).name(), equalTo("_timeseries$pod"));
        // without leaves the metric name out of the partition too, as Prometheus does, where the branches of an or could write it.
        assertThat(partitionLeavesOut(plan), equalTo(List.of(LabelMatcher.NAME, "pod")));
        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem("_timeseries$pod"));
    }

    /**
     * A match outputs the labels it declares as columns and the rest in its time series metadata. A {@code topk without} over it
     * asks for the labels of a series but {@code pod} too, which neither holds the labels of the other: the container keeps
     * the labels both need, and the partition is the key without {@code pod} with the declared label beside it.
     */
    public void testTopkWithoutOverAMatchRanksWithinTheLabelsOfTheResult() {
        assumeTrue("topk without requires the time series metadata functions", containerFunctions());
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1h result=(topk without (pod) (1, network.eth0.tx * on (cluster) group_left () "
                + "sum by (cluster) (network.cost)))",
            false
        );
        var topNBy = as(plan.collect(TopNBy.class).getFirst(), TopNBy.class);
        assertThat(groupingNames(topNBy), equalTo(List.of("step", TranslationContext.SIGNATURE, "cluster")));
        // without leaves the metric name out of the partition too, as Prometheus does, where the branches of an or could write it.
        assertThat(partitionLeavesOut(plan), equalTo(List.of(LabelMatcher.NAME, "pod")));
        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    /** The labels the partition key of the plan's {@code topk} leaves out of the label container it derives from. */
    private static List<String> partitionLeavesOut(LogicalPlan plan) {
        Alias partition = plan.collect(Eval.class)
            .stream()
            .flatMap(eval -> eval.fields().stream())
            .filter(field -> field.name().equals(TranslationContext.SIGNATURE))
            .findFirst()
            .orElseThrow();
        return as(partition.child(), TimeSeriesMetadataFilter.class).children()
            .stream()
            .skip(1)
            .map(key -> BytesRefs.toString(key.fold(FoldContext.small())))
            .toList();
    }

    /** A {@code without} reduction keeps its series, so it is an operand like any instant vector. */
    public void testTopkWithoutAsOperand() {
        String query = "PROMQL index=k8s step=1h result=(topk without (pod) (1, network.bytes_in) * 2)";
        if (containerFunctions() == false) {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("topk"));
            return;
        }
        assertThat(planPromql(query).output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    /**
     * A {@code without} partition leaves out the metric name a source stores, as Prometheus groups, while the ranked series
     * keep it: the ranking runs per instance-less label set, and the output reads the whole series container.
     */
    public void testTopkWithoutPartitionLeavesOutTheStoredMetricName() {
        TransportVersion current = TransportVersion.current();
        assumeTrue("topk without requires the label container functions", PromqlCommand.enableTsMetaFunctions(current));
        LogicalPlan plan = planPrometheusLayout("topk without (instance) (1, node_memory_MemTotal_bytes)", current);
        var topNBy = as(plan.collect(TopNBy.class).getFirst(), TopNBy.class);
        assertThat(groupingNames(topNBy), equalTo(List.of("step", TranslationContext.SIGNATURE)));
        assertThat(partitionLeavesOut(plan), containsInAnyOrder(LabelMatcher.NAME, "instance"));
        var series = as(plan, Project.class).projections()
            .stream()
            .filter(projection -> projection.name().equals(MetadataAttribute.TIMESERIES))
            .map(projection -> as(Alias.unwrap(projection), Attribute.class).name())
            .toList();
        assertThat(series, equalTo(List.of(MetadataAttribute.TIMESERIES)));
    }

    /**
     * A {@code without} partition leaves out a {@code __name__} a function derives on a source that stores none, so the
     * ranking runs per step, and the winners keep their name.
     */
    public void testTopkWithoutLeavesOutADerivedMetricName() {
        String query = "PROMQL index=k8s step=1h result=(topk without (pod) (1, count_values(\"__name__\", network.cost)))";
        if (containerFunctions() == false) {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("topk"));
            return;
        }
        LogicalPlan plan = planPromql(query);
        assertThat(groupingNames(as(plan.collect(TopNBy.class).getFirst(), TopNBy.class)), equalTo(List.of("step")));
        assertThat(plan.output().stream().map(Attribute::name).toList(), equalTo(List.of("result", "step", LabelMatcher.NAME)));
    }

    private static List<String> groupingNames(TopNBy topNBy) {
        return topNBy.groupings().stream().map(g -> g instanceof Attribute a ? a.name() : g.toString()).toList();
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

    /** A {@code without} partition is a packing derived after the per-series aggregate, which takes the container functions. */
    public void testLimitkWithoutGrouping() {
        String query = "PROMQL index=k8s step=1h result=(limitk(2, network.bytes_in) without (pod))";
        if (containerFunctions()) {
            planPromql(query);
        } else {
            var e = expectThrows(VerificationException.class, () -> planPromql(query, true));
            assertThat(e.getMessage(), containsString("limitk"));
        }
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
