/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;

/**
 * Golden plan tests for the top-level PromQL {@code or} (UNION) set operator. They assert the
 * {@code UnionAll} + {@code TopNBy} shape produced for the supported fallback idioms.
 */
public class PromqlPlanSetOperatorTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanSetOperatorTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * Where results drop the metric name, an {@code or} matches its operands without it and keeps one row per label set,
     * so an operand outputting {@code __name__}, which may hold several series of one label set, is rejected. With a node
     * that predates the label container functions the {@code or} matches on the name, as before.
     */
    public void testUnionRejectsAnOperandOutputtingTheMetricName() {
        TransportVersion current = TransportVersion.current();
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        boolean enabled = PromqlCommand.enableTsMetaFunctions(current);
        assertThat(
            planPrometheusLayout("node_memory_MemTotal_bytes or abs(node_memory_MemTotal_bytes)", current).collect(TopNBy.class),
            hasSize(1)
        );
        for (String promql : List.of(
            "count_values(\"__name__\", node_memory_MemTotal_bytes) or vector(1)",
            "sum by (__name__, job) (node_memory_MemTotal_bytes) or vector(1)",
            "vector(1) or sum by (__name__) (node_memory_MemTotal_bytes)"
        )) {
            if (enabled) {
                VerificationException e = expectThrows(VerificationException.class, () -> planPrometheusLayout(promql, current));
                assertThat(
                    promql,
                    e.getMessage(),
                    containsString("set operator [or] over an operand with a [__name__] label is not supported at this time")
                );
            } else {
                assertThat(promql, planPrometheusLayout(promql, current).collect(TopNBy.class), hasSize(1));
            }
            assertThat(promql, planPrometheusLayout(promql, old).collect(TopNBy.class), hasSize(1));
        }
    }

    public void testSimpleUnionShape() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m network.bytes_in or network.cost", false);
        assertTrue(plan.resolved());
        assertUnionDedupShape(plan, 2);
    }

    public void testRateOrIrateShape() {
        LogicalPlan plan = planPromql(
            "PROMQL index=k8s step=1m rate(network.total_bytes_in[5m]) or irate(network.total_bytes_in[5m])",
            false
        );
        assertTrue(plan.resolved());
        assertUnionDedupShape(plan, 2);
    }

    public void testExprOrVectorZeroShape() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m sum(rate(network.total_bytes_in[5m])) or vector(0)", false);
        assertTrue(plan.resolved());
        assertUnionDedupShape(plan, 2);
    }

    public void testParenthesizedExprOrVectorZeroShape() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m (sum(rate(network.total_bytes_in[5m]))) or (vector(0))", false);
        assertTrue(plan.resolved());
        assertUnionDedupShape(plan, 2);
    }

    public void testLeftAssociativeChainFlattensToOneUnion() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m network.bytes_in or network.cost or network.total_bytes_in", false);
        assertTrue(plan.resolved());
        // A left-associative chain `(a or b) or c` flattens into a single 3-branch UnionAll, not nested unions.
        assertUnionDedupShape(plan, 3);
    }

    /**
     * An operand's plan may carry more than its result: the values of the operands of a binary operator between two
     * aggregates, the labels a {@code topk by} ranks within. No other operand has those columns, so a dedup keyed on them
     * would never meet a row of another branch and the right operand's series would stay beside the left operand's. Each
     * branch outputs the columns of the result and the branch tag alone, and the dedup keys on the step and the labels.
     */
    public void testUnionDedupsOnTheStepAndTheLabelsOfTheResult() {
        String tx = "network.eth0.tx";
        String rx = "network.eth0.rx";
        assertUnionKeys("sum(" + tx + ") - sum(" + rx + ") or vector(42)", "step");
        assertUnionKeys("vector(0) or sum(" + tx + ") - sum(" + rx + ")", "step");
        assertUnionKeys("sum(rate(network.total_bytes_in[5m])) / sum(rate(network.total_bytes_in[5m])) or vector(0)", "step");
        assertUnionKeys("abs(sum(" + tx + ") + sum(" + rx + ") + sum(network.cost)) * 2 or sum(" + tx + ")", "step");
        assertUnionKeys(
            "sum by (cluster) (" + tx + ") - sum by (cluster) (" + rx + ") or sum by (cluster) (" + tx + ")",
            "cluster",
            "step"
        );
        assertUnionKeys(
            "sum by (cluster) (" + tx + ") or sum by (cluster) (" + tx + ") / sum by (cluster) (" + rx + ")",
            "cluster",
            "step"
        );
        assertUnionKeys("topk by (cluster) (1, " + tx + ") or " + tx, "_timeseries", "step");
        assertUnionKeys(tx + " or bottomk by (cluster, pod) (1, " + tx + ")", "_timeseries", "step");
        // A label the command outputs stays a column of the branch that carries it, and a key.
        assertUnionKeys("topk by (cluster) (1, " + tx + ") or sum by (cluster) (" + tx + ")", "_timeseries", "cluster", "step");
    }

    /**
     * Two operands that are each a binary operator between two aggregates carry their operands' values under the same
     * names, long sums in one and double averages in the other. The union takes neither, so their types never meet.
     */
    public void testUnionOfBinaryOperatorsBetweenAggregatesOfDifferentTypes() {
        String tx = "network.eth0.tx";
        String rx = "network.eth0.rx";
        assertUnionKeys("avg(" + tx + ") - avg(" + rx + ") or sum(" + tx + ") - sum(" + rx + ")", "step");
        String sums = "sum by (cluster) (" + tx + ") - sum by (cluster) (" + rx + ")";
        String averages = "avg by (cluster) (" + tx + ") - avg by (cluster) (" + rx + ")";
        assertUnionKeys(sums + " or " + averages, "cluster", "step");
    }

    /**
     * Over the Prometheus layout a label travels as its {@code labels.*} field, and with the label container functions the
     * dedup keys on the series' labels without the metric name in place of {@code _timeseries}.
     */
    public void testUnionDedupsOnTheStepAndTheLabelsOverThePrometheusLayout() {
        TransportVersion current = TransportVersion.current();
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        String total = "node_memory_MemTotal_bytes";
        String available = "node_memory_MemAvailable_bytes";
        String series = PromqlCommand.enableTsMetaFunctions(current) ? "$prom_sig" : "_timeseries";
        String arithmetic = "sum by (job) (" + total + ") - sum by (job) (" + available + ") or sum by (job) (" + total + ")";
        String reduction = "topk by (job) (1, " + total + ") or " + total;
        assertThat(unionKeys(planPrometheusLayout(arithmetic, current)), equalTo(List.of("labels.job", "step")));
        assertThat(unionKeys(planPrometheusLayout(arithmetic, old)), equalTo(List.of("labels.job", "step")));
        assertThat(unionKeys(planPrometheusLayout(reduction, current)), equalTo(List.of(series, "step")));
        assertThat(unionKeys(planPrometheusLayout(reduction, old)), equalTo(List.of("_timeseries", "step")));
    }

    /**
     * Asserts, with and without the label container functions, that each branch of the union outputs no column but the
     * value, {@code keys} and the branch tag, and that the dedup groups on exactly {@code keys}, given in their order. With
     * the label container functions a branch carrying time series metadata dedups on the step and its label set instead.
     */
    private void assertUnionKeys(String promql, String... keys) {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (TransportVersion version : List.of(TransportVersion.current(), old)) {
            LogicalPlan plan = tsAnalyzer().minimumTransportVersion(version).query("PROMQL index=k8s step=1m v=(" + promql + ")");
            List<UnionAll> unions = plan.collect(UnionAll.class);
            assertThat(promql, unions, hasSize(1));
            for (LogicalPlan branch : unions.getFirst().children()) {
                for (Attribute column : branch.output()) {
                    String name = column.name();
                    boolean result = name.equals("v") || List.of(keys).contains(name);
                    assertTrue(promql + " carries [" + name + "]", result || name.equals("_branch"));
                }
            }
            List<String> expected = List.of(keys);
            if (PromqlCommand.enableTsMetaFunctions(version) && expected.contains(MetadataAttribute.TIMESERIES)) {
                // A series' labels, in its time series metadata or in columns, key as one label set.
                expected = List.of(TranslationContext.SIGNATURE, "step");
            }
            assertThat(promql, unionKeys(plan), equalTo(expected));
        }
    }

    /** The names of the columns the dedup of the union groups on, in their order. */
    private static List<String> unionKeys(LogicalPlan plan) {
        List<TopNBy> dedups = plan.collect(TopNBy.class).stream().filter(topN -> topN.anyMatch(UnionAll.class::isInstance)).toList();
        assertThat(dedups, hasSize(1));
        return dedups.getFirst().groupings().stream().map(e -> as(e, NamedExpression.class).name()).sorted().toList();
    }

    /**
     * Each union branch must drop rows whose value is null before the dedup, so an absent left side does not
     * shadow a present right side (the {@code rate(...) or irate(...)} fallback idiom). This pins the filter to
     * the value column - it is not the first output column of an un-projected branch, so a positional filter
     * would silently target a label/step column instead.
     */
    public void testEachBranchDropsNullValues() {
        LogicalPlan plan = planPromql("PROMQL index=k8s step=1m v=(network.bytes_in or network.cost)", false);
        assertTrue(plan.resolved());
        List<UnionAll> unions = plan.collect(UnionAll.class);
        assertThat(unions, hasSize(1));
        for (LogicalPlan branch : unions.getFirst().children()) {
            boolean dropsNullValues = branch.collect(Filter.class)
                .stream()
                .map(Filter::condition)
                .anyMatch(c -> c instanceof IsNotNull notNull && notNull.field() instanceof Attribute a && a.name().equals("v"));
            assertTrue("each branch must drop null values on the value column [v]: " + branch, dropsNullValues);
        }
    }

    /**
     * The union's columns share their ids with the columns of the operand that brings them, and an operand may hold a
     * constant there, as {@code vector(1)} does its value and {@code absent} its value and its labels. The commands after
     * the union read every operand's rows, so they must not be folded to that constant.
     */
    public void testCommandsAfterUnionReadEveryOperand() {
        LogicalPlan filtered = planPromql(
            "PROMQL index=k8s step=1m result=(vector(1) or sum by (cluster) (network.eth0.tx)) | WHERE result == 1.0"
        );
        Filter filter = as(as(as(filtered, Project.class).child(), Limit.class).child(), Filter.class);
        as(filter.child(), TopNBy.class);
        List<Expression> onValue = Predicates.splitAnd(filter.condition()).stream().filter(Equals.class::isInstance).toList();
        assertThat(onValue, hasSize(1));
        assertThat(as(as(onValue.getFirst(), Equals.class).left(), Attribute.class).name(), equalTo("result"));

        LogicalPlan evaluated = planPromql(
            "PROMQL index=k8s step=10m start=\"2024-05-10T00:00:00Z\" end=\"2024-05-10T00:20:00Z\" "
                + "result=(absent(no_such_metric{cluster=\"x\"}) or sum by (cluster) (network.eth0.tx)) "
                + "| EVAL doubled = result * 2, tag = CONCAT(cluster, \"!\")"
        );
        Eval eval = as(as(evaluated, Project.class).child(), Eval.class);
        assertThat(eval.fields(), hasSize(2));
        assertThat(as(as(eval.fields().get(0).child(), Mul.class).left(), Attribute.class).name(), equalTo("result"));
        assertThat(as(as(eval.fields().get(1).child(), Concat.class).children().getFirst(), Attribute.class).name(), equalTo("cluster"));
    }

    /**
     * Asserts that the plan contains exactly one {@link UnionAll} with {@code expectedBranches} branches, fed into a
     * single {@link TopNBy} that keeps one row per group ordered by the synthetic branch tag ascending, grouped by
     * the step column (plus any label columns).
     */
    private static void assertUnionDedupShape(LogicalPlan plan, int expectedBranches) {
        List<UnionAll> unions = plan.collect(UnionAll.class);
        assertThat("expected a single UnionAll", unions, hasSize(1));
        assertThat(unions.getFirst().children(), hasSize(expectedBranches));

        List<TopNBy> topNs = plan.collect(TopNBy.class);
        assertThat("expected a single TopNBy for the union dedup", topNs, hasSize(1));
        TopNBy topN = topNs.getFirst();

        // Keep a single row per group.
        assertThat(as(topN.limitPerGroup().fold(FoldContext.small()), Integer.class), equalTo(1));

        // Ordered by the synthetic branch tag ascending, so the leftmost branch wins.
        assertThat(topN.order(), hasSize(1));
        Order order = topN.order().getFirst();
        assertThat(order.direction(), equalTo(Order.OrderDirection.ASC));
        assertThat(as(order.child(), Attribute.class).name(), equalTo("_branch"));

        // Grouped by the step column (and any labels), never by the value or branch tag.
        List<String> groupingNames = topN.groupings().stream().map(e -> as(e, NamedExpression.class).name()).toList();
        assertThat(groupingNames, hasItem("step"));
        assertFalse(groupingNames.contains("_branch"));

        // The synthetic branch tag must not leak into the command output.
        List<String> outputNames = plan.output().stream().map(Attribute::name).toList();
        assertFalse("the synthetic _branch column must be projected away", outputNames.contains("_branch"));
    }
}
