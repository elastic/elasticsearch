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
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Golden plan tests for the top-level PromQL {@code or} (UNION) set operator. They assert the
 * {@code UnionAll} + {@code TopNBy} shape produced for the supported fallback idioms.
 */
public class PromqlPlanSetOperatorTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanSetOperatorTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * Where results drop the metric name, an {@code or} chain flattens into one union that matches its operands without it
     * and keeps one row per label set. An operand outputting {@code __name__} may hold several series of one label set, all
     * of which Prometheus keeps, so its chain is not flattened: each {@code or} keeps its left operand whole beside the right
     * series no left one matches, and reads its left operand twice. With a node that predates the time series metadata functions
     * the {@code or} matches on the name, as before.
     */
    public void testUnionKeepsAnOperandOutputtingTheMetricName() {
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
            LogicalPlan plan = planPrometheusLayout(promql, current);
            if (enabled) {
                assertThat(promql, plan.collect(UnionAll.class), hasSize(1));
                assertThat(promql, joinKinds(plan), equalTo(List.of(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER)));
            } else {
                assertThat(promql, plan.collect(TopNBy.class), hasSize(1));
            }
            assertThat(promql, planPrometheusLayout(promql, old).collect(TopNBy.class), hasSize(1));
        }
        if (enabled) {
            // Each or of the chain doubles the copies of the operands on its left, which are capped like its branches.
            String chain = "sum by (__name__) (node_memory_MemTotal_bytes) or vector(1) or vector(2) or vector(3)";
            assertThat(joinKinds(planPrometheusLayout(chain, current)), hasItem(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER));
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> planPrometheusLayout(chain + " or vector(4)", current)
            );
            assertThat(e.getMessage(), containsString("PromQL set operator [or] reads an operand up to [8] times, got [16]"));
        }
    }

    /**
     * With the time series metadata functions the branches of an {@code or} chain match on a signature holding every label of a
     * series, however a branch carries its labels: an aggregate by labels as columns, a selector in its time series metadata. The
     * dedup groups by the step and that signature alone, so neither a label column one branch outputs nor a column a union
     * below lines its own branches up under keeps two branches' series apart.
     */
    public void testUnionDedupsOnTheSignature() {
        assumeTrue("the signature requires the time series metadata functions", containerFunctions());
        for (String promql : List.of(
            "sum by (job) (node_memory_MemTotal_bytes) or node_memory_MemAvailable_bytes",
            "node_memory_MemAvailable_bytes or sum by (job) (node_memory_MemTotal_bytes)",
            "sum by (job) (node_memory_MemTotal_bytes) or sum without (instance) (node_memory_MemAvailable_bytes)",
            "abs(node_memory_MemTotal_bytes or on (job) node_memory_MemAvailable_bytes) or node_memory_MemTotal_bytes",
            "(node_memory_MemTotal_bytes or on (job) node_memory_MemAvailable_bytes) or node_memory_MemTotal_bytes * 2"
        )) {
            LogicalPlan plan = planPrometheusLayout(promql);
            List<TopNBy> dedups = plan.collect(TopNBy.class)
                .stream()
                .filter(topN -> Expressions.name(topN.order().getFirst().child()).equals("_branch"))
                .toList();
            assertThat(promql, dedups, hasSize(1));
            assertThat(promql, Expressions.names(dedups.getFirst().groupings()), containsInAnyOrder("step", TranslationContext.SIGNATURE));
        }
    }

    /**
     * A set operator matches or unions pipelines of its own, so an operator over one joins its operands on their labels,
     * also where the other operand selects the same metric: the two share no aggregate.
     */
    public void testBinaryOperatorOverSetOperatorJoins() {
        assumeTrue("and, unless and a nested or require the time series metadata functions", containerFunctions());
        for (String promql : List.of(
            "(node_memory_MemTotal_bytes and node_memory_MemTotal_bytes{job=\"a\"}) + node_memory_MemTotal_bytes",
            "node_memory_MemTotal_bytes - (node_memory_MemTotal_bytes unless node_memory_MemTotal_bytes{job=\"a\"})",
            "node_memory_MemTotal_bytes * (node_memory_MemTotal_bytes{job=\"a\"} or node_memory_MemTotal_bytes{job=\"b\"})",
            "(node_memory_MemTotal_bytes and node_memory_MemTotal_bytes{job=\"a\"}) > bool node_memory_MemTotal_bytes",
            "max_over_time(node_memory_MemTotal_bytes[5m]) / abs(node_memory_MemTotal_bytes and node_memory_MemTotal_bytes{job=\"a\"})"
        )) {
            assertThat(promql, joinKinds(planPrometheusLayout(promql)), hasItem(HashJoin.Kind.PROMQL_ONE_TO_ONE));
        }
    }

    /**
     * A set operator that matches on {@code __name__}, or stands under a match on it, compares the name each operand's series
     * carry, as level 5 writes it where the source stores none. The series of an {@code or} of different metrics carry one
     * per branch, which each branch writes into its labels where a node above reads the name, as a match on it, a
     * {@code group_left (__name__)} copying it or a {@code by (__name__)} does: once per series and step, above the branch's
     * aggregate, never for each document below it. A {@code by (__name__)} where no index maps the name stays rejected: the
     * grouping is nullified before translation.
     */
    public void testSetOperatorsAndMatchingOnMetricName() {
        assumeTrue("and, unless and a nested or require the time series metadata functions", containerFunctions());
        for (String query : List.of(
            "sum by (cluster) (network.eth0.tx) and on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
            "sum by (cluster) (network.eth0.tx) unless on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
            "sum by (cluster) (network.eth0.tx) or on (__name__, cluster) sum by (cluster) (network.eth0.rx)",
            "(sum by (cluster) (network.eth0.tx) unless sum by (cluster) (network.eth0.rx)) / on (__name__, cluster) "
                + "sum by (cluster) (network.cost)",
            "sum by (cluster, pod) (network.eth0.tx) * on (cluster) group_left (__name__) "
                + "(sum by (cluster) (network.eth0.rx) or sum by (cluster) (network.cost))",
            "network.eth0.tx and on (__name__, cluster, pod, region) network.eth0.rx",
            "network.eth0.tx or on (__name__, cluster, pod, region) network.eth0.rx",
            "network.eth0.tx unless on (__name__, cluster, pod, region) network.eth0.rx",
            "sum by (__name__, cluster) (network.eth0.tx) and on (__name__, cluster) sum by (__name__, cluster) (network.eth0.rx)",
            "(sum by (cluster) (network.eth0.tx) and on (cluster) sum by (__name__, cluster) (network.eth0.rx)) "
                + "/ on (__name__, cluster) sum by (cluster) (network.cost)",
            "(network.eth0.tx or network.eth0.tx{cluster=\"qa\"}) / on (__name__, cluster, pod, region) network.eth0.tx",
            "sum by (cluster) (network.eth0.tx or network.eth0.rx) and on (__name__, cluster) sum by (cluster) (network.eth0.tx)",
            "abs(network.eth0.tx or network.eth0.rx) / on (__name__, cluster, pod, region) network.eth0.tx",
            "(network.eth0.tx or network.eth0.rx) / on (__name__, cluster, pod, region) sum by (cluster, pod, region) (network.cost)",
            "(sum by (__name__, cluster) (network.eth0.tx) or sum by (cluster) (network.eth0.rx)) / on (__name__, cluster) "
                + "sum by (cluster) (network.cost)",
            "network.eth0.tx and on (__name__, cluster, pod, region) (network.eth0.tx or network.eth0.rx)",
            "((network.eth0.tx or network.eth0.rx) and network.cost) / on (__name__, cluster, pod, region) network.eth0.tx",
            "network.eth0.tx > on (cluster, pod, region) group_left (__name__) (network.eth0.rx or network.cost)"
        )) {
            LogicalPlan plan = planPromql("PROMQL index=k8s step=5m result=(" + query + ")");
            plan.forEachDown(
                TimeSeriesAggregate.class,
                aggregate -> assertFalse(
                    query,
                    aggregate.child()
                        .anyMatch(
                            p -> p instanceof Eval eval
                                && eval.fields().stream().anyMatch(f -> f.anyMatch(TimeSeriesMetadataSet.class::isInstance))
                        )
                )
            );
        }
        assertNotNull(
            planPrometheusLayout(
                "(node_memory_MemTotal_bytes or node_memory_MemAvailable_bytes) / on (__name__, job, instance) node_memory_MemTotal_bytes"
            )
        );
        // Where an index maps __name__ a by (__name__) groups by it; where none does the grouping is nullified, and the groups
        // of the branches' metrics would split under one label set.
        assertNotNull(planPrometheusLayout("sum by (__name__, job) (node_memory_MemTotal_bytes or node_memory_MemAvailable_bytes)"));
        assertNotNull(planPromql("PROMQL index=k8s step=5m result=(sum by (__name__) (abs(network.eth0.tx or network.eth0.rx)))"));
        for (String query : List.of(
            "sum by (__name__) (network.eth0.tx or network.eth0.rx)",
            "count by (__name__, cluster) (network.eth0.tx or network.eth0.rx)",
            "sum by (__name__, cluster) (network.eth0.tx or network.eth0.rx) / on (__name__, cluster) sum by (cluster) (network.cost)"
        )) {
            VerificationException e = assertThrows(
                query,
                VerificationException.class,
                () -> planPromql("PROMQL index=k8s step=5m result=(" + query + ")")
            );
            assertThat(query, e.getMessage(), containsString("grouping by __name__ over an or of different metrics is not supported"));
        }
    }

    /**
     * {@code unless} keeps the left series no right one matches. Its join keeps every left row, and the rows a right series
     * matched are filtered out rather than left without a value: a node above that does not read the value, as
     * {@code timestamp} or {@code limitk}, would otherwise take them for elements of the result.
     */
    public void testUnlessFiltersTheMatchedSeries() {
        assumeTrue("unless requires the time series metadata functions", containerFunctions());
        LogicalPlan plan = planPrometheusLayout("timestamp(node_memory_MemTotal_bytes unless node_memory_MemTotal_bytes{job=\"a\"})");
        List<HashJoin> joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        HashJoin join = joins.getFirst();
        assertThat(join.kind(), equalTo(HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER));
        Attribute rightValue = join.addedFields().getFirst();
        boolean filtersMatched = plan.collect(Filter.class)
            .stream()
            .anyMatch(filter -> filter.condition().anyMatch(e -> e instanceof IsNull isNull && isNull.field().semanticEquals(rightValue)));
        assertTrue("the rows a right series matched must be filtered: " + plan, filtersMatched);
    }

    /**
     * A union below the top level is the table of the frame it is translated in, so it exposes its step under the frame's
     * identity, as a join does. A scalar on either side of an operator over it, {@code time()}, an aggregate or a reduction
     * over that and a match beside it read the step by that identity: under another, their plan had a reference nothing
     * defined, which the optimizer fails.
     */
    public void testNodesOverNestedUnionReadItsStep() {
        assumeTrue("an or below the top level requires the time series metadata functions", containerFunctions());
        String union = "(node_memory_MemTotal_bytes or node_memory_MemAvailable_bytes)";
        for (String promql : List.of(
            union + " / 2",
            "2 * " + union,
            union + " / time()",
            "time() - " + union,
            union + " >= time()",
            "sum(" + union + " * 2)",
            "sum(2 * " + union + ")",
            "sum(-" + union + ")",
            "sum by (job) (100 < bool " + union + ")",
            "topk(3, 2 * " + union + ")",
            "(1000 * " + union + ") and node_memory_MemTotal_bytes{job=\"a\"}",
            "(1000 * " + union + ") + on (job, instance) node_memory_MemTotal_bytes"
        )) {
            assertThat(promql, planPrometheusLayout(promql).collect(UnionAll.class), hasSize(1));
        }
    }

    /**
     * With the time series metadata functions a union of branches of which one carries time series metadata lines them up as their
     * value, step and one time series metadata of all labels, and reads the labels the command declares out of it for every row: a
     * series has the same columns whichever branch it comes from, so over a range it is one series where the branches
     * alternate. Without the functions the branches line up under their own columns, as before.
     */
    public void testUnionOverTimeSeriesMetadataBranchHasOneRepresentation() {
        TransportVersion current = TransportVersion.current();
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (String promql : List.of(
            "sum by (job) (node_memory_MemTotal_bytes) or node_memory_MemAvailable_bytes * 2",
            "node_memory_MemAvailable_bytes * 2 or sum by (job) (node_memory_MemTotal_bytes)",
            "abs(node_memory_MemTotal_bytes) or vector(7)"
        )) {
            if (PromqlCommand.enableTsMetaFunctions(current)) {
                LogicalPlan plan = planPrometheusLayout(promql, current);
                List<UnionAll> unions = plan.collect(UnionAll.class);
                assertThat(promql, unions, hasSize(1));
                assertThat(promql, Expressions.names(unions.getFirst().output()), hasItem("$prom_labels"));
                assertThat(promql, Expressions.names(unions.getFirst().output()), not(hasItem("_timeseries")));
                TopNBy dedup = as(plan.collect(TopNBy.class).getFirst(), TopNBy.class);
                assertThat(promql, Expressions.names(dedup.groupings()), containsInAnyOrder("step", TranslationContext.SIGNATURE));
                // the columns the command declares are read out of that time series metadata above the union
                assertThat(promql, Expressions.names(plan.output()), hasItem("_timeseries"));
            }
            LogicalPlan released = planPrometheusLayout(promql, old);
            List<UnionAll> unions = released.collect(UnionAll.class);
            assertThat(promql, unions, hasSize(1));
            assertThat(promql, Expressions.names(unions.getFirst().output()), hasItem("_timeseries"));
            assertThat(promql, Expressions.names(unions.getFirst().output()), not(hasItem("$prom_labels")));
            TopNBy dedup = as(released.collect(TopNBy.class).getFirst(), TopNBy.class);
            assertThat(promql, Expressions.names(dedup.groupings()), hasItem("_timeseries"));
            assertThat(promql, Expressions.names(dedup.groupings()), not(hasItem(TranslationContext.SIGNATURE)));
        }
    }

    private static List<HashJoin.Kind> joinKinds(LogicalPlan plan) {
        return plan.collect(HashJoin.class).stream().map(HashJoin::kind).toList();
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
        String labels = PromqlCommand.enableTsMetaFunctions(current) ? "$prom_sig" : "labels.job";
        assertThat(unionKeys(planPrometheusLayout(arithmetic, current)), equalTo(List.of(labels, "step")));
        assertThat(unionKeys(planPrometheusLayout(arithmetic, old)), equalTo(List.of("labels.job", "step")));
        assertThat(unionKeys(planPrometheusLayout(reduction, current)), equalTo(List.of(series, "step")));
        assertThat(unionKeys(planPrometheusLayout(reduction, old)), equalTo(List.of("_timeseries", "step")));
    }

    /**
     * Asserts, with and without the label container functions, that each branch of the union outputs no column but the
     * value, {@code keys} and the branch tag, and that the dedup groups on exactly {@code keys}, given in their order. With
     * the functions a branch also carries the signature of its labels, or lines up as one time series metadata of all its labels where
     * an operand keeps them in {@code _timeseries}, and the dedup groups on the step and the signature.
     */
    private void assertUnionKeys(String promql, String... keys) {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (TransportVersion version : List.of(TransportVersion.current(), old)) {
            boolean functions = PromqlCommand.enableTsMetaFunctions(version);
            List<String> grouped = functions ? List.of(TranslationContext.SIGNATURE, "step") : List.of(keys);
            List<String> labels = functions ? List.of(TranslationContext.SIGNATURE, "$prom_labels") : List.of();
            LogicalPlan plan = tsAnalyzer().minimumTransportVersion(version).query("PROMQL index=k8s step=1m v=(" + promql + ")");
            List<UnionAll> unions = plan.collect(UnionAll.class);
            assertThat(promql, unions, hasSize(1));
            for (LogicalPlan branch : unions.getFirst().children()) {
                for (Attribute column : branch.output()) {
                    String name = column.name();
                    boolean result = name.equals("v") || List.of(keys).contains(name) || grouped.contains(name) || labels.contains(name);
                    assertTrue(promql + " carries [" + name + "]", result || name.equals("_branch"));
                }
            }
            assertThat(promql, unionKeys(plan), equalTo(grouped));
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
