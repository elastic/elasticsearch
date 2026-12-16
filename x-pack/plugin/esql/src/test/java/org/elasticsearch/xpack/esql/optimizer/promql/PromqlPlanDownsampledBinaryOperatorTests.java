/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.scalar.BinaryScalarFunction;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Ceil;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Binary operators between aggregations over a data stream that holds a downsampled backing index. There every metric
 * is a union of {@code double} (raw backing indices) and {@code aggregate_metric_double} (the downsampled one), which
 * the analyzer only resolves after the PromQL plan is translated. Folding both operands into one aggregate, joining them
 * for vector matching and merging them for {@code or} must still bind the operator to each operand's value.
 */
public class PromqlPlanDownsampledBinaryOperatorTests extends AbstractPromqlPlanOptimizerTests {

    private static final String DATA_STREAM = "metrics-repro.prometheus-default";
    private static final String RAW_INDEX = ".ds-metrics-repro.prometheus-default-000002";
    private static final String DOWNSAMPLED_INDEX = "downsample-5m-.ds-metrics-repro.prometheus-default-000001";

    public PromqlPlanDownsampledBinaryOperatorTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testSingleAggregationOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
    }

    public void testAggregationAndScalarOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) / 2");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
    }

    public void testBinaryAcrossAggregationsOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) / sum(metric_b)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", false);
        assertOperand(operands.getLast(), Sum.class, "metric_b", false);
    }

    public void testBinaryAcrossSameAggregationOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) - sum(metric_a)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        singleOuterAggregate(plan);
        List<Expression> operands = resolvedOperands(plan, Sub.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", false);
        assertOperand(operands.getLast(), Sum.class, "metric_a", false);
    }

    public void testBinaryAcrossGroupedAggregationsOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("max by (hostname) (metric_a) / max by (hostname) (metric_b)");
        assertThat(outputNames(plan), containsInAnyOrder("result", "step", "hostname"));
        assertThat(countAggregates(singleOuterAggregate(plan), Max.class), equalTo(2L));
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Max.class, "metric_a", false);
        assertOperand(operands.getLast(), Max.class, "metric_b", false);
    }

    public void testBinaryAcrossAggregationsWithFunctionOnLeftOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("ceil(sum(metric_a)) / sum(metric_b)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", true);
        assertOperand(operands.getLast(), Sum.class, "metric_b", false);
    }

    public void testBinaryAcrossAggregationsWithFunctionOnRightOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) / ceil(sum(metric_b))");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", false);
        assertOperand(operands.getLast(), Sum.class, "metric_b", true);
    }

    /** The {@code _prometheus} API names the result column {@code value}, the name each operand's own value column has too. */
    public void testBinaryAcrossAggregationsIntoValueColumnOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("value", "ceil(sum(metric_a)) / sum(metric_b)");
        assertThat(outputNames(plan), equalTo(List.of("value", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", true);
        assertOperand(operands.getLast(), Sum.class, "metric_b", false);
    }

    public void testVectorMatchingOnOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("max by (hostname) (metric_a) / on (hostname) max by (hostname) (metric_b)");
        assertThat(outputNames(plan), containsInAnyOrder("result", "step", "hostname"));
        assertResolvedJoin(plan);
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Max.class, "metric_a", false);
        assertOperand(operands.getLast(), Max.class, "metric_b", false);
    }

    public void testVectorMatchingGroupLeftOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum by (hostname, job) (metric_a) / on (hostname) group_left sum by (hostname) (metric_b)");
        assertThat(outputNames(plan), containsInAnyOrder("result", "step", "hostname", "job"));
        assertResolvedJoin(plan);
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", false);
        assertOperand(operands.getLast(), Sum.class, "metric_b", false);
    }

    /** Operands over different label sets match like Prometheus does, through a join rather than a shared aggregate. */
    public void testMismatchedLabelSetsOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum by (hostname) (metric_a) / sum(metric_b)");
        assertThat(outputNames(plan), containsInAnyOrder("result", "step", "hostname"));
        assertResolvedJoin(plan);
        List<Expression> operands = resolvedOperands(plan, Div.class);
        assertOperand(operands.getFirst(), Sum.class, "metric_a", false);
        assertOperand(operands.getLast(), Sum.class, "metric_b", false);
    }

    public void testOrOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) or sum(metric_b)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        List<UnionAll> unions = plan.collect(UnionAll.class);
        assertThat(unions, hasSize(1));
        UnionAll union = unions.getFirst();
        Attribute value = union.output().stream().filter(a -> a.name().equals("result")).findFirst().orElseThrow();
        assertThat(value.dataType(), equalTo(DataType.DOUBLE));
        assertThat(union.children(), hasSize(2));
        assertThat(metricsRead(union.children().getFirst()), equalTo(Set.of("metric_a")));
        assertThat(metricsRead(union.children().getLast()), equalTo(Set.of("metric_b")));
    }

    /**
     * A fold nested in the right operand names its columns apart from the enclosing fold's: reusing a name would shadow the
     * left operand's column, which is still bound by name, and the numerator would silently read {@code metric_b}.
     */
    public void testNestedFoldsOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("ceil(abs(sum(metric_a))) / (ceil(sum(metric_b)) + sum(metric_a))");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        singleOuterAggregate(plan);
        List<Expression> operands = resolvedOperands(plan, Div.class);
        Expression numerator = operands.getFirst();
        assertOperand(numerator, Sum.class, "metric_a", true);
        assertTrue(numerator.toString(), numerator.anyMatch(Abs.class::isInstance));
        Expression denominator = operands.getLast();
        assertThat(denominator.toString(), metricsRead(denominator), equalTo(Set.of("metric_a", "metric_b")));
        List<Add> sums = denominator.collect(Add.class);
        assertThat(denominator.toString(), sums, hasSize(1));
        assertOperand(sums.getFirst().left(), Sum.class, "metric_b", true);
        assertOperand(sums.getFirst().right(), Sum.class, "metric_a", false);
    }

    private LogicalPlan planDownsampled(String promql) {
        return planDownsampled("result", promql);
    }

    /**
     * Plans {@code promql} into {@code column} against a Prometheus remote-write data stream whose first backing index was
     * downsampled: each metric is {@code double} in the raw backing index and {@code aggregate_metric_double} in the
     * downsampled one.
     */
    private LogicalPlan planDownsampled(String column, String promql) {
        assumeTrue("requires implicit aggregate_metric_double casting", EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled());
        EsField hostname = dimension("hostname");
        EsField job = dimension("job");
        EsField metricA = downsampledMetric("metric_a");
        EsField metricB = downsampledMetric("metric_b");
        Map<String, EsField> mapping = Map.of(
            "@timestamp",
            DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            hostname.getName(),
            hostname,
            job.getName(),
            job,
            metricA.getName(),
            metricA,
            metricB.getName(),
            metricB
        );
        EsIndex index = new EsIndex(
            DATA_STREAM,
            mapping,
            Map.of(
                RAW_INDEX,
                new IndexProperties(IndexMode.TIME_SERIES, 0),
                DOWNSAMPLED_INDEX,
                new IndexProperties(IndexMode.TIME_SERIES, 0)
            ),
            Map.of(),
            Map.of()
        );
        LogicalPlan analyzed = tsAnalyzer().addIndex(index)
            .query("PROMQL index=" + DATA_STREAM + " step=1m " + column + "=(" + promql + ")");
        return logicalOptimizerWithLatestVersion.optimize(analyzed);
    }

    private static EsField downsampledMetric(String name) {
        return new InvalidMappedField(
            name,
            Map.of(DataType.DOUBLE.typeName(), Set.of(RAW_INDEX), DataType.AGGREGATE_METRIC_DOUBLE.typeName(), Set.of(DOWNSAMPLED_INDEX)),
            EsField.TimeSeriesFieldType.METRIC
        );
    }

    private static List<String> outputNames(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::name).toList();
    }

    /** Both operands fold into a single aggregate above the time series aggregation. */
    private static Aggregate singleOuterAggregate(LogicalPlan plan) {
        List<Aggregate> outer = plan.collect(Aggregate.class).stream().filter(a -> a instanceof TimeSeriesAggregate == false).toList();
        assertThat("both operands should fold into a single outer Aggregate", outer, hasSize(1));
        return outer.getFirst();
    }

    /**
     * The operands match through a single join, which carries the build side's value as a resolved column: the physical plan
     * reads the added fields, not the join's output.
     */
    private static void assertResolvedJoin(LogicalPlan plan) {
        List<HashJoin> joins = plan.collect(HashJoin.class);
        assertThat(joins, hasSize(1));
        List<Attribute> added = joins.getFirst().addedFields();
        assertTrue(added.toString(), added.stream().allMatch(Attribute::resolved));
        assertTrue(added.toString(), added.stream().anyMatch(a -> a.dataType() == DataType.DOUBLE));
    }

    private static long countAggregates(Aggregate aggregate, Class<?> function) {
        return aggregate.aggregates().stream().filter(e -> e.anyMatch(function::isInstance)).count();
    }

    /**
     * The left and right arguments of the plan's single {@code operator}, each with every reference replaced by the
     * expression that defines it, down to the fields the aggregates read. This shows which aggregate, and which function
     * over it, each side of the operator is bound to.
     */
    private static List<Expression> resolvedOperands(LogicalPlan plan, Class<? extends BinaryScalarFunction> operator) {
        List<? extends BinaryScalarFunction> operators = binaryOperators(plan, operator);
        assertThat(operators, hasSize(1));
        Map<NameId, Expression> definitions = new HashMap<>();
        plan.forEachExpressionDown(Alias.class, alias -> definitions.put(alias.id(), alias.child()));
        BinaryScalarFunction binary = operators.getFirst();
        return List.of(inline(binary.left(), definitions, 0), inline(binary.right(), definitions, 0));
    }

    private static Expression inline(Expression expression, Map<NameId, Expression> definitions, int depth) {
        assertTrue("references should not loop", depth < 32);
        return expression.transformUp(ReferenceAttribute.class, reference -> {
            Expression definition = definitions.get(reference.id());
            return definition == null ? reference : inline(definition, definitions, depth + 1);
        });
    }

    /** One side of the operator reads only {@code metric}, through {@code aggregate}, under {@code ceil} or not. */
    private static void assertOperand(Expression operand, Class<?> aggregate, String metric, boolean ceil) {
        Set<String> metrics = new TreeSet<>();
        operand.forEachDown(FieldAttribute.class, field -> addMetric(field, metrics));
        assertThat(operand.toString(), metrics, equalTo(Set.of(metric)));
        assertTrue(operand.toString(), operand.anyMatch(aggregate::isInstance));
        assertThat(operand.toString(), operand.anyMatch(Ceil.class::isInstance), equalTo(ceil));
    }

    /** The metrics a plan aggregates. Its relation lists every field, so only the aggregates tell which ones it reads. */
    private static Set<String> metricsRead(LogicalPlan plan) {
        Set<String> metrics = new TreeSet<>();
        for (Aggregate aggregate : plan.collect(Aggregate.class)) {
            for (Expression expression : aggregate.aggregates()) {
                expression.forEachDown(FieldAttribute.class, field -> addMetric(field, metrics));
            }
        }
        return metrics;
    }

    /** The metrics an operand reads, once its references are inlined. */
    private static Set<String> metricsRead(Expression operand) {
        Set<String> metrics = new TreeSet<>();
        operand.forEachDown(FieldAttribute.class, field -> addMetric(field, metrics));
        return metrics;
    }

    private static void addMetric(FieldAttribute field, Set<String> metrics) {
        if (field.fieldName().string().startsWith("metric_")) {
            metrics.add(field.fieldName().string());
        }
    }

    private static <T> List<T> binaryOperators(LogicalPlan plan, Class<T> operator) {
        return plan.collect(Eval.class)
            .stream()
            .flatMap(e -> e.fields().stream())
            .map(Alias::unwrap)
            .filter(operator::isInstance)
            .map(operator::cast)
            .toList();
    }
}
