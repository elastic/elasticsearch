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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Binary operators between aggregations over a data stream that holds a downsampled backing index. There every metric
 * is a union of {@code double} (raw backing indices) and {@code aggregate_metric_double} (the downsampled one), which
 * the analyzer only resolves after the PromQL plan is translated. Folding both operands into one aggregate must still
 * bind the operator to each operand's value.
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
        assertThat(binaryOperators(plan, Div.class), hasSize(1));
    }

    public void testBinaryAcrossSameAggregationOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) - sum(metric_a)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        singleOuterAggregate(plan);
        assertThat(binaryOperators(plan, Sub.class), hasSize(1));
    }

    public void testBinaryAcrossGroupedAggregationsOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("max by (hostname) (metric_a) / max by (hostname) (metric_b)");
        assertThat(outputNames(plan), containsInAnyOrder("result", "step", "hostname"));
        assertThat(countAggregates(singleOuterAggregate(plan), Max.class), equalTo(2L));
        assertThat(binaryOperators(plan, Div.class), hasSize(1));
    }

    public void testBinaryAcrossAggregationsWithFunctionOnLeftOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("ceil(sum(metric_a)) / sum(metric_b)");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
    }

    public void testBinaryAcrossAggregationsWithFunctionOnRightOverDownsampledIndex() {
        LogicalPlan plan = planDownsampled("sum(metric_a) / ceil(sum(metric_b))");
        assertThat(outputNames(plan), equalTo(List.of("result", "step")));
        assertThat(countAggregates(singleOuterAggregate(plan), Sum.class), equalTo(2L));
    }

    /**
     * Plans {@code promql} against a Prometheus remote-write data stream whose first backing index was downsampled: each
     * metric is {@code double} in the raw backing index and {@code aggregate_metric_double} in the downsampled one.
     */
    private LogicalPlan planDownsampled(String promql) {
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
        LogicalPlan analyzed = tsAnalyzer().addIndex(index).query("PROMQL index=" + DATA_STREAM + " step=1m result=(" + promql + ")");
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

    private static long countAggregates(Aggregate aggregate, Class<?> function) {
        return aggregate.aggregates().stream().filter(e -> e.anyMatch(function::isInstance)).count();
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
