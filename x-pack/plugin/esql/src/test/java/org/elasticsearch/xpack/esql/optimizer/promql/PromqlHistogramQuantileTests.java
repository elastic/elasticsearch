/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Changes;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PromqlHistogramQuantile;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.histogram.ExtractHistogramComponent;
import org.elasticsearch.xpack.esql.expression.function.scalar.histogram.HistogramPercentile;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

public class PromqlHistogramQuantileTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlHistogramQuantileTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testHistogramQuantileWithoutLeAfterAggregationResolves() {
        LogicalPlan plan = planHistogramPromql(
            "PROMQL index=prom_hist step=1m result=(histogram_quantile(0.9, sum by (job) (request_duration_seconds_bucket)))"
        );
        assertTrue(plan.resolved());
        assertWarnings("histogram_quantile: input vector has no le label; no buckets to evaluate");
    }

    public void testHistogramQuantileDropsLeFromExplicitGroupingOutput() {
        assertThat(
            outputColumns(
                planHistogramPromql(
                    "PROMQL index=prom_hist step=1m result=(histogram_quantile(0.9, sum by (job, le) (request_duration_seconds_bucket)))"
                )
            ),
            equalTo(List.of("result", "step", "job"))
        );
    }

    public void testHistogramQuantileLowersToPromqlHistogramQuantileAggregate() {
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=1m result=(histogram_quantile(0.9, sum by (job, le) (request_duration_seconds_bucket)))",
            false
        );
        List<PromqlHistogramQuantile> quantiles = collectQuantiles(translated);

        assertThat(quantiles, hasSize(1));
        assertThat(quantiles.getFirst().upperBound().dataType(), equalTo(DataType.KEYWORD));
        // The upper bound is a synthetic internal column carrying the raw `le` bucket label.
        assertThat(quantiles.getFirst().upperBound().collect(Attribute.class).getFirst().name(), containsString("le"));
        assertThat(as(quantiles.getFirst().quantile().fold(FoldContext.small()), Double.class), equalTo(0.9));
        // The bucket count is always coerced to double, since the aggregator only consumes double counts.
        assertThat(quantiles.getFirst().field().dataType(), equalTo(DataType.DOUBLE));
    }

    public void testHistogramQuantileCastsLongBucketCountsToDouble() {
        // request_count_bucket is a long-typed counter; the lowered aggregate must still receive double counts.
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=1m result=(histogram_quantile(0.9, request_count_bucket))",
            false
        );
        List<PromqlHistogramQuantile> quantiles = collectQuantiles(translated);

        assertThat(quantiles, hasSize(1));
        assertThat(quantiles.getFirst().field().dataType(), equalTo(DataType.DOUBLE));
    }

    public void testHistogramQuantileWithRateWidensTimestampFilterForRangeLookback() {
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=5m start=\"2024-05-10T00:10:00Z\" end=\"2024-05-10T00:10:00Z\" "
                + "result=(histogram_quantile(0.9, sum by (job, le) (rate(request_duration_seconds_bucket[5m]))))",
            false
        );
        Filter sourceFilter = translated.collect(Filter.class)
            .stream()
            .filter(filter -> filter.child() instanceof EsRelation)
            .findFirst()
            .orElseThrow();
        And condition = as(sourceFilter.condition(), And.class);

        Object lowerBound = comparisonValue(condition, GreaterThanOrEqual.class);
        Object upperBound = comparisonValue(condition, LessThanOrEqual.class);

        assertThat(lowerBound, equalTo(Instant.parse("2024-05-10T00:05:00Z").toEpochMilli()));
        assertThat(upperBound, equalTo(Instant.parse("2024-05-10T00:10:00Z").toEpochMilli()));
    }

    public void testSumHistogramQuantileUsesOuterAggregateOverPromqlHistogramQuantile() {
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=5m start=\"2024-05-10T00:10:00Z\" end=\"2024-05-10T00:10:00Z\" "
                + "result=(sum(histogram_quantile(0.5, rate(request_duration_seconds_bucket[5m]))) by (job))",
            false
        );

        var outerAggs = translated.collect(Aggregate.class)
            .stream()
            .filter(aggregate -> aggregate instanceof TimeSeriesAggregate == false)
            .toList();
        // rate materialization, histogram_quantile, and sum(...) by (job) each add an Aggregate.
        assertThat(outerAggs, hasSize(3));
        assertThat(
            outerAggs.stream().anyMatch(aggregate -> aggregate.aggregates().stream().anyMatch(agg -> agg.anyMatch(Sum.class::isInstance))),
            equalTo(true)
        );

        assertThat(collectQuantiles(translated), hasSize(1));
    }

    /**
     * A relabel below the histogram rewrites the stored {@code instance}. The enclosing {@code by (job)} does not ask for it, but
     * the buckets regroup by the rewritten column: the series still holds the old value, so regrouping by the series alone
     * splits the buckets by the old {@code instance}.
     */
    public void testHistogramQuantileOverRelabelRegroupsByTheRewrittenLabel() {
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=5m start=\"2024-05-10T00:10:00Z\" end=\"2024-05-10T00:10:00Z\" "
                + "result=(sum by (job) (histogram_quantile(0.9, label_replace(request_duration_seconds_bucket, \"instance\", \"\", "
                + "\"instance\", \".*\"))))",
            false
        );
        Aggregate histogram = translated.collect(Aggregate.class)
            .stream()
            .filter(aggregate -> aggregate.aggregates().stream().anyMatch(agg -> agg.anyMatch(PromqlHistogramQuantile.class::isInstance)))
            .findFirst()
            .orElseThrow();
        // The buckets regroup by packed keys: the closest PackDims below the histogram's aggregate lists the key columns.
        PackDims keys = histogram.child().collect(PackDims.class).getFirst();
        assertThat(keys.dims().stream().map(Attribute::name).toList(), hasItem("instance"));
    }

    public void testHistogramQuantileRateWithoutLePreservesTimeseriesOutput() {
        LogicalPlan plan = planHistogramPromqlNoLe(
            "PROMQL index=prom_hist_no_le step=5m start=\"2024-05-10T00:10:00Z\" end=\"2024-05-10T00:10:00Z\" "
                + "result=(histogram_quantile(0.9, rate(request_duration_seconds_bucket[5m])))"
        );
        assertTrue(plan.resolved());
        assertWarnings("histogram_quantile: input vector has no le label; no buckets to evaluate");
        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem(MetadataAttribute.TIMESERIES));
    }

    public void testHistogramQuantileImplicitLeUsesAttributeForUpperBound() {
        LogicalPlan translated = planHistogramPromql(
            "PROMQL index=prom_hist step=5m result=(histogram_quantile(0.9, rate(request_duration_seconds_bucket[5m])))",
            false
        );
        // The implicit bucket label must be carried as an attribute, not folded into a literal placeholder.
        PromqlHistogramQuantile quantile = collectQuantiles(translated).getFirst();

        assertThat(quantile.upperBound().collect(Attribute.class), not(empty()));
        assertThat(quantile.upperBound().collect(Literal.class), empty());
    }

    public void testExpHistogramQuantileUsesHistogramPercentile() {
        LogicalPlan translated = planExpHistogramPromql("PROMQL index=exp_histo step=1m result=(histogram_quantile(0.9, responseTime))");
        List<HistogramPercentile> percentiles = new ArrayList<>();
        translated.forEachExpressionDown(HistogramPercentile.class, percentiles::add);
        assertThat(percentiles, hasSize(1));
        assertThat(percentiles.getFirst().dataType(), equalTo(DataType.DOUBLE));

        assertThat(outputColumns(translated), equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES)));
    }

    public void testExpHistogramQuantileZeroUsesMin() {
        LogicalPlan translated = planExpHistogramPromql("PROMQL index=exp_histo step=1m result=(histogram_quantile(0.0, responseTime))");
        List<ExtractHistogramComponent> components = new ArrayList<>();
        translated.forEachExpressionDown(ExtractHistogramComponent.class, components::add);
        assertThat(components, hasSize(1));
        assertThat(components.getFirst().dataType(), equalTo(DataType.DOUBLE));
        assertThat(
            components.getFirst().componentOrdinal(),
            equalTo(new Literal(Source.EMPTY, ExponentialHistogramBlock.Component.MIN.ordinal(), DataType.INTEGER))
        );
        assertThat(outputColumns(translated), equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES)));
    }

    public void testExpHistogramQuantileOneUsesMax() {
        LogicalPlan translated = planExpHistogramPromql("PROMQL index=exp_histo step=1m result=(histogram_quantile(1.0, responseTime))");
        List<ExtractHistogramComponent> components = new ArrayList<>();
        translated.forEachExpressionDown(ExtractHistogramComponent.class, components::add);
        assertThat(components, hasSize(1));
        assertThat(components.getFirst().dataType(), equalTo(DataType.DOUBLE));
        assertThat(
            components.getFirst().componentOrdinal(),
            equalTo(new Literal(Source.EMPTY, ExponentialHistogramBlock.Component.MAX.ordinal(), DataType.INTEGER))
        );
        assertThat(outputColumns(translated), equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES)));
    }

    public void testExpHistogramQuantileFoldableExpressionUsesMax() {
        LogicalPlan translated = planExpHistogramPromql(
            "PROMQL index=exp_histo step=1m result=(histogram_quantile(2.0 * 0.5, responseTime))"
        );
        List<ExtractHistogramComponent> components = new ArrayList<>();
        translated.forEachExpressionDown(ExtractHistogramComponent.class, components::add);
        assertThat(components, hasSize(1));
        assertThat(components.getFirst().dataType(), equalTo(DataType.DOUBLE));
        assertThat(
            components.getFirst().componentOrdinal(),
            equalTo(new Literal(Source.EMPTY, ExponentialHistogramBlock.Component.MAX.ordinal(), DataType.INTEGER))
        );
        assertThat(outputColumns(translated), equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES)));
    }

    public void testExpHistogramQuantileWithIncrease() {
        LogicalPlan translated = planExpHistogramPromql(
            "PROMQL index=exp_histo step=1m result=(histogram_quantile(0.5, increase(responseTime[5m])))"
        );
        List<HistogramPercentile> percentiles = new ArrayList<>();
        translated.forEachExpressionDown(HistogramPercentile.class, percentiles::add);
        assertThat(percentiles, hasSize(1));
        assertThat(percentiles.getFirst().dataType(), equalTo(DataType.DOUBLE));

        assertThat(outputColumns(translated), equalTo(List.of("result", "step", MetadataAttribute.TIMESERIES)));
    }

    public void testChangesSupportsExpHistogramInput() {
        assumeTrue("Requires PROMQL_CHANGES capability", EsqlCapabilities.Cap.PROMQL_CHANGES.isEnabled());
        LogicalPlan translated = planExpHistogramPromql("PROMQL index=exp_histo step=1m result=(changes(responseTime[5m]))");
        List<Changes> changes = new ArrayList<>();
        translated.forEachExpressionDown(Changes.class, changes::add);

        assertThat(changes, hasSize(1));
        assertThat(changes.getFirst().field().dataType(), equalTo(DataType.EXPONENTIAL_HISTOGRAM));
        assertThat(changes.getFirst().dataType(), equalTo(DataType.LONG));
    }

    public void testExpHistogramQuantileWithSumAcrossSeries() {
        LogicalPlan translated = planExpHistogramPromql(
            "PROMQL index=exp_histo step=1m result=(sum(histogram_quantile(0.5, responseTime)))"
        );
        List<HistogramPercentile> percentiles = new ArrayList<>();
        translated.forEachExpressionDown(HistogramPercentile.class, percentiles::add);
        assertThat(percentiles, hasSize(1));
        assertThat(percentiles.getFirst().dataType(), equalTo(DataType.DOUBLE));

        assertThat(outputColumns(translated), equalTo(List.of("result", "step")));
    }

    private LogicalPlan planHistogramPromql(String query) {
        return planHistogramPromql(query, true);
    }

    private LogicalPlan planHistogramPromql(String query, boolean optimize) {
        LogicalPlan analyzed = analyzerWithEnrichPolicies().addIndex(
            "prom_hist",
            "mapping-promql-classic-histogram.json",
            IndexMode.TIME_SERIES
        ).query(query);
        return optimize ? logicalOptimizer.optimize(analyzed) : analyzed;
    }

    private LogicalPlan planHistogramPromqlNoLe(String query) {
        return planHistogramPromqlNoLe(query, true);
    }

    private LogicalPlan planHistogramPromqlNoLe(String query, boolean optimize) {
        LogicalPlan analyzed = analyzerWithEnrichPolicies().addIndex(
            "prom_hist_no_le",
            "mapping-promql-histogram-no-le.json",
            IndexMode.TIME_SERIES
        ).query(query);
        return optimize ? logicalOptimizer.optimize(analyzed) : analyzed;
    }

    private LogicalPlan planExpHistogramPromql(String query) {
        return planExpHistogramPromql(query, true);
    }

    private LogicalPlan planExpHistogramPromql(String query, boolean optimize) {
        LogicalPlan analyzed = analyzerWithEnrichPolicies().addIndex("exp_histo", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .query(query);
        return optimize ? logicalOptimizer.optimize(analyzed) : analyzed;
    }

    private static List<PromqlHistogramQuantile> collectQuantiles(LogicalPlan plan) {
        return plan.collect(Aggregate.class)
            .stream()
            .flatMap(aggregate -> aggregate.aggregates().stream())
            .flatMap(namedExpression -> namedExpression.collect(PromqlHistogramQuantile.class).stream())
            .toList();
    }

    private static List<String> outputColumns(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::name).toList();
    }

    private static Object comparisonValue(And condition, Class<?> comparisonType) {
        return comparisonRight(condition, comparisonType).fold(FoldContext.small());
    }

    private static Expression comparisonRight(And condition, Class<?> comparisonType) {
        for (Expression expression : List.of(condition.left(), condition.right())) {
            if (comparisonType == GreaterThanOrEqual.class && expression instanceof GreaterThanOrEqual greaterThanOrEqual) {
                return greaterThanOrEqual.right();
            }
            if (comparisonType == LessThanOrEqual.class && expression instanceof LessThanOrEqual lessThanOrEqual) {
                return lessThanOrEqual.right();
            }
        }
        throw new AssertionError("Missing comparison " + comparisonType.getSimpleName());
    }
}
