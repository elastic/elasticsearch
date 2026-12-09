/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.promql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.TimeSeriesMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RegexMatch;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PromqlHistogramQuantile;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.Re2Like;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

public class PromqlPlanSelectorTests extends AbstractPromqlPlanOptimizerTests {

    public PromqlPlanSelectorTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * Regression guard for the promcheck "Unknown column [label]" failures: {@code sum by (<absent>) (metric)}
     * must drop the absent grouping label rather than emit a dangling reference. Strict {@link UnmappedResolution#DEFAULT}
     * is used on purpose; the lenient {@code NULLIFY} mode most PromQL tests run with hides the dangling reference.
     */
    public void testGroupByAbsentLabelIsDropped() {
        var analyzed = analyzerWithEnrichPolicies().addK8s()
            .unmappedResolution(UnmappedResolution.DEFAULT)
            .query("PROMQL index=k8s step=1m result=(sum by (missing_label) (network.bytes_in))");
        var optimized = logicalOptimizer.optimize(analyzed);
        assertThat(outputColumns(optimized), equalTo(List.of("result", "step")));
        assertNoUnresolvedAttributes(optimized);
    }

    /**
     * A grouping label that collides with a metric field of the same name is not a real label, so it must be
     * dropped: the output carries only result and step, not a {@code name} column derived from the counter.
     * The grouping-key assertion is the stronger guard: the projection alone could be sanitized downstream, but
     * grouping the aggregate by a metric value would silently change the result, so {@code name} must not appear
     * as a grouping key either.
     */
    public void testGroupByMetricNamedLabelIsDropped() {
        var plan = planPromqlMetricNamedLabel("PROMQL index=metrics step=30s result=(sum by (name) (container_cpu_usage_seconds_total))");
        assertThat(outputColumns(plan), equalTo(List.of("result", "step")));
        assertThat(groupingKeyNames(plan), not(hasItem("name")));
    }

    /**
     * A {@code by} of a reduction naming a label that collides with a metric field ranks within one partition: the
     * partition is no grouping key of the aggregate below, which would rank each series by its own value.
     */
    public void testReductionByMetricNamedLabelIsOnePartition() {
        assumeTrue("Requires PROMQL_TOPK capability", EsqlCapabilities.Cap.PROMQL_TOPK.isEnabled());
        var plan = planPromqlMetricNamedLabel(
            "PROMQL index=metrics step=30s result=(topk by (name) (1, container_cpu_usage_seconds_total))"
        );
        assertThat(plan.collect(TopNBy.class), hasSize(1));
        assertThat(groupingKeyNames(plan), not(hasItem("name")));
        assertThat(fieldsRead(plan), not(hasItem("name")));
    }

    /**
     * Remote write maps metrics as a passthrough above labels, so the metric {@code status} takes the bare name of the label
     * {@code status}. A grouping and a matcher still read the label, the dimension {@code labels.status}, and a grouping
     * outputs it under the name the query gives it, with and without the label container functions.
     */
    public void testLabelNamedLikeAMetricReadsTheLabel() {
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (TransportVersion version : List.of(old, TransportVersion.current())) {
            var grouped = planLabelNamedLikeAMetric("PROMQL index=prometheus step=1m result=(sum by (status) (http_requests))", version);
            assertThat(outputColumns(grouped), equalTo(List.of("result", "step", "status")));
            assertThat(fieldsRead(grouped), allOf(hasItem("labels.status"), not(hasItem("status"))));

            var matched = planLabelNamedLikeAMetric("PROMQL index=prometheus step=1m result=(http_requests{status=\"ok\"})", version);
            var matcher = collectInnermostSelectorFilter(matched, Equals.class);
            assertThat(as(matcher.left(), FieldAttribute.class).name(), equalTo("labels.status"));
            assertThat(fieldsRead(matched), not(hasItem("status")));

            var dropped = planLabelNamedLikeAMetric(
                "PROMQL index=prometheus step=1m result=(sum without (status) (http_requests))",
                version
            );
            List<String> excluded = new ArrayList<>();
            dropped.forEachExpressionDown(TimeSeriesMetadataAttribute.class, series -> excluded.addAll(series.excludedFields()));
            assertThat(excluded, allOf(hasItem("labels.status"), not(hasItem("status"))));

            // the metric itself, selected next to the label of its name
            var metric = planLabelNamedLikeAMetric(
                "PROMQL index=prometheus step=1m result=(sum by (status) (status{status=\"\"}))",
                version
            );
            assertThat(outputColumns(metric), equalTo(List.of("result", "step", "status")));
            assertThat(fieldsRead(metric), allOf(hasItem("labels.status"), hasItem("status")));
            var absent = collectInnermostSelectorFilter(metric, IsNull.class);
            assertThat(as(absent.field(), FieldAttribute.class).name(), equalTo("labels.status"));
        }
    }

    /**
     * The nodes of one command naming a label that a metric shadows name one attribute, so they agree on its column: an
     * operator between two aggregates outputs the label once, an outer aggregate regroups by the column of the inner one,
     * and the commands after {@code PROMQL} read the label by the name the query gives it.
     */
    public void testLabelNamedLikeAMetricIsOneColumn() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        TransportVersion old = TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
        for (TransportVersion version : List.of(old, TransportVersion.current())) {
            for (String promql : List.of(
                "sum by (status) (http_requests) + sum by (status) (http_requests)",
                "sum by (status) (http_requests) / on (status) sum by (status) (http_requests)",
                "max by (status) (sum by (status, job) (http_requests))"
            )) {
                var plan = planLabelNamedLikeAMetric("PROMQL index=prometheus step=1m result=(" + promql + ")", version);
                assertThat(promql, outputColumns(plan), equalTo(List.of("result", "step", "status")));
                assertThat(promql, fieldsRead(plan), allOf(hasItem("labels.status"), not(hasItem("status"))));
            }
            var filtered = planLabelNamedLikeAMetric(
                "PROMQL index=prometheus step=1m result=(sum by (status) (http_requests)) | WHERE status == \"ok\" | KEEP status, result",
                version
            );
            assertThat(outputColumns(filtered), equalTo(List.of("status", "result")));
            assertThat(fieldsRead(filtered), allOf(hasItem("labels.status"), not(hasItem("status"))));
        }
    }

    public void testHistogramQuantileExplicitLeUsesOuterAggregate() {
        var plan = planPromqlClassicHistogram(
            "PROMQL index=histograms step=1m result=(histogram_quantile(0.5, sum by (cluster, le) "
                + "(http_request_duration_seconds_bucket)))"
        );

        // `le` is dropped and `cluster` retained: the output carries cluster, not le. (The histogram regroup packs its
        // carried dimensions for multi-value safety, so the grouping keys are packed aliases - assert on the output.)
        assertThat(outputColumns(plan), equalTo(List.of("result", "step", "cluster")));
        assertThat(collectHistogramQuantiles(plan), hasSize(1));
    }

    public void testHistogramQuantileRateResolvesImplicitLe() {
        var plan = planPromqlClassicHistogram(
            "PROMQL index=histograms step=1m result=(histogram_quantile(0.5, rate(http_request_duration_seconds_bucket[5m])))"
        );

        assertThat(outputColumns(plan), equalTo(List.of("result", "step", "_timeseries")));
        assertThat(collectHistogramQuantiles(plan), hasSize(1));
    }

    public void testRangeSelector() {
        var plan = planPromql("PROMQL index=k8s step=1h ( max by (pod) (last_over_time(network.bytes_in[1h])) )");
        var lot = collectInnerLastOverTimes(plan).getFirst();
        assertThat(lot.window().fold(FoldContext.small()), equalTo(Duration.ofHours(1)));
    }

    public void testRangeSelectorWithDifferentStep() {
        var plan = planPromql("PROMQL index=k8s step=5m sum by (pod) (avg_over_time(events_received[10m]))");
        var tsAggregate = plan.collect(TimeSeriesAggregate.class).getFirst();
        assertThat(tsAggregate.timeBucket().buckets().fold(FoldContext.small()), equalTo(Duration.ofMinutes(5)));
        var sum = tsAggregate.aggregates().getFirst().collect(Sum.class).getFirst();
        assertThat(sum.window().fold(FoldContext.small()), equalTo(Duration.ofMinutes(10)));
    }

    public void testLabelSelector() {
        var plan = planPromql("""
            PROMQL index=k8s step=1m (
                max by (pod) (avg_over_time(network.bytes_in{pod=~"host-0|host-1|host-2"}[5m]))
              )
            """);
        var in = collectInnermostSelectorFilter(plan, In.class);
        assertThat(in.value().sourceText(), equalTo("pod"));
        assertThat(in.list().stream().map(Expression::toString).toList(), containsInAnyOrder("host-0", "host-1", "host-2"));
    }

    /** A regex with a metacharacter in any alternative, a prefix included, is matched as a whole, as Prometheus parses it. */
    public void testLabelSelectorPrefix() {
        for (String regex : List.of("host-.*", "host-.+", "host-.*|web")) {
            var plan = planPromql("PROMQL index=k8s step=1m avg(avg_over_time(network.bytes_in{pod=~\"" + regex + "\"}[1h]))");
            var re2Like = collectInnermostSelectorFilter(plan, Re2Like.class);
            assertThat(as(re2Like.field(), FieldAttribute.class).name(), equalTo("pod"));
            assertThat(re2Like.pattern().pattern(), equalTo(regex));
            assertFalse(regex, anyFilterContains(plan, StartsWith.class));
        }
    }

    public void testLabelSelectorRegex() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(avg_over_time(network.bytes_in{pod=~\"[a-z]+\"}[1h]))");
        assertTrue(anyFilterContains(plan, RegexMatch.class));
    }

    /**
     * A node that predates {@link Re2Like} can't read it, so a plan optimized for a cluster that has one carries the
     * matcher as an {@link RLike} instead: a matcher both syntaxes read alike, that no selector rewrite lowers.
     */
    public void testLabelSelectorRegexFallsBackToRLikeForOlderNodes() {
        var analyzed = planPromql("PROMQL index=k8s step=1m avg(avg_over_time(network.bytes_in{pod=~\"[a-z]+_total\"}[1h]))", false);
        TransportVersion beforeRe2Like = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_re2_like"));
        var optimized = new LogicalPlanOptimizer(logicalOptimizerContext(TEST_CFG, FoldContext.small(), beforeRe2Like)).optimize(analyzed);
        List<Expression> matches = new ArrayList<>();
        optimized.forEachExpressionDown(RegexMatch.class, matches::add);
        assertThat(matches, hasSize(1));
        var rLike = as(matches.getFirst(), RLike.class);
        assertThat(as(rLike.field(), FieldAttribute.class).name(), equalTo("pod"));
        assertThat(rLike.pattern().pattern(), equalTo("[a-z]+_total"));
    }

    public void testLabelSelectorNotEquals() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!=\"foo\"})");
        var not = collectInnermostSelectorFilter(plan, Not.class);
        var in = as(not.field(), In.class);
        assertThat(as(in.value(), FieldAttribute.class).name(), equalTo("pod"));
        assertThat(in.list(), hasSize(1));
        assertThat(as(as(in.list().getFirst(), Literal.class).value(), BytesRef.class).utf8ToString(), equalTo("foo"));
    }

    /** A label matcher filters on its own label wherever the {@code __name__} matcher sits among the matchers. */
    public void testLabelSelectorWithNameMatcherInBraces() {
        for (String selector : List.of(
            "network.bytes_in{pod!=\"foo\"}",
            "{__name__=\"network.bytes_in\",pod!=\"foo\"}",
            "{pod!=\"foo\",__name__=\"network.bytes_in\"}",
            "{\"network.bytes_in\",pod!=\"foo\"}"
        )) {
            var plan = planPromql("PROMQL index=k8s step=1m avg(" + selector + ")");
            var not = collectInnermostSelectorFilter(plan, Not.class);
            var in = as(not.field(), In.class);
            assertThat(selector, as(in.value(), FieldAttribute.class).name(), equalTo("pod"));
        }
    }

    public void testLabelSelectorRegexNegation() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!~\"f.o\"})");
        var not = collectInnermostSelectorFilter(plan, Not.class);
        var re2Like = as(not.field(), Re2Like.class);
        assertThat(as(re2Like.field(), FieldAttribute.class).name(), equalTo("pod"));
        assertThat(re2Like.pattern().pattern(), equalTo("f.o"));
    }

    /** The regex fallback keeps the regex in RE2 syntax, where Lucene's own operators are literals. */
    public void testLabelSelectorRegexLuceneOnlyOperatorsAreLiterals() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!~\"(a<1-3>|~b&c)\"})");
        var not = collectInnermostSelectorFilter(plan, Not.class);
        var re2Like = as(not.field(), Re2Like.class);
        assertThat(as(re2Like.field(), FieldAttribute.class).name(), equalTo("pod"));
        assertThat(re2Like.pattern().pattern(), equalTo("(a<1-3>|~b&c)"));
    }

    public void testLabelSelectors() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!=\"foo\",cluster=~\"bar|baz\",region!~\"us-.*\"})");
        assertTrue(anyFilterContains(plan, Not.class));
        assertTrue(anyFilterContains(plan, In.class));
        assertTrue(anyFilterContains(plan, Re2Like.class));
    }

    /**
     * {label=""} must match series where the label is absent (NULL), because PromQL treats absent labels as "".
     * The generated filter must be: IS NULL OR field == "".
     */
    public void testEmptyStringLabelMatcherIncludesAbsentSeries() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod=\"\"})");
        assertTrue(anyFilterContains(plan, IsNull.class));
        assertTrue(anyFilterContains(plan, Equals.class));
    }

    /**
     * {label!="foo"} must match series where the label is absent (NULL), because absent maps to ""
     * and "" != "foo". The generated filter must be: IS NULL OR NOT(field == "foo").
     */
    public void testNotEqualLabelMatcherIncludesAbsentSeries() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!=\"foo\"})");
        assertTrue(anyFilterContains(plan, IsNull.class));
        assertTrue(anyFilterContains(plan, Not.class));
    }

    /**
     * {label="foo"} must NOT match absent series: absent maps to "" and "" != "foo".
     * No IS NULL must appear in the generated filter.
     */
    public void testExactLabelMatcherExcludesAbsentSeries() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod=\"foo\"})");
        assertFalse(anyFilterContains(plan, IsNull.class));
    }

    /**
     * {label!=""} must NOT match absent series: absent maps to "" and "" does not satisfy != "".
     * No IS NULL must appear in the generated filter.
     */
    public void testNotEqualsEmptyLabelMatcherExcludesAbsentSeries() {
        var plan = planPromql("PROMQL index=k8s step=1m avg(network.bytes_in{pod!=\"\"})");
        assertFalse(anyFilterContains(plan, IsNull.class));
    }

    public void testGroupByAllInstantSelector() {
        assertThat(
            outputColumns(planPromql("PROMQL index=k8s step=1m network.bytes_in")),
            equalTo(List.of("network.bytes_in", "step", "_timeseries"))
        );
    }

    public void testGroupByAllInstantSelectorOnlyMaterializesSeriesIdentity() {
        var plan = planPromql("PROMQL index=k8s step=1m network.bytes_in", false);
        var dimensions = plan.collect(TimeSeriesAggregate.class)
            .stream()
            .flatMap(aggregate -> packedDims(aggregate.aggregates()).stream())
            .map(e -> e instanceof Attribute attribute ? attribute.name() : e.toString())
            .toList();
        assertThat(dimensions, equalTo(List.of(MetadataAttribute.TIMESERIES)));
    }

    public void testGroupByAllInstantSelectorRate() {
        assertThat(
            outputColumns(planPromql("PROMQL index=k8s step=1m rate=(rate(network.total_bytes_in[1m]))")),
            equalTo(List.of("rate", "step", "_timeseries"))
        );
    }

    public void testGroupByAllWithinSeriesAggregate() {
        assertThat(
            outputColumns(planPromql("PROMQL index=k8s step=1m count=(count_over_time(network.bytes_in[1m]))")),
            equalTo(List.of("count", "step", "_timeseries"))
        );
    }

    public void testSelectorFilterPushedToSource() {
        assertTrue(anyFilterContains(planPromql("PROMQL index=k8s step=1m result=(sum(network.bytes_in{pod=\"p1\"}))"), Equals.class));
    }

    public void testSelectorFilterPushedToSourceThroughUnaryOp() {
        assertTrue(anyFilterContains(planPromql("PROMQL index=k8s step=1m result=(-sum(network.bytes_in{pod=\"p1\"}))"), Equals.class));
    }

    public void testSelectorFilterPushedToSourceThroughScalar() {
        var plan = planPromql("PROMQL index=k8s step=1m result=(scalar(sum by (cluster) (network.bytes_in{cluster=\"prod\"})))");
        assertTrue(anyFilterContains(plan, Equals.class));
    }

    public void testBinaryOpConflictingSelectors() {
        var plan = planPromql("PROMQL index=k8s step=1m ratio=(sum(network.bytes_in{pod=\"p1\"}) / sum(network.bytes_in{pod=\"p2\"}))");
        var lots = collectInnerLastOverTimes(plan);
        assertThat(lots, hasSize(2));
        assertTrue(lots.stream().allMatch(LastOverTime::hasFilter));
        assertFalse(anyFilterContains(plan, Equals.class));
    }

    public void testBinaryOpDifferentLabelKeys() {
        var plan = planPromql("PROMQL index=k8s step=1m ratio=(sum(network.bytes_in{cluster=\"c1\"}) / sum(network.bytes_in{pod=\"p1\"}))");
        var lots = collectInnerLastOverTimes(plan);
        assertThat(lots, hasSize(2));
        assertTrue(lots.stream().allMatch(LastOverTime::hasFilter));
        assertFalse(anyFilterContains(plan, Equals.class));
    }

    public void testBinaryOpSelectorOnOneSideOnly() {
        var plan = planPromql("PROMQL index=k8s step=1m ratio=(sum(network.bytes_in{pod=\"p1\"}) / sum(network.bytes_in))");
        var lots = collectInnerLastOverTimes(plan);
        assertThat(lots, hasSize(2));
        assertThat(lots.stream().filter(LastOverTime::hasFilter).count(), equalTo(1L));
        assertFalse(anyFilterContains(plan, Equals.class));
    }

    public void testBinaryOpConflictingSelectorsInFunction() {
        var plan = planPromql("PROMQL index=k8s step=1m r=(ceil(sum(network.bytes_in{pod=\"p1\"}) / sum(network.bytes_in{pod=\"p2\"})))");
        var lots = collectInnerLastOverTimes(plan);
        assertThat(lots, hasSize(2));
        assertTrue(lots.stream().allMatch(LastOverTime::hasFilter));
        assertFalse(anyFilterContains(plan, Equals.class));
    }

    private static List<String> outputColumns(LogicalPlan plan) {
        return plan.output().stream().map(a -> a.name()).toList();
    }

    /** An index with a metric field named {@code name}, so a {@code by (name)} clause collides with a metric. */
    private LogicalPlan planPromqlMetricNamedLabel(String query) {
        var index = new EsIndex(
            "metrics",
            Map.of(
                "@timestamp",
                new EsField("@timestamp", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "name",
                new EsField("name", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC),
                "container_cpu_usage_seconds_total",
                new EsField("container_cpu_usage_seconds_total", DataType.COUNTER_LONG, Map.of(), true, EsField.TimeSeriesFieldType.METRIC)
            ),
            Map.of("metrics", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var analyzed = analyzerWithEnrichPolicies().addIndex(index).unmappedResolution(UnmappedResolution.NULLIFY).query(query);
        return logicalOptimizer.optimize(analyzed);
    }

    /**
     * Plans against the layout of {@code metrics-prometheus@template} with a metric named like a label: {@code labels} and
     * {@code metrics} are passthrough objects, the metrics one on top, so the bare name {@code status} is the metric
     * {@code metrics.status} and the label {@code status} is the dimension {@code labels.status}.
     */
    private LogicalPlan planLabelNamedLikeAMetric(String query, TransportVersion minimumVersion) {
        EsField name = dimension("__name__");
        EsField job = dimension("job");
        EsField statusLabel = dimension("status");
        EsField requests = metric("http_requests", DataType.DOUBLE);
        EsField statusMetric = metric("status", DataType.DOUBLE);
        Map<String, EsField> labels = Map.of(name.getName(), name, job.getName(), job, statusLabel.getName(), statusLabel);
        Map<String, EsField> metrics = Map.of(requests.getName(), requests, statusMetric.getName(), statusMetric);
        Map<String, EsField> mapping = new HashMap<>(labels);
        mapping.putAll(metrics);
        mapping.put("@timestamp", DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        mapping.put("labels", new EsField("labels", DataType.OBJECT, labels, false, EsField.TimeSeriesFieldType.NONE));
        mapping.put("metrics", new EsField("metrics", DataType.OBJECT, metrics, false, EsField.TimeSeriesFieldType.NONE));
        var index = new EsIndex(
            "prometheus",
            mapping,
            Map.of("prometheus", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var analyzed = tsAnalyzer().minimumTransportVersion(minimumVersion).addIndex(index).query(query);
        return logicalOptimizerWithLatestVersion.optimize(analyzed);
    }

    /** The names of the fields {@code plan} reads from its source relation. */
    private static List<String> fieldsRead(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachDown(node -> {
            if (node instanceof EsRelation == false) {
                node.forEachExpression(FieldAttribute.class, field -> names.add(field.name()));
            }
        });
        return names;
    }

    private LogicalPlan planPromqlClassicHistogram(String query) {
        var index = new EsIndex(
            "histograms",
            Map.of(
                "@timestamp",
                new EsField("@timestamp", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "cluster",
                new EsField("cluster", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
                "le",
                new EsField("le", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
                "http_request_duration_seconds_bucket",
                new EsField(
                    "http_request_duration_seconds_bucket",
                    DataType.COUNTER_LONG,
                    Map.of(),
                    true,
                    EsField.TimeSeriesFieldType.METRIC
                )
            ),
            Map.of("histograms", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var analyzed = analyzerWithEnrichPolicies().addIndex(index).unmappedResolution(UnmappedResolution.NULLIFY).query(query);
        return logicalOptimizer.optimize(analyzed);
    }

    /** Names of every attribute referenced by any aggregate's grouping keys (covers {@link TimeSeriesAggregate}). */
    private static List<String> groupingKeyNames(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachDown(Aggregate.class, agg -> names.addAll(groupingKeyNames(agg)));
        return names;
    }

    private static List<String> groupingKeyNames(Aggregate aggregate) {
        List<String> names = new ArrayList<>();
        aggregate.groupings().forEach(g -> g.forEachDown(Attribute.class, a -> names.add(a.name())));
        return names;
    }

    private static List<PromqlHistogramQuantile> collectHistogramQuantiles(LogicalPlan plan) {
        List<PromqlHistogramQuantile> quantiles = new ArrayList<>();
        plan.forEachExpressionDown(PromqlHistogramQuantile.class, quantiles::add);
        return quantiles;
    }

    private static void assertNoUnresolvedAttributes(LogicalPlan plan) {
        List<String> unresolved = new ArrayList<>();
        plan.forEachDown(lp -> lp.forEachExpressionDown(UnresolvedAttribute.class, u -> unresolved.add(u.name())));
        assertThat("plan still references unresolved attributes", unresolved, empty());
    }

    private static List<LastOverTime> collectInnerLastOverTimes(LogicalPlan plan) {
        return plan.collect(TimeSeriesAggregate.class)
            .stream()
            .flatMap(tsa -> tsa.aggregates().stream())
            .flatMap(ne -> ne.collect(LastOverTime.class).stream())
            .toList();
    }

    private static List<Filter> collectSelectorFilters(LogicalPlan plan) {
        List<Filter> result = new ArrayList<>();
        plan.forEachDown(Filter.class, f -> {
            if (f.child() instanceof EsRelation) {
                result.add(f);
            }
        });
        return result;
    }

    private static boolean anyFilterContains(LogicalPlan plan, Class<? extends Expression> type) {
        return collectSelectorFilters(plan).stream().anyMatch(f -> f.condition().anyMatch(type::isInstance));
    }

    private static <T extends Expression> T collectInnermostSelectorFilter(LogicalPlan plan, Class<T> type) {
        return collectSelectorFilters(plan).stream()
            .flatMap(f -> f.condition().collect(type).stream())
            .findFirst()
            .orElseThrow(() -> new AssertionError("No " + type.getSimpleName() + " in source filters"));
    }
}
