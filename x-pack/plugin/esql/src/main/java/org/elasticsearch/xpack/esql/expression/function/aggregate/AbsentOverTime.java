/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AggregateMetricDoubleNativeSupport;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Similar to {@link Absent}, but it is used to check the absence of values over a time series in the given field.
 */
public class AbsentOverTime extends TimeSeriesAggregateFunction implements AggregateMetricDoubleNativeSupport {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "AbsentOverTime",
        AbsentOverTime::readFrom
    );
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(AbsentOverTime.class)
        .binary(AbsentOverTime::new)
        .name("absent_over_time");
    public static final PromqlFunctionDefinition PROMQL_DEFINITION = PromqlFunctionDefinition.def()
        .withinSeriesOverTime(AbsentOverTime::new)
        .counterSupport(PromqlFunctionDefinition.CounterSupport.SUPPORTED)
        .description("Returns `1` if the range vector has no elements, and nothing otherwise.")
        .extendedDescription(
            "The result is a single series with the value `1` at every evaluation step where no selected series has a sample "
                + "in the range. It carries the labels of the selector's equality matchers, such as `job=\"api\"` for "
                + "`absent_over_time(http_requests_total{job=\"api\"}[5m])`, as `absent` does.\n\n"
                + "The query needs a time range (`start` and `end`, `time`, or a `@timestamp` range filter on the request), "
                + "because `absent_over_time` returns a value at the evaluation steps where the range vector has no element."
        )
        .example("absent_over_time(nonexistent_metric[5m])")
        .stack(PromqlFunctionDefinition.STACK_PREVIEW_9_4_GA_9_5)
        .stdDivergence(
            "`absent_over_time` as an operand of an arithmetic or comparison operator whose other operand reads data, such as "
                + "`absent_over_time(a[5m]) + b`, isn't supported yet. An equality matcher on a label named `step` or on the "
                + "value column, such as `absent_over_time(x{step=\"a\"}[5m])`, isn't supported yet."
        )
        .name("absent_over_time");

    @FunctionInfo(
        type = FunctionType.TIME_SERIES_AGGREGATE,
        returnType = { "boolean" },
        briefSummary = "Calculates the absence of a field over a time range.",
        description = "Calculates the absence of a field in the output result over time range.",
        appliesTo = {
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.2.0"),
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.4.0") },
        examples = { @Example(file = "k8s-timeseries", tag = "absent_over_time") }
    )
    public AbsentOverTime(
        Source source,
        @Param(
            name = "field",
            type = {
                "aggregate_metric_double",
                "boolean",
                "cartesian_point",
                "cartesian_shape",
                "counter_double",
                "counter_integer",
                "counter_long",
                "date",
                "date_nanos",
                "dense_vector",
                "double",
                "geo_point",
                "geo_shape",
                "geohash",
                "geotile",
                "geohex",
                "histogram",
                "integer",
                "ip",
                "keyword",
                "long",
                "text",
                "unsigned_long",
                "version",
                "exponential_histogram",
                "tdigest" },
            description = "the metric field to calculate the value for"
        ) Expression field,
        @Param(
            name = "window",
            type = { "time_duration" },
            description = "the time window over which to compute the absent over time",
            optional = true
        ) Expression window
    ) {
        this(source, field, Literal.TRUE, Objects.requireNonNullElse(window, NO_WINDOW));
    }

    public AbsentOverTime(Source source, Expression field, Expression filter, Expression window) {
        super(source, List.of(field), filter, window, List.of());
    }

    private static AbsentOverTime readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        Expression field = in.readNamedWriteable(Expression.class);
        Expression filter = in.readNamedWriteable(Expression.class);
        Expression window = readWindow(in);
        in.readNamedWriteableCollectionAsList(Expression.class); // no parameters
        return new AbsentOverTime(source, field, filter, window);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<AbsentOverTime> info() {
        return NodeInfo.create(this, AbsentOverTime::new, field(), filter(), window());
    }

    @Override
    public AbsentOverTime replaceChildren(List<Expression> newChildren) {
        return new AbsentOverTime(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2));
    }

    @Override
    protected TypeResolution resolveType() {
        return perTimeSeriesAggregation().resolveType();
    }

    @Override
    public DataType dataType() {
        return perTimeSeriesAggregation().dataType();
    }

    @Override
    public Absent perTimeSeriesAggregation() {
        return new Absent(source(), field(), filter(), window());
    }
}
