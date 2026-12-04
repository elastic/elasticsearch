/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Internal function that keeps selected dimension names of a keyword {@code _timeseries} metadata container, or with {@code exclude}
 * removes them, at every path holding them. Objects keep their nesting, and an object left with no dimension is left out, as in the
 * source of a series without it. Naming an absent dimension changes nothing. The values it keeps are written as their text, as
 * Prometheus label values are strings: two containers holding a label as a number and as a string compare equal once filtered.
 */
public final class TimeSeriesMetadataFilter extends AbstractTimeSeriesMetadataFunction {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "TimeSeriesMetadataFilter",
        TimeSeriesMetadataFilter::new
    );

    private final boolean exclude;

    public TimeSeriesMetadataFilter(Source source, Expression metadata, List<Expression> keys, boolean exclude, List<String> roots) {
        super(source, Stream.concat(Stream.of(metadata), keys.stream()).toList(), roots);
        this.exclude = exclude;
    }

    private TimeSeriesMetadataFilter(StreamInput in) throws IOException {
        super(in);
        this.exclude = in.readBoolean();
    }

    @Override
    protected void writeArguments(StreamOutput out) throws IOException {
        out.writeBoolean(exclude);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    /** Whether the requested keys are the ones removed rather than the ones kept. */
    public boolean exclude() {
        return exclude;
    }

    @Override
    public DataType dataType() {
        return DataType.KEYWORD;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new TimeSeriesMetadataFilterEvaluator.Factory(
            toEvaluator.apply(children().getFirst()),
            keys().stream().map(key -> foldKey(key, toEvaluator)).toList(),
            exclude,
            Set.copyOf(roots())
        );
    }

    @Override
    public TimeSeriesMetadataFilter replaceChildren(List<Expression> children) {
        return new TimeSeriesMetadataFilter(source(), children.getFirst(), children.subList(1, children.size()), exclude, roots());
    }

    @Override
    protected NodeInfo<TimeSeriesMetadataFilter> info() {
        return NodeInfo.create(this, TimeSeriesMetadataFilter::new, children().getFirst(), keys(), exclude, roots());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), exclude);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && exclude == ((TimeSeriesMetadataFilter) obj).exclude;
    }
}
