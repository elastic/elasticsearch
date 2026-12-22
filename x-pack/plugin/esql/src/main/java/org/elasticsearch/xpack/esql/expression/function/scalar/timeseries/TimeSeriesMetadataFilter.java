/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.elasticsearch.TransportVersion;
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
 * source of a series without it. Naming an absent dimension changes nothing.
 * <p>
 * With {@code labelSet} the result is instead the label set of the series as PromQL compares it: each kept dimension under its
 * label name at the top level, in name order, every value as its text. Two series with the same labels give equal bytes whatever
 * the paths and types their storage gives the dimensions, so the result serves as a key to compare by, not as metadata.
 */
public final class TimeSeriesMetadataFilter extends AbstractTimeSeriesMetadataFunction {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "TimeSeriesMetadataFilter",
        TimeSeriesMetadataFilter::new
    );

    /** Nodes that know the {@code labelSet} form. */
    public static final TransportVersion TS_METADATA_LABEL_SET = TransportVersion.fromName("esql_ts_metadata_label_set");

    private final boolean exclude;
    private final boolean labelSet;

    public TimeSeriesMetadataFilter(Source source, Expression metadata, List<Expression> keys, boolean exclude, List<String> roots) {
        this(source, metadata, keys, exclude, false, roots);
    }

    public TimeSeriesMetadataFilter(
        Source source,
        Expression metadata,
        List<Expression> keys,
        boolean exclude,
        boolean labelSet,
        List<String> roots
    ) {
        super(source, Stream.concat(Stream.of(metadata), keys.stream()).toList(), roots);
        this.exclude = exclude;
        this.labelSet = labelSet;
    }

    private TimeSeriesMetadataFilter(StreamInput in) throws IOException {
        super(in);
        this.exclude = in.readBoolean();
        this.labelSet = in.getTransportVersion().supports(TS_METADATA_LABEL_SET) && in.readBoolean();
    }

    @Override
    protected void writeArguments(StreamOutput out) throws IOException {
        out.writeBoolean(exclude);
        if (out.getTransportVersion().supports(TS_METADATA_LABEL_SET)) {
            out.writeBoolean(labelSet);
        } else if (labelSet) {
            throw new IllegalStateException("a label set of the time series metadata requires transport version " + TS_METADATA_LABEL_SET);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    /** Whether the requested keys are the ones removed rather than the ones kept. */
    public boolean exclude() {
        return exclude;
    }

    /** Whether the result is the label set of the kept dimensions rather than metadata. */
    public boolean labelSet() {
        return labelSet;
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
            labelSet,
            Set.copyOf(roots())
        );
    }

    @Override
    public TimeSeriesMetadataFilter replaceChildren(List<Expression> children) {
        return new TimeSeriesMetadataFilter(
            source(),
            children.getFirst(),
            children.subList(1, children.size()),
            exclude,
            labelSet,
            roots()
        );
    }

    @Override
    protected NodeInfo<TimeSeriesMetadataFilter> info() {
        return NodeInfo.create(this, TimeSeriesMetadataFilter::new, children().getFirst(), keys(), exclude, labelSet, roots());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), exclude, labelSet);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj)
            && exclude == ((TimeSeriesMetadataFilter) obj).exclude
            && labelSet == ((TimeSeriesMetadataFilter) obj).labelSet;
    }
}
