/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Internal function that mutates a keyword {@code _timeseries} metadata container; the value replaces the dimension values, and a
 * missing or empty value removes the dimension. Several values write a multi-valued dimension. The key is written at {@code path},
 * the source field that holds it, one name per object, such as {@code [labels, pod]}, so a key written back into a container where the
 * source held it reads as the source does; every other field with the key's label name is removed. A string value is written as a
 * JSON string and a value of one of the {@link #VALUE_TYPES} as the JSON value of its type, as the source holds a dimension of that type.
 */
public final class TimeSeriesMetadataSet extends AbstractTimeSeriesMetadataFunction {
    /** The types of the values written as they are, beside strings. */
    public static final Set<DataType> VALUE_TYPES = Set.of(
        DataType.BOOLEAN,
        DataType.DOUBLE,
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG
    );

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "TimeSeriesMetadataSet",
        TimeSeriesMetadataSet::new
    );

    private final List<String> path;

    public TimeSeriesMetadataSet(
        Source source,
        Expression metadata,
        Expression key,
        Expression value,
        List<String> path,
        List<String> roots
    ) {
        super(source, List.of(metadata, key, value), roots);
        this.path = path;
    }

    private TimeSeriesMetadataSet(StreamInput in) throws IOException {
        super(in);
        this.path = in.readStringCollectionAsImmutableList();
    }

    @Override
    protected void writeArguments(StreamOutput out) throws IOException {
        out.writeStringCollection(path);
    }

    /** The source field the key is written to, one name per object. */
    public List<String> path() {
        return path;
    }

    public Expression key() {
        return children().get(1);
    }

    public Expression value() {
        return children().get(2);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public DataType dataType() {
        return DataType.KEYWORD;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new TimeSeriesMetadataSetEvaluator.Factory(
            toEvaluator.apply(children().getFirst()),
            foldKey(key(), toEvaluator),
            path,
            toEvaluator.apply(value()),
            value().dataType() == DataType.UNSIGNED_LONG,
            Set.copyOf(roots())
        );
    }

    @Override
    public List<Expression> keys() {
        return List.of(key());
    }

    @Override
    protected TypeResolution resolveType() {
        TypeResolution resolution = super.resolveType().and(
            TypeResolutions.isType(
                value(),
                type -> DataType.isString(type) || VALUE_TYPES.contains(type),
                sourceText(),
                TypeResolutions.ParamOrdinal.THIRD,
                "boolean",
                "double",
                "integer",
                "long",
                "string",
                "unsigned_long"
            )
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        String key = ((BytesRef) key().fold(FoldContext.small())).utf8ToString();
        return path.isEmpty() == false && labelName(String.join(".", path), roots()).equals(key)
            ? resolution
            : new TypeResolution("[" + sourceText() + "] writes key [" + key + "] to path " + path + " of another key");
    }

    @Override
    public TimeSeriesMetadataSet replaceChildren(List<Expression> children) {
        return new TimeSeriesMetadataSet(source(), children.get(0), children.get(1), children.get(2), path, roots());
    }

    @Override
    protected NodeInfo<TimeSeriesMetadataSet> info() {
        return NodeInfo.create(this, TimeSeriesMetadataSet::new, children().getFirst(), key(), value(), path, roots());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && path.equals(((TimeSeriesMetadataSet) obj).path);
    }
}
