/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.analysis.MapLike;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * The read of a child from the value of a map-like column, see {@link MapLike}: what a name such as {@code attrs.host} means when
 * {@code attrs} is a map-like column and no column is named {@code attrs.host}. No query can write it, the analyzer puts it where
 * a query names a child.
 * <p>
 * Its result only depends on the value of the map, whatever produced that value: a field of an index, a {@code LOOKUP JOIN}, an
 * {@code ENRICH}, a {@code STATS}. A map that does not hold the child gives {@code null} without a warning, as a {@code null} map
 * does: a child that some rows lack is not an error.
 * <p>
 * How the child is read depends on the type of the map. For a {@code flattened} value it is parsed out of the value. Where the map
 * is a field of an index, a data node reads the child from the index instead, without the rest of the map, see
 * {@link org.elasticsearch.xpack.esql.expression.function.scalar.string.FlattenedKeyRead}. That is an optimization of this
 * expression and gives the same result.
 */
public class MapValueRead extends EsqlScalarFunction implements AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "MapValueRead",
        MapValueRead::new
    );

    /**
     * The transport version from which a node knows this expression.
     */
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_map_value_read");

    private final Expression map;
    private final String path;

    /**
     * @param map  the map-like column, or an expression of a map-like type
     * @param path the name of the child below the map: {@code host.name} for {@code attrs.host.name} read from {@code attrs}
     */
    public MapValueRead(Source source, Expression map, String path) {
        super(source, List.of(map));
        this.map = map;
        this.path = path;
    }

    private MapValueRead(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), in.readNamedWriteable(Expression.class), in.readString());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(map);
        out.writeString(path);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public Expression map() {
        return map;
    }

    public String path() {
        return path;
    }

    @Override
    public DataType dataType() {
        MapLike type = MapLike.of(map.dataType());
        DataType child = type == null ? null : type.childType(path);
        // A map that is a null literal has the null type, and so has its child
        return child == null ? DataType.NULL : child;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        return isType(
            map,
            t -> t == DataType.NULL || (MapLike.of(t) != null && MapLike.of(t).childType(path) != null),
            sourceText(),
            DEFAULT,
            "a map with a child [" + path + "]"
        );
    }

    @Override
    public boolean foldable() {
        return map.foldable();
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        DataType type = map.dataType();
        if (type == DataType.NULL) {
            return ConstantEvaluators.CONSTANT_NULL_FACTORY;
        }
        if (type == DataType.FLATTENED) {
            return new MapValueReadFlattenedEvaluator.Factory(source(), toEvaluator.apply(map), path);
        }
        throw new EsqlIllegalArgumentException("cannot read [" + path + "] from a value of type [" + type.typeName() + "]");
    }

    /**
     * A {@code flattened} value is a JSON object with the keys of the field. The only failure is a value that is no JSON.
     */
    @Evaluator(extraName = "Flattened", warnExceptions = IllegalArgumentException.class)
    static void processFlattened(BytesRefBlock.Builder builder, BytesRef map, @Fixed String path) {
        if (FieldExtract.appendTopLevelKey(builder, map, path) == false) {
            builder.appendNull();
        }
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new MapValueRead(source(), newChildren.get(0), path);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, MapValueRead::new, map, path);
    }

    /**
     * The path is not a child, so the equality of a function, which compares the children, does not see it.
     */
    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && path.equals(((MapValueRead) obj).path);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(functionName()).append("(");
        map.nodeString(sb, format, mapper);
        sb.append(",").append(path).append(")");
    }
}
