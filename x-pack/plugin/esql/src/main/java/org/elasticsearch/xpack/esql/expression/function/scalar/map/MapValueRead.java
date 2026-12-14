/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FlattenedKeyExpression;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * The read of a child from the value of a map-like column, see {@link MapLike}: the meaning of a name such as {@code attrs.host}
 * when {@code attrs} is a map-like column and no column is named {@code attrs.host}. No query can write it.
 * <p>
 * Its result only depends on the value of the map, whatever produced that value: a field of an index, a {@code LOOKUP JOIN}, an
 * {@code ENRICH}, a {@code STATS}. A map that does not hold the child gives {@code null} without a warning, as a {@code null} map
 * does: a child that some rows lack is not an error. This is what sets it apart from {@code FIELD_EXTRACT}, whose evaluator warns
 * about a missing key.
 * <p>
 * A row that holds several maps, as after {@code STATS a = VALUES(attrs)}, gives the child of every one of them, as one
 * multivalue in the order of the maps: a column with several maps is read like a single map that holds all their children. A
 * value that several maps hold is in the result once for each of them.
 * <p>
 * How the child is read depends on the type of the map, which says so as a {@link MapLike}: this expression knows no type itself.
 * For a {@code flattened} value the child is parsed out of the value. Where the map is a field of an index, the node that holds
 * the index reads the child from the index instead, without the rest of the map, and makes a comparison with the child a query,
 * as it does for a {@code FIELD_EXTRACT}: see {@link FlattenedKeyExpression}, which both implement. That is an optimization of
 * this expression and has to give the same result.
 */
public class MapValueRead extends EsqlScalarFunction implements FlattenedKeyExpression, AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "MapValueRead",
        MapValueRead::new
    );

    private final Expression map;
    private final String path;

    /**
     * @param map  the map-like column, or an expression of a map-like type
     * @param path the name of the child below the map: {@code host.name} for {@code attrs.host.name} read from {@code attrs}
     */
    public MapValueRead(Source source, Expression map, String path) {
        super(source, List.of(map));
        this.map = map;
        this.path = Objects.requireNonNull(path);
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
        // Only a map of the null type gets here once the type is resolved, and its child is of the null type, too
        return child == null ? DataType.NULL : child;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        return isType(
            map,
            // isType accepts the null type by itself
            t -> MapLike.of(t) != null && MapLike.of(t).childType(path) != null,
            sourceText(),
            DEFAULT,
            "a map with a child [" + path + "]"
        );
    }

    @Override
    public boolean foldable() {
        return map.foldable();
    }

    /**
     * A map that is never {@code null} can still lack the child.
     */
    @Override
    public Nullability nullable() {
        return Nullability.TRUE;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        DataType type = map.dataType();
        if (type == DataType.NULL) {
            return ConstantEvaluators.CONSTANT_NULL_FACTORY;
        }
        MapLike mapLike = MapLike.of(type);
        if (mapLike == null) {
            throw new EsqlIllegalArgumentException("cannot read [" + path + "] from a value of type [" + type.typeName() + "]");
        }
        return mapLike.childEvaluator(source(), toEvaluator.apply(map), path);
    }

    /**
     * A child that a field of an index keeps by itself, see {@link MapLike#keyInIndex}. A map that the query computed has no
     * index to read the child from.
     */
    @Override
    public Optional<RootAndKey> flattenedRootAndKey() {
        if (map instanceof FieldAttribute field) {
            MapLike mapLike = MapLike.of(field.dataType());
            String key = mapLike == null ? null : mapLike.keyInIndex(path);
            if (key != null) {
                return Optional.of(new RootAndKey(field, key));
            }
        }
        return Optional.empty();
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
