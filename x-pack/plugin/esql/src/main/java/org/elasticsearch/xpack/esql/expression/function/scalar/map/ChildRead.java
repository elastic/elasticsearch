/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.ann.Position;
import org.elasticsearch.compute.data.AbstractBlockBuilder;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FlattenedKeyExpression;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;
import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * Reads a child from the value of a map-like column: what a name such as {@code attrs.host} means when {@code attrs} is a
 * map-like column and no column is named {@code attrs.host}. No query can write it.
 * <ul>
 *   <li>A map that lacks the child gives {@code null} without a warning, as a {@code null} map does. A {@code FIELD_EXTRACT}
 *   warns about a missing key.</li>
 *   <li>A row with several maps, as after {@code STATS a = VALUES(attrs)}, gives the children of all of them as one multivalue,
 *   in the order of the maps.</li>
 *   <li>How one value is read is up to its type, see {@link MapLike}. This expression knows no type.</li>
 *   <li>The type of the child is part of the expression. That is redundant for {@code flattened}, whose children are all
 *   {@code keyword}, and needed for types whose children differ in type, like {@code nested} or a Parquet map.</li>
 *   <li>Where the map is a {@code flattened} field of an index, the node that holds the index loads the child by its key
 *   and makes a comparison with it a query, as for a {@code FIELD_EXTRACT}: see {@link FlattenedKeyExpression}.</li>
 * </ul>
 */
public class ChildRead extends EsqlScalarFunction implements FlattenedKeyExpression, AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "ChildRead",
        ChildRead::new
    );

    private final Expression map;
    private final String path;
    private final DataType dataType;

    /**
     * @param map      the map-like column, or an expression of a map-like type
     * @param path     the name of the child below the map: {@code host.name} for {@code attrs.host.name} read from {@code attrs}
     * @param dataType the type of the child, see {@link MapLike#childType}
     */
    public ChildRead(Source source, Expression map, String path, DataType dataType) {
        super(source, List.of(map));
        this.map = map;
        this.path = Objects.requireNonNull(path);
        this.dataType = Objects.requireNonNull(dataType);
    }

    private ChildRead(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), in.readNamedWriteable(Expression.class), in.readString(), DataType.readFrom(in));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(map);
        out.writeString(path);
        // Redundant for flattened, whose children are all keywords, and needed for a type whose children differ in type
        dataType.writeTo(out);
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
        return dataType;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        TypeResolution resolution = isType(
            map,
            // isType accepts the null type by itself
            t -> hasChild(MapLike.of(t)),
            sourceText(),
            DEFAULT,
            "a map with a child [" + path + "]"
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        // The type of this expression is the one it was made with. A map whose type knows the type of the child has to agree
        MapLike type = MapLike.of(map.dataType());
        if (type != null && type.childType(path) != dataType) {
            return new TypeResolution(
                format(
                    null,
                    "[{}] of [{}] is of type [{}], not [{}]",
                    path,
                    Expressions.name(map),
                    type.childType(path).typeName(),
                    dataType.typeName()
                )
            );
        }
        return TypeResolution.TYPE_RESOLVED;
    }

    private boolean hasChild(@Nullable MapLike type) {
        return type != null && type.childType(path) != null;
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
        ElementType childValues = PlannerUtils.toElementType(dataType);
        return switch (childValues) {
            case BYTES_REF -> new ChildReadEvaluator.Factory(
                source(),
                toEvaluator.apply(map),
                mapLike.bytesChildReader(path),
                context -> new BytesRef()
            );
            // A child with other values needs a reader for them, see MapLike, and an evaluator like the one for bytes
            default -> throw new EsqlIllegalArgumentException(
                "cannot read [" + path + "] as [" + dataType.typeName() + "] from a value of type [" + type.typeName() + "]"
            );
        };
    }

    /**
     * Reads the child from every map of a row and makes one value of what they hold: {@code null} when they hold nothing, and
     * a multivalue in the order of the maps when they hold several values. This is the same for every map-like type, and only
     * {@code reader} knows the type.
     * <p>
     * This takes the block and not a single value, because a row can hold several maps. The reader appends what it reads
     * to the builder of the result, which accounts for the memory. The position stays open until every map of the row is
     * read, so that a map that cannot be read leaves nothing of the row behind.
     */
    @Evaluator(warnExceptions = IllegalArgumentException.class)
    static void process(
        BytesRefBlock.Builder builder,
        @Position int position,
        BytesRefBlock maps,
        @Fixed MapLike.BytesChildReader reader,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) {
        // The builder that an evaluator gets is one that can take an open position back
        AbstractBlockBuilder row = (AbstractBlockBuilder) builder;
        int first = maps.getFirstValueIndex(position);
        int end = first + maps.getValueCount(position);
        builder.beginPositionEntry();
        try {
            for (int i = first; i < end; i++) {
                reader.read(maps.getBytesRef(i, scratch), builder);
            }
        } catch (IllegalArgumentException e) {
            // The row becomes null with a warning
            row.cancelPositionEntry();
            throw e;
        }
        if (row.currentPositionEntryIsEmpty()) {
            row.cancelPositionEntry();
            builder.appendNull();
        } else {
            builder.endPositionEntry();
        }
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
        return new ChildRead(source(), newChildren.get(0), path, dataType);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, ChildRead::new, map, path, dataType);
    }

    /**
     * The path and the type are no children, so the equality of a function, which compares the children, does not see them.
     */
    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && path.equals(((ChildRead) obj).path) && dataType == ((ChildRead) obj).dataType;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path, dataType);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(functionName()).append("(");
        map.nodeString(sb, format, mapper);
        sb.append(",").append(path).append(")");
    }
}
