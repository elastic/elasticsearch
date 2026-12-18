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
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.flattened.ExtractFlattenedSubfieldConfig;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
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
            t -> MapLike.isMapLike(t) && MapLike.of(t).childType(path) != null,
            sourceText(),
            DEFAULT,
            "a map with a child [" + path + "]"
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        // The type of this expression is the one it was made with. A map whose type knows the type of the child has to agree
        // A map of the null type passes the check above and is of no map-like type
        if (MapLike.isMapLike(map.dataType())) {
            DataType childType = MapLike.of(map.dataType()).childType(path);
            if (childType != dataType) {
                return new TypeResolution(
                    format(
                        null,
                        "[{}] of [{}] is of type [{}], not [{}]",
                        path,
                        Expressions.name(map),
                        childType.typeName(),
                        dataType.typeName()
                    )
                );
            }
        }
        return TypeResolution.TYPE_RESOLVED;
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
        ElementType childValues = PlannerUtils.toElementType(dataType);
        return switch (childValues) {
            case BYTES_REF -> new ChildReadEvaluator.Factory(
                source(),
                toEvaluator.apply(map),
                mapLike.bytesChildReader(path),
                context -> new Row(),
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
     * This takes the block and not a single value, because a row can hold several maps. What the reader reads goes to the
     * builder of the result, which accounts for the memory, see {@link Row}. A map that cannot be read leaves nothing of the
     * row behind.
     */
    @Evaluator(warnExceptions = IllegalArgumentException.class)
    static void process(
        BytesRefBlock.Builder builder,
        @Position int position,
        BytesRefBlock maps,
        @Fixed MapLike.BytesChildReader reader,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) Row row,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) {
        int first = maps.getFirstValueIndex(position);
        int end = first + maps.getValueCount(position);
        row.begin(builder);
        try {
            for (int i = first; i < end; i++) {
                reader.read(maps.getBytesRef(i, scratch), row);
            }
        } catch (IllegalArgumentException e) {
            // The row becomes null with a warning
            row.takeBack();
            throw e;
        }
        row.end();
    }

    /**
     * The children of one row of the result, which go straight to the builder of the result as they are read.
     * <p>
     * A row with one value is by far the most common one, and a block is cheaper for everything that reads it when none of
     * its rows was ever built as a multivalue. So the first value of a row is appended as a single value, and the row only
     * becomes a multivalue when a second one comes.
     * <p>
     * One evaluator has one of these and uses it for one row after the other.
     */
    static final class Row implements MapLike.BytesChildren {
        // The builder that an evaluator gets is one that can reopen its last position and take an open one back
        private AbstractBlockBuilder positions;
        private BytesRefBlock.Builder values;
        private int count;

        void begin(BytesRefBlock.Builder builder) {
            positions = (AbstractBlockBuilder) builder;
            values = builder;
            count = 0;
        }

        @Override
        public void add(BytesRef value) {
            if (count == 1) {
                reopen();
            }
            values.appendBytesRef(value);
            count++;
        }

        /**
         * A row without a value is {@code null}.
         */
        void end() {
            if (count == 0) {
                values.appendNull();
            } else if (count > 1) {
                positions.endPositionEntry();
            }
        }

        /**
         * Removes what the row has so far, so that the row can become {@code null}.
         */
        void takeBack() {
            if (count == 1) {
                reopen();
            }
            if (count > 0) {
                positions.cancelPositionEntry();
            }
        }

        /**
         * Makes the single value that the row has the first one of an open multivalue.
         */
        private void reopen() {
            boolean reopened = positions.reopenLastPositionEntry();
            assert reopened : "the last position is the value that this row appended";
        }
    }

    /**
     * How a field of the type of the map loads the child without the rest of the map, or {@code null} when a field of that type
     * does not keep the child by itself, see {@link MapLike#keyInIndex}.
     */
    @Nullable
    public BlockLoaderFunctionConfig childLoad() {
        if (EsqlCapabilities.Cap.FIELD_EXTRACT_FLATTENED_PUSHDOWN.isEnabled() == false || MapLike.isMapLike(map.dataType()) == false) {
            return null;
        }
        String key = MapLike.of(map.dataType()).keyInIndex(path);
        return key == null ? null : new ExtractFlattenedSubfieldConfig(key);
    }

    /**
     * A child that a field of an index keeps by itself, see {@link MapLike#keyInIndex}. A map that the query computed has no
     * index to read the child from.
     */
    @Override
    public Optional<RootAndKey> flattenedRootAndKey() {
        if (map instanceof FieldAttribute field) {
            String key = MapLike.isMapLike(field.dataType()) ? MapLike.of(field.dataType()).keyInIndex(path) : null;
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
