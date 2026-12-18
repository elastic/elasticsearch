/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;

/**
 * A data type whose value has children, as a {@code flattened} field has its keys. {@code flattened} is the only such type.
 * A column of such a type is a column like any other.
 * <p>
 * A child is read from the value of the column, by a {@link ChildRead}. A row whose map is {@code null} or does not hold the
 * child has a {@code null} child. Where the column is a field of an index, reading the child from the index is an optimization
 * of this, and not another meaning.
 * <p>
 * This is all that a type has to say for its children to be read: which children it has and how one is read from one value.
 * {@link ChildRead} asks the type and knows no type itself. A type never resolves a name, so that two map-like types cannot
 * resolve names differently.
 */
public interface MapLike extends ChildTypes {

    /**
     * The type of the child at {@code path}, or {@code null} when the type has no child of that name. A type with an open set of
     * children, like {@code flattened}, has one for every name that can be a child.
     */
    @Override
    @Nullable
    DataType childType(String path);

    /**
     * How the child at {@code path} is read from one value of the type, for a child whose values are bytes, as those of a
     * {@code keyword} are. Only called for such a path, see {@link #childType}.
     * <p>
     * This is all that differs between the types. What a row is made of the children, also of a row without a value or with
     * several, is the same for every type and is up to {@link ChildRead}, which picks the reader by the kind of values that the
     * child has. A child with other values, like numbers, needs a reader of its own next to this one.
     */
    BytesChildReader bytesChildReader(String path);

    /**
     * Reads one child whose values are bytes from one value of a map-like type. One reader is shared by all threads that run a
     * query, so it keeps no state.
     */
    interface BytesChildReader {
        /**
         * Adds the values of the child that {@code map} holds, in their order, and nothing when it does not hold the child.
         * <p>
         * {@link ChildRead} calls this once for every map of a row, with the children of the same row. So
         * {@code previousChildren} can already hold the children of the maps before this one in the row, and this only adds
         * values after them. The bytes of {@code map} are only valid during the call.
         *
         * @throws IllegalArgumentException when {@code map} cannot be read, which fails the row. What was added for the row
         *                                  is taken back.
         */
        void read(BytesRef map, BytesChildren previousChildren);
    }

    /**
     * The values that the children of one row have, to which a {@link BytesChildReader} adds what it reads. Adding a value is
     * all that a reader can do: what becomes of a row without a value, with one and with several is up to {@link ChildRead}.
     */
    interface BytesChildren {
        /**
         * Adds a value after the ones that the row already has. The bytes are copied, so {@code value} can be reused.
         */
        void add(BytesRef value);
    }

    /**
     * The key under which a field of this type keeps the child at {@code path} by itself in an index, so that the child can be
     * loaded and queried without the rest of the map, or {@code null} when it does not keep that child by itself.
     */
    @Nullable
    default String keyInIndex(String path) {
        return null;
    }

    /**
     * What knows the children of the value of {@code expression}, or {@code null} when it has none: the schema it carries when
     * it is a column whose children a schema defines, and otherwise its type when that is map-like. This is the one place to
     * ask which children there are and of what type, whatever the expression is.
     * <p>
     * It says nothing of how a child is read. A child of a schema has no read from a value, so {@link ChildRead} asks
     * {@link #of} and takes a {@link MapLike} only, and a nested column's children are read by its own commands.
     */
    @Nullable
    static ChildTypes childTypesOf(Expression expression) {
        NestedAttribute<?> nested = expression instanceof Attribute attribute ? NestedAttribute.of(attribute) : null;
        return nested != null ? nested.childTypes() : find(expression.dataType());
    }

    /**
     * Whether {@code type} is map-like, so that {@link #of} knows it.
     */
    static boolean isMapLike(DataType type) {
        return find(type) != null;
    }

    /**
     * The map-like type that {@code type} is.
     *
     * @throws EsqlIllegalArgumentException when {@code type} is not map-like, see {@link #isMapLike}
     */
    static MapLike of(DataType type) {
        MapLike mapLike = find(type);
        if (mapLike == null) {
            throw new EsqlIllegalArgumentException("type [" + type.typeName() + "] is not map-like");
        }
        return mapLike;
    }

    /**
     * The one place that says which types are map-like: the map-like type that {@code type} is, or {@code null}.
     */
    @Nullable
    private static MapLike find(DataType type) {
        return type == DataType.FLATTENED ? FlattenedMapLike.INSTANCE : null;
    }
}
