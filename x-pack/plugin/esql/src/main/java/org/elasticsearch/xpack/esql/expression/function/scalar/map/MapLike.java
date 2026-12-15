/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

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
public interface MapLike {

    /**
     * The type of the child at {@code path}, or {@code null} when the type has no child of that name. A type with an open set of
     * children, like {@code flattened}, has one for every name that can be a child.
     */
    @Nullable
    DataType childType(String path);

    /**
     * How the child at {@code path} is read from one value of the type. Only called for a path that has a {@link #childType}.
     * <p>
     * This is all that differs between the types. What a row is made of the children, also of a row without a value or with
     * several, is the same for every type and is up to {@link ChildRead}.
     */
    ChildReader childReader(String path);

    /**
     * Reads one child from one value of a map-like type. One reader is shared by all threads that run a query, so it keeps no
     * state.
     * <p>
     * The value and the children are bytes, because those of {@code flattened}, the only map-like type, are. A type whose
     * values or children are of another kind needs a reader for them, and no other handling of rows.
     */
    interface ChildReader {
        /**
         * Adds the values of the child that {@code map} holds to {@code children}, in their order, and nothing when it does not
         * hold the child. The bytes of {@code map} are only valid during the call.
         *
         * @throws IllegalArgumentException when {@code map} cannot be read, which fails the row
         */
        void read(BytesRef map, List<BytesRef> children);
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
     * The map-like type that {@code type} is, or {@code null}.
     */
    @Nullable
    static MapLike of(DataType type) {
        return type == DataType.FLATTENED ? FlattenedMapLike.INSTANCE : null;
    }
}
