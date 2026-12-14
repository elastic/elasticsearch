/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

/**
 * A data type whose value has children, as a {@code flattened} field has its keys. {@code flattened} is the only such type.
 * A column of such a type is a column like any other.
 * <p>
 * A child is read from the value of the column, by a {@link MapValueRead}. A row whose map is {@code null} or does not hold the
 * child has a {@code null} child. Where the column is a field of an index, reading the child from the index is an optimization
 * of this, and not another meaning.
 * <p>
 * This is all that a type has to say for its children to be read: which children it has and how one is read from a value.
 * {@link MapValueRead} asks the type and knows no type itself. A type never resolves a name, so that two map-like types cannot
 * resolve names differently.
 */
public interface MapLike {

    /**
     * The type of the child at {@code path}, or {@code null} when the type has no such child. A type with an open set of children,
     * like {@code flattened}, has one at every path.
     */
    @Nullable
    DataType childType(String path);

    /**
     * Reads the child at {@code path} from the values that {@code map} gives. Only called for a path that has a
     * {@link #childType}. A row without a map, and a row whose maps do not hold the child, are {@code null} without a warning,
     * and a row with several maps has the children of all of them.
     */
    ExpressionEvaluator.Factory childEvaluator(Source source, ExpressionEvaluator.Factory map, String path);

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
