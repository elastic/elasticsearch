/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;

/**
 * A data type whose value has children, as a {@code flattened} field has its keys. {@code flattened} is the only such type for now.
 * A column of such a type is a column like any other.
 * <p>
 * A child is read from the value of the column, by a
 * {@link org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead}. A row whose map is {@code null} or does not
 * hold the child has a {@code null} child. Where the column is a field of an index, reading the child from the index is an
 * optimization of this, and not another meaning.
 * <p>
 * A type only says which children it has. It never resolves a name itself, so that two map-like types cannot resolve names
 * differently.
 */
public interface MapLike {

    /**
     * The type of the child at {@code path}, or {@code null} when the type has no such child. A type with an open set of children,
     * like {@code flattened}, has one at every path. A type with a schema only has the children of its schema, and a name under it
     * that is not one of them follows the rules for unmapped fields.
     */
    @Nullable
    DataType childType(String path);

    /**
     * The map-like type that {@code type} is, or {@code null}.
     */
    @Nullable
    static MapLike of(DataType type) {
        return type == DataType.FLATTENED ? FLATTENED : null;
    }

    /**
     * {@code flattened}: every name is a key, except the empty one, and every key is a {@code keyword}.
     */
    MapLike FLATTENED = path -> path.isEmpty() ? null : DataType.KEYWORD;
}
