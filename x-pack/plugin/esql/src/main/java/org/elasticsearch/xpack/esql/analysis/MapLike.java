/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;

/**
 * A data type whose value has children: a {@code flattened} field has its keys, a {@code nested} field the fields of its objects.
 * A column of such a type is a column like any other. A dotted name under it that no column has is a child of it.
 * <p>
 * What a name {@code p.x} means is decided in one place for every map-like type, in this order:
 * <ol>
 *     <li>A column of that name is the column. A mapped field, and a child that a command has made a column, belong to no parent.
 *     A name that one index of a {@code FROM} maps as a field is a column of that {@code FROM}, and an index where it is the child
 *     of a map-like field fills it with that child.</li>
 *     <li>Otherwise it is a read from the value of the most specific map-like column in scope whose name is a prefix of it, see
 *     {@link org.elasticsearch.xpack.esql.analysis.rules.ResolveMapValueReads}. Where that column is a field of an index, reading
 *     the child from the index is an optimization of this, and not another meaning.</li>
 *     <li>Otherwise the name is under no map, and {@code unmapped_fields} decides as it does for any other name.</li>
 * </ol>
 * Naming a child makes it a column from there on, as naming an unmapped field does under {@code unmapped_fields="load"}.
 * <p>
 * A type implements this interface and never resolves a name itself, so two map-like types cannot resolve names differently.
 * {@code flattened} is the only one so far.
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
     * Reads the child at {@code path} from a value of this type. Only called for a path that {@link #childType} knows. A child that
     * a row does not have is {@code null}, without a warning: a key that some rows lack is not an error.
     */
    Expression valueRead(Source source, Expression parent, String path);

    /**
     * The map-like type that {@code type} is, or {@code null}.
     */
    @Nullable
    static MapLike of(DataType type) {
        return type == DataType.FLATTENED ? FLATTENED : null;
    }

    /**
     * {@code flattened}: every path is a child, and every child is a {@code keyword}.
     */
    MapLike FLATTENED = new MapLike() {
        @Override
        public DataType childType(String path) {
            return DataType.KEYWORD;
        }

        @Override
        public Expression valueRead(Source source, Expression parent, String path) {
            return new FieldExtract(source, parent, Literal.keyword(source, path), true);
        }
    };
}
