/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.List;
import java.util.SortedMap;

/**
 * A column whose value has children that a schema defines, such as a dataset's list of structs or the parent of an index's
 * nested objects. It holds the {@link SchemaField} it was made from, so that what is below the column is read from the
 * attribute and stays with the column when a query renames or copies it.
 * <p>
 * Having children says nothing about where the column's value comes from, so this is an interface: an index's parent is a
 * {@link NestedFieldAttribute} as the relation gives it and a {@link NestedReferenceAttribute} once a query renames or
 * copies it, and a dataset's is a {@link DatasetFieldAttribute}. What copies or rebuilds a column, or reads its children,
 * asks for a {@link NestedAttribute}.
 */
public sealed interface NestedAttribute permits NestedFieldAttribute, NestedReferenceAttribute, DatasetFieldAttribute {

    /** The field keeps its own name when the attribute is renamed. */
    SchemaField<?> field();

    /**
     * Where the field is in its source: the names from the top down to it, joined by dots. It is the field's own name for a
     * column of the source, and {@code items.parts} for the list {@code parts} below an element of {@code items}, whatever
     * the query renamed either column to.
     */
    String sourcePath();

    /**
     * The columns that stand for what is below one element of this column, by their path below it: {@code qty}, and
     * {@code dims.w} for a value inside the struct {@code dims}. Each is named after this column, as {@code i.qty} is for a
     * column a query renamed to {@code i}, and has the type the schema gives it. A path has more than one column when its
     * fields share a name. What a source reads for a child is {@link #sourcePath} and the child's path, not the column's name.
     * <p>
     * Each call gives new columns.
     */
    SortedMap<String, List<Attribute>> children(Source source);

    /**
     * The type of the child at {@code path} below one element, as {@code qty} or {@code dims.w}, or {@code null} when the
     * schema has no child there, when the path names a struct or an object, or when more than one field has that path. It is
     * the type of the column {@link #children} gives for the path, so the two cannot disagree. A list or a map below the
     * element, and a field of a type a query cannot use, are {@link DataType#UNSUPPORTED}.
     */
    @Nullable
    default DataType childType(String path) {
        List<Attribute> columns = children(Source.EMPTY).get(path);
        return columns == null || columns.size() != 1 ? null : columns.getFirst().dataType();
    }

    /**
     * The column that a rename or a copy of this one gives, which is a reference as for any column, and still carries the
     * field and where it is in the source.
     */
    ReferenceAttribute copy(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic);
}
