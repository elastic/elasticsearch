/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.List;
import java.util.Objects;
import java.util.SortedMap;

/**
 * A column whose value has children that a schema defines, such as a dataset's list of structs or the parent of an index's
 * nested objects. It holds the {@link SchemaField} it was made from, as a {@link FieldAttribute} holds its field, so that
 * what is below the column is read from the attribute and stays with the column when a query renames or copies it.
 * <p>
 * Each source has its own field class and its own attribute, which gives the field as that class: a
 * {@link DatasetFieldAttribute} for a dataset, an {@link IndexNestedAttribute} for an index. What copies or rebuilds a column
 * asks for a {@link NestedAttribute} and keeps the attribute of its source.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public abstract sealed class NestedAttribute extends ReferenceAttribute permits DatasetFieldAttribute, IndexNestedAttribute {
    private final SchemaField<?> field;
    private final String sourcePath;

    protected NestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        SchemaField<?> field,
        String sourcePath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), nullability, id, synthetic);
        this.field = field;
        this.sourcePath = sourcePath;
    }

    /** The field keeps its own name when the attribute is renamed. */
    public SchemaField<?> field() {
        return field;
    }

    /**
     * Where the field is in its source: the names from the top down to it, joined by dots. It is the field's own name for a
     * column of the source, and {@code items.parts} for the list {@code parts} below an element of {@code items}, whatever
     * the query renamed either column to.
     */
    public String sourcePath() {
        return sourcePath;
    }

    /**
     * The columns that stand for what is below one element of this column, by their path below it: {@code qty}, and
     * {@code dims.w} for a value inside the struct {@code dims}. A path has more than one column when its fields share a
     * name. How a column is named is up to the source: a dataset's is named after this column, and an index's by where its
     * field is in the index, which is the name a shard loads.
     * <p>
     * A list or a map below the element is a {@link NestedAttribute} of the same source, whose {@link #sourcePath} starts
     * with this one's, so it gives its own children the same way. Each call gives new columns.
     */
    public abstract SortedMap<String, List<Attribute>> children(Source source);

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException(
            getClass().getSimpleName() + " obtains its type from the contained " + field.getClass().getSimpleName() + "."
        );
    }

    /** A copy keeps the field, and is the attribute of the same source. */
    @Override
    protected abstract Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType dataType,
        Nullability nullability,
        NameId id,
        boolean synthetic
    );

    @Override
    protected abstract NodeInfo<ReferenceAttribute> info();

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field, sourcePath);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (NestedAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field) && Objects.equals(sourcePath, other.sourcePath);
    }
}
