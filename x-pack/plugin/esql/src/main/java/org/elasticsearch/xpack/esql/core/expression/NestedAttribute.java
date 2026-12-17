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

import java.util.Objects;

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

    protected NestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        SchemaField<?> field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), nullability, id, synthetic);
        this.field = field;
    }

    /** The field keeps its own name when the attribute is renamed. */
    public SchemaField<?> field() {
        return field;
    }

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
        return Objects.hash(super.innerHashCode(ignoreIds), field);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (NestedAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field);
    }
}
