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
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.NestedDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.StructDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;

import java.util.Collections;
import java.util.List;
import java.util.SortedMap;

/**
 * A dataset column that is a list or a map: the {@link NestedAttribute} whose field is a {@link DatasetField}. What is below
 * the column is read from the field it holds, and unlike a value column it keeps that field when a query renames or copies
 * it.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public final class DatasetNestedAttribute extends DatasetFieldAttribute implements NestedAttribute<DatasetField> {
    private final NestedDatasetField field;
    private volatile SortedMap<String, List<DatasetField>> lazyChildFields;

    public DatasetNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        NestedDatasetField field,
        String fieldPath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), fieldPath, nullability, id, synthetic);
        this.field = field;
    }

    /** A list whose element is a struct. A list of values or of lists, and a map, cannot be expanded. */
    @Override
    public boolean isExpandable() {
        return field().isListOfStructs();
    }

    @Override
    public SortedMap<String, List<DatasetField>> childFields() {
        SortedMap<String, List<DatasetField>> childFields = lazyChildFields;
        if (childFields == null) {
            lazyChildFields = childFields = Collections.unmodifiableSortedMap(field().childFields());
        }
        return childFields;
    }

    /**
     * A plain reference for a value: what is read for it is this column's {@link #fieldPath} and the child's path, which the
     * command that expands the column holds. A list or a map below the element is a {@link DatasetNestedAttribute}. Either is
     * nullable whatever the field says: a row whose list has no elements has no value for it.
     */
    @Override
    public Attribute attributeOf(Source source, String name, String path, DatasetField child) {
        return switch (child) {
            case ValueDatasetField value -> new ReferenceAttribute(source, null, name, value.dataType(), Nullability.TRUE, null, false);
            case StructDatasetField struct -> new ReferenceAttribute(source, null, name, struct.dataType(), Nullability.TRUE, null, false);
            case NestedDatasetField nested -> new DatasetNestedAttribute(
                source,
                null,
                name,
                nested.withNullability(true),
                fieldPath() + "." + path,
                Nullability.TRUE,
                null,
                false
            );
        };
    }

    /** The field keeps its own name when the attribute is renamed. */
    @Override
    public NestedDatasetField field() {
        return field;
    }

    /** The field's answer, from the child fields this attribute keeps: the field is a record and walks its schema on each call. */
    @Override
    public ChildTypes childTypes() {
        return path -> NestedDatasetField.childType(childFields(), path);
    }

    @Override
    public ReferenceAttribute asReference(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic) {
        return (ReferenceAttribute) clone(source, null, name, dataType(), nullability, id, synthetic);
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("DatasetNestedAttribute obtains its type from the contained DatasetField.");
    }

    @Override
    protected Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType dataType,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        return new DatasetNestedAttribute(source, qualifier, name, field(), fieldPath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetNestedAttribute::new, qualifier(), name(), field(), fieldPath(), nullable(), id(), synthetic());
    }
}
