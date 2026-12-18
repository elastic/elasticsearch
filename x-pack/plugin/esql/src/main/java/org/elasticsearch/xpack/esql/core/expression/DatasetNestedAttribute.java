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

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.SortedMap;

/**
 * A dataset column that is a list or a map: the {@link NestedAttribute} whose field is a {@link DatasetField}. It holds the
 * field it was made from, as a {@link FieldAttribute} holds its field, so that what is below the column can be read from the
 * attribute.
 * <p>
 * A dataset's own list of structs is a column of the type {@link DataType#NESTED}, as an index's nested parent is, where every
 * node knows that type; elsewhere, and below an element, a list or a map has the type of its field. The field keeps the type the
 * source gives it, which is what a reader reads.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public final class DatasetNestedAttribute extends ReferenceAttribute implements NestedAttribute<DatasetField> {
    private final DatasetField field;
    private final String fieldPath;
    private volatile SortedMap<String, List<DatasetField>> lazyChildFields;

    public DatasetNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        String fieldPath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        this(source, qualifier, name, field, fieldPath, false, nullability, id, synthetic);
    }

    /**
     * The column of {@code field}, which is a {@link DataType#NESTED} column if {@code nestedType} and the field is a collection,
     * a list of structs, and has the type of its field otherwise.
     */
    public DatasetNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        String fieldPath,
        boolean nestedType,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, nestedType && field.isCollection() ? DataType.NESTED : field.dataType(), nullability, id, synthetic);
        this.field = field;
        this.fieldPath = fieldPath;
        assert field.kind() == DatasetField.Kind.LIST || field.kind() == DatasetField.Kind.MAP : field;
    }

    /**
     * The column a query plans with for a field of a dataset's schema, with the type the field has. A list or a map carries its
     * field. It is not synthetic: a dataset's columns are user-addressable, and name resolution skips synthetic attributes.
     */
    public static ReferenceAttribute column(Source source, DatasetField field) {
        return column(source, field, false);
    }

    /**
     * {@link #column(Source, DatasetField)}, where a list of structs is a {@link DataType#NESTED} column if {@code nestedType}, which
     * is whether every node of the cluster knows that type.
     */
    public static ReferenceAttribute column(Source source, DatasetField field, boolean nestedType) {
        return column(source, field, field.name(), field.name(), nestedType);
    }

    /** The nullability of the column {@link #column} builds for a field. */
    public static Nullability nullability(DatasetField field) {
        return field.nullable() ? Nullability.TRUE : Nullability.FALSE;
    }

    private static ReferenceAttribute column(Source source, DatasetField field, String name, String fieldPath, boolean nestedType) {
        return column(source, field, name, fieldPath, nestedType, nullability(field));
    }

    /** As above, for a column whose nullability is not the field's, so that the field stays as the dataset gives it. */
    private static ReferenceAttribute column(
        Source source,
        DatasetField field,
        String name,
        String fieldPath,
        boolean nestedType,
        Nullability nullability
    ) {
        return switch (field.kind()) {
            case VALUE, STRUCT -> new ReferenceAttribute(source, null, name, field.dataType(), nullability, null, false);
            case LIST, MAP -> new DatasetNestedAttribute(source, null, name, field, fieldPath, nestedType, nullability, null, false);
        };
    }

    /** A list of structs, whatever type its column has. */
    @Override
    public boolean isCollection() {
        return field.isCollection();
    }

    @Override
    public SortedMap<String, List<DatasetField>> childFields() {
        SortedMap<String, List<DatasetField>> childFields = lazyChildFields;
        if (childFields == null) {
            lazyChildFields = childFields = Collections.unmodifiableSortedMap(field.childFields());
        }
        return childFields;
    }

    /**
     * The column {@link #column} builds for the field: a plain reference for a value, and a {@link DatasetNestedAttribute} for a
     * list or a map. A list of structs is a {@link DataType#NESTED} column where this one is, as the nested type is known
     * there, and every other column has the type its field has. The column is nullable whatever the field says, because a row whose
     * list has no elements has no value for it, and the field it carries keeps the nullability the dataset gives it.
     */
    @Override
    public Attribute attributeOf(Source source, String name, String path, DatasetField child) {
        return column(source, child, name, fieldPath + "." + path, dataType() == DataType.NESTED, Nullability.TRUE);
    }

    /** The field keeps its own name when the attribute is renamed. */
    @Override
    public DatasetField field() {
        return field;
    }

    @Override
    public String fieldPath() {
        return fieldPath;
    }

    /**
     * The field's answer, from the child fields this attribute keeps: the field is a record and walks its schema on each call. A
     * list of structs is {@link DataType#NESTED} where this column is, as {@link #attributeOf} makes it.
     */
    @Override
    public ChildTypes childTypes() {
        return path -> {
            List<DatasetField> fields = childFields().get(path);
            if (dataType() == DataType.NESTED && fields != null && fields.size() == 1 && fields.getFirst().isCollection()) {
                return DataType.NESTED;
            }
            return DatasetField.childType(childFields(), path);
        };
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
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field, fieldPath);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (DatasetNestedAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field) && Objects.equals(fieldPath, other.fieldPath);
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
        return new DatasetNestedAttribute(
            source,
            qualifier,
            name,
            field(),
            fieldPath(),
            dataType == DataType.NESTED,
            nullability,
            id,
            synthetic
        );
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(
            this,
            DatasetNestedAttribute::new,
            qualifier(),
            name(),
            field(),
            fieldPath(),
            dataType() == DataType.NESTED,
            nullable(),
            id(),
            synthetic()
        );
    }
}
