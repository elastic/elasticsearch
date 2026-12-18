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
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.NestedDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.StructDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;

import java.util.Objects;

/**
 * A column a dataset gives. It holds the {@link DatasetField} it was made from, as a {@link FieldAttribute} holds its field,
 * so that a column of the source can be told from one a query computed. A list or a map is the subclass
 * {@link DatasetNestedAttribute}, which also answers for what is below the column.
 * <p>
 * It is not a {@link FieldAttribute}, which the planner reads as a field Lucene has. It is a {@link ReferenceAttribute} so
 * that it is written as one: a plan read back from the wire has that attribute, without the field. A rule that can run on
 * a plan read back therefore cannot rely on this class.
 * <p>
 * A rename or a copy of a column is no column of the source. It is a plain {@link ReferenceAttribute}, as a rename of an
 * index's column is, see {@link Alias#toAttribute}; only a list or a map keeps its field through one.
 */
public sealed class DatasetFieldAttribute extends ReferenceAttribute permits DatasetNestedAttribute {
    private final DatasetField field;
    private final String fieldPath;

    /**
     * @param fieldPath where the field is in the source: the names from the top down to it, joined by dots, which for a
     *                  column of the source is the field's own name
     */
    public DatasetFieldAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        String fieldPath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), nullability, id, synthetic);
        this.field = field;
        this.fieldPath = fieldPath;
    }

    /**
     * The column a query plans with for a field of a dataset's schema, which is the one place that picks the class from the
     * field, as {@link FieldAttribute#ofMappedField} is for an index. It is not synthetic: a dataset's columns are
     * user-addressable, and name resolution skips synthetic attributes.
     */
    public static DatasetFieldAttribute column(Source source, DatasetField field) {
        Nullability nullability = nullability(field);
        return switch (field) {
            case ValueDatasetField value -> new DatasetFieldAttribute(
                source,
                null,
                value.name(),
                value,
                value.name(),
                nullability,
                null,
                false
            );
            case StructDatasetField struct -> new DatasetFieldAttribute(
                source,
                null,
                struct.name(),
                struct,
                struct.name(),
                nullability,
                null,
                false
            );
            case NestedDatasetField nested -> new DatasetNestedAttribute(
                source,
                null,
                nested.name(),
                nested,
                nested.name(),
                nullability,
                null,
                false
            );
        };
    }

    /** The nullability of the column {@link #column} builds for a field. */
    public static Nullability nullability(DatasetField field) {
        return field.nullable() ? Nullability.TRUE : Nullability.FALSE;
    }

    /** The field keeps its own name when the attribute is renamed. */
    public DatasetField field() {
        return field;
    }

    /** Where the field is in its source, whatever the query named the column. */
    public String fieldPath() {
        return fieldPath;
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("DatasetFieldAttribute obtains its type from the contained DatasetField.");
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field, fieldPath);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (DatasetFieldAttribute) o;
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
        return new DatasetFieldAttribute(source, qualifier, name, field, fieldPath, nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetFieldAttribute::new, qualifier(), name(), field(), fieldPath(), nullable(), id(), synthetic());
    }
}
