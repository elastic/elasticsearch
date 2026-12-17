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

import java.util.Objects;

/**
 * A dataset column that is a list or a map. It holds the {@link DatasetField} it was made from, as a {@link FieldAttribute}
 * holds its field, so that what is below the column can be read from the attribute.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public final class DatasetFieldAttribute extends ReferenceAttribute {
    private final DatasetField field;

    public DatasetFieldAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), nullability, id, synthetic);
        assert field.kind() == DatasetField.Kind.LIST || field.kind() == DatasetField.Kind.MAP : field;
        this.field = field;
    }

    /** The field keeps its own name when the attribute is renamed. */
    public DatasetField field() {
        return field;
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("DatasetFieldAttribute obtains its type from the contained DatasetField.");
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
        return new DatasetFieldAttribute(source, qualifier, name, field, nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetFieldAttribute::new, qualifier(), name(), field, nullable(), id(), synthetic());
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (DatasetFieldAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field);
    }
}
