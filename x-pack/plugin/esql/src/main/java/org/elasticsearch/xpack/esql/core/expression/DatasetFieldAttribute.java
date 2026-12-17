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

/**
 * A dataset column that is a list or a map: the {@link NestedAttribute} whose field is a {@link DatasetField}.
 */
public final class DatasetFieldAttribute extends NestedAttribute {

    public DatasetFieldAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field, nullability, id, synthetic);
        assert field.kind() == DatasetField.Kind.LIST || field.kind() == DatasetField.Kind.MAP : field;
    }

    @Override
    public DatasetField field() {
        return (DatasetField) super.field();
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
        return new DatasetFieldAttribute(source, qualifier, name, field(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetFieldAttribute::new, qualifier(), name(), field(), nullable(), id(), synthetic());
    }
}
