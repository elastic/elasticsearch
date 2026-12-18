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
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;

/**
 * A dataset column that is a value. A rename or a copy of it is no column of the source: it is a plain
 * {@link ReferenceAttribute}, as a rename of an index's column is, see {@link Alias#toAttribute}. So is what a merge gives
 * for it, and the column once a query fills it.
 */
public final class DatasetValueAttribute extends DatasetFieldAttribute {
    private final ValueDatasetField field;

    public DatasetValueAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        ValueDatasetField field,
        String fieldPath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), fieldPath, nullability, id, synthetic);
        this.field = field;
    }

    @Override
    public ValueDatasetField field() {
        return field;
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("DatasetValueAttribute obtains its type from the contained DatasetField.");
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
        return new DatasetValueAttribute(source, qualifier, name, field, fieldPath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetValueAttribute::new, qualifier(), name(), field(), fieldPath(), nullable(), id(), synthetic());
    }
}
