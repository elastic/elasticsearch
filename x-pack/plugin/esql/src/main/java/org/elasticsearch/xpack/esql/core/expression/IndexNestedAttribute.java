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
import org.elasticsearch.xpack.esql.core.type.EsField;

/**
 * The parent of an index's nested objects, as a column: the {@link NestedAttribute} whose field is an {@link EsField}. The
 * fields of one nested object are the field's children.
 */
public final class IndexNestedAttribute extends NestedAttribute {

    public IndexNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        EsField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field, nullability, id, synthetic);
    }

    @Override
    public EsField field() {
        return (EsField) super.field();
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
        return new IndexNestedAttribute(source, qualifier, name, field(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, IndexNestedAttribute::new, qualifier(), name(), field(), nullable(), id(), synthetic());
    }
}
