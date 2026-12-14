/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;

import java.util.Objects;

/**
 * Carries a {@link NestedField} that is not an index field. An index's nested field travels on a {@link FieldAttribute}, whose
 * content is an {@code EsField}; a nested field of any other source has none. The attribute only lives inside the analyzer, which
 * removes it before the plan leaves, so it has no wire form and {@link #writeTo} throws.
 */
public final class NestedScopeAttribute extends TypedAttribute {

    private final NestedField field;

    public NestedScopeAttribute(
        Source source,
        String name,
        DataType dataType,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic,
        NestedField field
    ) {
        super(source, name, dataType, nullability, id, synthetic);
        this.field = field;
    }

    public NestedField field() {
        return field;
    }

    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("nested scope fields must be lowered before plan serialization");
    }

    @Override
    public String getWriteableName() {
        return "NestedScopeAttribute";
    }

    @Override
    protected NestedScopeAttribute clone(
        Source source,
        String qualifier,
        String name,
        DataType type,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        // Like a metadata attribute, a scope attribute belongs to its relation and takes no qualifier
        return new NestedScopeAttribute(source, name, type, nullability, id, synthetic, field);
    }

    @Override
    protected String label() {
        return "n";
    }

    @Override
    public boolean isDimension() {
        return false;
    }

    @Override
    public boolean isMetric() {
        return false;
    }

    @Override
    protected NodeInfo<NestedScopeAttribute> info() {
        return NodeInfo.create(this, NestedScopeAttribute::new, name(), dataType(), nullable(), id(), synthetic(), field);
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        return super.innerEquals(o, ignoreIds) && Objects.equals(field, ((NestedScopeAttribute) o).field);
    }
}
