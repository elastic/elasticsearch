/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import java.util.Map;
import java.util.Objects;

/**
 * The field of the column of a nested collection, which carries the children that field discovery found under it, so that the
 * collection and its children are read from the column. The children are kept apart from the properties: those are the fields
 * named under the collection that are fields of the parent documents, such as runtime fields, which are columns of their own.
 * <p>
 * It is written as the {@link EsField} it extends: a plan read back from the wire has that field, without the children, which are only
 * needed while the plan is analyzed. Analysis drops them at its end, see {@code NestedColumnBoundary}.
 */
public final class NestedEsField extends EsField {
    private final Map<String, EsField> children;

    public NestedEsField(EsField field, Map<String, EsField> children) {
        super(
            field.getName(),
            DataType.NESTED,
            field.getProperties(),
            field.isAggregatable(),
            field.isAlias(),
            field.getTimeSeriesFieldType(),
            field.isPassthrough(),
            field.isStaticallySingleValued()
        );
        assert field.getDataType() == DataType.NESTED : field;
        this.children = children;
    }

    /**
     * The children of the collection by their name relative to it: values, objects that hold their own, and nested collections. Unlike
     * for other fields, these are not the properties.
     */
    @Override
    public Map<String, EsField> children() {
        return children;
    }

    /** The same field without the children, as it is written to other nodes. */
    public EsField withoutChildren() {
        return super.withProperties(getProperties());
    }

    @Override
    public EsField withProperties(Map<String, EsField> properties) {
        return new NestedEsField(super.withProperties(properties), children);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && children.equals(((NestedEsField) o).children);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), children);
    }
}
