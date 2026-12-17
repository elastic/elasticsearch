/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.core.Nullable;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The field of the parent of an index's nested objects, which holds the fields of one nested object. They are kept apart from
 * the properties, which are the fields of the parent documents that are named under the parent.
 * <p>
 * It is written as the {@link EsField} it extends: a plan read back from the wire has that field, without the nested fields.
 */
public final class NestedEsField extends EsField implements ChildTypes {
    private final Map<String, EsField> nestedFields;
    private volatile SortedMap<String, EsField> lazyChildFields;

    public NestedEsField(EsField field, Map<String, EsField> nestedFields) {
        super(
            field.getName(),
            field.getDataType(),
            field.getProperties(),
            field.isAggregatable(),
            field.isAlias(),
            field.getTimeSeriesFieldType(),
            field.isPassthrough(),
            field.isStaticallySingleValued()
        );
        this.nestedFields = nestedFields;
    }

    /** The fields under this one are those of one nested object, by their name in it, and not the properties. */
    @Override
    public Map<String, EsField> children() {
        return nestedFields;
    }

    /**
     * The fields below one nested object that are columns, by their dotted path, as {@link EsField#forEachMappedField} gives
     * the columns of an index. A nested object below this one is one field: its nested fields are its own, and its
     * properties are not walked.
     */
    public SortedMap<String, EsField> childFields() {
        SortedMap<String, EsField> childFields = lazyChildFields;
        if (childFields == null) {
            SortedMap<String, EsField> fields = new TreeMap<>();
            forEachMappedField(
                null,
                nestedFields,
                field -> field instanceof NestedEsField == false,
                (parent, name, field) -> fields.put(name, field)
            );
            lazyChildFields = childFields = Collections.unmodifiableSortedMap(fields);
        }
        return childFields;
    }

    @Override
    @Nullable
    public DataType childType(String path) {
        EsField child = childFields().get(path);
        if (child == null) {
            return null;
        }
        // a nested object below this one is no value, whatever type its field has
        return child instanceof NestedEsField ? DataType.UNSUPPORTED : child.getDataType();
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        return new NestedEsField(super.withProperties(newProperties), nestedFields);
    }

    @Override
    public EsField withDataType(DataType esDataType) {
        return esDataType == getDataType() ? this : new NestedEsField(super.withDataType(esDataType), nestedFields);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && Objects.equals(nestedFields, ((NestedEsField) o).nestedFields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), nestedFields);
    }
}
