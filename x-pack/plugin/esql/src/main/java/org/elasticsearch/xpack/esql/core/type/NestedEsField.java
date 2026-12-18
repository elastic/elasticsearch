/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The field of the parent of an index's nested objects, of the {@link DataType#NESTED} type, which holds the fields of one nested
 * object. They are kept apart from the properties, which are the fields of the parent documents that are named under the parent.
 * <p>
 * It is written with its nested fields to a node that reads the value of the nested type at {@link #ESQL_NESTED_CONTAINER}, as that
 * node reads them from the child documents. To an older node it is written as the {@link EsField} it extends, without them.
 */
public final class NestedEsField extends EsField implements ChildTypes {
    public static final TransportVersion ESQL_NESTED_CONTAINER = TransportVersion.fromName("esql_nested_container");

    private final Map<String, EsField> nestedFields;
    private volatile ChildFields lazyChildFields;

    /** The child fields by their path, and for each path the path of what holds the field, {@code null} for the nested object. */
    private record ChildFields(SortedMap<String, EsField> fields, Map<String, String> parents) {}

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
        assert field.getDataType() == DataType.NESTED
            : "the parent of nested objects has the nested type, not [" + field.getDataType() + "]";
        this.nestedFields = nestedFields;
    }

    NestedEsField(StreamInput in) throws IOException {
        super(in);
        this.nestedFields = in.readImmutableMap(EsField::readFrom);
    }

    @Override
    public void writeContent(StreamOutput out) throws IOException {
        super.writeContent(out);
        if (out.getTransportVersion().supports(ESQL_NESTED_CONTAINER)) {
            out.writeMap(nestedFields, (o, x) -> x.writeTo(out));
        }
    }

    @Override
    public String getWriteableName(TransportVersion transportVersion) {
        return transportVersion.supports(ESQL_NESTED_CONTAINER) ? "NestedEsField" : super.getWriteableName(transportVersion);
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
        return collectChildFields().fields();
    }

    /**
     * The path of what holds the child field at {@code path}, below one nested object: {@code dims} for {@code dims.w}, and
     * {@code null} for a field of the nested object itself or for a path that is no child field. It is what the walk of the
     * mapping gave, and is not read out of the path, as a name can hold a dot.
     */
    @Nullable
    public String childParent(String path) {
        return collectChildFields().parents().get(path);
    }

    private ChildFields collectChildFields() {
        ChildFields childFields = lazyChildFields;
        if (childFields == null) {
            SortedMap<String, EsField> fields = new TreeMap<>();
            Map<String, String> parents = new HashMap<>();
            forEachMappedField(null, nestedFields, field -> field instanceof NestedEsField == false, (parent, name, field) -> {
                fields.put(name, field);
                parents.put(name, parent);
            });
            lazyChildFields = childFields = new ChildFields(
                Collections.unmodifiableSortedMap(fields),
                Collections.unmodifiableMap(parents)
            );
        }
        return childFields;
    }

    @Override
    @Nullable
    public DataType childType(String path) {
        EsField child = childFields().get(path);
        return child == null ? null : child.getDataType();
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
