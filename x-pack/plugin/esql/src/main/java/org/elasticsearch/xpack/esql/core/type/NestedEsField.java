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
 * node reads them from the child documents. To an older node it is written as the {@link EsField} it extends, without them. The
 * {@link #scope} is only for the analysis on the coordinator and is never written, see {@code CollectionColumnBoundary}.
 */
public final class NestedEsField extends EsField implements ChildTypes {
    public static final TransportVersion ESQL_NESTED_CONTAINER = TransportVersion.fromName("esql_nested_container");

    private final Map<String, EsField> nestedFields;
    @Nullable
    private final NestedScopeField scope;
    private volatile ChildFields lazyChildFields;

    /** The child fields by their path, and for each path the path of what holds the field, {@code null} for the nested object. */
    private record ChildFields(SortedMap<String, EsField> fields, Map<String, String> parents) {}

    public NestedEsField(EsField field, Map<String, EsField> nestedFields) {
        this(field, nestedFields, null);
    }

    private NestedEsField(EsField field, Map<String, EsField> nestedFields, @Nullable NestedScopeField scope) {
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
        this.scope = scope;
    }

    /**
     * The field of the parent {@code field} of the nested objects that {@code collection}, of the private nested schema, holds. It
     * keeps {@code collection}, see {@link #scope}.
     */
    public static NestedEsField of(EsField field, NestedScopeField collection) {
        assert collection.kind() == NestedScopeField.Kind.COLLECTION : "the nested objects are a collection";
        return new NestedEsField(field, childrenOf(collection), collection);
    }

    /**
     * What only the indices know of the nested objects, which the ordinary fields of {@link #children} cannot say: how the indices
     * disagree on the nested mapping of a field, and which names some index defines as runtime fields of the parent documents.
     * {@code NESTED_EXPAND} and {@code NESTED_ANY} read it from the column, wherever the column was copied to. {@code null} for a
     * field that was not made from the private nested schema.
     * <p>
     * TODO: Derive this from the children the column carries and drop it, see elastic/esql-planning#3239.
     */
    @Nullable
    public NestedScopeField scope() {
        return scope;
    }

    /** The private nested schema of the field {@code relative} below one nested object, or {@code null} if there is none. */
    @Nullable
    public NestedScopeField scopeOf(String relative) {
        EsField field = scope;
        // The private nested schema is a tree with a level for every dot of a name
        for (String part : relative.split("\\.")) {
            field = field == null ? null : field.getProperties().get(part);
        }
        return field instanceof NestedScopeField child ? child : null;
    }

    /**
     * The children of a collection or of an object under it, as ordinary fields: a value is the field resolution made of it, with the
     * fields another index maps under it as an object, an object holds its own children, and a collection under the collection is a
     * column of the nested type with its own children.
     */
    private static Map<String, EsField> childrenOf(EsField scoped) {
        Map<String, EsField> children = new TreeMap<>();
        for (Map.Entry<String, EsField> entry : scoped.getProperties().entrySet()) {
            String name = entry.getKey();
            EsField child = entry.getValue();
            if (child instanceof NestedScopeField field && field.kind() == NestedScopeField.Kind.VALUE) {
                // A value that another index maps as an object holds that object's fields too
                children.put(name, child.getProperties().isEmpty() ? field.leaf() : field.leaf().withProperties(childrenOf(child)));
            } else if (child instanceof NestedScopeField field && field.kind() == NestedScopeField.Kind.COLLECTION) {
                children.put(name, of(new EsField(name, DataType.NESTED, Map.of(), false, TimeSeriesFieldType.NONE), field));
            } else {
                children.put(name, new EsField(name, DataType.OBJECT, childrenOf(child), false, TimeSeriesFieldType.NONE));
            }
        }
        return children;
    }

    NestedEsField(StreamInput in) throws IOException {
        super(in);
        this.nestedFields = in.readImmutableMap(EsField::readFrom);
        this.scope = null;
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
        return new NestedEsField(super.withProperties(newProperties), nestedFields, scope);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o)
            && Objects.equals(nestedFields, ((NestedEsField) o).nestedFields)
            && Objects.equals(scope, ((NestedEsField) o).scope);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), nestedFields, scope);
    }
}
