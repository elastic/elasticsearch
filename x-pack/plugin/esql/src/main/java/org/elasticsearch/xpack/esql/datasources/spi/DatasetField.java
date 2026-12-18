/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

/**
 * One field of a dataset's schema: its name, the Elasticsearch type it has, whether it can be missing, and the fields
 * below it. What kind of field it is, is its class, so a field holds only what its kind has:
 * <ul>
 * <li>A {@link ValueDatasetField} has no children.</li>
 * <li>A {@link StructDatasetField} has its fields.</li>
 * <li>A {@link ListDatasetField} has one child, its {@link ListDatasetField#element()}.</li>
 * <li>A {@link MapDatasetField} has two, its {@link MapDatasetField#key()} and its {@link MapDatasetField#value()}.</li>
 * </ul>
 */
public sealed interface DatasetField extends SchemaField<DatasetField>, ChildTypes permits ValueDatasetField, StructDatasetField,
    ListDatasetField, MapDatasetField {

    /** How deep a source's schema is described, counted from its top-level fields. One level further is unsupported. */
    int MAX_DEPTH = 64;

    /** The names of a list's one child, and of a map's two. */
    String ELEMENT_NAME = "_element";
    String KEY_NAME = "_key";
    String VALUE_NAME = "_value";

    /** A field with no children. */
    static DatasetField value(String name, DataType dataType, boolean nullable) {
        return new ValueDatasetField(name, dataType, nullable);
    }

    /** A struct with the given fields. */
    static DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new StructDatasetField(name, nullable, fields);
    }

    /** A list of {@code element}. */
    static DatasetField list(String name, boolean nullable, DatasetField element) {
        return new ListDatasetField(name, nullable, element);
    }

    /** A map from {@code key} to {@code value}. */
    static DatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
        return new MapDatasetField(name, nullable, key, value);
    }

    /** Whether this is a list whose element is a struct, which is the list a query can expand. */
    default boolean isListOfStructs() {
        return false;
    }

    /**
     * The fields below one element of a list of structs, and none for any other field: the values, lists and maps by their
     * dotted path below the element, going through structs only, as {@code price.amount} for a value inside the struct
     * {@code price}. A path has more than one field when a field has a dot in its name, as {@code a.b} next to {@code b}
     * inside {@code a}.
     */
    default SortedMap<String, List<DatasetField>> childFields() {
        return Collections.emptySortedMap();
    }

    /**
     * The type of the child at {@code path} below one element of a list of structs. A path that more than one field has is a
     * child whose type cannot be told, which is {@link DataType#UNSUPPORTED}, as a list or a map below the element is.
     */
    @Override
    @Nullable
    default DataType childType(String path) {
        return childType(childFields(), path);
    }

    /** {@link #childType(String)} from child fields that were already collected, see {@link #childFields}. */
    @Nullable
    static DataType childType(SortedMap<String, List<DatasetField>> childFields, String path) {
        List<DatasetField> fields = childFields.get(path);
        if (fields == null) {
            return null;
        }
        return fields.size() == 1 ? fields.getFirst().dataType() : DataType.UNSUPPORTED;
    }

    /** A value's type, or the kind of a struct, list or map: what it holds is not printed. */
    String typeName();

    /** This field under another name, with the same type, nullability and children. */
    DatasetField withName(String newName);

    /** This field with the given nullability, and the same name, type and children. */
    DatasetField withNullability(boolean newNullable);
}
