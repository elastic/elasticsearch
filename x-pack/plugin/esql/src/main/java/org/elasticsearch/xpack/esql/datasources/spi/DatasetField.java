/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.Map;

/**
 * One field of a dataset's schema: its name, the Elasticsearch type it has, whether it can be missing, and the fields
 * below it. What kind of field it is, is its class, so a field holds only what its kind has:
 * <ul>
 * <li>A {@link ValueDatasetField} has no children.</li>
 * <li>A {@link StructDatasetField} has its fields.</li>
 * <li>A {@link ListDatasetField} has one child, its {@link ListDatasetField#element()}.</li>
 * <li>A {@link MapDatasetField} has two, its {@link MapDatasetField#key()} and its {@link MapDatasetField#value()}.</li>
 * </ul>
 * A list and a map are the two a column can be nested in, and are a {@link NestedDatasetField}.
 */
public sealed interface DatasetField extends SchemaField<DatasetField> permits ValueDatasetField, StructDatasetField, NestedDatasetField {

    /** How deep a source's schema is described, counted from its top-level fields. One level further is unsupported. */
    int MAX_DEPTH = 64;

    /** The names of a list's one child, and of a map's two. */
    String ELEMENT_NAME = "_element";
    String KEY_NAME = "_key";
    String VALUE_NAME = "_value";

    /** A field with no children. */
    static ValueDatasetField value(String name, DataType dataType, boolean nullable) {
        return new ValueDatasetField(name, dataType, nullable);
    }

    /** A struct with the given fields. */
    static StructDatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new StructDatasetField(name, nullable, fields);
    }

    /** A list of {@code element}. */
    static ListDatasetField list(String name, boolean nullable, DatasetField element) {
        return new ListDatasetField(name, nullable, element);
    }

    /** A map from {@code key} to {@code value}. */
    static MapDatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
        return new MapDatasetField(name, nullable, key, value);
    }

    /** Whether this is the collection of a dataset: a list of structs. No other field is. */
    @Override
    default boolean isCollection() {
        return false;
    }

    /** A value's type, or the kind of a struct, list or map: what it holds is not printed. */
    String typeName();

    /** This field under another name, with the same type, nullability and children. */
    DatasetField withName(String newName);

    /** This field with the given nullability, and the same name, type and children. */
    DatasetField withNullability(boolean newNullable);
}
