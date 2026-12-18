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
import org.elasticsearch.xpack.esql.core.type.NestedEsField;

import java.util.List;
import java.util.SortedMap;

/**
 * A field a column can be nested in: a list or a map. It answers for what is below the column, as a
 * {@link NestedEsField} does for an index.
 */
public sealed interface NestedDatasetField extends DatasetField, ChildTypes permits ListDatasetField, MapDatasetField {

    /** Whether this is a list whose element is a struct, which is the list a query can expand. */
    boolean isListOfStructs();

    /**
     * The fields below one element of a list of structs, and none for any other field: the values, lists and maps by their
     * dotted path below the element, going through structs only, as {@code price.amount} for a value inside the struct
     * {@code price}. A path has more than one field when a field has a dot in its name, as {@code a.b} next to {@code b}
     * inside {@code a}.
     */
    SortedMap<String, List<DatasetField>> childFields();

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

    @Override
    NestedDatasetField withName(String newName);

    @Override
    NestedDatasetField withNullability(boolean newNullable);
}
