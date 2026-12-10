/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One field of a dataset's schema, as a source describes it. Children keep the order the source gave them; equality
 * compares them as a map, as {@code EsField} does.
 */
public record DatasetField(String name, DataType type, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    public DatasetField {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(children, "children");
        if (children.isEmpty()) {
            children = Map.of();
        } else {
            LinkedHashMap<String, DatasetField> copy = new LinkedHashMap<>(children.size());
            for (Map.Entry<String, DatasetField> child : children.entrySet()) {
                copy.put(child.getKey(), Objects.requireNonNull(child.getValue(), "child"));
            }
            children = Collections.unmodifiableMap(copy);
        }
    }

    /** A field with no children. */
    public static DatasetField value(String name, DataType type, boolean nullable) {
        return new DatasetField(name, type, nullable, Map.of());
    }

    /** This field under another name, with the same type, nullability and children. */
    public DatasetField withName(String newName) {
        return new DatasetField(newName, type, nullable, children);
    }

    /** This field with the given nullability, and the same name, type and children. */
    public DatasetField withNullable(boolean newNullable) {
        return new DatasetField(name, type, newNullable, children);
    }
}
