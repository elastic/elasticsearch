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
        children = children.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(children));
    }

    /** A field with no children. */
    public static DatasetField value(String name, DataType type, boolean nullable) {
        return new DatasetField(name, type, nullable, Map.of());
    }
}
