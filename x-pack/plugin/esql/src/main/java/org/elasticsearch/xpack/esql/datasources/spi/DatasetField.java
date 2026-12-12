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
 * One field of a dataset's schema, as a source describes it.
 */
public record DatasetField(String name, DataType dataType, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    public DatasetField {
        for (Map.Entry<String, DatasetField> child : children.entrySet()) {
            if (child.getValue().name().equals(child.getKey()) == false) {
                throw new IllegalArgumentException(
                    "field [" + name + "] has child [" + child.getValue().name() + "] keyed as [" + child.getKey() + "]"
                );
            }
        }
        children = Map.copyOf(children);
    }

    /** A field with no children. */
    public static DatasetField value(String name, DataType dataType, boolean nullable) {
        return new DatasetField(name, dataType, nullable, Map.of());
    }

    /** This field under another name, with the same type, nullability and children. */
    public DatasetField withName(String newName) {
        return new DatasetField(newName, dataType, nullable, children);
    }

    /** This field with the given nullability, and the same name, type and children. */
    public DatasetField withNullability(boolean newNullable) {
        return new DatasetField(name, dataType, newNullable, children);
    }
}
