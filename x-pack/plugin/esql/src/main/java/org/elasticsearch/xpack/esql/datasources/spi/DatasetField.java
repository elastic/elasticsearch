/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.HashMap;
import java.util.Map;

/**
 * One field of a dataset's schema, as a source describes it.
 */
public record DatasetField(String name, DataType dataType, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    /**
     * Each child must be keyed by its name. The stored map is keyed by each child's own {@code name()} instance, so a key
     * that is an equal but separate {@code String} is not kept alongside the name.
     */
    public DatasetField {
        boolean keyedByOwnName = true;
        for (Map.Entry<String, DatasetField> child : children.entrySet()) {
            String childName = child.getValue().name();
            if (childName.equals(child.getKey()) == false) {
                throw new IllegalArgumentException("field [" + name + "] has child [" + childName + "] keyed as [" + child.getKey() + "]");
            }
            keyedByOwnName &= childName == child.getKey();
        }
        children = keyedByOwnName ? Map.copyOf(children) : keyedByOwnName(children);
    }

    private static Map<String, DatasetField> keyedByOwnName(Map<String, DatasetField> children) {
        Map<String, DatasetField> rekeyed = new HashMap<>(children.size());
        for (DatasetField child : children.values()) {
            rekeyed.put(child.name(), child);
        }
        return Map.copyOf(rekeyed);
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
