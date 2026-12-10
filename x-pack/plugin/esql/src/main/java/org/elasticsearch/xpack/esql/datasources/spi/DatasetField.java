/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaConflict;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * One field of a dataset's schema, as a source describes it. Children keep the order the source gave them.
 */
public record DatasetField(
    String name,
    DataType type,
    Nullability nullability,
    boolean collection,
    Map<String, DatasetField> children,
    @Nullable SchemaConflict conflict
) implements SchemaField<DatasetField> {

    public DatasetField {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(nullability, "nullability");
        Objects.requireNonNull(children, "children");
        if (children.isEmpty()) {
            // Almost every field is a value with no children; sharing one empty map keeps each to the record itself.
            children = Map.of();
        } else {
            children = copyChildren(name, children);
        }
    }

    private static Map<String, DatasetField> copyChildren(String name, Map<String, DatasetField> children) {
        LinkedHashMap<String, DatasetField> copy = new LinkedHashMap<>(children.size());
        for (Map.Entry<String, DatasetField> child : children.entrySet()) {
            if (child.getKey().equals(child.getValue().name()) == false) {
                throw new IllegalArgumentException(
                    "child [" + child.getValue().name() + "] of [" + name + "] is keyed as [" + child.getKey() + "]"
                );
            }
            copy.put(child.getKey(), child.getValue());
        }
        return Collections.unmodifiableMap(copy);
    }

    /**
     * Equal when every component is, children included and in the same order: the order is the source's, so two trees
     * that list the same children differently are different schemas.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof DatasetField other
            && collection == other.collection
            && name.equals(other.name)
            && type == other.type
            && nullability == other.nullability
            && Objects.equals(conflict, other.conflict)
            && sameChildrenInOrder(children, other.children);
    }

    @Override
    public int hashCode() {
        int hash = Objects.hash(name, type, nullability, collection, conflict);
        for (DatasetField child : children.values()) {
            hash = 31 * hash + child.hashCode();
        }
        return hash;
    }

    private static boolean sameChildrenInOrder(Map<String, DatasetField> a, Map<String, DatasetField> b) {
        if (a.size() != b.size()) {
            return false;
        }
        Iterator<DatasetField> other = b.values().iterator();
        for (DatasetField child : a.values()) {
            if (child.equals(other.next()) == false) {
                return false;
            }
        }
        return true;
    }

    /** A field with no children and no conflict. */
    public static DatasetField value(String name, DataType type, Nullability nullability) {
        return new DatasetField(name, type, nullability, false, Map.of(), null);
    }

    /** One value field per attribute, in order: the schema a source that only describes {@link SourceMetadata#schema()} has. */
    public static List<DatasetField> valuesOf(List<? extends Attribute> schema) {
        List<DatasetField> columns = new ArrayList<>(schema.size());
        for (Attribute attribute : schema) {
            columns.add(value(attribute.name(), attribute.dataType(), attribute.nullable()));
        }
        return Collections.unmodifiableList(columns);
    }
}
