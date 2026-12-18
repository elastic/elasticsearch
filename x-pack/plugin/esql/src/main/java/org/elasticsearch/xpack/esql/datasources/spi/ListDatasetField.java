/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A list: its one child is its {@code element}, which is held under the name {@link DatasetField#ELEMENT_NAME} whatever
 * it was given as. Elasticsearch has no type for a list, so it is {@link DataType#UNSUPPORTED}.
 */
public record ListDatasetField(String name, boolean nullable, DatasetField element) implements NestedDatasetField {

    public ListDatasetField {
        element = element.withName(ELEMENT_NAME);
    }

    @Override
    public boolean isListOfStructs() {
        return element instanceof StructDatasetField;
    }

    @Override
    public SortedMap<String, List<DatasetField>> childFields() {
        if (element instanceof StructDatasetField struct) {
            SortedMap<String, List<DatasetField>> childFields = new TreeMap<>();
            collectChildFields(struct, "", childFields);
            return childFields;
        }
        return Collections.emptySortedMap();
    }

    private static void collectChildFields(StructDatasetField struct, String prefix, SortedMap<String, List<DatasetField>> childFields) {
        for (DatasetField child : struct.fields().values()) {
            String path = prefix + child.name();
            if (child instanceof StructDatasetField inner) {
                collectChildFields(inner, path + ".", childFields);
            } else {
                childFields.computeIfAbsent(path, p -> new ArrayList<>()).add(child);
            }
        }
    }

    @Override
    public String typeName() {
        return "list";
    }

    @Override
    public DataType dataType() {
        return DataType.UNSUPPORTED;
    }

    @Override
    public Map<String, DatasetField> children() {
        return Map.of(element.name(), element);
    }

    @Override
    public ListDatasetField withName(String newName) {
        return newName.equals(name) ? this : new ListDatasetField(newName, nullable, element);
    }

    @Override
    public ListDatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new ListDatasetField(name, newNullable, element);
    }
}
