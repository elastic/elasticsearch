/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

/**
 * A map: its two children are its {@code key} and its {@code value}, which are held under the names
 * {@link DatasetField#KEY_NAME} and {@link DatasetField#VALUE_NAME} whatever they were given as. Elasticsearch has no type
 * for a map, so it is {@link DataType#UNSUPPORTED}.
 */
public record MapDatasetField(String name, boolean nullable, DatasetField key, DatasetField value) implements NestedDatasetField {

    public MapDatasetField {
        key = key.withName(KEY_NAME);
        value = value.withName(VALUE_NAME);
    }

    @Override
    public boolean isListOfStructs() {
        return false;
    }

    @Override
    public SortedMap<String, List<DatasetField>> childFields() {
        return Collections.emptySortedMap();
    }

    @Override
    public String typeName() {
        return "map";
    }

    @Override
    public DataType dataType() {
        return DataType.UNSUPPORTED;
    }

    @Override
    public Map<String, DatasetField> children() {
        return Map.of(key.name(), key, value.name(), value);
    }

    @Override
    public MapDatasetField withName(String newName) {
        return newName.equals(name) ? this : new MapDatasetField(newName, nullable, key, value);
    }

    @Override
    public MapDatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new MapDatasetField(name, newNullable, key, value);
    }
}
