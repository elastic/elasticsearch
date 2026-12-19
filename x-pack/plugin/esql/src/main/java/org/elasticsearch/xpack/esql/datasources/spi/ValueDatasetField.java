/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.Map;

/** A field with no children, which is most fields: it holds no map of them. */
public record ValueDatasetField(String name, DataType dataType, boolean nullable) implements DatasetField {

    @Override
    public String typeName() {
        return dataType.typeName();
    }

    @Override
    public Map<String, DatasetField> children() {
        return Map.of();
    }

    @Override
    public ValueDatasetField withName(String newName) {
        return newName.equals(name) ? this : new ValueDatasetField(newName, dataType, nullable);
    }

    @Override
    public ValueDatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new ValueDatasetField(name, dataType, newNullable);
    }
}
