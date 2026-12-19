/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.HashMap;
import java.util.Map;

/**
 * A struct: its children are its {@code fields}, any number of them, under their own names. It is
 * {@link DataType#OBJECT}, and it is never a column: a source gives a top-level struct's fields as columns under dotted
 * names.
 */
public record StructDatasetField(String name, boolean nullable, Map<String, DatasetField> fields) implements DatasetField {

    /**
     * Each field must be keyed by its name. The stored map is keyed by each field's own {@code name()} instance, so a
     * key that is an equal but separate {@code String} is not kept alongside the name.
     */
    public StructDatasetField {
        boolean keyedByOwnName = true;
        for (Map.Entry<String, DatasetField> field : fields.entrySet()) {
            String fieldName = field.getValue().name();
            if (fieldName.equals(field.getKey()) == false) {
                throw new IllegalArgumentException("field [" + name + "] has child [" + fieldName + "] keyed as [" + field.getKey() + "]");
            }
            keyedByOwnName &= fieldName == field.getKey();
        }
        fields = keyedByOwnName ? Map.copyOf(fields) : keyedByOwnName(fields);
    }

    private static Map<String, DatasetField> keyedByOwnName(Map<String, DatasetField> fields) {
        Map<String, DatasetField> rekeyed = new HashMap<>(fields.size());
        for (DatasetField field : fields.values()) {
            rekeyed.put(field.name(), field);
        }
        return Map.copyOf(rekeyed);
    }

    @Override
    public String typeName() {
        return "struct";
    }

    @Override
    public DataType dataType() {
        return DataType.OBJECT;
    }

    @Override
    public Map<String, DatasetField> children() {
        return fields;
    }

    @Override
    public StructDatasetField withName(String newName) {
        return newName.equals(name) ? this : new StructDatasetField(newName, nullable, fields);
    }

    @Override
    public StructDatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new StructDatasetField(name, newNullable, fields);
    }
}
