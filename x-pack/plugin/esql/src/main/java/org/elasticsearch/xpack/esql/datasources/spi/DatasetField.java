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
 * One field of a dataset's schema, as a source describes it. It is one of four things, wherever it sits:
 * <ul>
 * <li>a value: a value type and no children;</li>
 * <li>a struct: {@link DataType#OBJECT}, with its fields as children. There is one of it where it sits;</li>
 * <li>a list of structs: {@code repeated}, with the fields of one element as children. A row, or an element of a list
 *     it sits in, holds any number of elements. Its type is {@link DataType#UNSUPPORTED}, because it is not usable as a
 *     column;</li>
 * <li>a field the source does not describe: {@link DataType#UNSUPPORTED} and no children.</li>
 * </ul>
 * A child is itself one of these. Its name is its own, not a path.
 *
 * @param repeated whether there are any number of this field where it sits, rather than one
 */
public record DatasetField(String name, DataType dataType, boolean nullable, boolean repeated, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    /**
     * Each child must be keyed by its name. The stored map is keyed by each child's own {@code name()} instance, so a key
     * that is an equal but separate {@code String} is not kept alongside the name. A field that is none of the four
     * things a field can be is refused.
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
        if (repeated && dataType != DataType.UNSUPPORTED) {
            throw new IllegalArgumentException("repeated field [" + name + "] must be [UNSUPPORTED], got [" + dataType + "]");
        }
        if (children.isEmpty() == false && repeated == false && dataType != DataType.OBJECT) {
            throw new IllegalArgumentException(
                "field [" + name + "] of type [" + dataType + "] has children, which only a struct or a list of structs has"
            );
        }
        children = keyedByOwnName ? Map.copyOf(children) : keyedByOwnName(children);
    }

    /** A field there is one of where it sits: a value, a struct, or a field the source does not describe. */
    public DatasetField(String name, DataType dataType, boolean nullable, Map<String, DatasetField> children) {
        this(name, dataType, nullable, false, children);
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
        return new DatasetField(name, dataType, nullable, false, Map.of());
    }

    /** A struct holding {@code fields}. */
    public static DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new DatasetField(name, DataType.OBJECT, nullable, false, fields);
    }

    /** A list of structs, each element holding {@code elementFields}. */
    public static DatasetField listOfStructs(String name, boolean nullable, Map<String, DatasetField> elementFields) {
        return new DatasetField(name, DataType.UNSUPPORTED, nullable, true, elementFields);
    }

    /** This field under another name, and otherwise the same. */
    public DatasetField withName(String newName) {
        return new DatasetField(newName, dataType, nullable, repeated, children);
    }

    /** This field with the given nullability, and otherwise the same. */
    public DatasetField withNullability(boolean newNullable) {
        return new DatasetField(name, dataType, newNullable, repeated, children);
    }
}
