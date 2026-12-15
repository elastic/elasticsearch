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
import java.util.Objects;

/**
 * One field of a dataset's schema, as a source describes it: its name, what kind of thing it is, the type Elasticsearch has
 * for it, whether it can be missing, and the fields below it. A schema describes what a source holds in full; whether an
 * operation can work with a field is for that operation to decide.
 * <ul>
 * <li>A {@link Kind#VALUE} has no children. Its type is the value's, or {@link DataType#UNSUPPORTED} when Elasticsearch has
 *     no type for it.</li>
 * <li>A {@link Kind#STRUCT} is {@link DataType#OBJECT}, and its children are its fields.</li>
 * <li>A {@link Kind#LIST} has one child, its {@link #element()}, which is a field of any kind.</li>
 * <li>A {@link Kind#MAP} has two children, its {@link #key()} and its {@link #value()}.</li>
 * </ul>
 * Elasticsearch has no type for a list, so a list is {@link DataType#UNSUPPORTED}. A map is {@link DataType#UNSUPPORTED}
 * until a source can serve it as {@link DataType#FLATTENED}. The children that stand for a list's element and a map's key
 * and value have names of their own, which no query sees and no other class spells; a struct may hold a field of the same
 * name, and the parent's kind tells the two apart. A child's name is its own, not a path.
 * <p>
 * A struct is not a column. A source gives a struct at the top of what it holds as that struct's fields, each a column
 * under a dotted name, so a struct is only ever found below a list or a map.
 */
public record DatasetField(String name, Kind kind, DataType dataType, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    /** What a field is. */
    public enum Kind {
        VALUE,
        STRUCT,
        LIST,
        MAP
    }

    /** How deep a field may sit in what a source holds, counting a field at the top as one. */
    public static final int MAX_DEPTH = 64;

    private static final String ELEMENT = "_element";
    private static final String KEY = "_key";
    private static final String VALUE = "_value";

    /**
     * Each child must be keyed by its name. The stored map is keyed by each child's own {@code name()} instance, so a key
     * that is an equal but separate {@code String} is not kept alongside the name. A field whose type or children are not
     * those of its kind is refused.
     */
    public DatasetField {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(dataType, "dataType");
        boolean keyedByOwnName = true;
        for (Map.Entry<String, DatasetField> child : children.entrySet()) {
            String childName = child.getValue().name();
            if (childName.equals(child.getKey()) == false) {
                throw new IllegalArgumentException("field [" + name + "] has child [" + childName + "] keyed as [" + child.getKey() + "]");
            }
            keyedByOwnName &= childName == child.getKey();
        }
        switch (kind) {
            case VALUE -> {
                if (children.isEmpty() == false) {
                    throw new IllegalArgumentException("value [" + name + "] has children");
                }
                if (dataType == DataType.OBJECT) {
                    throw new IllegalArgumentException("value [" + name + "] is [OBJECT], which is a struct's type");
                }
            }
            case STRUCT -> {
                if (dataType != DataType.OBJECT) {
                    throw new IllegalArgumentException("struct [" + name + "] must be [OBJECT], got [" + dataType + "]");
                }
            }
            case LIST -> {
                if (dataType != DataType.UNSUPPORTED) {
                    throw new IllegalArgumentException("list [" + name + "] must be [UNSUPPORTED], got [" + dataType + "]");
                }
                if (children.size() != 1 || children.containsKey(ELEMENT) == false) {
                    throw new IllegalArgumentException(
                        "list [" + name + "] must have its element as its one child, got " + children.keySet()
                    );
                }
            }
            case MAP -> {
                if (dataType != DataType.UNSUPPORTED && dataType != DataType.FLATTENED) {
                    throw new IllegalArgumentException("map [" + name + "] must be [UNSUPPORTED] or [FLATTENED], got [" + dataType + "]");
                }
                if (children.size() != 2 || children.containsKey(KEY) == false || children.containsKey(VALUE) == false) {
                    throw new IllegalArgumentException(
                        "map [" + name + "] must have its key and its value as its children, got " + children.keySet()
                    );
                }
            }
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

    /** A value of {@code dataType}. */
    public static DatasetField value(String name, DataType dataType, boolean nullable) {
        return new DatasetField(name, Kind.VALUE, dataType, nullable, Map.of());
    }

    /** A struct holding {@code fields}. */
    public static DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new DatasetField(name, Kind.STRUCT, DataType.OBJECT, nullable, fields);
    }

    /** A list of {@code element}, which takes the name a list's element has. */
    public static DatasetField list(String name, boolean nullable, DatasetField element) {
        DatasetField child = element.withName(ELEMENT);
        return new DatasetField(name, Kind.LIST, DataType.UNSUPPORTED, nullable, Map.of(child.name(), child));
    }

    /** A map from {@code key} to {@code value}, which take the names a map's key and value have. */
    public static DatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
        DatasetField keyChild = key.withName(KEY);
        DatasetField valueChild = value.withName(VALUE);
        return new DatasetField(
            name,
            Kind.MAP,
            DataType.UNSUPPORTED,
            nullable,
            Map.of(keyChild.name(), keyChild, valueChild.name(), valueChild)
        );
    }

    /** What each element of this list is. */
    public DatasetField element() {
        if (kind != Kind.LIST) {
            throw new IllegalStateException("field [" + name + "] is a " + kind + ", which has no element");
        }
        return children.get(ELEMENT);
    }

    /** What each key of this map is. */
    public DatasetField key() {
        if (kind != Kind.MAP) {
            throw new IllegalStateException("field [" + name + "] is a " + kind + ", which has no key");
        }
        return children.get(KEY);
    }

    /** What each value of this map is. */
    public DatasetField value() {
        if (kind != Kind.MAP) {
            throw new IllegalStateException("field [" + name + "] is a " + kind + ", which has no value");
        }
        return children.get(VALUE);
    }

    /** This field under another name, and otherwise the same. */
    public DatasetField withName(String newName) {
        return newName.equals(name) ? this : new DatasetField(newName, kind, dataType, nullable, children);
    }

    /** This field with the given nullability, and otherwise the same. */
    public DatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new DatasetField(name, kind, dataType, newNullable, children);
    }
}
