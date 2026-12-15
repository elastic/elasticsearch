/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * One field of a dataset's schema: its name, its kind, the Elasticsearch type it has, whether it can be missing, and the
 * fields below it.
 * <ul>
 * <li>A {@link Kind#VALUE} has no children.</li>
 * <li>A {@link Kind#STRUCT} is {@link DataType#OBJECT}; its children are its fields. It is never a column: a source gives
 *     a top-level struct's fields as columns under dotted names.</li>
 * <li>A {@link Kind#LIST} has one child, its {@link #element()}.</li>
 * <li>A {@link Kind#MAP} has two, its {@link #key()} and its {@link #value()}, unless {@link #prune} left them out.</li>
 * </ul>
 * Elasticsearch has no type for a list or a map, so both are {@link DataType#UNSUPPORTED}.
 */
public record DatasetField(String name, Kind kind, DataType dataType, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField> {

    public enum Kind {
        VALUE,
        STRUCT,
        LIST,
        MAP
    }

    /** How deep a source's schema is described, counted from its top-level fields. One level further is unsupported. */
    public static final int MAX_DEPTH = 64;

    /** The names of a list's one child, and of a map's two. */
    public static final String ELEMENT_NAME = "_element";
    public static final String KEY_NAME = "_key";
    public static final String VALUE_NAME = "_value";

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
        return new DatasetField(name, Kind.VALUE, dataType, nullable, Map.of());
    }

    /** A struct with the given fields. */
    public static DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new DatasetField(name, Kind.STRUCT, DataType.OBJECT, nullable, fields);
    }

    /** A list of {@code element}. */
    public static DatasetField list(String name, boolean nullable, DatasetField element) {
        DatasetField child = element.withName(ELEMENT_NAME);
        return new DatasetField(name, Kind.LIST, DataType.UNSUPPORTED, nullable, Map.of(child.name(), child));
    }

    /** A map from {@code key} to {@code value}. */
    public static DatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
        DatasetField keyChild = key.withName(KEY_NAME);
        DatasetField valueChild = value.withName(VALUE_NAME);
        return new DatasetField(
            name,
            Kind.MAP,
            DataType.UNSUPPORTED,
            nullable,
            Map.of(keyChild.name(), keyChild, valueChild.name(), valueChild)
        );
    }

    /** A list's element, or {@code null} for another kind. */
    @Nullable
    public DatasetField element() {
        return kind == Kind.LIST ? children.get(ELEMENT_NAME) : null;
    }

    /** A map's key, or {@code null} for another kind. */
    @Nullable
    public DatasetField key() {
        return kind == Kind.MAP ? children.get(KEY_NAME) : null;
    }

    /** A map's value, or {@code null} for another kind. */
    @Nullable
    public DatasetField value() {
        return kind == Kind.MAP ? children.get(VALUE_NAME) : null;
    }

    /**
     * This field keeping only the children on the given paths. A path is child names joined by dots, counted from this
     * field: {@code _element.sku} for a child of a list's element, {@code _key} for a map's key. A child a path names is
     * kept with everything below it; a child on the way to one is kept with only what the paths name. A list keeps its
     * element even when no path reaches into it.
     *
     * @throws IllegalArgumentException when a path names nothing
     */
    public DatasetField prune(Collection<String> paths) {
        for (String path : paths) {
            if (has(path) == false) {
                throw new IllegalArgumentException("field [" + name + "] has nothing at [" + path + "]");
            }
        }
        Map<String, DatasetField> kept = new HashMap<>();
        for (DatasetField child : children.values()) {
            if (paths.contains(child.name())) {
                kept.put(child.name(), child);
                continue;
            }
            String prefix = child.name() + ".";
            List<String> below = paths.stream()
                .filter(path -> path.startsWith(prefix))
                .map(path -> path.substring(prefix.length()))
                .filter(child::has)
                .toList();
            if (below.isEmpty() == false || kind == Kind.LIST) {
                kept.put(child.name(), child.prune(below));
            }
        }
        return new DatasetField(name, kind, dataType, nullable, kept);
    }

    private boolean has(String path) {
        for (DatasetField child : children.values()) {
            if (path.equals(child.name()) || path.startsWith(child.name() + ".") && child.has(path.substring(child.name().length() + 1))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The values, lists and maps below this field, each under its path from this field, in path order. What is inside such a
     * list or map is not included.
     *
     * @throws IllegalArgumentException when two of them have the same path, as {@code a.b} and {@code b} inside {@code a} do
     */
    public SortedMap<String, DatasetField> leaves() {
        SortedMap<String, DatasetField> leaves = new TreeMap<>();
        collectLeaves("", leaves);
        return leaves;
    }

    private void collectLeaves(String prefix, SortedMap<String, DatasetField> leaves) {
        for (DatasetField child : children.values()) {
            String path = prefix + child.name();
            if (child.kind == Kind.STRUCT) {
                child.collectLeaves(path + ".", leaves);
            } else if (leaves.put(path, child) != null) {
                throw new IllegalArgumentException("more than one field has the path [" + path + "]");
            }
        }
    }

    /** This field under another name, with the same type, nullability and children. */
    public DatasetField withName(String newName) {
        return newName.equals(name) ? this : new DatasetField(newName, kind, dataType, nullable, children);
    }

    /** This field with the given nullability, and the same name, type and children. */
    public DatasetField withNullability(boolean newNullable) {
        return newNullable == nullable ? this : new DatasetField(name, kind, dataType, newNullable, children);
    }
}
