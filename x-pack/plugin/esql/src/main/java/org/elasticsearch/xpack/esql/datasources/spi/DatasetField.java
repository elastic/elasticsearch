/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaField;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * One field of a dataset's schema: its name, its kind, the Elasticsearch type it has, whether it can be missing, and the
 * fields below it.
 * <ul>
 * <li>A {@link Kind#VALUE} has no children.</li>
 * <li>A {@link Kind#STRUCT} is {@link DataType#OBJECT}; its children are its fields. It is never a column: a source gives
 *     a top-level struct's fields as columns under dotted names.</li>
 * <li>A {@link Kind#LIST} has one child, its {@link #element()}.</li>
 * <li>A {@link Kind#MAP} has two, its {@link #key()} and its {@link #value()}.</li>
 * </ul>
 * Elasticsearch has no type for a list or a map, so both are {@link DataType#UNSUPPORTED}.
 */
public record DatasetField(String name, Kind kind, DataType dataType, boolean nullable, Map<String, DatasetField> children)
    implements
        SchemaField<DatasetField>,
        ChildTypes {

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
     * Returns this list of structs with only the child fields that {@code keep} accepts, and any other field unchanged.
     * {@code keep} sees each child's path as {@link #childFields()} gives it, such as {@code meta.code}. A struct below
     * the element stays only when a child below it stays; its own path is never tested. A list or a map below the element
     * is one child, kept whole or dropped. The element always stays, even with no child left.
     */
    public DatasetField withChildFields(Predicate<String> keep) {
        if (isListOfStructs() == false) {
            return this;
        }
        DatasetField element = element();
        return new DatasetField(name, kind, dataType, nullable, Map.of(element.name(), element.keepBelow("", keep)));
    }

    private DatasetField keepBelow(String prefix, Predicate<String> keep) {
        Map<String, DatasetField> kept = new HashMap<>();
        for (DatasetField child : children.values()) {
            String path = prefix + child.name();
            if (child.kind == Kind.STRUCT) {
                DatasetField narrowed = child.keepBelow(path + ".", keep);
                if (narrowed.children.isEmpty() == false) {
                    kept.put(child.name(), narrowed);
                }
            } else if (keep.test(path)) {
                kept.put(child.name(), child);
            }
        }
        return new DatasetField(name, kind, dataType, nullable, kept);
    }

    /** Whether this is a list whose element is a struct, which is the list a query can expand. */
    public boolean isListOfStructs() {
        DatasetField element = element();
        return element != null && element.kind == Kind.STRUCT;
    }

    /**
     * The fields below one element of a list of structs, and none for any other field: the values, lists and maps by their
     * dotted path below the element, going through structs only, as {@code price.amount} for a value inside the struct
     * {@code price}. A path has more than one field when a field has a dot in its name, as {@code a.b} next to {@code b}
     * inside {@code a}.
     */
    public SortedMap<String, List<DatasetField>> childFields() {
        if (isListOfStructs() == false) {
            return Collections.emptySortedMap();
        }
        SortedMap<String, List<DatasetField>> childFields = new TreeMap<>();
        element().collectChildFields("", childFields);
        return childFields;
    }

    private void collectChildFields(String prefix, SortedMap<String, List<DatasetField>> childFields) {
        for (DatasetField child : children.values()) {
            String path = prefix + child.name();
            if (child.kind == Kind.STRUCT) {
                child.collectChildFields(path + ".", childFields);
            } else {
                childFields.computeIfAbsent(path, p -> new ArrayList<>()).add(child);
            }
        }
    }

    /**
     * This list of structs with only the fields of {@link #childFields} that {@code childPaths} names, and the structs on the
     * way down to them. Everything kept is the field the dataset describes, with its own name, kind, type and nullability; a
     * path the element does not have keeps nothing. A path that more than one field has keeps all of them, as reading it is
     * refused where it is read rather than here.
     */
    public DatasetField prunedToChildPaths(Collection<String> childPaths) {
        if (isListOfStructs() == false) {
            throw new IllegalArgumentException("field [" + name + "] is not a list of structs");
        }
        return list(name, nullable, prunedStruct(element(), "", Set.copyOf(childPaths)));
    }

    private static DatasetField prunedStruct(DatasetField struct, String prefix, Set<String> childPaths) {
        Map<String, DatasetField> kept = new HashMap<>();
        for (DatasetField child : struct.children.values()) {
            String path = prefix + child.name();
            if (child.kind == Kind.STRUCT) {
                DatasetField pruned = prunedStruct(child, path + ".", childPaths);
                if (pruned.children.isEmpty() == false) {
                    kept.put(pruned.name(), pruned);
                }
            } else if (childPaths.contains(path)) {
                kept.put(child.name(), child);
            }
        }
        return struct(struct.name, struct.nullable, kept);
    }

    /**
     * The type of the child at {@code path} below one element of a list of structs. A path that more than one field has is a
     * child whose type cannot be told, which is {@link DataType#UNSUPPORTED}, as a list or a map below the element is.
     */
    @Override
    @Nullable
    public DataType childType(String path) {
        return childType(childFields(), path);
    }

    /** {@link #childType(String)} from child fields that were already collected, see {@link #childFields}. */
    @Nullable
    public static DataType childType(SortedMap<String, List<DatasetField>> childFields, String path) {
        List<DatasetField> fields = childFields.get(path);
        if (fields == null) {
            return null;
        }
        return fields.size() == 1 ? fields.getFirst().dataType() : DataType.UNSUPPORTED;
    }

    /** A value's type, or the kind of a struct, list or map: what it holds is not printed. */
    public String typeName() {
        return kind == Kind.VALUE ? dataType.typeName() : kind.name().toLowerCase(Locale.ROOT);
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
