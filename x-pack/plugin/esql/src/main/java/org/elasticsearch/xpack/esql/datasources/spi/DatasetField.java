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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * One field of a dataset's schema: its name, the Elasticsearch type it has, whether it can be missing, and the fields
 * below it. What kind of field it is, is its class, so a field holds only what its kind has:
 * <ul>
 * <li>A {@link ValueField} has no children.</li>
 * <li>A {@link StructField} is {@link DataType#OBJECT}; its children are its fields. It is never a column: a source gives
 *     a top-level struct's fields as columns under dotted names.</li>
 * <li>A {@link ListField} has one child, its {@link ListField#element()}.</li>
 * <li>A {@link MapField} has two, its {@link MapField#key()} and its {@link MapField#value()}.</li>
 * </ul>
 * Elasticsearch has no type for a list or a map, so both are {@link DataType#UNSUPPORTED}.
 * <p>
 * {@link #kind()} names the class, for code that treats two kinds alike or only compares them. Code that reads what one
 * kind holds matches on the class instead.
 */
public sealed interface DatasetField extends SchemaField<DatasetField>, ChildTypes permits DatasetField.ValueField,
    DatasetField.StructField, DatasetField.ListField, DatasetField.MapField {

    enum Kind {
        VALUE,
        STRUCT,
        LIST,
        MAP
    }

    /** How deep a source's schema is described, counted from its top-level fields. One level further is unsupported. */
    int MAX_DEPTH = 64;

    /** The names of a list's one child, and of a map's two. */
    String ELEMENT_NAME = "_element";
    String KEY_NAME = "_key";
    String VALUE_NAME = "_value";

    /** Which of the four classes this field is. */
    Kind kind();

    /** A field with no children. */
    static DatasetField value(String name, DataType dataType, boolean nullable) {
        return new ValueField(name, dataType, nullable);
    }

    /** A struct with the given fields. */
    static DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
        return new StructField(name, nullable, fields);
    }

    /** A list of {@code element}. */
    static DatasetField list(String name, boolean nullable, DatasetField element) {
        return new ListField(name, nullable, element);
    }

    /** A map from {@code key} to {@code value}. */
    static DatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
        return new MapField(name, nullable, key, value);
    }

    /** Whether this is a list whose element is a struct, which is the list a query can expand. */
    default boolean isListOfStructs() {
        return false;
    }

    /**
     * The fields below one element of a list of structs, and none for any other field: the values, lists and maps by their
     * dotted path below the element, going through structs only, as {@code price.amount} for a value inside the struct
     * {@code price}. A path has more than one field when a field has a dot in its name, as {@code a.b} next to {@code b}
     * inside {@code a}.
     */
    default SortedMap<String, List<DatasetField>> childFields() {
        return Collections.emptySortedMap();
    }

    private static void collectChildFields(StructField struct, String prefix, SortedMap<String, List<DatasetField>> childFields) {
        for (DatasetField child : struct.fields().values()) {
            String path = prefix + child.name();
            if (child instanceof StructField inner) {
                collectChildFields(inner, path + ".", childFields);
            } else {
                childFields.computeIfAbsent(path, p -> new ArrayList<>()).add(child);
            }
        }
    }

    /**
     * The type of the child at {@code path} below one element of a list of structs. A path that more than one field has is a
     * child whose type cannot be told, which is {@link DataType#UNSUPPORTED}, as a list or a map below the element is.
     */
    @Override
    @Nullable
    default DataType childType(String path) {
        return childType(childFields(), path);
    }

    /** {@link #childType(String)} from child fields that were already collected, see {@link #childFields}. */
    @Nullable
    static DataType childType(SortedMap<String, List<DatasetField>> childFields, String path) {
        List<DatasetField> fields = childFields.get(path);
        if (fields == null) {
            return null;
        }
        return fields.size() == 1 ? fields.getFirst().dataType() : DataType.UNSUPPORTED;
    }

    /** A value's type, or the kind of a struct, list or map: what it holds is not printed. */
    default String typeName() {
        return kind().name().toLowerCase(Locale.ROOT);
    }

    /** This field under another name, with the same type, nullability and children. */
    DatasetField withName(String newName);

    /** This field with the given nullability, and the same name, type and children. */
    DatasetField withNullability(boolean newNullable);

    /** A field with no children, which is most fields: it holds no map of them. */
    record ValueField(String name, DataType dataType, boolean nullable) implements DatasetField {

        @Override
        public String typeName() {
            return dataType.typeName();
        }

        @Override
        public Kind kind() {
            return Kind.VALUE;
        }

        @Override
        public Map<String, DatasetField> children() {
            return Map.of();
        }

        @Override
        public ValueField withName(String newName) {
            return newName.equals(name) ? this : new ValueField(newName, dataType, nullable);
        }

        @Override
        public ValueField withNullability(boolean newNullable) {
            return newNullable == nullable ? this : new ValueField(name, dataType, newNullable);
        }
    }

    /** A struct: its children are its {@code fields}, any number of them, under their own names. */
    record StructField(String name, boolean nullable, Map<String, DatasetField> fields) implements DatasetField {

        /**
         * Each field must be keyed by its name. The stored map is keyed by each field's own {@code name()} instance, so a
         * key that is an equal but separate {@code String} is not kept alongside the name.
         */
        public StructField {
            boolean keyedByOwnName = true;
            for (Map.Entry<String, DatasetField> field : fields.entrySet()) {
                String fieldName = field.getValue().name();
                if (fieldName.equals(field.getKey()) == false) {
                    throw new IllegalArgumentException(
                        "field [" + name + "] has child [" + fieldName + "] keyed as [" + field.getKey() + "]"
                    );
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
        public Kind kind() {
            return Kind.STRUCT;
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
        public StructField withName(String newName) {
            return newName.equals(name) ? this : new StructField(newName, nullable, fields);
        }

        @Override
        public StructField withNullability(boolean newNullable) {
            return newNullable == nullable ? this : new StructField(name, newNullable, fields);
        }
    }

    /**
     * A list: its one child is its {@code element}, which is held under the name {@link #ELEMENT_NAME} whatever it was given
     * as.
     */
    record ListField(String name, boolean nullable, DatasetField element) implements DatasetField {

        public ListField {
            element = element.withName(ELEMENT_NAME);
        }

        @Override
        public boolean isListOfStructs() {
            return element instanceof StructField;
        }

        @Override
        public SortedMap<String, List<DatasetField>> childFields() {
            if (element instanceof StructField struct) {
                SortedMap<String, List<DatasetField>> childFields = new TreeMap<>();
                collectChildFields(struct, "", childFields);
                return childFields;
            }
            return Collections.emptySortedMap();
        }

        @Override
        public Kind kind() {
            return Kind.LIST;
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
        public ListField withName(String newName) {
            return newName.equals(name) ? this : new ListField(newName, nullable, element);
        }

        @Override
        public ListField withNullability(boolean newNullable) {
            return newNullable == nullable ? this : new ListField(name, newNullable, element);
        }
    }

    /**
     * A map: its two children are its {@code key} and its {@code value}, which are held under the names {@link #KEY_NAME} and
     * {@link #VALUE_NAME} whatever they were given as.
     */
    record MapField(String name, boolean nullable, DatasetField key, DatasetField value) implements DatasetField {

        public MapField {
            key = key.withName(KEY_NAME);
            value = value.withName(VALUE_NAME);
        }

        @Override
        public Kind kind() {
            return Kind.MAP;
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
        public MapField withName(String newName) {
            return newName.equals(name) ? this : new MapField(newName, nullable, key, value);
        }

        @Override
        public MapField withNullability(boolean newNullable) {
            return newNullable == nullable ? this : new MapField(name, newNullable, key, value);
        }
    }
}
