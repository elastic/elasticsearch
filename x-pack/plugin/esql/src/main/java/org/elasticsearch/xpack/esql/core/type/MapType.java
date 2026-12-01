/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * PROTOTYPE (map type, pragma {@code map_type}). The type of a column whose value is a list of structs. It only describes: the
 * struct's fields, optionally which of them is the struct's key (the field that identifies one struct in the row's list), and
 * whether the column holds a value of its own. A {@code nested} field is a map with fields and no key; a {@code flattened} field is
 * one whose struct is a key and one other field. A field may itself be a map ({@code items.parts}), so the type nests. What a name or a command reads from a map is
 * the operations' to decide (expansion, {@code MapProjection}); how a column is bound to its mapping is the column's
 * ({@link MapEsField}).
 * <p>
 * Two columns of the same shape have equal types.
 */
public final class MapType {
    /** Every node reads a map type and a struct field of one on the wire. */
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_data_type");

    /**
     * One field of the struct: its name relative to the map (it may be dotted) and its field, which is a map when
     * {@link EsField#mapType()} says so.
     * <p>
     * Two fields are the same field of the shape when their names, types and map types are: the shape is what the type is. The rest
     * of {@code field} is what resolution made of the field's mappings (a text field's exact subfield, the indices of a type
     * conflict), which a column of the struct takes over on the coordinator; it is not part of the shape and does not go on the
     * wire, so a node that reads a map type gets a plain field of each type.
     */
    public record Field(String name, EsField field) {
        public Field {
            Objects.requireNonNull(name);
            Objects.requireNonNull(field);
        }

        public DataType type() {
            return field.getDataType();
        }

        /** The field's own map type, when it is a map, or {@code null}. */
        @Nullable
        public MapType mapType() {
            return field.mapType();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Field other
                && name.equals(other.name)
                && type() == other.type()
                && Objects.equals(mapType(), other.mapType());
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, type(), mapType());
        }

        private void writeTo(StreamOutput out) throws IOException {
            out.writeString(name);
            type().writeTo(out);
            MapEsField map = field.map();
            out.writeBoolean(map != null);
            if (map != null) {
                map.writeBinding(out);
            }
        }

        private static Field readFrom(StreamInput in) throws IOException {
            String name = in.readString();
            DataType type = DataType.readFrom(in);
            EsField field = new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
            return new Field(name, in.readBoolean() ? MapEsField.readBinding(field, in) : field);
        }
    }

    private final List<Field> fields;
    @Nullable
    private final String key;
    private final boolean holdsValue;

    /**
     * @param fields     the struct's fields; kept in name order
     * @param key        the field of {@code fields} that identifies one struct in the row's list, or {@code null} for a struct
     *                   without a key. A struct with a key has exactly one other field.
     * @param holdsValue whether the column is a value as well as a map
     */
    public MapType(List<Field> fields, @Nullable String key, boolean holdsValue) {
        List<Field> sorted = new ArrayList<>(fields);
        sorted.sort(Comparator.comparing(Field::name));
        this.fields = List.copyOf(sorted);
        this.key = key;
        this.holdsValue = holdsValue;
        if (key != null && (field(key) == null || this.fields.size() != 2)) {
            throw new IllegalArgumentException("a struct with the key [" + key + "] has that field and one other, not " + this.fields);
        }
    }

    /** The struct's fields in name order: the columns a struct becomes. A field that is a map is a map column. */
    public List<Field> fields() {
        return fields;
    }

    /** The struct's field called {@code name}, or {@code null}. */
    @Nullable
    public Field field(String name) {
        for (Field field : fields) {
            if (field.name().equals(name)) {
                return field;
            }
        }
        return null;
    }

    /** The name of the field that identifies one struct in the row's list, or {@code null} for a struct without a key. */
    @Nullable
    public String key() {
        return key;
    }

    /** Whether the column is a value as well as a map. */
    public boolean holdsValue() {
        return holdsValue;
    }

    public void writeTo(StreamOutput out) throws IOException {
        out.writeCollection(fields, (o, f) -> f.writeTo(o));
        out.writeOptionalString(key);
        out.writeBoolean(holdsValue);
    }

    public static MapType readFrom(StreamInput in) throws IOException {
        List<Field> fields = in.readCollectionAsList(Field::readFrom);
        String key = in.readOptionalString();
        return new MapType(fields, key, in.readBoolean());
    }

    /**
     * The shape: the struct's fields with their types, a field that is a map with its own shape, then in parentheses each fact that
     * holds: {@code key <field>} for a struct with a key, {@code holds a value} for a column that is a value too. A map with
     * neither prints no parentheses. A {@code nested} {@code items} prints {@code map<parts: map<n: long>, sku: keyword>}; a
     * {@code flattened} {@code attrs} prints {@code map<_key: keyword, _value: keyword> (key _key, holds a value)}.
     */
    @Override
    public String toString() {
        return toString(name -> name);
    }

    /** As {@link #toString()}, with each field's name emitted through {@code column}. */
    public String toString(UnaryOperator<String> column) {
        StringBuilder sb = new StringBuilder("map<");
        for (int i = 0; i < fields.size(); i++) {
            Field field = fields.get(i);
            sb.append(i == 0 ? "" : ", ").append(column.apply(field.name())).append(": ");
            sb.append(field.mapType() == null ? field.type().typeName() : field.mapType().toString(column));
        }
        sb.append('>');
        List<String> facts = new ArrayList<>(2);
        if (key != null) {
            facts.add("key " + column.apply(key));
        }
        if (holdsValue) {
            facts.add("holds a value");
        }
        if (facts.isEmpty() == false) {
            sb.append(" (").append(String.join(", ", facts)).append(')');
        }
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof MapType other
            && fields.equals(other.fields)
            && Objects.equals(key, other.key)
            && holdsValue == other.holdsValue;
    }

    @Override
    public int hashCode() {
        return Objects.hash(fields, key, holdsValue);
    }
}
