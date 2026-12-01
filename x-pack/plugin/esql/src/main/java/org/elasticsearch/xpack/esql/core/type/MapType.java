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
 * PROTOTYPE (map type, pragma {@code map_type}). The type of a column whose value is a list of structs: a {@code nested} field,
 * whose struct declares its fields, and a {@code flattened} field, whose struct is {@code <_key, _value>} with names that come from
 * the data. A struct's field may itself be a map ({@code items.parts}), so the type nests. Both operations on a map, expansion and
 * projection, ask it. The implementation is the same for every map; where one differs from another is its {@link Shape}, and
 * nothing else.
 * <p>
 * It is only the shape: two columns of the same shape have equal types. How a column is bound to its mapping (its path, how the
 * indices disagree under it, where a shard keeps the structs and their values) is the column's, {@link MapEsField}.
 */
public final class MapType {
    /** Every node reads a map type and a struct field of one on the wire. */
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_data_type");

    /**
     * Where one map differs from another. Everything else in this class is shared.
     *
     * @param fields     the struct's fields, the columns a struct becomes, in name order; a field may be a map
     * @param names      whether the struct's names are declared, or come from the data
     * @param holdsValue whether the column is a value as well as a map
     */
    public record Shape(List<Field> fields, Names names, boolean holdsValue) {
        public Shape {
            fields = List.copyOf(fields);
            Objects.requireNonNull(names);
        }
    }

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

    /** Whether the struct's field names are declared by the mapping, or come from the data. */
    public enum Names {
        CLOSED,
        OPEN
    }

    /**
     * What a name reads under a map, as the shape says. {@code through} is the path of the maps the name passes through to reach the
     * field, relative to this one and empty for one of its own fields ({@code parts} for {@code parts.n}); {@code field} is the
     * field's name in the map it is in; {@code underOpenName} is whether it is the value under a name of an open map rather than a
     * declared field. Where those values are is the column's to say ({@link MapEsField}), not the shape's.
     */
    public record Read(String through, String field, EsField leaf, boolean underOpenName) {
        /** The same read, reached from a map whose field {@code map} is the map this one is in. */
        private Read under(String map) {
            return new Read(through.isEmpty() ? map : map + "." + through, field, leaf, underOpenName);
        }
    }

    /** The name of the struct field of an open map that holds the name. */
    public static final String KEY = "_key";
    /** The name of the struct field of an open map that holds the value under the name. */
    public static final String VALUE = "_value";

    private final Shape shape;

    private MapType(Shape shape) {
        this.shape = Objects.requireNonNull(shape);
    }

    /** A map whose struct declares its fields, as a {@code nested} field does: closed names, no value of its own. */
    public static MapType ofDeclaredFields(List<Field> fields) {
        List<Field> sorted = new ArrayList<>(fields);
        sorted.sort(Comparator.comparing(Field::name));
        return new MapType(new Shape(sorted, Names.CLOSED, false));
    }

    /**
     * A map whose names come from the data, as a {@code flattened} field's do: the struct {@code <_key, _value>} of the given fields,
     * open names, and the column holds a value of its own.
     */
    public static MapType ofEntries(EsField key, EsField value) {
        return new MapType(new Shape(List.of(new Field(KEY, key), new Field(VALUE, value)), Names.OPEN, true));
    }

    public Shape shape() {
        return shape;
    }

    /** Operation 1, {@code NESTED_EXPAND}: the columns one struct becomes, in name order; a field that is a map is a map column. */
    public List<Field> recordColumns() {
        return shape.fields();
    }

    /**
     * Operation 2, {@code x.name}: what the name reads from the map. In order: a declared field of that name, unless it is a map that
     * holds no value; then a field under a declared map field ({@code parts.n}: all the {@code n} across all the {@code parts} of all
     * the structs); then, for a map with open names whose keys are strings, the value under the key {@code name}, typed as its
     * {@code _value}. {@code null} for a name the map does not have, and for any other name of a map whose keys are not strings,
     * which no name in a query can be.
     */
    @Nullable
    public Read project(String name) {
        Field declared = field(name);
        if (declared != null) {
            MapType inner = declared.mapType();
            return inner == null || inner.holdsValue() ? new Read("", name, declared.field(), false) : null;
        }
        for (int dot = name.lastIndexOf('.'); dot > 0; dot = name.lastIndexOf('.', dot - 1)) {
            Field map = field(name.substring(0, dot));
            if (map != null && map.mapType() != null) {
                Read read = map.mapType().project(name.substring(dot + 1));
                return read == null ? null : read.under(map.name());
            }
        }
        // a name in a query is a string: it can name a key only of a map whose keys are strings
        if (shape.names() == Names.OPEN && DataType.isString(field(KEY).type())) {
            return new Read("", name, field(VALUE).field(), true);
        }
        return null;
    }

    /** Whether the column is a value as well as a map. */
    public boolean holdsValue() {
        return shape.holdsValue();
    }

    @Nullable
    private Field field(String name) {
        for (Field field : shape.fields()) {
            if (field.name().equals(name)) {
                return field;
            }
        }
        return null;
    }

    public void writeTo(StreamOutput out) throws IOException {
        out.writeEnum(shape.names());
        out.writeBoolean(shape.holdsValue());
        out.writeCollection(shape.fields(), (o, f) -> f.writeTo(o));
    }

    public static MapType readFrom(StreamInput in) throws IOException {
        Names names = in.readEnum(Names.class);
        boolean holdsValue = in.readBoolean();
        return new MapType(new Shape(in.readCollectionAsList(Field::readFrom), names, holdsValue));
    }

    /**
     * The shape: the struct's fields with their types, a field that is a map with its own shape, then in parentheses each fact that
     * holds: {@code open} for names that come from the data, {@code holds a value} for a column that is a value too. A map with
     * neither, closed and with no value, prints no parentheses. A {@code nested} {@code items} prints
     * {@code map<parts: map<n: long>, sku: keyword>}; a {@code flattened} {@code attrs} prints
     * {@code map<_key: keyword, _value: keyword> (open, holds a value)}.
     */
    @Override
    public String toString() {
        return toString(name -> name);
    }

    /** As {@link #toString()}, with each field's name emitted through {@code column}. */
    public String toString(UnaryOperator<String> column) {
        StringBuilder sb = new StringBuilder("map<");
        for (int i = 0; i < shape.fields().size(); i++) {
            Field field = shape.fields().get(i);
            sb.append(i == 0 ? "" : ", ").append(column.apply(field.name())).append(": ");
            sb.append(field.mapType() == null ? field.type().typeName() : field.mapType().toString(column));
        }
        sb.append('>');
        List<String> facts = new ArrayList<>(2);
        if (shape.names() == Names.OPEN) {
            facts.add("open");
        }
        if (shape.holdsValue()) {
            facts.add("holds a value");
        }
        if (facts.isEmpty() == false) {
            sb.append(" (").append(String.join(", ", facts)).append(')');
        }
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof MapType other && shape.equals(other.shape);
    }

    @Override
    public int hashCode() {
        return shape.hashCode();
    }
}
