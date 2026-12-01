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
import java.util.stream.Stream;

/**
 * PROTOTYPE (map type, pragma {@code map_type}). The type of a column whose value is a list of structs: a {@code nested} field,
 * whose struct declares its fields, and a {@code flattened} field, whose struct is {@code <_key, _value>} with names that come from
 * the data. Both operations on a map, expansion and projection, ask it, and nothing else. Whether a column is a map is decided
 * where the column is resolved (IndexResolver, under the pragma), and {@code NESTED_ANY} still reads the private nested schema
 * instead. The implementation is the same for every map; where one differs from another is its {@link Shape}.
 * <p>
 * The column carries it ({@link EsField#mapType()}). Where a shard keeps the structs (child documents, entries) is not part of it:
 * each shard decides that from its own mapping.
 */
public final class MapType {
    /**
     * Every node reads a map type and a struct field of one on the wire. PROTOTYPE: the version of the {@code nested} data type
     * ({@link DataType#NESTED}), which this branch adds and which is not on {@code main} yet; the generation task makes one new
     * version per branch, so a version of the map type's own is generated once that one is merged.
     */
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_data_type");

    /**
     * Where one map differs from another. Everything else in this class is shared.
     *
     * @param fields     the struct's fields, the columns a struct becomes, in name order
     * @param names      whether the struct's names are declared, or come from the data
     * @param holdsValue whether the column is a value as well as a map
     * @param enclosing  the path of the map this one is a field of, or {@code null}
     * @param conflicts  the other names under the map the indices disagree on: no column of a struct, but a map that has one cannot
     *                   be read as the same map in every index
     */
    public record Shape(List<Field> fields, Names names, boolean holdsValue, @Nullable String enclosing, List<Field> conflicts) {
        public Shape {
            fields = List.copyOf(fields);
            conflicts = List.copyOf(conflicts);
            Objects.requireNonNull(names);
        }
    }

    /**
     * One field of the struct: its name relative to the map (it may be dotted), its field, and how the indices disagree on it, or
     * {@code null} when they agree.
     * <p>
     * Two fields are the same field of the shape when their names, types and conflicts are: the shape is what the type is. The
     * {@code field} is what resolution made of the field's mappings, which a column of the struct takes over on the coordinator
     * (a text field's exact subfield, the indices of a type conflict). That detail is not part of the shape and does not go on the
     * wire, so a node that reads a map type gets a plain field of each type.
     */
    public record Field(String name, EsField field, @Nullable String conflict) {
        public Field {
            Objects.requireNonNull(name);
            Objects.requireNonNull(field);
        }

        public DataType type() {
            return field.getDataType();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Field other
                && name.equals(other.name)
                && type() == other.type()
                && Objects.equals(conflict, other.conflict);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, type(), conflict);
        }

        private void writeTo(StreamOutput out) throws IOException {
            out.writeString(name);
            type().writeTo(out);
            out.writeOptionalString(conflict);
        }

        private static Field readFrom(StreamInput in) throws IOException {
            String name = in.readString();
            DataType type = DataType.readFrom(in);
            return new Field(name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE), in.readOptionalString());
        }
    }

    /** Whether the struct's field names are declared by the mapping, or come from the data. */
    public enum Names {
        CLOSED,
        OPEN
    }

    /** The name of the struct field of an open map that holds the name. */
    public static final String KEY = "_key";
    /** The name of the struct field of an open map that holds the value under the name. */
    public static final String VALUE = "_value";

    private final String path;
    private final Shape shape;

    private MapType(String path, Shape shape) {
        this.path = Objects.requireNonNull(path);
        this.shape = shape;
    }

    /** A map whose struct declares its fields, as a {@code nested} field does: closed names, no value of its own. */
    public static MapType ofDeclaredFields(String path, List<Field> fields) {
        return ofDeclaredFields(path, null, fields, List.of());
    }

    /**
     * As {@link #ofDeclaredFields(String, List)}, for a map that is a field of the map at {@code enclosing}, with the {@code conflicts}
     * under it that are no field of its struct.
     */
    public static MapType ofDeclaredFields(String path, @Nullable String enclosing, List<Field> fields, List<Field> conflicts) {
        return new MapType(path, new Shape(byName(fields), Names.CLOSED, false, enclosing, byName(conflicts)));
    }

    /**
     * A map whose names come from the data, as a {@code flattened} field's do: the struct {@code <_key, _value>} of the given fields,
     * open names, and the column holds a value of its own.
     */
    public static MapType ofEntries(String path, EsField key, EsField value) {
        List<Field> fields = List.of(new Field(KEY, key, null), new Field(VALUE, value, null));
        return new MapType(path, new Shape(fields, Names.OPEN, true, null, List.of()));
    }

    private static List<Field> byName(List<Field> fields) {
        List<Field> sorted = new ArrayList<>(fields);
        sorted.sort(Comparator.comparing(Field::name));
        return sorted;
    }

    /** The path of the mapped field whose structs this map is. */
    public String path() {
        return path;
    }

    public Shape shape() {
        return shape;
    }

    /** Operation 1, {@code NESTED_EXPAND}: the columns one struct becomes, in name order. */
    public List<Field> recordColumns() {
        return shape.fields();
    }

    /**
     * Operation 2, {@code x.name}: the field the name reads from the map. A declared field the indices agree on the nested path of
     * is that struct field across the row's structs, whatever its type: one the indices map with different types is a column of
     * the type the expansion gives it. Otherwise a map with open names whose keys are strings reads the value under
     * the key {@code name}, typed as its {@code _value}. {@code null} for a name the map does not have, and for any other name of a
     * map whose keys are not strings, which no name in a query can be.
     */
    @Nullable
    public StructFieldEsField project(String name) {
        Field declared = field(name);
        if (declared != null && declared.conflict() == null) {
            return new StructFieldEsField(name, declared.type(), new EsField.InStructs(path, name, false));
        }
        // a name in a query is a string: it can name a key only of a map whose keys are strings
        if (shape.names() == Names.OPEN && DataType.isString(field(KEY).type())) {
            return new StructFieldEsField(name, field(VALUE).type(), new EsField.InStructs(path, name, true));
        }
        return null;
    }

    /** Whether the column is a value as well as a map. */
    public boolean holdsValue() {
        return shape.holdsValue();
    }

    /** The path of the map this one is a field of, or {@code null} when the map is a field of the row. */
    @Nullable
    public String enclosing() {
        return shape.enclosing();
    }

    /** The first name under the map, by name, the indices disagree on, a field of the struct or not; {@code null} if none. */
    @Nullable
    public Field firstConflict() {
        return Stream.concat(shape.fields().stream(), shape.conflicts().stream())
            .filter(f -> f.conflict() != null)
            .min(Comparator.comparing(Field::name))
            .orElse(null);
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
        out.writeString(path);
        out.writeEnum(shape.names());
        out.writeBoolean(shape.holdsValue());
        out.writeOptionalString(shape.enclosing());
        out.writeCollection(shape.fields(), (o, f) -> f.writeTo(o));
        out.writeCollection(shape.conflicts(), (o, f) -> f.writeTo(o));
    }

    public static MapType readFrom(StreamInput in) throws IOException {
        String path = in.readString();
        Names names = in.readEnum(Names.class);
        boolean holdsValue = in.readBoolean();
        String enclosing = in.readOptionalString();
        List<Field> fields = in.readCollectionAsList(Field::readFrom);
        List<Field> conflicts = in.readCollectionAsList(Field::readFrom);
        return new MapType(path, new Shape(fields, names, holdsValue, enclosing, conflicts));
    }

    /**
     * The shape: the struct's fields with their types, then in parentheses each fact that holds: {@code open} for names that come
     * from the data, {@code holds a value} for a column that is a value too, {@code in <path>} for a map under another map. A map
     * with none of these, closed, with no value, a field of the row, prints no parentheses. A {@code nested} {@code items} prints
     * {@code map<qty: long, sku: keyword>}; a {@code flattened} {@code attrs} prints
     * {@code map<_key: keyword, _value: keyword> (open, holds a value)}.
     */
    @Override
    public String toString() {
        return toString(name -> name);
    }

    /** As {@link #toString()}, with each identifier, a field's name and the enclosing map's path, emitted through {@code column}. */
    public String toString(UnaryOperator<String> column) {
        StringBuilder sb = new StringBuilder("map<");
        for (int i = 0; i < shape.fields().size(); i++) {
            Field field = shape.fields().get(i);
            sb.append(i == 0 ? "" : ", ").append(column.apply(field.name())).append(": ").append(field.type().typeName());
        }
        sb.append('>');
        List<String> facts = new ArrayList<>(3);
        if (shape.names() == Names.OPEN) {
            facts.add("open");
        }
        if (shape.holdsValue()) {
            facts.add("holds a value");
        }
        if (shape.enclosing() != null) {
            facts.add("in " + column.apply(shape.enclosing()));
        }
        if (facts.isEmpty() == false) {
            sb.append(" (").append(String.join(", ", facts)).append(')');
        }
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof MapType other && path.equals(other.path) && shape.equals(other.shape);
    }

    @Override
    public int hashCode() {
        return Objects.hash(path, shape);
    }
}
