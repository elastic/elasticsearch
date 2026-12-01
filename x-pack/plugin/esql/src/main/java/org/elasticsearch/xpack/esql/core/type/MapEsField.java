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
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * PROTOTYPE (map type). The field of a column that is a map: the column's own field, its {@link MapType} (the shape), and how the
 * column is bound to its mapping, which the shape does not say:
 * <ul>
 *   <li>{@link #path}: the mapped field whose structs the map is, which a struct field read through it names;</li>
 *   <li>{@link #keyedNames}: whether the value under an open name is a field of the row's document at that name, as a
 *       {@code flattened} field's keyed values are, rather than read from the structs;</li>
 *   <li>{@link #conflicts}: the names under the map whose nested path the indices disagree on, which no read of the map takes.</li>
 * </ul>
 * A plan goes to the data nodes as the coordinator made it, map type included, where every node reads it ({@link MapType#VERSION}),
 * so the plan a data node reads equals the one the coordinator made. Where one does not, it goes as the plain {@link EsField} it
 * wraps, which is what such a node reads today; no data-node code asks a column's map type.
 */
public final class MapEsField extends EsField {
    /** A name under the map, relative to it, and how the indices disagree on its nested path. */
    public record Conflict(String name, String conflict) {}

    private final MapType mapType;
    private final String path;
    private final boolean keyedNames;
    private final List<Conflict> conflicts;

    public MapEsField(EsField column, MapType mapType, String path, boolean keyedNames, List<Conflict> conflicts) {
        super(
            column.getName(),
            column.getDataType(),
            column.getProperties(),
            column.isAggregatable(),
            column.isAlias(),
            column.getTimeSeriesFieldType(),
            column.isPassthrough(),
            column.isStaticallySingleValued()
        );
        this.mapType = Objects.requireNonNull(mapType);
        this.path = Objects.requireNonNull(path);
        this.keyedNames = keyedNames;
        this.conflicts = conflicts.stream().sorted(Comparator.comparing(Conflict::name)).toList();
    }

    public MapEsField(StreamInput in) throws IOException {
        this(new EsField(in), in);
    }

    private MapEsField(EsField column, StreamInput in) throws IOException {
        this(column, MapType.readFrom(in), in.readString(), in.readBoolean(), in.readCollectionAsList(MapEsField::readConflict));
    }

    @Override
    public void writeContent(StreamOutput out) throws IOException {
        super.writeContent(out);
        if (out.getTransportVersion().supports(MapType.VERSION)) {
            writeBinding(out);
        }
    }

    /** The map type and the binding, without the column's own field: what a field of a struct that is a map sends. */
    void writeBinding(StreamOutput out) throws IOException {
        mapType.writeTo(out);
        out.writeString(path);
        out.writeBoolean(keyedNames);
        out.writeCollection(conflicts, (o, c) -> {
            o.writeString(c.name());
            o.writeString(c.conflict());
        });
    }

    static MapEsField readBinding(EsField column, StreamInput in) throws IOException {
        return new MapEsField(column, in);
    }

    private static Conflict readConflict(StreamInput in) throws IOException {
        return new Conflict(in.readString(), in.readString());
    }

    @Override
    public String getWriteableName(TransportVersion transportVersion) {
        return transportVersion.supports(MapType.VERSION) ? "MapEsField" : super.getWriteableName(transportVersion);
    }

    @Override
    public MapEsField map() {
        return this;
    }

    public MapType type() {
        return mapType;
    }

    /** The mapped field whose structs the map is. */
    public String path() {
        return path;
    }

    /** Whether the value under an open name is a field of the row's document at that name, as {@code flattened}'s keyed values are. */
    public boolean keyedNames() {
        return keyedNames;
    }

    public List<Conflict> conflicts() {
        return conflicts;
    }

    /** The first name under the map, by name, the indices disagree on the nested path of, or {@code null}. */
    @Nullable
    public Conflict firstConflict() {
        return conflicts.isEmpty() ? null : conflicts.getFirst();
    }

    /** Whether the indices disagree on the nested path of the struct field {@code field} of this map. */
    public boolean conflicted(String field) {
        return conflicts.stream().anyMatch(c -> c.name().equals(field));
    }

    /**
     * The struct field a {@link MapType.Read} of this map is, under the name {@code name}: its values across the structs of the map
     * it is in, or, for the value under an open name of a map whose names are keyed fields, the field of the row's document at that
     * name. {@code null} for a read the column's binding cannot give: one under a conflicted name, or the value under an open name of
     * a map whose names are not fields.
     */
    @Nullable
    public StructFieldEsField structField(MapType.Read read) {
        String first = read.through().isEmpty() ? read.field() : read.through().split("\\.")[0];
        if (conflicted(first) || conflicted(read.through().isEmpty() ? read.field() : read.through() + "." + read.field())) {
            return null;
        }
        if (read.underOpenName() && keyedNames == false) {
            return null;
        }
        String in = read.through().isEmpty() ? path : path + "." + read.through();
        return new StructFieldEsField(
            read.field(),
            read.leaf().getDataType(),
            new EsField.InStructs(in, read.field(), read.underOpenName())
        );
    }

    /** The shape, beside the column in a plan's text: {@code items{f(map<qty: long, sku: keyword>)}#3}. */
    @Override
    public String getNodeStringName() {
        return mapType.toString();
    }

    /** As {@link #getNodeStringName()}, with the struct's field names emitted through {@code mapper}. */
    @Override
    public String getNodeStringName(NodeStringMapper mapper) {
        return mapType.toString(mapper::column);
    }

    @Override
    public EsField withDataType(DataType esDataType) {
        return esDataType == getDataType() ? this : new MapEsField(super.withDataType(esDataType), mapType, path, keyedNames, conflicts);
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        return new MapEsField(super.withProperties(newProperties), mapType, path, keyedNames, conflicts);
    }

    @Override
    public String toString() {
        return super.toString() + " " + mapType;
    }

    @Override
    public boolean equals(Object o) {
        if (super.equals(o) == false) {
            return false;
        }
        MapEsField other = (MapEsField) o;
        return mapType.equals(other.mapType)
            && path.equals(other.path)
            && keyedNames == other.keyedNames
            && conflicts.equals(other.conflicts);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), mapType, path, keyedNames, conflicts);
    }
}
