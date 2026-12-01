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
 *   <li>{@link #rendersAsValue}: whether the column is also a value of the rows;</li>
 *   <li>{@link #readableBy}: whether every node can read the map's structs where the column's storage keeps them;</li>
 *   <li>{@link #conflicts}: the names under the map whose nested path the indices disagree on, which no read of the map takes.</li>
 * </ul>
 * A plan goes to the data nodes as the coordinator made it, map type included, where every node reads it ({@link MapType#VERSION}),
 * so the plan a data node reads equals the one the coordinator made. Where one does not, it goes as the plain {@link EsField} it
 * wraps, which is what such a node reads today; no data-node code asks a column's map type.
 */
public final class MapEsField extends EsField {
    /** A name under the map, relative to it, and how the indices disagree on its nested path. */
    public record Conflict(String name, String conflict) {}

    /**
     * The map type of a {@code flattened} field: entries of a {@code _key} and a {@code _value}, keyed by {@code _key}. Those are
     * only flattened's names, kept so that queries read {@code attrs._key} as they do
     * today; the data node's entries reader takes the key from this type ({@link MapType#key()}) and reads the other field as the
     * value, as it has no column's map type to ask.
     */
    public static final MapType FLATTENED = new MapType(
        List.of(
            new MapType.Field("_key", new EsField("_key", DataType.KEYWORD, Map.of(), true, TimeSeriesFieldType.NONE)),
            new MapType.Field("_value", new EsField("_value", DataType.KEYWORD, Map.of(), true, TimeSeriesFieldType.NONE))
        ),
        "_key"
    );

    /** The field of a keyed struct of {@code type} that is not its key: what a struct's key identifies. */
    public static MapType.Field valueOf(MapType type) {
        return type.fields().stream().filter(f -> f.name().equals(type.key()) == false).findFirst().orElseThrow();
    }

    private final MapType mapType;
    private final String path;
    private final boolean keyedNames;
    /**
     * Exists only because {@code flattened} has a released rendering of its column as a value and {@code nested} has none yet; not a
     * difference between kinds of map. It goes away with rendering a map by its shape.
     */
    private final boolean rendersAsValue;
    /** The first transport version whose nodes read the map's structs from the column's storage (child documents, entries). */
    private final TransportVersion readableFrom;
    private final List<Conflict> conflicts;

    public MapEsField(
        EsField column,
        MapType mapType,
        String path,
        boolean keyedNames,
        boolean rendersAsValue,
        TransportVersion readableFrom,
        List<Conflict> conflicts
    ) {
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
        this.rendersAsValue = rendersAsValue;
        this.readableFrom = Objects.requireNonNull(readableFrom);
        this.conflicts = conflicts.stream().sorted(Comparator.comparing(Conflict::name)).toList();
    }

    public MapEsField(StreamInput in) throws IOException {
        this(new EsField(in), in);
    }

    private MapEsField(EsField column, StreamInput in) throws IOException {
        this(
            column,
            MapType.readFrom(in),
            in.readString(),
            in.readBoolean(),
            in.readBoolean(),
            TransportVersion.readVersion(in),
            in.readCollectionAsList(MapEsField::readConflict)
        );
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
        out.writeBoolean(rendersAsValue);
        TransportVersion.writeVersion(readableFrom, out);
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

    /** Whether the column is a value of the rows as well as a map; see the field. */
    public boolean rendersAsValue() {
        return rendersAsValue;
    }

    /** Whether nodes on {@code minimumVersion} or later can all read the map's structs where this column's storage keeps them. */
    public boolean readableBy(TransportVersion minimumVersion) {
        return minimumVersion.supports(readableFrom);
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
     * The shape, beside the column in a plan's text, and whether the column renders as a value: {@code
     * items{f(map<qty: long, sku: keyword>)}#3}, {@code attrs{f(map<_key: keyword, _value: keyword> (key _key) as a value)}#4}.
     */
    @Override
    public String getNodeStringName() {
        return getNodeStringName(NodeStringMapper.IDENTITY);
    }

    /** As {@link #getNodeStringName()}, with the struct's field names emitted through {@code mapper}. */
    @Override
    public String getNodeStringName(NodeStringMapper mapper) {
        return mapType.toString(mapper::column) + (rendersAsValue ? " as a value" : "");
    }

    @Override
    public EsField withDataType(DataType esDataType) {
        return esDataType == getDataType()
            ? this
            : new MapEsField(super.withDataType(esDataType), mapType, path, keyedNames, rendersAsValue, readableFrom, conflicts);
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        return new MapEsField(super.withProperties(newProperties), mapType, path, keyedNames, rendersAsValue, readableFrom, conflicts);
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
            && rendersAsValue == other.rendersAsValue
            && readableFrom.equals(other.readableFrom)
            && conflicts.equals(other.conflicts);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), mapType, path, keyedNames, rendersAsValue, readableFrom, conflicts);
    }
}
