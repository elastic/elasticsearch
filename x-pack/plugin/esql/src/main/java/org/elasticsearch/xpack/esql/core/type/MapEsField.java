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
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * PROTOTYPE (map type). The field of a column that is a map: the column's own field, and its {@link MapType}. A plan goes to the data
 * nodes as the coordinator made it, map type included, where every node reads it ({@link MapType#VERSION}), so the plan a data node
 * reads equals the one the coordinator made. Where one does not, it goes as the plain {@link EsField} it wraps, which is what such
 * a node reads today; no data-node code asks a column's map type.
 */
public final class MapEsField extends EsField {
    private final MapType mapType;

    public MapEsField(EsField column, MapType mapType) {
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
    }

    public MapEsField(StreamInput in) throws IOException {
        this(new EsField(in), MapType.readFrom(in));
    }

    @Override
    public void writeContent(StreamOutput out) throws IOException {
        super.writeContent(out);
        if (out.getTransportVersion().supports(MapType.VERSION)) {
            mapType.writeTo(out);
        }
    }

    @Override
    public String getWriteableName(TransportVersion transportVersion) {
        return transportVersion.supports(MapType.VERSION) ? "MapEsField" : super.getWriteableName(transportVersion);
    }

    @Override
    public MapType mapType() {
        return mapType;
    }

    /** The shape, beside the column in a plan's text: {@code items{f(map<qty: long, sku: keyword>)}#3}. */
    @Override
    public String getNodeStringName() {
        return mapType.toString();
    }

    /** As {@link #getNodeStringName()}, with the struct's field names and the enclosing map's path emitted through {@code mapper}. */
    @Override
    public String getNodeStringName(NodeStringMapper mapper) {
        return mapType.toString(mapper::column);
    }

    @Override
    public EsField withDataType(DataType esDataType) {
        return esDataType == getDataType() ? this : new MapEsField(super.withDataType(esDataType), mapType);
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        return new MapEsField(super.withProperties(newProperties), mapType);
    }

    @Override
    public String toString() {
        return super.toString() + " " + mapType;
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && mapType.equals(((MapEsField) o).mapType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), mapType);
    }
}
