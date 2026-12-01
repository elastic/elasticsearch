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
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * PROTOTYPE (map type, pragma {@code map_type}). A field of the structs of a {@code map}: the values of the struct field
 * {@link #field} across the structs of the map at {@link #path}, one multivalue per row. {@code items.sku} of a {@code nested}
 * {@code items} and {@code attrs._key} of a {@code flattened} {@code attrs} are both one. The fact travels with the column to the
 * data node, which reads the structs through its per-shard struct source instead of the field's name on the row's document:
 * {@code attrs._key} names the key field of the entries, not a key called {@code _key}.
 * <p>
 * There is no indexed field behind it on the row's document: it says so through {@link #inStructs}, which every rule that reasons
 * about a field by its name on that document, pushdown or the shard's statistics, asks ({@link EsField#valuesAtName}).
 * <p>
 * A keyed one, {@code attrs.color} of an open map, projects the value under one name: its values are the map's keyed field at
 * that name on the row's document, read and queried as such ({@link InStructs#keyed}), and it is a projection of the map all the
 * same, which consumption and renames follow.
 */
public final class StructFieldEsField extends EsField {
    private final InStructs inStructs;

    public StructFieldEsField(String name, DataType type, String path, String field) {
        this(name, type, new InStructs(path, field, false));
    }

    /** A keyed field has doc values at its name, as an index-resolved key column does; a struct field none. */
    public StructFieldEsField(String name, DataType type, InStructs inStructs) {
        super(name, type, Map.of(), inStructs.keyed(), TimeSeriesFieldType.NONE);
        this.inStructs = inStructs;
    }

    public StructFieldEsField(StreamInput in) throws IOException {
        this(
            ((PlanStreamInput) in).readCachedString(),
            DataType.readFrom(in),
            new InStructs(
                ((PlanStreamInput) in).readCachedString(),
                ((PlanStreamInput) in).readCachedString(),
                in.getTransportVersion().supports(MapType.VERSION) && in.readBoolean()
            )
        );
    }

    /**
     * Where a node does not read {@link MapType#VERSION}, a keyed read goes as the plain field it is on the data node, the map's keyed
     * field at its name, as an index-resolved key column does; a struct field goes without the {@code keyed} flag, which it does not
     * set.
     */
    @Override
    public void writeContent(StreamOutput out) throws IOException {
        if (isWrittenPlain(out.getTransportVersion())) {
            super.writeContent(out);
            return;
        }
        ((PlanStreamOutput) out).writeCachedString(getName());
        getDataType().writeTo(out);
        ((PlanStreamOutput) out).writeCachedString(inStructs.path());
        ((PlanStreamOutput) out).writeCachedString(inStructs.field());
        if (out.getTransportVersion().supports(MapType.VERSION)) {
            out.writeBoolean(inStructs.keyed());
        }
    }

    @Override
    public String getWriteableName(TransportVersion transportVersion) {
        return isWrittenPlain(transportVersion) ? super.getWriteableName(transportVersion) : "StructFieldEsField";
    }

    private boolean isWrittenPlain(TransportVersion transportVersion) {
        return inStructs.keyed() && transportVersion.supports(MapType.VERSION) == false;
    }

    /** The struct field it projects, and whether its values are across the map's structs or at its keyed name. */
    @Override
    public InStructs inStructs() {
        return inStructs;
    }

    /** The path of the map whose structs hold the field. */
    public String path() {
        return inStructs.path();
    }

    /** The field of the struct, relative to the map. */
    public String field() {
        return inStructs.field();
    }

    @Override
    public EsField withDataType(DataType type) {
        return new StructFieldEsField(getName(), type, inStructs);
    }

    @Override
    public EsField withProperties(Map<String, EsField> properties) {
        return this;
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && inStructs.equals(((StructFieldEsField) o).inStructs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), inStructs);
    }
}
