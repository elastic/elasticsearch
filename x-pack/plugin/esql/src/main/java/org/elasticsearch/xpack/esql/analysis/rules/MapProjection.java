/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;

/**
 * PROTOTYPE (map type). The projection rule, {@code x.name}: what a name reads under a map column, from the facts its
 * {@link MapType} describes and the column's binding ({@link MapEsField}). {@link BindMapProjection} is its caller.
 */
public final class MapProjection {
    private MapProjection() {}

    /**
     * What a name reads under a map. {@code through} is the path of the map fields the name passes through to reach the field,
     * relative to the map and empty for one of its own fields ({@code parts} for {@code parts.n}); {@code field} is the field's
     * name in the map it is in; {@code byKey} is whether it is the other field of the struct whose key is {@code field}, rather
     * than a field of that name; {@code structKey} is the key field of the structs it is in, if they have one.
     */
    public record Read(String through, String field, EsField leaf, boolean byKey, @Nullable String structKey) {
        /** A read of a field of structs without a key. */
        public Read(String through, String field, EsField leaf, boolean byKey) {
            this(through, field, leaf, byKey, null);
        }

        /** The same read, reached from a map whose field {@code map} is the map this one is in. */
        private Read under(String map) {
            return new Read(through.isEmpty() ? map : map + "." + through, field, leaf, byKey, structKey);
        }
    }

    /**
     * What {@code name} reads from a map of type {@code type}. In order: the struct's field of that name, unless it is a map column
     * that does not render as a value ({@link MapEsField#rendersAsValue}); then a field under a struct field that is a map ({@code
     * parts.n}: all the {@code n} across all the
     * {@code parts} of all the structs); then, for a struct with a key whose type is a string, the other field of the struct whose
     * key is {@code name}. {@code null} for anything else: a name in a query is a string, so it identifies a struct only by a string
     * key.
     */
    @Nullable
    public static Read of(MapType type, String name) {
        MapType.Field declared = type.field(name);
        if (declared != null) {
            MapEsField inner = declared.field().map();
            return inner == null || inner.rendersAsValue() ? new Read("", name, declared.field(), false, type.key()) : null;
        }
        for (int dot = name.lastIndexOf('.'); dot > 0; dot = name.lastIndexOf('.', dot - 1)) {
            MapType.Field map = type.field(name.substring(0, dot));
            if (map != null && map.mapType() != null) {
                Read read = of(map.mapType(), name.substring(dot + 1));
                return read == null ? null : read.under(map.name());
            }
        }
        if (type.key() != null && DataType.isString(type.field(type.key()).type())) {
            return new Read("", name, MapEsField.valueOf(type).field(), true);
        }
        return null;
    }

    /**
     * The struct field {@code read} is when it reads the column {@code map}: its values across the structs of the map it is in,
     * or, for a read by key of a map whose keys are fields of the row's document ({@link MapEsField#keyedNames}), the field at that
     * name. {@code null} for a read the binding cannot give: one under a name the indices disagree on, or a read by key of a map
     * whose keys are not fields.
     */
    @Nullable
    public static StructFieldEsField bind(MapEsField map, Read read) {
        String first = read.through().isEmpty() ? read.field() : read.through().split("\\.")[0];
        if (map.conflicted(first) || map.conflicted(read.through().isEmpty() ? read.field() : read.through() + "." + read.field())) {
            return null;
        }
        if (read.byKey() && map.keyedNames() == false) {
            return null;
        }
        String in = read.through().isEmpty() ? map.path() : map.path() + "." + read.through();
        return new StructFieldEsField(
            read.field(),
            read.leaf().getDataType(),
            new EsField.InStructs(in, read.field(), read.byKey(), read.structKey())
        );
    }
}
