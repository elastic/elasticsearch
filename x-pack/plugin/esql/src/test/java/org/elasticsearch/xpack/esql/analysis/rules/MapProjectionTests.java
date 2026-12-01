/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * PROTOTYPE (map type). The projection rule over the facts a {@link MapType} describes, on hand-built types, and on the Parquet
 * shapes the type has to be able to say (no reader).
 */
public class MapProjectionTests extends ESTestCase {

    public void testAFieldReadsThatField() {
        assertThat(MapProjection.of(declared(), "sku"), equalTo(new MapProjection.Read("", "sku", leaf("sku", DataType.KEYWORD), false)));
        assertThat(MapProjection.of(declared(), "nope"), nullValue());
    }

    /** A keyed struct: a field of that name first, else the other field of the struct whose key is the name. */
    public void testAKeyReadsTheOtherField() {
        MapType flattened = MapEsField.FLATTENED;
        assertThat(MapProjection.of(flattened, "_key").byKey(), equalTo(false));
        assertThat(MapProjection.of(flattened, "_value").leaf().getDataType(), equalTo(DataType.KEYWORD));
        MapProjection.Read color = MapProjection.of(flattened, "color");
        assertThat(color, equalTo(new MapProjection.Read("", "color", MapEsField.valueOf(flattened).field(), true)));
    }

    /** The binding, not the shape, says where a read's values are: the column's path, and for flattened the keyed field at a name. */
    public void testTheColumnBindsARead() {
        MapEsField items = new MapEsField(
            leaf("items", DataType.NESTED),
            declared(),
            "o.items",
            false,
            false,
            NestedExpand.VERSION,
            List.of()
        );
        assertThat(
            MapProjection.bind(items, MapProjection.of(declared(), "sku")).inStructs(),
            equalTo(new EsField.InStructs("o.items", "sku", false))
        );
        MapEsField attrs = new MapEsField(
            leaf("attrs", DataType.FLATTENED),
            MapEsField.FLATTENED,
            "attrs",
            true,
            true,
            MapType.VERSION,
            List.of()
        );
        assertThat(bind(attrs, "color").inStructs(), equalTo(new EsField.InStructs("attrs", "color", true)));
        assertThat(bind(attrs, "_key").inStructs(), equalTo(new EsField.InStructs("attrs", "_key", false, "_key")));
        // the same keyed shape whose keys are not fields of the document (a Parquet MAP, say): no read by key yet
        MapEsField parquetMap = new MapEsField(
            leaf("m", DataType.FLATTENED),
            MapEsField.FLATTENED,
            "m",
            false,
            false,
            NestedExpand.VERSION,
            List.of()
        );
        assertThat(bind(parquetMap, "color"), nullValue());
        // a name the indices disagree on is read by no projection
        MapEsField conflicted = new MapEsField(
            leaf("items", DataType.NESTED),
            declared(),
            "items",
            false,
            false,
            NestedExpand.VERSION,
            List.of(new MapEsField.Conflict("sku", "its nested path is [items] in [a] but [other] in [b]"))
        );
        assertThat(bind(conflicted, "sku"), nullValue());
        assertThat(bind(conflicted, "qty").inStructs(), equalTo(new EsField.InStructs("items", "qty", false)));
    }

    // --- Parquet shapes ---

    /** {@code LIST<STRUCT<a: int, b: string>>}: fields, no key. */
    public void testParquetListOfStruct() {
        MapType type = new MapType(List.of(field("a", DataType.INTEGER), field("b", DataType.KEYWORD)), null);
        assertThat(type.toString(), equalTo("map<a: integer, b: keyword>"));
        assertThat(names(type.fields()), contains("a", "b"));
        assertThat(MapProjection.of(type, "a"), equalTo(new MapProjection.Read("", "a", leaf("a", DataType.INTEGER), false)));
        assertThat(MapProjection.of(type, "c"), nullValue());
    }

    /** A struct without a key whose field is literally called {@code _key} is no keyed struct: no name is looked up by it. */
    public void testAFieldCalledKeyIsNoKey() {
        MapType type = new MapType(List.of(field("_key", DataType.KEYWORD), field("_value", DataType.KEYWORD)), null);
        assertThat(MapProjection.of(type, "_key").byKey(), equalTo(false));
        assertThat(MapProjection.of(type, "color"), nullValue());
        assertThat(type.toString(), equalTo("map<_key: keyword, _value: keyword>"));
    }

    /**
     * {@code LIST<STRUCT<sku: string, qty: long, parts: LIST<STRUCT<n: long>>>>}: a list of structs whose field is itself a list of
     * structs, as nested {@code items.parts} is. A name reaches through the inner map; the inner map itself holds no value.
     */
    public void testParquetListOfStructInsideListOfStruct() {
        MapType parts = new MapType(List.of(field("n", DataType.LONG)), null);
        MapEsField partsColumn = new MapEsField(
            leaf("parts", DataType.NESTED),
            parts,
            "items.parts",
            false,
            false,
            NestedExpand.VERSION,
            List.of()
        );
        MapType items = new MapType(
            List.of(field("sku", DataType.KEYWORD), field("qty", DataType.LONG), new MapType.Field("parts", partsColumn)),
            null
        );
        assertThat(items.toString(), equalTo("map<parts: map<n: long>, qty: long, sku: keyword>"));
        assertThat(names(items.fields()), contains("parts", "qty", "sku"));
        assertThat(items.field("parts").mapType(), equalTo(parts));
        assertThat(MapProjection.of(items, "parts.n"), equalTo(new MapProjection.Read("parts", "n", leaf("n", DataType.LONG), false)));
        assertThat(MapProjection.of(items, "parts"), nullValue());
        assertThat(MapProjection.of(items, "parts.nope"), nullValue());
        // bound to a column: the read goes to the inner map's structs
        MapEsField column = new MapEsField(leaf("items", DataType.NESTED), items, "items", false, false, NestedExpand.VERSION, List.of());
        assertThat(bind(column, "parts.n").inStructs(), equalTo(new EsField.InStructs("items.parts", "n", false)));
    }

    /**
     * {@code MAP<string, long>}: Parquet says which of a map's two fields is the key by position, so there are no names to keep, and
     * the struct is {@code _key} and {@code _value} as flattened's is, keyed by {@code _key}. A name reads the value, a long.
     */
    public void testParquetMapOfStringToLong() {
        MapType type = new MapType(List.of(field("_key", DataType.KEYWORD), field("_value", DataType.LONG)), "_key");
        assertThat(type.toString(), equalTo("map<_key: keyword, _value: long> (key _key)"));
        assertThat(names(type.fields()), contains("_key", "_value"));
        assertThat(MapProjection.of(type, "color"), equalTo(new MapProjection.Read("", "color", leaf("_value", DataType.LONG), true)));
        assertThat(MapProjection.of(type, "_key").byKey(), equalTo(false));
        assertThat(MapProjection.of(type, "_value").byKey(), equalTo(false));
    }

    /** {@code MAP<int, string>}: a name in a query is a string, so it identifies no struct; the struct's fields still read. */
    public void testParquetMapOfIntToString() {
        MapType type = new MapType(List.of(field("_key", DataType.INTEGER), field("_value", DataType.KEYWORD)), "_key");
        assertThat(MapProjection.of(type, "color"), nullValue());
        assertThat(MapProjection.of(type, "1"), nullValue());
        assertThat(MapProjection.of(type, "_key").leaf().getDataType(), equalTo(DataType.INTEGER));
    }

    private static MapType declared() {
        return new MapType(List.of(field("sku", DataType.KEYWORD), field("qty", DataType.LONG)), null);
    }

    private static StructFieldEsField bind(MapEsField map, String name) {
        MapProjection.Read read = MapProjection.of(map.type(), name);
        return read == null ? null : MapProjection.bind(map, read);
    }

    private static MapType.Field field(String name, DataType type) {
        return new MapType.Field(name, leaf(name, type));
    }

    private static EsField leaf(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static List<String> names(List<MapType.Field> fields) {
        return fields.stream().map(MapType.Field::name).toList();
    }
}
