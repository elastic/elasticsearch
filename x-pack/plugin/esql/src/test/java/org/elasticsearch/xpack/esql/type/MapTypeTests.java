/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * PROTOTYPE (map type). The one map type: its two shapes as the column carries them after resolution, the two operations on it, and
 * that it is a planning fact that changes neither the relation's columns nor the wire.
 */
public class MapTypeTests extends ESTestCase {

    // --- The shape, printed, as resolution gives it to the column ---

    public void testNestedShapePrints() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mapTypeResolution("ne", nestedCaps()).get().mapping();
        assertThat(mapping.get("items").mapType().toString(), equalTo("map<qty: long, sku: keyword>"));
    }

    public void testFlattenedShapePrints() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mapTypeResolution("nf", flattenedCaps()).get().mapping();
        assertThat(mapping.get("attrs").mapType().toString(), equalTo("map<_key: keyword, _value: keyword> (open, holds a value)"));
    }

    /** Pragma off: a released {@code flattened} column is the plain field it always was. */
    public void testFlattenedHasNoMapTypeWithoutThePragma() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mergedResolution("nf", flattenedCaps()).get().mapping();
        assertThat(mapping.get("attrs").mapType(), nullValue());
        assertThat(mapping.get("attrs").getClass(), equalTo(EsField.class));
    }

    // --- The two operations, on hand-built types of both shapes ---

    public void testRecordColumns() {
        assertThat(names(declared().recordColumns()), contains("qty", "sku"));
        assertThat(names(entries(DataType.DOUBLE).recordColumns()), contains(MapType.KEY, MapType.VALUE));
    }

    public void testProject() {
        MapType.Read sku = declared().project("sku");
        assertThat(sku, equalTo(new MapType.Read("", "sku", leaf("sku", DataType.KEYWORD), false)));
        assertThat(declared().project("nope"), nullValue());

        MapType open = entries(DataType.DOUBLE);
        assertThat(open.project(MapType.KEY).leaf().getDataType(), equalTo(DataType.KEYWORD));
        assertThat(open.project(MapType.KEY).underOpenName(), is(false));
        assertThat(open.project(MapType.VALUE).leaf().getDataType(), equalTo(DataType.DOUBLE));
        MapType.Read color = open.project("color");
        assertThat(color.underOpenName(), is(true));
        assertThat(color.field(), equalTo("color"));
        // the value under a name is typed as the struct's _value
        assertThat(color.leaf().getDataType(), equalTo(DataType.DOUBLE));
    }

    /** The binding, not the shape, says where a read's values are: the column's path, and for flattened the keyed field at a name. */
    public void testTheColumnBindsARead() {
        MapEsField items = new MapEsField(leaf("items", DataType.NESTED), declared(), "o.items", false, List.of());
        StructFieldEsField sku = items.structField(declared().project("sku"));
        assertThat(sku.inStructs(), equalTo(new EsField.InStructs("o.items", "sku", false)));
        MapEsField attrs = new MapEsField(leaf("attrs", DataType.FLATTENED), entries(DataType.KEYWORD), "attrs", true, List.of());
        assertThat(attrs.structField(attrs.type().project("color")).inStructs(), equalTo(new EsField.InStructs("attrs", "color", true)));
        assertThat(attrs.structField(attrs.type().project("_key")).inStructs(), equalTo(new EsField.InStructs("attrs", "_key", false)));
        // the same open shape whose names are not fields of the document (a Parquet MAP, say): no read by name yet
        MapEsField parquetMap = new MapEsField(leaf("m", DataType.FLATTENED), entries(DataType.KEYWORD), "m", false, List.of());
        assertThat(parquetMap.structField(parquetMap.type().project("color")), nullValue());
        // a name the indices disagree on is read by no projection
        MapEsField conflicted = new MapEsField(
            leaf("items", DataType.NESTED),
            declared(),
            "items",
            false,
            List.of(new MapEsField.Conflict("sku", "its nested path is [items] in [a] but [other] in [b]"))
        );
        assertThat(conflicted.structField(declared().project("sku")), nullValue());
        assertThat(conflicted.structField(declared().project("qty")).inStructs(), equalTo(new EsField.InStructs("items", "qty", false)));
    }

    /** The type is only the shape: two columns of the same shape at different paths have equal types. */
    public void testSameShapeSameType() {
        MapEsField a = new MapEsField(leaf("a", DataType.NESTED), declared(), "a", false, List.of());
        MapEsField b = new MapEsField(leaf("b", DataType.NESTED), declared(), "x.b", false, List.of());
        assertThat(a.type(), equalTo(b.type()));
        assertThat(a, not(equalTo(b)));
    }

    // --- Parquet shapes, at the type level: what the type can say, without a reader ---

    /** {@code LIST<STRUCT<a: int, b: string>>}: a map with declared fields. */
    public void testParquetListOfStruct() {
        MapType type = MapType.ofDeclaredFields(List.of(field("a", DataType.INTEGER), field("b", DataType.KEYWORD)));
        assertThat(type.toString(), equalTo("map<a: integer, b: keyword>"));
        assertThat(names(type.recordColumns()), contains("a", "b"));
        assertThat(type.project("a"), equalTo(new MapType.Read("", "a", leaf("a", DataType.INTEGER), false)));
        assertThat(type.project("c"), nullValue());
    }

    /**
     * {@code LIST<STRUCT<sku: string, qty: long, parts: LIST<STRUCT<n: long>>>>}: a list of structs whose field is itself a list of
     * structs, as nested {@code items.parts} is. A name reaches through the inner map; the inner map itself holds no value.
     */
    public void testParquetListOfStructInsideListOfStruct() {
        MapType parts = MapType.ofDeclaredFields(List.of(field("n", DataType.LONG)));
        MapEsField partsColumn = new MapEsField(leaf("parts", DataType.NESTED), parts, "items.parts", false, List.of());
        MapType items = MapType.ofDeclaredFields(
            List.of(field("sku", DataType.KEYWORD), field("qty", DataType.LONG), new MapType.Field("parts", partsColumn))
        );
        assertThat(items.toString(), equalTo("map<parts: map<n: long>, qty: long, sku: keyword>"));
        assertThat(names(items.recordColumns()), contains("parts", "qty", "sku"));
        assertThat(items.recordColumns().get(0).mapType(), equalTo(parts));
        assertThat(items.project("parts.n"), equalTo(new MapType.Read("parts", "n", leaf("n", DataType.LONG), false)));
        assertThat(items.project("parts"), nullValue());
        assertThat(items.project("parts.nope"), nullValue());
        // bound to a column: the read goes to the inner map's structs
        MapEsField column = new MapEsField(leaf("items", DataType.NESTED), items, "items", false, List.of());
        assertThat(column.structField(items.project("parts.n")).inStructs(), equalTo(new EsField.InStructs("items.parts", "n", false)));
    }

    /** {@code MAP<string, long>}: open names, string keys, so a name reads the value under it, as a {@code long}. */
    public void testParquetMapOfStringToLong() {
        MapType type = MapType.ofEntries(leaf(MapType.KEY, DataType.KEYWORD), leaf(MapType.VALUE, DataType.LONG));
        assertThat(type.toString(), equalTo("map<_key: keyword, _value: long> (open, holds a value)"));
        assertThat(names(type.recordColumns()), contains(MapType.KEY, MapType.VALUE));
        assertThat(type.project("color"), equalTo(new MapType.Read("", "color", leaf(MapType.VALUE, DataType.LONG), true)));
        assertThat(type.project(MapType.KEY).underOpenName(), is(false));
    }

    /** {@code MAP<int, string>}: a name in a query is a string, so no name reads a value; the struct fields still do. */
    public void testParquetMapOfIntToString() {
        MapType type = MapType.ofEntries(leaf(MapType.KEY, DataType.INTEGER), leaf(MapType.VALUE, DataType.KEYWORD));
        assertThat(type.project("color"), nullValue());
        assertThat(type.project("1"), nullValue());
        assertThat(type.project(MapType.KEY).leaf().getDataType(), equalTo(DataType.INTEGER));
        assertThat(types(type.recordColumns()), contains(DataType.INTEGER, DataType.KEYWORD));
    }

    // --- A planning fact: not a column, not on the wire ---

    public void testCarrierIsNotAColumnOfTheRelation() {
        for (FieldCapabilitiesResponse caps : List.of(nestedCaps(), flattenedCaps())) {
            Map<String, EsField> mapping = AnalyzerTestUtils.mapTypeResolution("i", caps).get().mapping();
            assertThat(mapping.values().stream().anyMatch(f -> f.mapType() != null), is(true));
            assertThat(
                names(Analyzer.mappingAsAttributes(Source.EMPTY, mapping)),
                equalTo(names(Analyzer.mappingAsAttributes(Source.EMPTY, withoutMapTypes(mapping))))
            );
        }
    }

    /** Where every node reads it, the plan goes as the coordinator made it: the map type round-trips exactly. */
    public void testGoesOnTheWireWithItsMapType() throws IOException {
        EsField column = new EsField("items", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
        MapType parts = MapType.ofDeclaredFields(List.of(field("n", DataType.LONG)));
        MapType type = MapType.ofDeclaredFields(
            List.of(
                field("sku", DataType.KEYWORD),
                field("v", DataType.UNSUPPORTED),
                new MapType.Field("parts", new MapEsField(leaf("parts", DataType.NESTED), parts, "o.items.parts", false, List.of()))
            )
        );
        List<MapEsField.Conflict> conflicts = List.of(new MapEsField.Conflict("sub", "its nested path differs"));
        for (EsField field : List.of(
            new MapEsField(column, type, "o.items", false, conflicts),
            new MapEsField(leaf("attrs", DataType.FLATTENED), entries(DataType.DOUBLE), "attrs", true, List.of())
        )) {
            EsField read = copy(field, TransportVersion.current());
            assertThat(read.getClass(), equalTo(MapEsField.class));
            assertThat(read, equalTo(field));
            assertThat(read.mapType().toString(), equalTo(field.mapType().toString()));
        }
    }

    /**
     * Where a node does not read it, the column goes as the plain field it wraps, which is what such a node reads today. A
     * {@code flattened} column is the case: a {@code nested} one cannot go to such a node at all, as its type is as new.
     */
    public void testGoesOnTheWireAsThePlainFieldToAnOlderNode() throws IOException {
        EsField column = leaf("attrs", DataType.FLATTENED);
        MapEsField carrier = new MapEsField(column, entries(DataType.KEYWORD), "attrs", true, List.of());
        EsField read = copy(carrier, TransportVersionUtils.getPreviousVersion(MapType.VERSION));
        assertThat(read.getClass(), equalTo(EsField.class));
        assertThat(read, equalTo(column));
        assertThat(read.mapType(), nullValue());
        assertThat(carrier, not(equalTo(column)));
    }

    // --- Where resolution attaches the type, and where it must not ---

    /** A map column under another map has its own type, and is a field of the outer map's: the type nests. */
    public void testAMapUnderAMapNests() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mapTypeResolution(
            "ne",
            caps(
                index(
                    "i",
                    field("items", "nested"),
                    field("items.sku", "keyword"),
                    field("items.parts", "nested"),
                    field("items.parts.n", "long")
                )
            )
        ).get().mapping();
        assertThat(mapping.get("items").mapType().toString(), equalTo("map<parts: map<n: long>, sku: keyword>"));
        EsField parts = mapping.get("items").getProperties().get("parts");
        assertThat(parts.mapType().toString(), equalTo("map<n: long>"));
        assertThat(parts.map().path(), equalTo("items.parts"));
        assertThat(mapping.get("items").mapType().recordColumns().getFirst().field(), sameInstance(parts));
    }

    /**
     * With {@code unmapped_fields="load"} a map column that an index does not map is wrapped as potentially unmapped; it is a map all
     * the same, the type of the field where it is mapped.
     */
    public void testAPartlyUnmappedMapIsAMap() {
        FieldCapabilitiesResponse nested = caps(
            index("a", field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword")),
            index("b", field("id", "keyword"))
        );
        EsField items = IndexResolver.mergedMappings(
            "ab",
            false,
            AnalyzerTestUtils.fieldsInfoOnCurrentVersion(nested, true),
            true,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping().get("items");
        assertThat(items, instanceOf(PotentiallyUnmappedSingleTypeEsField.class));
        assertThat(items.mapType().toString(), equalTo("map<sku: keyword>"));

        FieldCapabilitiesResponse flattened = caps(
            index("a", field("id", "keyword"), field("attrs", "flattened")),
            index("b", field("id", "keyword"))
        );
        EsField attrs = IndexResolver.mergedMappings(
            "ab",
            false,
            AnalyzerTestUtils.fieldsInfoOnCurrentVersion(flattened, true),
            true,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping().get("attrs");
        assertThat(attrs, instanceOf(PotentiallyUnmappedSingleTypeEsField.class));
        assertThat(attrs.mapType().toString(), equalTo("map<_key: keyword, _value: keyword> (open, holds a value)"));
    }

    /**
     * A {@code flattened} name under {@code x}, where one index nests {@code x}: the namespace keeps that index's node, so the
     * column the other index makes is no map, and reading it as one would read entries from child documents.
     */
    public void testAFlattenedNameTheNamespaceKeepsIsNoMap() {
        FieldCapabilitiesResponse caps = caps(
            index("a", field("x", "nested"), field("x.attrs", "flattened")),
            index("b", field("x", "object"), field("x.attrs", "flattened"))
        );
        Map<String, EsField> mapping = AnalyzerTestUtils.mapTypeResolution("ab", caps).get().mapping();
        EsField attrs = mapping.get("x").getProperties().get("attrs");
        assertThat(attrs.getDataType(), equalTo(DataType.FLATTENED));
        assertThat(attrs.mapType(), nullValue());
    }

    // --- helpers ---

    private static MapType declared() {
        return MapType.ofDeclaredFields(List.of(field("sku", DataType.KEYWORD), field("qty", DataType.LONG)));
    }

    private static MapType entries(DataType value) {
        return MapType.ofEntries(leaf(MapType.KEY, DataType.KEYWORD), leaf(MapType.VALUE, value));
    }

    private static MapType.Field field(String name, DataType type) {
        return new MapType.Field(name, leaf(name, type));
    }

    private static List<DataType> types(List<MapType.Field> fields) {
        return fields.stream().map(MapType.Field::type).toList();
    }

    private static EsField leaf(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    /** A nested {@code items {sku: keyword, qty: long}} beside an {@code id}. */
    private static FieldCapabilitiesResponse nestedCaps() {
        return caps(field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword"), field("items.qty", "long"));
    }

    /** A flattened {@code attrs} beside an {@code id}. */
    private static FieldCapabilitiesResponse flattenedCaps() {
        return caps(field("id", "keyword"), field("attrs", "flattened"));
    }

    private static FieldCapabilitiesResponse caps(IndexFieldCapabilities... fields) {
        return caps(index("i", fields));
    }

    private static FieldCapabilitiesResponse caps(FieldCapabilitiesIndexResponse... indices) {
        return FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
    }

    private static FieldCapabilitiesIndexResponse index(String name, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities f : fields) {
            byName.put(f.name(), f);
        }
        return new FieldCapabilitiesIndexResponse(name, name, byName, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    /** The mapping with every map column replaced by the plain field it wraps. */
    private static Map<String, EsField> withoutMapTypes(Map<String, EsField> mapping) {
        Map<String, EsField> plain = new HashMap<>();
        mapping.forEach((name, field) -> {
            EsField unwrapped = field instanceof MapEsField
                ? new EsField(
                    field.getName(),
                    field.getDataType(),
                    field.getProperties(),
                    field.isAggregatable(),
                    field.isAlias(),
                    field.getTimeSeriesFieldType(),
                    field.isPassthrough(),
                    field.isStaticallySingleValued()
                )
                : field;
            plain.put(
                name,
                unwrapped.getProperties().isEmpty() ? unwrapped : unwrapped.withProperties(withoutMapTypes(unwrapped.getProperties()))
            );
        });
        return plain;
    }

    private static List<String> names(List<?> items) {
        return items.stream().map(i -> i instanceof Attribute a ? a.name() : ((MapType.Field) i).name()).toList();
    }

    private static EsField copy(EsField field, TransportVersion version) throws IOException {
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of());
        try (BytesStreamOutput output = new BytesStreamOutput(); var pso = new PlanStreamOutput(output, EsqlTestUtils.TEST_CFG)) {
            pso.setTransportVersion(version);
            field.writeTo(pso);
            try (
                StreamInput in = new NamedWriteableAwareStreamInput(output.bytes().streamInput(), registry);
                var psi = new PlanStreamInput(in, registry, EsqlTestUtils.TEST_CFG, new SerializationTestUtils.TestNameIdMapper())
            ) {
                psi.setTransportVersion(version);
                return EsField.readFrom(psi);
            }
        }
    }
}
