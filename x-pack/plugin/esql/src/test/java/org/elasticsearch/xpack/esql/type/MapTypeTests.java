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

/**
 * PROTOTYPE (map type). The one map type: its two shapes as the column carries them after resolution, the two operations on it, and
 * that it is a planning fact that changes neither the relation's columns nor the wire.
 */
public class MapTypeTests extends ESTestCase {

    // --- The shape, printed, as resolution gives it to the column ---

    public void testNestedShapePrints() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mergedResolution("ne", nestedCaps()).get().mapping();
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
        StructFieldEsField sku = declared().project("sku");
        assertThat(sku.getDataType(), equalTo(DataType.KEYWORD));
        assertThat(sku.inStructs(), equalTo(new EsField.InStructs("items", "sku", false)));
        assertThat(declared().project("nope"), nullValue());

        MapType open = entries(DataType.DOUBLE);
        StructFieldEsField key = open.project(MapType.KEY);
        assertThat(key.getDataType(), equalTo(DataType.KEYWORD));
        assertThat(key.inStructs(), equalTo(new EsField.InStructs("m", MapType.KEY, false)));
        assertThat(open.project(MapType.VALUE).getDataType(), equalTo(DataType.DOUBLE));
        StructFieldEsField color = open.project("color");
        assertThat(color.inStructs(), equalTo(new EsField.InStructs("m", "color", true)));
        // the value under a name is typed as the struct's _value
        assertThat(color.getDataType(), equalTo(DataType.DOUBLE));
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
        MapType type = MapType.ofDeclaredFields(
            "o.items",
            "o",
            List.of(
                new MapType.Field("sku", leaf("sku", DataType.KEYWORD), null),
                new MapType.Field("v", leaf("v", DataType.UNSUPPORTED), "x")
            ),
            List.of(new MapType.Field("sub", leaf("sub", DataType.OBJECT), "its nested path differs"))
        );
        for (EsField field : List.of(
            new MapEsField(column, type),
            new MapEsField(leaf("attrs", DataType.FLATTENED), entries(DataType.DOUBLE))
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
        MapEsField carrier = new MapEsField(column, entries(DataType.KEYWORD));
        EsField read = copy(carrier, TransportVersionUtils.getPreviousVersion(MapType.VERSION));
        assertThat(read.getClass(), equalTo(EsField.class));
        assertThat(read, equalTo(column));
        assertThat(read.mapType(), nullValue());
        assertThat(carrier, not(equalTo(column)));
    }

    /**
     * REVIEW-4 M1: a struct field's {@code keyed} flag goes only where every node reads it. To an older node a keyed read goes as the
     * plain field it is there, the map's keyed field at its name; a struct field goes without the flag, which it does not set.
     */
    public void testAStructFieldGoesToAnOlderNodeWithoutItsFlag() throws IOException {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(MapType.VERSION);
        StructFieldEsField keyed = entries(DataType.KEYWORD).project("color");
        EsField plain = copy(keyed, older);
        assertThat(plain.getClass(), equalTo(EsField.class));
        assertThat(plain.getDataType(), equalTo(DataType.KEYWORD));
        assertThat(plain.inStructs(), nullValue());
        assertThat(copy(keyed, TransportVersion.current()), equalTo(keyed));
        StructFieldEsField sku = declared().project("sku");
        assertThat(copy(sku, older), equalTo(sku));
    }

    // --- Where resolution attaches the type, and where it must not ---

    /** A map column under another map has its own type, which names the enclosing map. */
    public void testAMapUnderAMapNamesIt() {
        Map<String, EsField> mapping = AnalyzerTestUtils.mergedResolution(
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
        assertThat(mapping.get("items").mapType().toString(), equalTo("map<sku: keyword>"));
        EsField parts = mapping.get("items").getProperties().get("parts");
        assertThat(parts.mapType().toString(), equalTo("map<n: long> (in items)"));
        assertThat(parts.mapType().enclosing(), equalTo("items"));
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
            AnalyzerTestUtils.fieldsInfoOnCurrentVersion(nested, false),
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
        return MapType.ofDeclaredFields(
            "items",
            List.of(
                new MapType.Field("sku", leaf("sku", DataType.KEYWORD), null),
                new MapType.Field("qty", leaf("qty", DataType.LONG), null)
            )
        );
    }

    private static MapType entries(DataType value) {
        return MapType.ofEntries("m", leaf(MapType.KEY, DataType.KEYWORD), leaf(MapType.VALUE, value));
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
