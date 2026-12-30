/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class NestedEsFieldTests extends ESTestCase {

    private static EsField value(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static EsField parent(Map<String, EsField> properties) {
        return new EsField("items", DataType.NESTED, properties, false, EsField.TimeSeriesFieldType.NONE);
    }

    private static NestedEsField nested(Map<String, EsField> nestedFields) {
        return new NestedEsField(parent(Map.of()), nestedFields, Set.of());
    }

    /** As a schema field, the fields under the parent of nested objects are those of one nested object, and not its properties. */
    public void testTheChildrenAreTheNestedFields() {
        NestedEsField field = new NestedEsField(
            parent(Map.of("stray", value("stray", DataType.LONG))),
            Map.of("qty", value("qty", DataType.LONG)),
            Set.of()
        );
        assertThat(field.children().keySet(), contains("qty"));
        assertThat(field.getProperties().keySet(), contains("stray"));
        assertThat(field.childFields().keySet(), contains("qty"));
        assertNull(field.childType("stray"));
        // any other field gives its properties, and is nullable
        assertThat(parent(Map.of("stray", value("stray", DataType.LONG))).children().keySet(), contains("stray"));
        assertTrue(new EsField("f", DataType.LONG, null, true, EsField.TimeSeriesFieldType.NONE).children().isEmpty());
        assertTrue(field.nullable());
    }

    /** The type of a child is the type of a column of an index: widened, unsupported where it is, and none for an object. */
    public void testChildType() {
        NestedEsField inner = nested(Map.of("id", value("id", DataType.KEYWORD)));
        NestedEsField field = nested(
            Map.of(
                "n",
                value("n", DataType.SHORT),
                "shape",
                new UnsupportedEsField("shape", List.of("some_type")),
                "dims",
                new EsField("dims", DataType.OBJECT, Map.of("w", value("w", DataType.DOUBLE)), false, EsField.TimeSeriesFieldType.NONE),
                "parts",
                inner
            )
        );
        assertThat(field.childFields().keySet(), contains("dims.w", "n", "parts", "shape"));
        assertThat(field.childType("n"), equalTo(DataType.INTEGER));
        assertThat(field.childType("shape"), equalTo(DataType.UNSUPPORTED));
        assertThat(field.childType("dims.w"), equalTo(DataType.DOUBLE));
        assertNull(field.childType("dims"));
        assertNull(field.childType("nope"));
        // a nested object below is a child with the type of its field, and what is below it is its own
        assertThat(field.childType("parts"), equalTo(inner.getDataType()));
        assertNull(field.childType("parts.id"));
    }

    /** The field stays the parent of nested objects through what rebuilds a field, and two are equal by their nested fields. */
    public void testCopiesKeepTheNestedFields() {
        NestedEsField field = nested(Map.of("a", value("a", DataType.LONG)));
        assertThat(field.withProperties(Map.of("x", value("x", DataType.LONG))), instanceOf(NestedEsField.class));
        assertThat(field.withProperties(Map.of()).children(), equalTo(field.children()));
        assertSame(field, field.withDataType(DataType.NESTED));
        assertSame(field, field.withWidenedSmallNumeric());
    }

    /** Another type is no longer the parent of nested objects, so it is a plain field, as for any other field class. */
    public void testWithAnotherDataTypeIsAPlainField() {
        EsField retyped = nested(Map.of("a", value("a", DataType.LONG))).withDataType(DataType.KEYWORD);
        assertThat(retyped.getClass(), equalTo(EsField.class));
        assertThat(retyped.getDataType(), equalTo(DataType.KEYWORD));
    }

    public void testOnlyAFieldOfTheNestedTypeIsTheParentOfNestedObjects() {
        for (DataType type : List.of(DataType.OBJECT, DataType.UNSUPPORTED, DataType.KEYWORD)) {
            EsField field = new EsField("items", type, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
            expectThrows(AssertionError.class, () -> new NestedEsField(field, Map.of("qty", value("qty", DataType.LONG)), Set.of()));
        }
    }

    public void testEqualsAndHashCode() {
        NestedEsField field = nested(Map.of("a", value("a", DataType.LONG)));
        NestedEsField same = nested(Map.of("a", value("a", DataType.LONG)));
        assertEquals(field, same);
        assertEquals(field.hashCode(), same.hashCode());
        assertNotEquals(field, nested(Map.of("b", value("b", DataType.LONG))));
        assertNotEquals(field, parent(Map.of()));
        assertNotEquals(parent(Map.of()), field);
    }

    /** What holds a child field is what the walk of the mapping gave, also for a name that holds a dot. */
    public void testChildParent() {
        EsField dims = new EsField(
            "dims",
            DataType.OBJECT,
            Map.of("w", value("w", DataType.DOUBLE)),
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        NestedEsField field = nested(Map.of("qty", value("qty", DataType.LONG), "dims", dims, "a.b", value("a.b", DataType.KEYWORD)));
        assertThat(field.childFields().keySet(), contains("a.b", "dims.w", "qty"));
        assertNull(field.childParent("qty"));
        assertThat(field.childParent("dims.w"), equalTo("dims"));
        assertNull(field.childParent("a.b"));
        assertNull(field.childParent("nope"));
    }

    /**
     * To a node that cannot read the value of a nested parent, it is written as a plain {@link EsField}, so the bytes are those of
     * the field without the nested fields.
     */
    public void testIsWrittenAsEsFieldToANodeThatCannotReadTheValue() throws IOException {
        TransportVersion version = TransportVersionUtils.getPreviousVersion(NestedEsField.ESQL_NESTED_VALUE);
        EsField plain = parent(Map.of());
        assertThat(
            wireBytes(new NestedEsField(plain, Map.of("qty", value("qty", DataType.LONG)), Set.of()), version),
            equalTo(wireBytes(plain, version))
        );
    }

    /** A node that can decode a collection container but has no reader for the nested fields gets a plain {@link EsField} too. */
    public void testIsWrittenAsEsFieldToANodeThatOnlyDecodesCollectionContainers() throws IOException {
        TransportVersion version = CollectionContainerCodec.VERSION;
        EsField plain = parent(Map.of());
        assertThat(
            wireBytes(new NestedEsField(plain, Map.of("qty", value("qty", DataType.LONG)), Set.of()), version),
            equalTo(wireBytes(plain, version))
        );
    }

    /** A node that reads the value of a nested parent reads the nested fields with it, those of an inner nested object included. */
    public void testIsReadBackWithItsNestedFields() throws IOException {
        NestedEsField field = new NestedEsField(
            parent(Map.of("stray", value("stray", DataType.LONG))),
            Map.of("qty", value("qty", DataType.LONG), "parts", nested(Map.of("id", value("id", DataType.KEYWORD)))),
            Set.of()
        );
        EsField read = roundTrip(field, NestedEsField.ESQL_NESTED_VALUE);
        assertThat(read, equalTo(field));
        assertThat(((NestedEsField) read).children().get("parts"), instanceOf(NestedEsField.class));
    }

    private static BytesReference wireBytes(EsField field, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        PlanStreamOutput planOut = new PlanStreamOutput(out, TEST_CFG);
        planOut.setTransportVersion(version);
        field.writeTo(planOut);
        return out.bytes();
    }

    private static EsField roundTrip(EsField field, TransportVersion version) throws IOException {
        try (BytesStreamOutput output = new BytesStreamOutput(); var out = new PlanStreamOutput(output, TEST_CFG)) {
            out.setTransportVersion(version);
            field.writeTo(out);
            try (
                var in = new PlanStreamInput(output.bytes().streamInput(), null, TEST_CFG, new SerializationTestUtils.TestNameIdMapper())
            ) {
                in.setTransportVersion(version);
                return EsField.readFrom(in);
            }
        }
    }
}
