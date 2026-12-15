/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.startsWith;

public class DatasetFieldSerializerTests extends ESTestCase {

    private static final DatasetField LONG_VALUE = DatasetField.value("v", DataType.LONG, true);

    private static DatasetField listOfStructs(String name, boolean nullable, Map<String, DatasetField> fields) {
        return DatasetField.list(name, nullable, DatasetField.struct("element", true, fields));
    }

    public void testValue() throws IOException {
        assertRoundTrip(DatasetField.value("id", DataType.LONG, false));
    }

    public void testEveryKind() throws IOException {
        assertRoundTrip(DatasetField.struct("s", true, Map.of()));
        assertRoundTrip(DatasetField.struct("s", false, Map.of("v", LONG_VALUE)));
        assertRoundTrip(DatasetField.list("l", true, LONG_VALUE));
        assertRoundTrip(DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), LONG_VALUE));
    }

    public void testNestedKinds() throws IOException {
        DatasetField dims = listOfStructs(
            "dims",
            true,
            Map.of("w", DatasetField.value("w", DataType.DOUBLE, true), "h", DatasetField.value("h", DataType.DOUBLE, false))
        );
        assertRoundTrip(listOfStructs("items", false, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "dims", dims)));
        for (int i = 0; i < 20; i++) {
            assertRoundTrip(randomWithChildren(LONG_VALUE));
        }
    }

    /** A field read back is the field written, and the stream is consumed to its end. */
    private static void assertRoundTrip(DatasetField field) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(new PlanStreamOutput(out, null), field);
        PlanStreamInput in = planInput(out);
        assertEquals(field, DatasetFieldSerializer.readField(in));
        assertEquals(-1, in.read());
    }

    private static PlanStreamInput planInput(BytesStreamOutput out) throws IOException {
        return new PlanStreamInput(out.bytes().streamInput(), new NamedWriteableRegistry(List.of()), null);
    }

    /**
     * The layout of a list of structs: for each field its name, type, nullability, kind and child count, then its
     * children. A change to the order or to a kind's byte changes these bytes.
     */
    public void testLayoutOfAListOfStructs() throws IOException {
        DatasetField field = DatasetField.list(
            "l",
            true,
            DatasetField.struct("e", true, Map.of("a", DatasetField.value("a", DataType.LONG, false)))
        );
        BytesStreamOutput written = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(new PlanStreamOutput(written, null), field);

        BytesStreamOutput expected = new BytesStreamOutput();
        PlanStreamOutput out = new PlanStreamOutput(expected, null);
        header(out, "l", DataType.UNSUPPORTED, true, 2, 1);
        header(out, DatasetField.ELEMENT_NAME, DataType.OBJECT, true, 1, 1);
        header(out, "a", DataType.LONG, false, 0, 0);
        assertArrayEquals(BytesReference.toBytes(expected.bytes()), BytesReference.toBytes(written.bytes()));
    }

    /** One byte for each kind, in this order: another node reads the same bytes. */
    public void testKindBytes() throws IOException {
        Map<DatasetField, Integer> kinds = Map.of(
            LONG_VALUE,
            0,
            DatasetField.struct("s", true, Map.of()),
            1,
            DatasetField.list("l", true, LONG_VALUE),
            2,
            DatasetField.map("m", true, LONG_VALUE, LONG_VALUE),
            3
        );
        for (Map.Entry<DatasetField, Integer> kind : kinds.entrySet()) {
            DatasetField field = kind.getKey();
            BytesStreamOutput upToTheKind = new BytesStreamOutput();
            PlanStreamOutput out = new PlanStreamOutput(upToTheKind, null);
            out.writeCachedString(field.name());
            field.dataType().writeTo(out);
            out.writeBoolean(field.nullable());
            BytesStreamOutput written = new BytesStreamOutput();
            DatasetFieldSerializer.writeField(new PlanStreamOutput(written, null), field);
            assertEquals(field.kind().toString(), (int) kind.getValue(), written.bytes().get(upToTheKind.size()));
        }
    }

    /** A stream is not trusted: a kind no field has, and children or a type that are not those of the kind, are refused. */
    public void testFieldThatIsNotOfItsKindIsRefused() throws IOException {
        DatasetField child = DatasetField.value("c", DataType.LONG, true);
        DatasetField element = child.withName(DatasetField.ELEMENT_NAME);
        DatasetField key = child.withName(DatasetField.KEY_NAME);
        DatasetField value = child.withName(DatasetField.VALUE_NAME);
        assertEquals("dataset field [f] has unknown kind [4]", refusal(4, DataType.UNSUPPORTED, List.of()));
        assertEquals("dataset field [f] of kind [0] and type [KEYWORD] has children [c]", refusal(0, DataType.KEYWORD, List.of(child)));
        assertEquals("dataset field [f] of kind [1] and type [KEYWORD] has children [c]", refusal(1, DataType.KEYWORD, List.of(child)));
        // A list without its element, with another child in its place, and with one beside it.
        assertEquals("dataset field [f] of kind [2] and type [UNSUPPORTED] has children []", refusal(2, DataType.UNSUPPORTED, List.of()));
        assertEquals(
            "dataset field [f] of kind [2] and type [UNSUPPORTED] has children [c]",
            refusal(2, DataType.UNSUPPORTED, List.of(child))
        );
        assertThat(
            refusal(2, DataType.UNSUPPORTED, List.of(element, child)),
            startsWith("dataset field [f] of kind [2] and type [UNSUPPORTED] has children [")
        );
        assertEquals(
            "dataset field [f] of kind [2] and type [KEYWORD] has children [" + DatasetField.ELEMENT_NAME + "]",
            refusal(2, DataType.KEYWORD, List.of(element))
        );
        // A map without its value, and with a child beside its key and value.
        assertEquals(
            "dataset field [f] of kind [3] and type [UNSUPPORTED] has children [" + DatasetField.KEY_NAME + "]",
            refusal(3, DataType.UNSUPPORTED, List.of(key))
        );
        assertThat(
            refusal(3, DataType.UNSUPPORTED, List.of(key, value, child)),
            startsWith("dataset field [f] of kind [3] and type [UNSUPPORTED] has children [")
        );
        // The same children without the extra one are a list and a map.
        assertEquals(
            DatasetField.list("f", true, child),
            DatasetFieldSerializer.readField(written(2, DataType.UNSUPPORTED, List.of(element)))
        );
        assertEquals(
            DatasetField.map("f", true, child, child),
            DatasetFieldSerializer.readField(written(3, DataType.UNSUPPORTED, List.of(key, value)))
        );
    }

    private static String refusal(int kind, DataType type, List<DatasetField> children) throws IOException {
        PlanStreamInput in = written(kind, type, children);
        return expectThrows(IOException.class, () -> DatasetFieldSerializer.readField(in)).getMessage();
    }

    /** A stream holding a field named {@code f} of this kind and type with these children, whether or not a writer would make it. */
    private static PlanStreamInput written(int kind, DataType type, List<DatasetField> children) throws IOException {
        BytesStreamOutput bytes = new BytesStreamOutput();
        PlanStreamOutput out = new PlanStreamOutput(bytes, null);
        header(out, "f", type, true, kind, children.size());
        for (DatasetField child : children) {
            DatasetFieldSerializer.writeField(out, child);
        }
        return planInput(bytes);
    }

    /** What a field writes before its children. */
    private static void header(PlanStreamOutput out, String name, DataType type, boolean nullable, int kind, int children)
        throws IOException {
        out.writeCachedString(name);
        type.writeTo(out);
        out.writeBoolean(nullable);
        out.writeByte((byte) kind);
        out.writeVInt(children);
    }

    /** Children are keyed by name, so a stream naming one twice is refused rather than read as the later of the two. */
    public void testRepeatedChildNameIsRefused() throws IOException {
        BytesStreamOutput bytes = new BytesStreamOutput();
        PlanStreamOutput out = new PlanStreamOutput(bytes, null);
        header(out, "s", DataType.OBJECT, true, 1, 2);
        DatasetFieldSerializer.writeField(out, DatasetField.value("n", DataType.LONG, true));
        DatasetFieldSerializer.writeField(out, DatasetField.value("n", DataType.KEYWORD, true));
        PlanStreamInput in = planInput(bytes);
        IOException e = expectThrows(IOException.class, () -> DatasetFieldSerializer.readField(in));
        assertEquals("dataset field has two children named [n]", e.getMessage());
    }

    /** A count larger than the bytes that follow is refused before anything is sized from it. */
    public void testChildCountPastTheStreamIsRefused() throws IOException {
        BytesStreamOutput bytes = new BytesStreamOutput();
        PlanStreamOutput out = new PlanStreamOutput(bytes, null);
        header(out, "s", DataType.OBJECT, true, 1, 1 << 20);
        DatasetFieldSerializer.writeField(out, DatasetField.value("a", DataType.KEYWORD, true));
        PlanStreamInput in = planInput(bytes);
        EOFException e = expectThrows(EOFException.class, () -> DatasetFieldSerializer.readField(in));
        // The refusal names the count, so it comes from the check on the count and not from running out of fields.
        assertThat(e.getMessage(), startsWith("tried to read: " + (1 << 20) + " bytes but only "));
    }

    /** Children nest as deep as inference describes and no deeper. */
    public void testChildDepthIsBounded() throws IOException {
        assertRoundTrip(nested(DatasetField.MAX_DEPTH));

        BytesStreamOutput bytes = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(new PlanStreamOutput(bytes, null), nested(DatasetField.MAX_DEPTH + 1));
        PlanStreamInput in = planInput(bytes);
        IOException e = expectThrows(IOException.class, () -> DatasetFieldSerializer.readField(in));
        assertEquals("dataset field children nest deeper than [" + DatasetField.MAX_DEPTH + "] levels", e.getMessage());
    }

    /** A field with {@code levels} levels of children below it, one child at each. */
    private static DatasetField nested(int levels) {
        DatasetField field = DatasetField.value("leaf", DataType.KEYWORD, true);
        for (int i = 0; i < levels; i++) {
            field = DatasetField.struct("level" + i, true, Map.of(field.name(), field));
        }
        return field;
    }

    /**
     * {@code field} with random children, two levels deep at most, so a test drawing several of these
     * covers recursion as well as a single level.
     */
    public static DatasetField randomWithChildren(DatasetField field) {
        return listOfStructs(field.name(), field.nullable(), randomChildren(2));
    }

    /** Fields of {@code fields}, some given random children. */
    public static List<DatasetField> randomlyWithChildren(List<DatasetField> fields) {
        List<DatasetField> result = new ArrayList<>(fields.size());
        for (DatasetField field : fields) {
            result.add(randomBoolean() ? randomWithChildren(field) : field);
        }
        return result;
    }

    /** Fields of {@code fields} with their children dropped: what a node predating children reads. */
    public static List<DatasetField> withoutChildren(List<DatasetField> fields) {
        return fields.stream().map(f -> DatasetField.value(f.name(), f.dataType(), f.nullable())).toList();
    }

    private static Map<String, DatasetField> randomChildren(int depth) {
        int count = between(1, 3);
        Map<String, DatasetField> children = new HashMap<>();
        for (int i = 0; i < count; i++) {
            String name = "c" + i + randomAlphaOfLength(3);
            if (depth > 1 && randomBoolean()) {
                children.put(name, switch (between(0, 3)) {
                    case 0 -> listOfStructs(name, randomBoolean(), randomChildren(depth - 1));
                    case 1 -> DatasetField.struct(name, randomBoolean(), randomChildren(depth - 1));
                    case 2 -> DatasetField.list(name, randomBoolean(), DatasetField.list("inner", true, LONG_VALUE));
                    case 3 -> DatasetField.map(
                        name,
                        randomBoolean(),
                        LONG_VALUE,
                        DatasetField.struct("s", true, randomChildren(depth - 1))
                    );
                    default -> throw new AssertionError();
                });
            } else {
                children.put(name, DatasetField.value(name, randomFrom(DataType.KEYWORD, DataType.LONG, DataType.DOUBLE), randomBoolean()));
            }
        }
        return children;
    }
}
