/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DatasetFieldSerializerTests extends ESTestCase {

    private static DatasetField listOfStructs(String name, boolean nullable, Map<String, DatasetField> fields) {
        return DatasetField.list(name, nullable, DatasetField.struct("element", true, fields));
    }

    public void testNoChildren() throws IOException {
        assertRoundTrip(DatasetField.value("id", DataType.LONG, false));
    }

    public void testOneLevel() throws IOException {
        DatasetField items = listOfStructs(
            "items",
            true,
            Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "qty", DatasetField.value("qty", DataType.LONG, false))
        );
        assertRoundTrip(items);
    }

    public void testTwoLevels() throws IOException {
        DatasetField dims = listOfStructs(
            "dims",
            true,
            Map.of("w", DatasetField.value("w", DataType.DOUBLE, true), "h", DatasetField.value("h", DataType.DOUBLE, false))
        );
        DatasetField items = listOfStructs("items", false, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "dims", dims));
        assertRoundTrip(items);
    }

    /** A field read back carries exactly the written children, and the stream is consumed to its end. */
    private static void assertRoundTrip(DatasetField field) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        DatasetFieldSerializer.writeChildren(out, field);
        StreamInput in = out.bytes().streamInput();
        Map<String, DatasetField> children = DatasetFieldSerializer.readChildren(in);
        assertEquals(field.children(), children);
        assertEquals(-1, in.read());
    }

    /** A count larger than the bytes that follow is refused before anything is sized from it. */
    public void testChildCountPastTheStreamIsRefused() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeVInt(1 << 20);
        DatasetFieldSerializer.writeField(out, DatasetField.value("a", DataType.KEYWORD, true), true);
        StreamInput in = out.bytes().streamInput();
        int left = in.available() - 3;
        EOFException e = expectThrows(EOFException.class, () -> DatasetFieldSerializer.readChildren(in));
        // The refusal names the count, so it comes from the check on the count and not from running out of fields.
        assertEquals("tried to read: " + (1 << 20) + " bytes but only " + left + " remaining", e.getMessage());
    }

    /** Children nest as deep as the bound and no deeper. */
    public void testChildDepthIsBounded() throws IOException {
        assertRoundTrip(nested(DatasetFieldSerializer.MAX_CHILD_DEPTH));

        String refusal = "dataset field children nest deeper than [" + DatasetFieldSerializer.MAX_CHILD_DEPTH + "] levels";
        DatasetField tooDeep = nested(DatasetFieldSerializer.MAX_CHILD_DEPTH + 1);
        // The writer refuses it, so a schema this deep fails where it was built and not on every node it is sent to.
        IOException onWrite = expectThrows(IOException.class, () -> DatasetFieldSerializer.writeChildren(new BytesStreamOutput(), tooDeep));
        assertEquals(refusal, onWrite.getMessage());

        BytesStreamOutput out = new BytesStreamOutput();
        writeUnchecked(out, tooDeep);
        StreamInput in = out.bytes().streamInput();
        IOException onRead = expectThrows(IOException.class, () -> DatasetFieldSerializer.readChildren(in));
        assertEquals(refusal, onRead.getMessage());
    }

    /** Writes {@code field}'s children as the serializer does, without its depth check, for a stream no writer produces. */
    private static void writeUnchecked(BytesStreamOutput out, DatasetField field) throws IOException {
        out.writeVInt(field.children().size());
        for (DatasetField child : field.children().values()) {
            out.writeString(child.name());
            out.writeString(child.dataType().typeName());
            out.writeBoolean(child.nullable());
            out.writeByte((byte) child.kind().ordinal());
            writeUnchecked(out, child);
        }
    }

    /** A type the peer's version does not know is refused by the writer, as {@link DataType#writeTo} refuses it. */
    public void testTypeUnknownToThePeerIsRefusedOnWrite() throws IOException {
        TransportVersion old = TransportVersion.minimumCompatible();
        DataType unknownToOld = null;
        for (DataType type : DataType.values()) {
            if (type.supportedVersion().supportedOn(old, Build.current().isSnapshot()) == false) {
                unknownToOld = type;
                break;
            }
        }
        assumeTrue("needs a data type the oldest compatible version does not know", unknownToOld != null);
        DatasetField field = DatasetField.value("f", unknownToOld, true);
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(old);
        QlIllegalArgumentException e = expectThrows(
            QlIllegalArgumentException.class,
            () -> DatasetFieldSerializer.writeField(out, field, false)
        );
        assertEquals("remote node at version [" + old + "] doesn't understand data type [" + unknownToOld + "]", e.getMessage());
    }

    /**
     * Past the depth limit a count of children is refused as it is read, before the collection read sizes anything from
     * it: with the stream cut right after that count, the refusal is still the depth one, not the end of the stream.
     */
    public void testChildCountPastTheDepthLimitIsRefusedBeforeAnythingIsSized() throws IOException {
        BytesStreamOutput leaf = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(leaf, DatasetField.value("leaf", DataType.KEYWORD, true), true);
        BytesStreamOutput out = new BytesStreamOutput();
        writeUnchecked(out, nested(DatasetFieldSerializer.MAX_CHILD_DEPTH + 1));
        StreamInput in = out.bytes().slice(0, out.size() - leaf.size()).streamInput();
        IOException e = expectThrows(IOException.class, () -> DatasetFieldSerializer.readChildren(in));
        assertEquals("dataset field children nest deeper than [" + DatasetFieldSerializer.MAX_CHILD_DEPTH + "] levels", e.getMessage());
    }

    /** A kind is one byte, in this order: an older or newer node reads the same bytes. */
    public void testKindBytes() throws IOException {
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        Map<DatasetField, Integer> kinds = Map.of(
            value,
            0,
            DatasetField.struct("s", true, Map.of()),
            1,
            DatasetField.list("l", true, value),
            2,
            DatasetField.map("m", true, value, value),
            3
        );
        for (Map.Entry<DatasetField, Integer> kind : kinds.entrySet()) {
            DatasetField field = kind.getKey();
            BytesStreamOutput prefix = new BytesStreamOutput();
            prefix.writeString(field.name());
            prefix.writeString(field.dataType().typeName());
            prefix.writeBoolean(field.nullable());
            BytesStreamOutput out = new BytesStreamOutput();
            DatasetFieldSerializer.writeField(out, field, true);
            assertEquals(field.kind().toString(), (int) kind.getValue(), out.bytes().get(prefix.size()));
            assertEquals(field, DatasetFieldSerializer.readField(out.bytes().streamInput(), true));
        }
    }

    /** A stream is not trusted: a kind no field has, and children that are not those of the kind, are refused. */
    public void testFieldThatIsNotOfItsKindIsRefused() throws IOException {
        DatasetField child = DatasetField.value("c", DataType.LONG, true);
        assertEquals("dataset field [f] has unknown kind [4]", refusal((byte) 4, DataType.UNSUPPORTED, List.of()));
        assertEquals(
            "dataset field [f] of kind [0] and type [KEYWORD] has children [c]",
            refusal((byte) 0, DataType.KEYWORD, List.of(child))
        );
        assertEquals(
            "dataset field [f] of kind [1] and type [KEYWORD] has children [c]",
            refusal((byte) 1, DataType.KEYWORD, List.of(child))
        );
        assertEquals(
            "dataset field [f] of kind [2] and type [UNSUPPORTED] has children [c]",
            refusal((byte) 2, DataType.UNSUPPORTED, List.of(child))
        );
        assertEquals(
            "dataset field [f] of kind [2] and type [UNSUPPORTED] has children []",
            refusal((byte) 2, DataType.UNSUPPORTED, List.of())
        );
        assertEquals(
            "dataset field [f] of kind [3] and type [UNSUPPORTED] has children [" + DatasetField.KEY_NAME + "]",
            refusal((byte) 3, DataType.UNSUPPORTED, List.of(child.withName(DatasetField.KEY_NAME)))
        );
        assertEquals(
            "dataset field [f] of kind [2] and type [KEYWORD] has children [" + DatasetField.ELEMENT_NAME + "]",
            refusal((byte) 2, DataType.KEYWORD, List.of(child.withName(DatasetField.ELEMENT_NAME)))
        );
    }

    private static String refusal(byte kind, DataType type, List<DatasetField> children) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeString("f");
        out.writeString(type.typeName());
        out.writeBoolean(true);
        out.writeByte(kind);
        out.writeVInt(children.size());
        for (DatasetField child : children) {
            DatasetFieldSerializer.writeField(out, child, true);
        }
        StreamInput in = out.bytes().streamInput();
        return expectThrows(IOException.class, () -> DatasetFieldSerializer.readField(in, true)).getMessage();
    }

    /** Children are keyed by name, so a stream naming one twice is refused rather than read as the later of the two. */
    public void testRepeatedChildNameIsRefused() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeVInt(2);
        DatasetFieldSerializer.writeField(out, DatasetField.value("n", DataType.LONG, true), true);
        DatasetFieldSerializer.writeField(out, DatasetField.value("n", DataType.KEYWORD, true), true);
        StreamInput in = out.bytes().streamInput();
        IOException e = expectThrows(IOException.class, () -> DatasetFieldSerializer.readChildren(in));
        assertEquals("dataset field has two children named [n]", e.getMessage());
    }

    /** A field with {@code levels} levels of children below it, one child at each. */
    private static DatasetField nested(int levels) {
        DatasetField field = DatasetField.value("leaf", DataType.KEYWORD, true);
        for (int i = 0; i < levels; i++) {
            field = DatasetField.struct("level" + i, true, Map.of(field.name(), field));
        }
        return field;
    }

    /** A field with children reads back whole when they are carried, and without them, from the same prefix, when not. */
    public void testFieldWithAndWithoutChildren() throws IOException {
        DatasetField field = randomWithChildren(DatasetField.value("f", DataType.KEYWORD, randomBoolean()));

        BytesStreamOutput with = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(with, field, true);
        StreamInput withIn = with.bytes().streamInput();
        assertEquals(field, DatasetFieldSerializer.readField(withIn, true));
        assertEquals(-1, withIn.read());

        BytesStreamOutput without = new BytesStreamOutput();
        DatasetFieldSerializer.writeField(without, field, false);
        StreamInput withoutIn = without.bytes().streamInput();
        // A peer that carries no structure reads the list as the one column it is to a query.
        assertEquals(DatasetField.value("f", DataType.UNSUPPORTED, field.nullable()), DatasetFieldSerializer.readField(withoutIn, false));
        assertEquals(-1, withoutIn.read());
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
                DatasetField value = DatasetField.value("v", DataType.LONG, true);
                children.put(name, switch (between(0, 3)) {
                    case 0 -> listOfStructs(name, randomBoolean(), randomChildren(depth - 1));
                    case 1 -> DatasetField.struct(name, randomBoolean(), randomChildren(depth - 1));
                    case 2 -> DatasetField.list(name, randomBoolean(), DatasetField.list("inner", true, value));
                    case 3 -> DatasetField.map(name, randomBoolean(), value, DatasetField.struct("s", true, randomChildren(depth - 1)));
                    default -> throw new AssertionError();
                });
            } else {
                children.put(name, DatasetField.value(name, randomFrom(DataType.KEYWORD, DataType.LONG, DataType.DOUBLE), randomBoolean()));
            }
        }
        return children;
    }
}
