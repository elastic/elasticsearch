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

    public void testNoChildren() throws IOException {
        assertRoundTrip(DatasetField.value("id", DataType.LONG, false));
    }

    public void testOneLevel() throws IOException {
        DatasetField items = DatasetField.listOfStructs(
            "items",
            true,
            Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "qty", DatasetField.value("qty", DataType.LONG, false))
        );
        assertRoundTrip(items);
    }

    public void testTwoLevels() throws IOException {
        DatasetField dims = DatasetField.listOfStructs(
            "dims",
            true,
            Map.of("w", DatasetField.value("w", DataType.DOUBLE, true), "h", DatasetField.value("h", DataType.DOUBLE, false))
        );
        DatasetField items = DatasetField.listOfStructs(
            "items",
            false,
            Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "dims", dims)
        );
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
            out.writeBoolean(child.repeated());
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

    /** A stream holding a field that is none of the things a field can be, here a value with children, is refused. */
    public void testFieldOfNoKnownShapeIsRefused() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeString("f");
        out.writeString(DataType.KEYWORD.typeName());
        out.writeBoolean(true);
        out.writeBoolean(false);
        out.writeVInt(1);
        DatasetFieldSerializer.writeField(out, DatasetField.value("c", DataType.LONG, true), true);
        StreamInput in = out.bytes().streamInput();
        IOException e = expectThrows(IOException.class, () -> DatasetFieldSerializer.readField(in, true));
        assertEquals(
            "dataset field [f] is not a field a schema can hold: field [f] of type [KEYWORD] has children, which only a struct or a "
                + "list of structs has",
            e.getMessage()
        );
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
        return DatasetField.listOfStructs(field.name(), field.nullable(), randomChildren(2));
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
                children.put(
                    name,
                    randomBoolean()
                        ? DatasetField.listOfStructs(name, randomBoolean(), randomChildren(depth - 1))
                        : DatasetField.struct(name, randomBoolean(), randomChildren(depth - 1))
                );
            } else {
                children.put(name, DatasetField.value(name, randomFrom(DataType.KEYWORD, DataType.LONG, DataType.DOUBLE), randomBoolean()));
            }
        }
        return children;
    }
}
