/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SliceTestUtils;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The payload of every column kind holds values for the present rows only, so a cursor reads the value of a row at the number of
 * present rows before it. These tests check that layout and that a sparse column reads the same however its cursor moves, sliced
 * or not, and after a serialization round trip.
 */
public class EscfDenseLayoutTests extends ESTestCase {

    public void testPayloadsHoldPresentRowsOnly() {
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsent();
            b.addLong(1);
            b.addAbsents(3);
            b.addLong(2);
            EscfColumnData data = b.finish(7);
            assertEquals(2, data.valueCount());
            assertEquals(2 * Long.BYTES, data.data().length());
        }
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsent();
            b.addDouble(1.5, utf8("1.50"));
            b.addAbsent();
            b.addDouble(2.5);
            EscfColumnData data = b.finish(4);
            assertEquals(2 * Long.BYTES, data.data().length());
            assertEquals("one spelling per value", 2, data.lexicalForms().docCount());
        }
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsents(2);
            b.addString(utf8("a"));
            b.addAbsent();
            b.addString(utf8("bc"));
            EscfColumnData data = b.finish(5);
            assertArrayEquals(new int[] { 0, 1, 3 }, data.offsets());
        }
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsent();
            b.addBoolean(true);
            b.addAbsent();
            b.addBoolean(false);
            b.addBoolean(true);
            EscfColumnData data = b.finish(5);
            assertTrue(data.values().get(0));
            assertFalse(data.values().get(1));
            assertTrue(data.values().get(2));
        }
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsent();
            b.addLong(7);
            b.addAbsent();
            b.addString(utf8("x"));
            b.addNull();
            EscfColumnData data = b.finish(5);
            assertEquals(EscfColumnKind.UNION, data.kind());
            assertEquals(3, data.typeVector().length);
            assertEquals(4, data.offsets().length);
        }
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addAbsent();
            b.addLongArray(new long[] { 1, 2 }, 2);
            b.addAbsents(2);
            b.addLongArray(new long[] { 3 }, 1);
            EscfColumnData data = b.finish(5);
            assertEquals(EscfColumnKind.ARRAY, data.kind());
            assertArrayEquals(new int[] { 0, 2, 3 }, data.offsets());
        }
    }

    public void testRandomSparseColumnsReadTheSame() {
        for (Kind kind : Kind.values()) {
            final int docCount = between(0, 300);
            final double absentChance = randomFrom(0.0, 0.1, 0.5, 0.9, 1.0);
            final String[] expected = new String[docCount];
            try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
                for (int r = 0; r < docCount; r++) {
                    expected[r] = randomDouble() < absentChance ? null : kind.add(b);
                    if (expected[r] == null) {
                        b.addAbsent();
                    }
                }
                final EscfColumnData data = b.finish(docCount);
                final EscfColumn column = EscfColumn.from(data);
                assertReads(kind + " column", column, expected);
                assertReadsSliced(kind + " column", column, expected);
                assertReads(kind + " column after a round trip", roundTrip(data, docCount), expected);
            }
        }
    }

    /** Reads {@code column} with every way of moving a cursor and checks each row against {@code expected}. */
    private static void assertReads(String description, EscfColumn column, String[] expected) {
        assertEquals(description, expected.length, column.docCount());
        final EscfColumnCursor rows = column.cursor();
        for (int r = 0; r < expected.length; r++) {
            assertTrue(rows.next());
            assertEquals(description + " row " + r, expected[r], render(rows));
        }
        assertFalse(rows.next());

        final EscfColumnCursor present = column.cursor();
        final List<Integer> presentRows = new ArrayList<>();
        while (present.nextPresent()) {
            presentRows.add(present.row());
            assertEquals(description + " present row " + present.row(), expected[present.row()], render(present));
        }
        assertEquals(description, presentRowsOf(expected), presentRows);

        final EscfColumnCursor jumping = column.cursor();
        for (int target = between(0, 3); target < expected.length; target += between(0, 10)) {
            assertTrue(jumping.advanceTo(target));
            assertEquals(description + " row " + target, expected[target], render(jumping));
            if (randomBoolean()) {
                final EscfColumnCursor copy = jumping.copy();
                final int ahead = Math.min(expected.length - 1, target + between(0, 20));
                assertTrue(copy.advanceTo(ahead));
                assertEquals(description + " copy at row " + ahead, expected[ahead], render(copy));
                assertEquals(description + " row " + target + " after copying", expected[target], render(jumping));
            }
        }
        assertFalse(jumping.advanceTo(expected.length));
    }

    /** Cuts {@code column} into consecutive slices at random boundaries and reads each. */
    private static void assertReadsSliced(String description, EscfColumn column, String[] expected) {
        int from = 0;
        while (from < expected.length) {
            final int to = Math.min(expected.length, from + between(0, 50));
            final EscfColumn slice = SliceTestUtils.slice(column, from, to);
            assertReads(description + " slice [" + from + ", " + to + ")", slice, Arrays.copyOfRange(expected, from, to));
            from = to;
        }
    }

    private static EscfColumn roundTrip(EscfColumnData data, int docCount) {
        final SourceSchema schema = new SourceSchema();
        schema.appendLeaf("f", 0);
        final BytesReference bytes = EscfBatchCodec.serialize(schema, docCount, new EscfColumnData[] { data });
        return EscfBatchCodec.parse(bytes, () -> {}).column(0);
    }

    private static List<Integer> presentRowsOf(String[] expected) {
        final List<Integer> rows = new ArrayList<>();
        for (int r = 0; r < expected.length; r++) {
            if (expected[r] != null) {
                rows.add(r);
            }
        }
        return rows;
    }

    /** The value of the row {@code rows} is on, rendered with its type, or {@code null} when the row is absent. */
    private static String render(EscfColumnCursor rows) {
        if (rows.isPresent() == false) {
            return null;
        }
        final byte type = rows.typeByte();
        return switch (type) {
            case SourceValueType.LONG -> "L" + rows.longValue();
            case SourceValueType.DOUBLE -> "D" + rows.stringValue().string();
            case SourceValueType.TRUE, SourceValueType.FALSE -> "B" + rows.booleanValue();
            case SourceValueType.STRING -> "S" + rows.stringValue().string();
            case SourceValueType.NULL -> "N";
            case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> "A" + elements(rows.arrayValue());
            default -> throw new AssertionError("unexpected type " + SourceValueType.name(type));
        };
    }

    private static List<Long> elements(ArrayReader array) {
        final List<Long> elements = new ArrayList<>();
        while (array.next()) {
            elements.add(array.longValue());
        }
        return elements;
    }

    private static XContentString.UTF8Bytes utf8(String s) {
        return new XContentString.UTF8Bytes(s.getBytes(StandardCharsets.UTF_8));
    }

    /** A column kind, which adds a random value of its kind to a builder and returns it rendered as {@link #render} would. */
    private enum Kind {
        LONG {
            @Override
            String add(EscfColumnBuilder b) {
                final long value = randomLong();
                b.addLong(value);
                return "L" + value;
            }
        },
        DOUBLE_WITH_SPELLINGS {
            @Override
            String add(EscfColumnBuilder b) {
                final double value = randomIntBetween(-1000, 1000) / 4.0;
                if (randomBoolean()) {
                    final String spelling = value + "0";
                    b.addDouble(value, utf8(spelling));
                    return "D" + spelling;
                }
                b.addDouble(value);
                return "D" + value;
            }
        },
        BOOL {
            @Override
            String add(EscfColumnBuilder b) {
                final boolean value = randomBoolean();
                b.addBoolean(value);
                return "B" + value;
            }
        },
        STRING {
            @Override
            String add(EscfColumnBuilder b) {
                final String value = randomAlphaOfLengthBetween(0, 10);
                b.addString(utf8(value));
                return "S" + value;
            }
        },
        UNION {
            @Override
            String add(EscfColumnBuilder b) {
                switch (between(0, 3)) {
                    case 0 -> {
                        final long value = randomLong();
                        b.addLong(value);
                        return "L" + value;
                    }
                    case 1 -> {
                        final String value = randomAlphaOfLengthBetween(0, 10);
                        b.addString(utf8(value));
                        return "S" + value;
                    }
                    case 2 -> {
                        b.addNull();
                        return "N";
                    }
                    case 3 -> {
                        final boolean value = randomBoolean();
                        b.addBoolean(value);
                        return "B" + value;
                    }
                    default -> throw new AssertionError();
                }
            }
        },
        ARRAY {
            @Override
            String add(EscfColumnBuilder b) {
                final long[] values = new long[between(1, 4)];
                for (int i = 0; i < values.length; i++) {
                    values[i] = randomLong();
                }
                b.addLongArray(values, values.length);
                final List<Long> elements = new ArrayList<>();
                for (long value : values) {
                    elements.add(value);
                }
                return "A" + elements;
            }
        };

        abstract String add(EscfColumnBuilder b);
    }
}
