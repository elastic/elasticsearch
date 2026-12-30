/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.sourcebatch.SliceTestUtils.slice;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * Unit tests for {@link EscfColumnBuilder}, covering both {@link CollisionPolicy}s: the
 * {@link CollisionPolicy#SPLIT} append surface (kind selection, the lazily-allocated validity/absent
 * bitset, scalar&rarr;union promotion), the {@link CollisionPolicy#MERGE} positional surface
 * (scalar&harr;array promotion), the columnar&rarr;union rewrite, and hints. Scalar/union behavior that
 * involves no scalar&harr;array collision is identical under either policy and runs under both.
 */
public class EscfColumnBuilderTests extends ESTestCase {

    public void testBooleanArraysHaveOneBitPerElement() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            try (EscfColumnBuilder b = new EscfColumnBuilder(policy)) {
                b.addAbsent();
                b.addArray(SourceValueType.UNION_ARRAY, new byte[0]);
                b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.TRUE, SourceValueType.FALSE });
                b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.FALSE, SourceValueType.FALSE });
                b.repeatLastRow(40);
                try (EscfColumnData data = b.finish(44)) {
                    assertEquals(EscfColumnKind.ARRAY, data.kind());
                    assertEquals(EscfColumnKind.BOOL, data.child().kind());
                    assertEquals(84, data.child().docCount());
                    assertNull(data.child().validity());
                    assertNull(data.child().data());
                    EscfColumn col = EscfColumn.from(data);
                    assertEquals(policy != CollisionPolicy.MERGE, col.isAbsent(0));
                    assertBooleans(col, 1);
                    assertBooleans(col, 2, true, false);
                    assertBooleans(col, 43, false, false);
                }
            }
        }
    }

    public void testRepeatedBooleanValuesPromoteTheSameRow() {
        for (CollisionPolicy policy : List.of(CollisionPolicy.MERGE, CollisionPolicy.MERGE_PRESERVE_ABSENTS)) {
            try (EscfColumnBuilder b = new EscfColumnBuilder(policy)) {
                b.setBoolean(0, true);
                b.setBoolean(2, false);
                b.setBoolean(2, true);
                b.setBoolean(3, false);
                try (EscfColumnData data = b.finish(4)) {
                    assertArrayEquals(new int[] { 0, 1, 1, 3, 4 }, data.offsets());
                    EscfColumn col = EscfColumn.from(data);
                    assertBooleans(col, 0, true);
                    assertEquals(policy == CollisionPolicy.MERGE_PRESERVE_ABSENTS, col.isAbsent(1));
                    assertBooleans(col, 2, false, true);
                    assertBooleans(col, 3, false);
                }
            }
        }
    }

    public void testBooleanArrayFallbackPreservesTags() {
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.FALSE, SourceValueType.TRUE });
            b.addAbsent();
            b.beginArray(2);
            b.appendBoolean(true);
            b.appendLong(42);
            b.appendBoolean(false);
            b.endArray();
            try (EscfColumnData data = b.finish(3)) {
                EscfColumn col = EscfColumn.from(data);
                assertEquals(EscfColumnKind.UNION, col.kind());
                assertBooleans(col, 0, false, true);
                assertTrue(col.isAbsent(1));
                ArrayReader mixed = col.getArrayValue(2);
                assertTrue(mixed.next());
                assertTrue(mixed.booleanValue());
                assertTrue(mixed.next());
                assertEquals(42L, mixed.longValue());
                assertTrue(mixed.next());
                assertFalse(mixed.booleanValue());
                assertFalse(mixed.next());
            }
        }
    }

    /** A boolean promotes the array to a union. Preserve double spellings in both completed rows and the open row. */
    public void testBooleanAfterSpelledDoublePreservesSpellings() {
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.beginArray(0);
            b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(1.9), bytesRef("1.90"));
            b.endArray();
            b.beginArray(1);
            b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(2.5), bytesRef("2.50"));
            b.appendBoolean(false);
            b.endArray();
            try (EscfColumnData data = b.finish(2)) {
                EscfColumn col = EscfColumn.from(data);
                assertEquals(EscfColumnKind.UNION, col.kind());
                assertEquals(List.of("1.90"), arrayTexts(col, 0));
                assertEquals(List.of(SourceValueType.DOUBLE_TEXT, SourceValueType.FALSE), arrayTypes(col, 1));
                ArrayReader mixed = col.getArrayValue(1);
                assertTrue(mixed.next());
                assertEquals("2.50", mixed.textValue().string());
            }
        }
    }

    public void testDiscardRepeatedBooleanArrayClearsItsBits() {
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
            b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.TRUE, SourceValueType.FALSE });
            b.repeatLastRow(33);
            b.discardRow(33);
            b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.FALSE, SourceValueType.TRUE });
            try (EscfColumnData data = b.finish(34)) {
                assertEquals(EscfColumnKind.BOOL, data.child().kind());
                EscfColumnData child = data.child();
                BytesReference encoded = EscfBatchCodec.encodeArrayChild(child);
                assertEquals(1 + 2 * Long.BYTES, encoded.length());
                expectThrows(
                    IllegalStateException.class,
                    () -> EscfBatchCodec.decodeArrayChild(encoded, 0, encoded.length() - 1, child.docCount())
                );
                EscfColumn decoded = EscfColumn.from(EscfBatchCodec.decodeArrayChild(encoded, 0, encoded.length(), child.docCount()));
                for (int i = 0; i < 66; i++) {
                    assertEquals(i % 2 == 0, decoded.getBooleanValue(i));
                }
                assertFalse(decoded.getBooleanValue(66));
                assertTrue(decoded.getBooleanValue(67));
            }
        }
    }

    public void testBooleanScalarAndArrayStayDistinctUnderSplit() {
        for (boolean scalarFirst : new boolean[] { true, false }) {
            try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT)) {
                if (scalarFirst) {
                    b.addBoolean(true);
                }
                b.addArray(SourceValueType.UNION_ARRAY, new byte[] { SourceValueType.FALSE });
                if (scalarFirst == false) {
                    b.addBoolean(true);
                }
                try (EscfColumnData data = b.finish(2)) {
                    assertEquals(EscfColumnKind.UNION, data.kind());
                    EscfColumn column = EscfColumn.from(data);
                    assertTrue(column.getBooleanValue(scalarFirst ? 0 : 1));
                    assertBooleans(column, scalarFirst ? 1 : 0, false);
                }
            }
        }
    }

    private static void assertBooleans(EscfColumn column, int row, boolean... expected) {
        ArrayReader reader = column.getArrayValue(row);
        for (boolean value : expected) {
            assertTrue(reader.next());
            assertEquals(value ? SourceValueType.TRUE : SourceValueType.FALSE, reader.type());
            assertEquals(value, reader.booleanValue());
        }
        assertFalse(reader.next());
    }

    public void testLongKindSelectionAndValues() {
        EscfColumnBuilder b = builder();
        b.addLong(1);
        b.addLong(2);
        b.addLong(3);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertNull("dense column has no validity bitset", data.validity());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(1L, col.getLongValue(0));
        assertEquals(2L, col.getLongValue(1));
        assertEquals(3L, col.getLongValue(2));
        assertEquals(SourceValueType.LONG, col.getTypeByte(0));
    }

    public void testValidityBitsetOnlyWhenAbsent() {
        EscfColumnBuilder b = builder();
        b.addLong(10);
        b.addAbsent();
        b.addLong(30);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertNotNull("a column with an absent row carries a validity bitset", data.validity());
        EscfColumn col = EscfColumn.from(data);
        assertFalse(col.isAbsent(0));
        assertTrue(col.isAbsent(1));
        assertFalse(col.isAbsent(2));
        assertEquals(10L, col.getLongValue(0));
        assertEquals(30L, col.getLongValue(2));
    }

    public void testStringKind() {
        EscfColumnBuilder b = builder();
        b.addString(utf8("alpha"));
        b.addString(utf8("gamma"));
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.STRING, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals("alpha", col.getStringValue(0).string());
        assertEquals("gamma", col.getStringValue(1).string());
    }

    public void testUtf8ValueStringKind() {
        EscfColumnBuilder b = builder();
        b.addUtf8String(utf8Value("alpha"));
        b.addAbsent();
        b.addUtf8String(utf8Value(""));
        b.addUtf8String(utf8Value("gamma"));
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.STRING, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals("alpha", col.getStringValue(0).string());
        assertTrue(col.isAbsent(1));
        assertEquals("", col.getStringValue(2).string());
        assertEquals("gamma", col.getStringValue(3).string());
    }

    /** Enough strings to fill several stream pages, so that some of them do not fit in the page they start in. */
    public void testUtf8ValueStringsAcrossPages() {
        EscfColumnBuilder b = builder();
        List<String> expected = new ArrayList<>();
        int totalBytes = 0;
        while (totalBytes < 5 * PageCacheRecycler.BYTE_PAGE_SIZE) {
            String value = randomRealisticUnicodeOfLengthBetween(0, 3000);
            expected.add(value);
            totalBytes += value.getBytes(StandardCharsets.UTF_8).length;
            b.addUtf8String(utf8Value(value));
        }
        EscfColumnData data = b.finish(expected.size());
        assertEquals(EscfColumnKind.STRING, data.kind());
        EscfColumn col = EscfColumn.from(data);
        for (int i = 0; i < expected.size(); i++) {
            assertEquals("row " + i, expected.get(i), col.getStringValue(i).string());
        }
    }

    /**
     * A value larger than a page always goes through the scratch buffer. Written as raw bytes, the same value leaves the
     * same pages and offsets but no scratch buffer, so the difference in memory is the scratch buffer alone.
     */
    public void testRamBytesUsedCountsStringScratch() {
        String value = randomAlphaOfLength(2 * PageCacheRecycler.BYTE_PAGE_SIZE);
        try (EscfColumnBuilder viaScratch = builder(); EscfColumnBuilder direct = builder()) {
            viaScratch.addUtf8String(utf8Value(value));
            direct.addString(utf8(value));
            assertThat(viaScratch.ramBytesUsed() - direct.ramBytesUsed(), greaterThanOrEqualTo((long) value.length()));
        }
    }

    /** The same packed array with and without spellings leaves the same child pages and offsets, so the difference is the sidecar. */
    public void testRamBytesUsedCountsArraySpellings() {
        byte[] packed = packedDoubles(1.5, 2.5);
        try (EscfColumnBuilder spelled = builder(); EscfColumnBuilder plain = builder()) {
            spelled.addArray(SourceValueType.FIXED_ARRAY, packed, new XContentString.UTF8Bytes[] { utf8("1.50"), utf8("2.50") });
            plain.addArray(SourceValueType.FIXED_ARRAY, packed);
            assertThat(spelled.ramBytesUsed() - plain.ramBytesUsed(), greaterThanOrEqualTo((long) "1.502.50".length()));
        }
    }

    /**
     * A union keeps a spelling in the row's own bytes, so the union's pages count it. The spellings here fill whole pages, so the
     * spelled union holds that many more pages than the plain one.
     */
    public void testRamBytesUsedCountsUnionSpellings() {
        XContentString.UTF8Bytes spelling = utf8("1.50");
        int doubles = PageCacheRecycler.BYTE_PAGE_SIZE;
        try (EscfColumnBuilder spelled = builder(); EscfColumnBuilder plain = builder()) {
            spelled.addString(utf8("x"));
            plain.addString(utf8("x"));
            for (int i = 0; i < doubles; i++) {
                spelled.addDouble(1.5, spelling);
                plain.addDouble(1.5);
            }
            assertThat(spelled.ramBytesUsed() - plain.ramBytesUsed(), greaterThanOrEqualTo((long) doubles * spelling.length()));
            EscfColumn col = EscfColumn.from(spelled.finish(doubles + 1));
            assertEquals(EscfColumnKind.UNION, col.kind());
            assertEquals(SourceValueType.DOUBLE_TEXT, col.getTypeByte(1));
        }
    }

    public void testUtf8ValuePromotesToUnion() {
        EscfColumnBuilder b = builder();
        b.addLong(7);
        b.addUtf8String(utf8Value("text"));
        b.addDouble(2.5);
        b.addUtf8String(utf8Value("more"));
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(7L, col.getLongValue(0));
        assertEquals(SourceValueType.STRING, col.getTypeByte(1));
        assertEquals("text", col.getStringValue(1).string());
        assertEquals(2.5, col.getDoubleValue(2), 0.0);
        assertEquals(SourceValueType.STRING, col.getTypeByte(3));
        assertEquals("more", col.getStringValue(3).string());
    }

    /** A string row discarded with {@link EscfColumnBuilder#discardRow} leaves the column as if it had never been written. */
    public void testDiscardRowUndoesUtf8String() {
        assertDiscardRowUndoes(EscfColumnBuilderTests::randomUtf8StringRow, () -> randomRowWriter(0));
    }

    /** A string array row discarded with {@link EscfColumnBuilder#discardRow} leaves the column as if it had never been written. */
    public void testDiscardRowUndoesUtf8StringArray() {
        assertDiscardRowUndoes(EscfColumnBuilderTests::randomUtf8StringArrayRow, () -> randomRowWriter(0));
    }

    public void testDiscardRowUndoesLong() {
        assertDiscardRowUndoes(() -> randomRowWriter(0), EscfColumnBuilderTests::randomUtf8StringRow);
    }

    /** Some doubles carry a spelling, so a discarded row may extend the spellings sidecar, or be the one that creates it. */
    public void testDiscardRowUndoesDouble() {
        assertDiscardRowUndoes(EscfColumnBuilderTests::randomDoubleRow, EscfColumnBuilderTests::randomUtf8StringRow);
    }

    /** Only a {@code true} sets a bit, so each value gets its own run. */
    public void testDiscardRowUndoesBoolean() {
        for (boolean value : new boolean[] { true, false }) {
            assertDiscardRowUndoes(() -> (b, row) -> b.addBoolean(value), () -> randomRowWriter(0));
        }
    }

    public void testDiscardRowUndoesLongArray() {
        assertDiscardRowUndoes(() -> randomRowWriter(4), EscfColumnBuilderTests::randomUtf8StringRow);
    }

    /**
     * A double column without spellings gets its spellings sidecar from the first spelled value; discarding that row leaves no
     * sidecar behind, whether or not a later row creates one again.
     */
    public void testDiscardRowUndoesSpelledDoubleThatCreatesSpellings() {
        for (boolean laterSpelling : new boolean[] { false, true }) {
            try (EscfColumnBuilder expected = builder(); EscfColumnBuilder actual = builder()) {
                int rows = between(1, 20);
                for (int r = 0; r < rows; r++) {
                    double value = randomDouble();
                    expected.addDouble(value);
                    actual.addDouble(value);
                }
                actual.addDouble(1.5, utf8("1.50"));
                actual.discardRow(rows);
                XContentString.UTF8Bytes spelling = laterSpelling ? utf8("2.50") : null;
                expected.addDouble(2.5, spelling);
                actual.addDouble(2.5, spelling);
                assertSameColumnData("later spelling " + laterSpelling, expected.finish(rows + 1), actual.finish(rows + 1));
            }
        }
    }

    /** Some elements carry a spelling, so a discarded row may extend the spellings sidecar, or be the one that creates it. */
    public void testDiscardRowUndoesDoubleArray() {
        assertDiscardRowUndoes(EscfColumnBuilderTests::randomDoubleArrayRow, EscfColumnBuilderTests::randomUtf8StringRow);
    }

    /**
     * A double array column without spellings gets its spellings sidecar from the first spelled element; discarding that row
     * leaves no sidecar behind, whether or not a later row creates one again.
     */
    public void testDiscardRowUndoesSpelledDoubleArrayThatCreatesSpellings() {
        for (boolean laterSpelling : new boolean[] { false, true }) {
            try (EscfColumnBuilder expected = builder(); EscfColumnBuilder actual = builder()) {
                int rows = between(1, 20);
                for (int r = 0; r < rows; r++) {
                    byte[] packed = packedDoubles(randomDouble(), randomDouble());
                    expected.addArray(SourceValueType.FIXED_ARRAY, packed);
                    actual.addArray(SourceValueType.FIXED_ARRAY, packed);
                }

                // add a row to be immediately discarded
                // This represents a bad row
                actual.addArray(
                    SourceValueType.FIXED_ARRAY,
                    packedDoubles(1.5, 2.5),
                    new XContentString.UTF8Bytes[] { utf8("1.50"), null }
                );
                // Discard the bad row from actual
                actual.discardRow(rows);

                // Optionally, add another spelling
                XContentString.UTF8Bytes[] spellings = laterSpelling ? new XContentString.UTF8Bytes[] { null, utf8("3.50") } : null;
                byte[] packed = packedDoubles(2.5, 3.5);
                expected.addArray(SourceValueType.FIXED_ARRAY, packed, spellings);
                actual.addArray(SourceValueType.FIXED_ARRAY, packed, spellings);
                assertSameColumnData("later spelling " + laterSpelling, expected.finish(rows + 1), actual.finish(rows + 1));
            }
        }
    }

    /** Before its first value a column only counts its absent rows. */
    public void testDiscardRowUndoesAbsentRowOfColumnWithoutValues() {
        try (EscfColumnBuilder expected = builder(); EscfColumnBuilder actual = builder()) {
            int rows = between(0, 20);
            expected.addAbsents(rows);
            actual.addAbsents(rows);
            actual.addAbsent();
            actual.discardRow(rows);
            RowWriter value = randomFrom(randomRowWriter(0), randomUtf8StringRow());
            value.write(expected, rows);
            value.write(actual, rows);
            assertSameColumnData("discarded absent row " + rows, expected.finish(rows + 1), actual.finish(rows + 1));
        }
    }

    /**
     * Writes the same rows to two builders, except for one row that only {@code actual} gets and then discards, and checks
     * that both finish identically. Runs for a column of the kind of {@code valueRows} and for a union (a row from
     * {@code otherKindRows} first), so that the discarded write never changes the kind, each with a value and with an absent
     * row as the discarded row. The row after the discarded one is absent, so that anything the discard leaves behind shows.
     */
    private static void assertDiscardRowUndoes(Supplier<RowWriter> valueRows, Supplier<RowWriter> otherKindRows) {
        for (boolean union : new boolean[] { false, true }) {
            for (boolean discardValue : new boolean[] { true, false }) {
                Supplier<RowWriter> otherRows = () -> switch (between(0, 2)) {
                    case 0 -> (b, row) -> b.addAbsent();
                    case 1 -> union ? otherKindRows.get() : valueRows.get();
                    default -> valueRows.get();
                };
                List<RowWriter> before = new ArrayList<>();
                if (union) {
                    before.add(otherKindRows.get());
                }
                before.add(valueRows.get());
                for (int i = between(0, 20); i > 0; i--) {
                    before.add(otherRows.get());
                }
                RowWriter discarded = discardValue ? valueRows.get() : (b, row) -> b.addAbsent();
                List<RowWriter> after = new ArrayList<>();
                after.add((b, row) -> b.addAbsent());
                for (int i = between(0, 20); i > 0; i--) {
                    after.add(otherRows.get());
                }
                try (EscfColumnBuilder expected = builder(); EscfColumnBuilder actual = builder()) {
                    int rows = 0;
                    for (RowWriter writer : before) {
                        writer.write(expected, rows);
                        writer.write(actual, rows);
                        rows++;
                    }
                    discarded.write(actual, rows);
                    actual.discardRow(rows);
                    for (RowWriter writer : after) {
                        writer.write(expected, rows);
                        writer.write(actual, rows);
                        rows++;
                    }
                    String description = (union ? "union, " : "") + (discardValue ? "discarded value at " : "discarded absent at ") + before
                        .size();
                    assertSameColumnData(description, expected.finish(rows), actual.finish(rows));
                }
            }
        }
    }

    private static RowWriter randomDoubleRow() {
        double value = randomDouble();
        // A spelling the canonical rendering does not produce, as the encoder stores one.
        XContentString.UTF8Bytes spelling = randomBoolean() ? utf8(Double.toString(value) + "0") : null;
        return (b, row) -> b.addDouble(value, spelling);
    }

    /** Sometimes long enough to cross stream pages. */
    private static String randomPageCrossingString() {
        return randomRealisticUnicodeOfLengthBetween(0, rarely() ? 3 * PageCacheRecycler.BYTE_PAGE_SIZE : 50);
    }

    private static RowWriter randomUtf8StringRow() {
        String value = randomPageCrossingString();
        return (b, row) -> b.addUtf8String(utf8Value(value));
    }

    /** A packed array of doubles, some with a spelling the canonical rendering does not produce, as the encoder stores one. */
    private static RowWriter randomDoubleArrayRow() {
        double[] values = new double[between(1, 4)];
        XContentString.UTF8Bytes[] spellings = new XContentString.UTF8Bytes[values.length];
        boolean spelled = false;
        for (int i = 0; i < values.length; i++) {
            values[i] = randomDouble();
            if (randomBoolean()) {
                spellings[i] = utf8(Double.toString(values[i]) + "0");
                spelled = true;
            }
        }
        byte[] packed = packedDoubles(values);
        XContentString.UTF8Bytes[] forms = spelled ? spellings : null;
        return (b, row) -> b.addArray(SourceValueType.FIXED_ARRAY, packed, forms);
    }

    private static RowWriter randomUtf8StringArrayRow() {
        String[] values = new String[between(1, 5)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomPageCrossingString();
        }
        return (b, row) -> {
            Utf8Value[] elements = new Utf8Value[values.length];
            for (int i = 0; i < values.length; i++) {
                elements[i] = utf8Value(values[i]);
            }
            b.addUtf8StringArray(elements);
        };
    }

    public void testUtf8ValueMergesIntoStringArrayColumn() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(0, bytesRef("x"));
        b.setString(0, bytesRef("y")); // second element for doc 0 → ARRAY
        b.addUtf8String(utf8Value("z"));
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(1, elemCount(data, 1));
        assertEquals("z", readArrayElem(data, 1, 0));
    }

    public void testBoolKind() {
        EscfColumnBuilder b = builder();
        b.addBoolean(true);
        b.addBoolean(false);
        b.addBoolean(true);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.BOOL, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.getBooleanValue(0));
        assertFalse(col.getBooleanValue(1));
        assertTrue(col.getBooleanValue(2));
        assertEquals(SourceValueType.TRUE, col.getTypeByte(0));
        assertEquals(SourceValueType.FALSE, col.getTypeByte(1));
    }

    public void testPromoteOnTypeConflictPreservesValues() {
        EscfColumnBuilder b = builder();
        b.addLong(7);
        b.addString(utf8("text"));
        b.addDouble(2.5);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.LONG, col.getTypeByte(0));
        assertEquals(7L, col.getLongValue(0));
        assertEquals(SourceValueType.STRING, col.getTypeByte(1));
        assertEquals("text", col.getStringValue(1).string());
        assertEquals(SourceValueType.DOUBLE, col.getTypeByte(2));
        assertEquals(2.5, col.getDoubleValue(2), 0.0);
    }

    public void testExplicitNullPromotesToUnion() {
        EscfColumnBuilder b = builder();
        b.addLong(1);
        b.addNull();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(1L, col.getLongValue(0));
        assertTrue(col.isNull(1));
        assertEquals(SourceValueType.NULL, col.getTypeByte(1));
    }

    public void testAllAbsentFinishesAsLong() {
        EscfColumnBuilder b = builder();
        b.addAbsent();
        b.addAbsent();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.LONG, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.isAbsent(0));
        assertTrue(col.isAbsent(1));
        assertEquals(SourceValueType.ABSENT, col.getTypeByte(0));
        assertFalse(col.hasPresentDoc());
    }

    public void testHasPresentDoc() {
        EscfColumnBuilder dense = builder();
        dense.addBoolean(true);
        dense.addBoolean(false);
        assertTrue(EscfColumn.from(dense.finish(2)).hasPresentDoc());

        int docCount = between(2, 200);
        int presentDoc = between(0, docCount - 1);
        EscfColumnBuilder sparse = builder();
        for (int doc = 0; doc < docCount; doc++) {
            if (doc == presentDoc) {
                sparse.addLong(doc);
            } else {
                sparse.addAbsent();
            }
        }
        EscfColumn sparseColumn = EscfColumn.from(sparse.finish(docCount));
        assertFalse(sparseColumn.isDense());
        assertTrue(sparseColumn.hasPresentDoc());
        // a window that does not contain the present document
        if (presentDoc > 0) {
            assertFalse(slice(sparseColumn, 0, presentDoc).hasPresentDoc());
        }

        assertFalse(EscfColumn.from(builder().finish(0)).hasPresentDoc());
    }

    public void testDenseColumnKeepsNullValidity() {
        EscfColumnBuilder b = builder();
        b.addLong(1);
        b.addLong(2);
        b.addLong(3);
        EscfColumnData data = b.finish(3);
        assertNull("dense column must have null validity (all-present shortcut)", data.validity());

        EscfColumn col = EscfColumn.from(data);
        assertNull("after from(), dense column still has null validity", col.validity);

        // Slice a dense column: the window must also be null.
        EscfColumn slice = slice(col, 1, 3);
        assertNull("slicing a dense column produces a null validity", slice.validity);

        // Round-trip through codec; the validity stays null.
        EscfColumnData sliceData = slice.toColumnData();
        assertNull("dense column data after toColumnData() has null validity", sliceData.validity());
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertNull("reparsed dense column has null validity", reparsed.validity);
    }

    public void testValidityBitsetBackfillOnFirstAbsent() {
        // Pattern: 3 present, 1 absent, 1 present.
        EscfColumnBuilder b = builder();
        b.addLong(10);
        b.addLong(20);
        b.addLong(30);
        b.addAbsent();
        b.addLong(50);
        EscfColumnData data = b.finish(5);

        assertNotNull("validity must be set once an absent appears", data.validity());
        // Under Arrow validity, bit set = present.
        assertTrue("doc 0 (present before absent) must have its bit set", data.validity().get(0));
        assertTrue("doc 1 (present before absent) must have its bit set", data.validity().get(1));
        assertTrue("doc 2 (present before absent) must have its bit set", data.validity().get(2));
        assertFalse("doc 3 (absent) must have its bit clear", data.validity().get(3));
        assertTrue("doc 4 (present after absent) must have its bit set", data.validity().get(4));

        // The column view must agree with the validity bitset.
        EscfColumn col = EscfColumn.from(data);
        assertFalse(col.isAbsent(0));
        assertFalse(col.isAbsent(1));
        assertFalse(col.isAbsent(2));
        assertTrue(col.isAbsent(3));
        assertFalse(col.isAbsent(4));
    }

    public void testTrailingAbsentRoundTrip() {
        EscfColumnBuilder b = builder();
        b.addLong(100);
        b.addLong(200);
        b.addAbsent(); // last doc
        EscfColumnData data = b.finish(3);

        assertNotNull(data.validity());
        assertTrue(data.validity().get(0));
        assertTrue(data.validity().get(1));
        assertFalse(data.validity().get(2));

        // Round-trip via EscfColumn.from (which calls windowValidity) and back to EscfColumnData.
        EscfColumn col = EscfColumn.from(data);
        assertFalse(col.isAbsent(0));
        assertFalse(col.isAbsent(1));
        assertTrue(col.isAbsent(2));

        EscfColumnData roundTripped = col.toColumnData();
        assertNotNull("trailing-absent column must keep a validity bitset", roundTripped.validity());
        EscfColumn reparsed = EscfColumn.from(roundTripped);
        assertFalse(reparsed.isAbsent(0));
        assertFalse(reparsed.isAbsent(1));
        assertTrue(reparsed.isAbsent(2));
    }

    public void testLongThenBooleanPromotesToUnion() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            EscfColumnBuilder b = new EscfColumnBuilder(policy);
            b.addLong(9);      // doc 0: "field": 9
            b.addBoolean(true); // doc 1: "field": true
            EscfColumnData data = b.finish(2);
            assertEquals("policy " + policy, EscfColumnKind.UNION, data.kind());
            EscfColumn col = EscfColumn.from(data);
            assertEquals(SourceValueType.LONG, col.getTypeByte(0));
            assertEquals(9L, col.getLongValue(0));
            assertEquals(SourceValueType.TRUE, col.getTypeByte(1));
            assertTrue(col.getBooleanValue(1));
        }
    }

    public void testBooleanThenLongPromotesToUnion() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            EscfColumnBuilder b = new EscfColumnBuilder(policy);
            b.addBoolean(false); // doc 0: "field": false
            b.addLong(9);        // doc 1: "field": 9
            EscfColumnData data = b.finish(2);
            assertEquals("policy " + policy, EscfColumnKind.UNION, data.kind());
            EscfColumn col = EscfColumn.from(data);
            assertEquals(SourceValueType.FALSE, col.getTypeByte(0));
            assertFalse(col.getBooleanValue(0));
            assertEquals(SourceValueType.LONG, col.getTypeByte(1));
            assertEquals(9L, col.getLongValue(1));
        }
    }

    // ── MERGE policy: positional surface, scalar↔array promotion ──

    public void testMergeStringsDenseAllPresent() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(0, bytesRef("a"));
        b.setString(1, bytesRef("b"));
        b.setString(2, bytesRef("c"));
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.STRING, data.kind());
        assertNull("dense column should have null validity", data.validity());
        assertEquals("a", readScalarString(data, 0));
        assertEquals("b", readScalarString(data, 1));
        assertEquals("c", readScalarString(data, 2));
    }

    public void testMergeStringsLeadingAbsentRows() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(2, bytesRef("last"));
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.STRING, data.kind());
        assertTrue(EscfColumn.from(data).isAbsent(0));
        assertTrue(EscfColumn.from(data).isAbsent(1));
        assertFalse(EscfColumn.from(data).isAbsent(2));
        assertEquals("last", readScalarString(data, 2));
    }

    public void testMergeStringsTrailingAbsentRows() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(0, bytesRef("foo"));
        b.setString(2, bytesRef("bar"));
        EscfColumnData data = b.finish(5);
        assertEquals(EscfColumnKind.STRING, data.kind());
        assertFalse(EscfColumn.from(data).isAbsent(0));
        assertEquals("foo", readScalarString(data, 0));
        assertTrue(EscfColumn.from(data).isAbsent(1));
        assertEquals("bar", readScalarString(data, 2));
        assertTrue(EscfColumn.from(data).isAbsent(3));
        assertTrue(EscfColumn.from(data).isAbsent(4));
    }

    public void testMergeStringsMultiValuePromotesToArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(0, bytesRef("x"));
        b.setString(0, bytesRef("y")); // second element for doc 0 → ARRAY
        b.setString(1, bytesRef("z"));
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals("x", readArrayElem(data, 0, 0));
        assertEquals("y", readArrayElem(data, 0, 1));
        assertEquals(1, elemCount(data, 1));
        assertEquals("z", readArrayElem(data, 1, 0));
    }

    public void testMergeStringArrayElementLayout() {
        EscfColumnBuilder b = mergeBuilder();
        b.setString(0, bytesRef("a"));
        b.setString(1, bytesRef("b"));
        b.setString(1, bytesRef("c")); // second element → ARRAY
        b.setString(2, bytesRef("d"));
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(1, elemCount(data, 0));
        assertEquals("a", readArrayElem(data, 0, 0));
        assertEquals(2, elemCount(data, 1));
        assertEquals("b", readArrayElem(data, 1, 0));
        assertEquals("c", readArrayElem(data, 1, 1));
        assertEquals(1, elemCount(data, 2));
        assertEquals("d", readArrayElem(data, 2, 0));
    }

    public void testMergeLongSingleValueDense() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(0, 42L);
        b.setLong(1, -1L);
        b.setLong(2, Long.MAX_VALUE);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertNull("dense", data.validity());
        assertEquals(42L, readScalarLong(data, 0));
        assertEquals(-1L, readScalarLong(data, 1));
        assertEquals(Long.MAX_VALUE, readScalarLong(data, 2));
    }

    public void testMergeLongWithAbsentDocs() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(1, 99L);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertNotNull("should have validity for absent docs", data.validity());
        assertTrue(EscfColumn.from(data).isAbsent(0));
        assertFalse(EscfColumn.from(data).isAbsent(1));
        assertEquals(99L, readScalarLong(data, 1));
        assertTrue(EscfColumn.from(data).isAbsent(2));
    }

    public void testMergeLongMultiValuePromotesToArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(0, 1L);
        b.setLong(0, 2L);
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(1L, readArrayLong(data, 0, 0));
        assertEquals(2L, readArrayLong(data, 0, 1));
    }

    /** ARRAY[LONG] across docs, with an absent doc after the promotion and a second multi-value row. */
    public void testMergeLongMultiDocArrayValues() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(0, 10L);
        b.setLong(0, 20L); // triggers promotion (dense zero-copy at this point)
        b.setLong(1, 30L);
        // doc 2 absent (skipped)
        b.setLong(3, 40L);
        b.setLong(3, 50L);
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(10L, readArrayLong(data, 0, 0));
        assertEquals(20L, readArrayLong(data, 0, 1));
        assertEquals(1, elemCount(data, 1));
        assertEquals(30L, readArrayLong(data, 1, 0));
        assertEquals(0, elemCount(data, 2)); // absent
        assertEquals(2, elemCount(data, 3));
        assertEquals(40L, readArrayLong(data, 3, 0));
        assertEquals(50L, readArrayLong(data, 3, 1));
    }

    /** A scalar column with an interior absent, then a same-row second value: exercises the sparse compacting swap. */
    public void testMergeLongSparsePromotionCompacts() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(0, 10L);
        // doc 1 absent
        b.setLong(2, 30L);
        b.setLong(2, 31L); // second element for doc 2 → promote (sparse: doc 1 absent must compact out)
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(1, elemCount(data, 0));
        assertEquals(10L, readArrayLong(data, 0, 0));
        assertEquals(0, elemCount(data, 1)); // absent → empty range
        assertEquals(2, elemCount(data, 2));
        assertEquals(30L, readArrayLong(data, 2, 0));
        assertEquals(31L, readArrayLong(data, 2, 1));
    }

    public void testMergeDoubleMultiValuePromotesToArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.setDouble(0, 1.0);
        b.setDouble(0, 2.0);
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.DOUBLE, data.child().kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(1.0, readArrayDouble(data, 0, 0), 0.0);
        assertEquals(2.0, readArrayDouble(data, 0, 1), 0.0);
    }

    public void testMergeBinaryMultiValuePromotesToArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.setBinary(0, new BytesRef(new byte[] { 0xA }));
        b.setBinary(0, new BytesRef(new byte[] { 0xB }));
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
    }

    public void testMergeNonDecreasingRowAssertion() {
        EscfColumnBuilder b = mergeBuilder();
        b.setLong(2, 0L);
        expectThrows(AssertionError.class, () -> b.setLong(1, 0L));
    }

    // ── Element-append array surface ──

    public void testElementAppendLongArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.beginArray(0);
        b.appendLong(1L);
        b.appendLong(2L);
        b.appendLong(3L);
        b.endArray();
        b.beginArray(1);
        b.appendLong(4L);
        b.endArray();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertEquals(3, elemCount(data, 0));
        assertEquals(1L, readArrayLong(data, 0, 0));
        assertEquals(3L, readArrayLong(data, 0, 2));
        assertEquals(1, elemCount(data, 1));
        assertEquals(4L, readArrayLong(data, 1, 0));
    }

    public void testElementAppendStringArrayWithGap() {
        EscfColumnBuilder b = mergeBuilder();
        b.beginArray(0);
        b.appendString(bytesRef("a"));
        b.appendString(bytesRef("b"));
        b.endArray();
        // row 1 absent
        b.beginArray(2);
        b.appendString(bytesRef("c"));
        b.endArray();
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals("a", readArrayElem(data, 0, 0));
        assertEquals("b", readArrayElem(data, 0, 1));
        assertEquals(0, elemCount(data, 1));
        assertEquals(1, elemCount(data, 2));
        assertEquals("c", readArrayElem(data, 2, 0));
    }

    // ── Phase 3: columnar → UNION rewrite ──

    /** SPLIT: an array row then a scalar row → UNION, the array row rewritten to an inline FIXED_ARRAY. */
    public void testSplitArrayThenScalarRewritesToUnion() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendLong(1);
        b.appendLong(2);
        b.endArray();
        b.addLong(9); // row 1 scalar → rewrite
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(1L, 2L), unionArrayLongs(col, 0));
        assertEquals(SourceValueType.LONG, col.getTypeByte(1));
        assertEquals(9L, col.getLongValue(1));
    }

    /** SPLIT: a scalar row then an array row → UNION, the scalar preserved as a scalar slot. */
    public void testSplitScalarThenArrayPromotesToUnion() {
        EscfColumnBuilder b = builder();
        b.addLong(9); // row 0 scalar
        b.beginArray(1);
        b.appendLong(1);
        b.appendLong(2);
        b.endArray();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.LONG, col.getTypeByte(0));
        assertEquals(9L, col.getLongValue(0));
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(1));
        assertEquals(List.of(1L, 2L), unionArrayLongs(col, 1));
    }

    /** An array-of-long row then an array-of-double row (child-kind change) → UNION. */
    public void testArrayChildKindChangeRewritesToUnion() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            EscfColumnBuilder b = new EscfColumnBuilder(policy);
            b.beginArray(0);
            b.appendLong(1);
            b.appendLong(2);
            b.endArray();
            b.beginArray(1);
            b.appendDouble(1.5);
            b.endArray();
            EscfColumnData data = b.finish(2);
            assertEquals("policy " + policy, EscfColumnKind.UNION, data.kind());
            EscfColumn col = EscfColumn.from(data);
            assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
            assertEquals(List.of(1L, 2L), unionArrayLongs(col, 0));
            ArrayReader r = col.getArrayValue(1);
            assertTrue(r.next());
            assertEquals(1.5, r.doubleValue(), 0.0);
            assertFalse(r.next());
        }
    }

    /** An array row then an explicit null → UNION. */
    public void testArrayThenNullRewritesToUnion() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendLong(1);
        b.endArray();
        b.addNull();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(1L), unionArrayLongs(col, 0));
        assertTrue(col.isNull(1));
    }

    /** An array row then a key-value → UNION. */
    public void testArrayThenKeyValueRewritesToUnion() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendLong(1);
        b.endArray();
        b.addKeyValue(new byte[0]); // empty object
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(SourceValueType.KEY_VALUE, col.getTypeByte(1));
    }

    /** A string array is rewritten with per-element length framing. */
    public void testStringArrayRewriteToUnion() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendString(bytesRef("alpha"));
        b.appendString(bytesRef("beta"));
        b.endArray();
        b.addNull();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        ArrayReader r = col.getArrayValue(0);
        assertTrue(r.next());
        assertEquals("alpha", r.textValue().string());
        assertTrue(r.next());
        assertEquals("beta", r.textValue().string());
        assertFalse(r.next());
    }

    /** Mid-array heterogeneity via element-append: appendLong then appendString in one cell → UNION_ARRAY row. */
    public void testMidArrayHeterogeneityBecomesUnionArray() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendLong(1);
        b.appendString(bytesRef("x"));
        b.endArray();
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(0));
        ArrayReader r = col.getArrayValue(0);
        assertTrue(r.next());
        assertEquals(SourceValueType.LONG, r.type());
        assertEquals(1L, r.longValue());
        assertTrue(r.next());
        assertEquals(SourceValueType.STRING, r.type());
        assertEquals("x", r.textValue().string());
        assertFalse(r.next());
    }

    /** Mid-array heterogeneity with a prior committed row: the earlier row is rewritten, the open row inlined. */
    public void testMidArrayHeterogeneityWithPriorRow() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendLong(10);
        b.appendLong(20);
        b.endArray();
        b.beginArray(1);
        b.appendLong(1);
        b.appendString(bytesRef("x"));
        b.endArray();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(10L, 20L), unionArrayLongs(col, 0));
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(1));
        ArrayReader r = col.getArrayValue(1);
        assertTrue(r.next());
        assertEquals(1L, r.longValue());
        assertTrue(r.next());
        assertEquals("x", r.textValue().string());
        assertFalse(r.next());
    }

    /** MERGE: an array row then a compatible scalar stays a typed ARRAY (scalar = 1-element row). */
    public void testMergeArrayThenScalarStaysArray() {
        EscfColumnBuilder b = mergeBuilder();
        b.beginArray(0);
        b.appendLong(1);
        b.appendLong(2);
        b.endArray();
        b.addLong(9); // row 1 scalar, same child kind → stays ARRAY
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(1, elemCount(data, 1));
        assertEquals(9L, readArrayLong(data, 1, 0));
    }

    /** MERGE_PRESERVE_ABSENTS: scalars, then an array of their kind, make an ARRAY column whose absent rows stay absent. */
    public void testMergePreservingAbsentsScalarThenArray() {
        EscfColumnBuilder b = mergePreservingAbsentsBuilder();
        b.addLong(1);
        b.addAbsent();
        b.addLongArray(new long[] { 2, 3 }, 2);
        b.addAbsent();
        b.addLong(4);
        EscfColumnData data = b.finish(6);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertNotNull("absent rows keep their validity", data.validity());
        EscfColumn col = EscfColumn.from(data);
        assertFalse(col.isAbsent(0));
        assertEquals(1, elemCount(data, 0));
        assertEquals(1L, readArrayLong(data, 0, 0));
        assertTrue(col.isAbsent(1));
        assertFalse(col.isAbsent(2));
        assertEquals(2, elemCount(data, 2));
        assertEquals(2L, readArrayLong(data, 2, 0));
        assertEquals(3L, readArrayLong(data, 2, 1));
        assertTrue(col.isAbsent(3));
        assertFalse(col.isAbsent(4));
        assertEquals(4L, readArrayLong(data, 4, 0));
        assertTrue("trailing row filled by finish", col.isAbsent(5));
    }

    /** MERGE_PRESERVE_ABSENTS: an array, then scalars of its kind, stay an ARRAY column whose absent rows stay absent. */
    public void testMergePreservingAbsentsArrayThenScalar() {
        EscfColumnBuilder b = mergePreservingAbsentsBuilder();
        b.addAbsent();
        b.addArray(
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.STRING, new long[2], new Object[] { utf8("a"), utf8("b") }, 2)
        );
        b.addAbsent();
        b.addString(utf8("c"));
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.STRING, data.child().kind());
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.isAbsent(0));
        assertFalse(col.isAbsent(1));
        assertEquals(2, elemCount(data, 1));
        assertTrue(col.isAbsent(2));
        assertFalse(col.isAbsent(3));
        assertEquals(1, elemCount(data, 3));
    }

    /**
     * MERGE_PRESERVE_ABSENTS: the same writes as {@link #testMergeLongSparsePromotionCompacts}, a scalar column with an interior
     * absent promoted by a same-row second value, keep the absent row absent rather than making it an empty array.
     */
    public void testMergePreservingAbsentsSparsePromotionKeepsAbsents() {
        EscfColumnBuilder b = mergePreservingAbsentsBuilder();
        b.setLong(0, 10L);
        // doc 1 absent
        b.setLong(2, 30L);
        b.setLong(2, 31L);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertFalse(col.isAbsent(0));
        assertEquals(10L, readArrayLong(data, 0, 0));
        assertTrue(col.isAbsent(1));
        assertEquals(0, elemCount(data, 1));
        assertFalse(col.isAbsent(2));
        assertEquals(2, elemCount(data, 2));
    }

    /** MERGE_PRESERVE_ABSENTS: a dense column that becomes an array needs no validity. */
    public void testMergePreservingAbsentsDenseArrayHasNoValidity() {
        EscfColumnBuilder b = mergePreservingAbsentsBuilder();
        b.addDouble(1.5);
        b.addDoubleArray(new long[] { Double.doubleToRawLongBits(2.5), Double.doubleToRawLongBits(3.5) }, 2);
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.DOUBLE, data.child().kind());
        assertNull(data.validity());
        assertEquals(1.5, readArrayDouble(data, 0, 0), 0.0);
        assertEquals(3.5, readArrayDouble(data, 1, 1), 0.0);
    }

    /**
     * MERGE_PRESERVE_ABSENTS: a dense column that becomes an array starts without validity, so its first absent row has to
     * create it, with every earlier row present.
     */
    public void testMergePreservingAbsentsDensePromotionThenAbsents() {
        EscfColumnBuilder b = mergePreservingAbsentsBuilder();
        b.addLong(1);
        b.addLong(2);
        b.addLongArray(new long[] { 3, 4 }, 2);
        b.addAbsent();
        b.addLong(5);
        b.addAbsent();
        b.addAbsent();
        b.addLongArray(new long[] { 6, 7 }, 2);
        EscfColumnData data = b.finish(8);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertNotNull(data.validity());
        EscfColumn col = EscfColumn.from(data);
        long[][] expected = { { 1 }, { 2 }, { 3, 4 }, null, { 5 }, null, null, { 6, 7 } };
        for (int row = 0; row < expected.length; row++) {
            if (expected[row] == null) {
                assertTrue("row " + row, col.isAbsent(row));
                continue;
            }
            assertFalse("row " + row, col.isAbsent(row));
            assertEquals("row " + row, expected[row].length, elemCount(data, row));
            for (int e = 0; e < expected[row].length; e++) {
                assertEquals("row " + row, expected[row][e], readArrayLong(data, row, e));
            }
        }
    }

    /** A column of only empty arrays and absents finishes as UNION. */
    public void testOnlyEmptyArraysFinishesAsUnion() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.endArray(); // []
        b.addAbsent();
        b.beginArray(2);
        b.endArray(); // []
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(0));
        assertFalse(col.getArrayValue(0).next()); // empty
        assertTrue(col.isAbsent(1));
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(2));
    }

    /** An empty array followed by a non-empty array resolves the child kind → typed ARRAY. */
    public void testEmptyArrayThenNonEmptyStaysArray() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.endArray(); // []
        b.beginArray(1);
        b.appendLong(1);
        b.appendLong(2);
        b.endArray();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertEquals(0, elemCount(data, 0)); // empty array (present)
        assertEquals(2, elemCount(data, 1));
        assertEquals(1L, readArrayLong(data, 1, 0));
    }

    // ── Phase 4: hints ──

    public void testHintScalarThenValue() {
        EscfColumnBuilder b = builder();
        b.hintScalar(EscfColumnKind.LONG);
        assertTrue("a hint does not count as a value", b.isEmpty());
        b.addLong(5);
        b.addLong(6);
        assertFalse(b.isEmpty());
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertEquals(5L, EscfColumn.from(data).getLongValue(0));
    }

    public void testHintScalarWrongKindFallsBackToUnion() {
        EscfColumnBuilder b = builder();
        b.hintScalar(EscfColumnKind.LONG);
        b.addLong(5);
        b.addString(utf8("x")); // diverges from the hint → normal promotion still fires
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(5L, col.getLongValue(0));
        assertEquals("x", col.getStringValue(1).string());
    }

    public void testHintArrayForcesArrayColumn() {
        // A single value under hintArray still finishes as ARRAY (one-element row).
        EscfColumnBuilder b = mergeBuilder();
        b.hintArray(EscfColumnKind.LONG);
        b.setLong(0, 42);
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(1, elemCount(data, 0));
        assertEquals(42L, readArrayLong(data, 0, 0));
    }

    public void testHintUnionStartsUnion() {
        EscfColumnBuilder b = builder();
        b.hintUnion();
        b.addLong(5);
        b.addLong(6);
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(5L, col.getLongValue(0));
        assertEquals(6L, col.getLongValue(1));
    }

    public void testUnusedHintIsEmpty() {
        EscfColumnBuilder b = builder();
        b.hintScalar(EscfColumnKind.STRING);
        assertTrue(b.isEmpty());
        EscfColumnData data = b.finish(3); // all absent
        assertEquals(3, data.docCount());
        assertTrue(EscfColumn.from(data).isAbsent(0));
        // finish() moved ownership into `data`, so closing the builder afterwards must be a no-op.
        b.close();
        assertEquals(3, data.docCount());
        assertTrue(EscfColumn.from(data).isAbsent(0));
    }

    /**
     * Writes a single value at a row with a large leading gap and a large interior gap, then verifies the
     * resulting validity bitset and values across SPLIT and MERGE policies and across builder kinds (LONG,
     * STRING, BOOL). This exercises the {@code fillGapTo} bulk-absent path that was previously a per-row
     * loop and is now a single {@code addAbsents(gap)} call.
     */
    public void testFillGapToUsesBulkAbsent() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            // LONG builder: gap of 100 absent rows, then one present row, then 50 absent rows, then one more.
            {
                EscfColumnBuilder b = new EscfColumnBuilder(policy);
                b.setLong(100, 42L); // rows 0–99 absent, row 100 present
                b.setLong(151, 99L); // rows 101–150 absent, row 151 present
                EscfColumnData data = b.finish(152);
                assertEquals(EscfColumnKind.LONG, data.kind());
                EscfColumn col = EscfColumn.from(data);
                for (int r = 0; r < 100; r++) {
                    assertTrue("row " + r + " should be absent [" + policy + "]", col.isAbsent(r));
                }
                assertFalse("row 100 should be present [" + policy + "]", col.isAbsent(100));
                assertEquals(42L, col.getLongValue(100));
                for (int r = 101; r < 151; r++) {
                    assertTrue("row " + r + " should be absent [" + policy + "]", col.isAbsent(r));
                }
                assertFalse("row 151 should be present [" + policy + "]", col.isAbsent(151));
                assertEquals(99L, col.getLongValue(151));
            }
            // STRING builder: same gap structure.
            {
                EscfColumnBuilder b = new EscfColumnBuilder(policy);
                b.setString(100, utf8("hello")); // rows 0–99 absent
                b.setString(151, utf8("world")); // rows 101–150 absent
                EscfColumnData data = b.finish(152);
                assertEquals(EscfColumnKind.STRING, data.kind());
                EscfColumn col = EscfColumn.from(data);
                for (int r = 0; r < 100; r++) {
                    assertTrue("string row " + r + " should be absent [" + policy + "]", col.isAbsent(r));
                }
                assertFalse(col.isAbsent(100));
                assertEquals("hello", col.getBinaryValue(100).utf8ToString());
                assertFalse(col.isAbsent(151));
                assertEquals("world", col.getBinaryValue(151).utf8ToString());
            }
            // BOOL builder: gap of 50 absent rows then a true value.
            {
                EscfColumnBuilder b = new EscfColumnBuilder(policy);
                b.setBoolean(50, true);
                EscfColumnData data = b.finish(51);
                assertEquals(EscfColumnKind.BOOL, data.kind());
                EscfColumn col = EscfColumn.from(data);
                for (int r = 0; r < 50; r++) {
                    assertTrue("bool row " + r + " should be absent [" + policy + "]", col.isAbsent(r));
                }
                assertFalse(col.isAbsent(50));
                assertTrue(col.getBooleanValue(50));
            }
        }
    }

    /**
     * The direct columnar path ({@link EscfColumnBuilder#addLongArray}) must produce the same
     * {@link EscfColumnKind#ARRAY}-of-{@code LONG} layout as the packed {@code addArray} path, honoring
     * the {@code size} argument (trailing buffer slots beyond {@code size} are ignored) and representing
     * an absent row as an empty element range.
     */
    public void testAddLongArrayColumnarLayout() {
        EscfColumnBuilder b = builder(); // SPLIT
        b.addLongArray(new long[] { 10, 20, 30 }, 3);
        b.addAbsent();
        b.addLongArray(new long[] { 7, 8, 9, 99 /* beyond size, ignored */ }, 3);
        EscfColumnData data = b.finish(3);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.LONG, data.child().kind());
        assertEquals(3, elemCount(data, 0));
        assertEquals(10L, readArrayLong(data, 0, 0));
        assertEquals(30L, readArrayLong(data, 0, 2));
        assertEquals(0, elemCount(data, 1)); // absent row
        assertEquals(3, elemCount(data, 2));
        assertEquals(7L, readArrayLong(data, 2, 0));
        assertEquals(9L, readArrayLong(data, 2, 2));
    }

    /** {@link EscfColumnBuilder#addDoubleArray} builds an ARRAY-of-{@code DOUBLE}, preserving raw bits. */
    public void testAddDoubleArrayColumnarLayout() {
        EscfColumnBuilder b = builder();
        long[] bits = { Double.doubleToRawLongBits(1.5), Double.doubleToRawLongBits(-2.5) };
        b.addDoubleArray(bits, 2);
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.DOUBLE, data.child().kind());
        assertEquals(2, elemCount(data, 0));
        assertEquals(1.5, readArrayDouble(data, 0, 0), 0.0);
        assertEquals(-2.5, readArrayDouble(data, 0, 1), 0.0);
    }

    /**
     * Under SPLIT, a scalar row followed by an array row promotes the column to a union; the direct
     * columnar path must stream the array inline as a FIXED_ARRAY slot readable by {@code getArrayValue}.
     */
    public void testAddLongArrayAfterScalarInlinesOnUnion() {
        EscfColumnBuilder b = builder(); // SPLIT
        b.addLong(42); // row 0 scalar
        b.addLongArray(new long[] { 1, 2, 3 }, 3); // row 1 array → union inline FIXED_ARRAY
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.LONG, col.getTypeByte(0));
        assertEquals(42L, col.getLongValue(0));
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(1));
        assertEquals(List.of(1L, 2L, 3L), unionArrayLongs(col, 1));
    }

    // A double's stored spelling lives in the sidecar of a dense DOUBLE column, or of an ARRAY column's DOUBLE child. A
    // column that is promoted to a union keeps it in a DOUBLE_TEXT row or element.

    public void testPromotionToUnionKeepsTheSpelling() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addDouble(1.9, utf8("1.90"));
        b.addDouble(2.5);
        b.addAbsent();
        b.addString(utf8("x"));
        b.addDouble(7.5, utf8("7.50"));
        EscfColumnData data = b.finish(5);
        assertEquals(EscfColumnKind.UNION, data.kind());
        assertNull("a union has no spellings sidecar", data.lexicalForms());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.DOUBLE_TEXT, col.getTypeByte(0));
        assertEquals(1.9, col.getDoubleValue(0), 0.0);
        assertEquals("1.90", col.getStringValue(0).string());
        assertEquals(SourceValueType.DOUBLE, col.getTypeByte(1));
        assertEquals(2.5, col.getDoubleValue(1), 0.0);
        assertEquals("2.5", col.getStringValue(1).string());
        assertTrue(col.isAbsent(2));
        assertEquals("x", col.getStringValue(3).string());
        // added after the promotion
        assertEquals(SourceValueType.DOUBLE_TEXT, col.getTypeByte(4));
        assertEquals(7.5, col.getDoubleValue(4), 0.0);
        assertEquals("7.50", col.getStringValue(4).string());
    }

    public void testArrayPromotedToUnionKeepsTheSpellings() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.beginArray(0);
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(1.9), bytesRef("1.90"));
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(2.5));
        b.endArray();
        b.beginArray(1);
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(3.5));
        b.endArray();
        b.addDouble(4.5);
        EscfColumn col = EscfColumn.from(b.finish(3));
        assertEquals(EscfColumnKind.UNION, col.kind());
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(SourceValueType.DOUBLE_TEXT, SourceValueType.DOUBLE), arrayTypes(col, 0));
        assertEquals(List.of("1.90", "2.5"), arrayTexts(col, 0));
        // a row without spellings stays a fixed array
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(1));
        assertEquals(List.of("3.5"), arrayTexts(col, 1));
        assertEquals(4.5, col.getDoubleValue(2), 0.0);
    }

    /** Spellings that fill several pages of their buffer are read at the right place when the array column becomes a union. */
    public void testArrayPromotedToUnionKeepsSpellingsAcrossPages() {
        int rows = PageCacheRecycler.BYTE_PAGE_SIZE / 2;
        byte[] packed = packedDoubles(1.5, 2.5);
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        for (int r = 0; r < rows; r++) {
            String second = "2.5" + "0".repeat(1 + r % 3);
            b.addArray(SourceValueType.FIXED_ARRAY, packed, new XContentString.UTF8Bytes[] { utf8("1.50"), utf8(second) });
        }
        b.addDouble(7.5);
        EscfColumn col = EscfColumn.from(b.finish(rows + 1));
        assertEquals(EscfColumnKind.UNION, col.kind());
        for (int r = 0; r < rows; r++) {
            assertEquals("row " + r, List.of("1.50", "2.5" + "0".repeat(1 + r % 3)), arrayTexts(col, r));
        }
    }

    public void testStringElementAfterSpelledElementKeepsTheSpelling() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.beginArray(0);
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(1.9), bytesRef("1.90"));
        b.appendString(utf8("x"));
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(7.5), bytesRef("7.50"));
        b.endArray();
        EscfColumn col = EscfColumn.from(b.finish(1));
        assertEquals(EscfColumnKind.UNION, col.kind());
        assertEquals(List.of(SourceValueType.DOUBLE_TEXT, SourceValueType.STRING, SourceValueType.DOUBLE_TEXT), arrayTypes(col, 0));
        assertEquals(List.of("1.90", "x", "7.50"), arrayTexts(col, 0));
    }

    public void testPackedArrayWithSpellingsGoesInlineOnAUnion() {
        long[] bits = { Double.doubleToRawLongBits(12.4), Double.doubleToRawLongBits(1.9) };
        byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, bits, new Object[2], 2);
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addString(utf8("x"));
        b.addArray(SourceValueType.FIXED_ARRAY, packed, new XContentString.UTF8Bytes[] { utf8("12.40"), null });
        EscfColumn col = EscfColumn.from(b.finish(2));
        assertEquals(EscfColumnKind.UNION, col.kind());
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(1));
        assertEquals(List.of(SourceValueType.DOUBLE_TEXT, SourceValueType.DOUBLE), arrayTypes(col, 1));
        assertEquals(List.of("12.40", "1.9"), arrayTexts(col, 1));
    }

    public void testPackedFloatArrayWithSpellingsStaysFloatOnAUnion() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addString(utf8("x"));
        b.addArray(SourceValueType.FIXED_ARRAY, packedFloats(1.1f, 2.5f), new XContentString.UTF8Bytes[] { utf8("1.1"), null });
        EscfColumn col = EscfColumn.from(b.finish(2));
        assertEquals(EscfColumnKind.UNION, col.kind());
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(1));
        assertEquals(List.of(1.1f, 2.5f), arrayFloats(col, 1));
    }

    public void testPackedArrayOfDoubleTextBecomesColumnarChildWithSidecar() {
        long[] bits = { Double.doubleToRawLongBits(12.4), Double.doubleToRawLongBits(1.9) };
        Object[] spellings = { utf8("12.40"), utf8("1.90") };
        byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE_TEXT, bits, spellings, 2);
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addArray(SourceValueType.FIXED_ARRAY, packed);
        EscfColumnData data = b.finish(1);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.DOUBLE, data.child().kind());
        assertEquals(List.of("12.40", "1.90"), arrayTexts(EscfColumn.from(data), 0));
    }

    public void testDoubleColumnWithSpellingStaysDouble() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addAbsent();
        b.addDouble(2.5);
        b.addDouble(1.9, utf8("1.90"));
        b.addAbsent();
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.DOUBLE, data.kind());
        assertNotNull(data.lexicalForms());
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.isAbsent(0));
        assertEquals(SourceValueType.DOUBLE, col.getTypeByte(1));
        assertEquals("2.5", col.getStringValue(1).string());
        assertEquals(SourceValueType.DOUBLE, col.getTypeByte(2));
        assertEquals("1.90", col.getStringValue(2).string());
        assertEquals(1.9, col.getDoubleValue(2), 0.0);
        assertTrue(col.isAbsent(3));
    }

    public void testRawFixed64CarriesTheSpelling() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.setRawFixed64(0, EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(1.9), bytesRef("1.90"));
        b.setRawFixed64(1, EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(2.5), null);
        EscfColumn col = EscfColumn.from(b.finish(2));
        assertEquals(EscfColumnKind.DOUBLE, col.kind());
        assertEquals("1.90", col.getStringValue(0).string());
        assertEquals(SourceValueType.DOUBLE, col.getTypeByte(1));
    }

    private static List<Long> unionArrayLongs(EscfColumn col, int row) {
        ArrayReader r = col.getArrayValue(row);
        List<Long> out = new ArrayList<>();
        while (r.next()) {
            out.add(r.type() == SourceValueType.INT ? (long) r.intValue() : r.longValue());
        }
        return out;
    }

    public void testRepeatLastRowKeepsSpellings() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addDouble(1.9, utf8("1.90"));
        b.repeatLastRow(2);
        b.addDouble(2.5);
        b.repeatLastRow(1);
        EscfColumnData data = b.finish(5);
        assertEquals(EscfColumnKind.DOUBLE, data.kind());
        EscfColumn col = EscfColumn.from(data);
        for (int r = 0; r < 3; r++) {
            assertEquals("row " + r, "1.90", col.getStringValue(r).string());
            assertEquals("row " + r, 1.9, col.getDoubleValue(r), 0.0);
        }
        for (int r = 3; r < 5; r++) {
            assertEquals("row " + r, "2.5", col.getStringValue(r).string());
            assertEquals("row " + r, 2.5, col.getDoubleValue(r), 0.0);
        }
    }

    public void testPackedArrayWithSpellingsBecomesColumnarChildWithSidecar() {
        long[] bits = { Double.doubleToRawLongBits(12.4), Double.doubleToRawLongBits(1.9) };
        byte[] spelled = SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, bits, new Object[2], 2);
        long[] plainBits = { Double.doubleToRawLongBits(2.5) };
        byte[] plain = SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, plainBits, new Object[1], 1);
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.addArray(SourceValueType.FIXED_ARRAY, spelled, new XContentString.UTF8Bytes[] { utf8("12.40"), null });
        b.addArray(SourceValueType.FIXED_ARRAY, plain);
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.DOUBLE, data.child().kind());
        assertNotNull(data.child().lexicalForms());
        EscfColumn col = EscfColumn.from(data);
        ArrayReader row0 = col.getArrayValue(0);
        assertTrue(row0.next());
        assertEquals(SourceValueType.DOUBLE, row0.type());
        assertEquals("12.40", row0.textValue().string());
        assertEquals(12.4, row0.doubleValue(), 0.0);
        assertTrue(row0.next());
        assertEquals("1.9", row0.textValue().string());
        assertFalse(row0.next());
        ArrayReader row1 = col.getArrayValue(1);
        assertTrue(row1.next());
        assertEquals("2.5", row1.textValue().string());
        assertEquals(2.5, row1.doubleValue(), 0.0);
        assertFalse(row1.next());
    }

    /**
     * An element appended as raw bits can carry a spelling. One without a spelling still takes its place in the spellings
     * sidecar once the column has one, so the spellings after it stay with their own elements.
     */
    public void testRawBitsArrayElementsCarryTheirSpelling() {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.SPLIT);
        b.beginArray(0);
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(12.4), bytesRef("12.40"));
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(2.5));
        b.endArray();
        // a whole row of raw bits without spellings
        b.addDoubleArray(new long[] { Double.doubleToRawLongBits(3.5) }, 1);
        b.beginArray(2);
        b.appendFixedBits(EscfColumnKind.DOUBLE, Double.doubleToRawLongBits(1.9), bytesRef("1.90"));
        b.endArray();
        EscfColumn col = EscfColumn.from(b.finish(3));
        assertEquals(EscfColumnKind.ARRAY, col.kind());
        assertEquals(List.of("12.40", "2.5"), arrayTexts(col, 0));
        assertEquals(List.of("3.5"), arrayTexts(col, 1));
        assertEquals(List.of("1.90"), arrayTexts(col, 2));
    }

    private static List<String> arrayTexts(EscfColumn col, int row) {
        ArrayReader r = col.getArrayValue(row);
        List<String> out = new ArrayList<>();
        while (r.next()) {
            out.add(r.textValue().string());
        }
        return out;
    }

    private static List<Byte> arrayTypes(EscfColumn col, int row) {
        ArrayReader r = col.getArrayValue(row);
        List<Byte> out = new ArrayList<>();
        while (r.next()) {
            out.add(r.type());
        }
        return out;
    }

    public void testRepeatLastRowLong() {
        EscfColumnBuilder b = builder();
        b.addLong(7);
        b.addLong(42);
        b.repeatLastRow(98);
        EscfColumnData data = b.finish(100);
        assertEquals(EscfColumnKind.LONG, data.kind());
        assertNull("repeating a present row keeps the column dense", data.validity());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(7L, col.getLongValue(0));
        for (int r = 1; r < 100; r++) {
            assertEquals("row " + r, 42L, col.getLongValue(r));
        }
    }

    public void testRepeatLastRowStringAfterAbsent() {
        EscfColumnBuilder b = builder();
        b.addAbsent();
        b.addString(utf8("alpha"));
        b.repeatLastRow(3);
        EscfColumnData data = b.finish(5);
        assertEquals(EscfColumnKind.STRING, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.isAbsent(0));
        for (int r = 1; r < 5; r++) {
            assertFalse("row " + r, col.isAbsent(r));
            assertEquals("row " + r, "alpha", col.getStringValue(r).string());
        }
    }

    public void testRepeatLastRowBool() {
        EscfColumnBuilder b = builder();
        b.addBoolean(false);
        b.addBoolean(true);
        b.repeatLastRow(2);
        b.addBoolean(false);
        b.repeatLastRow(2);
        EscfColumnData data = b.finish(8);
        assertEquals(EscfColumnKind.BOOL, data.kind());
        EscfColumn col = EscfColumn.from(data);
        boolean[] expected = { false, true, true, true, false, false, false, false };
        for (int r = 0; r < expected.length; r++) {
            assertEquals("row " + r, expected[r], col.getBooleanValue(r));
        }
    }

    /**
     * A bool column only grows its value bitset up to the last {@code true}, so a long tail of {@code false} can
     * leave the bitset shorter than the column. Repeating such a row must not read past its end.
     */
    public void testRepeatLastRowBoolFalseTail() {
        EscfColumnBuilder b = builder();
        b.addBoolean(true);
        for (int r = 1; r < 100; r++) {
            b.addBoolean(false);
        }
        b.repeatLastRow(50);
        EscfColumnData data = b.finish(150);
        EscfColumn col = EscfColumn.from(data);
        assertTrue(col.getBooleanValue(0));
        for (int r = 1; r < 150; r++) {
            assertFalse("row " + r, col.getBooleanValue(r));
        }
    }

    /**
     * A bool column grows its value bitset only as far as its last {@code true}, so a column whose trues all
     * fall early is longer than its own bitset and its tail has to be read as {@code false} rather than off
     * the end. This sweeps every operation that walks a bool column's rows over the word boundaries where
     * getting that wrong throws: a single {@code true} at a range of positions, and row counts running past it.
     */
    public void testBoolShortBitsetTailAcrossWordBoundaries() {
        for (int trueRow : new int[] { 0, 1, 62, 63, 64, 65, 127, 128 }) {
            for (int rows : new int[] { trueRow + 1, 64, 65, 66, 128, 129, 200 }) {
                if (rows <= trueRow) {
                    continue;
                }
                String shape = "true at " + trueRow + " of " + rows + " rows, ";

                // finish: the column stays BOOL and is read back through the bitset directly
                EscfColumn kept = EscfColumn.from(addBools(trueRow, rows).finish(rows));
                assertEquals(shape + "kind", EscfColumnKind.BOOL, kept.kind());
                for (int r = 0; r < rows; r++) {
                    assertEquals(shape + "row " + r, r == trueRow, kept.getBooleanValue(r));
                }

                // promote: a trailing null makes the column a union, walking every row to build the type vector
                EscfColumnBuilder promoting = addBools(trueRow, rows);
                promoting.addNull();
                EscfColumn promoted = EscfColumn.from(promoting.finish(rows + 1));
                assertEquals(shape + "kind", EscfColumnKind.UNION, promoted.kind());
                for (int r = 0; r < rows; r++) {
                    byte expected = r == trueRow ? SourceValueType.TRUE : SourceValueType.FALSE;
                    assertEquals(shape + "row " + r, expected, promoted.getTypeByte(r));
                }
                assertEquals(shape + "trailing null", SourceValueType.NULL, promoted.getTypeByte(rows));

                // repeatLastRow: copies the last row, which is in the tail unless the true happens to be last
                EscfColumnBuilder repeating = addBools(trueRow, rows);
                repeating.repeatLastRow(3);
                EscfColumn repeated = EscfColumn.from(repeating.finish(rows + 3));
                for (int r = 0; r < rows + 3; r++) {
                    boolean expected = r < rows ? r == trueRow : trueRow == rows - 1;
                    assertEquals(shape + "row " + r, expected, repeated.getBooleanValue(r));
                }
            }
        }
    }

    /** A bool builder holding {@code rows} values, {@code true} at {@code trueRow} and {@code false} elsewhere. */
    private static EscfColumnBuilder addBools(int trueRow, int rows) {
        EscfColumnBuilder b = builder();
        for (int r = 0; r < rows; r++) {
            b.addBoolean(r == trueRow);
        }
        return b;
    }

    public void testRepeatLastRowArray() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendString(utf8("a"));
        b.appendString(utf8("bb"));
        b.endArray();
        b.repeatLastRow(2);
        b.beginArray(3); // the repeat must have advanced the row cursor past the copies
        b.appendString(utf8("ccc"));
        b.endArray();
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.STRING, data.child().kind());
        for (int r = 0; r < 3; r++) {
            assertEquals("row " + r, 2, elemCount(data, r));
            assertEquals("row " + r, "a", readArrayElem(data, r, 0));
            assertEquals("row " + r, "bb", readArrayElem(data, r, 1));
        }
        assertEquals(1, elemCount(data, 3));
        assertEquals("ccc", readArrayElem(data, 3, 0));
    }

    public void testRepeatLastRowUnion() {
        EscfColumnBuilder b = builder();
        b.addLong(1);
        b.addNull(); // promotes to union
        b.repeatLastRow(2);
        b.addString(utf8("tail"));
        b.repeatLastRow(1);
        EscfColumnData data = b.finish(6);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(SourceValueType.LONG, col.getTypeByte(0));
        assertEquals(1L, col.getLongValue(0));
        for (int r = 1; r < 4; r++) {
            assertEquals("row " + r, SourceValueType.NULL, col.getTypeByte(r));
        }
        for (int r = 4; r < 6; r++) {
            assertEquals("row " + r, SourceValueType.STRING, col.getTypeByte(r));
            assertEquals("row " + r, "tail", col.getStringValue(r).string());
        }
    }

    /** A repeat whose copies span several recycler pages exercises the page-crossing self-copy. */
    public void testRepeatLastRowAcrossPages() {
        String value = randomAlphaOfLength(3000);
        EscfColumnBuilder b = builder();
        b.addString(utf8(value));
        b.repeatLastRow(49); // 150 kB of payload, far beyond a single 16 kB page
        EscfColumnData data = b.finish(50);
        EscfColumn col = EscfColumn.from(data);
        for (int r = 0; r < 50; r++) {
            assertEquals("row " + r, value, col.getStringValue(r).string());
        }
    }

    /**
     * Repeating a row of a column that was promoted from a scalar to an ARRAY, where the array child adopted
     * the scalar's value buffer and its element offsets.
     */
    public void testRepeatLastRowAfterPromotionToArray() {
        EscfColumnBuilder longs = mergeBuilder();
        longs.setLong(0, 1);
        longs.setLong(0, 2); // same row -> promoteToArray
        longs.repeatLastRow(2);
        EscfColumnData longData = longs.finish(3);
        assertEquals(EscfColumnKind.LONG, longData.child().kind());
        for (int r = 0; r < 3; r++) {
            assertEquals("row " + r, 2, elemCount(longData, r));
            assertEquals("row " + r, 1L, readArrayLong(longData, r, 0));
            assertEquals("row " + r, 2L, readArrayLong(longData, r, 1));
        }

        EscfColumnBuilder strings = mergeBuilder();
        strings.setString(0, utf8("a"));
        strings.setString(0, utf8("bb"));
        strings.repeatLastRow(2);
        EscfColumnData stringData = strings.finish(3);
        assertEquals(EscfColumnKind.STRING, stringData.child().kind());
        for (int r = 0; r < 3; r++) {
            assertEquals("row " + r, 2, elemCount(stringData, r));
            assertEquals("row " + r, "a", readArrayElem(stringData, r, 0));
            assertEquals("row " + r, "bb", readArrayElem(stringData, r, 1));
        }
    }

    /** Repeating an absent row adds absent rows; there is no payload to replicate. */
    public void testRepeatLastRowAbsent() {
        EscfColumnBuilder b = builder();
        b.addLong(7);
        b.addAbsent();
        b.repeatLastRow(3);
        b.addLong(9);
        EscfColumnData data = b.finish(6);
        EscfColumn col = EscfColumn.from(data);
        assertEquals(7L, col.getLongValue(0));
        for (int r = 1; r < 5; r++) {
            assertTrue("row " + r, col.isAbsent(r));
        }
        assertFalse(col.isAbsent(5));
        assertEquals(9L, col.getLongValue(5));
    }

    /** The same, before any value has been written, where the absent rows are still only a leading count. */
    public void testRepeatLastRowLeadingAbsent() {
        EscfColumnBuilder b = builder();
        b.addAbsent();
        b.repeatLastRow(2);
        b.addLong(5);
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        for (int r = 0; r < 3; r++) {
            assertTrue("row " + r, col.isAbsent(r));
        }
        assertEquals(5L, col.getLongValue(3));
    }

    public void testRepeatLastRowZeroTimesIsNoop() {
        EscfColumnBuilder b = builder();
        b.addLong(5);
        b.repeatLastRow(0);
        EscfColumnData data = b.finish(1);
        assertEquals(1, data.docCount());
        assertEquals(5L, EscfColumn.from(data).getLongValue(0));
    }

    /**
     * The byte-level repeat must produce exactly the column an equivalent run of per-row writes produces,
     * for every internal builder kind and both collision policies. Compares the finished columns factor by
     * factor so that encoding drift (offsets, type vector, payload) is caught, not just the decoded values.
     */
    public void testRepeatLastRowMatchesExplicitWrites() {
        for (CollisionPolicy policy : CollisionPolicy.values()) {
            for (int flavor = 0; flavor < ROW_FLAVORS; flavor++) {
                List<RepeatStep> steps = new ArrayList<>();
                int docCount = 0;
                for (int s = 0, stepCount = between(1, 6); s < stepCount; s++) {
                    int absentsBefore = rarely() ? between(1, 3) : 0;
                    RepeatStep step = new RepeatStep(
                        absentsBefore,
                        randomRowWriter(flavor),
                        between(0, 20),
                        absentsBefore > 0 && randomBoolean()
                    );
                    steps.add(step);
                    docCount += step.rows();
                }
                docCount += rarely() ? between(1, 3) : 0; // trailing absents, filled by finish()

                final String description = policy + " flavor " + flavor;
                try (EscfColumnBuilder expected = new EscfColumnBuilder(policy); EscfColumnBuilder actual = new EscfColumnBuilder(policy)) {
                    int row = 0;
                    for (RepeatStep step : steps) {
                        if (step.repeatTheGap()) {
                            // The repeat lands on the absent gap rather than on the value that follows it.
                            expected.addAbsents(step.absentsBefore() + step.repeat());
                            actual.addAbsents(step.absentsBefore());
                            actual.repeatLastRow(step.repeat());
                            row += step.absentsBefore() + step.repeat();
                            step.writeRow().write(expected, row);
                            step.writeRow().write(actual, row);
                            row++;
                        } else {
                            expected.addAbsents(step.absentsBefore());
                            actual.addAbsents(step.absentsBefore());
                            row += step.absentsBefore();
                            for (int i = 0; i <= step.repeat(); i++) {
                                step.writeRow().write(expected, row + i);
                            }
                            step.writeRow().write(actual, row);
                            actual.repeatLastRow(step.repeat());
                            row += step.repeat() + 1;
                        }
                    }
                    try (EscfColumnData a = expected.finish(docCount); EscfColumnData c = actual.finish(docCount)) {
                        assertSameColumnData(description, a, c);
                    }
                }
            }
        }
    }

    private static final int ROW_FLAVORS = 8;

    /**
     * One step of a generated column: a gap of absent rows, a row to write, and how often to repeat. The repeat
     * applies to the written row, or to the absent gap when {@code repeatTheGap} is set; either way the step
     * contributes the same number of rows.
     */
    private record RepeatStep(int absentsBefore, RowWriter writeRow, int repeat, boolean repeatTheGap) {
        int rows() {
            return absentsBefore + 1 + repeat;
        }
    }

    /** Writes a single row, at {@code row} for the positional surface; append-surface writers ignore it. */
    @FunctionalInterface
    private interface RowWriter {
        void write(EscfColumnBuilder builder, int row);
    }

    /**
     * A writer for one row of column flavor {@code flavor}. The values are drawn once, up front, so that
     * applying the writer repeatedly produces byte-identical rows.
     */
    private static RowWriter randomRowWriter(int flavor) {
        switch (flavor) {
            case 0 -> {
                long v = randomLong();
                return (b, row) -> b.addLong(v);
            }
            case 1 -> {
                double v = randomDouble();
                return (b, row) -> b.addDouble(v);
            }
            case 2 -> {
                // Occasionally long enough that a repeat crosses recycler pages.
                String v = randomAlphaOfLength(randomBoolean() ? between(0, 20) : between(1000, 3000));
                return (b, row) -> b.addString(utf8(v));
            }
            case 3 -> {
                boolean v = randomBoolean();
                return (b, row) -> b.addBoolean(v);
            }
            case 4 -> {
                long[] v = randomLongArray();
                return (b, row) -> b.addLongArray(v, v.length);
            }
            case 5 -> {
                String[] v = new String[between(0, 4)];
                for (int i = 0; i < v.length; i++) {
                    v[i] = randomAlphaOfLength(between(0, 30));
                }
                return (b, row) -> {
                    b.beginArray(row);
                    for (String s : v) {
                        b.appendString(utf8(s));
                    }
                    b.endArray();
                };
            }
            case 6 -> {
                // Heterogeneous rows: whichever kind comes second promotes the column to a union.
                return switch (between(0, 3)) {
                    case 0 -> randomRowWriter(0);
                    case 1 -> randomRowWriter(2);
                    case 2 -> randomRowWriter(3);
                    default -> (b, row) -> b.addNull();
                };
            }
            case 7 -> {
                // Scalar and array rows in one column: merged into an ARRAY under MERGE, a union under SPLIT.
                return randomBoolean() ? randomRowWriter(0) : randomRowWriter(4);
            }
            default -> throw new AssertionError("no such row flavor: " + flavor);
        }
    }

    private static long[] randomLongArray() {
        long[] values = new long[between(0, 4)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomLong();
        }
        return values;
    }

    private static void assertSameColumnData(String description, EscfColumnData expected, EscfColumnData actual) {
        assertEquals(description + ": kind", expected.kind(), actual.kind());
        assertEquals(description + ": docCount", expected.docCount(), actual.docCount());
        assertEquals(description + ": type vector", expected.typeVector(), actual.typeVector());
        assertArrayEquals(description + ": offsets", expected.offsets(), actual.offsets());
        for (int r = 0; r < expected.docCount(); r++) {
            assertEquals(description + ": present at " + r, isPresent(expected.validity(), r), isPresent(actual.validity(), r));
            assertEquals(description + ": value at " + r, isTrue(expected.values(), r), isTrue(actual.values(), r));
        }
        if (expected.data() == null || actual.data() == null) {
            assertEquals(description + ": data", expected.data(), actual.data());
        } else {
            assertArrayEquals(description + ": data", BytesReference.toBytes(expected.data()), BytesReference.toBytes(actual.data()));
        }
        if (expected.child() == null || actual.child() == null) {
            assertEquals(description + ": child", expected.child(), actual.child());
        } else {
            assertSameColumnData(description + ": child", expected.child(), actual.child());
        }
        if (expected.lexicalForms() == null || actual.lexicalForms() == null) {
            assertEquals(description + ": spellings", expected.lexicalForms(), actual.lexicalForms());
        } else {
            assertSameColumnData(description + ": spellings", expected.lexicalForms(), actual.lexicalForms());
        }
    }

    /** A {@code null} validity bitset means every row is present. */
    private static boolean isPresent(FixedBitSet validity, int row) {
        return validity == null || validity.get(row);
    }

    /** The BOOL value bitset is only grown up to its last {@code true}, so rows beyond its length are {@code false}. */
    private static boolean isTrue(FixedBitSet values, int row) {
        return values != null && row < values.length() && values.get(row);
    }

    /**
     * A builder released without {@link EscfColumnBuilder#finish} must hand every page it obtained back to
     * the recycler, for each of the internal builder kinds (fixed-numeric, var-width, array, union) and
     * across the promotion paths, where a stream is adopted by the promoted builder and the old field
     * nulled out.
     */
    public void testCloseWithoutFinishReleasesEveryPage() {
        assertAllPagesReleasedOnClose("fixed numeric", b -> b.addLong(randomLong()));
        assertAllPagesReleasedOnClose("var width", b -> b.addString(utf8(randomAlphaOfLength(2000))));
        assertAllPagesReleasedOnClose("array", b -> {
            b.beginArray(0);
            b.appendLong(randomLong());
            b.endArray();
        });
        assertAllPagesReleasedOnClose("union", b -> {
            b.addLong(randomLong());
            b.addString(utf8("mixed"));
        });
        // Promotion paths: the promoted builder adopts the original stream, so a naive close would either
        // double-release the adopted pages or leak the replaced ones.
        assertAllPagesReleasedOnClose("scalar to array", b -> {
            b.setLong(0, 1L);
            b.setLong(0, 2L); // same row -> promoteToArray
        });
        assertAllPagesReleasedOnClose("var scalar to array", b -> {
            b.setString(0, utf8("a"));
            b.setString(0, utf8("b")); // same row -> promoteToArray
        });
        assertAllPagesReleasedOnClose("array to union", b -> {
            b.beginArray(0);
            b.appendLong(1L);
            b.endArray();
            b.setString(1, utf8("scalar")); // child-kind clash -> rewriteArrayToUnion
        });
    }

    /** After {@link EscfColumnBuilder#finish}, the pages belong to the column data: closing the builder frees nothing. */
    public void testFinishTransfersPageOwnership() {
        CountingRecycler recycler = new CountingRecycler();
        EscfColumnData data;
        try (EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, recycler)) {
            for (int i = 0; i < 100; i++) {
                b.addString(utf8(randomAlphaOfLength(500)));
            }
            data = b.finish(100);
        }
        assertThat("finish() moved the pages, so closing the builder must not release them", recycler.released(), equalTo(0));
        assertTrue("obtained at least one page", recycler.obtained() > 0);
        // The data is still readable after the builder was closed.
        assertEquals(100, data.docCount());
        assertEquals(EscfColumnKind.STRING, data.kind());

        data.close();
        assertThat("closing the column data releases every page", recycler.released(), equalTo(recycler.obtained()));
    }

    private static void assertAllPagesReleasedOnClose(String description, Consumer<EscfColumnBuilder> writes) {
        CountingRecycler recycler = new CountingRecycler();
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, recycler);
        writes.accept(b);
        assertTrue(description + ": expected at least one page to be obtained", recycler.obtained() > 0);
        b.close();
        assertThat(description, recycler.released(), equalTo(recycler.obtained()));
        // close() is idempotent, so a try-with-resources around a discarded builder cannot double-release.
        b.close();
        assertThat(description + " (second close)", recycler.released(), equalTo(recycler.obtained()));
    }

    /**
     * Wraps the non-recycling recycler to count page obtain/release. Necessary because
     * {@link org.elasticsearch.transport.BytesRefRecycler#NON_RECYCLING_INSTANCE} allocates fresh arrays
     * and drops them on close, which makes a leak invisible to every other test in this class.
     */
    private static final class CountingRecycler implements Recycler<BytesRef> {
        private final Recycler<BytesRef> delegate = BytesRefRecycler.NON_RECYCLING_INSTANCE;
        private int obtained;
        private int released;

        int obtained() {
            return obtained;
        }

        int released() {
            return released;
        }

        @Override
        public Recycler.V<BytesRef> obtain() {
            final Recycler.V<BytesRef> page = delegate.obtain();
            obtained++;
            return new Recycler.V<>() {
                private boolean closed;

                @Override
                public BytesRef v() {
                    return page.v();
                }

                @Override
                public boolean isRecycled() {
                    return page.isRecycled();
                }

                @Override
                public void close() {
                    assertFalse("page released twice", closed);
                    closed = true;
                    released++;
                    page.close();
                }
            };
        }

        @Override
        public int pageSize() {
            return delegate.pageSize();
        }
    }

    /** Builds in SPLIT mode; scalar/union cases behave identically under MERGE. */
    /** Arrays of floats added with {@code addFloatArray} keep their elements in a 4-byte FLOAT child, next to absent and empty rows. */
    public void testFloatArrayKeepsFloatChild() {
        EscfColumnBuilder b = builder();
        b.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(0.1f, -0f, Float.MIN_VALUE));
        b.addAbsent();
        b.addFloatArray(SourceValueType.UNION_ARRAY, new byte[0]); // an empty array, as the encoder packs it
        b.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(Float.MAX_VALUE));
        EscfColumnData data = b.finish(4);
        assertEquals(EscfColumnKind.ARRAY, data.kind());
        assertEquals(EscfColumnKind.FLOAT, data.child().kind());
        assertEquals("4 bytes per element", 4 * Float.BYTES, data.child().data().length());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(EscfColumnKind.FLOAT, col.leafValueKind());
        assertFloatBits(new float[] { 0.1f, -0f, Float.MIN_VALUE }, col.numericArrayAsFloats(0, 3));
        assertEquals(List.of(0.1f, -0f, Float.MIN_VALUE), arrayFloats(col, 0));
        assertTrue(col.isAbsent(1));
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(2));
        assertEquals(List.of(), arrayFloats(col, 2));
        assertEquals(List.of(Float.MAX_VALUE), arrayFloats(col, 3));
        ArrayReader r = col.getArrayValue(0);
        assertTrue(r.next());
        assertEquals(SourceValueType.FLOAT, r.type());
        // read as a DOUBLE child holding the widened float reads
        assertEquals((double) 0.1f, r.doubleValue(), 0d);
        assertEquals(Double.toString(0.1f), r.textValue().string());
    }

    /** {@code addFloatArray} adds any array but one of floats only as {@code addArray} adds it. */
    public void testFloatArrayOfOtherElementsIsAddedAsArray() {
        EscfColumnBuilder longs = builder();
        longs.addFloatArray(
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.LONG, new long[] { 3 }, new Object[1], 1)
        );
        assertEquals(EscfColumnKind.LONG, longs.finish(1).child().kind());

        EscfColumnBuilder doubles = builder();
        long[] bits = { Double.doubleToRawLongBits(0.1) };
        doubles.addFloatArray(
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, bits, new Object[1], 1)
        );
        assertEquals(EscfColumnKind.DOUBLE, doubles.finish(1).child().kind());
    }

    /**
     * A FLOAT child rewritten to a union keeps its rows as inline arrays of DOUBLEs, so the union, and the row sizes estimated
     * from it, are the same as when the arrays were added with {@code addArray} and kept in a DOUBLE child.
     */
    public void testFloatArrayRewriteToUnion() {
        EscfColumnBuilder floats = builder();
        EscfColumnBuilder doubles = builder();
        for (float[] row : new float[][] { { 1.5f, 0.1f }, { -2f } }) {
            floats.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(row));
            doubles.addArray(SourceValueType.FIXED_ARRAY, packedFloats(row));
        }
        floats.addNull();
        doubles.addNull();
        EscfColumnData floatData = floats.finish(3);
        EscfColumnData doubleData = doubles.finish(3);
        assertEquals(EscfColumnKind.UNION, floatData.kind());
        assertEquals(doubleData.data(), floatData.data());
        EscfColumn col = EscfColumn.from(floatData);
        EscfColumn doubleCol = EscfColumn.from(doubleData);
        for (int r = 0; r < 3; r++) {
            assertEquals("row " + r, doubleCol.sizeInBytes(r), col.sizeInBytes(r));
        }
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(1.5d, (double) 0.1f), arrayDoubles(col, 0));
        assertEquals(List.of(-2d), arrayDoubles(col, 1));
        assertTrue(col.isNull(2));
    }

    /**
     * Vectors spanning several stream pages are widened the same when a late null rewrites their FLOAT child to a union. The first
     * two vectors are sized so that the second one always straddles the end of the first page.
     */
    public void testFloatArrayAcrossPagesRewriteToUnion() {
        EscfColumnBuilder floats = builder();
        EscfColumnBuilder doubles = builder();
        int floatsPerPage = PageCacheRecycler.BYTE_PAGE_SIZE / Float.BYTES;
        int rows = between(2, 6);
        for (int r = 0; r < rows; r++) {
            int length = switch (r) {
                case 0 -> floatsPerPage / 2 + 1;
                case 1 -> floatsPerPage; // from the middle of the first page into the second
                default -> between(1000, 4096);
            };
            float[] vector = new float[length];
            for (int e = 0; e < vector.length; e++) {
                vector[e] = randomFloat() * 2 - 1;
            }
            floats.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(vector));
            doubles.addArray(SourceValueType.FIXED_ARRAY, packedFloats(vector));
        }
        floats.addNull();
        doubles.addNull();
        EscfColumnData floatData = floats.finish(rows + 1);
        EscfColumnData doubleData = doubles.finish(rows + 1);
        assertEquals(EscfColumnKind.UNION, floatData.kind());
        assertEquals(doubleData.data(), floatData.data());
    }

    public void testFloatArrayRepeatLastRow() {
        EscfColumnBuilder b = builder();
        b.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(7f));
        b.addFloatArray(SourceValueType.FIXED_ARRAY, packedFloats(0.25f, 0.5f));
        b.repeatLastRow(3);
        EscfColumnData data = b.finish(5);
        assertEquals(EscfColumnKind.FLOAT, data.child().kind());
        EscfColumn col = EscfColumn.from(data);
        assertEquals(List.of(7f), arrayFloats(col, 0));
        for (int r = 1; r < 5; r++) {
            assertEquals("row " + r, List.of(0.25f, 0.5f), arrayFloats(col, r));
        }
    }

    /** Element appends of raw float bits, as the scatterer copies a FLOAT child, and a mid-array element of another kind. */
    public void testAppendFloatBits() {
        EscfColumnBuilder b = builder();
        b.beginArray(0);
        b.appendFloatBits(Float.floatToRawIntBits(0.5f));
        b.appendFloatBits(Float.floatToRawIntBits(-0.75f));
        b.endArray();
        b.beginArray(1);
        b.appendFloatBits(Float.floatToRawIntBits(3f));
        b.appendString(bytesRef("x"));
        b.endArray();
        EscfColumnData data = b.finish(2);
        assertEquals(EscfColumnKind.UNION, data.kind());
        EscfColumn col = EscfColumn.from(data);
        // the union keeps the floats widened to DOUBLEs, as it did before FLOAT children existed
        assertEquals(SourceValueType.FIXED_ARRAY, col.getTypeByte(0));
        assertEquals(List.of(0.5d, -0.75d), arrayDoubles(col, 0));
        assertEquals(SourceValueType.UNION_ARRAY, col.getTypeByte(1));
        ArrayReader r = col.getArrayValue(1);
        assertTrue(r.next());
        assertEquals(SourceValueType.DOUBLE, r.type());
        assertEquals(3d, r.doubleValue(), 0d);
        assertTrue(r.next());
        assertEquals("x", r.textValue().string());
        assertFalse(r.next());
    }

    /** A FIXED_ARRAY of DOUBLE elements as the encoder packs it: the shared type byte, then the raw LE double bits. */
    private static byte[] packedDoubles(double... values) {
        long[] bits = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            bits[i] = Double.doubleToRawLongBits(values[i]);
        }
        return SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, bits, new Object[values.length], values.length);
    }

    /** A FIXED_ARRAY of FLOAT elements as the encoder packs it: the shared type byte, then the raw LE float bits. */
    private static byte[] packedFloats(float... values) {
        long[] bits = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            bits[i] = Float.floatToRawIntBits(values[i]);
        }
        return SourceBatchEncodeHelper.packFixedArray(SourceValueType.FLOAT, bits, new Object[values.length], values.length);
    }

    private static List<Float> arrayFloats(EscfColumn col, int row) {
        ArrayReader r = col.getArrayValue(row);
        List<Float> out = new ArrayList<>();
        while (r.next()) {
            assertEquals(SourceValueType.FLOAT, r.type());
            out.add(r.floatValue());
        }
        return out;
    }

    private static List<Double> arrayDoubles(EscfColumn col, int row) {
        ArrayReader r = col.getArrayValue(row);
        List<Double> out = new ArrayList<>();
        while (r.next()) {
            assertEquals(SourceValueType.DOUBLE, r.type());
            out.add(r.doubleValue());
        }
        return out;
    }

    /** Compares the raw bits, so that {@code -0f} and {@code 0f} differ. */
    private static void assertFloatBits(float[] expected, float[] actual) {
        assertNotNull(actual);
        assertEquals(expected.length, actual.length);
        for (int i = 0; i < expected.length; i++) {
            assertEquals("element " + i, Float.floatToRawIntBits(expected[i]), Float.floatToRawIntBits(actual[i]));
        }
    }

    private static EscfColumnBuilder builder() {
        return new EscfColumnBuilder(CollisionPolicy.SPLIT);
    }

    private static EscfColumnBuilder mergeBuilder() {
        return new EscfColumnBuilder(CollisionPolicy.MERGE);
    }

    private static EscfColumnBuilder mergePreservingAbsentsBuilder() {
        return new EscfColumnBuilder(CollisionPolicy.MERGE_PRESERVE_ABSENTS);
    }

    private static BytesRef bytesRef(String s) {
        return new BytesRef(s.getBytes(StandardCharsets.UTF_8));
    }

    private static int elemCount(EscfColumnData data, int row) {
        return data.offsets()[row + 1] - data.offsets()[row];
    }

    private static String readArrayElem(EscfColumnData data, int row, int elemPos) {
        int elemIdx = data.offsets()[row] + elemPos;
        return EscfColumn.from(data.child()).getBinaryValue(elemIdx).utf8ToString();
    }

    private static long readArrayLong(EscfColumnData data, int row, int elemPos) {
        int elemIdx = data.offsets()[row] + elemPos;
        return EscfColumn.from(data.child()).getLongValue(elemIdx);
    }

    private static double readArrayDouble(EscfColumnData data, int row, int elemPos) {
        int elemIdx = data.offsets()[row] + elemPos;
        return EscfColumn.from(data.child()).getDoubleValue(elemIdx);
    }

    private static String readScalarString(EscfColumnData data, int row) {
        return EscfColumn.from(data).getBinaryValue(row).utf8ToString();
    }

    private static long readScalarLong(EscfColumnData data, int row) {
        return EscfColumn.from(data).getLongValue(row);
    }

    private static XContentString.UTF8Bytes utf8(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        return new XContentString.UTF8Bytes(bytes, 0, bytes.length);
    }

    /** A value in the middle of a larger array, so that the offset is exercised. */
    private static Utf8Value utf8Value(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        byte[] padded = new byte[bytes.length + 7];
        System.arraycopy(bytes, 0, padded, 3, bytes.length);
        return Utf8Value.of(padded, 3, bytes.length);
    }
}
