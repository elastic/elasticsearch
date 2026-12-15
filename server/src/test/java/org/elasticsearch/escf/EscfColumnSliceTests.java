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
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.sourcebatch.SliceTestUtils;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;

import static org.elasticsearch.escf.ColumnReads.at;

public class EscfColumnSliceTests extends ESTestCase {

    public void testLongSliceReadsAndRoundTrip() {
        // 5 docs: [10, absent, 30, 40, 50]; slice [1, 4) → [absent, 30, 40]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLong(10);
        b.addAbsent();
        b.addLong(30);
        b.addLong(40);
        b.addLong(50);
        EscfColumnData data = b.finish(5);
        EscfColumn col = EscfColumn.from(data);

        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);
        assertEquals(3, slice.docCount);

        assertTrue("doc 0 of slice must be absent", (at(slice, 0).isPresent() == false));
        assertFalse("doc 1 of slice must be present", (at(slice, 1).isPresent() == false));
        assertFalse("doc 2 of slice must be present", (at(slice, 2).isPresent() == false));
        assertEquals(30L, at(slice, 1).longValue());
        assertEquals(40L, at(slice, 2).longValue());

        // toColumnData round-trip
        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.LONG, sliceData.kind());
        assertEquals(3, sliceData.docCount());
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertTrue((at(reparsed, 0).isPresent() == false));
        assertEquals(30L, at(reparsed, 1).longValue());
        assertEquals(40L, at(reparsed, 2).longValue());
    }

    public void testLongDenseSlice() {
        // 4 docs: [100, 200, 300, 400]; slice [2, 4) → [300, 400]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLong(100);
        b.addLong(200);
        b.addLong(300);
        b.addLong(400);
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        EscfColumn slice = SliceTestUtils.slice(col, 2, 4);

        assertNull("dense column slice has no validity bitset", sliceData(slice).validity());
        assertEquals(300L, at(slice, 0).longValue());
        assertEquals(400L, at(slice, 1).longValue());
    }

    public void testDoubleSliceReadsAndRoundTrip() {
        // 4 docs: [1.1, 2.2, 3.3, 4.4]; slice [1, 3) → [2.2, 3.3]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addDouble(1.1);
        b.addDouble(2.2);
        b.addDouble(3.3);
        b.addDouble(4.4);
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        EscfColumn slice = SliceTestUtils.slice(col, 1, 3);

        assertEquals(2, slice.docCount);
        assertEquals(2.2, at(slice, 0).doubleValue(), 0.0);
        assertEquals(3.3, at(slice, 1).doubleValue(), 0.0);

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.DOUBLE, sliceData.kind());
        assertEquals(2, sliceData.docCount());
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertEquals(2.2, at(reparsed, 0).doubleValue(), 0.0);
        assertEquals(3.3, at(reparsed, 1).doubleValue(), 0.0);
    }

    public void testDoubleSliceKeepsLexicalForms() {
        // 4 docs: [1.10, 2.2, 3.30, absent]; slice [1, 4) → [2.2, 3.30, absent]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addDouble(1.1, lexicalForm("1.10"));
        b.addDouble(2.2);
        b.addDouble(3.3, lexicalForm("3.30"));
        b.addAbsent();
        EscfColumn col = EscfColumn.from(b.finish(4));
        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);

        assertEquals(3, slice.docCount);
        assertEquals(SourceValueType.DOUBLE, at(slice, 0).typeByte());
        assertEquals(2.2, at(slice, 0).doubleValue(), 0.0);
        assertEquals(SourceValueType.DOUBLE, at(slice, 1).typeByte());
        assertEquals(3.3, at(slice, 1).doubleValue(), 0.0);
        assertEquals("3.30", at(slice, 1).stringValue().string());
        assertTrue((at(slice, 2).isPresent() == false));

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.DOUBLE, sliceData.kind());
        assertNotNull(sliceData.lexicalForms());
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertEquals(SourceValueType.DOUBLE, at(reparsed, 0).typeByte());
        assertEquals("3.30", at(reparsed, 1).stringValue().string());
        assertTrue((at(reparsed, 2).isPresent() == false));
    }

    public void testStringSliceReadsAndRoundTrip() {
        // 4 docs: ["hello", "world", absent, "bar"]; slice [1, 4) → ["world", absent, "bar"]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addString(utf8("hello"));
        b.addString(utf8("world"));
        b.addAbsent();
        b.addString(utf8("bar"));
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);

        assertEquals(3, slice.docCount);
        assertEquals("world", at(slice, 0).stringValue().string());
        assertTrue((at(slice, 1).isPresent() == false));
        assertEquals("bar", at(slice, 2).stringValue().string());

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.STRING, sliceData.kind());
        assertEquals(3, sliceData.docCount());
        // offsets must be rebased to 0
        assertEquals(0, sliceData.offsets()[0]);
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertEquals("world", at(reparsed, 0).stringValue().string());
        assertTrue((at(reparsed, 1).isPresent() == false));
        assertEquals("bar", at(reparsed, 2).stringValue().string());
    }

    public void testBinarySliceReadsAndRoundTrip() {
        // Build a BINARY column directly: 3 docs with byte payloads [0x01 0x02], [0x03 0x04 0x05], [0x06]
        // slice [1, 3) → [[0x03 0x04 0x05], [0x06]]
        byte[] rawData = { 0x01, 0x02, 0x03, 0x04, 0x05, 0x06 };
        int[] offsets = { 0, 2, 5, 6 };
        BytesReference data = new BytesArray(rawData);
        EscfColumnData colData = EscfColumnData.ofVarWidth(EscfColumnKind.BINARY, 3, null, offsets, data);

        EscfColumn col = EscfColumn.from(colData);
        EscfColumn slice = SliceTestUtils.slice(col, 1, 3);

        assertEquals(2, slice.docCount);
        assertBinaryEquals(new byte[] { 0x03, 0x04, 0x05 }, at(slice, 0).binaryValue());
        assertBinaryEquals(new byte[] { 0x06 }, at(slice, 1).binaryValue());

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.BINARY, sliceData.kind());
        assertEquals(2, sliceData.docCount());
        assertEquals(0, sliceData.offsets()[0]);
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertBinaryEquals(new byte[] { 0x03, 0x04, 0x05 }, at(reparsed, 0).binaryValue());
        assertBinaryEquals(new byte[] { 0x06 }, at(reparsed, 1).binaryValue());
    }

    public void testBoolSliceReadsAndRoundTrip() {
        // 5 docs: [T, absent, F, T, T]; slice [1, 4) → [absent, F, T]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addBoolean(true);
        b.addAbsent();
        b.addBoolean(false);
        b.addBoolean(true);
        b.addBoolean(true);
        EscfColumnData data = b.finish(5);
        EscfColumn col = EscfColumn.from(data);
        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);

        assertEquals(3, slice.docCount);
        assertTrue((at(slice, 0).isPresent() == false));
        assertFalse(at(slice, 1).booleanValue());
        assertEquals(SourceValueType.FALSE, at(slice, 1).typeByte());
        assertTrue(at(slice, 2).booleanValue());
        assertEquals(SourceValueType.TRUE, at(slice, 2).typeByte());

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.BOOL, sliceData.kind());
        assertEquals(3, sliceData.docCount());
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertTrue((at(reparsed, 0).isPresent() == false));
        assertFalse(at(reparsed, 1).booleanValue());
        assertTrue(at(reparsed, 2).booleanValue());
    }

    public void testBoolAllFalseSlice() {
        // When all values are false the values bitset is null; slicing must keep it null.
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addBoolean(false);
        b.addBoolean(false);
        b.addBoolean(false);
        EscfColumnData data = b.finish(3);
        EscfColumn col = EscfColumn.from(data);
        EscfColumn slice = SliceTestUtils.slice(col, 0, 2);

        assertFalse(at(slice, 0).booleanValue());
        assertFalse(at(slice, 1).booleanValue());
        assertNull("all-false slice must have null values bitset", sliceData(slice).values());
    }

    /**
     * Checks {@link EscfColumn#windowBitSet} against a bit-by-bit window, for word-aligned and unaligned starts, for
     * windows that stop before the end of the source and ones that run past it (as the builder's bitset ends at its last
     * {@code true}), and for every density from all-clear to all-set.
     */
    public void testWindowBitSetMatchesBitByBit() {
        for (int iter = 0; iter < 500; iter++) {
            int srcLength = randomIntBetween(1, 600);
            FixedBitSet src = new FixedBitSet(srcLength);
            double density = randomFrom(0.0, 0.01, 0.5, 1.0);
            for (int i = 0; i < srcLength; i++) {
                if (randomDouble() < density) {
                    src.set(i);
                }
            }
            int base = randomBoolean() ? 64 * randomIntBetween(0, srcLength / 64) : randomIntBetween(0, srcLength);
            int count = randomIntBetween(0, srcLength + 200 - base);

            FixedBitSet expected = null;
            for (int i = 0; i < count; i++) {
                if (base + i < srcLength && src.get(base + i)) {
                    if (expected == null) {
                        expected = new FixedBitSet(count);
                    }
                    expected.set(i);
                }
            }

            FixedBitSet actual = EscfColumn.windowBitSet(src, base, count);
            String msg = "srcLength=" + srcLength + " base=" + base + " count=" + count;
            if (expected == null) {
                assertNull(msg, actual);
            } else {
                assertNotNull(msg, actual);
                assertEquals(msg, count, actual.length());
                assertEquals(msg, expected, actual);
            }
        }
        assertNull(EscfColumn.windowBitSet(null, 0, 10));
    }

    public void testArraySliceReadsAndRoundTrip() {
        // Build an ARRAY column directly:
        // 4 rows: [[1,2], [3], [], [4,5,6]]; child = LONG[1,2,3,4,5,6]
        // rowOffsets = [0, 2, 3, 3, 6]
        // slice [1, 4) → [[3], [], [4,5,6]]
        int[] rowOffsets = { 0, 2, 3, 3, 6 };
        byte[] childBytes = new byte[6 * 8];
        long[] childLongs = { 1L, 2L, 3L, 4L, 5L, 6L };
        for (int i = 0; i < childLongs.length; i++) {
            ByteUtils.writeLongLE(childLongs[i], childBytes, i * 8);
        }
        EscfColumnData childData = EscfColumnData.ofFixed64(EscfColumnKind.LONG, 6, null, new BytesArray(childBytes));
        EscfColumnData colData = EscfColumnData.ofArray(4, null, rowOffsets, childData);

        EscfColumn col = EscfColumn.from(colData);
        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);

        assertEquals(3, slice.docCount);

        // Row 0 of slice = [3]
        var arr0 = at(slice, 0).arrayValue();
        assertTrue(arr0.next());
        assertEquals(3L, arr0.longValue());
        assertFalse(arr0.next());

        // Row 1 of slice = []
        var arr1 = at(slice, 1).arrayValue();
        assertFalse(arr1.next());

        // Row 2 of slice = [4, 5, 6]
        var arr2 = at(slice, 2).arrayValue();
        assertTrue(arr2.next());
        assertEquals(4L, arr2.longValue());
        assertTrue(arr2.next());
        assertEquals(5L, arr2.longValue());
        assertTrue(arr2.next());
        assertEquals(6L, arr2.longValue());
        assertFalse(arr2.next());

        // round-trip via toColumnData
        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.ARRAY, sliceData.kind());
        assertEquals(3, sliceData.docCount());
        assertEquals(0, sliceData.offsets()[0]);
        EscfColumn reparsed = EscfColumn.from(sliceData);
        var rep0 = at(reparsed, 0).arrayValue();
        assertTrue(rep0.next());
        assertEquals(3L, rep0.longValue());
        assertFalse(rep0.next());
    }

    public void testUnionSliceReadsAndRoundTrip() {
        // 4 docs: [long(7), string("abc"), double(3.14), null]; slice [1, 4) → [string("abc"), double(3.14), null]
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLong(7);
        b.addString(utf8("abc"));
        b.addDouble(3.14);
        b.addNull();
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        assertEquals(EscfColumnKind.UNION, data.kind());

        EscfColumn slice = SliceTestUtils.slice(col, 1, 4);
        assertEquals(3, slice.docCount);

        assertEquals(SourceValueType.STRING, at(slice, 0).typeByte());
        assertEquals("abc", at(slice, 0).stringValue().string());
        assertEquals(SourceValueType.DOUBLE, at(slice, 1).typeByte());
        assertEquals(3.14, at(slice, 1).doubleValue(), 1e-10);
        assertTrue(at(slice, 2).isNull());
        assertEquals(SourceValueType.NULL, at(slice, 2).typeByte());

        EscfColumnData sliceData = slice.toColumnData();
        assertEquals(EscfColumnKind.UNION, sliceData.kind());
        assertEquals(3, sliceData.docCount());
        assertEquals(0, sliceData.offsets()[0]);
        EscfColumn reparsed = EscfColumn.from(sliceData);
        assertEquals("abc", at(reparsed, 0).stringValue().string());
        assertEquals(3.14, at(reparsed, 1).doubleValue(), 1e-10);
        assertTrue(at(reparsed, 2).isNull());
    }

    public void testAbsentBitsetNormalizationOnFrom() {
        // Build: 4 docs, absent at position 3 (last).
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLong(1);
        b.addLong(2);
        b.addLong(3);
        b.addAbsent();
        EscfColumnData data = b.finish(4);
        EscfColumn col = EscfColumn.from(data);
        assertFalse((at(col, 0).isPresent() == false));
        assertFalse((at(col, 2).isPresent() == false));
        assertTrue((at(col, 3).isPresent() == false));

        // Slice [2, 4) → [3, absent]
        EscfColumn slice = SliceTestUtils.slice(col, 2, 4);
        assertFalse((at(slice, 0).isPresent() == false));
        assertTrue((at(slice, 1).isPresent() == false));
        assertEquals(3L, at(slice, 0).longValue());
    }

    /**
     * Returns the {@link EscfColumnData} for the given column (materialized via {@link EscfColumn#toColumnData}).
     * Package-private method, so this helper is in the same package.
     */
    private static EscfColumnData sliceData(EscfColumn col) {
        return col.toColumnData();
    }

    private static XContentString.UTF8Bytes utf8(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        return new XContentString.UTF8Bytes(bytes, 0, bytes.length);
    }

    public void testHasMultiValueDoc() {
        // Scalar columns never have multi-value docs.
        var scalar = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        scalar.addLong(1);
        scalar.addLong(2);
        assertFalse(EscfColumn.from(scalar.finish(2)).hasMultiValueDoc());

        // Array column where every doc has at most one element: not a multi-value violation.
        int[] singleOffsets = { 0, 1, 1, 2 }; // rows: [1 elem], [0 elem], [1 elem]
        byte[] childBytes = new byte[2 * 8];
        ByteUtils.writeLongLE(10L, childBytes, 0);
        ByteUtils.writeLongLE(20L, childBytes, 8);
        EscfColumnData childData = EscfColumnData.ofFixed64(EscfColumnKind.LONG, 2, null, new BytesArray(childBytes));
        EscfColumnData colData = EscfColumnData.ofArray(3, null, singleOffsets, childData);
        assertFalse(EscfColumn.from(colData).hasMultiValueDoc());

        // Array column where one doc has two elements: multi-value violation.
        int[] multiOffsets = { 0, 2, 3, 3 }; // rows: [2 elem], [1 elem], [0 elem]
        byte[] childBytes2 = new byte[3 * 8];
        ByteUtils.writeLongLE(1L, childBytes2, 0);
        ByteUtils.writeLongLE(2L, childBytes2, 8);
        ByteUtils.writeLongLE(3L, childBytes2, 16);
        EscfColumnData childData2 = EscfColumnData.ofFixed64(EscfColumnKind.LONG, 3, null, new BytesArray(childBytes2));
        EscfColumnData colData2 = EscfColumnData.ofArray(3, null, multiOffsets, childData2);
        assertTrue(EscfColumn.from(colData2).hasMultiValueDoc());
    }

    public void testHasNullOrAbsentDoc() {
        // Dense column with no nulls or absent docs: false.
        var b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLong(1);
        b.addLong(2);
        assertFalse(EscfColumn.from(b.finish(2)).hasNullOrAbsentDoc());

        // Non-dense column (absent doc present): true.
        var b2 = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b2.addLong(1);
        b2.addAbsent();
        b2.addLong(3);
        assertTrue(EscfColumn.from(b2.finish(3)).hasNullOrAbsentDoc());

        // Dense column with an explicit null doc: true.
        var b3 = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b3.addLong(1);
        b3.addNull();
        b3.addLong(3);
        assertTrue(EscfColumn.from(b3.finish(3)).hasNullOrAbsentDoc());
    }

    /** Asserts that a {@link BytesRef}'s effective bytes (respecting offset and length) match {@code expected}. */
    private static void assertBinaryEquals(byte[] expected, BytesRef ref) {
        assertEquals("binary length mismatch", expected.length, ref.length);
        for (int i = 0; i < expected.length; i++) {
            assertEquals("byte[" + i + "]", expected[i], ref.bytes[ref.offset + i]);
        }
    }

    private static XContentString.UTF8Bytes lexicalForm(String spelling) {
        byte[] bytes = spelling.getBytes(StandardCharsets.UTF_8);
        return new XContentString.UTF8Bytes(bytes, 0, bytes.length);
    }
}
