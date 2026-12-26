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
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.Slicer;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.sourcebatch.SliceTestUtils.slice;
import static org.hamcrest.Matchers.containsString;

/**
 * Tests for {@link EscfColumnCursor}. The randomized tests encode JSON documents into columns of every kind and check that a cursor
 * reads each row as the row getters of {@link EscfColumn} do, however it gets there: stepping row by row, skipping to present rows,
 * jumping forward or through a {@link EscfColumnCursor#copy() copy}.
 */
public class EscfColumnCursorTests extends ESTestCase {

    public void testReadsMatchRowGetters() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            final List<EscfColumn> columns = columnsToCheck(batch);
            final Set<Byte> kinds = new HashSet<>();
            for (EscfColumn column : columns) {
                kinds.add(column.kind());
                final EscfColumnCursor cursor = column.cursor();
                assertEquals(-1, cursor.row());
                for (int row = 0; row < column.docCount(); row++) {
                    assertTrue(cursor.next());
                    assertEquals(row, cursor.row());
                    assertEquals(describe(column, row), describe(cursor));
                }
                assertFalse(cursor.next());
                assertEquals(column.docCount(), cursor.row());
                assertFalse(cursor.next());
                assertEquals(column.docCount(), cursor.row());
            }
            assertEquals(
                Set.of(
                    EscfColumnKind.LONG,
                    EscfColumnKind.DOUBLE,
                    EscfColumnKind.FLOAT,
                    EscfColumnKind.BOOL,
                    EscfColumnKind.STRING,
                    EscfColumnKind.BINARY,
                    EscfColumnKind.ARRAY,
                    EscfColumnKind.UNION
                ),
                kinds
            );
        }
    }

    public void testNextPresentVisitsPresentRows() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final List<Integer> expected = new ArrayList<>();
                for (int row = 0; row < column.docCount(); row++) {
                    if (column.isPresent(row)) {
                        expected.add(row);
                    }
                }
                final List<Integer> actual = new ArrayList<>();
                final EscfColumnCursor cursor = column.cursor();
                while (cursor.nextPresent()) {
                    assertTrue(cursor.isPresent());
                    assertEquals(describe(column, cursor.row()), describe(cursor));
                    actual.add(cursor.row());
                }
                assertEquals(expected, actual);
                assertEquals(column.docCount(), cursor.row());
            }
        }
    }

    public void testMixedMovesMatchRowGetters() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                assertEquals(column.docCount() == 0, cursor.endReached());
                int expected = -1;
                while (true) {
                    final boolean onRow;
                    switch (between(0, 2)) {
                        case 0 -> {
                            expected++;
                            onRow = cursor.next();
                        }
                        case 1 -> {
                            expected++;
                            while (expected < column.docCount() && column.isPresent(expected) == false) {
                                expected++;
                            }
                            onRow = cursor.nextPresent();
                        }
                        case 2 -> {
                            // staying on the current row is allowed, and so is a target past the end
                            final int target = Math.max(expected, 0) + between(0, 3);
                            expected = target;
                            onRow = cursor.advanceTo(target);
                        }
                        default -> throw new AssertionError("unexpected move");
                    }
                    expected = Math.min(expected, column.docCount());
                    assertEquals(expected, cursor.row());
                    assertEquals(expected < column.docCount(), onRow);
                    assertEquals(onRow == false, cursor.endReached());
                    if (onRow == false) {
                        break;
                    }
                    assertEquals(describe(column, expected), describe(cursor));
                }
            }
        }
    }

    public void testCannotMoveBack() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                expectThrows(IllegalArgumentException.class, () -> cursor.advanceTo(-1));
                if (column.docCount() < 2) {
                    continue;
                }
                final int row = between(1, column.docCount() - 1);
                assertTrue(cursor.advanceTo(row));
                expectThrows(IllegalArgumentException.class, () -> cursor.advanceTo(between(-1, row - 1)));
                assertEquals(row, cursor.row());
                assertTrue(cursor.advanceTo(row));
                assertEquals(describe(column, row), describe(cursor));
            }
        }
    }

    public void testReadersThrowWhenNotOnRow() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                assertReadersThrow(cursor);
                cursor.advanceTo(column.docCount() + between(0, 3));
                assertEquals(column.docCount(), cursor.row());
                assertReadersThrow(cursor);
            }
        }
    }

    private static void assertReadersThrow(EscfColumnCursor cursor) {
        expectThrows(IllegalStateException.class, cursor::isPresent);
        expectThrows(IllegalStateException.class, cursor::isNull);
        expectThrows(IllegalStateException.class, cursor::typeByte);
        expectThrows(IllegalStateException.class, cursor::sizeInBytes);
        expectThrows(IllegalStateException.class, () -> cursor.numericArrayAsFloats(1));
    }

    /**
     * Only BOOL and UNION columns have a type per row; every other kind answers {@link EscfColumnCursor#typeByte()} from its
     * constant, and asking its cursor for the type of a row is a bug.
     */
    public void testTypeByteForPresentOnlyWithoutConstantType() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                if (cursor.nextPresent() == false) {
                    continue;
                }
                if (column.constantTypeByte == SourceValueType.NONE) {
                    assertEquals(column.getTypeByte(cursor.row()), cursor.typeByteForPresent());
                } else {
                    assertEquals(column.constantTypeByte, cursor.typeByte());
                    final IllegalStateException e = expectThrows(IllegalStateException.class, cursor::typeByteForPresent);
                    assertThat(e.getMessage(), containsString("columns, which have a constant type"));
                }
            }
        }
    }

    /**
     * A copy stands where the cursor stood and reads that row whatever the cursor does afterwards, and the other way around; the
     * DOUBLE columns check this for the stored spellings too, whose cursor moves along only when a spelling is read.
     */
    public void testCopiesAreIndependent() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                if (column.docCount() == 0) {
                    continue;
                }
                final EscfColumnCursor cursor = column.cursor();
                final int row = between(0, column.docCount() - 1);
                cursor.advanceTo(row);
                if (randomBoolean()) {
                    assertEquals(describe(column, row), describe(cursor));
                }
                final EscfColumnCursor copy = cursor.copy();
                assertEquals(row, copy.row());

                final int ahead = between(row, column.docCount() - 1);
                for (int r = row; r <= ahead; r++) {
                    cursor.advanceTo(r);
                    assertEquals(describe(column, r), describe(cursor));
                }
                assertEquals(row, copy.row());
                assertEquals(describe(column, row), describe(copy));

                // a copy of the copy, and the copy itself, walk on to the end without moving the cursor
                final EscfColumnCursor copyOfCopy = copy.copy();
                for (EscfColumnCursor walker : List.of(copy, copyOfCopy)) {
                    for (int r = row + 1; r < column.docCount(); r++) {
                        assertTrue(walker.next());
                        assertEquals(describe(column, r), describe(walker));
                    }
                    assertFalse(walker.next());
                }
                assertEquals(ahead, cursor.row());
                assertEquals(describe(column, ahead), describe(cursor));
            }
        }
    }

    public void testDoubleCursorReadsStoredSpellings() {
        final EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addDouble(1.5, utf8("1.50"));
        b.addDouble(2.0);
        b.addAbsent();
        b.addDouble(1000.0, utf8("1e3"));
        final EscfDoubleColumn column = (EscfDoubleColumn) EscfColumn.from(b.finish(4));

        final EscfDoubleColumn.DoubleCursor cursor = (EscfDoubleColumn.DoubleCursor) column.cursor();
        assertTrue(cursor.next());
        assertEquals(SourceValueType.DOUBLE, cursor.typeByte());
        assertEquals(1.5, cursor.doubleValue(), 0.0);
        assertEquals(1.5f, cursor.floatValue(), 0.0f);
        assertEquals("1.50", cursor.stringValue().string());
        assertEquals(new BytesRef("1.50"), cursor.lexicalFormBytes(new BytesRef()));

        final EscfDoubleColumn.DoubleCursor copy = cursor.copy();
        assertTrue(cursor.advanceTo(3));
        assertEquals("1e3", cursor.stringValue().string());
        assertEquals(new BytesRef("1e3"), cursor.lexicalFormBytes(new BytesRef()));
        assertEquals(1000.0, cursor.doubleValue(), 0.0);

        // the copy kept its own position in the spellings
        assertEquals("1.50", copy.stringValue().string());
        assertTrue(copy.next());
        assertEquals("2.0", copy.stringValue().string());
        assertNull(copy.lexicalFormBytes(new BytesRef()));
        assertTrue(copy.next());
        assertEquals(SourceValueType.ABSENT, copy.typeByte());
    }

    public void testUnionCursorReadsStoredSpellings() {
        try (EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE)) {
            b.hintUnion();
            b.addDouble(1.5, utf8("1.50"));
            b.addDouble(2.0);
            b.addString(utf8("x"));
            final EscfColumn column = EscfColumn.from(b.finish(3));
            assertEquals(EscfColumnKind.UNION, column.kind());

            final EscfColumnCursor cursor = column.cursor();
            assertTrue(cursor.next());
            assertEquals(SourceValueType.DOUBLE_TEXT, cursor.typeByte());
            assertEquals(1.5, cursor.doubleValue(), 0.0);
            assertEquals("1.50", cursor.stringValue().string());
            assertEquals(Long.BYTES, cursor.sizeInBytes());

            assertTrue(cursor.next());
            assertEquals(SourceValueType.DOUBLE, cursor.typeByte());
            assertEquals(2.0, cursor.doubleValue(), 0.0);
            assertEquals("2.0", cursor.stringValue().string());
            assertEquals(Long.BYTES, cursor.sizeInBytes());

            assertTrue(cursor.next());
            assertEquals(SourceValueType.STRING, cursor.typeByte());
            assertEquals("x", cursor.stringValue().string());
        }
    }

    /** A row's array reads the same any number of times, and a copy of the cursor reads it again without moving the cursor. */
    public void testArrayRowReadsAgain() {
        final EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        b.addLongArray(new long[] { 1, 2 }, 2);
        b.addLongArray(new long[] { 3 }, 1);
        b.addLongArray(new long[] { 4, 5 }, 2);
        final EscfColumn column = EscfColumn.from(b.finish(3));
        assertEquals(EscfColumnKind.ARRAY, column.kind());

        final EscfColumnCursor rows = column.cursor();
        rows.advanceTo(2);
        final EscfColumnCursor copy = rows.copy();
        for (EscfColumnCursor cursor : List.of(rows, rows, copy)) {
            assertEquals(SourceValueType.FIXED_ARRAY, cursor.typeByte());
            final ArrayReader elements = cursor.arrayValue();
            assertTrue(elements.next());
            assertEquals(4L, elements.longValue());
            assertTrue(elements.next());
            assertEquals(5L, elements.longValue());
            assertFalse(elements.next());
            assertArrayEquals(new float[] { 4f, 5f }, cursor.numericArrayAsFloats(2), 0f);
            assertNull(cursor.numericArrayAsFloats(3));
            assertEquals(2 * Long.BYTES, cursor.sizeInBytes());
        }
        assertFalse(copy.next());
        assertEquals(2, rows.row());
    }

    /**
     * Encodes random documents that make columns of every kind the encoder writes: scalars of each kind, a double with stored
     * spellings, columnar arrays of longs, doubles, strings and floats, and a union holding scalars, nested arrays and objects.
     */
    private static EscfBatch encodeRandomDocs() throws IOException {
        final List<String> docs = new ArrayList<>();
        docs.add("""
            {"l":1,"d":1.50,"f":true,"s":"x","u":1,"a":[1,2],"as":["p","q"],"ad":[1.5,2.25],"vec":[0.5,1.5,2.5],"o":{"x":1,"y":"z"}}""");
        docs.add("""
            {"d":1e3,"u":"str"}""");
        docs.add("""
            {"u":null}""");
        docs.add("""
            {"u":[1,"a",null,[2,3],{"k":"v","n":[true,false],"m":{"z":1.5}}]}""");
        docs.add("""
            {"u":true}""");
        docs.add("""
            {"u":2.5}""");
        final int randomDocs = between(0, 40);
        for (int i = 0; i < randomDocs; i++) {
            docs.add(randomDoc());
        }
        Collections.shuffle(docs, random());

        final Recycler<BytesRef> recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfEncoder encoder = new EscfEncoder(recycler, randomBoolean(), Set.of("vec"), true)) {
            for (String doc : docs) {
                encoder.addDocument(new BytesArray(doc), XContentType.JSON, 0);
            }
            return encoder.buildPartition(0);
        }
    }

    private static String randomDoc() {
        final List<String> fields = new ArrayList<>();
        if (randomBoolean()) {
            fields.add("\"l\":" + randomLong());
        }
        if (randomBoolean()) {
            fields.add("\"d\":" + randomDoubleToken());
        }
        if (randomBoolean()) {
            fields.add("\"f\":" + randomBoolean());
        }
        if (randomBoolean()) {
            fields.add("\"s\":\"" + randomAlphaOfLengthBetween(0, 10) + "\"");
        }
        if (randomBoolean()) {
            fields.add(
                "\"u\":"
                    + randomFrom(
                        Long.toString(randomLong()),
                        randomDoubleToken(),
                        "\"" + randomAlphaOfLengthBetween(0, 5) + "\"",
                        "null",
                        "true",
                        "false",
                        "[]",
                        "[1,\"b\"]",
                        "[[1],[\"c\",null]]",
                        "[{\"k\":" + randomLong() + "},{\"k\":\"v\"}]"
                    )
            );
        }
        if (randomBoolean()) {
            fields.add("\"a\":" + randomArray(() -> Long.toString(randomLong())));
        }
        if (randomBoolean()) {
            fields.add("\"as\":" + randomArray(() -> "\"" + randomAlphaOfLengthBetween(0, 5) + "\""));
        }
        if (randomBoolean()) {
            fields.add("\"ad\":" + randomArray(EscfColumnCursorTests::randomDoubleToken));
        }
        if (randomBoolean()) {
            fields.add("\"vec\":[" + randomFloat() + "," + randomFloat() + "," + randomFloat() + "]");
        }
        if (randomBoolean()) {
            fields.add("\"o\":{\"x\":" + randomInt() + ",\"y\":\"" + randomAlphaOfLength(3) + "\"}");
        }
        return "{" + String.join(",", fields) + "}";
    }

    private static String randomArray(Supplier<String> element) {
        final List<String> elements = new ArrayList<>();
        final int count = between(0, 4);
        for (int i = 0; i < count; i++) {
            elements.add(element.get());
        }
        return "[" + String.join(",", elements) + "]";
    }

    /** A double token, often one whose spelling is not its canonical rendering, so the column stores it. */
    private static String randomDoubleToken() {
        return randomFrom("1.50", "1e3", "-0.0", "2.5E-3", "100.0", Double.toString(randomDouble()), Float.toString(randomFloat()));
    }

    /** Consecutive slices between a copy of the cursor and the cursor, which may have read values on its way, cover the column. */
    public void testConsecutiveSlicesMatchRows() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                cursor.advanceTo(0);
                EscfColumnCursor start = cursor.copy();
                int from = 0;
                while (cursor.endReached() == false) {
                    final int to = between(from, column.docCount());
                    if (randomBoolean()) {
                        while (cursor.row() < to) {
                            cursor.next();
                            if (cursor.endReached() == false) {
                                describe(cursor);
                            }
                        }
                    }
                    cursor.advanceTo(to);
                    assertWindow(column, from, to, cursor.slice(start));
                    start = cursor.copy();
                    from = to;
                }
                cursor.advanceTo(column.docCount());
                assertEquals("nothing is left past the last row", 0, cursor.slice(start).docCount());
            }
        }
    }

    /** A slice without a start begins at the first row, as one from a cursor on that row does. */
    public void testSliceFromTheStartMatchesRows() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            for (EscfColumn column : columnsToCheck(batch)) {
                final EscfColumnCursor cursor = column.cursor();
                final int to = between(0, column.docCount());
                cursor.advanceTo(to);
                assertWindow(column, 0, to, cursor.slice());
                final EscfColumnCursor start = column.cursor();
                start.advanceTo(0);
                assertWindow(column, 0, to, cursor.slice(start));
            }
        }
    }

    public void testSliceRejectsCursorThatHasNotMoved() {
        final EscfColumnCursor cursor = new EscfLongColumn(3, null, new BytesArray(new byte[3 * Long.BYTES])).cursor();
        expectThrows(IllegalStateException.class, cursor::slice);
        final EscfColumnCursor start = cursor.copy();
        cursor.advanceTo(2);
        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> cursor.slice(start));
        assertThat(e.getMessage(), containsString("has not moved yet"));
    }

    public void testSliceRejectsForeignAndLaterCursors() {
        final EscfColumn column = new EscfLongColumn(3, null, new BytesArray(new byte[3 * Long.BYTES]));
        final EscfColumn other = new EscfLongColumn(3, null, new BytesArray(new byte[3 * Long.BYTES]));
        final EscfColumnCursor cursor = column.cursor();
        cursor.advanceTo(1);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> cursor.slice(other.cursor()));
        assertThat(e.getMessage(), containsString("cursor of another column"));
        final EscfColumnCursor later = cursor.copy();
        later.advanceTo(2);
        e = expectThrows(IllegalArgumentException.class, () -> cursor.slice(later));
        assertThat(e.getMessage(), containsString("cannot slice from row [2] back to row [1]"));
    }

    /** The slicer of a batch moves the cursors of all columns in step. */
    public void testBatchSlicerCutsConsecutiveWindows() throws IOException {
        try (EscfBatch batch = encodeRandomDocs()) {
            final Slicer<SourceBatch> slicer = batch.slicer();
            int from = 0;
            while (from < batch.docCount()) {
                final int to = between(from, batch.docCount());
                if (randomBoolean()) {
                    slicer.skip(to - from);
                } else {
                    final EscfBatch window = (EscfBatch) slicer.slice(to - from);
                    assertEquals(to - from, window.docCount());
                    for (int c = 0; c < batch.columnCount(); c++) {
                        assertWindow(batch.column(c), from, to, window.column(c));
                    }
                }
                from = to;
            }
            expectThrows(IndexOutOfBoundsException.class, () -> slicer.slice(1));
            expectThrows(IllegalArgumentException.class, () -> slicer.skip(-1));
        }
    }

    private static void assertWindow(EscfColumn column, int from, int to, EscfColumn window) {
        assertEquals(to - from, window.docCount());
        for (int row = from; row < to; row++) {
            assertEquals(describe(column, row), describe(window, row - from));
        }
    }

    /**
     * The columns of {@code batch}, the element columns of its arrays, a random window of each, columns built row by row, and a
     * copy of each whose payload is cut into pages of a few bytes, so values span pages, along with a random window of that copy,
     * which starts in the middle of its payload's pages.
     */
    private static List<EscfColumn> columnsToCheck(EscfBatch batch) {
        final List<EscfColumn> columns = new ArrayList<>();
        for (int i = 0; i < batch.columnCount(); i++) {
            final EscfColumn column = batch.column(i);
            columns.add(column);
            if (column instanceof EscfArrayColumn array) {
                columns.add(array.child());
            }
            final int from = between(0, column.docCount());
            columns.add(slice(column, from, between(from, column.docCount())));
        }
        columns.addAll(builtColumns());
        final int count = columns.size();
        for (int i = 0; i < count; i++) {
            final EscfColumn inSmallPages = EscfColumn.from(inSmallPages(columns.get(i).columnData()));
            columns.add(inSmallPages);
            final int from = between(0, inSmallPages.docCount());
            columns.add(slice(inSmallPages, from, between(from, inSmallPages.docCount())));
        }
        return columns;
    }

    /**
     * {@code data} with every payload, its children's included, cut into pages of a few bytes: 1 to 7, so values span pages, but
     * whole values for LONG and DOUBLE columns, which require pages of whole values for their {@code longCursor()}.
     */
    private static EscfColumnData inSmallPages(EscfColumnData data) {
        return data == null
            ? null
            : new EscfColumnData(
                data.kind(),
                data.docCount(),
                data.validity(),
                data.values(),
                data.typeVector(),
                data.offsets(),
                data.data() == null ? null : inSmallPages(data.data(), switch (data.kind()) {
                    case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> Long.BYTES;
                    case EscfColumnKind.FLOAT, EscfColumnKind.STRING, EscfColumnKind.BINARY, EscfColumnKind.UNION -> 1;
                    default -> throw new AssertionError("no payload in " + EscfColumnKind.name(data.kind()) + " columns");
                }),
                inSmallPages(data.child()),
                inSmallPages(data.lexicalForms())
            );
    }

    private static BytesReference inSmallPages(BytesReference bytes, int valueLength) {
        final List<BytesReference> pages = new ArrayList<>();
        for (int from = 0; from < bytes.length();) {
            final int length = Math.min(valueLength == 1 ? between(1, 7) : valueLength * between(1, 3), bytes.length() - from);
            pages.add(new BytesArray(BytesRef.deepCopyOf(bytes.slice(from, length).toBytesRef())));
            from += length;
        }
        return CompositeBytesReference.of(pages.toArray(new BytesReference[0]));
    }

    /**
     * Columns of every kind built row by row, once with every row present and once with every other row absent. The random
     * documents rarely make dense top-level columns, and never make BINARY columns, sparse FLOAT columns or union rows typed INT,
     * FLOAT or BINARY.
     */
    private static List<EscfColumn> builtColumns() {
        final List<EscfColumn> columns = new ArrayList<>();
        for (boolean sparse : new boolean[] { false, true }) {
            columns.add(build(sparse, b -> b.addLong(randomLong())));
            columns.add(build(sparse, b -> b.addDouble(randomDouble())));
            columns.add(build(sparse, b -> b.addDouble(1.5, utf8("1.50"))));
            columns.add(build(sparse, b -> b.addBoolean(randomBoolean())));
            columns.add(build(sparse, b -> b.addString(utf8(randomAlphaOfLengthBetween(0, 5)))));
            columns.add(build(sparse, b -> b.addBinary(new BytesRef(randomByteArrayOfLength(between(0, 8))))));
            columns.add(build(sparse, b -> b.addLongArray(new long[] { randomLong(), randomLong() }, between(0, 2))));
            columns.add(build(sparse, EscfColumnCursorTests::addBooleanArray));
            columns.add(build(sparse, EscfColumnCursorTests::addFloatArray));
            columns.add(floatColumn(sparse));
            columns.add(unionColumn(sparse));
        }
        return columns;
    }

    private static final int BUILT_ROWS = 16;

    private static EscfColumn build(boolean sparse, Consumer<EscfColumnBuilder> addValue) {
        final EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT);
        for (int row = 0; row < BUILT_ROWS; row++) {
            if (sparse && row % 2 == 1) {
                b.addAbsent();
            } else {
                addValue.accept(b);
            }
        }
        final EscfColumn column = EscfColumn.from(b.finish(BUILT_ROWS));
        assertEquals(EscfColumnKind.name(column.kind()), sparse, column.validity != null);
        return column;
    }

    /** Vary the row lengths so a BOOL child can start mid-byte or share an offset with an empty row. */
    private static void addBooleanArray(EscfColumnBuilder b) {
        final byte[] elements = new byte[between(0, 9)];
        for (int i = 0; i < elements.length; i++) {
            elements[i] = randomBoolean() ? SourceValueType.TRUE : SourceValueType.FALSE;
        }
        b.addArray(SourceValueType.UNION_ARRAY, elements);
    }

    /** Adds an array of up to three random floats, which the builder keeps in a FLOAT child. */
    private static void addFloatArray(EscfColumnBuilder b) {
        final int length = between(0, 3);
        if (length == 0) {
            b.addFloatArray(SourceValueType.UNION_ARRAY, new byte[0]); // an empty array, as the encoder packs it
            return;
        }
        final long[] bits = new long[length];
        for (int i = 0; i < length; i++) {
            bits[i] = Float.floatToRawIntBits(randomFloat() * 2 - 1);
        }
        b.addFloatArray(
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.FLOAT, bits, new Object[length], length)
        );
    }

    /** A FLOAT column, which the column builder only makes as the child of an array, where it is always dense. */
    private static EscfColumn floatColumn(boolean sparse) {
        final FixedBitSet validity = sparse ? new FixedBitSet(BUILT_ROWS) : null;
        final ByteBuffer data = ByteBuffer.allocate(BUILT_ROWS * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int row = 0; row < BUILT_ROWS; row++) {
            if (sparse && row % 2 == 0) {
                validity.set(row);
            }
            data.putFloat(validity == null || validity.get(row) ? randomFloat() : 0);
        }
        return new EscfFloatColumn(BUILT_ROWS, validity, new BytesArray(data.array()));
    }

    /** A union with a row of every scalar type, including the INT, FLOAT and BINARY rows only raw union rows make. */
    private static EscfColumn unionColumn(boolean sparse) {
        try (EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE)) {
            b.hintUnion();
            for (int row = 0; row < BUILT_ROWS; row++) {
                if (sparse && row % 2 == 1) {
                    b.addRawUnionRow(SourceValueType.ABSENT, new BytesRef());
                    continue;
                }
                switch (row / (sparse ? 2 : 1) % 8) {
                    case 0 -> b.addLong(randomLong());
                    case 1 -> b.addString(utf8(randomAlphaOfLengthBetween(0, 5)));
                    case 2 -> b.addNull();
                    case 3 -> b.addBoolean(randomBoolean());
                    case 4 -> b.addDouble(randomDouble());
                    case 5 -> b.addRawUnionRow(SourceValueType.INT, payload(littleEndian(Integer.BYTES).putInt(randomInt())));
                    case 6 -> b.addRawUnionRow(SourceValueType.FLOAT, payload(littleEndian(Float.BYTES).putFloat(randomFloat())));
                    case 7 -> b.addRawUnionRow(SourceValueType.BINARY, new BytesRef(randomByteArrayOfLength(between(0, 8))));
                    default -> throw new AssertionError("unexpected row type");
                }
            }
            final EscfColumn column = EscfColumn.from(b.finish(BUILT_ROWS));
            assertEquals(EscfColumnKind.UNION, column.kind());
            return column;
        }
    }

    private static ByteBuffer littleEndian(int bytes) {
        return ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static BytesRef payload(ByteBuffer bytes) {
        return new BytesRef(bytes.array());
    }

    /** The reads of one row, through the row getters of a column or through a cursor standing on the row. */
    private interface RowReads {
        byte kind();

        boolean isPresent();

        boolean isNull();

        byte typeByte();

        int sizeInBytes();

        boolean booleanValue();

        int intValue();

        float floatValue();

        long longValue();

        double doubleValue();

        Text stringValue();

        BytesRef binaryValue();

        int valueLength();

        ArrayReader arrayValue();

        KeyValueReader keyValue();

        float[] numericArrayAsFloats(int length);
    }

    private static String describe(EscfColumn column, int row) {
        return describe(new RowReads() {
            @Override
            public byte kind() {
                return column.kind();
            }

            @Override
            public boolean isPresent() {
                return column.isPresent(row);
            }

            @Override
            public boolean isNull() {
                return column.isNull(row);
            }

            @Override
            public byte typeByte() {
                return column.getTypeByte(row);
            }

            @Override
            public int sizeInBytes() {
                return column.sizeInBytes(row);
            }

            @Override
            public boolean booleanValue() {
                return column.getBooleanValue(row);
            }

            @Override
            public int intValue() {
                return column.getIntValue(row);
            }

            @Override
            public float floatValue() {
                return column.getFloatValue(row);
            }

            @Override
            public long longValue() {
                return column.getLongValue(row);
            }

            @Override
            public double doubleValue() {
                return column.getDoubleValue(row);
            }

            @Override
            public Text stringValue() {
                return column.getStringValue(row);
            }

            @Override
            public BytesRef binaryValue() {
                return column.getBinaryValue(row);
            }

            @Override
            public int valueLength() {
                return column.getValueLength(row);
            }

            @Override
            public ArrayReader arrayValue() {
                return column.getArrayValue(row);
            }

            @Override
            public KeyValueReader keyValue() {
                return column.getKeyValue(row);
            }

            @Override
            public float[] numericArrayAsFloats(int length) {
                return column.numericArrayAsFloats(row, length);
            }
        });
    }

    private static String describe(EscfColumnCursor cursor) {
        return describe(new RowReads() {
            @Override
            public byte kind() {
                return cursor.column.kind();
            }

            @Override
            public boolean isPresent() {
                return cursor.isPresent();
            }

            @Override
            public boolean isNull() {
                return cursor.isNull();
            }

            @Override
            public byte typeByte() {
                return cursor.typeByte();
            }

            @Override
            public int sizeInBytes() {
                return cursor.sizeInBytes();
            }

            @Override
            public boolean booleanValue() {
                return cursor.booleanValue();
            }

            @Override
            public int intValue() {
                return cursor.intValue();
            }

            @Override
            public float floatValue() {
                return cursor.floatValue();
            }

            @Override
            public long longValue() {
                return cursor.longValue();
            }

            @Override
            public double doubleValue() {
                return cursor.doubleValue();
            }

            @Override
            public Text stringValue() {
                return cursor.stringValue();
            }

            @Override
            public BytesRef binaryValue() {
                return cursor.binaryValue(new BytesRef(), randomBoolean());
            }

            @Override
            public int valueLength() {
                return cursor.valueLength();
            }

            @Override
            public ArrayReader arrayValue() {
                return cursor.arrayValue();
            }

            @Override
            public KeyValueReader keyValue() {
                return cursor.keyValue();
            }

            @Override
            public float[] numericArrayAsFloats(int length) {
                return cursor.numericArrayAsFloats(length);
            }
        });
    }

    /**
     * Renders everything the readers that suit the row's type answer, and which of them throw. A union row is read only through
     * the reader of its exact type, as its readers assert the type rather than convert.
     */
    private static String describe(RowReads r) {
        final boolean union = r.kind() == EscfColumnKind.UNION;
        final byte type = r.typeByte();
        final StringBuilder out = new StringBuilder(SourceValueType.name(type));
        out.append(" present=").append(r.isPresent()).append(" null=").append(r.isNull()).append(" size=").append(r.sizeInBytes());
        switch (type) {
            case SourceValueType.ABSENT, SourceValueType.NULL -> {
            }
            case SourceValueType.TRUE, SourceValueType.FALSE -> out.append(' ').append(r.booleanValue());
            case SourceValueType.INT -> out.append(' ').append(r.intValue());
            case SourceValueType.LONG -> out.append(' ')
                .append(r.longValue())
                .append(' ')
                .append(union ? "" : attempt(r::intValue))
                .append(' ')
                .append(attempt(r::stringValue));
            case SourceValueType.FLOAT -> out.append(' ')
                .append(r.floatValue())
                .append(' ')
                .append(union ? "" : r.doubleValue())
                .append(' ')
                .append(attempt(r::stringValue));
            case SourceValueType.DOUBLE -> out.append(' ')
                .append(r.doubleValue())
                .append(' ')
                .append(union ? "" : r.floatValue())
                .append(' ')
                .append(attempt(r::stringValue));
            case SourceValueType.DOUBLE_TEXT -> out.append(' ').append(r.doubleValue()).append(' ').append(r.stringValue());
            case SourceValueType.STRING -> out.append(' ')
                .append(r.stringValue())
                .append(' ')
                .append(r.binaryValue())
                .append(' ')
                .append(attempt(r::valueLength));
            case SourceValueType.BINARY -> out.append(' ')
                .append(r.binaryValue())
                .append(' ')
                .append(attempt(r::valueLength))
                .append(' ')
                .append(attempt(r::stringValue));
            case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> {
                final StringBuilder elements = new StringBuilder();
                final int count = describe(r.arrayValue(), elements);
                final String floats = Arrays.toString(r.numericArrayAsFloats(count));
                // the row reads the same again after its elements were read, one by one and in bulk
                final StringBuilder again = new StringBuilder();
                describe(r.arrayValue(), again);
                assertEquals(elements.toString(), again.toString());
                assertEquals(floats, Arrays.toString(r.numericArrayAsFloats(count)));
                out.append(elements)
                    .append(" floats=")
                    .append(floats)
                    .append(' ')
                    .append(Arrays.toString(r.numericArrayAsFloats(count + 1)));
            }
            case SourceValueType.KEY_VALUE -> describe(r.keyValue(), out);
            default -> throw new AssertionError("unexpected type [" + SourceValueType.name(type) + "]");
        }
        return out.toString();
    }

    /** Renders the elements of {@code array} and returns how many there are. */
    private static int describe(ArrayReader array, StringBuilder out) {
        int count = 0;
        out.append(" [");
        while (array.next()) {
            count++;
            final byte type = array.type();
            out.append(' ').append(SourceValueType.name(type)).append(':');
            switch (type) {
                case SourceValueType.NULL -> out.append(array.isNull());
                case SourceValueType.TRUE, SourceValueType.FALSE -> out.append(array.booleanValue());
                case SourceValueType.INT -> out.append(array.intValue());
                case SourceValueType.FLOAT -> out.append(array.floatValue());
                case SourceValueType.LONG -> out.append(array.longValue());
                case SourceValueType.DOUBLE -> out.append(array.doubleValue());
                case SourceValueType.STRING -> out.append(array.textValue()).append('/').append(array.valueLength());
                case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> describe(array.nestedArray(), out);
                case SourceValueType.KEY_VALUE -> describe(array.nestedKeyValue(), out);
                default -> throw new AssertionError("unexpected element type [" + SourceValueType.name(type) + "]");
            }
        }
        out.append(" ]");
        return count;
    }

    private static void describe(KeyValueReader keyValues, StringBuilder out) {
        out.append(" {");
        while (keyValues.next()) {
            final byte type = keyValues.type();
            out.append(' ').append(keyValues.key()).append('=').append(SourceValueType.name(type)).append(':');
            switch (type) {
                case SourceValueType.NULL, SourceValueType.TRUE, SourceValueType.FALSE -> {
                }
                case SourceValueType.INT -> out.append(keyValues.intValue());
                case SourceValueType.FLOAT -> out.append(keyValues.floatValue());
                case SourceValueType.LONG -> out.append(keyValues.longValue());
                case SourceValueType.DOUBLE -> out.append(keyValues.doubleValue());
                case SourceValueType.STRING -> out.append(keyValues.stringValue());
                case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> describe(keyValues.nestedArray(), out);
                case SourceValueType.KEY_VALUE -> describe(keyValues.nestedKeyValue(), out);
                default -> throw new AssertionError("unexpected value type [" + SourceValueType.name(type) + "]");
            }
        }
        out.append(" }");
    }

    /** The value {@code read} returns, or the type of the exception it throws for a reader that does not suit the column. */
    private static String attempt(Supplier<Object> read) {
        try {
            return String.valueOf(read.get());
        } catch (IllegalStateException | ArithmeticException e) {
            return e.getClass().getSimpleName();
        }
    }

    private static XContentString.UTF8Bytes utf8(String value) {
        return new XContentString.UTF8Bytes(value.getBytes(StandardCharsets.UTF_8));
    }
}
