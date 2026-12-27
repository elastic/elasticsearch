/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.sourcebatch.SliceTestUtils;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.sourcebatch.SourceRowCursor;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Tests for the {@link SourceRowCursor} of an {@link EscfBatch}: that it reads the documents the batch was encoded from however
 * it moves over them, and that a row stops being readable once its cursor has moved on.
 */
public class EscfRowCursorTests extends ESTestCase {

    public void testReadsEveryRowInOrder() throws IOException {
        final List<BytesReference> docs = randomDocs(between(1, 100));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            for (int row = 0; row < docs.size(); row++) {
                assertRow(docs, row, batch, rows.advanceTo(row));
            }
        }
    }

    /** Rows are skipped and most columns of a row are left unread, so the cursors of the columns trail the row by varying distances. */
    public void testSkippedRowsAndColumns() throws IOException {
        final List<BytesReference> docs = randomDocs(between(1, 100));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            for (int row = between(0, 3); row < docs.size(); row += between(1, 4)) {
                final SourceRow view = rows.advanceTo(row);
                if (randomBoolean()) {
                    final int col = between(0, batch.columnCount() - 1);
                    assertEquals(batch.rowCursor().advanceTo(row).getTypeByte(col), view.getTypeByte(col));
                } else {
                    assertRow(docs, row, batch, view);
                }
            }
        }
    }

    public void testSliceRowsStartAtZero() throws IOException {
        final List<BytesReference> docs = randomDocs(between(2, 100));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final int from = between(0, docs.size() - 1);
            final int to = between(from + 1, docs.size());
            final EscfBatch slice = (EscfBatch) SliceTestUtils.slice(batch, from, to);
            final SourceRowCursor rows = slice.rowCursor();
            for (int row = 0; row < slice.docCount(); row++) {
                assertRow(docs, from + row, slice, rows.advanceTo(row));
            }
            expectThrows(IndexOutOfBoundsException.class, () -> rows.advanceTo(slice.docCount()));
        }
    }

    public void testRowCanBeReadAgain() throws IOException {
        final List<BytesReference> docs = randomDocs(between(1, 20));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            final int row = between(0, docs.size() - 1);
            final SourceRow first = rows.advanceTo(row);
            assertRow(docs, row, batch, first);
            assertRow(docs, row, batch, first);
            // moving to the row the cursor is on does not invalidate the view handed out before
            assertRow(docs, row, batch, rows.advanceTo(row));
            assertRow(docs, row, batch, first);
        }
    }

    public void testStaleRowThrows() throws IOException {
        final List<BytesReference> docs = randomDocs(between(2, 20));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            final int staleIndex = between(0, docs.size() - 2);
            final SourceRow stale = rows.advanceTo(staleIndex);
            if (randomBoolean()) {
                assertRow(docs, staleIndex, batch, stale);
            }
            final int currentIndex = between(staleIndex + 1, docs.size() - 1);
            final SourceRow current = rows.advanceTo(currentIndex);

            // the current row's columns have not been read yet, so the column cursors alone would not notice the stale read
            final int col = between(0, batch.columnCount() - 1);
            for (ThrowingRunnable read : List.<ThrowingRunnable>of(
                stale::isEmpty,
                stale::sizeInBytes,
                () -> stale.getTypeByte(col),
                () -> stale.isAbsent(col),
                () -> stale.isNull(col),
                () -> stale.getBooleanValue(col),
                () -> stale.getIntValue(col),
                () -> stale.getFloatValue(col),
                () -> stale.getLongValue(col),
                () -> stale.getDoubleValue(col),
                () -> stale.getStringValue(col),
                () -> stale.getBinaryValue(col),
                () -> stale.getKeyValue(col),
                () -> stale.getArrayValue(col)
            )) {
                final IllegalStateException e = expectThrows(IllegalStateException.class, read);
                assertThat(e.getMessage(), containsString("row [" + staleIndex + "] is read after its row cursor moved to row ["));
            }
            assertRow(docs, currentIndex, batch, current);
        }
    }

    public void testRejectedMoves() throws IOException {
        final List<BytesReference> docs = randomDocs(between(2, 20));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            final int row = between(1, docs.size() - 1);
            final SourceRow view = rows.advanceTo(row);
            expectThrows(IndexOutOfBoundsException.class, () -> rows.advanceTo(-1));
            expectThrows(IndexOutOfBoundsException.class, () -> rows.advanceTo(docs.size() + between(0, 3)));
            expectThrows(IllegalArgumentException.class, () -> rows.advanceTo(between(0, row - 1)));
            // a rejected move leaves the cursor where it is
            assertRow(docs, row, batch, view);
        }
    }

    public void testCopyMovesIndependently() throws IOException {
        final List<BytesReference> docs = randomDocs(between(3, 50));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            final SourceRowCursor rows = batch.rowCursor();
            final int row = between(1, docs.size() - 2);
            final SourceRow view = rows.advanceTo(row);
            if (randomBoolean()) {
                assertRow(docs, row, batch, view);
            }

            final SourceRowCursor ahead = rows.copy();
            expectThrows(IllegalArgumentException.class, () -> ahead.advanceTo(row - 1));
            for (int r = row; r < docs.size(); r++) {
                assertRow(docs, r, batch, ahead.advanceTo(r));
            }

            // the walk of the copy neither moved the original nor invalidated its row
            assertRow(docs, row, batch, view);
            final SourceRowCursor second = rows.copy();
            for (int r = row; r < docs.size(); r++) {
                assertRow(docs, r, batch, rows.advanceTo(r));
            }
            assertRow(docs, row, batch, second.advanceTo(row));
        }
    }

    public void testCopyBeforeFirstRow() throws IOException {
        final List<BytesReference> docs = randomDocs(between(1, 10));
        try (EscfBatch batch = EscfEncoder.encode(docs, XContentType.JSON)) {
            assertRow(docs, 0, batch, batch.rowCursor().copy().advanceTo(0));
        }
    }

    public void testColumnsOutOfRangeAreAbsent() throws IOException {
        try (EscfBatch batch = EscfEncoder.encode(randomDocs(1), XContentType.JSON)) {
            final SourceRow row = batch.rowCursor().advanceTo(0);
            final int col = randomBoolean() ? -1 : batch.columnCount();
            assertEquals(SourceValueType.ABSENT, row.getTypeByte(col));
            assertTrue(row.isAbsent(col));
            assertFalse(row.isNull(col));
        }
    }

    private static void assertRow(List<BytesReference> docs, int doc, EscfBatch batch, SourceRow row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(row, batch.schema(), builder);
            assertEquals("row " + doc, asMap(docs.get(doc)), asMap(BytesReference.bytes(builder)));
        }
    }

    private static Map<String, Object> asMap(BytesReference json) {
        return XContentHelper.convertToMap(json, false, XContentType.JSON).v2();
    }

    /**
     * Documents whose fields cover a column of each kind an encoder produces, each left out of some documents so the columns are
     * sparse. {@code id} is in every document and unique, so that no two rows read the same.
     */
    private static List<BytesReference> randomDocs(int count) {
        final List<BytesReference> docs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            final StringBuilder doc = new StringBuilder("{\"id\":").append(i);
            maybeAppend(doc, "d", randomFrom("1.5", "2.50", "-0.25"));
            maybeAppend(doc, "b", Boolean.toString(randomBoolean()));
            maybeAppend(doc, "s", "\"" + randomAlphaOfLength(between(0, 20)) + "\"");
            maybeAppend(doc, "u", randomFrom("7", "\"seven\"", "null", "true", "7.5"));
            maybeAppend(doc, "la", randomFrom("[]", "[1]", "[1,2,3]"));
            maybeAppend(doc, "sa", randomFrom("[\"a\"]", "[\"b\",\"\",\"ccc\"]"));
            maybeAppend(doc, "oa", randomFrom("[{\"x\":1}]", "[{\"x\":1},{\"y\":\"z\"}]"));
            docs.add(new BytesArray(doc.append('}').toString()));
        }
        return docs;
    }

    private static void maybeAppend(StringBuilder doc, String field, String value) {
        if (randomBoolean()) {
            doc.append(",\"").append(field).append("\":").append(value);
        }
    }
}
