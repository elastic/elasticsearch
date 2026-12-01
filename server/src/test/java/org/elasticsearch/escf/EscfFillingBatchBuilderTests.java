/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.escf.EscfFillingBatchBuilder.ROOT;

public class EscfFillingBatchBuilderTests extends ESTestCase {

    private static EscfFillingBatchBuilder newBuilder() {
        return new EscfFillingBatchBuilder(BytesRefRecycler.NON_RECYCLING_INSTANCE);
    }

    /** {@code hasValue} reflects only the current, uncommitted row. */
    public void testHasValueTracksCurrentRow() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            assertFalse(builder.hasValue(a));
            assertFalse(builder.hasValue(b));

            builder.longField(a, 1);
            assertTrue(builder.hasValue(a));
            assertFalse(builder.hasValue(b));
            builder.commitRow();

            assertFalse("a value from a committed row must not count", builder.hasValue(a));
            builder.longField(b, 2);
            assertFalse(builder.hasValue(a));
            assertTrue(builder.hasValue(b));
            builder.commitRow();

            EscfBatch batch = builder.build();
            assertEquals(2, batch.docCount());
        }
    }

    /** Writing a column twice within one row is still rejected for callers that don't check {@code hasValue}. */
    public void testDuplicateWriteWithoutCheckIsRejected() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            builder.longField(a, 1);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.longField(a, 2));
            assertEquals("Duplicate field [a]", e.getMessage());
        }
    }

    /** A fill covers exactly the rows committed between {@code prepareFill} and the fill, leaving the others absent. */
    public void testFillCoversRowsCommittedSincePrepareFill() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            builder.longField(a, 0);
            builder.commitRow();

            int fillFrom = builder.prepareFill();
            for (int i = 1; i <= 3; i++) {
                builder.longField(a, i);
                builder.commitRow();
            }
            builder.fillString(b, "shared", fillFrom);

            builder.longField(a, 4);
            builder.commitRow();

            try (EscfBatch batch = builder.build()) {
                assertEquals(5, batch.docCount());
                ObjectTupleCursor<BytesRef> cursor = batch.column(b).bytesRefCursor(false);
                List<Integer> docs = new ArrayList<>();
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    docs.add(doc);
                    assertEquals("shared", cursor.value().utf8ToString());
                }
                assertEquals(List.of(1, 2, 3), docs);
            }
        }
    }

    /** Filling an empty range writes nothing, so the column is not considered filled. */
    public void testFillOfEmptyRangeIsNoOp() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            int fillFrom = builder.prepareFill();
            builder.fillLong(b, 1, fillFrom);
            assertFalse(builder.isFilled(b, fillFrom));

            builder.longField(a, 1);
            builder.commitRow();
            try (EscfBatch batch = builder.build()) {
                assertEquals(1, batch.docCount());
            }
        }
    }

    /** {@code isFilled} reflects only the current range, and filling a column twice for it is rejected. */
    public void testIsFilledTracksCurrentRange() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            int firstRange = builder.prepareFill();
            builder.longField(a, 1);
            builder.commitRow();
            assertFalse(builder.isFilled(b, firstRange));
            builder.fillLong(b, 1, firstRange);
            assertTrue(builder.isFilled(b, firstRange));
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.fillLong(b, 2, firstRange));
            assertEquals("Duplicate field [b]", e.getMessage());

            int secondRange = builder.prepareFill();
            builder.longField(a, 2);
            builder.commitRow();
            assertFalse("a fill of a previous range must not count", builder.isFilled(b, secondRange));
            builder.fillLong(b, 2, secondRange);

            try (EscfBatch batch = builder.build()) {
                LongTupleCursor cursor = batch.column(b).longCursor();
                List<Long> values = new ArrayList<>();
                while (cursor.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                    values.add(cursor.longValue());
                }
                assertEquals(List.of(1L, 2L), values);
            }
        }
    }

    /** A filled column written by a row of the range is a duplicate. */
    public void testFillOfColumnWrittenInRangeIsRejected() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int fillFrom = builder.prepareFill();
            builder.longField(a, 1);
            builder.commitRow();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.fillLong(a, 2, fillFrom));
            assertEquals("Duplicate field [a]", e.getMessage());
        }
    }
}
