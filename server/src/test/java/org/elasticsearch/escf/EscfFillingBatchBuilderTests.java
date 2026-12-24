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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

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

    /** Nested object fields are reused when declared again, and their leaves render under their parents. */
    public void testNestedObjectFields() throws IOException {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int outer = builder.objectField("outer", ROOT);
            int inner = builder.objectField("inner", outer);
            int x = builder.leafField("x", inner);
            int y = builder.leafField("y", outer);
            assertEquals(outer, builder.objectField("outer", ROOT));
            assertEquals(inner, builder.objectField("inner", outer));
            assertEquals(x, builder.leafField("x", inner));

            builder.longField(x, 1);
            builder.stringField(y, "a");
            builder.commitRow();
            builder.booleanField(x, true);
            builder.commitRow();

            try (EscfBatch batch = builder.build()) {
                assertEquals(Map.of("outer", Map.of("inner", Map.of("x", 1), "y", "a")), renderRow(batch, 0));
                assertEquals(Map.of("outer", Map.of("inner", Map.of("x", true))), renderRow(batch, 1));
            }
        }
    }

    /** A lazy leaf field is only registered once it is first resolved, so a batch that never writes it has no such column. */
    public void testLazyLeafField() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            builder.longField(a, 1);
            builder.commitRow();
            try (EscfBatch batch = builder.build()) {
                assertEquals(1, batch.schema().leafCount());
            }
        }
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int lazy = builder.lazyLeafField(EscfFillingBatchBuilder.NOT_REGISTERED, "lazy", ROOT);
            assertNotEquals(EscfFillingBatchBuilder.NOT_REGISTERED, lazy);
            assertEquals("a resolved lazy field is returned as is", lazy, builder.lazyLeafField(lazy, "lazy", ROOT));
            builder.longField(a, 1);
            builder.longField(lazy, 2);
            builder.commitRow();
            try (EscfBatch batch = builder.build()) {
                assertEquals(2, batch.schema().leafCount());
                assertEquals("lazy", batch.schema().getFullPath(lazy));
            }
        }
    }

    /** The columns of a structured value, as registered by a sub-schema factory. */
    private record RangeSchema(int fromColIdx, int toColIdx) {}

    /** A sub-schema is registered by its factory once per parent and name, and its fields render as an object. */
    public void testSubSchema() throws IOException {
        AtomicInteger creations = new AtomicInteger();
        SourceSchema.SubSchemaFactory<RangeSchema> factory = (schema, parentIdx, name) -> {
            creations.incrementAndGet();
            int range = schema.appendNonLeaf(name, parentIdx);
            return new RangeSchema(schema.appendLeaf("from", range), schema.appendLeaf("to", range));
        };
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int values = builder.objectField("values", ROOT);
            RangeSchema range = builder.getSubSchema(values, "range", factory);
            assertSame(range, builder.getSubSchema(values, "range", factory));
            assertEquals(1, creations.get());
            RangeSchema other = builder.getSubSchema(values, "other", factory);
            assertEquals(2, creations.get());

            builder.longField(range.fromColIdx(), 1);
            builder.longField(range.toColIdx(), 5);
            builder.doubleField(other.toColIdx(), 0.5);
            builder.commitRow();

            try (EscfBatch batch = builder.build()) {
                assertEquals(
                    Map.of("values", Map.of("range", Map.of("from", 1, "to", 5), "other", Map.of("to", 0.5))),
                    renderRow(batch, 0)
                );
            }
        }
    }

    /** Arrays can be written packed, per row or as a fill, and streamed element by element through {@code beginArray}. */
    public void testArrays() throws IOException {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int packed = builder.leafField("packed", ROOT);
            int filled = builder.leafField("filled", ROOT);
            int streamed = builder.leafField("streamed", ROOT);

            int fillFrom = builder.prepareFill();
            builder.arrayField(packed, packArray(1L, 2L, 3L));
            EscfColumnBuilder streamedValues = builder.beginArray(streamed);
            streamedValues.appendDouble(1.5);
            streamedValues.appendDouble(2.5);
            streamedValues.endArray();
            builder.commitRow();
            builder.arrayField(packed, packArray(4L));
            builder.commitRow();
            builder.fillArray(filled, packArray(7L, 8L), fillFrom);

            try (EscfBatch batch = builder.build()) {
                assertEquals(
                    Map.of("packed", List.of(1, 2, 3), "filled", List.of(7, 8), "streamed", List.of(1.5, 2.5)),
                    renderRow(batch, 0)
                );
                assertEquals(Map.of("packed", List.of(4), "filled", List.of(7, 8)), renderRow(batch, 1));
            }
        }
    }

    /**
     * A partially written row that is aborted is dropped from the built batch, and the indices returned by
     * {@code commitRow} are the rows' indices in that batch.
     */
    public void testAbortedRowIsDropped() throws IOException {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            builder.longField(a, 1);
            assertEquals(0, builder.commitRow());

            builder.longField(a, 2);
            builder.stringField(b, "aborted");
            builder.abortRow();
            assertFalse("an aborted row must not count as the current row", builder.hasValue(a));
            assertEquals(1, builder.docCount());

            builder.longField(a, 3);
            builder.booleanField(b, true);
            assertEquals(1, builder.commitRow());
            assertEquals(2, builder.docCount());

            try (EscfBatch batch = builder.build()) {
                assertEquals(2, batch.docCount());
                assertEquals(Map.of("a", 1), renderRow(batch, 0));
                assertEquals(Map.of("a", 3, "b", true), renderRow(batch, 1));
            }
        }
    }

    /** A row aborted while streaming an array leaves the column writable by the next row. */
    public void testAbortRowWithOpenArray() throws IOException {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            EscfColumnBuilder values = builder.beginArray(a);
            values.appendLong(1);
            builder.abortRow();

            values = builder.beginArray(a);
            values.appendLong(2);
            values.endArray();
            builder.commitRow();

            try (EscfBatch batch = builder.build()) {
                assertEquals(1, batch.docCount());
                assertEquals(Map.of("a", List.of(2)), renderRow(batch, 0));
            }
        }
    }

    /** Aborted rows of a fill range are dropped, and the fill still covers the committed rows around them. */
    public void testAbortRowInFillRange() throws IOException {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            int b = builder.leafField("b", ROOT);
            int fillFrom = builder.prepareFill();
            builder.abortRow();
            builder.longField(a, 1);
            builder.commitRow();
            builder.longField(a, 2);
            builder.abortRow();
            builder.longField(a, 3);
            builder.commitRow();
            builder.fillString(b, "shared", fillFrom);

            try (EscfBatch batch = builder.build()) {
                assertEquals(2, batch.docCount());
                assertEquals(Map.of("a", 1, "b", "shared"), renderRow(batch, 0));
                assertEquals(Map.of("a", 3, "b", "shared"), renderRow(batch, 1));
            }
        }
    }

    /** A batch whose rows were all aborted is empty. */
    public void testAllRowsAborted() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            int a = builder.leafField("a", ROOT);
            builder.longField(a, 1);
            builder.abortRow();
            builder.abortRow();
            assertEquals(0, builder.docCount());
            try (EscfBatch batch = builder.build()) {
                assertEquals(0, batch.docCount());
                assertEquals(1, batch.schema().leafCount());
            }
        }
    }

    /** {@code build()} hands the column buffers over to the batch, so a second call is rejected. */
    public void testBuildTwiceIsRejected() {
        try (EscfFillingBatchBuilder builder = newBuilder()) {
            builder.longField(builder.leafField("a", ROOT), 1);
            builder.commitRow();
            try (EscfBatch batch = builder.build()) {
                assertEquals(1, batch.docCount());
                IllegalStateException e = expectThrows(IllegalStateException.class, builder::build);
                assertEquals("build() already called", e.getMessage());
            }
        }
    }

    private static SourceBatchEncodeHelper.PackedArray packArray(long... values) {
        byte[] types = new byte[values.length];
        Arrays.fill(types, SourceValueType.LONG);
        return SourceBatchEncodeHelper.packAccumulatedElements(types, values, new Object[values.length], values.length, false);
    }

    private static Map<String, Object> renderRow(EscfBatch batch, int row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(batch.rowCursor().advanceTo(row), batch.schema(), builder);
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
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
