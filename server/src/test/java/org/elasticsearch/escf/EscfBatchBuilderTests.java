/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class EscfBatchBuilderTests extends ESTestCase {

    public void testScalars() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("i", 42L);
            row.longField("l", 10_000_000_000L);
            row.doubleField("d", 1.5);
            row.stringField("s", utf8("hello"));
            row.booleanField("b", true);
            row.booleanField("f", false);
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
                assertEquals(asMap("{\"i\":42,\"l\":10000000000,\"d\":1.5,\"s\":\"hello\",\"b\":true,\"f\":false}"), reconstruct(batch, 0));
            }
        }
    }

    public void testNestedObjects() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.startObject("user");
            row.stringField("name", utf8("alice"));
            row.longField("age", 30L);
            row.endObject();
            row.stringField("status", utf8("active"));
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(asMap("{\"user\":{\"name\":\"alice\",\"age\":30},\"status\":\"active\"}"), reconstruct(batch, 0));
            }
        }
    }

    public void testEmptyObject() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.emptyObject("empty");
            row.longField("x", 1L);
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(asMap("{\"empty\":{},\"x\":1}"), reconstruct(batch, 0));
            }
        }
    }

    public void testFixedLongArray() throws IOException {
        long[] longs = new long[] { 1L, 2L, 3L, 4L };
        byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.LONG, longs, new Object[4], 4);
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.arrayField("vals", SourceValueType.FIXED_ARRAY, packed);
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(asMap("{\"vals\":[1,2,3,4]}"), reconstruct(batch, 0));
            }
        }
    }

    public void testFixedDoubleArray() throws IOException {
        long[] numerics = new long[] {
            Double.doubleToRawLongBits(1.5),
            Double.doubleToRawLongBits(2.5),
            Double.doubleToRawLongBits(-3.25) };
        byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, numerics, new Object[3], 3);
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.arrayField("vals", SourceValueType.FIXED_ARRAY, packed);
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(asMap("{\"vals\":[1.5,2.5,-3.25]}"), reconstruct(batch, 0));
            }
        }
    }

    public void testAbsentBackfill() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            // Row 0: both "a" and "b" present
            EscfRowBuffer row = builder.beginRow();
            row.longField("a", 1L);
            row.stringField("b", utf8("hello"));
            row.finishRow();
            builder.commit(0);

            // Row 1: only "a" present; "b" must be absent (not null) in the batch
            row = builder.beginRow();
            row.longField("a", 2L);
            row.finishRow();
            builder.commit(0);

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(2, batch.docCount());
                assertEquals(asMap("{\"a\":1,\"b\":\"hello\"}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"a\":2}"), reconstruct(batch, 1));
            }
        }
    }

    public void testColumnsWrittenWithoutTheRowBuffer() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column(0, "a");
            a.addLong(1L);
            a.addAbsent();
            a.addLongArray(new long[] { 2L, 3L }, 2);
            EscfColumnBuilder b = builder.column(0, "b");
            b.addString(utf8("hello"));
            b.addAbsents(2);
            assertEquals(0, builder.commitRows(0, 3));
            assertEquals(3, builder.docCount(0));

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"a\":1,\"b\":\"hello\"}"), reconstruct(batch, 0));
                assertEquals(asMap("{}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"a\":[2,3]}"), reconstruct(batch, 2));
            }
        }
    }

    public void testColumnAddedAfterRowsWereCommittedIsAbsentInThem() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            builder.column(0, "a").addLong(1L);
            builder.commitRows(0, 1);
            // "a" is not written for these rows and "b" is new
            EscfColumnBuilder b = builder.column(0, "b");
            b.addBoolean(true);
            b.addBoolean(false);
            assertEquals(1, builder.commitRows(0, 2));

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"a\":1}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"b\":true}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"b\":false}"), reconstruct(batch, 2));
            }
        }
    }

    public void testColumnsAndStagedRowsOnTheSamePartition() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("a", 1L);
            row.finishRow();
            builder.commit(0);

            builder.column(0, "a").addLong(2L);
            // More leaves than the row buffer has staged so far
            for (int c = 0; c < 40; c++) {
                builder.column(0, "c" + c).addLong(c);
            }
            builder.commitRows(0, 1);

            row = builder.beginRow();
            row.longField("c39", 7L);
            row.longField("a", 3L);
            row.finishRow();
            assertEquals(2, builder.commit(0));

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"a\":1}"), reconstruct(batch, 0));
                assertEquals(2, reconstruct(batch, 1).get("a"));
                assertEquals(41, reconstruct(batch, 1).size());
                assertEquals(asMap("{\"a\":3,\"c39\":7}"), reconstruct(batch, 2));
            }
        }
    }

    /** A row that is skipped, and not written as absent, leaves the values after it one row early. */
    public void testColumnWithFewerRowsThanCommittedTripsAnAssertion() {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column(0, "a");
            a.addLong(1L);
            a.addLong(3L);
            AssertionError e = expectThrows(AssertionError.class, () -> builder.commitRows(0, 3));
            assertEquals("column [a] was given [2] values for [3] rows", e.getMessage());
        }
    }

    public void testRowStagedWhileColumnsAreNotCommittedTripsAnAssertion() {
        try (EscfBatchBuilder builder = newBuilder()) {
            builder.column(0, "a").addLong(1L);
            AssertionError e = expectThrows(AssertionError.class, builder::beginRow);
            assertEquals("row staged while the columns of partition [0] are not committed", e.getMessage());
            builder.commitRows(0, 1);
            builder.beginRow();
        }
    }

    public void testSparseColumnUnderAnObjectIsAbsentInTheRowsItIsNotWrittenFor() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            int object = builder.object(EscfBatchBuilder.ROOT, "o");
            EscfColumnBuilder x = builder.sparseColumn(0, object, "x");
            x.addAbsent();
            x.addLong(2L);
            // The rows after the last value are not written
            builder.sparseColumn(0, object, "y").addBoolean(true);
            builder.commitRows(0, 3);

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"o\":{\"y\":true}}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"o\":{\"x\":2}}"), reconstruct(batch, 1));
                assertEquals(asMap("{}"), reconstruct(batch, 2));
            }
        }
    }

    public void testColumnWithMoreRowsThanCommittedIsRejected() {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column(0, "a");
            a.addLong(1L);
            a.addLong(2L);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> builder.commitRows(0, 1));
            assertEquals("column [a] has [1] more rows than the [1] committed", e.getMessage());
        }
    }

    public void testMultiplePartitions() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("x", 10L);
            row.finishRow();
            builder.commit(0);

            row = builder.beginRow();
            row.longField("x", 20L);
            row.finishRow();
            builder.commit(1);

            row = builder.beginRow();
            row.longField("x", 30L);
            row.finishRow();
            builder.commit(0);

            assertEquals(2, builder.docCount(0));
            assertEquals(1, builder.docCount(1));

            try (EscfBatch batch0 = builder.buildPartition(0)) {
                assertEquals(2, batch0.docCount());
                assertEquals(asMap("{\"x\":10}"), reconstruct(batch0, 0));
                assertEquals(asMap("{\"x\":30}"), reconstruct(batch0, 1));
            }
            try (EscfBatch batch1 = builder.buildPartition(1)) {
                assertEquals(1, batch1.docCount());
                assertEquals(asMap("{\"x\":20}"), reconstruct(batch1, 0));
            }
        }
    }

    public void testNullField() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.nullField("a");
            row.longField("b", 5L);
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(asMap("{\"a\":null,\"b\":5}"), reconstruct(batch, 0));
            }
        }
    }

    /**
     * Mirrors the Jackson fallback after a failed SIMD parse: {@code beginRow()} without
     * {@code finishRow()} leaves the row unstaged; a subsequent {@code beginRow()} resets scratch
     * so the completed row does not inherit partial field values.
     */
    public void testBeginRowResetsUnfinishedRow() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("a", 999L);
            row.longField("b", 888L);
            assertFalse(row.isStarted());
            expectThrows(IllegalStateException.class, () -> builder.commit(0));

            row = builder.beginRow();
            row.longField("a", 1L);
            row.longField("b", 2L);
            row.finishRow();
            builder.commit(0);

            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(1, batch.docCount());
                assertEquals(asMap("{\"a\":1,\"b\":2}"), reconstruct(batch, 0));
            }
        }
    }

    /** Rows of one shape, so every field after the first row is predicted correctly. */
    public void testRepeatedShapeRoundTrips() throws IOException {
        assertRoundTrip("""
            {"a":1, "obj":{"x":2, "y":3.5}, "b":"s1", "d":0.1}""", """
            {"a":4, "obj":{"x":5, "y":6.5}, "b":"s2", "d":0.2}""", """
            {"a":7, "obj":{"x":8, "y":9.5}, "b":"s3", "d":0.3}""", """
            {"a":10, "obj":{"x":11, "y":12.5}, "b":"s4", "d":0.4}""");
    }

    /** Fields written in a different order than the schema lists them, so the predicted field is wrong every time. */
    public void testReorderedFieldsRoundTrip() throws IOException {
        assertRoundTrip("""
            {"a":1, "b":2, "c":3}""", """
            {"b":4, "a":5, "c":6}""", """
            {"c":7, "b":8, "a":9}""", """
            {"a":10, "b":11, "c":12}""");
    }

    /**
     * A leaf name shared by the root and a nested object. After the root {@code name} the next prediction is
     * {@code obj.name}, which has the right name but the wrong parent, and must not be taken.
     */
    public void testSameLeafNameUnderDifferentParents() throws IOException {
        assertRoundTrip("""
            {"name":"top1", "obj":{"name":"inner1"}}""", """
            {"obj":{"name":"inner2"}, "name":"top2"}""", """
            {"name":"top3"}""", """
            {"obj":{"name":"inner4"}}""", """
            {"name":"top5", "obj":{"name":"inner5"}}""");
    }

    /**
     * The schema lists {@code a, obj.x, b}. A row without {@code obj} predicts {@code obj.x} for {@code b}, which has
     * the wrong name and parent.
     */
    public void testOmittedNestedObjectBetweenFields() throws IOException {
        assertRoundTrip("""
            {"a":1, "obj":{"x":2}, "b":3}""", """
            {"a":4, "b":5}""", """
            {"b":6, "a":7}""", """
            {"a":8, "obj":{"x":9}, "b":10}""");
    }

    /**
     * Rows that start at different fields than the schema's first one, after rows that ended deep in the schema.
     * Predictions start over at every row, so no row may be affected by where the previous one stopped.
     */
    public void testRowsStartAtDifferentFields() throws IOException {
        assertRoundTrip("""
            {"a":1, "b":2, "c":3, "obj":{"x":4}}""", """
            {"obj":{"x":5}}""", """
            {"c":6}""", """
            {"c":7, "a":8}""", """
            {"b":9, "obj":{"x":10}, "a":11}""");
    }

    /** Nested objects reordered, repeated under two parents, and empty, so the predicted non-leaf is wrong or has another parent. */
    public void testNestedObjectPredictions() throws IOException {
        assertRoundTrip("""
            {"o1":{"a":1}, "o2":{"a":2}}""", """
            {"o2":{"a":3}, "o1":{"a":4}}""", """
            {"p":{"inner":{"v":5}}, "q":{"inner":{"v":6}}}""", """
            {"q":{"inner":{"v":7}}, "p":{"inner":{"v":8}}}""", """
            {"q":{"inner":{"v":9}}}""", """
            {"e":{}, "x":10}""", """
            {"x":11, "e":{}}""");
    }

    /**
     * New fields appear after the schema has been established: in the middle of a known shape, where the predicted
     * index holds another field, and at the end of the schema, where the predicted index is past it.
     */
    public void testSchemaGrowsMidBatch() throws IOException {
        assertRoundTrip("""
            {"a":1, "b":2, "c":3}""", """
            {"a":4, "new":5, "b":6, "c":7}""", """
            {"a":8, "b":9, "c":10, "new":11}""", """
            {"a":12, "new":13, "b":14, "c":15}""", """
            {"a":16, "b":17, "c":18, "last":19}""");
    }

    /** A field written twice in a row is rejected, however the prediction for it turns out. */
    public void testDuplicateFieldIsRejected() throws IOException {
        // Empty schema: the field is added by the first write and found by the second.
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("a", 1L);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> row.longField("a", 2L));
            assertEquals("Duplicate field [a]", e.getMessage());
        }
        // Known schema: after "a" the predicted field is "b", so the duplicate is found by the lookup.
        // Likewise for a duplicate that is not adjacent.
        for (boolean adjacent : new boolean[] { true, false }) {
            try (EscfBatchBuilder builder = newBuilder()) {
                EscfRowBuffer first = builder.beginRow();
                first.longField("a", 1L);
                first.longField("b", 2L);
                first.finishRow();
                builder.commit(0);

                EscfRowBuffer row = builder.beginRow();
                row.longField("a", 3L);
                if (adjacent == false) {
                    row.longField("b", 4L);
                }
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> row.longField("a", 5L));
                assertEquals("Duplicate field [a]", e.getMessage());
            }
        }
    }

    /**
     * Rows that repeat a shape, drop fields, reorder fields, or reuse a field name under another parent must all come
     * back as written: the row buffer's guess at which schema field comes next may be wrong, but never changes the result.
     * The cases above pin the interesting shapes; this one mixes them at random.
     */
    public void testRowsWithChangingShapesRoundTrip() throws IOException {
        String[] top = { "a", "b", "c", "d", "name", "id" };
        String[] nested = { "name", "id", "x" };
        int rows = randomIntBetween(50, 200);
        List<Map<String, Object>> expected = new ArrayList<>();
        try (EscfBatchBuilder builder = newBuilder()) {
            for (int r = 0; r < rows; r++) {
                // Per row: whether to keep the usual order, drop some fields, or shuffle.
                int mode = randomIntBetween(0, 3);
                List<String> topNames = new ArrayList<>(Arrays.asList(top));
                List<String> nestedNames = new ArrayList<>(Arrays.asList(nested));
                if (mode == 1) {
                    topNames.removeIf(n -> randomBoolean());
                    nestedNames.removeIf(n -> randomBoolean());
                } else if (mode == 2) {
                    Collections.shuffle(topNames, random());
                    Collections.shuffle(nestedNames, random());
                } else if (mode == 3) {
                    Collections.reverse(topNames);
                }
                boolean withNested = mode != 1 || randomBoolean();
                Map<String, Object> doc = new LinkedHashMap<>();
                EscfRowBuffer row = builder.beginRow();
                int insertNestedAt = randomIntBetween(0, topNames.size());
                for (int i = 0; i <= topNames.size(); i++) {
                    if (i == insertNestedAt && withNested && nestedNames.isEmpty() == false) {
                        Map<String, Object> inner = new LinkedHashMap<>();
                        row.startObject("obj");
                        for (String n : nestedNames) {
                            long v = randomLong();
                            row.longField(n, v);
                            inner.put(n, v);
                        }
                        row.endObject();
                        doc.put("obj", inner);
                    }
                    if (i < topNames.size()) {
                        String n = topNames.get(i);
                        long v = randomLong();
                        row.longField(n, v);
                        doc.put(n, v);
                    }
                }
                row.finishRow();
                builder.commit(0);
                expected.add(normalize(doc));
            }
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(rows, batch.docCount());
                for (int r = 0; r < rows; r++) {
                    assertEquals("row " + r, expected.get(r), reconstruct(batch, r));
                }
            }
        }
    }

    public void testRamBytesUsed() {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        try (EscfBatchBuilder builder = newBuilder()) {
            assertEquals(0, builder.ramBytesUsed());
            EscfRowBuffer row = builder.beginRow();
            row.longField("l", 1);
            row.stringField("s", utf8("a"));
            row.finishRow();
            builder.commit(0);
            // every column holds a page from its first row
            long oneRow = builder.ramBytesUsed();
            assertThat(oneRow, greaterThanOrEqualTo(2L * pageSize));

            int length = 100;
            int rows = 4 * pageSize / length;
            for (int i = 0; i < rows; i++) {
                row = builder.beginRow();
                row.longField("l", i);
                row.stringField("s", utf8(randomAlphaOfLength(length)));
                row.finishRow();
                builder.commit(0);
            }
            // the string bytes, their offsets and the longs
            assertThat(builder.ramBytesUsed(), greaterThanOrEqualTo((long) rows * (length + Integer.BYTES + Long.BYTES)));

            builder.buildPartition(0).close();
            assertEquals(0, builder.ramBytesUsed());
        }
    }

    public void testRamBytesUsedOfALongColumn() {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        int rows = between(1, 10_000);
        try (EscfBatchBuilder builder = newBuilder()) {
            for (int i = 0; i < rows; i++) {
                EscfRowBuffer row = builder.beginRow();
                row.longField("l", i);
                row.finishRow();
                builder.commit(0);
            }
            // eight bytes a row, in whole pages
            long pages = Math.max(1, ((long) rows * Long.BYTES + pageSize - 1) / pageSize);
            assertEquals(EscfBatch.BASE_RAM_BYTES_USED + pages * pageSize, builder.ramBytesUsed());
        }
    }

    public void testRamBytesUsedOfABooleanColumn() {
        int rows = between(1, 10_000);
        try (EscfBatchBuilder builder = newBuilder()) {
            for (int i = 0; i < rows; i++) {
                EscfRowBuffer row = builder.beginRow();
                // the bitset is allocated on the first true value, so the last row holds one
                row.booleanField("b", i == rows - 1 || randomBoolean());
                row.finishRow();
                builder.commit(0);
            }
            // a bit a row, in a bitset that grows a little ahead
            long values = builder.ramBytesUsed() - EscfBatch.BASE_RAM_BYTES_USED;
            assertThat(values, greaterThanOrEqualTo((long) rows / Byte.SIZE));
            assertThat(values, lessThanOrEqualTo((long) rows / Byte.SIZE * 2 + 128));
        }
    }

    public void testRamBytesUsedOfAnArrayColumn() {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        try (EscfBatchBuilder builder = newBuilder()) {
            int rows = between(1, 100);
            for (int i = 0; i < rows; i++) {
                long[] longs = new long[] { i, i + 1, i + 2 };
                byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.LONG, longs, new Object[3], 3);
                EscfRowBuffer row = builder.beginRow();
                row.arrayField("a", SourceValueType.FIXED_ARRAY, packed);
                row.finishRow();
                builder.commit(0);
            }
            // the elements take a page of their own
            assertThat(builder.ramBytesUsed(), greaterThanOrEqualTo(EscfBatch.BASE_RAM_BYTES_USED + pageSize));
        }
    }

    public void testRamBytesUsedOfAUnionColumn() {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        try (EscfBatchBuilder builder = newBuilder()) {
            int rows = between(2, 100);
            for (int i = 0; i < rows; i++) {
                EscfRowBuffer row = builder.beginRow();
                // mixed kinds make a union
                if (i % 2 == 0) {
                    row.longField("u", i);
                } else {
                    row.stringField("u", utf8("v" + i));
                }
                row.finishRow();
                builder.commit(0);
            }
            assertThat(builder.ramBytesUsed(), greaterThanOrEqualTo(EscfBatch.BASE_RAM_BYTES_USED + pageSize));
        }
    }

    public void testRamBytesUsedCountsDoubleSpellings() {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.doubleField("d", 1.0);
            row.finishRow();
            builder.commit(0);
            long plain = builder.ramBytesUsed();

            row = builder.beginRow();
            row.doubleField("d", 1.0, utf8("1.00"));
            row.finishRow();
            builder.commit(0);
            // the spellings take pages of their own
            assertThat(builder.ramBytesUsed(), greaterThanOrEqualTo(plain + pageSize));
        }
    }

    public void testRamBytesUsedCoversTheBuiltBatch() {
        try (EscfBatchBuilder builder = newBuilder()) {
            int rows = between(1, 2000);
            for (int i = 0; i < rows; i++) {
                EscfRowBuffer row = builder.beginRow();
                if (randomBoolean()) {
                    row.longField("long", i);
                }
                if (randomBoolean()) {
                    row.stringField("string", utf8(randomAlphaOfLength(between(0, 20))));
                }
                row.booleanField("bool", randomBoolean());
                // mixed kinds make a union
                if (randomBoolean()) {
                    row.longField("mixed", i);
                } else {
                    row.stringField("mixed", utf8("v" + i));
                }
                row.finishRow();
                builder.commit(0);
            }
            long held = builder.ramBytesUsed();
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertThat(held, greaterThanOrEqualTo(batch.ramBytesUsed()));
            }
        }
    }

    public void testStreamedBinaryMatchesCopiedBinary() throws IOException {
        int rows = between(1, 50);
        List<BytesRef> values = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            values.add(i > 0 && rarely() ? null : new BytesRef(randomByteArrayOfLength(between(0, 2048))));
        }
        try (EscfBatchBuilder streamed = newBuilder(); EscfBatchBuilder copied = newBuilder()) {
            for (BytesRef value : values) {
                EscfRowBuffer s = streamed.beginRow();
                EscfRowBuffer c = copied.beginRow();
                if (value != null) {
                    s.binaryField("b", out -> out.writeBytes(value.bytes, value.offset, value.length));
                    c.binaryField("b", value);
                }
                s.finishRow();
                c.finishRow();
                streamed.commit(0);
                copied.commit(0);
            }
            try (EscfBatch s = streamed.buildPartition(0); EscfBatch c = copied.buildPartition(0)) {
                assertEquals(EscfColumnKind.BINARY, s.column(0).kind());
                assertEquals(binaryValues(c.column(0), rows), binaryValues(s.column(0), rows));
            }
        }
    }

    public void testStreamedBinaryOnUnionColumn() throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            EscfRowBuffer row = builder.beginRow();
            row.longField("b", 1L);
            row.finishRow();
            builder.commit(0);
            row = builder.beginRow();
            row.binaryField("b", out -> out.writeBytes(new byte[] { 1, 2, 3 }, 0, 3));
            row.finishRow();
            builder.commit(0);
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(2, batch.docCount());
                assertEquals(EscfColumnKind.UNION, batch.column(0).kind());
            }
        }
    }

    private static List<BytesRef> binaryValues(EscfColumn column, int rows) {
        List<BytesRef> values = new ArrayList<>(Collections.nCopies(rows, null));
        ObjectTupleCursor<BytesRef> cursor = column.bytesRefCursor(true);
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            values.set(doc, BytesRef.deepCopyOf(cursor.value()));
        }
        return values;
    }

    private static EscfBatchBuilder newBuilder() {
        Recycler<BytesRef> recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        return new EscfBatchBuilder(recycler);
    }

    private static Map<String, Object> reconstruct(EscfBatch batch, int row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(batch.row(row), batch.schema(), builder);
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        }
    }

    /**
     * Writes each JSON document as a row, in the order its fields appear, to one partition and checks that every row
     * reconstructs to the same document.
     */
    private static void assertRoundTrip(String... docs) throws IOException {
        try (EscfBatchBuilder builder = newBuilder()) {
            for (String doc : docs) {
                EscfRowBuffer row = builder.beginRow();
                writeFields(row, asOrderedMap(doc));
                row.finishRow();
                builder.commit(0);
            }
            try (EscfBatch batch = builder.buildPartition(0)) {
                assertEquals(docs.length, batch.docCount());
                for (int r = 0; r < docs.length; r++) {
                    assertEquals("row " + r, asMap(docs[r]), reconstruct(batch, r));
                }
            }
        }
    }

    /**
     * Writes the entries of a parsed document: integers as longs, doubles, strings, and maps as nested (or empty)
     * objects. Any other value type fails the test rather than being written as something else.
     */
    private static void writeFields(EscfRowBuffer row, Map<?, ?> fields) {
        for (Map.Entry<?, ?> entry : fields.entrySet()) {
            String name = (String) entry.getKey();
            Object value = entry.getValue();
            if (value instanceof Map<?, ?> nested) {
                if (nested.isEmpty()) {
                    row.emptyObject(name);
                } else {
                    row.startObject(name);
                    writeFields(row, nested);
                    row.endObject();
                }
            } else if (value instanceof Double number) {
                row.doubleField(name, number);
            } else if (value instanceof Integer || value instanceof Long) {
                row.longField(name, ((Number) value).longValue());
            } else if (value instanceof String string) {
                row.stringField(name, utf8(string));
            } else {
                throw new AssertionError("unsupported test value [" + value + "] for [" + name + "]");
            }
        }
    }

    /**
     * Round-trips an expected document through JSON so its numbers get the same {@code Integer}/{@code Long} typing the
     * parser gives {@link #reconstruct}: a {@code Long} within the int range would otherwise never equal the {@code Integer}.
     */
    private static Map<String, Object> normalize(Map<String, Object> doc) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder().map(doc)) {
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        }
    }

    private static Map<String, Object> asOrderedMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), true, XContentType.JSON).v2();
    }

    private static Map<String, Object> asMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    private static XContentString.UTF8Bytes utf8(String s) {
        return new XContentString.UTF8Bytes(s.getBytes(StandardCharsets.UTF_8));
    }
}
