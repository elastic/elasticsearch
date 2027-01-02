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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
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
import java.util.Map;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class EscfColumnBatchBuilderTests extends ESTestCase {

    public void testColumns() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column("a");
            a.addLong(1L);
            a.addAbsent();
            a.addLong(2L);
            EscfColumnBuilder b = builder.column("b");
            b.addString(utf8("hello"));
            b.addAbsents(2);
            assertEquals(0, builder.commitRows(3));
            assertEquals(3, builder.docCount());

            try (EscfBatch batch = builder.build()) {
                assertEquals(3, batch.docCount());
                assertEquals(EscfColumnKind.LONG, batch.column(0).kind());
                assertEquals(asMap("{\"a\":1,\"b\":\"hello\"}"), reconstruct(batch, 0));
                assertEquals(asMap("{}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"a\":2}"), reconstruct(batch, 2));
            }
        }
    }

    /**
     * Single values and arrays of the same kind share an array column, whichever comes first and in whichever run of rows, so a
     * single value reads back as an array of one. An absent row stays absent and does not become an empty array.
     */
    public void testSingleValuesAndArraysShareAnArrayColumn() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder longs = builder.column("l");
            longs.addLong(1L);
            longs.addAbsent();
            EscfColumnBuilder strings = builder.column("s");
            strings.addAbsent();
            strings.addString(utf8("a"));
            builder.commitRows(2);

            longs = builder.column("l");
            longs.addLongArray(new long[] { 2L, 3L }, 2);
            longs.addLong(4L);
            strings = builder.column("s");
            strings.addString(utf8("b"));
            strings.addAbsent();
            builder.commitRows(2);

            try (EscfBatch batch = builder.build()) {
                assertEquals(EscfColumnKind.ARRAY, batch.column(0).kind());
                // a column without arrays keeps its single values
                assertEquals(EscfColumnKind.STRING, batch.column(1).kind());
                assertEquals(asMap("{\"l\":[1]}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"s\":\"a\"}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"l\":[2,3],\"s\":\"b\"}"), reconstruct(batch, 2));
                assertEquals(asMap("{\"l\":[4]}"), reconstruct(batch, 3));
            }
        }
    }

    /**
     * Booleans have no {@link EscfColumnKind#ARRAY} column, so single booleans and an array of booleans in a later run of rows
     * make a {@link EscfColumnKind#UNION}, whose single values stay single values.
     */
    public void testSingleBooleansAndAnArrayOfBooleansAreAUnion() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder bools = builder.column("b");
            bools.addBoolean(true);
            bools.addAbsent();
            builder.commitRows(2);
            bools = builder.column("b");
            addPacked(bools, new byte[] { SourceValueType.TRUE, SourceValueType.FALSE }, new Object[2]);
            bools.addBoolean(false);
            builder.commitRows(2);

            try (EscfBatch batch = builder.build()) {
                assertEquals(EscfColumnKind.UNION, batch.column(0).kind());
                assertEquals(asMap("{\"b\":true}"), reconstruct(batch, 0));
                assertEquals(asMap("{}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"b\":[true,false]}"), reconstruct(batch, 2));
                assertEquals(asMap("{\"b\":false}"), reconstruct(batch, 3));
            }
        }
    }

    /** An array whose elements are of different kinds makes a {@link EscfColumnKind#UNION}, even next to values of one of them. */
    public void testArrayOfMixedKindsIsAUnion() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder column = builder.column("m");
            column.addLong(1L);
            addPacked(column, new byte[] { SourceValueType.LONG, SourceValueType.STRING }, new Object[] { null, utf8("big") });
            builder.commitRows(2);

            try (EscfBatch batch = builder.build()) {
                assertEquals(EscfColumnKind.UNION, batch.column(0).kind());
                assertEquals(asMap("{\"m\":1}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"m\":[0,\"big\"]}"), reconstruct(batch, 1));
            }
        }
    }

    public void testSparseColumnUnderAnObjectIsAbsentInTheRowsItIsNotWrittenFor() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            int object = builder.object(EscfColumnBatchBuilder.ROOT, "o");
            EscfColumnBuilder x = builder.sparseColumn(object, "x");
            x.addAbsent();
            x.addLong(2L);
            // The rows after the last value are not written
            builder.sparseColumn(object, "y").addBoolean(true);
            builder.commitRows(3);

            try (EscfBatch batch = builder.build()) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"o\":{\"y\":true}}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"o\":{\"x\":2}}"), reconstruct(batch, 1));
                assertEquals(asMap("{}"), reconstruct(batch, 2));
            }
        }
    }

    /** The leaves under one object share it, in the same run of rows and in the next, and the dots of its name stay in the name. */
    public void testColumnsUnderAnObjectShareIt() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            for (int run = 0; run < 2; run++) {
                builder.columnUnder("load_time.histogram", "values").addLong(run);
                builder.columnUnder("load_time.histogram", "counts").addLong(10 + run);
                builder.column("load_time.p75").addLong(100 + run);
                builder.commitRows(1);
            }

            try (EscfBatch batch = builder.build()) {
                assertEquals(2, batch.docCount());
                assertEquals(asMap("{\"load_time.histogram\":{\"values\":0,\"counts\":10},\"load_time.p75\":100}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"load_time.histogram\":{\"values\":1,\"counts\":11},\"load_time.p75\":101}"), reconstruct(batch, 1));
                assertEquals(3, batch.schema().leafCount());
                // the root, and one object however many leaves and runs
                assertEquals(1 + 1, batch.schema().nonLeafCount());
                assertEquals("load_time.histogram.values", batch.schema().getFullPath(0));
            }
        }
    }

    /** Each dot of the path of a leaf starts an object within the object, which the leaves of the same start share. */
    public void testColumnUnderAnObjectWithADottedPathNestsIt() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            builder.columnUnder("h", "scale").addLong(0L);
            builder.columnUnder("h", "positive.indices").addLong(1L);
            builder.columnUnder("h", "positive.counts").addLong(2L);
            builder.columnUnder("h", "negative.deep.counts").addLong(3L);
            builder.commitRows(1);

            try (EscfBatch batch = builder.build()) {
                assertEquals(
                    asMap("{\"h\":{\"scale\":0,\"positive\":{\"indices\":1,\"counts\":2},\"negative\":{\"deep\":{\"counts\":3}}}}"),
                    reconstruct(batch, 0)
                );
                assertEquals(4, batch.schema().leafCount());
                assertEquals(1 + 4, batch.schema().nonLeafCount());
            }
        }
    }

    /** A leaf under an object that has no value in a row is absent in it, like a column of the top level. */
    public void testColumnUnderAnObjectIsAbsentInTheRowsItHasNoValueFor() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder x = builder.columnUnder("o", "x");
            x.addLong(1L);
            x.addAbsent();
            builder.columnUnder("o", "y").addBoolean(true);
            builder.columnUnder("o", "y").addBoolean(false);
            builder.commitRows(2);

            try (EscfBatch batch = builder.build()) {
                assertEquals(asMap("{\"o\":{\"x\":1,\"y\":true}}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"o\":{\"y\":false}}"), reconstruct(batch, 1));
            }
        }
    }

    public void testColumnAddedAfterRowsWereCommittedIsAbsentInThem() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            builder.column("a").addLong(1L);
            builder.commitRows(1);
            // "a" is not written for these rows and "b" is new
            EscfColumnBuilder b = builder.column("b");
            b.addBoolean(true);
            b.addBoolean(false);
            assertEquals(1, builder.commitRows(2));

            try (EscfBatch batch = builder.build()) {
                assertEquals(3, batch.docCount());
                assertEquals(asMap("{\"a\":1}"), reconstruct(batch, 0));
                assertEquals(asMap("{\"b\":true}"), reconstruct(batch, 1));
                assertEquals(asMap("{\"b\":false}"), reconstruct(batch, 2));
            }
        }
    }

    /** A row that is skipped, and not written as absent, leaves the values after it one row early. */
    public void testColumnWithFewerRowsThanCommittedTripsAnAssertion() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column("a");
            a.addLong(1L);
            a.addLong(3L);
            AssertionError e = expectThrows(AssertionError.class, () -> builder.commitRows(3));
            assertEquals("column [a] was given [2] values for [3] rows", e.getMessage());
        }
    }

    public void testColumnWithMoreRowsThanCommittedIsRejected() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfColumnBuilder a = builder.column("a");
            a.addLong(1L);
            a.addLong(2L);
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> builder.commitRows(1));
            assertEquals("column [a] has [1] more rows than the [1] committed", e.getMessage());
        }
    }

    public void testBuildTwiceIsRejected() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            builder.column("a").addLong(1L);
            builder.commitRows(1);
            builder.build().close();
            assertEquals(0, builder.ramBytesUsed());
            IllegalStateException e = expectThrows(IllegalStateException.class, builder::build);
            assertEquals("batch already built", e.getMessage());
        }
    }

    public void testRamBytesUsedCoversTheBuiltBatch() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            int runs = between(1, 5);
            for (int r = 0; r < runs; r++) {
                int rows = between(1, 500);
                EscfColumnBuilder longs = builder.column("long");
                EscfColumnBuilder strings = builder.column("string");
                for (int i = 0; i < rows; i++) {
                    if (randomBoolean()) {
                        longs.addAbsent();
                    } else if (rarely()) {
                        longs.addLongArray(new long[] { i, i + 1 }, 2);
                    } else {
                        longs.addLong(i);
                    }
                    if (randomBoolean()) {
                        strings.addAbsent();
                    } else {
                        strings.addString(utf8(randomAlphaOfLength(between(0, 20))));
                    }
                }
                builder.commitRows(rows);
            }
            long held = builder.ramBytesUsed();
            try (EscfBatch batch = builder.build()) {
                assertThat(held, greaterThanOrEqualTo(batch.ramBytesUsed()));
            }
        }
    }

    private static EscfColumnBatchBuilder newBuilder() {
        return new EscfColumnBatchBuilder(new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY)));
    }

    /** Adds an array of elements of {@code types}, packed as a caller with values of mixed or boolean kinds packs them. */
    private static void addPacked(EscfColumnBuilder column, byte[] types, Object[] vars) {
        SourceBatchEncodeHelper.PackedArray packed = SourceBatchEncodeHelper.packAccumulatedElements(
            types,
            new long[types.length],
            vars,
            types.length,
            false
        );
        column.addArray(packed.arrayType(), packed.packed());
    }

    private static XContentString.UTF8Bytes utf8(String value) {
        return new XContentString.UTF8Bytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private static Map<String, Object> asMap(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    private static Map<String, Object> reconstruct(EscfBatch batch, int row) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            SourceRowToXContent.writeRow(batch.rowCursor().advanceTo(row), batch.schema(), builder);
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        }
    }
}
