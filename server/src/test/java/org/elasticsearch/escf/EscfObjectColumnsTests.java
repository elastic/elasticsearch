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
import org.elasticsearch.index.mapper.GeoPointEscfSchema;
import org.elasticsearch.sourcebatch.KeyValueWriter;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class EscfObjectColumnsTests extends ESTestCase {

    private static final ObjectField L = new ObjectField("l", 0);
    private static final ObjectField D = new ObjectField("d", 1);
    private static final ObjectField S = new ObjectField("s", 2);
    private static final ObjectField N = new ObjectField("n", 3);
    private static final ObjectField LS = new ObjectField("ls", 4);
    private static final ObjectField DS = new ObjectField("ds", 5);
    private static final ObjectField A = new ObjectField("a", 0);
    private static final ObjectField B = new ObjectField("b", 1);
    private static final ObjectField A_AFTER = new ObjectField("a", 1);

    /** Every kind of field, written to a column each and into the payload of one object, reads back as the same object. */
    public void testFieldsReadBackTheSameFromColumnsAndFromAnObjectPayload() throws IOException {
        Map<String, Object> expected = asMap("""
            {"l": 7, "d": 1.5, "s": "text", "n": null, "ls": [1, 2, 3], "ds": [0.5, 2.5]}""");
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            writeEveryKind(columns);
            KeyValueWriter payload = KeyValueWriter.forObjectPayload();
            writeEveryKind(payload);
            builder.column("p").addKeyValue(payload.toBytes());
            builder.commitRows(1);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.l", "o.d", "o.s", "o.n", "o.ls", "o.ds", "p")));
                assertThat(reconstruct(batch, 0), equalTo(Map.of("o", expected, "p", expected)));
            }
        }
    }

    private static void writeEveryKind(ObjectFieldSink sink) {
        sink.longField(L, 7);
        sink.doubleField(D, 1.5);
        sink.stringField(S, utf8("text"));
        sink.nullField(N);
        // The arrays are longer than what is written of them
        sink.longArrayField(LS, new long[] { 1, 2, 3, 99 }, 3);
        sink.doubleArrayField(DS, new long[] { Double.doubleToRawLongBits(0.5), Double.doubleToRawLongBits(2.5), 99 }, 2);
    }

    /** A column is added when its field is first written, and a row that does not write it has no value for it. */
    public void testColumnsAreAddedWhenTheirFieldIsFirstWritten() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            // Row 0 writes nothing
            columns.row(1);
            columns.longField(A, 1);
            columns.row(2);
            columns.doubleField(B, 2.5);
            columns.row(4);
            columns.longField(A, 4);
            // Row 5 writes nothing, and the columns are not written up to it
            builder.commitRows(6);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.a", "o.b")));
                assertThat(reconstruct(batch, 0), equalTo(Map.of()));
                assertThat(reconstruct(batch, 1), equalTo(asMap("{\"o\": {\"a\": 1}}")));
                assertThat(reconstruct(batch, 2), equalTo(asMap("{\"o\": {\"b\": 2.5}}")));
                assertThat(reconstruct(batch, 3), equalTo(Map.of()));
                assertThat(reconstruct(batch, 4), equalTo(asMap("{\"o\": {\"a\": 4}}")));
                assertThat(reconstruct(batch, 5), equalTo(Map.of()));
            }
        }
    }

    /** Columns that are asked for and never written take no room in the batch, and neither does their object. */
    public void testObjectWithoutAWrittenFieldAddsNothing() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            builder.objectColumns("o");
            builder.column("k").addLong(1);
            builder.commitRows(1);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("k")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"k\": 1}")));
            }
        }
    }

    /** The rows of several runs keep their place, as a row is the index of the row in the batch. */
    public void testRowsOfLaterRuns() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns first = builder.objectColumns("o");
            first.row(0);
            first.longField(A, 1);
            builder.commitRows(2);
            EscfObjectColumns second = builder.objectColumns("o");
            second.row(builder.docCount() + 1);
            second.longField(A, 4);
            second.longField(B, 5);
            builder.commitRows(2);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.a", "o.b")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"o\": {\"a\": 1}}")));
                assertThat(reconstruct(batch, 1), equalTo(Map.of()));
                assertThat(reconstruct(batch, 2), equalTo(Map.of()));
                assertThat(reconstruct(batch, 3), equalTo(asMap("{\"o\": {\"a\": 4, \"b\": 5}}")));
            }
        }
    }

    /** A value that is not written as fields goes to a column with the name of the object, next to the columns of the fields. */
    public void testWholeValueNextToFields() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("p");
            columns.row(0);
            GeoPointEscfSchema.write(columns, 1.5, 2.5);
            columns.row(1);
            KeyValueWriter payload = KeyValueWriter.forObjectPayload();
            GeoPointEscfSchema.write(payload, 3.5, 4.5);
            columns.whole().addKeyValue(payload.toBytes());
            builder.commitRows(2);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("p.lat", "p.lon", "p")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"p\": {\"lat\": 1.5, \"lon\": 2.5}}")));
                assertThat(reconstruct(batch, 1), equalTo(asMap("{\"p\": {\"lat\": 3.5, \"lon\": 4.5}}")));
            }
        }
    }

    /** A field of an object below the object has its column under that object. */
    public void testFieldOfANestedObject() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            columns.longField(A, 1);
            int nested = columns.object(columns.object(), "n");
            columns.column(nested, "b").addLong(2);
            columns.column(columns.object(), "c").addLong(3);
            builder.commitRows(1);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.a", "o.n.b", "o.c")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"o\": {\"a\": 1, \"n\": {\"b\": 2}, \"c\": 3}}")));
            }
        }
    }

    /** The columns are found by the id of their field, so a sink is only given the fields of one field type. */
    public void testFieldsOfTwoFieldTypesTripAnAssertion() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            columns.longField(A, 1);
            AssertionError e = expectThrows(AssertionError.class, () -> columns.longField(L, 2));
            assertThat(e.getMessage(), equalTo("fields [a] and [l] share the id [0]"));
        }
    }

    /** An id past those seen so far is found too, as are the ones before it afterwards. */
    public void testFieldsWrittenOutOfTheOrderOfTheirIds() throws IOException {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            ObjectField last = new ObjectField("z", 40);
            columns.row(0);
            columns.longField(last, 1);
            columns.longField(B, 2);
            columns.row(1);
            columns.longField(A, 3);
            columns.longField(last, 4);
            builder.commitRows(2);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.z", "o.b", "o.a")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"o\": {\"z\": 1, \"b\": 2}}")));
                assertThat(reconstruct(batch, 1), equalTo(asMap("{\"o\": {\"z\": 4, \"a\": 3}}")));
            }
        }
    }

    /**
     * An object within the object is written the same to columns and into an object payload. Two of its fields with the same
     * name, each in its own object, are two fields.
     */
    public void testObjectsWithinTheObject() throws IOException {
        ObjectField top = new ObjectField("top", 0);
        ObjectField first = new ObjectField("first", 1);
        ObjectField firstValue = new ObjectField("value", 2, first);
        ObjectField inner = new ObjectField("inner", 3, first);
        ObjectField innerValue = new ObjectField("value", 4, inner);
        ObjectField second = new ObjectField("second", 5);
        ObjectField secondValue = new ObjectField("value", 6, second);
        ObjectField last = new ObjectField("last", 7);
        Map<String, Object> expected = asMap("""
            {"top": 1, "first": {"value": 2, "inner": {"value": 3}}, "second": {"value": 4}, "last": 5}""");
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            KeyValueWriter payload = KeyValueWriter.forObjectPayload();
            columns.row(0);
            for (ObjectFieldSink sink : List.of(columns, payload)) {
                sink.longField(top, 1);
                sink.startObject(first);
                sink.longField(firstValue, 2);
                sink.startObject(inner);
                sink.longField(innerValue, 3);
                sink.endObject();
                sink.endObject();
                sink.startObject(second);
                sink.longField(secondValue, 4);
                sink.endObject();
                sink.longField(last, 5);
            }
            builder.column("p").addKeyValue(payload.toBytes());
            builder.commitRows(1);
            try (EscfBatch batch = builder.build()) {
                assertThat(
                    leafs(batch),
                    equalTo(List.of("o.top", "o.first.value", "o.first.inner.value", "o.second.value", "o.last", "p"))
                );
                assertThat(reconstruct(batch, 0), equalTo(Map.of("o", expected, "p", expected)));
            }
        }
    }

    /** An object that is started and gets no field has no column, so it is absent, as a field that is not written is. */
    public void testObjectWithinTheObjectWithoutAFieldIsAbsent() throws IOException {
        ObjectField empty = new ObjectField("empty", 0);
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            columns.startObject(empty);
            columns.endObject();
            columns.longField(A_AFTER, 1);
            builder.commitRows(1);
            try (EscfBatch batch = builder.build()) {
                assertThat(leafs(batch), equalTo(List.of("o.a")));
                assertThat(reconstruct(batch, 0), equalTo(asMap("{\"o\": {\"a\": 1}}")));
            }
        }
    }

    /** The columns go by the parent of their field, so the objects are only started and ended to be checked. */
    public void testFieldOutsideItsObjectTripsAnAssertion() {
        ObjectField object = new ObjectField("object", 0);
        ObjectField value = new ObjectField("value", 1, object);
        ObjectField other = new ObjectField("other", 2);
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            AssertionError e = expectThrows(AssertionError.class, () -> columns.longField(value, 1));
            assertThat(e.getMessage(), equalTo("field [value] written outside the object that holds it"));

            columns.startObject(object);
            e = expectThrows(AssertionError.class, () -> columns.longField(other, 1));
            assertThat(e.getMessage(), equalTo("field [other] written outside the object that holds it"));
            e = expectThrows(AssertionError.class, () -> columns.startObject(object));
            assertThat(e.getMessage(), equalTo("object [object] started outside the object that holds it"));
            e = expectThrows(AssertionError.class, () -> columns.row(1));
            assertThat(e.getMessage(), equalTo("row set within the object [object], which is not ended"));
            columns.endObject();
            e = expectThrows(AssertionError.class, columns::endObject);
            assertThat(e.getMessage(), equalTo("no object to end"));
        }
    }

    public void testRowWrittenTwiceTripsAnAssertion() {
        try (EscfColumnBatchBuilder builder = newBuilder()) {
            EscfObjectColumns columns = builder.objectColumns("o");
            columns.row(0);
            columns.longField(A, 1);
            AssertionError e = expectThrows(AssertionError.class, () -> columns.longField(A, 2));
            assertThat(e.getMessage(), equalTo("row [0] is written twice"));
        }
    }

    private static EscfColumnBatchBuilder newBuilder() {
        return new EscfColumnBatchBuilder(new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY)));
    }

    private static XContentString.UTF8Bytes utf8(String value) {
        return new XContentString.UTF8Bytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private static List<String> leafs(EscfBatch batch) {
        List<String> leafs = new ArrayList<>();
        for (int c = 0; c < batch.columnCount(); c++) {
            leafs.add(batch.schema().getFullPath(c));
        }
        return leafs;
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
