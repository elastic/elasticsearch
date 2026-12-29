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
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.sourcebatch.SliceTestUtils.slice;

public class EscfFloatColumnTests extends ESTestCase {

    /**
     * Values read the same, one at a time and in bulk, however the payload is split into chunks: a column parsed from serialized
     * bytes starts wherever its payload does, so a chunk may end in the middle of a value.
     */
    public void testReadsValuesAcrossChunkBoundaries() {
        float[] values = randomFloats(between(1, 300));
        BytesReference payload = randomBoolean() ? new BytesArray(bytes(values)) : randomlyChunked(bytes(values));
        EscfFloatColumn column = new EscfFloatColumn(values.length, null, payload);

        for (int row = 0; row < values.length; row++) {
            assertEquals(SourceValueType.FLOAT, column.getTypeByte(row));
            assertEquals(Float.floatToRawIntBits(values[row]), Float.floatToRawIntBits(column.getFloatValue(row)));
            assertEquals(Float.floatToRawIntBits(values[row]), column.rawBits(row));
            assertEquals((double) values[row], column.getDoubleValue(row), 0d);
        }
        int from = between(0, values.length - 1);
        float[] read = new float[between(0, values.length - from)];
        EscfFloatColumn.FloatCursor cursor = new EscfFloatColumn.FloatCursor(column);
        assertTrue(cursor.advanceTo(from));
        cursor.readFloats(read);
        for (int i = 0; i < read.length; i++) {
            assertEquals("element " + (from + i), Float.floatToRawIntBits(values[from + i]), Float.floatToRawIntBits(read[i]));
        }
        assertEquals(from, cursor.row());
        assertEquals(Float.floatToRawIntBits(values[from]), Float.floatToRawIntBits(cursor.floatValue()));
    }

    /** {@code forEachRawBits} passes every slot in order, however the bytes are split into chunks. */
    public void testForEachRawBitsAcrossChunkBoundaries() {
        float[] values = randomFloats(between(0, 300));
        List<Integer> bits = new ArrayList<>();
        int count = EscfFloatColumn.forEachRawBits(randomlyChunked(bytes(values)), bits::add);
        assertEquals(values.length, count);
        assertEquals(values.length, bits.size());
        for (int i = 0; i < values.length; i++) {
            assertEquals("slot " + i, Float.floatToRawIntBits(values[i]), (int) bits.get(i));
        }
    }

    public void testSliceAndColumnData() {
        float[] values = randomFloats(between(2, 50));
        EscfFloatColumn column = new EscfFloatColumn(values.length, null, new BytesArray(bytes(values)));
        int from = between(0, values.length - 1);
        int count = between(0, values.length - from);
        EscfColumn slice = slice(column, from, from + count);
        assertEquals(count, slice.docCount());
        for (int i = 0; i < count; i++) {
            assertEquals(values[from + i], slice.getFloatValue(i), 0f);
        }
        EscfColumnData data = slice.toColumnData();
        assertEquals(EscfColumnKind.FLOAT, data.kind());
        assertEquals(count * Float.BYTES, data.data().length());
        EscfColumn reparsed = EscfColumn.from(data);
        for (int i = 0; i < count; i++) {
            assertEquals(values[from + i], reparsed.getFloatValue(i), 0f);
        }
    }

    private static float[] randomFloats(int count) {
        float[] values = new float[count];
        for (int i = 0; i < count; i++) {
            values[i] = switch (between(0, 9)) {
                case 0 -> -0f;
                case 1 -> Float.MIN_VALUE;
                case 2 -> Float.MAX_VALUE;
                case 3 -> Float.intBitsToFloat(randomInt()); // any bits, NaNs and infinities included
                default -> randomFloat() * 2 - 1;
            };
        }
        return values;
    }

    private static byte[] bytes(float[] values) {
        byte[] bytes = new byte[values.length * Float.BYTES];
        for (int i = 0; i < values.length; i++) {
            ByteUtils.writeIntLE(Float.floatToRawIntBits(values[i]), bytes, i * Float.BYTES);
        }
        return bytes;
    }

    /** {@code bytes} split into chunks of random lengths, most of which end in the middle of a value. */
    private static BytesReference randomlyChunked(byte[] bytes) {
        List<BytesReference> chunks = new ArrayList<>();
        int pos = 0;
        while (pos < bytes.length) {
            int length = Math.min(between(1, 11), bytes.length - pos);
            chunks.add(new BytesArray(bytes, pos, length));
            pos += length;
        }
        return CompositeBytesReference.of(chunks.toArray(BytesReference[]::new));
    }
}
