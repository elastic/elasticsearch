/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Incremental serializer for KEY_VALUE binary blobs ({@code key_length(i32) + key + type(u8) + data}).
 * Wire format matches {@link SourceBatchEncodeHelper#serializeKeyValue}.
 */
public final class KeyValueWriter implements ObjectFieldSink {

    private byte[] buffer = new byte[64];
    private int length;
    /** Where the length of each open nested object goes, innermost last. */
    private int[] openLengths = new int[4];
    private int openDepth;

    private KeyValueWriter() {}

    /** Creates a writer for a standalone object payload (no enclosing field key). */
    public static KeyValueWriter forObjectPayload() {
        return new KeyValueWriter();
    }

    /** Discards what was written, keeping the buffer for the next object. */
    public void reset() {
        length = 0;
        openDepth = 0;
    }

    public byte[] toBytes() {
        if (openDepth != 0) {
            throw new IllegalStateException("unfinished nested object (depth=" + openDepth + ")");
        }
        return Arrays.copyOf(buffer, length);
    }

    public void writeStringField(String fieldName, byte[] buf, int off, int len) {
        writeKey(fieldName);
        writeStringValue(buf, off, len);
    }

    /** Writes a string field whose value is copied, and unescaped if it is raw JSON, straight into this writer. */
    public void writeStringField(String fieldName, Utf8Value value) {
        writeKey(fieldName);
        ensureCapacity(1 + Integer.BYTES + value.maxLength() + SimdJsonSupport.DESTINATION_PADDING);
        buffer[length++] = SourceValueType.STRING;
        int lengthAt = length;
        length += Integer.BYTES;
        int valueLength = value.copyTo(buffer, length);
        ByteUtils.writeIntLE(valueLength, buffer, lengthAt);
        length += valueLength;
    }

    public void writeIntField(String fieldName, int value) {
        writeKey(fieldName);
        writeIntValue(value);
    }

    public void writeLongField(String fieldName, long value) {
        writeKey(fieldName);
        writeLongValue(value);
    }

    public void writeFloatField(String fieldName, float value) {
        writeKey(fieldName);
        writeFloatValue(value);
    }

    public void writeDoubleField(String fieldName, double value) {
        writeKey(fieldName);
        writeDoubleValue(value);
    }

    /**
     * Writes a double together with {@code lexicalForm}, the client's spelling when it is not the canonical
     * {@code Double.toString} rendering of {@code value}; a {@code null} spelling writes a plain double.
     */
    public void writeDoubleField(String fieldName, double value, @Nullable XContentString.UTF8Bytes lexicalForm) {
        writeKey(fieldName);
        if (lexicalForm == null) {
            writeDoubleValue(value);
        } else {
            writeDoubleTextValue(value, lexicalForm);
        }
    }

    public void writeBooleanField(String fieldName, boolean value) {
        writeKey(fieldName);
        writeBooleanValue(value);
    }

    public void writeNullField(String fieldName) {
        writeKey(fieldName);
        writeNullValue();
    }

    public void writeEmptyObjectField(String fieldName) {
        writeKey(fieldName);
        writeEmptyObjectValue();
    }

    public void writeArrayField(String fieldName, SourceBatchEncodeHelper.PackedArray array) {
        writeKey(fieldName);
        writeArrayValue(array);
    }

    public void writeNestedObjectField(String fieldName, byte[] nestedKvBytes) {
        writeKey(fieldName);
        writeNestedObjectValue(nestedKvBytes);
    }

    @Override
    public void longField(ObjectField field, long value) {
        writeLongField(field.name(), value);
    }

    @Override
    public void doubleField(ObjectField field, double value) {
        writeDoubleField(field.name(), value);
    }

    @Override
    public void stringField(ObjectField field, XContentString.UTF8Bytes value) {
        writeStringField(field.name(), value.bytes(), value.offset(), value.length());
    }

    @Override
    public void nullField(ObjectField field) {
        writeNullField(field.name());
    }

    @Override
    public void longArrayField(ObjectField field, long[] values, int count) {
        writeFixedArrayField(field.name(), SourceValueType.LONG, values, count);
    }

    @Override
    public void doubleArrayField(ObjectField field, long[] rawBits, int count) {
        writeFixedArrayField(field.name(), SourceValueType.DOUBLE, rawBits, count);
    }

    @Override
    public void startObject(ObjectField field) {
        beginObjectField(field.name());
    }

    @Override
    public void endObject() {
        endObjectField();
    }

    private void writeFixedArrayField(String name, byte type, long[] values, int count) {
        byte[] packed = SourceBatchEncodeHelper.packFixedArray(type, values, new Object[count], count);
        writeArrayField(name, new SourceBatchEncodeHelper.PackedArray(SourceValueType.FIXED_ARRAY, packed, null));
    }

    /** Opens a nested object field; call {@link #endObjectField()} when done. */
    public void beginObjectField(String fieldName) {
        writeKey(fieldName);
        ensureCapacity(1 + Integer.BYTES);
        buffer[length++] = SourceValueType.KEY_VALUE;
        if (openDepth == openLengths.length) {
            openLengths = Arrays.copyOf(openLengths, openLengths.length * 2);
        }
        openLengths[openDepth++] = length;
        length += Integer.BYTES;
    }

    public void endObjectField() {
        if (openDepth == 0) {
            throw new IllegalStateException("endObjectField called without matching beginObjectField");
        }
        int lengthAt = openLengths[--openDepth];
        ByteUtils.writeIntLE(length - lengthAt - Integer.BYTES, buffer, lengthAt);
    }

    private void writeKey(String fieldName) {
        int chars = fieldName.length();
        ensureCapacity(Integer.BYTES + chars);
        int keyAt = length + Integer.BYTES;
        for (int i = 0; i < chars; i++) {
            char c = fieldName.charAt(i);
            if (c >= 0x80) {
                writeNonAsciiKey(fieldName);
                return;
            }
            buffer[keyAt + i] = (byte) c;
        }
        ByteUtils.writeIntLE(chars, buffer, length);
        length = keyAt + chars;
    }

    private void writeNonAsciiKey(String fieldName) {
        byte[] keyBytes = fieldName.getBytes(StandardCharsets.UTF_8);
        writeInt(keyBytes.length);
        writeBytes(keyBytes, 0, keyBytes.length);
    }

    void writeStringValue(byte[] buf, int off, int len) {
        Objects.checkFromIndexSize(off, len, buf.length);
        writeByte(SourceValueType.STRING);
        writeInt(len);
        writeBytes(buf, off, len);
    }

    void writeIntValue(int value) {
        writeByte(SourceValueType.INT);
        writeInt(value);
    }

    void writeLongValue(long value) {
        writeByte(SourceValueType.LONG);
        writeLong(value);
    }

    void writeFloatValue(float value) {
        writeByte(SourceValueType.FLOAT);
        writeInt(Float.floatToRawIntBits(value));
    }

    void writeDoubleValue(double value) {
        writeByte(SourceValueType.DOUBLE);
        writeLong(Double.doubleToRawLongBits(value));
    }

    void writeDoubleTextValue(double value, XContentString.UTF8Bytes lexicalForm) {
        writeByte(SourceValueType.DOUBLE_TEXT);
        writeInt(Long.BYTES + lexicalForm.length());
        writeLong(Double.doubleToRawLongBits(value));
        writeBytes(lexicalForm.bytes(), lexicalForm.offset(), lexicalForm.length());
    }

    void writeBooleanValue(boolean value) {
        writeByte(value ? SourceValueType.TRUE : SourceValueType.FALSE);
    }

    void writeNullValue() {
        writeByte(SourceValueType.NULL);
    }

    void writeEmptyObjectValue() {
        writeByte(SourceValueType.KEY_VALUE);
        writeInt(0);
    }

    void writeNestedObjectValue(byte[] nestedKvBytes) {
        writeByte(SourceValueType.KEY_VALUE);
        writeInt(nestedKvBytes.length);
        writeBytes(nestedKvBytes, 0, nestedKvBytes.length);
    }

    void writeArrayValue(SourceBatchEncodeHelper.PackedArray array) {
        writeByte(array.arrayType());
        writeInt(array.packed().length);
        writeBytes(array.packed(), 0, array.packed().length);
    }

    private void writeByte(byte b) {
        ensureCapacity(1);
        buffer[length++] = b;
    }

    private void writeInt(int value) {
        ensureCapacity(Integer.BYTES);
        ByteUtils.writeIntLE(value, buffer, length);
        length += Integer.BYTES;
    }

    private void writeLong(long value) {
        ensureCapacity(Long.BYTES);
        ByteUtils.writeLongLE(value, buffer, length);
        length += Long.BYTES;
    }

    private void writeBytes(byte[] bytes, int offset, int count) {
        ensureCapacity(count);
        System.arraycopy(bytes, offset, buffer, length, count);
        length += count;
    }

    private void ensureCapacity(int more) {
        if (length + more > buffer.length) {
            buffer = ArrayUtil.grow(buffer, length + more);
        }
    }
}
