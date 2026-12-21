/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A forward-only reader over a key-value structure in the batch key-value format (see {@link SourceBatchEncodeHelper}).
 *
 * <p>Layout: a sequence of entries, each being:
 * <pre>
 * key_length(i32 LE) | key_bytes(UTF-8) | value_type(u8) | value_data
 * </pre>
 *
 * <p>Value data sizes follow the same rules as {@link InlineArrayReader} elements:
 * INT/FLOAT=4 bytes LE, LONG/DOUBLE=8 bytes LE, STRING=i32 length LE + UTF-8 bytes,
 * NULL/TRUE/FALSE=0 bytes, KEY_VALUE/UNION_ARRAY/FIXED_ARRAY=i32 length LE + payload bytes,
 * DOUBLE_TEXT=i32 length LE + f64 LE + UTF-8 bytes of the client's spelling.
 *
 * <p>Usage: call {@link #next()} to advance to each entry, then use {@link #key()} and the
 * appropriate value accessor. {@code next()} handles all positioning — value accessors are
 * pure reads and do not advance the cursor.
 */
public final class KeyValueReader {

    private final byte[] data;
    private final int endOffset;

    private int pos;
    private String currentKey;
    private byte currentType;
    private int dataStart; // start of current value's data (past type byte)
    private int dataEnd;   // end of current value's data (next entry starts here)

    /**
     * Creates a key-value reader.
     * @param data the packed KV bytes
     * @param offset start offset in data
     * @param length total byte length of the KV payload
     */
    public KeyValueReader(byte[] data, int offset, int length) {
        this.data = data;
        this.endOffset = offset + length;
        this.pos = offset;
        this.dataEnd = offset;
    }

    /** Creates a key-value reader over the full byte array. */
    public KeyValueReader(byte[] data) {
        this(data, 0, data.length);
    }

    /**
     * Advances to the next key-value entry. Returns false when all bytes have been consumed.
     * Handles all positioning — any unconsumed data from the previous entry is skipped automatically.
     * After calling this, use {@link #key()} to get the key and {@link #type()} to get the
     * value type, then call the appropriate value accessor.
     */
    public boolean next() {
        pos = dataEnd;
        if (pos >= endOffset) {
            return false;
        }
        int keyLen = ByteUtils.readIntLE(data, pos);
        pos += 4;
        // TODO: if performance is a concern we can lazy decode this key.
        currentKey = new String(data, pos, keyLen, StandardCharsets.UTF_8);
        pos += keyLen;
        currentType = data[pos];
        pos++;
        dataStart = pos;
        int size = SourceValueType.elemDataSize(currentType);
        dataEnd = size >= 0 ? pos + size : pos + 4 + ByteUtils.readIntLE(data, pos);
        return true;
    }

    public String key() {
        return currentKey;
    }

    public byte type() {
        return currentType;
    }

    public int intValue() {
        return ByteUtils.readIntLE(data, dataStart);
    }

    public float floatValue() {
        return Float.intBitsToFloat(ByteUtils.readIntLE(data, dataStart));
    }

    public long longValue() {
        return ByteUtils.readLongLE(data, dataStart);
    }

    public double doubleValue() {
        // A DOUBLE_TEXT value is length-prefixed; the double follows the prefix.
        int start = currentType == SourceValueType.DOUBLE_TEXT ? dataStart + 4 : dataStart;
        return Double.longBitsToDouble(ByteUtils.readLongLE(data, start));
    }

    /** The string of a STRING value, or the stored spelling of a DOUBLE_TEXT value. */
    public String stringValue() {
        int len = ByteUtils.readIntLE(data, dataStart);
        if (currentType == SourceValueType.DOUBLE_TEXT) {
            return new String(data, dataStart + 4 + Long.BYTES, len - Long.BYTES, StandardCharsets.UTF_8);
        }
        return new String(data, dataStart + 4, len, StandardCharsets.UTF_8);
    }

    /**
     * The UTF-8 bytes of the current STRING value, or of the stored spelling of a DOUBLE_TEXT value, as a view of the packed bytes,
     * without decoding or copying them.
     */
    public XContentString.UTF8Bytes utf8Value() {
        int len = ByteUtils.readIntLE(data, dataStart);
        if (currentType == SourceValueType.DOUBLE_TEXT) {
            return new XContentString.UTF8Bytes(data, dataStart + 4 + Long.BYTES, len - Long.BYTES);
        }
        return new XContentString.UTF8Bytes(data, dataStart + 4, len);
    }

    /**
     * A copy of the payload of the current variable-length value (a STRING, KEY_VALUE, UNION_ARRAY or FIXED_ARRAY), without its length
     * prefix: for an array the packed inline array, which {@code EscfRowBuffer#arrayField} takes as it is.
     */
    public byte[] valueBytes() {
        return Arrays.copyOfRange(data, dataStart + 4, dataStart + 4 + ByteUtils.readIntLE(data, dataStart));
    }

    /** The payload length in bytes of the current variable-length value, read from its length prefix without decoding it. */
    public int valueLength() {
        return ByteUtils.readIntLE(data, dataStart);
    }

    /**
     * Creates a child {@link KeyValueReader} reader over the current value's payload.
     * The current value must be of type KEY_VALUE.
     */
    public KeyValueReader nestedKeyValue() {
        int len = ByteUtils.readIntLE(data, dataStart);
        int off = dataStart + 4;
        return new KeyValueReader(data, off, len);
    }

    /**
     * Creates a child {@link InlineArrayReader} reader over the current value's payload.
     * The current value must be a UNION_ARRAY or FIXED_ARRAY.
     */
    public InlineArrayReader nestedArray() {
        int len = ByteUtils.readIntLE(data, dataStart);
        int off = dataStart + 4;
        boolean isFixed = currentType == SourceValueType.FIXED_ARRAY;
        return new InlineArrayReader(data, off, len, isFixed);
    }
}
