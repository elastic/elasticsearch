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
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;

/**
 * A forward-only reader over an array in the batch array format (see {@link SourceBatchEncodeHelper}).
 *
 * <p>Two formats (both byte-length-terminated, no element count):
 * <ul>
 *   <li><b>Union:</b> per element: type(1) + data</li>
 *   <li><b>Fixed:</b> element_type(1) + per element: data only</li>
 * </ul>
 *
 * <p>Element data sizes: INT/FLOAT=4 bytes LE, LONG/DOUBLE=8 bytes LE,
 * STRING=i32 length LE + UTF-8 bytes, NULL/TRUE/FALSE=0 bytes,
 * KEY_VALUE/UNION_ARRAY/FIXED_ARRAY=i32 length LE + payload bytes,
 * DOUBLE_TEXT=i32 length LE + f64 LE + UTF-8 bytes of the client's spelling (see
 * {@link SourceValueType#DOUBLE_TEXT}).
 *
 * <p>Usage: call {@link #next()} to advance to each element, then use the appropriate
 * value accessor. {@code next()} handles all positioning — value accessors are pure reads
 * and do not advance the cursor. There is no need to call {@code advance()} or consume
 * the value before calling {@code next()} again.
 */
public final class InlineArrayReader implements ArrayReader {

    private final byte[] data;
    private final int endOffset;
    private final boolean fixed;
    private final byte fixedType; // only meaningful when fixed=true

    private int pos;
    private byte elemType;
    private int currentStart; // start of current element's data (past type byte)
    private int nextStart;   // end of current element's data (next element starts here)

    /**
     * Creates an array reader.
     * @param data the packed array bytes
     * @param offset start offset in data
     * @param length total byte length of the array payload
     * @param fixed true for FIXED_ARRAY format, false for UNION_ARRAY
     */
    public InlineArrayReader(byte[] data, int offset, int length, boolean fixed) {
        this.data = data;
        this.endOffset = offset + length;
        this.fixed = fixed;
        if (fixed && length > 0) {
            this.fixedType = data[offset];
            this.pos = offset + 1; // past shared type byte
        } else if (fixed) {
            this.fixedType = SourceValueType.NULL;
            this.pos = offset;
        } else {
            this.fixedType = 0;
            this.pos = offset;
        }
        this.nextStart = this.pos;
    }

    /** Creates an array reader over the full byte array. */
    public InlineArrayReader(byte[] data, boolean fixed) {
        this(data, 0, data.length, fixed);
    }

    /**
     * Advances to the next element. Returns false when all bytes have been consumed.
     * Handles all positioning — any unconsumed data from the previous element is skipped automatically.
     */
    @Override
    public boolean next() {
        pos = nextStart;
        if (pos >= endOffset) {
            return false;
        }
        if (fixed) {
            elemType = fixedType;
        } else {
            elemType = data[pos];
            pos++;
        }
        currentStart = pos;
        int size = SourceValueType.elemDataSize(elemType);
        nextStart = size >= 0 ? pos + size : pos + 4 + ByteUtils.readIntLE(data, pos);
        return true;
    }

    @Override
    public byte type() {
        return elemType;
    }

    @Override
    public boolean isNull() {
        return elemType == SourceValueType.NULL;
    }

    @Override
    public boolean booleanValue() {
        if (elemType == SourceValueType.TRUE) {
            return true;
        }
        if (elemType == SourceValueType.FALSE) {
            return false;
        }
        throw new IllegalStateException("Element is not a boolean, type=" + SourceValueType.name(elemType));
    }

    @Override
    public int intValue() {
        return ByteUtils.readIntLE(data, currentStart);
    }

    @Override
    public float floatValue() {
        return Float.intBitsToFloat(ByteUtils.readIntLE(data, currentStart));
    }

    @Override
    public long longValue() {
        return ByteUtils.readLongLE(data, currentStart);
    }

    @Override
    public double doubleValue() {
        // A DOUBLE_TEXT is stored as
        // i32 len (= 8 + text length) LE | f64 LE | UTF-8 text
        int start = elemType == SourceValueType.DOUBLE_TEXT ? currentStart + 4 : currentStart;
        return Double.longBitsToDouble(ByteUtils.readLongLE(data, start));
    }

    /** The string of a STRING element, or the stored spelling of a DOUBLE_TEXT element. */
    @Override
    public String stringValue() {
        return new String(data, textOffset(), textLength(), StandardCharsets.UTF_8);
    }

    /**
     * The string of a STRING element, the stored spelling of a DOUBLE_TEXT element, or the canonical rendering of a DOUBLE
     * element, which has no spelling.
     */
    @Override
    public Text textValue() {
        return switch (elemType) {
            // textValue() is the ArrayReader interface shared with the columnar reader, whose DOUBLE child answers with the
            // stored spelling or the canonical rendering. A DOUBLE element here has no spelling, so render the double.
            case SourceValueType.DOUBLE -> new Text(Double.toString(doubleValue()));
            case SourceValueType.STRING, SourceValueType.DOUBLE_TEXT -> new Text(
                new XContentString.UTF8Bytes(data, textOffset(), textLength())
            );
            default -> throw new IllegalStateException("no text for an element of type " + SourceValueType.name(elemType));
        };
    }

    private int textOffset() {
        return elemType == SourceValueType.DOUBLE_TEXT ? currentStart + 4 + Long.BYTES : currentStart + 4;
    }

    private int textLength() {
        int len = ByteUtils.readIntLE(data, currentStart);
        return elemType == SourceValueType.DOUBLE_TEXT ? len - Long.BYTES : len;
    }

    @Override
    public int valueLength() {
        return ByteUtils.readIntLE(data, currentStart);
    }

    /**
     * Creates a child {@link InlineArrayReader} reader over the current compound array element's payload.
     * The current element must be a UNION_ARRAY or FIXED_ARRAY.
     */
    @Override
    public InlineArrayReader nestedArray() {
        int len = ByteUtils.readIntLE(data, currentStart);
        int off = currentStart + 4;
        boolean isFixed = elemType == SourceValueType.FIXED_ARRAY;
        return new InlineArrayReader(data, off, len, isFixed);
    }

    /**
     * Creates a child {@link KeyValueReader} reader over the current compound element's payload.
     * The current element must be of type KEY_VALUE.
     */
    @Override
    public KeyValueReader nestedKeyValue() {
        int len = ByteUtils.readIntLE(data, currentStart);
        int off = currentStart + 4;
        return new KeyValueReader(data, off, len);
    }
}
