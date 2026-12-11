/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

/**
 * Decodes and validates the argument spans of a pre-parsed {@code pattern_text} value, the object a producer sends when it has
 * already parsed the message: {@code {"message": ..., "id": ..., "spans": ...}}.
 * <p>
 * {@code spans} is standard padded base64 of zero or more records {@code uvarint(gap) uvarint(len) u8(type)}, where a span starts
 * {@code gap} bytes after the end of the previous one (or of the message start), so spans are sorted and disjoint by construction.
 * Offsets are UTF-8 byte offsets into the message. A varint takes at most 5 bytes and its value must fit in a non-negative
 * {@code int}; it need not be minimal. Every span must be non-empty, lie within the message and start and end on a code point
 * boundary, so cutting at the spans can never split a character. The type byte is not validated: {@code pattern_text} ignores
 * it, and {@code typed_pattern_text} reads it through {@link #type}.
 * <p>
 * Both the row and the columnar batch paths decode through this class, so they apply the same rules. Each rule has its own
 * error message. An instance reuses its buffers across calls and is not thread-safe.
 */
final class PreParsedSpans {

    private static final int MAX_VARINT_BYTES = 5;

    private final StrictBase64 base64 = new StrictBase64("spans");
    private int[] starts = new int[8];
    private int[] ends = new int[8];
    private byte[] types = new byte[8];
    private int count;
    private int readPos;

    /**
     * Decodes {@code spansBase64} and validates every span against {@code messageUtf8}.
     *
     * @throws IllegalArgumentException naming the rule that was broken
     */
    void decode(BytesRef spansBase64, BytesRef messageUtf8) {
        base64.decode(spansBase64);
        final byte[] raw = base64.bytes();
        final int rawLength = base64.length();
        final int messageLength = messageUtf8.length;
        count = 0;
        readPos = 0;
        int prevEnd = 0;
        while (readPos < rawLength) {
            final int span = count;
            final int gap = readUvarint(span);
            final int len = readUvarint(span);
            if (readPos >= rawLength) {
                throw new IllegalArgumentException("[spans] ends inside span [" + span + "]");
            }
            final byte type = raw[readPos++];
            if (gap > messageLength - prevEnd) {
                throw new IllegalArgumentException(
                    "span [" + span + "] starts at byte [" + ((long) prevEnd + gap) + "], beyond the message length [" + messageLength + "]"
                );
            }
            final int start = prevEnd + gap;
            if (len == 0) {
                throw new IllegalArgumentException("span [" + span + "] is empty");
            }
            if (len > messageLength - start) {
                throw new IllegalArgumentException(
                    "span [" + span + "] ends at byte [" + ((long) start + len) + "], beyond the message length [" + messageLength + "]"
                );
            }
            final int end = start + len;
            if (isContinuationByte(messageUtf8, start)) {
                throw new IllegalArgumentException("span [" + span + "] starts inside a UTF-8 sequence at byte [" + start + "]");
            }
            if (end < messageLength && isContinuationByte(messageUtf8, end)) {
                throw new IllegalArgumentException("span [" + span + "] ends inside a UTF-8 sequence at byte [" + end + "]");
            }
            if (count == starts.length) {
                starts = ArrayUtil.grow(starts, count + 1);
                ends = ArrayUtil.growExact(ends, starts.length);
                types = ArrayUtil.growExact(types, starts.length);
            }
            starts[count] = start;
            ends[count] = end;
            types[count] = type;
            count++;
            prevEnd = end;
        }
    }

    /** Number of spans decoded by the last {@link #decode} call. */
    int count() {
        return count;
    }

    /** Start of span {@code i}, in bytes relative to the message's offset. */
    int start(int i) {
        return starts[i];
    }

    /** End (exclusive) of span {@code i}, in bytes relative to the message's offset. */
    int end(int i) {
        return ends[i];
    }

    /** The type byte of span {@code i}, unsigned. */
    int type(int i) {
        return types[i] & 0xFF;
    }

    private static boolean isContinuationByte(BytesRef utf8, int pos) {
        return (utf8.bytes[utf8.offset + pos] & 0xC0) == 0x80;
    }

    private int readUvarint(int span) {
        final byte[] raw = base64.bytes();
        final int rawLength = base64.length();
        long value = 0;
        for (int shift = 0, i = 0; i < MAX_VARINT_BYTES; i++, shift += 7) {
            if (readPos >= rawLength) {
                throw new IllegalArgumentException("[spans] ends inside span [" + span + "]");
            }
            final int b = raw[readPos++] & 0xFF;
            value |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                if (value > Integer.MAX_VALUE) {
                    throw new IllegalArgumentException("span [" + span + "] has a varint larger than [" + Integer.MAX_VALUE + "]");
                }
                return (int) value;
            }
        }
        throw new IllegalArgumentException("span [" + span + "] has a varint longer than " + MAX_VARINT_BYTES + " bytes");
    }
}
