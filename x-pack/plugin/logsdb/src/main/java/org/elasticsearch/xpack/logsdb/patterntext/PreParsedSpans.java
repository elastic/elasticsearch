/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

import java.util.Arrays;

/**
 * Decodes and validates the argument spans of a pre-parsed {@code pattern_text} value, the object a producer sends when it has
 * already parsed the message: {@code {"message": ..., "id": ..., "spans": ...}}.
 * <p>
 * {@code spans} is standard padded base64 of zero or more records {@code uvarint(gap) uvarint(len) u8(type)}, where a span starts
 * {@code gap} bytes after the end of the previous one (or of the message start), so spans are sorted and disjoint by construction.
 * Offsets are UTF-8 byte offsets into the message. A varint takes at most 5 bytes and its value must fit in a non-negative
 * {@code int}; it need not be minimal. Every span must be non-empty, lie within the message and start and end on a code point
 * boundary, so cutting at the spans can never split a character. The type byte is accepted but ignored.
 * <p>
 * Both the row and the columnar batch paths decode through this class, so they apply the same rules. Each rule has its own
 * error message. An instance reuses its buffers across calls and is not thread-safe.
 */
final class PreParsedSpans {

    private static final int MAX_VARINT_BYTES = 5;

    private static final byte[] BASE64_VALUES = new byte[256];
    static {
        Arrays.fill(BASE64_VALUES, (byte) -1);
        String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        for (int i = 0; i < alphabet.length(); i++) {
            BASE64_VALUES[alphabet.charAt(i)] = (byte) i;
        }
    }

    private byte[] raw = new byte[64];
    private int rawLength;
    private int[] starts = new int[8];
    private int[] ends = new int[8];
    private int count;
    private int readPos;

    /**
     * Decodes {@code spansBase64} and validates every span against {@code messageUtf8}.
     *
     * @throws IllegalArgumentException naming the rule that was broken
     */
    void decode(BytesRef spansBase64, BytesRef messageUtf8) {
        decodeBase64(spansBase64);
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
            readPos++; // the type byte, accepted and ignored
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
                ends = ArrayUtil.grow(ends, count + 1);
            }
            starts[count] = start;
            ends[count] = end;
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

    private static boolean isContinuationByte(BytesRef utf8, int pos) {
        return (utf8.bytes[utf8.offset + pos] & 0xC0) == 0x80;
    }

    private int readUvarint(int span) {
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

    /**
     * Strict RFC 4648 §4 decoding into {@link #raw}: the standard alphabet only, the length a multiple of four, {@code =} only as
     * trailing padding, and zero padding bits, so each byte sequence has exactly one accepted encoding.
     */
    private void decodeBase64(BytesRef base64) {
        rawLength = 0;
        final int length = base64.length;
        if (length % 4 != 0) {
            throw invalidBase64();
        }
        final int maxRaw = length / 4 * 3;
        if (raw.length < maxRaw) {
            raw = new byte[ArrayUtil.oversize(maxRaw, Byte.BYTES)];
        }
        final byte[] src = base64.bytes;
        final int end = base64.offset + length;
        for (int i = base64.offset; i < end; i += 4) {
            final boolean last = i + 4 == end;
            final int v0 = BASE64_VALUES[src[i] & 0xFF];
            final int v1 = BASE64_VALUES[src[i + 1] & 0xFF];
            if (v0 < 0 || v1 < 0) {
                throw invalidBase64();
            }
            raw[rawLength++] = (byte) (v0 << 2 | v1 >> 4);
            if (last && src[i + 2] == '=') {
                if (src[i + 3] != '=' || (v1 & 0x0F) != 0) {
                    throw invalidBase64();
                }
                return;
            }
            final int v2 = BASE64_VALUES[src[i + 2] & 0xFF];
            if (v2 < 0) {
                throw invalidBase64();
            }
            raw[rawLength++] = (byte) (v1 << 4 | v2 >> 2);
            if (last && src[i + 3] == '=') {
                if ((v2 & 0x03) != 0) {
                    throw invalidBase64();
                }
                return;
            }
            final int v3 = BASE64_VALUES[src[i + 3] & 0xFF];
            if (v3 < 0) {
                throw invalidBase64();
            }
            raw[rawLength++] = (byte) (v2 << 6 | v3);
        }
    }

    private static IllegalArgumentException invalidBase64() {
        return new IllegalArgumentException("[spans] is not valid padded base64");
    }
}
