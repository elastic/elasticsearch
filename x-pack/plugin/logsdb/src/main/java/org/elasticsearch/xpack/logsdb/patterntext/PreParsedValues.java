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
 * Decodes the {@code values} key of a {@code typed_pattern_text} object: the typed value of every argument, as the producer's
 * parser computed it, so that no argument text is ever parsed here.
 * <p>
 * {@code values} is standard padded base64 of one record per span, in span order, with no count prefix and no trailing bytes.
 * The span's type byte fixes the record's shape:
 * <ul>
 *   <li>{@code I}: a zigzag uvarint of the int64 value;</li>
 *   <li>{@code F}: the 8 little-endian bytes of the float64 value's IEEE-754 bits;</li>
 *   <li>{@code 4}: the 4 octets of the IPv4 address, in order;</li>
 *   <li>{@code T}: an {@code ok} byte, then, when it is 1, a zigzag uvarint of the Unix nanoseconds and a uvarint format index;</li>
 *   <li>{@code L}: an {@code ok} byte, then, when it is 1, a uvarint of the millisecond of the day and a uvarint format index;</li>
 *   <li>{@code H}, {@code U}, {@code A} and any other type byte: no bytes, the value being the span's text.</li>
 * </ul>
 * A uvarint takes at most 10 bytes and fits in 64 bits; it need not be minimal. An {@code ok} byte is 0 (the producer could not
 * resolve the value) or 1. A format index, which names one of the producer's time formats, fits in 16 bits. An instance reuses
 * its buffers across calls and is not thread-safe.
 */
final class PreParsedValues {

    private static final int MAX_VARINT_BYTES = 10;

    private final StrictBase64 base64 = new StrictBase64("values");
    private boolean[] resolved = new boolean[8];
    private long[] longs = new long[8];
    private int[] formats = new int[8];
    private int readPos;

    /**
     * Decodes {@code valuesBase64} against the type bytes of {@code spans}, which must have been decoded already.
     *
     * @throws IllegalArgumentException naming the rule that was broken
     */
    void decode(BytesRef valuesBase64, PreParsedSpans spans) {
        base64.decode(valuesBase64);
        final int count = spans.count();
        if (resolved.length < count) {
            resolved = new boolean[ArrayUtil.oversize(count, Byte.BYTES)];
            longs = new long[resolved.length];
            formats = new int[resolved.length];
        }
        readPos = 0;
        for (int span = 0; span < count; span++) {
            resolved[span] = false;
            longs[span] = 0;
            formats[span] = 0;
            switch (spans.type(span)) {
                case 'I' -> {
                    longs[span] = zigzag(readUvarint(span));
                    resolved[span] = true;
                }
                case 'F' -> {
                    longs[span] = readLittleEndianLong(span);
                    resolved[span] = true;
                }
                case '4' -> {
                    longs[span] = readOctets(span);
                    resolved[span] = true;
                }
                case 'T', 'L' -> {
                    if (readOk(span)) {
                        final long value = readUvarint(span);
                        longs[span] = spans.type(span) == 'T' ? zigzag(value) : value;
                        formats[span] = readFormat(span);
                        resolved[span] = true;
                    }
                }
                default -> {
                    // H, U, A and unknown types have no record bytes
                }
            }
        }
        if (readPos != base64.length()) {
            throw new IllegalArgumentException("[values] has [" + (base64.length() - readPos) + "] bytes after the last record");
        }
    }

    /**
     * Whether span {@code i} has a typed value: always for {@code I}, {@code F} and {@code 4}, when the producer resolved it for
     * {@code T} and {@code L}, never for the other types.
     */
    boolean resolved(int i) {
        return resolved[i];
    }

    /** The {@code I} value, the {@code T} Unix nanoseconds or the {@code L} millisecond of the day of a resolved span. */
    long longValue(int i) {
        return longs[i];
    }

    /** The value of an {@code F} span. */
    double doubleValue(int i) {
        return Double.longBitsToDouble(longs[i]);
    }

    /** The four octets of a {@code 4} span, the first one in the most significant byte. */
    int ipv4(int i) {
        return (int) longs[i];
    }

    /** The format index of a resolved {@code T} or {@code L} span. */
    int format(int i) {
        return formats[i];
    }

    private boolean readOk(int span) {
        final int ok = readByte(span);
        return switch (ok) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new IllegalArgumentException("span [" + span + "] has an ok byte of [" + ok + "], not 0 or 1");
        };
    }

    private int readFormat(int span) {
        final long format = readUvarint(span);
        if (format < 0 || format > 0xFFFF) {
            throw new IllegalArgumentException("span [" + span + "] has a format index over 16 bits");
        }
        return (int) format;
    }

    private int readByte(int span) {
        if (readPos >= base64.length()) {
            throw endsInside(span);
        }
        return base64.bytes()[readPos++] & 0xFF;
    }

    private long readLittleEndianLong(int span) {
        if (base64.length() - readPos < Long.BYTES) {
            throw endsInside(span);
        }
        final byte[] raw = base64.bytes();
        long value = 0;
        for (int i = 0; i < Long.BYTES; i++) {
            value |= (raw[readPos++] & 0xFFL) << (8 * i);
        }
        return value;
    }

    private int readOctets(int span) {
        if (base64.length() - readPos < Integer.BYTES) {
            throw endsInside(span);
        }
        final byte[] raw = base64.bytes();
        int value = 0;
        for (int i = 0; i < Integer.BYTES; i++) {
            value = (value << 8) | (raw[readPos++] & 0xFF);
        }
        return value;
    }

    /** Reads a uvarint as the 64 bits of an unsigned value. */
    private long readUvarint(int span) {
        long value = 0;
        for (int i = 0; i < MAX_VARINT_BYTES; i++) {
            final int b = readByte(span);
            if (i == MAX_VARINT_BYTES - 1 && b > 1) {
                throw new IllegalArgumentException("span [" + span + "] has a varint over 64 bits");
            }
            value |= (long) (b & 0x7F) << (7 * i);
            if ((b & 0x80) == 0) {
                return value;
            }
        }
        throw new AssertionError("the tenth varint byte either ends the varint or fails the 64-bit check");
    }

    private static long zigzag(long encoded) {
        return (encoded >>> 1) ^ -(encoded & 1);
    }

    private static IllegalArgumentException endsInside(int span) {
        return new IllegalArgumentException("[values] ends inside the record of span [" + span + "]");
    }
}
