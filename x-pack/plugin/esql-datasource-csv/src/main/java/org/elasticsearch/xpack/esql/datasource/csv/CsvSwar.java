/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.common.util.ByteUtils;

/**
 * Carry-free 8-byte SWAR run-skippers shared by {@link CsvByteRecordReader} and
 * {@link CsvTokenizerKernel}. Stopping on a superset of special bytes is always safe: callers
 * process the stopped byte with their unchanged scalar logic.
 */
final class CsvSwar {

    static final long ONES = 0x0101010101010101L;
    private static final long LOW7 = 0x7F7F7F7F7F7F7F7FL;
    private static final long HIGH = 0x8080808080808080L;

    private CsvSwar() {}

    /** Broadcasts the low 8 bits of {@code b} across all 8 lanes of a {@code long}. */
    static long broadcast(byte b) {
        return (b & 0xFFL) * ONES;
    }

    /** Returns {@code 0x80} in exactly the lanes of {@code w} equal to {@code bb}. Carry-free. */
    static long eq(long w, long bb) {
        long x = w ^ bb;
        return ~(((x & LOW7) + LOW7) | x | LOW7);
    }

    /** Returns {@code 0x80} in exactly the lanes of {@code w} with unsigned value {@code <= 0x20}. */
    static long le20(long w) {
        return ~(((w & LOW7) + 0x5F5F5F5F5F5F5F5FL) | w) & HIGH;
    }

    /** Returns {@code 0x80} in exactly the lanes of {@code w} with unsigned value {@code <= 0x0D}. */
    static long le0D(long w) {
        return ~(((w & LOW7) + 0x7272727272727272L) | w) & HIGH;
    }

    /**
     * Outside quotes, skips ordinary bytes ({@code > 0x20}, not quote/escape) and delimiters.
     * Returns {@code (delimsSeen << 32) | stopPos}, where {@code stopPos} is the first special byte
     * or the first index with {@code i > hardEnd - Long.BYTES}.
     */
    static long skipPlain(byte[] a, int i, int hardEnd, long delimB, long quoteB, long escB) {
        int delims = 0;
        while (i <= hardEnd - Long.BYTES) {
            long w = ByteUtils.readLongLE(a, i);
            long d = eq(w, delimB);
            long s = eq(w, quoteB) | eq(w, escB) | (le20(w) & ~d);
            if (s != 0) {
                int k = Long.numberOfTrailingZeros(s) >>> 3;
                delims += Long.bitCount(d & ((1L << (k << 3)) - 1));
                return ((long) delims << 32) | (i + k);
            }
            delims += Long.bitCount(d);
            i += 8;
        }
        return ((long) delims << 32) | i;
    }

    /**
     * Inside quotes, skips bytes that are neither {@code quoteB}, {@code escB}, nor {@code <= 0x0D}.
     * Returns the first special index or the first index with {@code i > hardEnd - Long.BYTES}.
     */
    static int skipQuoted(byte[] a, int i, int hardEnd, long quoteB, long escB) {
        while (i <= hardEnd - Long.BYTES) {
            long w = ByteUtils.readLongLE(a, i);
            long s = eq(w, quoteB) | eq(w, escB) | le0D(w);
            if (s != 0) {
                return i + (Long.numberOfTrailingZeros(s) >>> 3);
            }
            i += 8;
        }
        return i;
    }
}
