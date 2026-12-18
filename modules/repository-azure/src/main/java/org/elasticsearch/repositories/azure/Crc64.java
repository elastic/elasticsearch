/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.ByteUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Base64;
import java.util.Objects;

/**
 * CRC-64/NVME, the checksum Azure Blob Storage computes over the body of every Put Block and Put Blob request and returns in the
 * {@code x-ms-content-crc64} response header. Neither the JDK nor the Azure SDK we ship has an implementation, and we need our own
 * so that we can compare what we read with what Azure received.
 * <p>
 * Like {@link java.util.zip.CRC32}, a value of {@code 0} stands for no bytes, and {@link #update} can be called on consecutive pieces
 * of the input. This version processes eight bytes at a time ("slicing by 8"), which is about four times faster than one byte at a
 * time and keeps the cost of checking every uploaded byte small.
 */
final class Crc64 {

    /** The CRC-64/NVME polynomial in reflected form. */
    private static final long POLYNOMIAL = 0x9A6C9329AC4BC9B5L;

    /** {@code TABLES[0]} is the usual one-byte table; {@code TABLES[k]} advances a byte through {@code k} more bytes of zeros. */
    private static final long[][] TABLES = new long[8][256];

    static {
        for (int i = 0; i < 256; i++) {
            long crc = i;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 1) != 0 ? (crc >>> 1) ^ POLYNOMIAL : crc >>> 1;
            }
            TABLES[0][i] = crc;
        }
        for (int i = 0; i < 256; i++) {
            for (int k = 1; k < 8; k++) {
                final long previous = TABLES[k - 1][i];
                TABLES[k][i] = TABLES[0][(int) previous & 0xff] ^ (previous >>> 8);
            }
        }
    }

    private Crc64() {}

    /**
     * Returns the CRC-64 of the bytes {@code crc} was computed over, followed by {@code length} bytes of {@code bytes} at {@code offset}.
     */
    static long update(long crc, byte[] bytes, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        long state = ~crc;
        int position = offset;
        final int end = offset + length;
        for (; end - position >= Long.BYTES; position += Long.BYTES) {
            final long word = state ^ ByteUtils.readLongLE(bytes, position);
            state = TABLES[7][(int) word & 0xff] ^ TABLES[6][(int) (word >>> 8) & 0xff] ^ TABLES[5][(int) (word >>> 16) & 0xff]
                ^ TABLES[4][(int) (word >>> 24) & 0xff] ^ TABLES[3][(int) (word >>> 32) & 0xff] ^ TABLES[2][(int) (word >>> 40) & 0xff]
                ^ TABLES[1][(int) (word >>> 48) & 0xff] ^ TABLES[0][(int) (word >>> 56) & 0xff];
        }
        for (; position < end; position++) {
            state = TABLES[0][(int) (state ^ bytes[position]) & 0xff] ^ (state >>> 8);
        }
        return ~state;
    }

    /** Returns the CRC-64 of all the bytes in {@code bytes}, without copying them. */
    static long of(BytesReference bytes) {
        long crc = 0L;
        final BytesRefIterator iterator = bytes.iterator();
        try {
            for (BytesRef ref = iterator.next(); ref != null; ref = iterator.next()) {
                crc = update(crc, ref.bytes, ref.offset, ref.length);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("iterating over bytes in memory cannot fail", e);
        }
        return crc;
    }

    /** Formats {@code crc} the way Azure sends it in {@code x-ms-content-crc64}: its eight bytes, least significant first, in base64. */
    static String toBase64(long crc) {
        final byte[] bytes = new byte[Long.BYTES];
        ByteUtils.writeLongLE(crc, bytes, 0);
        return Base64.getEncoder().encodeToString(bytes);
    }
}
