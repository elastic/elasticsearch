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
 * of the input. It looks bytes up eight at a time ("slicing by 8"), in four independent streams over 32-byte blocks so the CPU can
 * work on all four at once. That is about ten times faster than one byte at a time, which keeps the cost of checking every uploaded
 * byte small.
 */
final class Crc64 {

    /** The CRC-64/NVME polynomial in reflected form. */
    private static final long POLYNOMIAL = 0x9A6C9329AC4BC9B5L;

    /** Bytes per block in the four-stream loop of {@link #update}: one eight-byte word for each stream. */
    private static final int BLOCK = 4 * Long.BYTES;

    /**
     * Tables for one word that is followed by the rest of the input: entry {@code (k << 8) | b} is the CRC-64 state that byte
     * {@code b} leaves after {@code k} more bytes of zeros, so the byte of a word at position {@code j} (counting from its least
     * significant byte) is looked up with {@code k = 7 - j}.
     */
    private static final long[] WORD = new long[8 << 8];

    /**
     * The same for a word whose stream skips the other three words of its block: entry {@code (k << 8) | b} carries byte {@code b}
     * through {@code k + 24} more bytes of zeros.
     */
    private static final long[] STRIDE = new long[8 << 8];

    static {
        final long[][] zeros = new long[BLOCK][256]; // zeros[k][b]: the state byte b leaves after k more bytes of zeros
        for (int b = 0; b < 256; b++) {
            long crc = b;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 1) != 0 ? (crc >>> 1) ^ POLYNOMIAL : crc >>> 1;
            }
            zeros[0][b] = crc;
        }
        for (int k = 1; k < BLOCK; k++) {
            for (int b = 0; b < 256; b++) {
                final long previous = zeros[k - 1][b];
                zeros[k][b] = zeros[0][(int) previous & 0xff] ^ (previous >>> 8);
            }
        }
        for (int k = 0; k < Long.BYTES; k++) {
            System.arraycopy(zeros[k], 0, WORD, k << 8, 256);
            System.arraycopy(zeros[k + BLOCK - Long.BYTES], 0, STRIDE, k << 8, 256);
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
        if (length >= 2 * BLOCK) {
            // Each step of a CRC needs the result of the one before, so a single stream of table lookups keeps the CPU waiting. Four
            // streams over the interleaved words of each block have no such dependency on each other. A stream's state is what its
            // words so far contribute to the next word it takes, so the last block folds the streams back into one, word by word.
            long state0 = state;
            long state1 = 0L;
            long state2 = 0L;
            long state3 = 0L;
            final int lastBlock = offset + (length / BLOCK - 1) * BLOCK;
            for (; position < lastBlock; position += BLOCK) {
                state0 = fold(STRIDE, state0 ^ ByteUtils.readLongLE(bytes, position));
                state1 = fold(STRIDE, state1 ^ ByteUtils.readLongLE(bytes, position + Long.BYTES));
                state2 = fold(STRIDE, state2 ^ ByteUtils.readLongLE(bytes, position + 2 * Long.BYTES));
                state3 = fold(STRIDE, state3 ^ ByteUtils.readLongLE(bytes, position + 3 * Long.BYTES));
            }
            state = fold(WORD, state0 ^ ByteUtils.readLongLE(bytes, position));
            state = fold(WORD, state ^ state1 ^ ByteUtils.readLongLE(bytes, position + Long.BYTES));
            state = fold(WORD, state ^ state2 ^ ByteUtils.readLongLE(bytes, position + 2 * Long.BYTES));
            state = fold(WORD, state ^ state3 ^ ByteUtils.readLongLE(bytes, position + 3 * Long.BYTES));
            position += BLOCK;
        }
        for (; end - position >= Long.BYTES; position += Long.BYTES) {
            state = fold(WORD, state ^ ByteUtils.readLongLE(bytes, position));
        }
        for (; position < end; position++) {
            state = WORD[(int) (state ^ bytes[position]) & 0xff] ^ (state >>> 8);
        }
        return ~state;
    }

    /** Looks up each byte of {@code word} in {@code tables}, the first byte through the most bytes of zeros. */
    private static long fold(long[] tables, long word) {
        long state = tables[7 << 8 | (int) word & 0xff];
        state ^= tables[6 << 8 | (int) (word >>> 8) & 0xff];
        state ^= tables[5 << 8 | (int) (word >>> 16) & 0xff];
        state ^= tables[4 << 8 | (int) (word >>> 24) & 0xff];
        state ^= tables[3 << 8 | (int) (word >>> 32) & 0xff];
        state ^= tables[2 << 8 | (int) (word >>> 40) & 0xff];
        state ^= tables[1 << 8 | (int) (word >>> 48) & 0xff];
        return state ^ tables[(int) (word >>> 56)];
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
