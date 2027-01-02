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
 * CRC-64/NVME, a checksum. Azure Blob Storage computes it over the body of every Put Block and Put Blob request and returns it in the
 * {@code x-ms-content-crc64} response header. Neither the JDK nor the Azure SDK we ship has an implementation, so we have our own.
 * We use it to compare the bytes we read with the bytes Azure received.
 * <p>
 * Like {@link java.util.zip.CRC32}, a value of {@code 0} means no bytes yet, and {@link #update} can be called on one piece of the
 * input after another. It reads eight bytes at a time ("slicing by 8") and runs four independent chains over 32-byte blocks, so the
 * CPU can work on all four at once. This is about ten times faster than one byte at a time, so checking every uploaded byte is cheap.
 */
final class Crc64 {

    /** The CRC-64/NVME polynomial in reflected form. */
    private static final long POLYNOMIAL = 0x9A6C9329AC4BC9B5L;

    /** Bytes per block in the four-chain loop of {@link #update}: one eight-byte word for each chain. */
    private static final int BLOCK = 4 * Long.BYTES;

    /**
     * Lookup tables for a word that is followed directly by the rest of the input. Entry {@code (k << 8) | b} is the CRC-64 state that
     * byte {@code b} leaves after {@code k} more bytes of zeros. The byte at position {@code j} of a word (0 is the least significant
     * byte) is looked up with {@code k = 7 - j}.
     */
    private static final long[] WORD = new long[8 << 8];

    /**
     * The same, for a word whose chain skips over the other three words of its block. Entry {@code (k << 8) | b} is the state that
     * byte {@code b} leaves after {@code k + 24} more bytes of zeros.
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
     * Returns the CRC-64 of the bytes behind {@code crc}, followed by {@code length} bytes of {@code bytes} starting at {@code offset}.
     */
    static long update(long crc, byte[] bytes, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        long state = ~crc;
        int position = offset;
        final int end = offset + length;
        if (length >= 2 * BLOCK) {
            // Each CRC step needs the result of the step before it, so one chain of table lookups leaves the CPU waiting. We run four
            // chains side by side, one for each word in a 32-byte block, so the CPU can work on them at the same time. Each chain only
            // holds what its own words add to the CRC. The last block merges the four chains back into one, word by word.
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

    /** Looks up each byte of {@code word} in {@code tables}. The first byte is followed by the most zeros, the last by none. */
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

    /** Returns the CRC-64 of all the bytes in {@code bytes}. The bytes are not copied. */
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

    /** Formats {@code crc} the way Azure sends it in {@code x-ms-content-crc64}: eight bytes, least significant first, as base64. */
    static String toBase64(long crc) {
        final byte[] bytes = new byte[Long.BYTES];
        ByteUtils.writeLongLE(crc, bytes, 0);
        return Base64.getEncoder().encodeToString(bytes);
    }
}
