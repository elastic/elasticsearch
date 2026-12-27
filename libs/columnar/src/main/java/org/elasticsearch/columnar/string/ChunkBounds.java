/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;

import java.util.Arrays;

/**
 * The bounds {@link ChunkRangeWriter} records for a chunk that owns at least one value. They hold every value of the
 * chunk and may be wider than the smallest and the largest value, never narrower, so a bound can rule a value out
 * but never prove that one is there.
 *
 * @param lower a prefix of the smallest value, so it is never above it
 * @param upper the largest value cut to the length of {@code lower} and rounded up so it is never below it, or null when
 *              the cut value ends in bytes that cannot be rounded up, which leaves the chunk with no upper bound
 */
record ChunkBounds(byte[] lower, byte[] upper) {

    /**
     * Cuts the smallest and the largest value of a chunk to {@code boundBytes} bytes beyond what the two share, where
     * the shared part counts for at most {@link ChunkRangeSkip#MAX_SHARED_BYTES}. A largest value that fits is kept as it
     * is. A longer one is cut and its last byte that is not 0xFF is raised by one, dropping the bytes after it.
     */
    static ChunkBounds of(BytesRef min, BytesRef max, int boundBytes) {
        final int length = Math.min(sharedLength(min, max), ChunkRangeSkip.MAX_SHARED_BYTES) + boundBytes;
        final byte[] lower = prefix(min, length);
        if (max.length <= length) {
            return new ChunkBounds(lower, prefix(max, length));
        }
        int end = length;
        while (end > 0 && max.bytes[max.offset + end - 1] == (byte) 0xFF) {
            end--;
        }
        if (end == 0) {
            return new ChunkBounds(lower, null);
        }
        final byte[] rounded = prefix(max, end);
        rounded[end - 1]++;
        return new ChunkBounds(lower, rounded);
    }

    private static byte[] prefix(BytesRef value, int length) {
        return Arrays.copyOfRange(value.bytes, value.offset, value.offset + Math.min(value.length, length));
    }

    private static int sharedLength(BytesRef left, BytesRef right) {
        final int mismatch = Arrays.mismatch(
            left.bytes,
            left.offset,
            left.offset + left.length,
            right.bytes,
            right.offset,
            right.offset + right.length
        );
        return mismatch < 0 ? left.length : mismatch;
    }
}
