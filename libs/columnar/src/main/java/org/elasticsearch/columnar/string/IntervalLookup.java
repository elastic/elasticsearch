/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;

import java.io.IOException;
import java.util.Arrays;

/**
 * Finds the entries whose intervals hold a term, in the partitions of an {@link IntervalSkip} region. The reader of the
 * region and the writer, which measures how well its intervals rule out, share it. It holds buffers and is not shared
 * between threads.
 */
final class IntervalLookup {

    private static final int[] NONE = new int[0];

    private final RandomAccessInput input;
    private final long[] starts;
    private final int[] counts;
    private final long end;
    private final int entryCount;
    private final Bound base = new Bound();
    private final Bound lower = new Bound();
    private final Bound upper = new Bound();
    private final Bound highest = new Bound();
    private long position;
    private long dataBase;
    private long limit;

    /**
     * @param starts where each partition starts in {@code input}, in order
     * @param counts the intervals of each partition
     * @param end    where the last partition ends
     */
    IntervalLookup(RandomAccessInput input, long[] starts, int[] counts, long end, byte[] baseBytes, int entryCount) {
        this.input = input;
        this.starts = starts;
        this.counts = counts;
        this.end = end;
        this.entryCount = entryCount;
        base.ensure(baseBytes.length);
        System.arraycopy(baseBytes, 0, base.bytes, 0, baseBytes.length);
        base.length = baseBytes.length;
    }

    /** The entries, in no order, with an interval that holds {@code term}. */
    int[] entriesHolding(BytesRef term) throws IOException {
        int[] found = NONE;
        int count = 0;
        for (int partition = 0; partition < starts.length; partition++) {
            final int blocks = (int) (((long) counts[partition] + IntervalSkip.BLOCK_ROWS - 1) / IntervalSkip.BLOCK_ROWS);
            final long start = starts[partition];
            dataBase = start + (long) blocks * IntervalSkip.BLOCK_BYTES;
            limit = partition + 1 < starts.length ? starts[partition + 1] : end;
            if (counts[partition] <= 0 || dataBase > limit) {
                throw corrupt("the partition [" + partition + "] of [" + counts[partition] + "] intervals does not fit");
            }
            int low = 0;
            int high = blocks - 1;
            int last = -1;
            while (low <= high) {
                final int middle = (low + high) >>> 1;
                position = blockStart(start, middle);
                readBound(lower, base);
                if (lower.compareTo(term) <= 0) {
                    last = middle;
                    low = middle + 1;
                } else {
                    high = middle - 1;
                }
            }
            for (int block = last; block >= 0; block--) {
                position = blockStart(start, block);
                readBound(lower, base);
                readBound(highest, lower);
                if (highest.compareTo(term) < 0) {
                    break;
                }
                final int rows = Math.min(IntervalSkip.BLOCK_ROWS, counts[partition] - block * IntervalSkip.BLOCK_ROWS);
                int entry = 0;
                for (int row = 0; row < rows; row++) {
                    if (row == 0) {
                        entry = readVInt();
                    } else {
                        readBound(lower, lower);
                        if (lower.compareTo(term) > 0) {
                            break;
                        }
                        final int zigzag = readVInt();
                        entry += (zigzag >>> 1) ^ -(zigzag & 1);
                    }
                    readBound(upper, lower);
                    if (upper.compareTo(term) >= 0) {
                        if (entry < 0 || entry >= entryCount) {
                            throw corrupt("an interval bounds the entry [" + entry + "] outside [0, " + entryCount + ")");
                        }
                        found = ArrayUtil.grow(found, count + 1);
                        found[count++] = entry;
                    }
                }
            }
        }
        return Arrays.copyOf(found, count);
    }

    /** Where the block starts. */
    private long blockStart(long start, int block) throws IOException {
        final int offset = input.readInt(start + (long) block * IntervalSkip.BLOCK_BYTES);
        if (offset < 0 || dataBase + offset >= limit) {
            throw corrupt("the block [" + block + "] is at [" + offset + "] of [" + (limit - dataBase) + "]");
        }
        return dataBase + offset;
    }

    /** Reads the bound at {@link #position} into {@code into}, which is against {@code reference}; {@code into} may be it. */
    private void readBound(Bound into, Bound reference) throws IOException {
        final int shared = readVInt();
        final int suffix = readVInt();
        if (shared < 0 || shared > reference.length || suffix < 0 || position + suffix > limit) {
            throw corrupt("a bound of [" + shared + "] shared bytes and [" + suffix + "] more is outside the partition");
        }
        into.ensure(shared + suffix);
        if (into != reference) {
            System.arraycopy(reference.bytes, 0, into.bytes, 0, shared);
        }
        for (int i = 0; i < suffix; i++) {
            into.bytes[shared + i] = input.readByte(position++);
        }
        into.length = shared + suffix;
    }

    private int readVInt() throws IOException {
        int value = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            final byte b = input.readByte(position++);
            value |= (b & 0x7f) << shift;
            if (b >= 0) {
                return value;
            }
        }
        throw corrupt("a variable length int is too long");
    }

    private CorruptIndexException corrupt(String reason) {
        return new CorruptIndexException("invalid plain skip intervals: " + reason, input.toString());
    }

    /** Bytes of a bound, read from the region. */
    private static final class Bound {
        byte[] bytes = new byte[32];
        int length;

        /** Makes room for {@code size} bytes, keeping what is held. */
        void ensure(int size) {
            if (bytes.length < size) {
                bytes = Arrays.copyOf(bytes, ArrayUtil.oversize(size, Byte.BYTES));
            }
        }

        /** The sign of these bytes against {@code term}, comparing as unsigned. */
        int compareTo(BytesRef term) {
            return Arrays.compareUnsigned(bytes, 0, length, term.bytes, term.offset, term.offset + term.length);
        }
    }
}
