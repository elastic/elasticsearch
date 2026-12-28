/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Releasable;

import java.util.Arrays;

/**
 * A queue with one bit per list entry: filled a page at a time, emptied a batch at a time, so that the same entries can be
 * compared across children whose pages end at different places. Indexes count from the first entry still in the queue.
 */
final class EntryBits implements Releasable {

    private static final String LABEL = "parquet list entries";

    private final CircuitBreaker breaker;
    private long[] words = new long[0];
    private long charged;
    /** Position in {@link #words} of the first entry; the array can hold more than 2^31 bits. Bits past the last entry are zero. */
    private long head;
    private int size;

    EntryBits(CircuitBreaker breaker) {
        this.breaker = breaker;
    }

    int size() {
        return size;
    }

    /** Appends the low {@code count} bits of {@code bits}, at most 64 of them. */
    void append(long bits, int count) {
        if (count == 0) {
            return;
        }
        if (head + size + count > words.length * 64L) {
            makeRoom(count);
        }
        bits &= -1L >>> -count;
        long at = head + size;
        int word = (int) (at >>> 6);
        words[word] |= bits << at;
        if ((at & 63) + count > 64) {
            words[word + 1] |= bits >>> -at;
        }
        size += count;
    }

    /** Appends only those of the 64 {@code bits} that {@code selected} has set. */
    void appendSelected(long bits, long selected) {
        // Nothing to move when the selected ones are the lowest, as they are outside an inner list.
        boolean lowest = (selected & (selected + 1)) == 0;
        append(lowest ? bits : Long.compress(bits, selected), Long.bitCount(selected));
    }

    private void makeRoom(int count) {
        int from = (int) (head >>> 6);
        int used = wordsFor(head + size) - from;
        int needed = wordsFor((head & 63) + (long) size + count);
        long[] target = words;
        long bytes = 0;
        // Moving the entries down is enough only when it frees half the array; otherwise appends would move them every time.
        boolean grow = needed > words.length / 2;
        if (grow) {
            int length = Math.max(needed, Math.max(16, words.length * 2));
            bytes = RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Long.BYTES * length);
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            // Before the allocation, so that closing releases it also when that fails.
            charged += bytes;
            target = new long[length];
        }
        System.arraycopy(words, from, target, 0, used);
        head &= 63;
        if (grow) {
            breaker.addWithoutBreaking(bytes - charged);
            charged = bytes;
            words = target;
        } else {
            Arrays.fill(words, used, words.length, 0L);
        }
    }

    private static int wordsFor(long bits) {
        return Math.toIntExact((bits + 63) >>> 6);
    }

    boolean get(int index) {
        assert index >= 0 && index < size : index + " of " + size;
        long at = head + index;
        return (words[(int) (at >>> 6)] & (1L << at)) != 0;
    }

    /** The 64 bits from {@code index} on, zero past the last entry. */
    private long word(int index) {
        long at = head + index;
        int w = (int) (at >>> 6);
        long low = words[w] >>> at;
        return (at & 63) == 0 || w + 1 == words.length ? low : low | words[w + 1] << -at;
    }

    /** The first of the first {@code count} entries whose bit differs from {@code other}'s, or {@code count}. */
    int firstDifference(EntryBits other, int count) {
        for (int i = 0; i < count; i += 64) {
            long difference = word(i) ^ other.word(i);
            if (difference != 0) {
                return Math.min(count, i + Long.numberOfTrailingZeros(difference));
            }
        }
        return count;
    }

    /**
     * The first of the first {@code count} entries that is set here while the entry {@code ahead} after it is not set in
     * {@code other}, or {@code count}. {@code other} has at least {@code count + ahead} entries.
     */
    int firstSetWithout(EntryBits other, int ahead, int count) {
        for (int i = 0; i < count; i += 64) {
            long alone = word(i) & ~other.word(i + ahead);
            if (alone != 0) {
                return Math.min(count, i + Long.numberOfTrailingZeros(alone));
            }
        }
        return count;
    }

    /** The first set bit in {@code [from, to)}, or {@code to}. */
    int nextSet(int from, int to) {
        for (int i = from; i < to; i += 64) {
            long bits = word(i);
            if (bits != 0) {
                return Math.min(to, i + Long.numberOfTrailingZeros(bits));
            }
        }
        return to;
    }

    /** The last set bit before {@code end}, or {@code -1}. */
    int lastSetBefore(int end) {
        for (int to = end; to > 0; to -= 64) {
            int from = Math.max(0, to - 64);
            long bits = word(from) & (-1L >>> -(to - from));
            if (bits != 0) {
                return from + 63 - Long.numberOfLeadingZeros(bits);
            }
        }
        return -1;
    }

    /** With bits that mark row starts, the row of each of the first {@code count} entries, counted from the first start. */
    void rowOfEach(int[] rows, int count) {
        int row = -1;
        for (int i = 0; i < count; i += 64) {
            long bits = word(i);
            for (int entry = i, end = Math.min(count, i + 64); entry < end; entry++, bits >>>= 1) {
                row += (int) (bits & 1);
                rows[entry] = row;
            }
        }
    }

    /** How many of the first {@code count} bits are set. */
    int cardinality(int count) {
        int set = 0;
        for (int i = 0; i < count; i += 64) {
            long bits = word(i);
            set += Long.bitCount(count - i < 64 ? bits & (-1L >>> -(count - i)) : bits);
        }
        return set;
    }

    /** Removes the first {@code count} entries. */
    void drop(int count) {
        assert count >= 0 && count <= size : count + " of " + size;
        head += count;
        size -= count;
    }

    @Override
    public void close() {
        words = new long[0];
        head = 0;
        size = 0;
        breaker.addWithoutBreaking(-charged);
        charged = 0;
    }
}
