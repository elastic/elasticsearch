/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * What one query is known to match in each fixed-size block of a segment's documents: nothing, everything, a
 * mixture, or not yet known. A scan that meets a {@link #NONE} block skips it, one that meets an {@link #ALL}
 * block emits it without reading a value, and only {@link #MIXED} and {@link #UNKNOWN} blocks are read.
 *
 * <p>A block is counted in documents, so the states mean the same for a dense or a sparse column and for a
 * single- or multi-valued one. {@link #ALL} means every document of the block matches, so a block that has a
 * document with no value is never {@code ALL}.
 *
 * <p>Two bits a block, 32 to a word. Concurrent searches share an entry, so a write is a compare-and-set on the
 * word, which keeps it from undoing a neighbour's. A block only ever moves from {@link #UNKNOWN} to its answer,
 * and two searches that both decide it decide it the same way, since the answer is a fact of the segment, so
 * a retry is rare and a write happens once a block.
 */
public final class BlockStates {

    public static final byte UNKNOWN = 0;
    public static final byte NONE = 1;
    public static final byte ALL = 2;
    public static final byte MIXED = 3;

    /** The blocks that have to be decided, at the least, before an entry can be found not worth reading. */
    private static final int MIN_BLOCKS_FOR_VERDICT = 64;
    /** An entry is worth reading if at least one decided block in this many is none or all. */
    private static final int MIN_USEFUL_ONE_IN = 20;

    private final AtomicLongArray words;
    private final int blockCount;
    private final int shift;
    private final int maxDoc;
    /** How many blocks were decided as none or all, which a scan skips or emits, and as mixed, which it reads. */
    private final AtomicInteger usefulBlocks = new AtomicInteger();
    private final AtomicInteger mixedBlocks = new AtomicInteger();
    /** Whether any block was ever set to {@link #ALL}, so a scan with none need not look for one. Racy, and only a hint. */
    private boolean anyAll;

    BlockStates(int maxDoc, int shift) {
        this.maxDoc = maxDoc;
        this.shift = shift;
        this.blockCount = blockCount(maxDoc, shift);
        this.words = new AtomicLongArray((blockCount + 31) >>> 5);
    }

    public int shift() {
        return shift;
    }

    public int maxDoc() {
        return maxDoc;
    }

    public int blockCount() {
        return blockCount;
    }

    public byte get(int block) {
        return (byte) ((words.get(block >>> 5) >>> ((block & 31) << 1)) & 3);
    }

    boolean anyAll() {
        return anyAll;
    }

    void set(int block, byte state) {
        assert state != UNKNOWN;
        final int word = block >>> 5;
        final int at = (block & 31) << 1;
        while (true) {
            final long before = words.get(word);
            final long current = (before >>> at) & 3;
            assert current == UNKNOWN || current == state : "block " + block + " was " + current + ", now " + state;
            if (current == state) {
                // Another search decided it first, and counted it.
                break;
            }
            if (words.compareAndSet(word, before, (before & ~(3L << at)) | ((long) state << at))) {
                (state == MIXED ? mixedBlocks : usefulBlocks).incrementAndGet();
                Counters.decided(state);
                break;
            }
        }
        if (state == ALL) {
            anyAll = true;
        }
    }

    /**
     * Whether reading through this entry is worth what it costs. Not once a good part of the segment has been decided and
     * almost none of it can be skipped or emitted: the entry then only adds the cost of recording to a scan of every
     * block, as for a filter that matches a few documents in every block. A segment does not change, so the verdict
     * stands, and a scan that finds more of the segment undecided than that gets no verdict.
     */
    public boolean worthReading() {
        final int useful = usefulBlocks.get();
        final int decided = useful + mixedBlocks.get();
        if (decided < Math.max(MIN_BLOCKS_FOR_VERDICT, blockCount / 4)) {
            return true;
        }
        return useful * (long) MIN_USEFUL_ONE_IN >= decided;
    }

    /** The first document of {@code block}. */
    int blockStart(int block) {
        return block << shift;
    }

    /** The first document after {@code block}, or {@code maxDoc} for the last block. */
    int blockEnd(int block) {
        return (int) Math.min(((long) block + 1) << shift, maxDoc);
    }

    public long ramBytesUsed() {
        return ramBytesUsed(blockCount);
    }

    /** What states of {@code blockCount} blocks come to, without making them. */
    static long ramBytesUsed(int blockCount) {
        return ((blockCount + 31) >>> 5) * 8L + 32L;
    }

    /** How many blocks of {@code 2^shift} documents a segment of {@code maxDoc} documents has. */
    static int blockCount(int maxDoc, int shift) {
        return (int) (((long) maxDoc + (1L << shift) - 1) >>> shift);
    }

    /** How many blocks are in each state, for tests and benchmarks: {@code [unknown, none, all, mixed]}. */
    public int[] histogram() {
        final int[] counts = new int[4];
        for (int block = 0; block < blockCount; block++) {
            counts[get(block)]++;
        }
        return counts;
    }
}
