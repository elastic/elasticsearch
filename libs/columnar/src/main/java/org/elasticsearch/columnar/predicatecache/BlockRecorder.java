/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

/**
 * Turns what a scan evaluates anyway into {@link BlockStates}. A scan reports ranges of documents it has decided,
 * in increasing order, and how many of them matched. A block is recorded as soon as it is known: a block with
 * both a match and a non-match is {@link BlockStates#MIXED} from the second kind seen, and a block is
 * {@link BlockStates#NONE} or {@link BlockStates#ALL} only once every document of it has been decided. A block
 * the scan left partly undecided stays {@link BlockStates#UNKNOWN}.
 *
 * <p>Nothing is evaluated for the cache: this only counts. Held per iterator, with the state of one block.
 */
final class BlockRecorder {

    private final BlockStates states;
    private final int shift;
    private final int maxDoc;

    private int block = -1;
    /** The documents of {@link #block}, so a document inside it can be counted without working out its block. */
    private int windowStart;
    private int windowEnd;
    private int blockLength;
    private boolean decided;
    private int evaluated;
    private int matched;
    /** Everything before this is already reported, so a document decided twice is counted once. */
    private int reportedTo;

    BlockRecorder(BlockStates states) {
        this.states = states;
        this.shift = states.shift();
        this.maxDoc = states.maxDoc();
    }

    /**
     * One document was decided. This is what a read of every candidate calls, so a document inside the block being counted
     * takes a few comparisons and nothing else.
     */
    void observe(int doc, boolean matches) {
        if (doc < windowStart || doc >= windowEnd || doc < reportedTo) {
            evaluated(doc, doc + 1, matches ? 1 : 0);
            return;
        }
        reportedTo = doc + 1;
        if (decided) {
            return;
        }
        evaluated++;
        if (matches) {
            matched++;
        }
        if (matched > 0 && evaluated > matched) {
            states.set(block, BlockStates.MIXED);
            decided = true;
        } else if (evaluated == blockLength) {
            states.set(block, matched == 0 ? BlockStates.NONE : BlockStates.ALL);
            decided = true;
        }
    }

    /**
     * Documents in {@code [from, to)} were decided and {@code matches} of them match. A range that holds a match
     * lies in one block; a range with none may span any number.
     */
    void evaluated(int from, int to, int matches) {
        from = Math.max(from, reportedTo);
        to = Math.min(to, maxDoc);
        if (from >= to) {
            return;
        }
        assert matches == 0 || (from >>> shift) == ((to - 1) >>> shift) : "matches in a range over several blocks";
        reportedTo = to;
        while (from < to) {
            final int b = from >>> shift;
            if (b != block) {
                enter(b);
            }
            final int segmentEnd = Math.min(to, states.blockEnd(b));
            if (decided == false) {
                evaluated += segmentEnd - from;
                matched += segmentEnd == to ? matches : 0;
                if (matched > 0 && evaluated > matched) {
                    states.set(b, BlockStates.MIXED);
                    decided = true;
                } else if (evaluated == blockLength) {
                    states.set(b, matched == 0 ? BlockStates.NONE : BlockStates.ALL);
                    decided = true;
                }
            }
            from = segmentEnd;
        }
    }

    private void enter(int b) {
        block = b;
        windowStart = states.blockStart(b);
        windowEnd = states.blockEnd(b);
        blockLength = windowEnd - windowStart;
        evaluated = 0;
        matched = 0;
        decided = states.get(b) != BlockStates.UNKNOWN;
    }
}
