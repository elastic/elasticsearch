/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Nullable;

import java.io.IOException;

/**
 * Runs a column's match iterator through a segment's {@link BlockPredicateCache}. Blocks the cache knows hold no
 * match are skipped, blocks it knows are all matches are emitted without reading a value, and every other block
 * is read by the iterator it wraps, while what that read decides is recorded for the next query.
 *
 * <p>It stays two-phase. The approximation walks candidates as the wrapped one does, and {@link #matches()} is
 * still the only place a value is compared, so a query led by another filter pays for no more documents than it
 * did. Nothing is read to fill the cache: a block is recorded only from documents the query decided on its own
 * account, so a query that stops early leaves the rest of the entry unknown.
 *
 * <p>The cache can only ever be wrong by being stale, and a segment does not change, so it never is. A state read
 * stale-low (a block another search has since decided) costs a read, never a wrong answer.
 */
public final class BlockCachingTwoPhase extends TwoPhaseIterator {

    /**
     * {@code matches} served through the cache of its segment, or {@code matches} itself when there is no cache.
     *
     * @param key what stands for the query in the cache; see {@link BlockPredicateCache}
     */
    public static DocIdSetIterator wrap(@Nullable BlockPredicateCache cache, Object key, DocIdSetIterator matches) {
        if (cache == null) {
            return matches;
        }
        final BlockStates states = cache.states(key);
        // No room for an entry, or nothing to skip or emit in what has been seen of this segment: the wrapped iterator alone.
        if (states == null || states.blockCount() == 0) {
            return matches;
        }
        if (states.worthReading() == false) {
            Counters.QUERIES_BYPASSED.increment();
            return matches;
        }
        Counters.QUERIES_WRAPPED.increment();
        TwoPhaseIterator inner = TwoPhaseIterator.unwrap(matches);
        if (inner == null) {
            inner = new EveryCandidate(matches);
        }
        return TwoPhaseIterator.asDocIdSetIterator(new BlockCachingTwoPhase(inner, states, new BlockRecorder(states)));
    }

    /** A plain iterator as two-phase: every document it finds is a match. */
    private static final class EveryCandidate extends TwoPhaseIterator {
        EveryCandidate(DocIdSetIterator iterator) {
            super(iterator);
        }

        @Override
        public boolean matches() {
            return true;
        }

        @Override
        public float matchCost() {
            return 0f;
        }

        @Override
        public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
            approximation.intoBitSet(upTo, bitSet, offset);
        }
    }

    private final TwoPhaseIterator inner;
    private final DocIdSetIterator innerApproximation;
    private final BlockStates states;
    private final BlockRecorder recorder;
    private final Approximation approximation;
    private final int shift;
    private final int maxDoc;

    private BlockCachingTwoPhase(TwoPhaseIterator inner, BlockStates states, BlockRecorder recorder) {
        this(inner, states, recorder, new Approximation(inner.approximation(), states, recorder));
    }

    private BlockCachingTwoPhase(TwoPhaseIterator inner, BlockStates states, BlockRecorder recorder, Approximation approximation) {
        super(approximation);
        this.inner = inner;
        this.innerApproximation = inner.approximation();
        this.states = states;
        this.recorder = recorder;
        this.approximation = approximation;
        this.shift = states.shift();
        this.maxDoc = states.maxDoc();
    }

    @Override
    public boolean matches() throws IOException {
        final int doc = approximation.docID();
        if (approximation.stateOf(doc >>> shift) == BlockStates.ALL) {
            return true;
        }
        // Not a block it can skip over, so the wrapped iterator is on this document.
        assert innerApproximation.docID() == doc;
        final boolean matched = inner.matches();
        recorder.observe(doc, matched);
        return matched;
    }

    @Override
    public float matchCost() {
        return inner.matchCost();
    }

    @Override
    public int docIDRunEnd() throws IOException {
        final int doc = approximation.docID();
        if (states.get(doc >>> shift) == BlockStates.ALL) {
            return states.blockEnd(doc >>> shift);
        }
        return inner.docIDRunEnd();
    }

    @Override
    public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
        upTo = Math.min(upTo, maxDoc);
        int doc = approximation.docID();
        while (doc < upTo) {
            final int block = doc >>> shift;
            final int segmentEnd = Math.min(states.blockEnd(block), upTo);
            final byte blockState = states.get(block);
            // The block the iterator was moved into has been counted by that move, unless a bulk read moved it.
            if (approximation.firstVisit(block)) {
                Counters.visited(blockState);
            }
            switch (blockState) {
                case BlockStates.ALL -> {
                    bitSet.set(doc - offset, segmentEnd - offset);
                    doc = approximation.skipTo(segmentEnd);
                }
                // Another search may have decided the block since this one stopped on a candidate in it.
                case BlockStates.NONE -> doc = approximation.skipTo(segmentEnd);
                case BlockStates.UNKNOWN, BlockStates.MIXED -> {
                    // The blocks that have to be read are read together, in one call: a wrapped iterator that can hop over
                    // a stretch it has no use for does so once, and not once a block, and a call a block is most of what
                    // the cache would cost on a column the wrapped iterator scans for next to nothing.
                    int lastBlock = block;
                    int end = segmentEnd;
                    boolean undecided = blockState == BlockStates.UNKNOWN;
                    while (end < upTo) {
                        final byte next = states.get(lastBlock + 1);
                        if (next == BlockStates.ALL || next == BlockStates.NONE) {
                            break;
                        }
                        Counters.visited(next);
                        undecided |= next == BlockStates.UNKNOWN;
                        lastBlock++;
                        end = Math.min(states.blockEnd(lastBlock), upTo);
                    }
                    approximation.firstVisit(lastBlock);
                    readRun(doc, end, block, lastBlock, undecided, bitSet, offset);
                    doc = approximation.skipTo(end);
                }
                default -> throw new AssertionError("unknown block state");
            }
        }
    }

    /**
     * Has the wrapped iterator fill {@code [doc, end)}, which runs over blocks {@code firstBlock} to {@code lastBlock}, and
     * records what it found for the blocks not yet decided.
     */
    private void readRun(int doc, int end, int firstBlock, int lastBlock, boolean undecided, FixedBitSet bitSet, int offset)
        throws IOException {
        // A count is only the answer for this query if nothing else had set a bit there already, and only a block not yet
        // decided needs one.
        final boolean count = undecided && bitSet.nextSetBit(doc - offset, end - offset) == DocIdSetIterator.NO_MORE_DOCS;
        inner.intoBitSet(end, bitSet, offset);
        // It stopped on the first candidate at or after end; none between was one.
        final int next = innerApproximation.docID();
        final int passedTo = next == DocIdSetIterator.NO_MORE_DOCS ? maxDoc : next;
        if (count) {
            for (int block = firstBlock; block <= lastBlock; block++) {
                if (states.get(block) == BlockStates.UNKNOWN) {
                    final int from = Math.max(doc, states.blockStart(block));
                    final int to = Math.min(end, states.blockEnd(block));
                    recorder.evaluated(from, to, bitSet.cardinality(from - offset, to - offset));
                }
            }
        }
        if (passedTo > end) {
            recorder.evaluated(end, passedTo, 0);
        }
    }

    /** Candidates: every document of an all-match block, and those of the wrapped iterator elsewhere. */
    private static final class Approximation extends DocIdSetIterator {
        private final DocIdSetIterator in;
        private final BlockStates states;
        private final BlockRecorder recorder;
        private final int shift;
        private final int maxDoc;
        private int doc = -1;
        /**
         * The state last read for {@link #stateBlock}. A block only moves from unknown to its answer, so a state read
         * earlier is at worst out of date, which costs a read of a block that has since been decided and never a wrong
         * answer. Reading it once a block, and not for every document, is what keeps a scan of unknown blocks cheap.
         */
        private int stateBlock = -1;
        private byte state;
        /** Whether landing in a block is counted: not when a bulk read moves the iterator, which counts the blocks it goes through itself. */
        private boolean counting = true;
        /** The block whose visit was last counted, so that a block the iterator stays in, or that a bulk read begins in, is counted once. */
        private int countedBlock = -1;

        Approximation(DocIdSetIterator in, BlockStates states, BlockRecorder recorder) {
            this.in = in;
            this.states = states;
            this.recorder = recorder;
            this.shift = states.shift();
            this.maxDoc = states.maxDoc();
        }

        @Override
        public int docID() {
            return doc;
        }

        /** What the cache knew of {@code block} when this last looked, which is read again only when the block changes. */
        byte stateOf(int block) {
            if (block != stateBlock) {
                state = states.get(block);
                stateBlock = block;
            }
            return state;
        }

        /** Whether {@code block} has not been counted as visited yet, and if so counts it as the one that was. */
        boolean firstVisit(int block) {
            if (block == countedBlock) {
                return false;
            }
            countedBlock = block;
            return true;
        }

        private void landedIn(int block, byte blockState) {
            if (counting && firstVisit(block)) {
                Counters.visited(blockState);
            }
        }

        /** As {@link #advance}, for a bulk read that counts the block it lands in itself; a block skipped on the way is still counted. */
        int skipTo(int target) throws IOException {
            counting = false;
            try {
                return advance(target);
            } finally {
                counting = true;
            }
        }

        @Override
        public int nextDoc() throws IOException {
            // Asked again once it has run out, as a conjunction does, and one more than the last document overflows.
            return doc == NO_MORE_DOCS ? NO_MORE_DOCS : advance(doc + 1);
        }

        @Override
        public int advance(int target) throws IOException {
            int at = target;
            while (true) {
                if (at >= maxDoc || doc == NO_MORE_DOCS) {
                    return doc = NO_MORE_DOCS;
                }
                final int block = at >>> shift;
                final byte blockState = stateOf(block);
                if (blockState == BlockStates.NONE) {
                    Counters.visited(BlockStates.NONE);
                    at = states.blockEnd(block);
                    continue;
                }
                if (blockState == BlockStates.ALL) {
                    landedIn(block, BlockStates.ALL);
                    return doc = at;
                }
                int candidate = in.docID();
                if (candidate < at) {
                    candidate = in.advance(at);
                    // Everything the wrapped iterator passed over was not one of its candidates, so was decided.
                    final int passedTo = candidate == NO_MORE_DOCS ? maxDoc : candidate;
                    if (passedTo > at) {
                        recorder.evaluated(at, passedTo, 0);
                    }
                }
                // The wrapped iterator knows nothing of a block that is all matches, and may have stepped over one.
                final int limit = candidate == NO_MORE_DOCS ? maxDoc : candidate;
                final int allStart = states.anyAll() ? firstAllBlockStart(block + 1, limit) : -1;
                if (allStart >= 0) {
                    landedIn(allStart >>> shift, BlockStates.ALL);
                    return doc = allStart;
                }
                if (candidate == NO_MORE_DOCS) {
                    return doc = NO_MORE_DOCS;
                }
                final int candidateBlock = candidate >>> shift;
                final byte candidateState = stateOf(candidateBlock);
                if (candidateState == BlockStates.NONE) {
                    Counters.visited(BlockStates.NONE);
                    at = states.blockEnd(candidateBlock);
                    continue;
                }
                landedIn(candidateBlock, candidateState);
                return doc = candidate;
            }
        }

        /** The start of the first all-match block that begins before {@code limit}, from {@code firstBlock} on, or -1. */
        private int firstAllBlockStart(int firstBlock, int limit) {
            for (int b = firstBlock; b < states.blockCount() && states.blockStart(b) < limit; b++) {
                if (states.get(b) == BlockStates.ALL) {
                    return states.blockStart(b);
                }
            }
            return -1;
        }

        @Override
        public long cost() {
            return in.cost();
        }
    }
}
