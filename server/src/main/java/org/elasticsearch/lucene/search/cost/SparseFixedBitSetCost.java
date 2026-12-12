/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search.cost;

import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * The heap of a {@code SparseFixedBitSet(maxDoc)}, the per-leaf doc set that {@code BitSet#of} builds for an iterator that costs less
 * than {@code maxDoc >>> 7}. Unlike a {@code FixedBitSet} it grows with the documents it is given, so what it will take is not known
 * before it is filled. This is the most it can take, for a caller that reserves memory first and settles on the set's own
 * {@code ramBytesUsed()} once it is filled.
 */
public final class SparseFixedBitSetCost {

    /** The {@code SparseFixedBitSet} object, without the arrays it refers to. */
    private static final long INSTANCE_BYTES = RamUsageEstimator.shallowSizeOfInstance(SparseFixedBitSet.class);

    /** The documents of one block. */
    private static final long BLOCK_DOCS = 4096L;

    /** The {@code long[1]} that a block's words start as. */
    private static final long ONE_WORD_BYTES = longArrayBytes(1);

    /** The {@code long[]} of a block that has documents in each of its words. */
    private static final long EVERY_WORD_BYTES = longArrayBytes(BLOCK_DOCS / Long.SIZE);

    private SparseFixedBitSetCost() {}

    /**
     * The most that the bit set over a leaf of {@code maxDoc} documents can take with {@code docs} of them set, wherever they are and
     * in whichever order they are set.
     * <p>
     * The set has a word of index and a reference to a {@code long[]} for each block of documents. A block keeps the words that have
     * documents in that array and grows it by half at a time, which never comes to more than a {@code long[1]} per document. No block
     * keeps more than all of its words, so the result is also bounded for a {@code docs} that is too high, as the cost of an iterator
     * can be: pass {@code Long.MAX_VALUE} for the most that any number of documents takes.
     */
    public static long maxBytes(int maxDoc, long docs) {
        final long blocks = (maxDoc + BLOCK_DOCS - 1) / BLOCK_DOCS;
        final long indices = longArrayBytes(blocks);
        final long blockWords = RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + blocks * RamUsageEstimator.NUM_BYTES_OBJECT_REF
        );
        final long everyWord = blocks * EVERY_WORD_BYTES;
        // The cost of an iterator has no upper limit, so compare before multiplying.
        final long words = docs < everyWord / ONE_WORD_BYTES ? docs * ONE_WORD_BYTES : everyWord;
        return INSTANCE_BYTES + indices + blockWords + words;
    }

    private static long longArrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length * Long.BYTES);
    }
}
