/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search.cost;

import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class SparseFixedBitSetCostTests extends ESTestCase {

    public void testCoversEmptyBitSet() {
        for (int maxDoc : new int[] { 1, 4095, 4096, 4097, 1 << 20, between(1, 1 << 24) }) {
            assertCovers("maxDoc=" + maxDoc, SparseFixedBitSetCost.maxBytes(maxDoc, 0), new SparseFixedBitSet(maxDoc));
        }
    }

    /** However its documents are spread and whichever way it is filled, the set takes no more than the most for as many documents. */
    public void testCoversRealBitSet() throws IOException {
        int maxDoc = between(1, 1 << 16);
        // From one document per block to every word of every block.
        int docs = between(1, Math.min(maxDoc, 1 << between(0, 16)));
        // Clustered documents share words and blocks, scattered ones do not.
        int range = randomBoolean() ? maxDoc : Math.min(maxDoc, docs * between(1, 128));
        int offset = between(0, maxDoc - range);
        FixedBitSet picked = new FixedBitSet(maxDoc);
        for (int i = 0; i < docs; i++) {
            picked.set(offset + between(0, range - 1));
        }
        List<Integer> shuffled = new ArrayList<>(picked.cardinality());
        for (int doc = 0; doc < maxDoc; doc++) {
            if (picked.get(doc)) {
                shuffled.add(doc);
            }
        }
        Collections.shuffle(shuffled, random());
        long maxBytes = SparseFixedBitSetCost.maxBytes(maxDoc, shuffled.size());
        String description = "maxDoc=" + maxDoc + ", docs=" + shuffled.size() + ", range=" + range;

        // In random order, so that words are inserted in the middle of a block's array as well as appended to it.
        SparseFixedBitSet oneByOne = new SparseFixedBitSet(maxDoc);
        shuffled.forEach(oneByOne::set);
        assertCovers(description, maxBytes, oneByOne);

        FixedBitSet half = new FixedBitSet(maxDoc);
        shuffled.subList(0, shuffled.size() / 2).forEach(half::set);
        // A cost at or above the number of blocks fills a block at a time, a lower one sets document by document.
        for (long cost : new long[] { 0, shuffled.size(), Long.MAX_VALUE }) {
            SparseFixedBitSet filled = new SparseFixedBitSet(maxDoc);
            filled.or(new BitSetIterator(picked, cost));
            assertCovers(description + ", cost=" + cost, maxBytes, filled);

            // And in two parts, so that the second merges into blocks that the first started.
            SparseFixedBitSet merged = new SparseFixedBitSet(maxDoc);
            merged.or(new BitSetIterator(half, cost));
            merged.or(new BitSetIterator(picked, cost));
            assertCovers(description + ", merged, cost=" + cost, maxBytes, merged);
        }
    }

    /**
     * Check that:
     * - a set with every document-bit set takes no more than maxBytes(maxDoc, Long.MAX_VALUE) which is the cap.
     * - maxBytes(maxDoc, maxDoc) is no more than the cap.
     * - any document count up to Long.MAX_VALUE, never comes out above the cap.
     * */
    public void testBoundedForAnyNumberOfDocuments() {
        int maxDoc = between(1, 1 << 24);
        SparseFixedBitSet everyDocument = new SparseFixedBitSet(maxDoc);
        everyDocument.set(0, maxDoc);
        // The cap
        long mostOfAll = SparseFixedBitSetCost.maxBytes(maxDoc, Long.MAX_VALUE);
        assertCovers("maxDoc=" + maxDoc, mostOfAll, everyDocument);
        assertThat(SparseFixedBitSetCost.maxBytes(maxDoc, maxDoc), lessThanOrEqualTo(mostOfAll));
        // Large enough that multiplying it by the size of a word overflows.
        assertThat(SparseFixedBitSetCost.maxBytes(maxDoc, randomLongBetween(Long.MAX_VALUE / 2, Long.MAX_VALUE)), equalTo(mostOfAll));
    }

    /** Below the cost at which {@code BitSet#of} picks the sparse set, a few documents reserve less than the dense set takes. */
    public void testFewDocumentsReserveLessThanDenseBitSet() {
        int maxDoc = between(1 << 12, 1 << 24);
        assertThat(SparseFixedBitSetCost.maxBytes(maxDoc, (maxDoc >>> 7) / 4), lessThan(FixedBitSetCost.bytes(maxDoc)));
    }

    private static void assertCovers(String description, long maxBytes, SparseFixedBitSet bitSet) {
        assertThat(description, maxBytes, greaterThanOrEqualTo(RamUsageTester.ramUsed(bitSet)));
        assertThat(description, maxBytes, greaterThanOrEqualTo(bitSet.ramBytesUsed()));
    }
}
