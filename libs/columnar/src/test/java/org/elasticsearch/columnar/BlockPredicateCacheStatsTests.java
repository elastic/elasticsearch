/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.predicatecache.BlockCachingTwoPhase;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCacheStats;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.indexOneSegment;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.oneSlotEach;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * The counts of {@link BlockPredicateCacheStats}. They are kept for the whole process, so every test takes the stats
 * before and after and looks at the difference. Most drive the wrapper over a two-phase iterator of their own in which every
 * document is a candidate and the matches lie where the test puts them, so each count can be worked out in advance.
 */
public class BlockPredicateCacheStatsTests extends ESTestCase {

    private static final int SHIFT = 8;
    private static final int BLOCK = 1 << SHIFT;

    private final List<BlockPredicateCache> caches = new ArrayList<>();

    private BlockPredicateCache newCache(int maxDoc, int maxEntries, long maxBytes) {
        final BlockPredicateCache cache = new BlockPredicateCache(maxDoc, SHIFT, maxEntries, maxBytes);
        caches.add(cache);
        return cache;
    }

    @After
    public void closeCaches() {
        caches.forEach(BlockPredicateCache::close);
    }

    /** Every document is a candidate, and a document matches where {@code hot} says. */
    private static final class Hot extends TwoPhaseIterator {
        private final boolean[] hot;

        Hot(boolean[] hot) {
            super(DocIdSetIterator.range(0, hot.length));
            this.hot = hot;
        }

        @Override
        public boolean matches() {
            return hot[approximation.docID()];
        }

        @Override
        public float matchCost() {
            return 1f;
        }
    }

    /** 40 blocks: ten matching nothing, ten matching everything, ten of both, ten matching nothing. */
    private static boolean[] layout() {
        final boolean[] hot = new boolean[40 * BLOCK];
        for (int doc = 0; doc < hot.length; doc++) {
            final int block = doc / BLOCK;
            hot[doc] = block >= 10 && block < 20 || block >= 20 && block < 30 && doc % 2 == 0;
        }
        return hot;
    }

    private static DocIdSetIterator wrapped(BlockPredicateCache cache, Object key, boolean[] hot) {
        return BlockCachingTwoPhase.wrap(cache, key, TwoPhaseIterator.asDocIdSetIterator(new Hot(hot)));
    }

    private static int drain(DocIdSetIterator it) throws IOException {
        int found = 0;
        for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
            found++;
        }
        return found;
    }

    public void testEntriesAreCountedAsTheyAreMadeHitEvictedAndReleased() {
        final BlockPredicateCacheStats before = BlockPredicateCache.stats();
        final BlockPredicateCache cache = newCache(10 * BLOCK, 3, Long.MAX_VALUE);
        assertNotNull(cache.states("a"));
        assertNotNull(cache.states("a"));
        assertNotNull(cache.states("b"));
        assertNotNull(cache.states("c"));
        // A fourth entry has no room under the limit of three, so the least recently used goes.
        assertNotNull(cache.states("d"));

        final BlockPredicateCacheStats held = BlockPredicateCache.stats().minus(before);
        assertEquals("one cache is open", 1, held.segmentCaches());
        assertEquals("four entries were made", 4, held.entryMisses());
        assertEquals("one lookup found its entry", 1, held.entryHits());
        assertEquals("one entry made room", 1, held.evictions());
        assertEquals("three are held", 3, held.entries());
        assertEquals("charged what the cache says it holds", cache.ramBytesUsed(), held.ramBytes());
        assertEquals(0, held.entriesRefused());

        cache.close();
        final BlockPredicateCacheStats released = BlockPredicateCache.stats().minus(before);
        assertEquals("closing gives back the cache, its entries and their bytes", 0, released.segmentCaches());
        assertEquals(0, released.entries());
        assertEquals(0, released.ramBytes());
        assertEquals("the counts since the start stay", 4, released.entryMisses());
    }

    public void testRefusedEntriesAreCounted() {
        final BlockPredicateCacheStats before = BlockPredicateCache.stats();
        final BlockPredicateCache tooSmall = newCache(10 * BLOCK, 8, 1);
        assertNull(tooSmall.states("a"));
        final BlockPredicateCache closed = newCache(10 * BLOCK, 8, Long.MAX_VALUE);
        closed.close();
        assertNull(closed.states("a"));
        final BlockPredicateCacheStats delta = BlockPredicateCache.stats().minus(before);
        assertEquals("one for being too large, one for being closed", 2, delta.entriesRefused());
        assertEquals(0, delta.entryMisses());
        assertEquals(0, delta.entries());
    }

    public void testBlocksDecidedAndGoneThroughByAScanOneDocumentAtATime() throws IOException {
        final boolean[] hot = layout();
        final BlockPredicateCache cache = newCache(hot.length, 8, Long.MAX_VALUE);

        // The first scan has nothing known, so it reads every block and records what it finds.
        BlockPredicateCacheStats before = BlockPredicateCache.stats();
        assertEquals(10 * BLOCK + 5 * BLOCK, drain(wrapped(cache, "q", hot)));
        BlockPredicateCacheStats cold = BlockPredicateCache.stats().minus(before);
        assertEquals(1, cold.queriesWrapped());
        assertEquals("ten blocks match nothing and ten more match nothing", 20, cold.blocksDecidedNone());
        assertEquals(10, cold.blocksDecidedAll());
        assertEquals(10, cold.blocksDecidedMixed());
        assertEquals("every block was undecided when read", 40, cold.blocksReadUnknown());
        assertEquals(0, cold.blocksSkipped() + cold.blocksEmitted() + cold.blocksReadMixed());

        // The second finds all of it known: it skips, emits and reads the blocks the first found, and decides nothing.
        before = BlockPredicateCache.stats();
        assertEquals(15 * BLOCK, drain(wrapped(cache, "q", hot)));
        BlockPredicateCacheStats warm = BlockPredicateCache.stats().minus(before);
        assertEquals(1, warm.queriesWrapped());
        assertEquals(20, warm.blocksSkipped());
        assertEquals(10, warm.blocksEmitted());
        assertEquals(10, warm.blocksReadMixed());
        assertEquals(0, warm.blocksReadUnknown());
        assertEquals(0, warm.blocksDecidedNone() + warm.blocksDecidedAll() + warm.blocksDecidedMixed());
        assertEquals("three blocks in four were not read", 0.75, warm.blocksAvoidedShare(), 1e-9);
        assertEquals("the lookup found its entry", 1, warm.entryHits());
    }

    /** A bulk read counts each block it goes through, as an iterator moving a document at a time does. */
    public void testBlocksGoneThroughByABulkRead() throws IOException {
        final boolean[] hot = layout();
        final BlockPredicateCache cache = newCache(hot.length, 8, Long.MAX_VALUE);
        drain(wrapped(cache, "q", hot));

        final BlockPredicateCacheStats before = BlockPredicateCache.stats();
        final TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(wrapped(cache, "q", hot));
        assertNotNull(twoPhase);
        final FixedBitSet bits = new FixedBitSet(hot.length);
        twoPhase.approximation().nextDoc();
        // In windows of 4096 documents, as a bulk scorer asks, which are whole blocks.
        for (int upTo = 4096;; upTo += 4096) {
            final int end = Math.min(upTo, hot.length);
            twoPhase.intoBitSet(end, bits, 0);
            if (end == hot.length) {
                break;
            }
        }
        for (int doc = 0; doc < hot.length; doc++) {
            assertEquals("document " + doc, hot[doc], bits.get(doc));
        }
        final BlockPredicateCacheStats delta = BlockPredicateCache.stats().minus(before);
        assertEquals(20, delta.blocksSkipped());
        assertEquals(10, delta.blocksEmitted());
        assertEquals(10, delta.blocksReadMixed());
        assertEquals(0, delta.blocksReadUnknown());
    }

    /** Where every block holds a match and a miss, a scan that has seen enough leaves the query alone, and says so. */
    public void testBypassedQueriesAreCounted() throws IOException {
        final boolean[] hot = new boolean[100 * BLOCK];
        for (int doc = 0; doc < hot.length; doc++) {
            hot[doc] = doc % 2 == 0;
        }
        final BlockPredicateCache cache = newCache(hot.length, 8, Long.MAX_VALUE);
        final BlockPredicateCacheStats start = BlockPredicateCache.stats();
        drain(wrapped(cache, "q", hot));
        assertEquals("the first scan found every block mixed", 100, BlockPredicateCache.stats().minus(start).blocksDecidedMixed());

        final BlockPredicateCacheStats before = BlockPredicateCache.stats();
        drain(wrapped(cache, "q", hot));
        final BlockPredicateCacheStats delta = BlockPredicateCache.stats().minus(before);
        assertEquals("every block is mixed, so nothing to gain", 1, delta.queriesBypassed());
        assertEquals(0, delta.queriesWrapped());
        assertEquals("a bypassed query goes through no blocks", 0, delta.blocksSkipped() + delta.blocksReadMixed());
    }

    /** The same through a real searcher and a real column: the second run finds the entry the first made, and skips by it. */
    public void testThroughASearcher() throws IOException {
        final int maxDoc = 40 * BLOCK;
        final List<String> values = new ArrayList<>();
        for (int doc = 0; doc < maxDoc; doc++) {
            values.add(doc / BLOCK >= 10 && doc / BLOCK < 20 ? "hot" : "cold-" + doc);
        }
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), "kw", oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                final Query query = ColumnarStringTermQuery.term("kw", new BytesRef("hot"), false, ScanBudget.UNLIMITED);

                BlockPredicateCacheStats before = BlockPredicateCache.stats();
                assertEquals(10 * BLOCK, found(searcher, query).size());
                final BlockPredicateCacheStats first = BlockPredicateCache.stats().minus(before);
                assertEquals("the first run made the entry", 1, first.entryMisses());
                assertThat("and recorded blocks as it went", first.blocksDecidedNone() + first.blocksDecidedAll(), greaterThan(0L));

                before = BlockPredicateCache.stats();
                assertEquals(10 * BLOCK, found(searcher, query).size());
                final BlockPredicateCacheStats second = BlockPredicateCache.stats().minus(before);
                assertThat("the second found it", second.entryHits(), greaterThanOrEqualTo(1L));
                assertEquals(0, second.entryMisses());
                assertThat("and skipped or emitted blocks by it", second.blocksSkipped() + second.blocksEmitted(), greaterThan(0L));
            }
        }
    }
}
