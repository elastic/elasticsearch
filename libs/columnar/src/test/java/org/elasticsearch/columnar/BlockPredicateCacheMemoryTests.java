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
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.predicatecache.BlockCachingTwoPhase;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.predicatecache.BlockStates;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.indexOneSegment;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.oneSlotEach;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * What the block predicate cache holds is bounded by entries, by bytes for a segment and by bytes for the node, and goes
 * back when a segment is closed. Everything is measured against what the node held before, since the count is shared by
 * every cache of the JVM.
 */
public class BlockPredicateCacheMemoryTests extends ESTestCase {

    /** A segment's cache is off until a node turns it on, and these tests read through the cache a segment opens with. */
    @Before
    public void turnTheCacheOn() {
        BlockPredicateCache.setDefaultBlockShift(BlockPredicateCache.DEFAULT_BLOCK_SHIFT);
    }

    @After
    public void turnTheCacheOff() {
        BlockPredicateCache.setDefaultBlockShift(0);
    }

    private static final String FIELD = "kw";
    private static final int MAX_DOC = 20_000;

    private final long totalBefore = BlockPredicateCache.totalRamBytesUsed();
    private final List<BlockPredicateCache> caches = new ArrayList<>();

    private BlockPredicateCache newCache(int blockShift, int maxEntries, long maxBytes) {
        final BlockPredicateCache cache = new BlockPredicateCache(MAX_DOC, blockShift, maxEntries, maxBytes);
        caches.add(cache);
        return cache;
    }

    @After
    public void closeCachesAndRestoreCeiling() {
        caches.forEach(BlockPredicateCache::close);
        BlockPredicateCache.setMaxTotalBytes(BlockPredicateCache.DEFAULT_MAX_TOTAL_BYTES);
        assertEquals("everything charged to the node was given back", totalBefore, BlockPredicateCache.totalRamBytesUsed());
    }

    /** What one entry comes to, found by making one. */
    private static long entryBytes(int blockShift) {
        final BlockPredicateCache probe = new BlockPredicateCache(MAX_DOC, blockShift, 1, Long.MAX_VALUE);
        try {
            assertNotNull(probe.states("probe"));
            return probe.ramBytesUsed();
        } finally {
            probe.close();
        }
    }

    /** The bytes of a segment's cache bound it as the entry count does, and the least recently used entry is the one to go. */
    public void testSegmentByteLimitEvictsLeastRecentlyUsed() {
        final int shift = between(7, 10);
        final long entry = entryBytes(shift);
        final int fits = between(2, 5);
        final BlockPredicateCache cache = newCache(shift, 1000, entry * fits + entry / 2);
        // Kept from when they were made, since asking the cache for one counts as using it.
        final BlockStates[] made = new BlockStates[fits];
        for (int i = 0; i < fits; i++) {
            made[i] = cache.states("k" + i);
            assertNotNull(made[i]);
        }
        assertEquals(fits, cache.size());
        // Using the oldest makes it the newest, so the next one to go is k1.
        assertSame(made[0], cache.states("k0"));
        assertNotNull(cache.states("one more"));
        assertEquals("it did not grow past what fits", fits, cache.size());
        assertThat(cache.ramBytesUsed(), lessThanOrEqualTo(entry * fits + entry / 2));
        assertSame("k0 was used last, so it stayed", made[0], cache.states("k0"));
        assertNotSame("k1 was least recently used, so it went", made[1], cache.states("k1"));
    }

    /** An entry larger than a segment's cache may hold is never made, and a query runs as if there were no cache. */
    public void testAnEntryThatCannotFitIsRefused() throws IOException {
        final int shift = between(7, 10);
        final BlockPredicateCache cache = newCache(shift, 128, entryBytes(shift) - 1);
        assertNull(cache.states("k"));
        assertEquals(0, cache.size());
        assertEquals(0, cache.ramBytesUsed());

        final List<String> values = new ArrayList<>();
        for (int d = 0; d < MAX_DOC; d++) {
            values.add(d % 3 == 0 ? "hot" : "cold-" + d);
        }
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
                final DocIdSetIterator raw = column.matchTerm(new BytesRef("hot"));
                assertSame("not wrapped, since there is nowhere to record", raw, BlockCachingTwoPhase.wrap(cache, "k", raw));
            }
        }
    }

    /** The ceiling is shared: a cache at it makes room from its own entries first, and refuses only when it has none. */
    public void testNodeCeilingIsSharedAndGivenBack() {
        final int shift = between(7, 10);
        final long entry = entryBytes(shift);
        BlockPredicateCache.setMaxTotalBytes(totalBefore + entry * 3);
        final BlockPredicateCache first = newCache(shift, 128, Long.MAX_VALUE);
        final BlockPredicateCache second = newCache(shift, 128, Long.MAX_VALUE);
        for (int i = 0; i < 3; i++) {
            assertNotNull(first.states("a" + i));
        }
        assertEquals(entry * 3, BlockPredicateCache.totalRamBytesUsed() - totalBefore);
        // The ceiling is reached, so another entry of the first replaces its own oldest, and the total does not move.
        assertNotNull(first.states("a3"));
        assertEquals(3, first.size());
        assertEquals(entry * 3, BlockPredicateCache.totalRamBytesUsed() - totalBefore);
        // A cache with nothing of its own to give up is refused, and its query runs without the cache.
        assertNull(second.states("b0"));
        // Closing the first gives its share back, and the second can have entries again.
        first.close();
        assertEquals(totalBefore, BlockPredicateCache.totalRamBytesUsed());
        assertNotNull(second.states("b0"));
        assertNull("a closed cache takes no more", first.states("a0"));
    }

    /** Closing the segment gives back what its cache held, and its searches are answered all the same. */
    public void testClosingASegmentReleasesItsEntries() throws IOException {
        final List<String> values = new ArrayList<>();
        for (int d = 0; d < MAX_DOC; d++) {
            values.add(d % 5 == 0 ? "hot" : "cold-" + d);
        }
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            final long before = BlockPredicateCache.totalRamBytesUsed();
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                for (int i = 0; i < 10; i++) {
                    final String prefix = "cold-" + i;
                    final List<Integer> expected = new ArrayList<>();
                    for (int d = 0; d < MAX_DOC; d++) {
                        if (values.get(d).startsWith(prefix)) {
                            expected.add(d);
                        }
                    }
                    assertEquals(
                        prefix,
                        expected,
                        found(searcher, ColumnarStringTermQuery.prefix(FIELD, new BytesRef(prefix), false, ScanBudget.UNLIMITED))
                    );
                }
                assertTrue("the segment's cache holds entries", BlockPredicateCache.totalRamBytesUsed() > before);
            }
            assertEquals("closing the reader gave them back", before, BlockPredicateCache.totalRamBytesUsed());
        }
    }

    /**
     * A lookup that finds another holding the lock gets nothing and runs without the cache, rather than wait. The lock is held
     * by a real lookup, whose key takes its time computing its hash, as a key of many terms or a large automaton does.
     */
    public void testALookupDoesNotWaitForABusyLock() throws Exception {
        final BlockPredicateCache cache = newCache(between(7, 10), 128, Long.MAX_VALUE);
        final CountDownLatch inside = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Object slowKey = new Object() {
            @Override
            public int hashCode() {
                inside.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return 42;
            }
        };
        final AtomicReference<BlockStates> slow = new AtomicReference<>();
        final Thread holder = new Thread(() -> slow.set(cache.states(slowKey)));
        holder.start();
        try {
            assertTrue(inside.await(10, TimeUnit.SECONDS));
            assertNull("the lock is busy, so the lookup gets nothing", cache.states("other"));
        } finally {
            release.countDown();
            holder.join(10_000);
        }
        assertNotNull("the lookup that held the lock got its entry", slow.get());
        assertNotNull("once the lock is free a lookup takes it", cache.states("other"));
        assertEquals(2, cache.size());
    }
}
