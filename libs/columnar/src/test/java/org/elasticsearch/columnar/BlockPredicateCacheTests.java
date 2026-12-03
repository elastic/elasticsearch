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
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.predicatecache.BlockCachingTwoPhase;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.predicatecache.BlockStates;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.indexOneSegment;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.oneSlotEach;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;

/**
 * The block predicate cache over a real ColumNAR string column. The answer of a query must not depend on what
 * the cache holds, however the iterator is driven, so the same queries are run again and again against one
 * cache and every run is checked against a brute-force answer.
 */
public class BlockPredicateCacheTests extends ESTestCase {

    private static final String FIELD = "kw";

    /** Caches a test made, closed after it, since what one holds is charged to the node until it is. */
    private final List<BlockPredicateCache> caches = new ArrayList<>();

    private BlockPredicateCache newCache(int maxDoc, int blockShift, int maxEntries) {
        final BlockPredicateCache cache = new BlockPredicateCache(maxDoc, blockShift, maxEntries);
        caches.add(cache);
        return cache;
    }

    @After
    public void closeCaches() {
        caches.forEach(BlockPredicateCache::close);
        caches.clear();
    }

    private static final String HOT = "hot";
    private static final String WARM = "warm";

    /**
     * Values in runs, so that at any block size some blocks hold only matches, some none, and some both, and
     * a run of absent values makes the column sparse.
     */
    private static List<String> runs(int maxDoc) {
        final List<String> values = new ArrayList<>();
        while (values.size() < maxDoc) {
            final int length = between(30, 1500);
            final int kind = between(0, 4);
            for (int i = 0; i < length && values.size() < maxDoc; i++) {
                final int d = values.size();
                values.add(switch (kind) {
                    case 0 -> HOT;
                    case 1 -> "cold-" + d;
                    case 2 -> randomBoolean() ? HOT : WARM;
                    case 3 -> null;
                    case 4 -> d % 97 == 0 ? HOT : "cold-" + d;
                    default -> throw new AssertionError();
                });
            }
        }
        // A segment in which no document has the field has no column to read, and nothing here to test.
        if (values.stream().allMatch(v -> v == null)) {
            values.set(between(0, maxDoc - 1), HOT);
        }
        return values;
    }

    private static boolean[] expected(List<String> values, String term) {
        final boolean[] matches = new boolean[values.size()];
        for (int d = 0; d < matches.length; d++) {
            matches[d] = term.equals(values.get(d));
        }
        return matches;
    }

    /** A repeated query returns what the first run did, and the first run fills the whole entry. */
    public void testRepeatedQueryThroughSearcher() throws IOException {
        // Hot over [5000, 14000), so there are none blocks before and after it, all blocks inside, and mixed at both edges.
        final int maxDoc = 20000;
        final List<String> values = new ArrayList<>();
        for (int d = 0; d < maxDoc; d++) {
            values.add(d >= 5000 && d < 14000 ? HOT : "cold-" + d);
        }
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                final Query query = ColumnarStringTermQuery.term(FIELD, new BytesRef(HOT), false, ScanBudget.UNLIMITED);
                final List<Integer> expected = new ArrayList<>();
                for (int d = 5000; d < 14000; d++) {
                    expected.add(d);
                }
                assertEquals("first run", expected, found(searcher, query));

                final BlockStates states = states(reader, query);
                final int[] histogram = states.histogram();
                assertEquals("a full scan decides every block: " + java.util.Arrays.toString(histogram), 0, histogram[BlockStates.UNKNOWN]);
                assertTrue("blocks before and after the run match nothing", histogram[BlockStates.NONE] >= 2);
                assertTrue("blocks inside the run match everything", histogram[BlockStates.ALL] >= 1);
                assertTrue("the edges of the run are mixed", histogram[BlockStates.MIXED] >= 1);

                for (int run = 0; run < 3; run++) {
                    assertEquals("run " + run, expected, found(searcher, query));
                }
            }
        }
    }

    /**
     * A query that stops early decides only the blocks it reached, and a later one fills in the rest. The wrapper is driven
     * directly, since a searcher may collect a cheap two-phase iterator into a bit set whole, and then nothing stops early.
     */
    public void testPartialScanLeavesTheRestUnknown() throws IOException {
        final int maxDoc = 20000;
        // Every document is the target, so every document is a candidate and a match whatever the layout of the column or
        // what its dictionary or skip index could rule out, and a scan that stops has decided exactly what it read.
        final List<String> values = new ArrayList<>();
        for (int d = 0; d < maxDoc; d++) {
            values.add(HOT);
        }
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
                final BlockPredicateCache cache = newCache(leaf.maxDoc(), between(7, 10), 8);
                final TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(
                    BlockCachingTwoPhase.wrap(cache, HOT, column.matchTerm(new BytesRef(HOT)))
                );
                assertNotNull(twoPhase);
                // A leader that stops at 9000 is modelled by stopping there.
                final DocIdSetIterator approximation = twoPhase.approximation();
                for (int doc = approximation.nextDoc(); doc < 9000; doc = approximation.nextDoc()) {
                    assertTrue(twoPhase.matches());
                }
                final BlockStates states = cache.states(HOT);
                final int[] histogram = states.histogram();
                // Every document before 9000 was read, so the blocks that end by then are decided, and no other is.
                final int decidedBlocks = 9000 >> states.shift();
                assertTrue("some blocks are decided", decidedBlocks >= 1);
                assertEquals("blocks it read match everything", decidedBlocks, histogram[BlockStates.ALL]);
                assertEquals(
                    "blocks past where the scan stopped are not decided",
                    states.blockCount() - decidedBlocks,
                    histogram[BlockStates.UNKNOWN]
                );
                // A later query is answered in full, and decides the rest.
                driveNextDoc(BlockCachingTwoPhase.wrap(cache, HOT, column.matchTerm(new BytesRef(HOT))), expected(values, HOT));
                assertEquals(0, cache.states(HOT).histogram()[BlockStates.UNKNOWN]);
            }
        }
    }

    /** Two cached queries led by one another: leapfrogging advances every iterator over blocks the others skip. */
    public void testConjunctionOfCachedQueries() throws IOException {
        final int maxDoc = between(5000, 30000);
        final List<String> values = runs(maxDoc);
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                final Query hot = ColumnarStringTermQuery.term(FIELD, new BytesRef(HOT), false, ScanBudget.UNLIMITED);
                final Query notWarm = ColumnarStringTermQuery.prefix(FIELD, new BytesRef("co"), false, ScanBudget.UNLIMITED);
                final Query warm = ColumnarStringTermQuery.term(FIELD, new BytesRef(WARM), false, ScanBudget.UNLIMITED);
                final List<Integer> hotDocs = docs(values, HOT);
                final List<Integer> warmDocs = docs(values, WARM);
                for (int run = 0; run < 4; run++) {
                    assertEquals(hotDocs, found(searcher, hot));
                    assertEquals(warmDocs, found(searcher, warm));
                    final BooleanQuery both = new BooleanQuery.Builder().add(hot, BooleanClause.Occur.MUST)
                        .add(notWarm, BooleanClause.Occur.MUST_NOT)
                        .build();
                    assertEquals(hotDocs, found(searcher, both));
                    final BooleanQuery either = new BooleanQuery.Builder().add(hot, BooleanClause.Occur.SHOULD)
                        .add(warm, BooleanClause.Occur.SHOULD)
                        .setMinimumNumberShouldMatch(1)
                        .build();
                    final List<Integer> union = new ArrayList<>(hotDocs);
                    union.addAll(warmDocs);
                    union.sort(Integer::compareTo);
                    assertEquals(union, found(searcher, either));
                }
            }
        }
    }

    /**
     * Small blocks, one cache, and every way of driving the iterator: the answer is the same every time and
     * whatever the cache has learned from the runs before.
     */
    public void testEveryAccessPatternAgainstBruteForce() throws IOException {
        final int maxDoc = between(2000, 9000);
        final List<String> values = runs(maxDoc);
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
                final BlockPredicateCache cache = newCache(leaf.maxDoc(), between(7, 10), 8);
                final String[] terms = { HOT, WARM, "absent" };
                final boolean[][] expected = new boolean[terms.length][];
                for (int t = 0; t < terms.length; t++) {
                    expected[t] = expected(values, terms[t]);
                }
                for (int round = 0; round < 60; round++) {
                    final int t = between(0, terms.length - 1);
                    final DocIdSetIterator it = BlockCachingTwoPhase.wrap(cache, terms[t], column.matchTerm(new BytesRef(terms[t])));
                    switch (between(0, 3)) {
                        case 0 -> driveNextDoc(it, expected[t]);
                        case 1 -> driveAdvance(it, expected[t]);
                        case 2 -> driveTwoPhase(it, expected[t]);
                        case 3 -> driveIntoBitSet(it, expected[t]);
                        default -> throw new AssertionError();
                    }
                    assertStatesAreTrue(cache.states(terms[t]), expected[t]);
                }
            }
        }
    }

    /** Whatever a run has recorded must be a fact about the segment: no match in a none block, only matches in an all block. */
    private static void assertStatesAreTrue(BlockStates states, boolean[] expected) {
        for (int block = 0; block < states.blockCount(); block++) {
            final int from = block << states.shift();
            final int to = (int) Math.min((long) (block + 1) << states.shift(), expected.length);
            int matches = 0;
            for (int d = from; d < to; d++) {
                matches += expected[d] ? 1 : 0;
            }
            switch (states.get(block)) {
                case BlockStates.UNKNOWN -> {
                }
                case BlockStates.NONE -> assertEquals("block " + block + " [" + from + "," + to + ") is none", 0, matches);
                case BlockStates.ALL -> assertEquals("block " + block + " [" + from + "," + to + ") is all", to - from, matches);
                case BlockStates.MIXED -> assertTrue(
                    "block " + block + " [" + from + "," + to + ") is mixed",
                    matches > 0 && matches < to - from
                );
                default -> throw new AssertionError();
            }
        }
    }

    /**
     * A leader that steps over the column, intersected with the cached iterator as a conjunction does, with blocks of
     * every state. The two must agree on a document or the intersection never ends, so it is given a time to do so.
     */
    @com.carrotsearch.randomizedtesting.annotations.Timeout(millis = 60_000)
    public void testIntersectionWithSteppingLeader() throws IOException {
        final int maxDoc = between(20_000, 60_000);
        final List<String> values = runs(maxDoc);
        try (Directory dir = newDirectory()) {
            indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().get(0).reader();
                final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
                final BlockPredicateCache cache = newCache(leaf.maxDoc(), between(7, 12), 8);
                final boolean[] hot = expected(values, HOT);
                for (int round = 0; round < 6; round++) {
                    final int step = between(1, 200);
                    final int from = between(0, maxDoc / 2);
                    final DocIdSetIterator leader = new DocIdSetIterator() {
                        private int doc = -1;

                        @Override
                        public int docID() {
                            return doc;
                        }

                        @Override
                        public int nextDoc() {
                            return advance(doc + 1);
                        }

                        @Override
                        public int advance(int target) {
                            // In long, since asked to advance to NO_MORE_DOCS a step count times the step overflows an int.
                            final long at = Math.max(target, from);
                            final long next = from + ((at - from + step - 1) / step) * step;
                            return doc = next >= maxDoc ? NO_MORE_DOCS : (int) next;
                        }

                        @Override
                        public long cost() {
                            return maxDoc / step;
                        }
                    };
                    final DocIdSetIterator cached = BlockCachingTwoPhase.wrap(cache, HOT, column.matchTerm(new BytesRef(HOT)));
                    final DocIdSetIterator both = ConjunctionUtils.intersectIterators(List.of(leader, cached));
                    int found = 0;
                    for (int doc = both.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = both.nextDoc()) {
                        assertTrue("false match at " + doc, hot[doc]);
                        assertEquals("not on the leader's step", 0, (doc - from) % step);
                        found++;
                    }
                    int want = 0;
                    for (int d = from; d < maxDoc; d += step) {
                        want += hot[d] ? 1 : 0;
                    }
                    assertEquals("round " + round + " step " + step + " from " + from, want, found);
                    assertStatesAreTrue(cache.states(HOT), hot);
                }
            }
        }
    }

    /**
     * Where every block holds both a match and a miss the cache can skip nothing and emit nothing, so once enough has
     * been seen the wrapped iterator is returned as it is. Where blocks can be skipped it is wrapped as before.
     */
    public void testNothingToGainIsLeftUnwrapped() throws IOException {
        final int maxDoc = 20_000;
        final Random random = new Random(randomLong());
        final List<String> everywhere = new ArrayList<>();
        final List<String> clustered = new ArrayList<>();
        for (int d = 0; d < maxDoc; d++) {
            everywhere.add(random.nextBoolean() ? HOT : "cold-" + d);
            clustered.add(d / 2000 % 2 == 0 ? HOT : "cold-" + d);
        }
        for (boolean spread : new boolean[] { true, false }) {
            final List<String> values = spread ? everywhere : clustered;
            try (Directory dir = newDirectory()) {
                indexOneSegment(dir, columnarCodec(ColumnarFieldType.STRING), FIELD, oneSlotEach(values));
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    final LeafReader leaf = reader.leaves().get(0).reader();
                    final StringColumnReader column = ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).reader();
                    final BlockPredicateCache cache = newCache(leaf.maxDoc(), 7, 8);
                    final boolean[] expected = expected(values, HOT);
                    // The first scan sees the whole segment, so it decides every block.
                    driveNextDoc(BlockCachingTwoPhase.wrap(cache, HOT, column.matchTerm(new BytesRef(HOT))), expected);
                    assertEquals("every block is decided", 0, cache.states(HOT).histogram()[BlockStates.UNKNOWN]);
                    final DocIdSetIterator again = column.matchTerm(new BytesRef(HOT));
                    final DocIdSetIterator served = BlockCachingTwoPhase.wrap(cache, HOT, again);
                    if (spread) {
                        assertSame("nothing to skip or emit, so it is not wrapped", again, served);
                    } else {
                        assertNotSame("blocks to skip, so it is wrapped", again, served);
                    }
                    driveNextDoc(served, expected);
                }
            }
        }
    }

    private static void driveNextDoc(DocIdSetIterator it, boolean[] expected) throws IOException {
        int next = 0;
        for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
            next = nextMatch(expected, next);
            assertEquals("next match", next, doc);
            next++;
        }
        assertEquals("nothing left", expected.length, nextMatch(expected, next));
        assertExhausted(it);
    }

    /** An iterator that has run out stays out however it is asked again; a conjunction asks both ways. */
    private static void assertExhausted(DocIdSetIterator it) throws IOException {
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.docID());
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.nextDoc());
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.advance(DocIdSetIterator.NO_MORE_DOCS));
        assertEquals(DocIdSetIterator.NO_MORE_DOCS, it.nextDoc());
    }

    private void driveAdvance(DocIdSetIterator it, boolean[] expected) throws IOException {
        int doc = -1;
        while (true) {
            final int previous = doc;
            final int target = doc + 1 + (randomBoolean() ? 0 : between(0, 700));
            // Past the end is asked as the end, which is how a conjunction asks an iterator to give up.
            doc = it.advance(target >= expected.length ? DocIdSetIterator.NO_MORE_DOCS : target);
            final int want = nextMatch(expected, target);
            assertEquals(
                "first match at or after " + target + " (previous " + previous + ")",
                want == expected.length ? DocIdSetIterator.NO_MORE_DOCS : want,
                doc
            );
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                assertExhausted(it);
                return;
            }
        }
    }

    private void driveTwoPhase(DocIdSetIterator it, boolean[] expected) throws IOException {
        final TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(it);
        assertNotNull(twoPhase);
        final DocIdSetIterator approximation = twoPhase.approximation();
        int doc = -1;
        int target;
        while (true) {
            target = doc + 1 + (randomBoolean() ? 0 : between(0, 300));
            doc = approximation.advance(target);
            if (doc == DocIdSetIterator.NO_MORE_DOCS) {
                break;
            }
            // A match is never lost by a skip, whichever candidates the approximation hands out.
            for (int skipped = target; skipped < doc; skipped++) {
                assertFalse("skipped a match at " + skipped, expected[skipped]);
            }
            if (twoPhase.matches()) {
                assertTrue("false match at " + doc, expected[doc]);
            } else {
                assertFalse("missed match at " + doc, expected[doc]);
            }
        }
        assertExhausted(approximation);
        // It ran out, so no document from the last place it was asked for is a match.
        for (int skipped = target; skipped < expected.length; skipped++) {
            assertFalse("skipped a match at " + skipped, expected[skipped]);
        }
    }

    private void driveIntoBitSet(DocIdSetIterator it, boolean[] expected) throws IOException {
        final TwoPhaseIterator twoPhase = TwoPhaseIterator.unwrap(it);
        assertNotNull(twoPhase);
        final FixedBitSet bits = new FixedBitSet(expected.length + 1);
        final DocIdSetIterator approximation = twoPhase.approximation();
        int start = approximation.nextDoc();
        int from = Math.max(start, 0);
        int upTo = 0;
        while (approximation.docID() != DocIdSetIterator.NO_MORE_DOCS) {
            upTo = Math.min(expected.length, Math.max(approximation.docID(), upTo) + between(1, 900));
            twoPhase.intoBitSet(upTo, bits, 0);
            final int position = approximation.docID();
            assertTrue("left on a document at or after " + upTo, position >= upTo);
            if (upTo >= expected.length) {
                break;
            }
        }
        for (int d = 0; d < expected.length; d++) {
            if (d < from) {
                assertFalse("before the first candidate " + d, expected[d]);
            } else {
                assertEquals("doc " + d, expected[d], bits.get(d));
            }
        }
    }

    private static int nextMatch(boolean[] expected, int from) {
        int d = Math.min(from, expected.length);
        while (d < expected.length && expected[d] == false) {
            d++;
        }
        return d;
    }

    private static List<Integer> docs(List<String> values, String term) {
        final List<Integer> docs = new ArrayList<>();
        for (int d = 0; d < values.size(); d++) {
            if (term.equals(values.get(d))) {
                docs.add(d);
            }
        }
        return docs;
    }

    private static BlockStates states(DirectoryReader reader, Query query) throws IOException {
        final LeafReader leaf = reader.leaves().get(0).reader();
        final ColumnarStringBinaryDocValues values = (ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD);
        return values.predicateCache().states(query);
    }
}
