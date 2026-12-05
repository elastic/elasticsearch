/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.common.util.LongHashTable;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * The speculative table must behave exactly like a real hash: ids are dense and in order of first insertion, and a key
 * keeps its id when the table migrates away from the arrays on the first key out of range.
 */
public class SmallRangeIntHashTests extends ComputeTestCase {

    public void testIdsAreDenseAndInInsertionOrder() {
        BlockFactory bf = blockFactory();
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            assertThat(hash.add(7), equalTo(0L));
            assertThat(hash.add(3), equalTo(1L));
            assertThat(hash.add(7), equalTo(-1L));
            assertThat(hash.add(0), equalTo(2L));
            assertThat(hash.add(3), equalTo(-2L));
            assertThat(hash.size(), equalTo(3L));
            assertThat(hash.get(0), equalTo(7L));
            assertThat(hash.get(1), equalTo(3L));
            assertThat(hash.get(2), equalTo(0L));
            assertThat(hash.find(3), equalTo(1L));
            assertThat(hash.find(4), equalTo(-1L));
            assertTrue(hash.isDirect());
        }
    }

    public void testBoundaries() {
        for (long outOfRange : new long[] { 64, 65, 4096, 1L << 31, Long.MAX_VALUE, -1, -64, Integer.MIN_VALUE, Long.MIN_VALUE }) {
            try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), 64)) {
                assertThat(hash.add(0), equalTo(0L));
                assertThat(hash.add(63), equalTo(1L));
                assertTrue("0 and 63 are in range", hash.isDirect());
                assertThat("find never migrates", hash.find(outOfRange), equalTo(-1L));
                assertTrue(hash.isDirect());
                assertThat(hash.add(outOfRange), equalTo(2L));
                assertFalse("[" + outOfRange + "] migrates", hash.isDirect());
                assertThat(hash.add(outOfRange), equalTo(-3L));
                assertThat(hash.find(outOfRange), equalTo(2L));
                assertThat(hash.get(2), equalTo(outOfRange));
                assertThat(hash.get(0), equalTo(0L));
                assertThat(hash.get(1), equalTo(63L));
            }
        }
    }

    public void testMigrationKeepsIds() {
        int range = 1 << between(4, 12);
        // more than the 1228 entries of the Swiss hash's small core when the range allows it, to also cross its own transition
        int distinct = Math.min(range, between(1, 4096));
        List<Integer> keys = new ArrayList<>();
        for (int i = 0; i < range; i++) {
            keys.add(i);
        }
        Collections.shuffle(keys, random());
        keys = keys.subList(0, distinct);

        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), range)) {
            for (int i = 0; i < keys.size(); i++) {
                assertThat(hash.add(keys.get(i)), equalTo((long) i));
            }
            assertTrue(hash.isDirect());
            long outlier = randomFrom(-1L, (long) range, (long) range + between(0, 1000), Long.MAX_VALUE, Long.MIN_VALUE);
            assertThat(hash.add(outlier), equalTo((long) distinct));
            assertFalse(hash.isDirect());
            for (int i = 0; i < keys.size(); i++) {
                assertThat(hash.get(i), equalTo((long) keys.get(i)));
                assertThat(hash.find(keys.get(i)), equalTo((long) i));
                assertThat(hash.add(keys.get(i)), equalTo(-1L - i));
            }
            assertThat(hash.get(distinct), equalTo(outlier));
            assertThat(hash.size(), equalTo(distinct + 1L));
        }
    }

    public void testMigrationOfAnEmptyTable() {
        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), 16)) {
            assertThat(hash.add(100), equalTo(0L));
            assertFalse(hash.isDirect());
            assertThat(hash.add(5), equalTo(1L));
            assertThat(hash.size(), equalTo(2L));
        }
    }

    public void testRandomAgainstAMap() {
        int range = 1 << between(3, 10);
        // sometimes never leave the range, sometimes leave it at a random point
        int outlierAt = randomBoolean() ? Integer.MAX_VALUE : between(0, 2000);
        Map<Long, Long> expected = new HashMap<>();
        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), range)) {
            for (int i = 0; i < 2000; i++) {
                long key = i == outlierAt ? randomFrom(-5L, (long) range, range * 7L) : (long) between(0, range - 1);
                long id = hash.add(key);
                Long seen = expected.get(key);
                if (seen == null) {
                    assertThat(id, equalTo((long) expected.size()));
                    expected.put(key, id);
                } else {
                    assertThat(id, equalTo(-1L - seen));
                }
            }
            assertThat(hash.size(), equalTo((long) expected.size()));
            for (Map.Entry<Long, Long> e : expected.entrySet()) {
                assertThat(hash.find(e.getKey()), equalTo(e.getValue()));
                assertThat(hash.get(e.getValue()), equalTo(e.getKey()));
            }
            assertThat(hash.find(range + 1234), equalTo(-1L));
        }
    }

    public void testClearInBothModes() {
        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), 32)) {
            hash.add(1);
            hash.add(2);
            hash.clear();
            assertThat(hash.size(), equalTo(0L));
            assertThat(hash.find(1), equalTo(-1L));
            assertThat(hash.add(2), equalTo(0L));
            assertThat(hash.add(1), equalTo(1L));
            assertTrue(hash.isDirect());

            hash.add(1000);
            assertFalse(hash.isDirect());
            hash.clear();
            assertThat(hash.size(), equalTo(0L));
            assertThat(hash.find(1), equalTo(-1L));
            assertThat(hash.add(1), equalTo(0L));
            assertFalse("migration is one way", hash.isDirect());
        }
    }

    public void testForceSwissMigratesOnlyWhenAsked() {
        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), 32)) {
            hash.add(4);
            hash.add(9);
            assertThat(hash.swissOrNull(), nullValue());
            assertTrue("looking for the Swiss hash does not migrate", hash.isDirect());
            var swiss = hash.forceSwiss();
            assertFalse(hash.isDirect());
            if (HashImplFactory.SWISS_HASH_AVAILABLE) {
                assertThat(swiss.size(), equalTo(2L));
                assertThat(hash.swissOrNull(), equalTo(swiss));
            } else {
                assertThat(swiss, nullValue());
            }
            assertThat(hash.find(9), equalTo(1L));
            assertThat(hash.get(0), equalTo(4L));
        }
    }

    public void testBreakerAccounting() {
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();
        SmallRangeIntHash direct = new SmallRangeIntHash(bf, 4096);
        assertThat("nothing is charged before the first key", bf.breaker().getUsed(), equalTo(before));
        direct.add(5);
        assertThat("the two arrays are charged for the first key", bf.breaker().getUsed() - before, equalTo(2L * Integer.BYTES * 4096));
        direct.add(6);
        assertThat("and only once", bf.breaker().getUsed() - before, equalTo(2L * Integer.BYTES * 4096));
        direct.close();
        assertThat(bf.breaker().getUsed(), equalTo(before));

        SmallRangeIntHash migrated = new SmallRangeIntHash(bf, 4096);
        migrated.add(5);
        migrated.add(-1);
        assertThat("the arrays are released once migrated, the other table is charged", bf.breaker().getUsed(), greaterThan(before));
        migrated.close();
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    /**
     * A table that is migrated before it sees a key in range never allocates the arrays, which are the cost of a short-lived table.
     */
    public void testArraysAreNotAllocatedUntilAKeyInRangeArrives() {
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();
        long[] usedWhenMigrating = new long[1];
        Function<BlockFactory, LongHashTable> plain = factory -> {
            usedWhenMigrating[0] = factory.breaker().getUsed();
            return new LongHash(1, factory.bigArrays());
        };
        long arrayBytes = 2L * Integer.BYTES * 64;

        try (SmallRangeIntHash outOfRangeFirst = new SmallRangeIntHash(bf, 64, plain)) {
            assertThat(outOfRangeFirst.find(3), equalTo(-1L));
            assertThat("an empty table finds nothing", outOfRangeFirst.size(), equalTo(0L));
            assertThat(outOfRangeFirst.add(1000), equalTo(0L));
            assertThat("no arrays were charged before the migration", usedWhenMigrating[0], equalTo(before));
            assertThat(outOfRangeFirst.add(3), equalTo(1L));
            assertThat(outOfRangeFirst.get(0), equalTo(1000L));
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));

        try (SmallRangeIntHash inRangeFirst = new SmallRangeIntHash(bf, 64, plain)) {
            inRangeFirst.add(3);
            inRangeFirst.add(1000);
            assertThat("the arrays were charged when the table migrated", usedWhenMigrating[0], equalTo(before + arrayBytes));
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));

        try (SmallRangeIntHash empty = new SmallRangeIntHash(bf, 64, plain)) {
            empty.clear();
            assertThat(empty.size(), equalTo(0L));
            expectThrows(IndexOutOfBoundsException.class, () -> empty.get(0));
            empty.forceSwiss();
            assertFalse(empty.isDirect());
            assertThat("migrating an empty table charges no arrays", usedWhenMigrating[0], equalTo(before));
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    /**
     * A migration that is forced to split the keys only reads what the table holds, and the table may be closed right after, so it
     * must not allocate the size that was asked for. Clearing the table is the sign that it takes more input, and applies the size.
     */
    public void testForcedMigrationDefersThePreSizingUntilTheTableIsCleared() {
        assumeTrue("pre-sizing is only defined on the Swiss hash", HashImplFactory.SWISS_HASH_AVAILABLE);
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();

        long forced;
        long cleared;
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            hash.ensureCapacity(200_000);
            hash.add(3);
            hash.add(9);
            assertThat(hash.forceSwiss(), notNullValue());
            forced = bf.breaker().getUsed() - before;
            assertThat(hash.size(), equalTo(2L));

            hash.clear();
            cleared = bf.breaker().getUsed() - before;
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));

        long withoutHint;
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            hash.add(3);
            hash.add(9);
            hash.forceSwiss();
            withoutHint = bf.breaker().getUsed() - before;
        }
        assertThat("the forced migration did not apply the hint", forced, equalTo(withoutHint));
        assertThat("clearing applied it", cleared, greaterThan(forced + 500_000L));
    }

    public void testGetRejectsIdsThatWereNotHandedOut() {
        try (SmallRangeIntHash hash = new SmallRangeIntHash(blockFactory(), 32)) {
            hash.add(5);
            hash.add(9);
            assertThat(hash.get(1), equalTo(9L));
            expectThrows(IndexOutOfBoundsException.class, () -> hash.get(2));
            expectThrows(IndexOutOfBoundsException.class, () -> hash.get(-1));
            hash.clear();
            expectThrows(IndexOutOfBoundsException.class, () -> hash.get(0));
        }
    }

    public void testCloseIsIdempotentAndKeepsTheMode() {
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();

        SmallRangeIntHash direct = new SmallRangeIntHash(bf, 32);
        direct.add(5);
        direct.close();
        direct.close();
        assertThat("closing twice releases the arrays once", bf.breaker().getUsed(), equalTo(before));
        assertThat("a closed table holds nothing", direct.size(), equalTo(0L));

        SmallRangeIntHash migrated = new SmallRangeIntHash(bf, 32);
        migrated.add(5);
        migrated.add(1000);
        migrated.close();
        migrated.close();
        assertFalse("a closed table that migrated does not look like one with arrays", migrated.isDirect());
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    /**
     * Assertions are off in production, so a closed table must refuse to allocate again by itself: the arrays or the delegate that
     * it would build could never be released.
     */
    public void testClosedTableDoesNotAllocateAgain() {
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();

        SmallRangeIntHash neverAllocated = new SmallRangeIntHash(bf, 32);
        neverAllocated.close();
        expectThrows(IllegalStateException.class, () -> neverAllocated.add(5));
        expectThrows(IllegalStateException.class, () -> neverAllocated.add(1000));
        expectThrows(IllegalStateException.class, neverAllocated::forceSwiss);
        assertThat(neverAllocated.find(5), equalTo(-1L));
        assertThat(bf.breaker().getUsed(), equalTo(before));

        SmallRangeIntHash allocated = new SmallRangeIntHash(bf, 32);
        allocated.add(5);
        allocated.close();
        expectThrows(IllegalStateException.class, () -> allocated.add(6));
        expectThrows(IllegalStateException.class, allocated::forceSwiss);
        assertThat("the arrays were released once and not charged again", bf.breaker().getUsed(), equalTo(before));

        // A table that migrated must refuse too, not write through to the delegate that close() already released
        SmallRangeIntHash migrated = new SmallRangeIntHash(bf, 32);
        migrated.add(5);
        migrated.add(1000);
        migrated.close();
        assertThat("a closed table answers like an empty one", migrated.size(), equalTo(0L));
        assertThat(migrated.find(5), equalTo(-1L));
        assertThat(migrated.find(1000), equalTo(-1L));
        assertThat(migrated.swissOrNull(), nullValue());
        expectThrows(IllegalStateException.class, () -> migrated.add(5));
        expectThrows(IllegalStateException.class, () -> migrated.add(7));
        expectThrows(IllegalStateException.class, () -> migrated.add(2000));
        expectThrows(IllegalStateException.class, migrated::forceSwiss);
        assertThat("nothing was charged after the close", bf.breaker().getUsed(), equalTo(before));
    }

    /**
     * The callers that pre-size ask once, up front, while the table is still arrays. The hint must not be lost: the table that takes
     * over has to be as big as if it had been asked directly.
     */
    public void testPreSizingWhileDirectIsAppliedWhenMigrating() {
        assumeTrue("pre-sizing is only defined on the Swiss hash", HashImplFactory.SWISS_HASH_AVAILABLE);
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();

        long withHint;
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            // The parallel aggregation asks before the first page, when neither array exists yet
            hash.ensureCapacity(200_000);
            assertTrue("pre-sizing does not migrate", hash.isDirect());
            assertThat("and does not allocate anything", bf.breaker().getUsed(), equalTo(before));
            hash.add(3);
            hash.add(1000);
            assertThat(hash.swissOrNull(), notNullValue());
            withHint = bf.breaker().getUsed() - before;
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));

        long withoutHint;
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            hash.add(3);
            hash.add(1000);
            withoutHint = bf.breaker().getUsed() - before;
        }
        assertThat("the migrated table was pre-sized", withHint, greaterThan(withoutHint + 500_000L));

        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64)) {
            hash.add(3);
            hash.add(1000);
            long migratedAlready = bf.breaker().getUsed();
            hash.ensureCapacity(200_000);
            assertThat("asking after the migration pre-sizes too", bf.breaker().getUsed(), greaterThan(migratedAlready + 500_000L));
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    /**
     * Without the Swiss hash, which the JVM decides once, the table migrates to the plain {@link LongHash}. The tests above only see
     * that fallback on a JVM that lacks the vector module, so build it explicitly here.
     */
    public void testMigratesToThePlainHashWhenThereIsNoSwissHash() {
        BlockFactory bf = blockFactory();
        long before = bf.breaker().getUsed();
        try (SmallRangeIntHash hash = new SmallRangeIntHash(bf, 64, factory -> new LongHash(1, factory.bigArrays()))) {
            assertThat(hash.add(40), equalTo(0L));
            assertThat(hash.add(7), equalTo(1L));
            assertThat(hash.swissOrNull(), nullValue());
            assertTrue("looking for the Swiss hash does not migrate", hash.isDirect());

            assertThat("no Swiss hash to partition", hash.forceSwiss(), nullValue());
            assertFalse("but the table did migrate", hash.isDirect());
            assertThat(hash.swissOrNull(), nullValue());

            assertThat(hash.size(), equalTo(2L));
            assertThat(hash.get(0), equalTo(40L));
            assertThat(hash.get(1), equalTo(7L));
            assertThat(hash.find(7), equalTo(1L));
            assertThat(hash.add(40), equalTo(-1L));
            assertThat(hash.add(1_000_000), equalTo(2L));
            assertThat(hash.add(-5), equalTo(3L));
            assertThat(hash.get(3), equalTo(-5L));
        }
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    public void testRangeMustBeAPowerOfTwo() {
        expectThrows(IllegalArgumentException.class, () -> new SmallRangeIntHash(blockFactory(), 100));
        expectThrows(IllegalArgumentException.class, () -> new SmallRangeIntHash(blockFactory(), 0));
    }
}
