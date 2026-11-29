/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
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
        assertThat("the two arrays are charged", bf.breaker().getUsed() - before, equalTo(2L * Integer.BYTES * 4096));
        direct.add(5);
        direct.close();
        assertThat(bf.breaker().getUsed(), equalTo(before));

        SmallRangeIntHash migrated = new SmallRangeIntHash(bf, 4096);
        migrated.add(5);
        migrated.add(-1);
        assertThat("the arrays are released once migrated, the other table is charged", bf.breaker().getUsed(), greaterThan(before));
        migrated.close();
        assertThat(bf.breaker().getUsed(), equalTo(before));
    }

    public void testRangeMustBeAPowerOfTwo() {
        expectThrows(IllegalArgumentException.class, () -> new SmallRangeIntHash(blockFactory(), 100));
        expectThrows(IllegalArgumentException.class, () -> new SmallRangeIntHash(blockFactory(), 0));
    }
}
