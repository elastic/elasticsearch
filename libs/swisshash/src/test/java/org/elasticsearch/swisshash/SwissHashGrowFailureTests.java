/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.swisshash;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * A grow that fails, because the breaker trips while the bigger core is built, leaves the table as it was: the same
 * capacity and grow threshold, every key found under its id, the breaker and the recycler holding what they held before.
 * Once memory is available again the table grows and takes more keys.
 */
public class SwissHashGrowFailureTests extends ESTestCase {

    public void testLongHash() {
        assertGrowFailureKeepsTable((recycler, breaker) -> new Table() {
            final LongSwissHash hash = new LongSwissHash(recycler, breaker);

            @Override
            public long add(int key) {
                return hash.add(value(key));
            }

            @Override
            public long find(int key) {
                return hash.find(value(key));
            }

            @Override
            public void ensureCapacity(int minSize) {
                hash.ensureCapacity(minSize);
            }

            @Override
            public SwissHash hash() {
                return hash;
            }

            @Override
            public void close() {
                hash.close();
            }
        });
    }

    public void testLongLongHash() {
        assertGrowFailureKeepsTable((recycler, breaker) -> new Table() {
            final LongLongSwissHash hash = new LongLongSwissHash(recycler, breaker);

            @Override
            public long add(int key) {
                return hash.add(value(key), key);
            }

            @Override
            public long find(int key) {
                return hash.find(value(key), key);
            }

            @Override
            public void ensureCapacity(int minSize) {
                hash.ensureCapacity(minSize);
            }

            @Override
            public SwissHash hash() {
                return hash;
            }

            @Override
            public void close() {
                hash.close();
            }
        });
    }

    public void testBytesRefHash() {
        // the key bytes live in a BytesRefArray with a breaker of its own, so only the cores are on the limited one
        BigArrays bigArrays = new MockBigArrays(new TestRecycler(), ByteSizeValue.ofBytes(Long.MAX_VALUE));
        assertGrowFailureKeepsTable((recycler, breaker) -> new Table() {
            final BytesRefSwissHash hash = new BytesRefSwissHash(recycler, breaker, bigArrays);

            @Override
            public long add(int key) {
                return hash.add(bytes(key));
            }

            @Override
            public long find(int key) {
                return hash.find(bytes(key));
            }

            @Override
            public void ensureCapacity(int minSize) {
                hash.ensureCapacity(minSize);
            }

            @Override
            public SwissHash hash() {
                return hash;
            }

            @Override
            public void close() {
                hash.close();
            }
        });
    }

    /**
     * Fills a table to a few keys short of a grow boundary, from the small core's to the fourth big core's, then lets
     * the breaker trip somewhere in the grow, on an add or on {@code ensureCapacity}.
     */
    private void assertGrowFailureKeepsTable(BiFunction<TestRecycler, SettableBreaker, Table> build) {
        int grows = between(0, 4);
        int shortOfBoundary = between(0, 3);
        boolean ensureCapacity = randomBoolean();
        int ensureFactor = between(2, 4);

        // the same keys into a twin with no limit, to measure the most the grow takes at once
        long growPeak;
        SettableBreaker twinBreaker = new SettableBreaker();
        try (Table twin = build.apply(new TestRecycler(), twinBreaker)) {
            int added = fillTo(twin, grows, shortOfBoundary);
            long before = twinBreaker.getUsed();
            twinBreaker.resetPeak();
            grow(twin, added, ensureCapacity, ensureFactor);
            growPeak = twinBreaker.peak() - before;
        }
        assertThat(growPeak, greaterThan(0L));

        TestRecycler recycler = new TestRecycler();
        SettableBreaker breaker = new SettableBreaker();
        try (Table table = build.apply(recycler, breaker)) {
            int added = fillTo(table, grows, shortOfBoundary);
            SwissHash.Status before = table.hash().status();
            long usedBefore = breaker.getUsed();
            int openBefore = recycler.open.size();

            breaker.limit = usedBefore + randomLongBetween(0, growPeak - 1);
            expectThrows(CircuitBreakingException.class, () -> grow(table, added, ensureCapacity, ensureFactor));

            SwissHash.Status after = table.hash().status();
            assertThat(after.getWriteableName(), equalTo(before.getWriteableName()));
            assertThat(after.capacity(), equalTo(before.capacity()));
            assertThat(after.nextGrowSize(), equalTo(before.nextGrowSize()));
            assertThat(after.growCount(), equalTo(before.growCount()));
            int size = (int) table.hash().size();
            assertThat("the adds short of the boundary went in", size, equalTo(before.size() + (ensureCapacity ? 0 : shortOfBoundary)));
            assertThat("the breaker holds what it held", breaker.getUsed(), equalTo(usedBefore));
            assertThat("the recycler holds what it held", recycler.open, hasSize(openBefore));
            for (int key = 0; key < size; key++) {
                assertThat(table.find(key), equalTo((long) key));
            }
            assertThat("the key whose add failed is not in the table", table.find(size), equalTo(-1L));

            // memory is back: the table grows and takes more keys
            breaker.limit = Long.MAX_VALUE;
            int more = Math.max(size, 16) * between(1, 3);
            for (int key = size; key < size + more; key++) {
                assertThat(table.add(key), equalTo((long) key));
            }
            for (int key = 0; key < size + more; key++) {
                assertThat(table.find(key), equalTo((long) key));
                assertThat(table.add(key), equalTo(-1L - key));
            }
            assertThat(table.hash().status().growCount(), greaterThan(before.growCount()));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(recycler.open, hasSize(0));
    }

    /**
     * Adds keys until the table has grown {@code grows} times and is {@code shortOfBoundary} keys short of its next
     * grow; returns the number of keys.
     */
    private static int fillTo(Table table, int grows, int shortOfBoundary) {
        int added = 0;
        while (true) {
            int boundary = table.hash().status().nextGrowSize();
            boolean last = table.hash().status().growCount() >= grows;
            int stop = last ? boundary - shortOfBoundary : boundary;
            while (table.hash().size() < stop) {
                assertThat(table.add(added), equalTo((long) added));
                added++;
            }
            if (last) {
                return added;
            }
            assertThat(table.add(added), equalTo((long) added));
            added++;
        }
    }

    /**
     * Makes the table grow: the adds up to its boundary, then one more, or one {@code ensureCapacity} past it.
     */
    private static void grow(Table table, int added, boolean ensureCapacity, int ensureFactor) {
        if (ensureCapacity) {
            table.ensureCapacity(table.hash().status().nextGrowSize() * ensureFactor);
            return;
        }
        int boundary = table.hash().status().nextGrowSize();
        int key = added;
        while (table.hash().size() < boundary) {
            assertThat(table.add(key), equalTo((long) key));
            key++;
        }
        table.add(key);
    }

    private static long value(int key) {
        // an odd multiplier is a bijection, so distinct keys get distinct values
        return key * 0x9E3779B97F4A7C15L + 17;
    }

    private static BytesRef bytes(int key) {
        return new BytesRef(Long.toString(value(key)));
    }

    private interface Table extends Releasable {
        long add(int key);

        long find(int key);

        void ensureCapacity(int minSize);

        SwissHash hash();
    }

    /**
     * A recycler that tracks the pages it handed out and has not had back.
     */
    private static final class TestRecycler extends PageCacheRecycler {
        private final List<Recycler.V<byte[]>> open = new ArrayList<>();

        TestRecycler() {
            super(Settings.EMPTY);
        }

        @Override
        public Recycler.V<byte[]> bytePage(boolean clear) {
            Recycler.V<byte[]> delegate = super.bytePage(clear);
            Recycler.V<byte[]> page = new Recycler.V<>() {
                @Override
                public byte[] v() {
                    return delegate.v();
                }

                @Override
                public boolean isRecycled() {
                    return delegate.isRecycled();
                }

                @Override
                public void close() {
                    open.remove(this);
                    delegate.close();
                }
            };
            open.add(page);
            return page;
        }
    }

    /**
     * A breaker whose limit the test moves, and that records the most it held.
     */
    private static final class SettableBreaker extends NoopCircuitBreaker {
        private long limit = Long.MAX_VALUE;
        private long used;
        private long peak;

        SettableBreaker() {
            super("test");
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (used + bytes > limit) {
                throw new CircuitBreakingException("over test limit", bytes, limit, Durability.TRANSIENT);
            }
            addWithoutBreaking(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
            assertThat("the breaker never goes below zero", used >= 0, equalTo(true));
            peak = Math.max(peak, used);
        }

        @Override
        public long getUsed() {
            return used;
        }

        void resetPeak() {
            peak = used;
        }

        long peak() {
            return peak;
        }
    }
}
