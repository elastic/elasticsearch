/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.PriorityQueue;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.compute.operator.topn.TopNQueue.INITIAL_CAPACITY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests for the memory {@link TopNQueue} reserves as it fills and for the order it returns rows in.
 * Each test tracks the queue's own bytes on {@link #queueBreaker} and the rows' bytes on
 * {@link #rowBreaker}, so the queue's reservation can be asserted exactly.
 */
public class TopNQueueTests extends ESTestCase {
    private final CircuitBreaker rowBreaker = newLimitedBreaker(ByteSizeValue.ofMb(256));
    private CircuitBreaker queueBreaker = newLimitedBreaker(ByteSizeValue.ofMb(256));

    private final List<Releasable> fillers = new ArrayList<>();

    @After
    public void assertNothingLeaked() {
        Releasables.close(fillers);
        assertThat(rowBreaker.getUsed(), equalTo(0L));
        assertThat(queueBreaker.getUsed(), equalTo(0L));
    }

    /**
     * A huge limit that fits under the breaker's limit reserves no more than the initial capacity
     * until rows arrive. With only 1mb free here, reserving all ten million slots (40mb) up front
     * would trip the breaker.
     */
    public void testHugeTopCountReservesInitialCapacityOnly() {
        queueBreaker = breakerWithRoom(queueBytes(10_000_000), ByteSizeValue.ofMb(1).getBytes());
        long filler = queueBreaker.getUsed();
        try (TopNQueue queue = TopNQueue.build(queueBreaker, 10_000_000)) {
            assertThat(queueBreaker.getUsed() - filler, equalTo(queueBytes(INITIAL_CAPACITY)));
            assertThat(queue.ramBytesUsed(), equalTo(queueBytes(INITIAL_CAPACITY)));
            queue.add(row(1));
            assertThat(queueBreaker.getUsed() - filler, equalTo(queueBytes(INITIAL_CAPACITY)));
        }
    }

    public void testTopCountUpToInitialCapacityNeverGrows() {
        int topCount = randomBoolean() ? INITIAL_CAPACITY : between(1, INITIAL_CAPACITY);
        try (TopNQueue queue = TopNQueue.build(queueBreaker, topCount)) {
            assertThat(queueBreaker.getUsed(), equalTo(queueBytes(topCount)));
            for (int i = 0; i < topCount; i++) {
                queue.add(row(randomLong()));
            }
            assertThat(queue.size(), equalTo(topCount));
            assertThat(queueBreaker.getUsed(), equalTo(queueBytes(topCount)));
        }
    }

    public void testGrowsUpToTopCount() {
        int topCount = between(INITIAL_CAPACITY + 1, 8 * INITIAL_CAPACITY);
        try (TopNQueue queue = TopNQueue.build(queueBreaker, topCount)) {
            long reserved = queueBreaker.getUsed();
            long rowBytes = 0;
            for (int i = 0; i < topCount; i++) {
                TopNRow row = row(randomLong());
                rowBytes += row.ramBytesUsed();
                queue.add(row);
                assertThat(queueBreaker.getUsed(), lessThanOrEqualTo(queueBytes(topCount)));
                boolean grew = queueBreaker.getUsed() != reserved;
                if (grew) {
                    assertThat("grows only when full", i % INITIAL_CAPACITY, equalTo(0));
                    assertThat(queueBreaker.getUsed(), greaterThan(reserved));
                    reserved = queueBreaker.getUsed();
                }
                // ramBytesUsed walks every row, so checking it after each add would make the test quadratic.
                if (grew || i % 1000 == 0) {
                    assertThat(queue.ramBytesUsed(), equalTo(queueBreaker.getUsed() + rowBytes));
                }
            }
            assertThat(queue.size(), equalTo(topCount));
            assertThat(queueBreaker.getUsed(), equalTo(queueBytes(topCount)));
            assertThat(queue.ramBytesUsed(), equalTo(queueBytes(topCount) + rowBytes));

            TopNRow extra = row(randomLong());
            try {
                expectThrows(IllegalStateException.class, () -> queue.add(extra));
            } finally {
                extra.close();
            }
            assertPopsInOrder(queue, topCount);
        }
    }

    /**
     * Runs the same adds and pops against Lucene's fixed-size {@link PriorityQueue}, which
     * {@link TopNQueue} used to extend. Returning the very same rows in the very same order keeps
     * the order of rows with equal sort keys as it was.
     */
    public void testReturnsRowsInTheOrderLuceneQueueDoes() {
        int topCount = between(1, 3 * INITIAL_CAPACITY);
        PriorityQueue<TopNRow> expected = new PriorityQueue<>(topCount) {
            @Override
            protected boolean lessThan(TopNRow lhs, TopNRow rhs) {
                return lhs.compareTo(rhs) < 0;
            }
        };
        List<TopNRow> rejected = new ArrayList<>();
        try (TopNQueue queue = TopNQueue.build(queueBreaker, topCount)) {
            int rows = between(topCount, 2 * topCount);
            // Few distinct keys, so most rows tie with others.
            int distinctKeys = between(1, 100);
            for (int i = 0; i < rows; i++) {
                TopNRow row = row(between(1, distinctKeys));
                TopNRow leftover = queue.addRow(row);
                assertThat(leftover, sameInstance(expected.insertWithOverflow(row)));
                if (leftover != null) {
                    rejected.add(leftover);
                }
                if (rarely()) {
                    TopNRow popped = queue.pop();
                    assertThat(popped, sameInstance(expected.pop()));
                    rejected.add(popped);
                }
                assertThat(queue.top(), sameInstance(expected.top()));
                assertThat(queue.size(), equalTo(expected.size()));
            }
            List<TopNRow> drained = new ArrayList<>();
            queue.popAllInto(drained);
            rejected.addAll(drained);
            for (TopNRow row : drained) {
                assertThat(row, sameInstance(expected.pop()));
            }
            assertThat(expected.size(), equalTo(0));
            assertThat(queue.pop(), nullValue());
        } finally {
            Releasables.close(rejected);
        }
    }

    /**
     * A breaker that trips while the queue grows leaves the queue as it was, and the row with the
     * caller.
     */
    public void testBreakerTripsWhileGrowing() {
        // Room for the first array, but not for the first and the doubled one together.
        queueBreaker = breakerWithRoom(queueBytes(10 * INITIAL_CAPACITY), queueBytes(2 * INITIAL_CAPACITY));
        long filler = queueBreaker.getUsed();
        try (TopNQueue queue = TopNQueue.build(queueBreaker, 10 * INITIAL_CAPACITY)) {
            for (int i = 0; i < INITIAL_CAPACITY; i++) {
                queue.add(row(randomLong()));
            }
            TopNRow extra = row(randomLong());
            try {
                expectThrows(CircuitBreakingException.class, () -> queue.add(extra));
            } finally {
                extra.close();
            }
            assertThat(queue.size(), equalTo(INITIAL_CAPACITY));
            assertThat(queueBreaker.getUsed() - filler, equalTo(queueBytes(INITIAL_CAPACITY)));
            assertPopsInOrder(queue, INITIAL_CAPACITY);
        }
    }

    public void testPopAllIntoQueue() {
        int rows = between(1, 3 * INITIAL_CAPACITY);
        int targetTopCount = between(1, 3 * INITIAL_CAPACITY);
        try (TopNQueue source = TopNQueue.build(queueBreaker, rows); TopNQueue target = TopNQueue.build(queueBreaker, targetTopCount)) {
            for (int i = 0; i < rows; i++) {
                source.add(row(randomLong()));
            }
            source.popAllInto(target);
            assertThat(source.size(), equalTo(0));
            assertThat(source.top(), nullValue());
            assertThat(target.size(), equalTo(Math.min(rows, targetTopCount)));
            assertPopsInOrder(target, target.size());
        }
    }

    /**
     * If the target can't grow part way through a drain, every row is still owned by exactly one
     * of the two queues, so closing both releases every row exactly once.
     */
    public void testPopAllIntoQueueThatFailsToGrow() {
        int rows = between(INITIAL_CAPACITY + 1, 3 * INITIAL_CAPACITY);
        CircuitBreaker targetBreaker = breakerWithRoom(queueBytes(10 * INITIAL_CAPACITY), queueBytes(2 * INITIAL_CAPACITY));
        try (
            TopNQueue source = TopNQueue.build(queueBreaker, rows);
            TopNQueue target = TopNQueue.build(targetBreaker, 10 * INITIAL_CAPACITY)
        ) {
            for (int i = 0; i < rows; i++) {
                source.add(row(randomLong()));
            }
            expectThrows(CircuitBreakingException.class, () -> source.popAllInto(target));
            assertThat(target.size(), equalTo(INITIAL_CAPACITY));
        }
    }

    public void testRejectsTopCountThatCouldNeverFit() {
        queueBreaker = breaker(ByteSizeValue.ofMb(1).getBytes());
        int topCount = randomBoolean() ? 10_000_000 : Integer.MAX_VALUE;
        expectThrows(CircuitBreakingException.class, () -> TopNQueue.build(queueBreaker, topCount));
        assertThat("counted in the breaker's stats", queueBreaker.getTrippedCount(), equalTo(1L));
        assertThat(queueBreaker.getUsed(), equalTo(0L));
    }

    public void testOverheadWeighsTheFullArray() {
        // Large enough that half the full array still holds the initial one.
        int topCount = between(4 * INITIAL_CAPACITY, 8 * INITIAL_CAPACITY);
        double overhead = randomFrom(0.5, 2.0);
        long weighted = (long) (queueBytes(topCount) * overhead);
        CircuitBreaker tooSmall = breaker(weighted - 1, overhead);
        expectThrows(CircuitBreakingException.class, () -> TopNQueue.build(tooSmall, topCount));
        queueBreaker = breaker(weighted, overhead);
        try (TopNQueue queue = TopNQueue.build(queueBreaker, topCount)) {
            assertThat(queue.size(), equalTo(0));
        }
    }

    public void testTopCountThatJustFits() {
        int topCount = between(INITIAL_CAPACITY + 1, 8 * INITIAL_CAPACITY);
        CircuitBreaker tooSmall = breaker(queueBytes(topCount) - 1);
        expectThrows(CircuitBreakingException.class, () -> TopNQueue.build(tooSmall, topCount));
        queueBreaker = breaker(queueBytes(topCount));
        try (TopNQueue queue = TopNQueue.build(queueBreaker, topCount)) {
            assertThat(queueBreaker.getUsed(), equalTo(queueBytes(INITIAL_CAPACITY)));
        }
    }

    public void testRejectsNegativeTopCount() {
        expectThrows(IllegalArgumentException.class, () -> TopNQueue.build(queueBreaker, -1));
        assertThat(queueBreaker.getUsed(), equalTo(0L));
    }

    public void testZeroTopCount() {
        try (TopNQueue queue = TopNQueue.build(queueBreaker, 0)) {
            assertThat(queue.size(), equalTo(0));
            assertThat(queue.top(), nullValue());
            assertThat(queue.pop(), nullValue());
        }
    }

    /**
     * Pops {@code count} rows, checks that each is no less than the one before, and closes them.
     */
    private void assertPopsInOrder(TopNQueue queue, int count) {
        List<TopNRow> popped = new ArrayList<>(count);
        try {
            queue.popAllInto(popped);
            assertThat(popped.size(), equalTo(count));
            for (int i = 1; i < popped.size(); i++) {
                assertThat(popped.get(i).compareTo(popped.get(i - 1)), greaterThan(-1));
            }
        } finally {
            Releasables.close(popped);
        }
    }

    private TopNRow row(long key) {
        TopNRow row = new TopNRow(rowBreaker, Long.BYTES, 0);
        byte[] bytes = new byte[Long.BYTES];
        for (int i = 0; i < Long.BYTES; i++) {
            bytes[i] = (byte) (key >>> (8 * (Long.BYTES - 1 - i)));
        }
        row.keys.append(new BytesRef(bytes));
        return row;
    }

    /**
     * A breaker whose limit is {@code limit} bytes, of which only {@code room} are free, so a queue
     * can pass the up-front check against the limit and still fail to grow.
     */
    private CircuitBreaker breakerWithRoom(long limit, long room) {
        CircuitBreaker breaker = breaker(limit);
        breaker.addWithoutBreaking(limit - room);
        fillers.add(() -> breaker.addWithoutBreaking(-(limit - room)));
        return breaker;
    }

    private static CircuitBreaker breaker(long limit) {
        return breaker(limit, 1.0);
    }

    private static CircuitBreaker breaker(long limit, double overhead) {
        return new LimitReportingBreaker(limit, overhead);
    }

    /**
     * A {@link LimitedBreaker} that reports its limit and overhead and trips through
     * {@link #circuitBreak}, as the request breaker does. {@link LimitedBreaker} reports no limit,
     * which would skip {@link TopNQueue}'s up-front check.
     */
    private static class LimitReportingBreaker extends LimitedBreaker {
        private final long limit;
        private final double overhead;
        private long trips;

        LimitReportingBreaker(long limit, double overhead) {
            super("topn-queue-test", ByteSizeValue.ofBytes(limit));
            this.limit = limit;
            this.overhead = overhead;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return overhead;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            trips++;
            throw new CircuitBreakingException("tripped on [" + fieldName + "]", bytesNeeded, limit, Durability.TRANSIENT);
        }

        @Override
        public long getTrippedCount() {
            return super.getTrippedCount() + trips;
        }
    }

    /**
     * Bytes a queue with room for {@code capacity} rows reserves for itself, not counting rows.
     */
    private static long queueBytes(int capacity) {
        return RamUsageEstimator.shallowSizeOfInstance(TopNQueue.class) + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * (capacity + 1)
        );
    }
}
