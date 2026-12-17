/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;

/**
 * A bounded min-heap of {@link TopNRow}s used to find the top-N rows by sort key.
 * Used both by {@link TopNOperator} (one global queue) and by {@link GroupedQueue}
 * (one queue per group).
 * <p>
 * The backing array starts with room for at most {@link #INITIAL_CAPACITY} rows and doubles as
 * rows arrive, never past {@code topCount}. So the array is at most twice what the rows need,
 * or 40kb if that is more, whatever the limit: a {@code LIMIT 10000000} that receives four rows
 * reserves 40kb, not 40mb.
 * <p>
 * A {@code topCount} whose full array could never fit under the breaker's limit is rejected when
 * the queue is built, so an absurd {@code LIMIT} fails at once instead of after reading rows.
 */
class TopNQueue implements Accountable, Releasable {
    /**
     * Rows the queue has room for before it first grows. Queues with a {@code topCount} at or
     * below this never grow.
     */
    static final int INITIAL_CAPACITY = 10_000;

    /**
     * Most rows the backing array can hold: one slot is the unused index 0.
     */
    static final int MAX_CAPACITY = ArrayUtil.MAX_ARRAY_LENGTH - 1;

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(TopNQueue.class);
    private static final String BREAKER_LABEL = "esql engine topn";

    private final CircuitBreaker breaker;
    final int topCount;

    /**
     * Binary min-heap. The top is at index 1 and index 0 is unused, so the children of {@code i}
     * are {@code 2i} and {@code 2i + 1}.
     */
    private TopNRow[] heap;
    private int size;

    /**
     * Track memory usage in the breaker then build the {@link TopNQueue}.
     */
    static TopNQueue build(CircuitBreaker breaker, int topCount) {
        if (topCount < 0) {
            throw new IllegalArgumentException("topCount must be >= 0; got: " + topCount);
        }
        // Weighed by the overhead as the breaker weighs what it holds. Limits of 0 (always trips) and -1 (none) are left to it.
        long fullBytes = (long) ((SHALLOW_SIZE + arrayBytes(topCount)) * breaker.getOverhead());
        long limit = breaker.getLimit();
        if (limit > 0 && fullBytes > limit) {
            // circuitBreak counts the trip in the breaker's stats and throws, unless the breaker is a no-op.
            breaker.circuitBreak(BREAKER_LABEL, fullBytes);
            throw new CircuitBreakingException(
                "["
                    + BREAKER_LABEL
                    + "] a queue for ["
                    + topCount
                    + "] rows would need ["
                    + ByteSizeValue.ofBytes(fullBytes)
                    + "], more than the ["
                    + breaker.getName()
                    + "] breaker's limit of ["
                    + ByteSizeValue.ofBytes(limit)
                    + "]",
                fullBytes,
                limit,
                breaker.getDurability()
            );
        }
        int capacity = Math.min(topCount, INITIAL_CAPACITY);
        breaker.addEstimateBytesAndMaybeBreak(SHALLOW_SIZE + arrayBytes(capacity), BREAKER_LABEL);
        return new TopNQueue(breaker, topCount, capacity);
    }

    private TopNQueue(CircuitBreaker breaker, int topCount, int capacity) {
        this.breaker = breaker;
        this.topCount = topCount;
        this.heap = new TopNRow[slots(capacity)];
    }

    boolean lessThan(TopNRow lhs, TopNRow rhs) {
        return lhs.compareTo(rhs) < 0;
    }

    int size() {
        return size;
    }

    /**
     * The least row in the queue, or {@code null} if it is empty.
     */
    TopNRow top() {
        return heap[1];
    }

    /**
     * Adds a row. The caller must check that the queue holds fewer than {@code topCount} rows.
     */
    void add(TopNRow row) {
        if (size == heap.length - 1) {
            grow();
        }
        int index = size + 1;
        heap[index] = row;
        size = index;
        upHeap(index);
    }

    /**
     * Removes and returns the least row, or {@code null} if the queue is empty.
     */
    TopNRow pop() {
        if (size == 0) {
            return null;
        }
        TopNRow result = heap[1];
        heap[1] = heap[size];
        heap[size] = null;
        size--;
        downHeap(1);
        return result;
    }

    /**
     * Replaces the least row. The caller owns the row that was replaced.
     */
    void updateTop(TopNRow newTop) {
        heap[1] = newTop;
        downHeap(1);
    }

    private void grow() {
        int capacity = heap.length - 1;
        if (capacity >= topCount) {
            throw new IllegalStateException("can't add to a full queue [" + this + "]");
        }
        if (capacity >= MAX_CAPACITY) {
            throw new IllegalStateException("can't hold more than [" + MAX_CAPACITY + "] rows");
        }
        int newCapacity = (int) Math.min(Math.min(topCount, MAX_CAPACITY), 2L * capacity);
        long newBytes = arrayBytes(newCapacity);
        // Both arrays are live while copying, so reserve the new one before releasing the old.
        breaker.addEstimateBytesAndMaybeBreak(newBytes, BREAKER_LABEL);
        boolean success = false;
        try {
            heap = Arrays.copyOf(heap, slots(newCapacity));
            success = true;
        } finally {
            breaker.addWithoutBreaking(-(success ? arrayBytes(capacity) : newBytes));
        }
    }

    private void upHeap(int i) {
        TopNRow row = heap[i];
        int parent = i >>> 1;
        while (parent > 0 && lessThan(row, heap[parent])) {
            heap[i] = heap[parent];
            i = parent;
            parent = i >>> 1;
        }
        heap[i] = row;
    }

    private void downHeap(int i) {
        TopNRow row = heap[i];
        int child = leastChild(i);
        while (child <= size && lessThan(heap[child], row)) {
            heap[i] = heap[child];
            i = child;
            child = leastChild(i);
        }
        heap[i] = row;
    }

    private int leastChild(int i) {
        int left = i << 1;
        int right = left + 1;
        return right <= size && lessThan(heap[right], heap[left]) ? right : left;
    }

    /**
     * Attempts to insert a row into the queue.
     * @return {@code null} if the row was inserted into a non-full queue;
     *         the evicted row if the row replaced the current top;
     *         the input row itself if it was rejected (worse than all in the queue).
     */
    TopNRow addRow(TopNRow row) {
        if (size() < topCount) {
            add(row);
            return null;
        } else if (lessThan(top(), row)) {
            TopNRow evicted = top();
            updateTop(row);
            return evicted;
        }
        return row;
    }

    /**
     * Drains all rows from this queue into the given list.
     */
    void popAllInto(List<TopNRow> target) {
        while (size() > 0) {
            target.add(pop());
        }
    }

    /**
     * Pops every row from this queue and inserts it into {@code target},
     * closing any row that is evicted or rejected by the target queue.
     */
    void popAllInto(TopNQueue target) {
        for (int i = 1; i <= size; i++) {
            // The target can fail to grow. Until it takes the row, the row stays here for close() to release.
            TopNRow leftover = target.addRow(heap[i]);
            heap[i] = null;
            if (leftover != null) {
                leftover.close();
            }
        }
        size = 0;
    }

    @Override
    public String toString() {
        return size() + "/" + topCount;
    }

    @Override
    public long ramBytesUsed() {
        long total = SHALLOW_SIZE + arrayBytes(heap.length - 1);
        for (int i = 1; i <= size; i++) {
            total += heap[i] == null ? 0 : heap[i].ramBytesUsed();
        }
        return total;
    }

    @Override
    public void close() {
        Releasables.close(
            /*
             * Release all entries in the topn, nulling references to each row after closing them
             * so they can be GC immediately. Without this nulling very large heaps can race with
             * the circuit breaker itself. With this we're still racing, but we're only racing a
             * single row at a time. And single rows can only be so large. And we have enough slop
             * to live with being inaccurate by one row.
             */
            () -> {
                for (int i = 1; i <= size; i++) {
                    TopNRow row = heap[i];
                    // Null after a popAllInto that failed part way.
                    if (row != null) {
                        row.close();
                        heap[i] = null;
                    }
                }
            },
            () -> breaker.addWithoutBreaking(-(SHALLOW_SIZE + arrayBytes(heap.length - 1)))
        );
    }

    /**
     * Length of the array that holds {@code capacity} rows. A {@code topCount} of 0 still gets a
     * slot for the top, so {@link #top()} needs no bounds check.
     */
    private static int slots(int capacity) {
        return Math.max(capacity, 1) + 1;
    }

    private static long arrayBytes(int capacity) {
        // In longs: the full array for a topCount near Integer.MAX_VALUE overflows an int.
        return RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * ((long) Math.max(capacity, 1) + 1)
        );
    }
}
