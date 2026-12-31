/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.ObjectArray;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

import static org.apache.lucene.util.RamUsageEstimator.shallowSizeOfInstance;

/**
 * A queue that maintains a separate {@link TopNQueue} per group, indexed by group IDs.
 */
class GroupedQueue implements Accountable, Releasable {
    private static final long SHALLOW_SIZE = shallowSizeOfInstance(GroupedQueue.class);

    private final CircuitBreaker breaker;
    private final BigArrays bigArrays;
    private final int topCount;
    private ObjectArray<TopNQueue> queues;

    GroupedQueue(CircuitBreaker breaker, BigArrays bigArrays, int topCount) {
        this.breaker = breaker;
        this.bigArrays = bigArrays;
        this.topCount = topCount;
        this.queues = bigArrays.newObjectArray(0);
    }

    @Override
    public String toString() {
        return size() + "/" + queues.size() + "/" + topCount;
    }

    int size() {
        int totalSize = 0;
        for (long i = 0; i < queues.size(); i++) {
            TopNQueue queue = queues.get(i);
            if (queue != null) {
                totalSize += queue.size();
            }
        }
        return totalSize;
    }

    TopNQueue getOrCreateQueue(long groupId) {
        if (groupId >= queues.size()) {
            queues = bigArrays.grow(queues, groupId + 1);
        }
        TopNQueue queue = queues.get(groupId);
        if (queue == null) {
            queue = TopNQueue.build(breaker, topCount);
            queues.set(groupId, queue);
        }
        return queue;
    }

    /**
     * The queue of {@code groupId}, or {@code null} if the group has none. Allocates nothing.
     */
    TopNQueue queueOrNull(long groupId) {
        return groupId < queues.size() ? queues.get(groupId) : null;
    }

    /**
     * One past the largest group id that may have a queue.
     */
    long groupSlots() {
        return queues.size();
    }

    /**
     * What the array of queues holds, without the queues and their rows: those are charged to the queues' breaker.
     */
    long slotBytes() {
        return queues.ramBytesUsed();
    }

    /** The rows {@link #sampledBytes} reads: enough for an estimate, too few for a page to notice. */
    static final int SAMPLE_ROWS = 16;

    /**
     * An estimate of what the array of queues, the queues of the group ids below {@code groups} and their rows hold,
     * going by {@link #SAMPLE_ROWS} rows: of that many groups spread evenly over all of them, one row each, or of
     * every group with its share of the rows where there are fewer groups, and their mean for every group. It reads
     * that many rows however many are held, where {@link #ramBytesUsed} reads them all.
     * <p>
     * No group and no row stays out of sight, so a row that grew in place is seen wherever it is, as long as the
     * {@code turn}s follow one another and the groups stay as many. Where every group is read at every turn, the rows
     * read of a queue move on by one a turn. Where there are more groups than that, the first of the groups read goes
     * round all of them, each once in as many turns, the others follow it at their distances, wrapping at the last
     * group, and the rows read move on by one each time it has gone round. Where a few groups hold much more than the
     * rest, one turn misses them or takes them for all.
     */
    long sampledBytes(int groups, long turn) {
        long bytes = slotBytes();
        if (groups == 0) {
            return bytes;
        }
        int sampled = Math.min(groups, SAMPLE_ROWS);
        int rowsPerQueue = SAMPLE_ROWS / sampled;
        boolean everyGroup = sampled == groups;
        // every group is the first once in as many turns as there are groups, and not in the order of the groups
        long first = everyGroup ? 0 : Math.floorMod(turn * 0x9E3779B1L, groups);
        // how often every group has come up, so that each time it reads other rows of its queue
        long round = everyGroup ? turn : turn / groups;
        long queueBytes = 0;
        for (int i = 0; i < sampled; i++) {
            TopNQueue queue = queueOrNull((first + (long) i * groups / sampled) % groups);
            if (queue == null) {
                continue;
            }
            queueBytes += TopNQueue.sizeOf(topCount);
            int size = queue.size();
            int take = Math.min(size, rowsPerQueue);
            long rowBytes = 0;
            for (int k = 0; k < take; k++) {
                // the groups of one turn read at different places of their queues, the rows of one queue evenly apart
                long row = round + (long) i * size / sampled + (long) k * size / take;
                rowBytes += queue.slot(1 + (int) Math.floorMod(row, (long) size)).ramBytesUsed();
            }
            if (take > 0) {
                queueBytes += rowBytes / take * size;
            }
        }
        return bytes + queueBytes / sampled * groups;
    }

    /**
     * Removes the rows of {@code groupId} into {@code target} and closes its queue, if it has one. The rows come in the
     * order of the queue's heap, so that a queue that takes them in that order, as a replay of them does, is the same
     * heap, and breaks later ties as this one would have.
     */
    void takeGroupInto(long groupId, List<TopNRow> target) {
        TopNQueue queue = queueOrNull(groupId);
        if (queue != null) {
            for (int i = 1; i <= queue.size(); i++) {
                target.add(queue.slot(i));
            }
            // the rows are the target's now: the queue closes without them
            queue.clear();
            queue.close();
            queues.set(groupId, null);
        }
    }

    /**
     * Removes and returns all rows from all per-group queues.
     * When {@code outputOrdering} is {@link GroupedTopNOperator.OutputOrdering#SORTED}, rows are sorted by sort key across all groups.
     * For an ascending order, the first element will be the min element (or last in the
     * priority queue), and vice versa.
     */
    List<TopNRow> popAll(GroupedTopNOperator.OutputOrdering outputOrdering) {
        List<TopNRow> allRows = new ArrayList<>(size());
        for (long i = 0; i < queues.size(); i++) {
            TopNQueue queue = queues.get(i);
            if (queue != null) {
                queue.popAllInto(allRows);
                queue.close();
                queues.set(i, null);
            }
        }
        if (outputOrdering == GroupedTopNOperator.OutputOrdering.SORTED) {
            allRows.sort((r1, r2) -> -r1.compareTo(r2));
        }
        return allRows;
    }

    @Override
    public long ramBytesUsed() {
        long total = SHALLOW_SIZE;
        if (queues != null) {
            total += queues.ramBytesUsed();
            for (long i = 0; i < queues.size(); i++) {
                TopNQueue queue = queues.get(i);
                if (queue != null) {
                    total += queue.ramBytesUsed();
                }
            }
        }
        return total;
    }

    @Override
    public void close() {
        Releasables.close(() -> {
            if (queues != null) {
                for (long i = 0; i < queues.size(); i++) {
                    TopNQueue queue = queues.get(i);
                    if (queue != null) {
                        queue.close();
                        queues.set(i, null);
                    }
                }
            }
        }, queues);
    }
}
