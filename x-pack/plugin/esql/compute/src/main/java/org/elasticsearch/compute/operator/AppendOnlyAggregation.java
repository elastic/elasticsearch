/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.AppendOnlyBlockHash;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.List;

/**
 * The append-only side of an initial {@link HashAggregationOperator}. Once a generation that looked up its keys turns
 * out to be unique, pages are appended without looking up their keys, and the final removes the duplicates. Appending
 * goes on while sampled pages stay unique. Pages it can't take go to the operator's hash, and each side is flushed on
 * its own.
 */
final class AppendOnlyAggregation implements Releasable {

    static final double UNIQUENESS_RATIO = 0.99;

    /** The first gap between checked pages, and how much each passing check widens it. */
    static final int GAP_STEP = 5;

    static final int MAX_GAP = 20;

    private final DriverContext driverContext;
    private final AppendOnlyBlockHash hash;
    private final GroupingAggregatorFunction.AppendOnlyState[] states;
    private boolean appending;
    private boolean stopAtFlush;
    private boolean checking;
    private int gap;
    private int pagesUntilCheck;
    private int emits;

    private AppendOnlyAggregation(
        DriverContext driverContext,
        AppendOnlyBlockHash hash,
        GroupingAggregatorFunction.AppendOnlyState[] states
    ) {
        this.driverContext = driverContext;
        this.hash = hash;
        this.states = states;
    }

    /**
     * Returns the append-only side of the hash and the aggregators, or {@code null} if any of them has none.
     */
    static AppendOnlyAggregation create(DriverContext driverContext, BlockHash blockHash, List<GroupingAggregator> aggregators) {
        if (aggregators.stream().anyMatch(a -> a.mode().isInputPartial())) {
            return null;
        }
        AppendOnlyBlockHash hash = blockHash instanceof PartitionedBlockHash partitioned ? partitioned.newAppendOnly() : null;
        if (hash == null) {
            return null;
        }
        GroupingAggregatorFunction.AppendOnlyState[] states = new GroupingAggregatorFunction.AppendOnlyState[aggregators.size()];
        boolean success = false;
        try {
            for (int i = 0; i < states.length; i++) {
                states[i] = aggregators.get(i).aggregatorFunction().newAppendOnlyState();
                if (states[i] == null) {
                    return null;
                }
            }
            success = true;
            return new AppendOnlyAggregation(driverContext, hash, states);
        } finally {
            if (success == false) {
                Releasables.close(hash, Releasables.wrap(states));
            }
        }
    }

    boolean appending() {
        return appending;
    }

    static boolean uniqueness(int numKeys, long rows) {
        return numKeys >= rows * UNIQUENESS_RATIO;
    }

    /**
     * Whether a generation that looked up its keys can start appending. Multivalued keys can add more keys than rows
     * and fake the uniqueness, so a hash that may have seen them never starts.
     */
    static boolean canStart(BlockHash blockHash, int numKeys, long rows) {
        return blockHash instanceof PartitionedBlockHash partitioned && partitioned.seenMultivalues() == false && uniqueness(numKeys, rows);
    }

    void startAppending() {
        appending = true;
        stopAtFlush = false;
        gap = GAP_STEP;
        pagesUntilCheck = GAP_STEP;
    }

    /**
     * Appends the page if appending and the page can be appended. Every {@code gap}-th page is left to the operator's
     * hash instead, which tells {@link #afterLookup} how many new keys it found.
     */
    boolean tryAppend(Page page) {
        if (appending == false || canAppend(page) == false) {
            return false;
        }
        if (--pagesUntilCheck == 0) {
            checking = true;
            return false;
        }
        hash.append(page);
        for (var state : states) {
            state.append(page);
        }
        return true;
    }

    /**
     * Called after the operator's hash looked up a page this side didn't take. A checked page that is unique widens the
     * gap; one that isn't stops appending at the next flush.
     */
    void afterLookup(int rows, int newKeys) {
        if (checking == false) {
            return;
        }
        checking = false;
        if (uniqueness(newKeys, rows)) {
            gap = Math.min(gap + GAP_STEP, MAX_GAP);
        } else {
            stopAtFlush = true;
        }
        pagesUntilCheck = gap;
    }

    private boolean canAppend(Page page) {
        if (hash.canAppend(page) == false) {
            return false;
        }
        for (GroupingAggregatorFunction.AppendOnlyState state : states) {
            if (state.canAppend(page) == false) {
                return false;
            }
        }
        return true;
    }

    int numKeys() {
        return hash.numKeys();
    }

    long estimatedBytesForPartitioning() {
        return hash.estimatedBytesForPartitioning();
    }

    /**
     * Splits the appended rows into a partitioned block and clears them.
     */
    Page emit() {
        assert appending && hash.numKeys() > 0;
        Page page = new Page(split());
        emits++;
        clear();
        appending = stopAtFlush == false;
        return page;
    }

    /**
     * The pages of the sides an emit split, the appended one first.
     */
    static ReleasableIterator<Page> pages(Page appended, Page lookedUp) {
        assert appended != null || lookedUp != null : "an emit must split at least one side";
        if (appended == null) {
            return ReleasableIterator.single(lookedUp);
        }
        if (lookedUp == null) {
            return ReleasableIterator.single(appended);
        }
        return new TwoPages(appended, lookedUp);
    }

    private PartitionedAggregationBlock split() {
        CircuitBreaker breaker = driverContext.breaker();
        PartitionedHashTable.PartitionedHashKeys keys = null;
        PartitionedHashAggregations.MultiAggsPartitionedState aggs = null;
        var aggSplitter = new PartitionedHashAggregations.MultiAggsPartitionSplitter(
            breaker,
            states.length,
            i -> states[i].createPartitioningSplitter(breaker)
        );
        try {
            keys = hash.splitPartition(breaker, aggSplitter);
            aggs = aggSplitter.finishAll(breaker);
            var block = new PartitionedAggregationBlock(driverContext.blockFactory(), hash.numKeys(), keys, aggs.states());
            keys = null;
            aggs = null;
            return block;
        } finally {
            aggSplitter.release(breaker);
            if (keys != null) {
                keys.releaseAll(breaker);
            }
            if (aggs != null) {
                aggs.releaseAll(breaker);
            }
        }
    }

    private void clear() {
        hash.clear();
        for (GroupingAggregatorFunction.AppendOnlyState state : states) {
            state.clear();
        }
    }

    int emits() {
        return emits;
    }

    @Override
    public void close() {
        Releasables.close(hash, Releasables.wrap(states));
    }

    private static final class TwoPages implements ReleasableIterator<Page> {
        private Page first;
        private Page second;

        TwoPages(Page first, Page second) {
            this.first = first;
            this.second = second;
        }

        @Override
        public boolean hasNext() {
            return first != null || second != null;
        }

        @Override
        public Page next() {
            final Page next;
            if (first != null) {
                next = first;
                first = null;
            } else {
                next = second;
                second = null;
            }
            return next;
        }

        @Override
        public void close() {
            Releasables.close(first, second);
            first = null;
            second = null;
        }
    }
}
