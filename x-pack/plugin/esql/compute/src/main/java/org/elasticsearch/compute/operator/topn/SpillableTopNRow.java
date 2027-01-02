/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;

/**
 * A row whose values may live in a segment of the operator's {@link TopNValueStore} rather than in memory. Only an
 * operator that has switched to its value run makes these, so that every other row keeps the size of a {@link TopNRow}:
 * the rows it admits from then on, and the rows already in its heap, replaced in place as their values go.
 */
final class SpillableTopNRow extends TopNRow {
    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(SpillableTopNRow.class);
    /** What this row charges on top of a {@link TopNRow}. */
    static final long EXTRA_SHALLOW_SIZE = SHALLOW_SIZE - RamUsageEstimator.shallowSizeOfInstance(TopNRow.class);

    /**
     * Where the values went when they no longer fit in memory: the segment of the operator's value store, or -1 while
     * they are in {@link #values}, which is null otherwise; then the offset and the length of the values in that segment.
     */
    int valueSegment = -1;
    long valueOffset;
    int valueLength;

    /**
     * Counts the row's appends to a value segment, so that an append's completion can tell whether it is the latest: a
     * row evicted while its append is still on the codec's thread is reused and may be appended again, to another
     * segment, and the earlier completion must not land its offset on the later pointer. Never reset, not even by
     * {@link #clear()}, so that no two appends of one row share a number.
     */
    int appendGeneration;

    /** Whether {@link #EXTRA_SHALLOW_SIZE} is charged: not yet when the superclass closes the row from its constructor. */
    private boolean extraCharged;

    SpillableTopNRow(CircuitBreaker breaker, int preAllocatedKeysSize, int preAllocatedValueSize) {
        super(breaker, preAllocatedKeysSize, preAllocatedValueSize);
        try {
            chargeExtra();
        } catch (CircuitBreakingException e) {
            close();
            throw e;
        }
    }

    /**
     * Replaces {@code resident} in its heap, see {@link TopNRow#TopNRow(TopNRow)}. The few bytes more are charged
     * without a limit check: the row is taken over for its values to leave for a segment, which gives back far more,
     * and a breaker that has just tripped would refuse them and with them the way out.
     */
    SpillableTopNRow(TopNRow resident) {
        super(resident);
        breaker.addWithoutBreaking(EXTRA_SHALLOW_SIZE);
        extraCharged = true;
    }

    private void chargeExtra() {
        breaker.addEstimateBytesAndMaybeBreak(EXTRA_SHALLOW_SIZE, "topn");
        extraCharged = true;
    }

    /**
     * Whether the values of {@code row} live in a value segment rather than in memory.
     */
    static boolean spilled(TopNRow row) {
        return row instanceof SpillableTopNRow spillable && spillable.spilled();
    }

    boolean spilled() {
        return valueSegment >= 0;
    }

    /**
     * Gives a row whose values were handed over a builder again, for the next row's values to be extracted into.
     */
    void ensureValues(int preAllocatedValueSize) {
        if (values == null) {
            values = new BreakingBytesRefBuilder(breaker, "topn", preAllocatedValueSize);
        }
    }

    @Override
    public long ramBytesUsed() {
        return SHALLOW_SIZE + keys.ramBytesUsed() + (values == null ? 0 : values.ramBytesUsed());
    }

    @Override
    public void close() {
        if (extraCharged) {
            extraCharged = false;
            breaker.addWithoutBreaking(-EXTRA_SHALLOW_SIZE);
        }
        super.close();
    }

    @Override
    void clear() {
        keys.clear();
        if (values != null) {
            values.clear();
        }
        valueSegment = -1;
        valueOffset = 0;
        valueLength = 0;
        clearRefCounters();
        contributed = false;
    }

    @Override
    public String toString() {
        if (values != null) {
            return super.toString();
        }
        return "TopNRow[key=" + keys.bytesRefView() + ", values=segment " + valueSegment + '@' + valueOffset + '+' + valueLength + "]";
    }
}
