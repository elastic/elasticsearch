/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.IntArrayVector;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

@Aggregator({ @IntermediateState(name = "sum", type = "LONG"), @IntermediateState(name = "seen", type = "BOOLEAN") })
class SumIntAggregator {

    public static long init() {
        return 0;
    }

    public static long combine(long current, int v) {
        return Math.addExact(current, v);
    }

    /**
     * Folds a whole {@link IntArrayVector} into {@code current}. The vector's sum cannot overflow a
     * {@code long}, so there is a single overflow check per vector instead of one per element.
     */
    public static long combineBulk(long current, IntArrayVector v) {
        return Math.addExact(current, v.sum());
    }

    /**
     * Folds the first {@code count} 32-bit ints of an off-heap Arrow buffer into {@code current}. The sum of at
     * most {@code Integer.MAX_VALUE} ints cannot overflow a {@code long}, so there is a single overflow check per
     * buffer instead of one per element. Reads use an unaligned layout because Arrow buffers are not guaranteed
     * to be aligned to the element width.
     */
    public static long combineBulk(long current, MemorySegment segment, int count) {
        long sum = 0;
        for (int i = 0; i < count; i++) {
            sum += segment.getAtIndex(ValueLayout.JAVA_INT_UNALIGNED, i);
        }
        return Math.addExact(current, sum);
    }

    public static long combine(long current, long v) {
        return Math.addExact(current, v);
    }
}
