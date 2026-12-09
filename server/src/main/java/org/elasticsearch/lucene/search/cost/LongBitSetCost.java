/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.search.cost;

import org.apache.lucene.util.LongBitSet;
import org.apache.lucene.util.RamUsageEstimator;

/**
 * The heap of a {@code LongBitSet(numBits)}, a bit set indexed by {@code long}, such as the global ordinals that an aggregation's
 * {@code include} / {@code exclude} accepts. Computed from {@code numBits} alone, so the set can be charged before it is allocated, and
 * equal to the set's {@code ramBytesUsed()} on the running JVM.
 */
public final class LongBitSetCost {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(LongBitSet.class);

    private LongBitSetCost() {}

    /** The bit set over {@code numBits} bits. */
    public static long bytes(long numBits) {
        return SHALLOW_SIZE + RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Long.BYTES * LongBitSet.bits2words(numBits)
        );
    }
}
