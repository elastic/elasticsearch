/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.engine;

import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;

/**
 * A circuit breaker that counts the bytes like the real breakers do, trips above its limit, and
 * remembers the most it held. It stands in for a real breaker, as the real ones need a breaker
 * service and a parent, and the tests also need to see the peak, the trips and a parent that
 * refuses.
 */
class CountingBreaker extends NoopCircuitBreaker {
    private final long limit;
    double overhead = 1.0;
    long parentLimit = Long.MAX_VALUE;
    long used;
    long peakUsed;
    int trips;

    CountingBreaker(long limit) {
        super("counting");
        this.limit = limit;
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
        if ((used + bytes) * overhead > limit || used + bytes > parentLimit) {
            trips++;
            throw new CircuitBreakingException("too much", bytes, limit, Durability.TRANSIENT);
        }
        addWithoutBreaking(bytes);
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        used += bytes;
        peakUsed = Math.max(peakUsed, used);
    }

    @Override
    public long getUsed() {
        return used;
    }

    @Override
    public long getLimit() {
        return limit;
    }

    @Override
    public double getOverhead() {
        return overhead;
    }
}
