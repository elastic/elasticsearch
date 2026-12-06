/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.breaker;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Wraps a breaker and records the most it was charged at once, through any kind of add. That shows a charge that passes between
 * breakers is never counted twice on the way, which {@link TrackingCircuitBreaker#peak()} can't, since it only sees
 * {@link #addEstimateBytesAndMaybeBreak}. Use it from one thread.
 */
public class PeakRecordingCircuitBreaker implements CircuitBreaker {
    private final CircuitBreaker delegate;
    private final AtomicLong peak = new AtomicLong();

    public PeakRecordingCircuitBreaker(CircuitBreaker delegate) {
        this.delegate = delegate;
    }

    /**
     * The highest value {@link #getUsed()} reached after any add.
     */
    public long peak() {
        return peak.get();
    }

    private void recordPeak() {
        peak.accumulateAndGet(delegate.getUsed(), Math::max);
    }

    @Override
    public void circuitBreak(String fieldName, long bytesNeeded) {
        delegate.circuitBreak(fieldName, bytesNeeded);
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
        delegate.addEstimateBytesAndMaybeBreak(bytes, label);
        recordPeak();
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        delegate.addWithoutBreaking(bytes);
        recordPeak();
    }

    @Override
    public void addWithoutBreaking(long bytes, String label) {
        delegate.addWithoutBreaking(bytes, label);
        recordPeak();
    }

    @Override
    public long getUsed() {
        return delegate.getUsed();
    }

    @Override
    public long getLimit() {
        return delegate.getLimit();
    }

    @Override
    public double getOverhead() {
        return delegate.getOverhead();
    }

    @Override
    public long getTrippedCount() {
        return delegate.getTrippedCount();
    }

    @Override
    public String getName() {
        return delegate.getName();
    }

    @Override
    public Durability getDurability() {
        return delegate.getDurability();
    }

    @Override
    public void setLimitAndOverhead(long limit, double overhead) {
        delegate.setLimitAndOverhead(limit, overhead);
    }
}
