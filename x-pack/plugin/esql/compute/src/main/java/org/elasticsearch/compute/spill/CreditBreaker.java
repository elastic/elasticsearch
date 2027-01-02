/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.DelegatingCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;

import java.util.concurrent.atomic.AtomicLong;

/**
 * One driver's reservation credit, between the driver and the query's breaker on this node.
 * <p>
 * {@link #reserve} charges the query's breaker once, so that an operator learns at a safe point, before it touches its
 * state, whether the memory for the next page is there. Every later charge through this breaker, positive, consumes the
 * credit first and sends only the excess on; a release, negative, goes straight to the query's breaker and never
 * refills the credit, so the local breaker's trimming cannot hand a reservation back. {@link #releaseReserve} returns
 * what was not consumed.
 * <p>
 * The driver's {@link org.elasticsearch.compute.data.LocalCircuitBreaker} and its
 * {@link org.elasticsearch.common.util.BigArrays} both sit on it, so blocks and arrays consume the one reservation; the
 * local breaker's refills consume it in over-reserve chunks, a bounded over-estimate. It keeps no count of its own: the
 * query's breaker counts every byte, which is why a block charged through it may be released against the query's
 * breaker directly, from another thread or after the driver has closed. Closing it only returns its unconsumed credit.
 */
public final class CreditBreaker implements DelegatingCircuitBreaker, Releasable {

    private final CircuitBreaker parent;
    private final AtomicLong credit = new AtomicLong();
    private volatile boolean closed;
    private final CircuitBreakerService service = new CircuitBreakerService() {
        @Override
        public CircuitBreaker getBreaker(String name) {
            return CreditBreaker.this;
        }

        @Override
        public AllCircuitBreakerStats stats() {
            throw new UnsupportedOperationException("a credit breaker has no stats");
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            throw new UnsupportedOperationException("a credit breaker has no stats");
        }
    };

    /**
     * @param parent the query's breaker on this node, which counts every byte and keeps the limit
     */
    public CreditBreaker(CircuitBreaker parent) {
        this.parent = parent;
    }

    /**
     * Charge {@code bytes} to the parent now, as credit for the allocations that follow. A failure leaves the credit
     * untouched, so the caller's state is still consistent and it may spill first and reserve again.
     */
    public void reserve(long bytes, String label) throws CircuitBreakingException {
        if (bytes <= 0) {
            return;
        }
        parent.addEstimateBytesAndMaybeBreak(bytes, label);
        credit.addAndGet(bytes);
        if (closed) {
            releaseReserve();
        }
    }

    /**
     * Return the credit that was not consumed. The result is what went back to the parent.
     */
    public long releaseReserve() {
        long unconsumed = credit.getAndSet(0);
        if (unconsumed > 0) {
            parent.addWithoutBreaking(-unconsumed);
        }
        return unconsumed;
    }

    /**
     * Reserved bytes not yet consumed by an allocation.
     */
    public long credit() {
        return credit.get();
    }

    /**
     * A breaker service answering this breaker for any name, for
     * {@link org.elasticsearch.common.util.BigArrays#withBreakerService}, so that the driver's arrays consume the same
     * reservation as its blocks.
     */
    public CircuitBreakerService service() {
        return service;
    }

    @Override
    public CircuitBreaker parentBreaker() {
        return parent;
    }

    /**
     * A byte charged here is counted by the parent alone, so it may be released against the parent.
     */
    @Override
    public boolean sharesAccountWith(CircuitBreaker other) {
        return other == this || other == parent;
    }

    @Override
    public void circuitBreak(String fieldName, long bytesNeeded) {
        parent.circuitBreak(fieldName, bytesNeeded);
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
        if (bytes <= 0) {
            addWithoutBreaking(bytes);
            return;
        }
        long consumed = consume(bytes);
        long excess = bytes - consumed;
        if (excess > 0) {
            try {
                parent.addEstimateBytesAndMaybeBreak(excess, label);
            } catch (CircuitBreakingException e) {
                credit.addAndGet(consumed);
                if (closed) {
                    // closed while this charge was in flight; the close may have missed the restored credit
                    releaseReserve();
                }
                throw e;
            }
        }
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        if (bytes > 0) {
            long excess = bytes - consume(bytes);
            if (excess > 0) {
                parent.addWithoutBreaking(excess);
            }
        } else if (bytes < 0) {
            parent.addWithoutBreaking(bytes);
        }
    }

    private long consume(long bytes) {
        while (true) {
            long current = credit.get();
            long take = Math.min(current, bytes);
            if (take <= 0) {
                return 0;
            }
            if (credit.compareAndSet(current, current - take)) {
                return take;
            }
        }
    }

    @Override
    public long getUsed() {
        return parent.getUsed();
    }

    @Override
    public long getLimit() {
        return parent.getLimit();
    }

    @Override
    public double getOverhead() {
        return parent.getOverhead();
    }

    @Override
    public long getTrippedCount() {
        return parent.getTrippedCount();
    }

    @Override
    public String getName() {
        return parent.getName();
    }

    @Override
    public Durability getDurability() {
        return parent.getDurability();
    }

    @Override
    public void setLimitAndOverhead(long limit, double overhead) {
        parent.setLimitAndOverhead(limit, overhead);
    }

    /**
     * Returns the unconsumed credit. Charges may still arrive afterwards, from a worker that outlived the driver or a
     * late restore, and they are accounted correctly: a closed credit breaker holds no credit, so they go straight to
     * the parent.
     */
    @Override
    public void close() {
        closed = true;
        releaseReserve();
    }

    @Override
    public String toString() {
        return "CreditBreaker[credit=" + credit.get() + "]";
    }
}
