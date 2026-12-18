/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * The memory of one query on a node. Every byte it counts is also on the {@link CircuitBreaker#REQUEST} breaker, which
 * decides whether a charge breaks. Callers see the request breaker: {@link #getUsed()} and {@link #getLimit()} are its.
 * The query's own bytes are {@link #usedBytes()}. Admission's memory total is the sum of these per-query bytes. A
 * charge that skips this breaker is not in that total.
 */
final class QueryCircuitBreaker implements CircuitBreaker {
    private final CircuitBreaker parent;
    private final Object stateLock = new Object();
    private volatile long used;
    private long ticket;
    private final AtomicLong peak = new AtomicLong();
    private final LongAdder totalMemory;
    private final LongAdder effectiveMemory;
    private final LongAdder languageMemory;
    private final Runnable onReleased;

    /**
     * @param totalMemory the bytes every query on the node holds
     * @param onReleased called when a release leaves the query with no bytes
     */
    QueryCircuitBreaker(CircuitBreaker parent, LongAdder totalMemory, Runnable onReleased) {
        this(parent, totalMemory, new LongAdder(), onReleased);
    }

    /**
     * @param totalMemory     the bytes every query on the node holds
     * @param effectiveMemory the node-wide sum of {@code max(ticket, used)} across all queries
     * @param onReleased      called when a release leaves the query with no bytes
     */
    QueryCircuitBreaker(CircuitBreaker parent, LongAdder totalMemory, LongAdder effectiveMemory, Runnable onReleased) {
        this(parent, totalMemory, effectiveMemory, new LongAdder(), onReleased);
    }

    /**
     * @param languageMemory the bytes queries of one language hold, a part of {@code totalMemory}
     */
    QueryCircuitBreaker(
        CircuitBreaker parent,
        LongAdder totalMemory,
        LongAdder effectiveMemory,
        LongAdder languageMemory,
        Runnable onReleased
    ) {
        this.parent = parent;
        this.totalMemory = totalMemory;
        this.effectiveMemory = effectiveMemory;
        this.languageMemory = languageMemory;
        this.onReleased = onReleased;
    }

    @Override
    public void circuitBreak(String fieldName, long bytesNeeded) {
        parent.circuitBreak(fieldName, bytesNeeded);
    }

    @Override
    public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
        parent.addEstimateBytesAndMaybeBreak(bytes, label);
        add(bytes);
    }

    @Override
    public void addWithoutBreaking(long bytes) {
        parent.addWithoutBreaking(bytes);
        add(bytes);
    }

    @Override
    public void addWithoutBreaking(long bytes, String label) {
        parent.addWithoutBreaking(bytes, label);
        add(bytes);
    }

    @Override
    public void moveHeld(long bytes, String fromLabel, String toLabel) {
        parent.moveHeld(bytes, fromLabel, toLabel);
    }

    @Override
    public void handOver(long bytes, String fromLabel, CircuitBreaker to, String toLabel) {
        if (to == parent) {
            // The parent counts these bytes already, so only the query lets go of them.
            parent.moveHeld(bytes, fromLabel, toLabel);
            add(-bytes);
        } else {
            CircuitBreaker.super.handOver(bytes, fromLabel, to, toLabel);
        }
    }

    /**
     * Updates this query's reserved ticket bytes and adjusts {@link #effectiveMemory} atomically with {@link #used}.
     */
    void setTicket(long ticketBytes) {
        synchronized (stateLock) {
            long prevEffective = Math.max(ticket, used);
            ticket = ticketBytes;
            long delta = Math.max(ticket, used) - prevEffective;
            if (delta != 0) {
                effectiveMemory.add(delta);
            }
        }
    }

    private void add(long bytes) {
        if (bytes < 0) {
            // Debit totalMemory before updating used so every concurrent release's adder debit
            // happens-before the used update that reaches 0 and triggers onReleased.
            totalMemory.add(bytes);
            languageMemory.add(bytes);
        }
        final long current;
        synchronized (stateLock) {
            long prevEffective = Math.max(ticket, used);
            current = used + bytes;
            used = current;
            long delta = Math.max(ticket, current) - prevEffective;
            if (delta != 0) {
                effectiveMemory.add(delta);
            }
        }
        assert current >= 0 : "the query released more than it charged: " + current;
        if (bytes > 0) {
            totalMemory.add(bytes);
            languageMemory.add(bytes);
            updatePeak(current);
        } else if (bytes < 0 && current == 0) {
            onReleased.run();
        }
    }

    private void updatePeak(long current) {
        long max = peak.get();
        while (current > max && peak.compareAndSet(max, current) == false) {
            max = peak.get();
        }
    }

    /**
     * The bytes the query holds on this node.
     */
    long usedBytes() {
        return used;
    }

    /**
     * The most bytes the query held at once on this node.
     */
    long peakBytes() {
        return peak.get();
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
        throw new UnsupportedOperationException("the limits of a query breaker are its parent's");
    }

    /**
     * Returns the query's breaker as the request breaker, and the node's breakers otherwise.
     */
    static final class Service extends CircuitBreakerService {
        private final CircuitBreakerService next;
        private final QueryCircuitBreaker queryBreaker;

        Service(CircuitBreakerService next, QueryCircuitBreaker queryBreaker) {
            this.next = next;
            this.queryBreaker = queryBreaker;
        }

        @Override
        public CircuitBreaker getBreaker(String name) {
            return CircuitBreaker.REQUEST.equals(name) ? queryBreaker : next.getBreaker(name);
        }

        @Override
        public AllCircuitBreakerStats stats() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            throw new UnsupportedOperationException();
        }
    }
}
