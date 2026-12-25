/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.transport.TransportRequestOptions;

import java.util.Objects;

/**
 * Charges a circuit breaker for the values that the lookups of a query rewrite keep. A lookup reads values from another document while
 * the query is rewritten and keeps them in the rewritten query, such as the terms of a {@code terms} query that names a document
 * instead of listing its terms. A request can hold many lookups, and the values of all of them are on the heap before any shard runs
 * the query.
 *
 * <p>A message that sends the rewritten query to another node holds a copy of the values for every clause that uses them, so each such
 * copy is charged as it is written as well, unless the caller charges its messages {@linkplain #chargeCopiesWhenSent() while it sends
 * them}.
 *
 * <p>The values stay charged for as long as the reservation is {@linkplain #hold() held}, and are released when the last hold is
 * closed. A rewrite holds the reservation while it runs. A caller that keeps the rewritten query for longer, such as a search that goes
 * on to run it, holds the reservation until it is done with the query.
 */
public final class LookupReservation {

    /** The label of the charges, whose metrics category is {@link ChildMemoryCircuitBreaker#CATEGORY_TERMS}. */
    static final String BREAKER_LABEL = ChildMemoryCircuitBreaker.CATEGORY_TERMS + "[lookup]";

    private final CircuitBreaker breaker;
    // guarded by this
    private int holds;
    private long reservedBytes;
    private boolean copiesChargedWhenSent;

    public LookupReservation(CircuitBreaker breaker) {
        this.breaker = Objects.requireNonNull(breaker);
    }

    /**
     * Keeps what lookups {@linkplain #reserve(long) reserve} charged until the returned {@link Releasable} is closed. The charge is
     * released once every hold is closed.
     */
    public synchronized Releasable hold() {
        holds++;
        return Releasables.releaseOnce(this::release);
    }

    private synchronized void release() {
        assert holds > 0 : "lookup reservation released more often than held";
        if (--holds == 0 && reservedBytes != 0) {
            breaker.addWithoutBreaking(-reservedBytes, BREAKER_LABEL);
            reservedBytes = 0;
        }
    }

    /**
     * Charges {@code bytes} that the values of a lookup take, in several parts as the lookup reads them, and once for every copy of them
     * written into a message that carries the query.
     *
     * <p>Nothing is charged while the reservation is not held, since nothing would release the charge. That is the case for a lookup
     * that completes after its rewrite has failed, whose values are dropped, and for a copy written after the request that held the
     * reservation has responded.
     *
     * @throws CircuitBreakingException if the breaker has no room. These bytes aren't charged, so the caller must drop the values or the
     * copy they are for. What was charged before stays charged until the last hold is closed.
     */
    public synchronized void reserve(long bytes) {
        assert bytes >= 0 : bytes;
        if (holds > 0) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
            reservedBytes += bytes;
        }
    }

    /**
     * Charges {@code bytes} that a copy of the values takes in a message that carries the query, like {@link #reserve(long)}. The copy
     * stays charged until the last hold is closed, since the reservation cannot tell when the message that holds it has been sent.
     * Charges nothing once the caller charges its messages {@linkplain #chargeCopiesWhenSent() while it sends them}.
     */
    public synchronized void reserveCopy(long bytes) {
        if (copiesChargedWhenSent == false) {
            reserve(bytes);
        }
    }

    /**
     * Leaves the copies of the values to a caller that charges each message that carries the query for as long as it takes to send it,
     * see {@link TransportRequestOptions#circuitBreaker()}, so {@link #reserveCopy(long)} charges nothing from here on. The values
     * themselves stay charged until the last hold is closed.
     *
     * @return whether lookups have reserved values, so that the messages hold copies of them for the caller to charge
     */
    public synchronized boolean chargeCopiesWhenSent() {
        copiesChargedWhenSent = true;
        return reservedBytes > 0;
    }
}
