/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponseHandler;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Charges a response from another node to this node's request breaker from when it starts arriving until it is read, see
 * {@link TransportResponseHandler#reserveResponseBytes}. For a shard response, a trip means this node has no room for the response, not
 * that the shard failed, so it is reported to the search, which fails as a whole instead of retrying the shard on another copy. A trip on
 * this node while the request is written is reported the same way, see {@link #reportTrip}. A remote cluster's response in a CCS search
 * and a relayed get async search response work the same way.
 * <p>
 * Holds the state of one response, so each request needs its own.
 */
public final class ShardResponseReservation {

    /** Label for a fetch response, which carries hits. */
    public static final String FETCH_BREAKER_LABEL = ChildMemoryCircuitBreaker.CATEGORY_FETCH + "[shard_response]";

    /** Label for the responses of the other phases. */
    public static final String BREAKER_LABEL = "<shard_response>";

    private final CircuitBreaker circuitBreaker;
    private final String label;
    private final Consumer<Exception> onTrip;
    private final AtomicLong reservedTotal = new AtomicLong();
    private volatile CircuitBreakingException trip;

    /**
     * @param onTrip fails the request, called on the response handler's executor
     */
    public ShardResponseReservation(CircuitBreaker circuitBreaker, String label, Consumer<Exception> onTrip) {
        this.circuitBreaker = circuitBreaker;
        this.label = label;
        this.onTrip = onTrip;
    }

    /**
     * Implements {@link TransportResponseHandler#reserveResponseBytes}.
     */
    public Releasable reserve(int bytes) {
        try {
            circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, label);
        } catch (CircuitBreakingException e) {
            trip = e;
            throw e;
        }
        reservedTotal.addAndGet(bytes);
        return Releasables.assertOnce(() -> circuitBreaker.addWithoutBreaking(-bytes, label));
    }

    /**
     * The bytes reserved so far, released or not. Once the response is read, this is the size it arrived with.
     */
    public long reservedTotal() {
        return reservedTotal.get();
    }

    /**
     * Reports a trip on this node to the search: one in {@link #reserve}, which {@code e} carries wrapped in a
     * {@code RemoteTransportException}, or one while the request was written, such as for the copies of lookup values it carries, which
     * {@code e} carries as a {@link SendRequestTransportException}. To be called first thing in
     * {@link TransportResponseHandler#handleException}.
     *
     * @return whether the request or its response was rejected here, in which case the caller must not count it as a shard failure
     */
    public boolean reportTrip(TransportException e) {
        CircuitBreakingException tripped = trip;
        if (tripped == null) {
            tripped = sendTrip(e);
        }
        if (tripped == null) {
            return false;
        }
        onTrip.accept(tripped);
        return true;
    }

    /**
     * The trip on this node that failed writing a request, such as for the copies of lookup values it carries, which a response handler
     * gets as the cause of a {@link SendRequestTransportException}.
     *
     * @return the trip, or {@code null} if {@code e} is not such a failure
     */
    @Nullable
    static CircuitBreakingException sendTrip(Exception e) {
        return e instanceof SendRequestTransportException
            && ExceptionsHelper.unwrap(e, CircuitBreakingException.class) instanceof CircuitBreakingException breakerTrip
                ? breakerTrip
                : null;
    }
}
