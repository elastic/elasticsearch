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
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponseHandler;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Charges a response from another node to this node's request breaker from when it starts arriving until it is read, see
 * {@link TransportResponseHandler#reserveResponseBytes}. For a shard response, a trip means this node has no room for the response, not
 * that the shard failed, so it is reported to the search, which fails as a whole instead of retrying the shard on another copy. A trip on
 * this node while the request is written is reported the same way, see {@link #reportTrip}. A remote cluster's response in a CCS search
 * and a relayed get async search response work the same way.
 * <p>
 * A handler can also charge the hits read from the response, see {@link #chargeDecoded}.
 * <p>
 * Holds the state of one response, so each request needs its own.
 */
public final class ShardResponseReservation {

    /** Label for a fetch response, which carries hits. */
    public static final String FETCH_BREAKER_LABEL = ChildMemoryCircuitBreaker.CATEGORY_FETCH + "[shard_response]";

    /** Label for the responses of the other phases. */
    public static final String BREAKER_LABEL = "<shard_response>";

    static final long DECODED_CHUNK_BYTES = ByteSizeUnit.MB.toBytes(1);

    private final CircuitBreaker circuitBreaker;
    private final String label;
    private final Consumer<Exception> onTrip;
    private final AtomicLong reservedTotal = new AtomicLong();
    private final AtomicLong decodedBytes = new AtomicLong();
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
        addAndRecordTrip(bytes);
        reservedTotal.addAndGet(bytes);
        return Releasables.assertOnce(() -> circuitBreaker.addWithoutBreaking(-bytes, label));
    }

    /**
     * A stream to read the response from, which charges the hits its reader reports with {@link StreamInput#chargeDecodedBytes} until
     * {@link #releaseDecoded}. They are on the heap together with the bytes they are read from, which {@link #reserve} charges. They are
     * charged under the label of this reservation and don't count towards {@link #reservedTotal()}.
     * <p>
     * The breaker is checked each time {@link #DECODED_CHUNK_BYTES} are charged, so that many small objects don't check the parent
     * breaker's real memory for each. A trip is reported by {@link #reportTrip} like one in {@link #reserve}.
     */
    StreamInput chargeDecoded(StreamInput in) {
        return new NamedWriteableAwareStreamInput(in, in.namedWriteableRegistry()) {
            private long uncheckedBytes;

            @Override
            public BooleanSupplier chargeDecodedBytes(long bytes, String category) {
                assert bytes >= 0 : bytes;
                if (ChildMemoryCircuitBreaker.CATEGORY_FETCH.equals(category) == false) {
                    // Only hits are charged. A trip after they are read, such as for the query in a profile, would leak them.
                    return null;
                }
                if (uncheckedBytes + bytes >= DECODED_CHUNK_BYTES) {
                    // Also checks what was charged without a check before, since the breaker checks its whole use
                    addAndRecordTrip(bytes);
                    uncheckedBytes = 0;
                } else {
                    circuitBreaker.addWithoutBreaking(bytes, label);
                    uncheckedBytes += bytes;
                }
                decodedBytes.addAndGet(bytes);
                return () -> decodedBytes.get() > 0;
            }
        };
    }

    /**
     * Releases what {@link #chargeDecoded} charged. Does nothing if it is already released or nothing was charged.
     */
    void releaseDecoded() {
        long bytes = decodedBytes.getAndSet(0L);
        if (bytes > 0L) {
            circuitBreaker.addWithoutBreaking(-bytes, label);
        }
    }

    private void addAndRecordTrip(long bytes) {
        try {
            circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, label);
        } catch (CircuitBreakingException e) {
            trip = e;
            throw e;
        }
    }

    /**
     * The bytes reserved so far, released or not. Once the response is read, this is the size it arrived with.
     */
    public long reservedTotal() {
        return reservedTotal.get();
    }

    /**
     * Reports a trip on this node to the search: one in {@link #reserve} or {@link #chargeDecoded}, which {@code e} carries wrapped in a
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
