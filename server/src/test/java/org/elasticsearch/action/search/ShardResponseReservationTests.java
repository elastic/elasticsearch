/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportResponseHandler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class ShardResponseReservationTests extends ESTestCase {

    /** Limit of the breaker that a response trips in the tests of the routes that reserve for it. */
    static final ByteSizeValue TRIPPING_LIMIT = ByteSizeValue.ofBytes(100);

    private static final int OVER_LIMIT_BYTES = 1000;

    /**
     * Does what the transport does when a piece of the response trips a breaker of {@link #TRIPPING_LIMIT}. The reservation records the
     * trip, and the handler reports it and fails the listener.
     *
     * @return the trip
     */
    static CircuitBreakingException tripWhileArriving(ShardResponseReservation reservation, ActionListener<?> listener) {
        CircuitBreakingException trip = expectThrows(CircuitBreakingException.class, () -> reservation.reserve(OVER_LIMIT_BYTES));
        RemoteTransportException failure = new RemoteTransportException("rejected", trip);
        assertTrue(reservation.reportTrip(failure));
        listener.onFailure(failure);
        return trip;
    }

    /**
     * Same as {@link #tripWhileArriving(ShardResponseReservation, ActionListener)}, through the handler the response is for.
     */
    static CircuitBreakingException tripWhileArriving(TransportResponseHandler<?> handler) {
        CircuitBreakingException trip = expectThrows(CircuitBreakingException.class, () -> handler.reserveResponseBytes(OVER_LIMIT_BYTES));
        handler.handleException(new RemoteTransportException("rejected", trip));
        return trip;
    }

    public void testReservesEachPieceUntilReleased() {
        CircuitBreaker breaker = newLimitedBreaker(TRIPPING_LIMIT);
        List<Exception> trips = new ArrayList<>();
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, trips::add);

        Releasable first = reservation.reserve(40);
        Releasable second = reservation.reserve(60);
        assertThat(breaker.getUsed(), equalTo(100L));
        Releasables.close(first, second);
        assertThat(breaker.getUsed(), equalTo(0L));

        assertFalse(reservation.reportTrip(new RemoteTransportException("remote failed", new ElasticsearchException("boom"))));
        assertThat(trips, empty());
    }

    public void testReportsTripToTheSearch() {
        CircuitBreaker breaker = newLimitedBreaker(TRIPPING_LIMIT);
        List<Exception> trips = new ArrayList<>();
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, trips::add);

        Releasable first = reservation.reserve(60);
        CircuitBreakingException trip = expectThrows(CircuitBreakingException.class, () -> reservation.reserve(60));
        // What arrived before the trip stays reserved until the transport drops the response
        assertThat(breaker.getUsed(), equalTo(60L));
        first.close();
        assertThat(breaker.getUsed(), equalTo(0L));

        // Reported only once the handler gets the failure, after the transport is done with the response
        assertThat(trips, empty());
        assertTrue(reservation.reportTrip(new RemoteTransportException("rejected", trip)));
        assertThat(trips, contains(sameInstance(trip)));
    }

    /**
     * A trip on this node while the request is written is reported to the search as well, while the same trip on the other node, or a
     * request that could not be sent for another reason, is not.
     */
    public void testReportsTripWhileTheRequestIsWritten() {
        CircuitBreaker breaker = newLimitedBreaker(TRIPPING_LIMIT);
        List<Exception> trips = new ArrayList<>();
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, trips::add);
        CircuitBreakingException trip = new CircuitBreakingException("no room for the request", CircuitBreaker.Durability.TRANSIENT);

        assertFalse(reservation.reportTrip(new RemoteTransportException("rejected by the other node", trip)));
        assertFalse(reservation.reportTrip(new SendRequestTransportException(null, "action", new ElasticsearchException("boom"))));
        assertThat(trips, empty());

        assertTrue(reservation.reportTrip(new SendRequestTransportException(null, "action", trip)));
        assertThat(trips, contains(sameInstance(trip)));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testReservedTotalCountsOnlyWhatWasReserved() {
        CircuitBreaker breaker = newLimitedBreaker(TRIPPING_LIMIT);
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, e -> {});

        Releasable first = reservation.reserve(60);
        expectThrows(CircuitBreakingException.class, () -> reservation.reserve(60));
        assertThat(reservation.reservedTotal(), equalTo(60L));
        // Released pieces still count, since the total is the size the response arrived with
        first.close();
        assertThat(reservation.reservedTotal(), equalTo(60L));
    }

    /**
     * Objects read from the response stay charged until they are released, and don't count towards the size it arrived with. The breaker is
     * checked once per chunk, and a trip there is reported like one on arrival.
     */
    public void testChargesDecodedBytesUntilReleased() throws IOException {
        long chunk = ShardResponseReservation.DECODED_CHUNK_BYTES;
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(chunk));
        List<Exception> trips = new ArrayList<>();
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, ShardResponseReservation.BREAKER_LABEL, trips::add);
        try (Releasable arrived = reservation.reserve(60); StreamInput in = reservation.chargeDecoded(StreamInput.wrap(new byte[0]))) {
            assertNotNull(in.chargeDecodedBytes(chunk - 1, ChildMemoryCircuitBreaker.CATEGORY_FETCH));
            assertThat("over the limit, but not checked yet", breaker.getUsed(), equalTo(60 + chunk - 1));
            CircuitBreakingException trip = expectThrows(
                CircuitBreakingException.class,
                () -> in.chargeDecodedBytes(1, ChildMemoryCircuitBreaker.CATEGORY_FETCH)
            );
            assertThat("the charge that tripped is not held", breaker.getUsed(), equalTo(60 + chunk - 1));
            assertThat(reservation.reservedTotal(), equalTo(60L));

            reservation.releaseDecoded();
            assertThat(breaker.getUsed(), equalTo(60L));
            reservation.releaseDecoded();
            assertThat(breaker.getUsed(), equalTo(60L));
            assertTrue(reservation.reportTrip(new RemoteTransportException("rejected", trip)));
            assertThat(trips, contains(sameInstance(trip)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testChargesDecodedBytesUnderItsOwnLabel() throws IOException {
        var breaker = new SearchResponseMergerTests.LabelRecordingBreaker();
        ShardResponseReservation reservation = new ShardResponseReservation(breaker, "label", e -> {});
        try (StreamInput in = reservation.chargeDecoded(StreamInput.wrap(new byte[0]))) {
            in.chargeDecodedBytes(ShardResponseReservation.DECODED_CHUNK_BYTES - 1, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
            // Reaches a chunk, so it is checked
            in.chargeDecodedBytes(1, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
            // Not checked, since the count restarted
            BooleanSupplier held = in.chargeDecodedBytes(1, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
            assertThat(breaker.charged, contains("label"));

            assertTrue(held.getAsBoolean());
            reservation.releaseDecoded();
            assertFalse(held.getAsBoolean());
            // The two charges that were not checked, then the release
            assertThat(breaker.released, contains("label", "label", "label"));
        }
    }
}
