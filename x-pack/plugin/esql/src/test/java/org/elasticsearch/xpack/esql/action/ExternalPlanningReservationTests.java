/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicLong;

public class ExternalPlanningReservationTests extends ESTestCase {

    /** Counts what reached the breaker, so a leak is visible as a total that never returns to zero. */
    private static final class CountingBreaker extends NoopCircuitBreaker {
        private final AtomicLong outstanding = new AtomicLong();
        private volatile Runnable onCharge;
        private final long cap;

        CountingBreaker() {
            this(Long.MAX_VALUE);
        }

        CountingBreaker(long cap) {
            super("test");
            this.cap = cap;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (outstanding.get() + bytes > cap) {
                throw new CircuitBreakingException("too big", Durability.TRANSIENT);
            }
            outstanding.addAndGet(bytes);
            Runnable hook = onCharge;
            if (hook != null) {
                onCharge = null;
                hook.run();
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            outstanding.addAndGet(bytes);
        }
    }

    public void testReservePageReturnsToPrePageOnRelease() {
        CountingBreaker breaker = new CountingBreaker();
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            long before = breaker.outstanding.get();
            Releasable page = run.reservePage(4096);
            assertEquals(before + 4096, breaker.outstanding.get());
            assertEquals(4096, run.held());
            page.close();
            assertEquals("page release returns the breaker to pre-page", before, breaker.outstanding.get());
            assertEquals(0, run.held());
            page.close();
            assertEquals("page release is idempotent", before, breaker.outstanding.get());
        }
        assertEquals(0, breaker.outstanding.get());
    }

    /**
     * Streamed STATS on a 2 GB heap: one page of split shells fits, two pages held at once do not.
     * Releasing page N before reserving page N+1 is what lets the query complete.
     */
    public void testStreamedPagesCompleteWhenEagerTwoPagesWouldTrip() {
        CountingBreaker breaker = new CountingBreaker(5000);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            expectThrows(CircuitBreakingException.class, () -> {
                run.reserve(3000);
                run.reserve(3000);
            });
        }
        CountingBreaker streamed = new CountingBreaker(5000);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(streamed)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            Releasable page1 = run.reservePage(3000);
            page1.close();
            Releasable page2 = run.reservePage(3000);
            page2.close();
            assertEquals(0, streamed.outstanding.get());
        }
    }

    public void testTwoLivePagesFitWhenCapCoversBoth() {
        CountingBreaker breaker = new CountingBreaker(7000);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            Releasable page1 = run.reservePage(3000);
            Releasable page2 = run.reservePage(3000);
            assertEquals("low-water overlap holds two pages", 6000, breaker.outstanding.get());
            page1.close();
            page2.close();
            assertEquals(0, breaker.outstanding.get());
        }
    }

    public void testTwoLivePagesTripWhenCapCoversOnlyOne() {
        CountingBreaker breaker = new CountingBreaker(5000);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            Releasable page1 = run.reservePage(3000);
            expectThrows(CircuitBreakingException.class, () -> run.reservePage(3000));
            page1.close();
            Releasable page2 = run.reservePage(3000);
            page2.close();
            assertEquals(0, breaker.outstanding.get());
        }
    }

    public void testEveryChargeIsReturnedOnClose() {
        CountingBreaker breaker = new CountingBreaker();
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        reservation.chargeQuery(4096);
        ExternalPlanningReservation.Run run = reservation.openRun();
        run.charge(8192);
        assertEquals(12288, breaker.outstanding.get());

        reservation.close();

        assertEquals("the breaker is back where it started", 0, breaker.outstanding.get());
    }

    /**
     * Closing refunds the held total and nothing closes twice, so a charge that arrives afterwards is never
     * released - it leaks for the node's lifetime. Reachable once a charge runs on a thread the query can outrun,
     * which split discovery's hop to esql_external_io is. Refusing is what keeps that a failed query rather than a
     * node that slowly stops accepting work.
     */
    public void testChargingAfterCloseIsRefusedRatherThanLeaked() {
        CountingBreaker breaker = new CountingBreaker();
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        run.charge(1024);
        reservation.close();
        assertEquals(0, breaker.outstanding.get());

        expectThrows(IllegalStateException.class, () -> reservation.chargeQuery(1024));
        expectThrows(IllegalStateException.class, () -> run.charge(1024));
        expectThrows(IllegalStateException.class, reservation::openRun);

        assertEquals("and nothing was admitted behind the refund", 0, breaker.outstanding.get());
    }

    /** A run closed on its own still refuses, without disturbing the query-scoped total. */
    public void testAClosedRunRefusesWhileTheQueryReservationStaysUsable() {
        CountingBreaker breaker = new CountingBreaker();
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            run.charge(2048);
            run.close();

            expectThrows(IllegalStateException.class, () -> run.charge(1));
            reservation.chargeQuery(512);
            assertEquals("only the query-scoped charge is still held", 512, breaker.outstanding.get());
        }
        assertEquals(0, breaker.outstanding.get());
    }

    /** A breaker that trips leaves the held total alone, so close refunds only what was admitted. */
    public void testATripLeavesTheHeldTotalUnchanged() {
        CircuitBreaker tripping = new NoopCircuitBreaker("test") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                throw new CircuitBreakingException("too big", Durability.TRANSIENT);
            }
        };
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(tripping);
        expectThrows(CircuitBreakingException.class, () -> reservation.chargeQuery(1024));
        assertEquals(0, reservation.queryHeld());
        reservation.close();
    }

    /**
     * The anti-leak guard under an interleaving, which is the only way it can fail. A charge reads the flag,
     * charges the breaker and adds to the held total; if the whole of close() runs between the read and the add,
     * the refund takes a total that does not include those bytes and nothing ever releases them - close() is
     * one-shot. They sit on the request breaker for the node's lifetime.
     * <p>
     * Forced here by a breaker that closes the reservation from inside the charge itself, which is the interleaving
     * without the flakiness of racing two threads.
     */
    public void testAChargeRacingCloseIsNeverLeft() {
        CountingBreaker breaker = new CountingBreaker();
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        breaker.onCharge = reservation::close;

        expectThrows(IllegalStateException.class, () -> reservation.chargeQuery(4096));

        assertEquals("the bytes went back rather than sitting on the breaker", 0, breaker.outstanding.get());
        assertEquals(0, reservation.queryHeld());
    }

    public void testAdoptIntoQueryKeepsReservationWithoutReAdmission() {
        CountingBreaker breaker = new CountingBreaker(2048);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            run.charge(2048);
            run.adoptIntoQuery();
            assertEquals(2048, breaker.outstanding.get());
            assertEquals(2048, reservation.queryHeld());
            run.close();
            assertEquals(2048, breaker.outstanding.get());
        }
        assertEquals(0, breaker.outstanding.get());
    }

    public void testPeakHeldCapturesTruePeakAcrossChargesAndRefunds() {
        CountingBreaker breaker = new CountingBreaker();
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker)) {
            reservation.chargeQuery(1000);
            ExternalPlanningReservation.Run run = reservation.openRun();
            Releasable page1 = run.reservePage(4000);
            Releasable page2 = run.reservePage(4000);
            assertEquals(9000, reservation.peakHeld());
            page1.close();
            Releasable page3 = run.reservePage(2000);
            assertEquals("later lower overlap must not overwrite higher prior peak", 9000, reservation.peakHeld());
            page2.close();
            page3.close();
            assertEquals(9000, reservation.peakHeld());
        }
        assertEquals(0, breaker.outstanding.get());
    }

}
