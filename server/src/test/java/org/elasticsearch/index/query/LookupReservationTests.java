/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;

import static org.hamcrest.Matchers.equalTo;

public class LookupReservationTests extends ESTestCase {

    public void testChargeIsKeptWhileHeld() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        LookupReservation reservation = new LookupReservation(breaker);
        long first = randomLongBetween(1, 1000);
        long second = randomLongBetween(1, 1000);

        Releasable hold = reservation.hold();
        reservation.reserve(first);
        assertThat(breaker.getUsed(), equalTo(first));
        reservation.reserve(second);
        assertThat(breaker.getUsed(), equalTo(first + second));

        hold.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        // closing a hold again releases nothing more
        hold.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A rewrite holds the reservation while it runs, and the request that runs the rewritten query holds it for longer. The charge is
     * kept until both are done.
     */
    public void testChargeIsReleasedByTheLastHold() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        LookupReservation reservation = new LookupReservation(breaker);
        long bytes = randomLongBetween(1, 1000);

        List<Releasable> holds = new ArrayList<>();
        for (int i = between(2, 5); i > 0; i--) {
            holds.add(reservation.hold());
        }
        reservation.reserve(bytes);
        while (holds.size() > 1) {
            holds.remove(between(0, holds.size() - 1)).close();
            assertThat(breaker.getUsed(), equalTo(bytes));
        }
        holds.get(0).close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A lookup that completes once its rewrite has failed has its values dropped, and by then nothing holds the reservation that would
     * release a charge for them.
     */
    public void testNothingIsChargedUnlessHeld() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        LookupReservation reservation = new LookupReservation(breaker);

        reservation.reserve(randomLongBetween(1, 1000));
        assertThat(breaker.getUsed(), equalTo(0L));

        reservation.hold().close();
        reservation.reserve(randomLongBetween(1, 1000));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testHeldAgainAfterRelease() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        LookupReservation reservation = new LookupReservation(breaker);
        for (int i = between(2, 5); i > 0; i--) {
            long bytes = randomLongBetween(1, 1000);
            try (Releasable ignored = reservation.hold()) {
                reservation.reserve(bytes);
                assertThat(breaker.getUsed(), equalTo(bytes));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testValuesOverTheLimitAreNotCharged() {
        long limit = randomLongBetween(100, 1000);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(limit));
        LookupReservation reservation = new LookupReservation(breaker);
        long fits = randomLongBetween(1, limit);

        Releasable hold = reservation.hold();
        reservation.reserve(fits);
        expectThrows(CircuitBreakingException.class, () -> reservation.reserve(limit - fits + 1));
        assertThat("only the values that fit are charged", breaker.getUsed(), equalTo(fits));

        hold.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A copy of the values in a message stays charged until the last hold is closed, unless the caller charges its messages while it
     * sends them. Then the copies charge nothing, and the values stay charged.
     */
    public void testCopiesAreLeftToACallerThatChargesWhenSent() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        LookupReservation reservation = new LookupReservation(breaker);
        long values = randomLongBetween(1, 1000);
        long copy = randomLongBetween(1, 1000);

        Releasable hold = reservation.hold();
        assertFalse("no lookup has reserved values", new LookupReservation(breaker).chargeCopiesWhenSent());
        reservation.reserve(values);
        reservation.reserveCopy(copy);
        assertThat(breaker.getUsed(), equalTo(values + copy));

        assertTrue(reservation.chargeCopiesWhenSent());
        reservation.reserveCopy(copy);
        assertThat("the copy is not charged", breaker.getUsed(), equalTo(values + copy));
        reservation.reserve(values);
        assertThat("values still are", breaker.getUsed(), equalTo(2 * values + copy));

        hold.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testConcurrentLookupsAndHolds() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        LookupReservation reservation = new LookupReservation(breaker);
        int threads = between(2, 8);
        CyclicBarrier start = new CyclicBarrier(threads);
        runInParallel(threads, i -> {
            safeAwait(start);
            for (int round = 0; round < 100; round++) {
                try (Releasable ignored = reservation.hold()) {
                    reservation.reserve(randomLongBetween(1, 1000));
                }
                // with or without a hold of another thread
                reservation.reserve(randomLongBetween(1, 1000));
            }
        });
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
