/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.engine;

import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class ReadAheadBudgetTests extends ESTestCase {

    public void testZeroLimitTurnsReadAheadOff() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        var budget = new ReadAheadBudget(0, breaker);
        assertFalse(budget.isEnabled());
        assertFalse(budget.tryReserve(1));
        assertThat(breaker.peakUsed, equalTo(0L));
    }

    public void testNothingOverTheLimitIsReserved() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        var budget = new ReadAheadBudget(100, breaker);
        assertTrue(budget.isEnabled());
        assertTrue(budget.tryReserve(60));
        assertFalse("a single reservation must not pass the limit", budget.tryReserve(41));
        assertTrue(budget.tryReserve(40));
        assertThat(breaker.getUsed(), equalTo(100L));
    }

    public void testLimitAppliesToEveryWindowAfterRelease() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        var budget = new ReadAheadBudget(100, breaker);
        assertTrue(budget.tryReserve(100));
        budget.releaseReadAhead();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue(budget.tryReserve(100));
    }

    public void testLackOfBreakerHeadroomIsNotATrip() {
        var breaker = new CountingBreaker(50);
        var budget = new ReadAheadBudget(1_000, breaker);
        assertTrue(budget.tryReserve(50));
        assertFalse(budget.tryReserve(1));
        assertThat(breaker.trips, equalTo(0));
    }

    public void testBreakerOverheadIsIncludedInTheHeadroom() {
        var breaker = new CountingBreaker(100);
        breaker.overhead = 2.0;
        var budget = new ReadAheadBudget(1_000, breaker);
        assertTrue(budget.tryReserve(50));
        assertFalse(budget.tryReserve(1));
        assertThat(breaker.trips, equalTo(0));
    }

    public void testParentRefusalStopsTheReadAhead() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        breaker.parentLimit = 50;
        var budget = new ReadAheadBudget(1_000, breaker);
        assertTrue(budget.tryReserve(50));
        assertFalse(budget.tryReserve(1));
        assertThat(breaker.trips, equalTo(1));
        assertThat("a refused reservation must not be kept", breaker.getUsed(), equalTo(50L));
    }

    public void testWindowBytesAreCountedButNeverRefused() {
        var breaker = new CountingBreaker(10);
        var budget = new ReadAheadBudget(1_000, breaker);
        budget.reserveWindow(1_000);
        assertThat(breaker.getUsed(), equalTo(1_000L));
        assertThat(breaker.trips, equalTo(0));
        assertFalse("the window leaves no headroom", budget.tryReserve(1));
    }

    public void testGrowingTheWindowReplacesTheEarlierReservation() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        var budget = new ReadAheadBudget(1_000, breaker);
        budget.reserveWindow(100);
        budget.reserveWindow(300);
        assertThat(breaker.getUsed(), equalTo(300L));
    }

    public void testReleaseGivesBackEverything() {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        var budget = new ReadAheadBudget(1_000, breaker);
        budget.reserveWindow(300);
        assertTrue(budget.tryReserve(200));
        budget.release();
        assertThat(breaker.getUsed(), equalTo(0L));
        budget.release();
        assertThat("release must be idempotent", breaker.getUsed(), equalTo(0L));
    }
}
