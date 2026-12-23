/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.job.retention;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

public class TimeBudgetedDataRemoverTests extends ESTestCase {

    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.EPOCH);
    private final Clock clock = new Clock() {
        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    };

    /** Advances the clock by 2 time units on every job, so a budget of 1 unit is spent after the first job. */
    private MlDataRemover delegateWithJobs(int jobs, int[] processed) {
        return (requestsPerSecond, listener, isTimedOutSupplier) -> {
            for (int i = 0; i < jobs; i++) {
                if (isTimedOutSupplier.getAsBoolean()) {
                    listener.onResponse(false);
                    return;
                }
                processed[0]++;
                now.updateAndGet(t -> t.plusSeconds(2));
            }
            listener.onResponse(true);
        };
    }

    public void testSpentBudgetShouldStopDelegateAndLetChainContinue() {
        int[] processed = new int[1];
        var remover = new TimeBudgetedDataRemover(delegateWithJobs(3, processed), clock, Duration.ofSeconds(1));
        var listener = new PlainActionFuture<Boolean>();

        remover.remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(1, processed[0]);
    }

    public void testOverallTimeoutShouldStopChain() {
        int[] processed = new int[1];
        var remover = new TimeBudgetedDataRemover(delegateWithJobs(3, processed), clock, Duration.ofHours(1));
        var listener = new PlainActionFuture<Boolean>();
        BooleanSupplier timedOut = () -> processed[0] >= 2;

        remover.remove(1.0f, listener, timedOut);

        assertFalse(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(2, processed[0]);
    }

    public void testBudgetNotSpentShouldProcessAllJobs() {
        int[] processed = new int[1];
        var remover = new TimeBudgetedDataRemover(delegateWithJobs(3, processed), clock, Duration.ofHours(1));
        var listener = new PlainActionFuture<Boolean>();

        remover.remove(1.0f, listener, () -> false);

        assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(3, processed[0]);
    }

    public void testDelegateFailureShouldPropagate() {
        var failure = new IllegalStateException("failed");
        MlDataRemover failing = (rps, l, timedOut) -> l.onFailure(failure);
        var remover = new TimeBudgetedDataRemover(failing, clock, Duration.ofHours(1));
        var listener = new PlainActionFuture<Boolean>();

        remover.remove(1.0f, ActionListener.wrap(listener::onResponse, listener::onFailure), () -> false);

        assertSame(failure, expectThrows(IllegalStateException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT)));
    }
}
