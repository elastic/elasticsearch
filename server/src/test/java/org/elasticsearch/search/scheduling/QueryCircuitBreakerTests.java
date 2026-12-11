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
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static org.hamcrest.Matchers.equalTo;

/**
 * Unit tests for {@link QueryCircuitBreaker} release ordering and zero-transition notification.
 */
public class QueryCircuitBreakerTests extends ESTestCase {

    /**
     * Forces two concurrent releases of the same query so releaser A pauses before applying its debit to
     * {@code totalMemory} while releaser B releases the remainder. Because {@code totalMemory} is debited before
     * {@code used} on negative updates, only the thread whose atomic decrement reaches 0 fires {@code onReleased},
     * and it observes {@code totalMemory.sum() == 0}.
     */
    public void testConcurrentReleaseToZeroObservesAllNodeDebits() throws Exception {
        CircuitBreaker parent = new NoopCircuitBreaker(CircuitBreaker.REQUEST);
        long total = 1_000L;
        long partA = 600L;
        long partB = 400L;

        CountDownLatch aInsideAdd = new CountDownLatch(1);
        CountDownLatch bDone = new CountDownLatch(1);
        AtomicInteger callbackCount = new AtomicInteger();
        AtomicLong sumAtCallback = new AtomicLong(-1L);

        LongAdder pausingAdder = new LongAdder() {
            @Override
            public void add(long x) {
                if (x == -partA) {
                    aInsideAdd.countDown();
                    try {
                        assertTrue(bDone.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                super.add(x);
            }
        };

        QueryCircuitBreaker qcb = new QueryCircuitBreaker(parent, pausingAdder, () -> {
            callbackCount.incrementAndGet();
            sumAtCallback.set(pausingAdder.sum());
        });
        qcb.addEstimateBytesAndMaybeBreak(total, "hold");

        Thread releaserA = new Thread(() -> qcb.addWithoutBreaking(-partA), "qcb-releaser-a");
        Thread releaserB = new Thread(() -> {
            try {
                assertTrue(aInsideAdd.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            qcb.addWithoutBreaking(-partB);
            bDone.countDown();
        }, "qcb-releaser-b");

        releaserA.start();
        releaserB.start();
        releaserA.join(10_000);
        releaserB.join(10_000);
        assertFalse(releaserA.isAlive());
        assertFalse(releaserB.isAlive());

        assertThat(callbackCount.get(), equalTo(1));
        assertThat("onReleased must observe all concurrent node-memory debits", sumAtCallback.get(), equalTo(0L));
        assertThat(qcb.usedBytes(), equalTo(0L));
        assertThat(pausingAdder.sum(), equalTo(0L));
    }
}
