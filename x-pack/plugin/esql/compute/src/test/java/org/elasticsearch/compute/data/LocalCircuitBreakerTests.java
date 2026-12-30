/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.spill.CreditBreaker;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

public class LocalCircuitBreakerTests extends ESTestCase {

    static class TrackingCircuitBreaker implements CircuitBreaker {
        private final CircuitBreaker breaker;
        private final AtomicInteger called = new AtomicInteger();

        TrackingCircuitBreaker(CircuitBreaker breaker) {
            this.breaker = breaker;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {

        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            called.incrementAndGet();
            breaker.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            called.incrementAndGet();
            breaker.addWithoutBreaking(bytes);
        }

        @Override
        public long getUsed() {
            return breaker.getUsed();
        }

        @Override
        public long getLimit() {
            return breaker.getLimit();
        }

        @Override
        public double getOverhead() {
            return breaker.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return breaker.getTrippedCount();
        }

        @Override
        public String getName() {
            return breaker.getName();
        }

        @Override
        public Durability getDurability() {
            return breaker.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            breaker.setLimitAndOverhead(limit, overhead);
        }

        int callTimes() {
            return called.get();
        }
    }

    private TrackingCircuitBreaker newTestBreaker(long limit) {
        var bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofBytes(limit)).withCircuitBreaking();
        return new TrackingCircuitBreaker(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
    }

    public void testBasic() {
        TrackingCircuitBreaker breaker = newTestBreaker(120);
        LocalCircuitBreaker localBreaker = new LocalCircuitBreaker(breaker, 30, 50);
        verifyBreaker(localBreaker, breaker);
        localBreaker.close();
        assertThat(breaker.getUsed(), equalTo(30L));
    }

    public void testServiceBasic() {
        TrackingCircuitBreaker trackingBreaker = newTestBreaker(120);
        CircuitBreakerService trackingService = new CircuitBreakerService() {
            @Override
            public CircuitBreaker getBreaker(String name) {
                return trackingBreaker;
            }

            @Override
            public AllCircuitBreakerStats stats() {
                throw new UnsupportedOperationException();
            }

            @Override
            public CircuitBreakerStats stats(String name) {
                throw new UnsupportedOperationException();
            }
        };

        LocalCircuitBreaker.SingletonService service = new LocalCircuitBreaker.SingletonService(trackingService, 30, 50);
        LocalCircuitBreaker localBreaker = (LocalCircuitBreaker) service.getBreaker("foo");
        verifyBreaker(localBreaker, trackingBreaker);
        service.close();
        assertThat(trackingBreaker.getUsed(), equalTo(30L));
    }

    /**
     * Bytes handed over to the breaker the local one charges are counted there already: its usage does not move, it is
     * not even called, and the local reserve takes none of them. The bytes go back through the parent.
     */
    public void testHandOverToTheParentMovesNothing() {
        TrackingCircuitBreaker parent = newTestBreaker(1000);
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent, 30, 50);
        local.addEstimateBytesAndMaybeBreak(100, "test");
        assertThat(parent.getUsed(), equalTo(130L));
        int calls = parent.callTimes();
        local.handOver(100, "test", parent, "test");
        assertThat("the parent counts them already", parent.getUsed(), equalTo(130L));
        assertThat("the reserve takes none of them", local.getReservedBytes(), equalTo(30L));
        assertThat("the parent is not asked", parent.callTimes(), equalTo(calls));
        parent.addWithoutBreaking(-100);
        local.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * The same through a breaker between the two that keeps the parent's account, as a driver's credit breaker does.
     */
    public void testHandOverToABreakerThatSharesTheParentsAccount() {
        TrackingCircuitBreaker query = newTestBreaker(1000);
        CreditBreaker credit = new CreditBreaker(query);
        LocalCircuitBreaker local = new LocalCircuitBreaker(credit, 30, 50);
        local.addEstimateBytesAndMaybeBreak(100, "test");
        assertThat(query.getUsed(), equalTo(130L));
        int calls = query.callTimes();
        local.handOver(100, "test", query, "test");
        assertThat(query.getUsed(), equalTo(130L));
        assertThat(local.getReservedBytes(), equalTo(30L));
        assertThat(query.callTimes(), equalTo(calls));
        query.addWithoutBreaking(-100);
        local.close();
        credit.close();
        assertThat(query.getUsed(), equalTo(0L));
    }

    /**
     * A breaker that keeps an account of its own gets the bytes added, and the local breaker releases them as it
     * releases any: into its reserve first.
     */
    public void testHandOverToAnotherBreakerReleasesHere() {
        TrackingCircuitBreaker parent = newTestBreaker(1000);
        TrackingCircuitBreaker other = newTestBreaker(1000);
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent, 30, 50);
        local.addEstimateBytesAndMaybeBreak(100, "test");
        local.handOver(100, "test", other, "test");
        assertThat(other.getUsed(), equalTo(100L));
        assertThat("the reserve fills to its maximum", local.getReservedBytes(), equalTo(50L));
        assertThat(parent.getUsed(), equalTo(50L));
        other.addWithoutBreaking(-100);
        local.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    private static void verifyBreaker(LocalCircuitBreaker localBreaker, TrackingCircuitBreaker trackingBreaker) {
        localBreaker.addEstimateBytesAndMaybeBreak(20, "test");
        assertThat(localBreaker.getReservedBytes(), equalTo(30L));
        assertThat(trackingBreaker.callTimes(), equalTo(1));
        assertThat(trackingBreaker.getUsed(), equalTo(50L));
        localBreaker.addWithoutBreaking(-5);
        assertThat(trackingBreaker.getUsed(), equalTo(50L));
        assertThat(localBreaker.getReservedBytes(), equalTo(35L));
        localBreaker.addEstimateBytesAndMaybeBreak(25, "test");
        assertThat(trackingBreaker.getUsed(), equalTo(50L));
        assertThat(trackingBreaker.callTimes(), equalTo(1));
        assertThat(localBreaker.getReservedBytes(), equalTo(10L));
        var error = expectThrows(CircuitBreakingException.class, () -> localBreaker.addEstimateBytesAndMaybeBreak(60, "test"));
        assertThat(error.getBytesWanted(), equalTo(80L));
        assertThat(trackingBreaker.callTimes(), equalTo(2));
        localBreaker.addEstimateBytesAndMaybeBreak(30, "test");
        assertThat(trackingBreaker.getUsed(), equalTo(100L));
        assertThat(localBreaker.getReservedBytes(), equalTo(30L));
        assertThat(trackingBreaker.callTimes(), equalTo(3));
        localBreaker.addWithoutBreaking(-40L);
        assertThat(trackingBreaker.getUsed(), equalTo(80L));
        assertThat(localBreaker.getReservedBytes(), equalTo(50L));
        assertThat(trackingBreaker.callTimes(), equalTo(4));
    }

}
