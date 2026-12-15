/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class ConcurrentReservingCircuitBreakerTests extends ESTestCase {

    public void testServesFromReserve() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(100, "test");
        assertThat(parent.getUsed(), equalTo(1100L));
        breaker.addEstimateBytesAndMaybeBreak(900, "test");
        assertThat(parent.getUsed(), equalTo(1100L));
        // 100 left in the reserve: 101 returns it, then charges itself plus a chunk
        breaker.addEstimateBytesAndMaybeBreak(101, "test");
        assertThat(parent.getUsed(), equalTo(2101L));
        assertThat(breaker.reservedBytes(), equalTo(1000L));
        // release directly on the parent: only the total matters, not which breaker the bytes are returned through
        parent.addWithoutBreaking(-1101);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * The {@link BytesRefArray} behind a bytes ref vector built on a producer factory allocates through
     * {@link BigArrays}, which must charge the reserve too rather than the shared breaker on every page.
     */
    public void testProducerFactoryBigArraysChargeReserve() {
        CountingBreaker shared = new CountingBreaker(ByteSizeValue.ofMb(100));
        BigArrays bigArrays = new BigArrays(null, new SingleBreakerService(shared), CircuitBreaker.REQUEST).withCircuitBreaking();
        BlockFactory root = BlockFactory.builder(bigArrays).breaker(shared).build();
        ConcurrentReservingCircuitBreaker producerBreaker = new ConcurrentReservingCircuitBreaker(shared, ByteSizeValue.ofMb(1).getBytes());
        BlockFactory producerFactory = root.newProducerFactory(producerBreaker);

        // ~400kb across many BytesRefArray pages, so well inside one 1mb chunk
        BytesRef value = new BytesRef(new byte[100]);
        BytesRefVector vector;
        try (BytesRefVector.Builder builder = producerFactory.newBytesRefVectorBuilder(16)) {
            for (int i = 0; i < 4000; i++) {
                builder.appendBytesRef(value);
            }
            vector = builder.build();
        }
        assertThat(shared.charges.get(), equalTo(1));
        assertThat(shared.getUsed() - producerBreaker.reservedBytes(), greaterThan(400_000L));

        vector.close();
        assertThat(shared.getUsed(), equalTo(producerBreaker.reservedBytes()));
        producerBreaker.close();
        assertThat(shared.getUsed(), equalTo(0L));
    }

    public void testChunkFromSizeSettings() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        Settings settings = Settings.builder().put(BlockFactory.LOCAL_BREAKER_OVER_RESERVED_SIZE_SETTING, "4kb").build();
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(
            parent,
            new LocalCircuitBreaker.SizeSettings(settings)
        );
        breaker.addEstimateBytesAndMaybeBreak(1, "test");
        assertThat(parent.getUsed(), equalTo(4097L));
        breaker.addWithoutBreaking(-1);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testChunkCappedByMaxOverReserved() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(
            parent,
            new LocalCircuitBreaker.SizeSettings(8192, 4096)
        );
        breaker.addEstimateBytesAndMaybeBreak(1, "test");
        assertThat(parent.getUsed(), equalTo(4097L));
        breaker.addWithoutBreaking(-1);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testReleaseTrimsWithHysteresis() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        parent.addEstimateBytesAndMaybeBreak(10_000, "elsewhere");
        // up to 2 x chunk stays in the reserve
        breaker.addWithoutBreaking(-2000);
        assertThat(breaker.reservedBytes(), equalTo(2000L));
        assertThat(parent.getUsed(), equalTo(10_000L));
        // past 2 x chunk, it is trimmed back down to chunk
        breaker.addWithoutBreaking(-1);
        assertThat(breaker.reservedBytes(), equalTo(1000L));
        assertThat(parent.getUsed(), equalTo(8999L));
        // a large release is trimmed in one step
        breaker.addWithoutBreaking(-7999);
        assertThat(breaker.reservedBytes(), equalTo(1000L));
        assertThat(parent.getUsed(), equalTo(1000L));
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testChargeReleaseCycleStaysLocal() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(1000, "test");
        long used = parent.getUsed();
        for (int i = 0; i < 100; i++) {
            breaker.addWithoutBreaking(-1000);
            breaker.addEstimateBytesAndMaybeBreak(1000, "test");
            assertThat(parent.getUsed(), equalTo(used));
        }
        breaker.addWithoutBreaking(-1000);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testTripLeavesNothingCharged() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofBytes(1500));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        expectThrows(CircuitBreakingException.class, () -> breaker.addEstimateBytesAndMaybeBreak(600, "test"));
        assertThat(parent.getUsed(), equalTo(0L));
        assertThat(breaker.reservedBytes(), equalTo(0L));
        breaker.close();
    }

    /**
     * A charge larger than the reserve uses the reserve for part of it, so it fits as long as the reserve and the
     * rest of the headroom together cover it.
     */
    public void testChargeLargerThanReserveUsesReserveNearLimit() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofBytes(2000));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(1000, "test");
        breaker.addWithoutBreaking(-1000);
        assertThat(breaker.reservedBytes(), equalTo(1000L));
        assertThat(parent.getUsed(), equalTo(1000L));

        // 1000 from the reserve plus 500 more fits the 2000 limit
        breaker.addEstimateBytesAndMaybeBreak(1500, "test");
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(1500L));

        breaker.addWithoutBreaking(-1500);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * A charge larger than the reserve hands the wrapped breaker its full size, so the parent checks behind it (such
     * as real memory, which adds the estimate to the current heap) see the whole allocation, not just the part the
     * reserve doesn't cover.
     */
    public void testChargeLargerThanReservePassesFullEstimate() {
        RecordingBreaker parent = new RecordingBreaker(ByteSizeValue.ofBytes(2000));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(1000, "test");
        breaker.addWithoutBreaking(-1000);
        assertThat(breaker.reservedBytes(), equalTo(1000L));

        breaker.addEstimateBytesAndMaybeBreak(1500, "test");
        assertThat(parent.lastEstimate, equalTo(1500L));
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(1500L));

        breaker.addWithoutBreaking(-1500);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * A trip leaves the part taken from the reserve with the wrapped breaker, which only frees headroom.
     */
    public void testTripLeavesTakenReserveReturned() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofBytes(2000));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(1000, "test");
        breaker.addWithoutBreaking(-1000);
        assertThat(breaker.reservedBytes(), equalTo(1000L));

        expectThrows(CircuitBreakingException.class, () -> breaker.addEstimateBytesAndMaybeBreak(2500, "test"));
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(0L));

        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * The wrapped breaker trips on its usage times its overhead, so the refill's headroom must account for the
     * overhead or it would trip a charge that fits.
     */
    public void testTaperAccountsForOverhead() {
        long limit = ByteSizeValue.ofMb(10).getBytes();
        OverheadBreaker parent = new OverheadBreaker(limit, 2.0);
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, ByteSizeValue.ofKb(512).getBytes());
        long headroom = ByteSizeValue.ofKb(100).getBytes();
        long elsewhere = limit / 2 - headroom;
        parent.addEstimateBytesAndMaybeBreak(elsewhere, "elsewhere");

        // fits: (elsewhere + headroom / 2) * 2 < limit. A refill sized from the raw limit would trip it.
        breaker.addEstimateBytesAndMaybeBreak(headroom / 2, "test");
        assertThat(parent.getUsed(), equalTo(elsewhere + headroom / 2));
        assertThat(breaker.reservedBytes(), equalTo(0L));

        breaker.addWithoutBreaking(-headroom / 2);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(elsewhere));
        parent.addWithoutBreaking(-elsewhere);
    }

    public void testTaperRefillsAFractionOfHeadroom() {
        LimitReportingBreaker parent = new LimitReportingBreaker(ByteSizeValue.ofMb(10));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, ByteSizeValue.ofMb(1).getBytes());
        breaker.addEstimateBytesAndMaybeBreak(1024, "test");
        long expectedRefill = (ByteSizeValue.ofMb(10).getBytes() - 1024) >> 6;
        assertThat(breaker.reservedBytes(), equalTo(expectedRefill));
        assertThat(parent.getUsed(), equalTo(1024 + expectedRefill));
        breaker.addWithoutBreaking(-1024);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testTaperChargesExactNearLimit() {
        long limit = ByteSizeValue.ofMb(10).getBytes();
        LimitReportingBreaker parent = new LimitReportingBreaker(ByteSizeValue.ofBytes(limit));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, ByteSizeValue.ofKb(512).getBytes());
        long headroom = ByteSizeValue.ofKb(100).getBytes();
        parent.addEstimateBytesAndMaybeBreak(limit - headroom, "elsewhere");

        breaker.addEstimateBytesAndMaybeBreak(headroom / 2, "test");
        assertThat("charged exactly", parent.getUsed(), equalTo(limit - headroom / 2));
        assertThat(breaker.reservedBytes(), equalTo(0L));

        // exactly the rest of the headroom still fits: the reserve must not trip it early
        breaker.addEstimateBytesAndMaybeBreak(headroom / 2, "test");
        assertThat(parent.getUsed(), equalTo(limit));
        assertThat(breaker.reservedBytes(), equalTo(0L));

        expectThrows(CircuitBreakingException.class, () -> breaker.addEstimateBytesAndMaybeBreak(1, "test"));
        assertThat(parent.getUsed(), equalTo(limit));

        breaker.addWithoutBreaking(-headroom);
        parent.addWithoutBreaking(-(limit - headroom));
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testChargeOfAtLeastAChunkSkipsRefill() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        long bytes = randomLongBetween(1000, 100_000);
        breaker.addEstimateBytesAndMaybeBreak(bytes, "test");
        assertThat(parent.getUsed(), equalTo(bytes));
        assertThat(breaker.reservedBytes(), equalTo(0L));
        // its release refills the reserve, trimmed to a chunk
        breaker.addWithoutBreaking(-bytes);
        assertThat(breaker.reservedBytes(), lessThanOrEqualTo(2000L));
        assertThat(parent.getUsed(), equalTo(breaker.reservedBytes()));
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testNegativeEstimateRefillsReserve() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(1500, "test");
        assertThat(parent.getUsed(), equalTo(1500L));
        breaker.addEstimateBytesAndMaybeBreak(-1500, "test");
        assertThat(breaker.reservedBytes(), equalTo(1500L));
        assertThat(parent.getUsed(), equalTo(1500L));
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * A charge that fits in the wrapped breaker's headroom never trips because of the refill on top of it. This is
     * only about the wrapped breaker's own limit; parent checks behind it are not modelled here.
     */
    public void testNeverTripsAChargeThatFitsTheWrappedLimit() {
        long limit = randomLongBetween(1, ByteSizeValue.ofMb(64).getBytes());
        LimitReportingBreaker parent = new LimitReportingBreaker(ByteSizeValue.ofBytes(limit));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, randomLongBetween(0, limit));
        long elsewhere = randomLongBetween(0, limit - 1);
        parent.addEstimateBytesAndMaybeBreak(elsewhere, "elsewhere");
        long bytes = randomLongBetween(1, limit - elsewhere);
        breaker.addEstimateBytesAndMaybeBreak(bytes, "test");
        assertThat(parent.getUsed(), lessThanOrEqualTo(limit));
        breaker.addWithoutBreaking(-bytes);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(elsewhere));
        parent.addWithoutBreaking(-elsewhere);
    }

    public void testPositiveAddWithoutBreakingConsumesReserve() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(100, "test");
        assertThat(parent.getUsed(), equalTo(1100L));
        breaker.addWithoutBreaking(500);
        assertThat(breaker.reservedBytes(), equalTo(500L));
        assertThat(parent.getUsed(), equalTo(1100L));
        // not covered by the reserve: passes through and leaves the reserve alone
        breaker.addWithoutBreaking(501);
        assertThat(breaker.reservedBytes(), equalTo(500L));
        assertThat(parent.getUsed(), equalTo(1601L));
        breaker.addWithoutBreaking(-1101);
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testAfterClosePassesThrough() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(100, "test");
        breaker.close();
        assertThat(parent.getUsed(), equalTo(100L));
        breaker.addEstimateBytesAndMaybeBreak(50, "test");
        assertThat(parent.getUsed(), equalTo(150L));
        breaker.addWithoutBreaking(25);
        assertThat(parent.getUsed(), equalTo(175L));
        breaker.addWithoutBreaking(-175);
        assertThat(parent.getUsed(), equalTo(0L));
        assertThat(breaker.reservedBytes(), equalTo(0L));
    }

    public void testReleaseAfterClose() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        breaker.addEstimateBytesAndMaybeBreak(300, "test");
        breaker.close();
        assertThat(parent.getUsed(), equalTo(300L));
        breaker.addWithoutBreaking(-300);
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(0L));
        // closing again is a no-op
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testRejectsLocalCircuitBreaker() {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofMb(100));
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent, 1000, 1000);
        expectThrows(IllegalArgumentException.class, () -> new ConcurrentReservingCircuitBreaker(local, 1000));
        local.close();
    }

    /**
     * The production wrapped breaker is the query's {@link QueryScheduler.QueryPart#breaker()}, and its big arrays come
     * from {@link QueryScheduler.QueryPart#bigArrays}. {@link ConcurrentReservingCircuitBreaker#bigArrays} only reroutes
     * when their request breaker is the very breaker it wraps, so check that this wiring really reroutes.
     */
    public void testBigArraysRerouteWithQueryBreaker() {
        CircuitBreaker request = newLimitedBreaker(ByteSizeValue.ofMb(100));
        QueryScheduler scheduler = new QueryScheduler(System::nanoTime, request);
        QueryScheduler.QueryPart part = scheduler.part(new TaskId("node", 1), 1);
        try {
            BigArrays queryBigArrays = part.bigArrays(new BigArrays(null, new SingleBreakerService(request), CircuitBreaker.REQUEST));
            ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(part.breaker(), 1000);
            BigArrays producerBigArrays = breaker.bigArrays(queryBigArrays);
            assertNotSame(queryBigArrays, producerBigArrays);
            assertSame(breaker, producerBigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
            breaker.close();
            assertThat(request.getUsed(), equalTo(0L));
        } finally {
            part.close();
        }
    }

    /**
     * {@link ConcurrentReservingCircuitBreaker#close()} can run between a refill's charge on the wrapped breaker and
     * its addition to the reserve. The refill must then be returned by the charging thread.
     */
    public void testCloseDuringRefillReturnsRefill() {
        HookBreaker parent = new HookBreaker(ByteSizeValue.ofMb(100));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, 1000);
        parent.afterCharge = breaker::close;
        breaker.addEstimateBytesAndMaybeBreak(100, "test");
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat("only the charge stays on the wrapped breaker", parent.getUsed(), equalTo(100L));
        breaker.addWithoutBreaking(-100);
        assertThat(parent.getUsed(), equalTo(0L));
    }

    public void testConcurrentChargeAndRelease() throws Exception {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofGb(1));
        long chunk = between(0, 512 * 1024);
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, chunk);
        runChargersAndRelease(parent, breaker, between(2, 8), null);
        assertThat(breaker.reservedBytes(), lessThanOrEqualTo(2 * chunk));
        breaker.close();
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * Threads charge and release random sizes while the breaker closes under them. The close and the racing
     * releases must return the reserve exactly once, so the wrapped breaker ends at exactly zero without a
     * second close.
     */
    public void testCloseRacesChargeAndRelease() throws Exception {
        CircuitBreaker parent = newLimitedBreaker(ByteSizeValue.ofGb(1));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, between(1, 512 * 1024));
        runChargersAndRelease(parent, breaker, between(2, 8), breaker::close);
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(0L));
    }

    /**
     * Threads race with the wrapped breaker's limit around their combined working set, so charges trip and refills
     * taper while other threads charge and release. Trips must leave nothing behind and the wrapped breaker must end
     * at exactly zero.
     */
    public void testConcurrentTripsAndTaperNearLimit() throws Exception {
        int threads = between(2, 8);
        long chunk = between(1, 64 * 1024);
        // each thread holds at most 2 x MAX_CHARGE_BYTES at once; the reserve adds up to 2 x chunk
        long workingSet = threads * 2 * MAX_CHARGE_BYTES + 2 * chunk;
        long limit = randomLongBetween(workingSet / 4, workingSet);
        LimitReportingBreaker parent = new LimitReportingBreaker(ByteSizeValue.ofBytes(limit));
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(parent, chunk);
        runChargersAndRelease(parent, breaker, threads, randomBoolean() ? breaker::close : null);
        breaker.close();
        assertThat(breaker.reservedBytes(), equalTo(0L));
        assertThat(parent.getUsed(), equalTo(0L));
    }

    private static final long MAX_CHARGE_BYTES = 32 * 1024;

    /**
     * Each thread repeatedly charges a random size and releases it, skipping the release when the charge trips.
     */
    private void runChargersAndRelease(CircuitBreaker parent, ConcurrentReservingCircuitBreaker breaker, int threads, Runnable midway)
        throws Exception {
        int iters = between(1000, 20_000);
        CyclicBarrier barrier = new CyclicBarrier(threads + 1);
        CountDownLatch started = new CountDownLatch(threads);
        Thread[] ts = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            ts[t] = new Thread(() -> {
                safeAwait(barrier);
                for (int i = 0; i < iters; i++) {
                    if (i == iters / 2) {
                        started.countDown();
                    }
                    long bytes = randomLongBetween(1, MAX_CHARGE_BYTES);
                    try {
                        breaker.addEstimateBytesAndMaybeBreak(bytes, "test");
                    } catch (CircuitBreakingException e) {
                        continue;
                    }
                    switch (between(0, 2)) {
                        case 0 -> breaker.addWithoutBreaking(-bytes);
                        case 1 -> parent.addWithoutBreaking(-bytes);
                        case 2 -> {
                            // re-charge without breaking, then release both
                            breaker.addWithoutBreaking(bytes);
                            breaker.addWithoutBreaking(-2 * bytes);
                        }
                        default -> throw new AssertionError("unexpected");
                    }
                }
            });
            ts[t].start();
        }
        safeAwait(barrier);
        if (midway != null) {
            safeAwait(started);
            midway.run();
        }
        for (Thread t : ts) {
            t.join();
        }
    }

    /**
     * {@link LimitedBreaker} reports no limit; the taper needs one.
     */
    private static class LimitReportingBreaker extends LimitedBreaker {
        private final long limit;

        LimitReportingBreaker(ByteSizeValue max) {
            super("test", max);
            this.limit = max.getBytes();
        }

        @Override
        public long getLimit() {
            return limit;
        }
    }

    /**
     * Records the last estimate charged, which is what {@code ChildMemoryCircuitBreaker} hands its parent check.
     */
    private static class RecordingBreaker extends LimitedBreaker {
        long lastEstimate;

        RecordingBreaker(ByteSizeValue limit) {
            super("test", limit);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            lastEstimate = bytes;
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }
    }

    /**
     * Trips like {@code ChildMemoryCircuitBreaker}: when the new usage times the overhead exceeds the limit.
     */
    private static class OverheadBreaker extends LimitedBreaker {
        private final long limit;
        private final double overhead;

        OverheadBreaker(long limit, double overhead) {
            super("test", ByteSizeValue.ofBytes(Long.MAX_VALUE));
            this.limit = limit;
            this.overhead = overhead;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if ((long) ((getUsed() + bytes) * overhead) > limit) {
                throw new CircuitBreakingException("over limit", bytes, limit, Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return overhead;
        }
    }

    /**
     * Runs {@link #afterCharge} once, right after a successful charge.
     */
    private static class HookBreaker extends LimitedBreaker {
        private Runnable afterCharge;

        HookBreaker(ByteSizeValue max) {
            super("test", max);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            super.addEstimateBytesAndMaybeBreak(bytes, label);
            Runnable hook = afterCharge;
            afterCharge = null;
            if (hook != null) {
                hook.run();
            }
        }
    }

    /**
     * Counts the calls that grow the shared breaker, which are the ones the reserve exists to avoid.
     */
    private static class CountingBreaker extends LimitedBreaker {
        private final AtomicInteger charges = new AtomicInteger();

        CountingBreaker(ByteSizeValue max) {
            super("test", max);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes > 0) {
                charges.incrementAndGet();
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            if (bytes > 0) {
                charges.incrementAndGet();
            }
            super.addWithoutBreaking(bytes);
        }
    }

    private static class SingleBreakerService extends CircuitBreakerService {
        private final CircuitBreaker breaker;

        SingleBreakerService(CircuitBreaker breaker) {
            this.breaker = breaker;
        }

        @Override
        public CircuitBreaker getBreaker(String name) {
            return breaker;
        }

        @Override
        public AllCircuitBreakerStats stats() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CircuitBreakerStats stats(String name) {
            throw new UnsupportedOperationException();
        }
    }
}
