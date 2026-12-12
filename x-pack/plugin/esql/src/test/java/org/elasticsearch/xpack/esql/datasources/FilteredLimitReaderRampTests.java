/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.operator.Limiter;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.equalTo;

public class FilteredLimitReaderRampTests extends ESTestCase {

    public void testK1DoesNotDoubleWhenRemainingAlreadyZero() {
        FilteredLimitReaderRamp<String> ramp = openRamp(() -> true);
        ramp.setProgressPages(1);
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        assertThat(ramp.submit("parked", false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        FilteredLimitReaderRamp.Drain<String> drain = ramp.onProcessedPage();
        assertThat(drain.toStart(), equalTo(List.of()));
        assertThat(drain.toSkip(), equalTo(List.of("parked")));
        assertThat(ramp.cap(), equalTo(1));
        assertThat(ramp.parkedCount(), equalTo(0));
    }

    public void testEofDoubleResetsPageCounter() {
        FilteredLimitReaderRamp<String> ramp = openRamp(() -> false);
        ramp.setProgressPages(2);
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        assertThat(ramp.submit("p1", false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        assertThat(ramp.submit("p2", false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        assertThat(ramp.submit("p3", false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        assertTrue(ramp.onProcessedPage().isEmpty());
        FilteredLimitReaderRamp.Drain<String> afterEof = ramp.onUnitEof(false);
        assertThat(afterEof.toStart(), equalTo(List.of("p1")));
        assertTrue(ramp.onProcessedPage().isEmpty());
        FilteredLimitReaderRamp.Drain<String> afterNextInterval = ramp.onProcessedPage();
        assertThat(afterNextInterval.toStart(), equalTo(List.of("p2", "p3")));
    }

    public void testTwoThreadsDoubleOncePerInterval() throws Exception {
        FilteredLimitReaderRamp<String> ramp = openRamp(() -> false);
        ramp.setProgressPages(2);
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        for (int i = 0; i < 6; i++) {
            assertThat(ramp.submit("p" + i, false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        }
        FilteredLimitReaderRamp.Drain<String> first = ramp.onUnitEof(false);
        assertThat(first.toStart().size(), equalTo(1));
        CyclicBarrier barrier = new CyclicBarrier(2);
        CountDownLatch done = new CountDownLatch(2);
        AtomicInteger started = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 2; i++) {
                pool.execute(() -> {
                    try {
                        barrier.await(30, TimeUnit.SECONDS);
                        FilteredLimitReaderRamp.Drain<String> drain = ramp.onProcessedPage();
                        started.addAndGet(drain.toStart().size());
                    } catch (Exception e) {
                        failure.compareAndSet(null, e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            assertTrue(done.await(30, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        assertThat(started.get(), equalTo(2));
    }

    /**
     * A needle never moves the limiter. The first empty page interval still doubles; the second starts every
     * parked producer. Six parked rows make a second doubling (cap 4, three started) distinguishable from a release.
     */
    public void testSecondEmptyPageWaveReleasesAll() {
        FilteredLimitReaderRamp<String> ramp = ramp(new Limiter(100));
        ramp.setProgressPages(1);
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        for (int i = 0; i < 6; i++) {
            assertThat(ramp.submit("p" + i, false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        }
        FilteredLimitReaderRamp.Drain<String> first = ramp.onProcessedPage();
        assertThat(first.toStart(), equalTo(List.of("p0")));
        assertThat(ramp.cap(), equalTo(2));
        FilteredLimitReaderRamp.Drain<String> second = ramp.onProcessedPage();
        assertThat(second.toStart(), equalTo(List.of("p1", "p2", "p3", "p4", "p5")));
        assertThat(ramp.cap(), equalTo(Integer.MAX_VALUE));
        assertThat(ramp.parkedCount(), equalTo(0));
    }

    /**
     * A later decrease resets the empty-wave count. The first interval matches the limit and only doubles.
     * The hit doubles again. Two unchanged intervals after that are what release.
     */
    public void testHitKeepsDoublingUntilTwoEmptyWaves() {
        Limiter limiter = new Limiter(1_000);
        FilteredLimitReaderRamp<String> ramp = ramp(limiter);
        ramp.setProgressPages(1);
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        for (int i = 0; i < 8; i++) {
            assertThat(ramp.submit("p" + i, false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        }
        assertThat(ramp.onProcessedPage().toStart(), equalTo(List.of("p0")));
        assertThat(ramp.cap(), equalTo(2));
        limiter.tryAccumulateHits(1);
        assertThat(ramp.onProcessedPage().toStart(), equalTo(List.of("p1", "p2")));
        assertThat(ramp.cap(), equalTo(4));
        assertThat(ramp.onProcessedPage().toStart(), equalTo(List.of("p3", "p4", "p5", "p6")));
        assertThat(ramp.cap(), equalTo(8));
        assertThat(ramp.onProcessedPage().toStart(), equalTo(List.of("p7")));
        assertThat(ramp.cap(), equalTo(Integer.MAX_VALUE));
    }

    /** Unread or uncharged pages can still fill the limiter: such EOFs only double and do not count as a miss. */
    public void testUnchargedEofOnlyDoubles() {
        FilteredLimitReaderRamp<String> ramp = ramp(new Limiter(100));
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        for (int i = 0; i < 10; i++) {
            assertThat(ramp.submit("p" + i, false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        }
        assertThat(ramp.onUnitEof(true).toStart(), equalTo(List.of("p0")));
        assertThat(ramp.onUnitEof(true).toStart(), equalTo(List.of("p1", "p2")));
        assertThat(ramp.cap(), equalTo(4));
        assertThat(ramp.onUnitEof(false).toStart(), equalTo(List.of("p3", "p4", "p5", "p6")));
        assertThat(ramp.cap(), equalTo(8));
        assertThat(ramp.onUnitEof(false).toStart(), equalTo(List.of("p7", "p8", "p9")));
        assertThat(ramp.cap(), equalTo(Integer.MAX_VALUE));
    }

    /** 4,000 rows, capped at four pages: 256 stays at four, 1,000 is four, 2,000 is two, 4,096 is one. */
    public void testProgressPagesFollowTheRowInterval() {
        assertThat(FilteredLimitReaderRamp.progressPagesForBatch(256), equalTo(4));
        assertThat(FilteredLimitReaderRamp.progressPagesForBatch(1_000), equalTo(4));
        assertThat(FilteredLimitReaderRamp.progressPagesForBatch(4_096), equalTo(1));
        assertThat(FilteredLimitReaderRamp.progressPagesForBatch(2_000), equalTo(2));
        expectThrows(IllegalArgumentException.class, () -> FilteredLimitReaderRamp.progressPagesForBatch(0));
    }

    /** A clean EOF and a limiter that never moved is a miss. The second such EOF releases the rest. */
    public void testSecondCleanEofReleasesAll() {
        FilteredLimitReaderRamp<String> ramp = ramp(new Limiter(100));
        assertThat(ramp.submit("running", false), equalTo(FilteredLimitReaderRamp.Submit.START));
        for (int i = 0; i < 6; i++) {
            assertThat(ramp.submit("p" + i, false), equalTo(FilteredLimitReaderRamp.Submit.PARK));
        }
        assertThat(ramp.onUnitEof(false).toStart(), equalTo(List.of("p0")));
        assertThat(ramp.onUnitEof(false).toStart(), equalTo(List.of("p1", "p2", "p3", "p4", "p5")));
        assertThat(ramp.cap(), equalTo(Integer.MAX_VALUE));
    }

    private static FilteredLimitReaderRamp<String> openRamp(BooleanSupplier noFurther) {
        return new FilteredLimitReaderRamp<>(noFurther, item -> false, () -> Limiter.NO_LIMIT);
    }

    private static FilteredLimitReaderRamp<String> ramp(Limiter limiter) {
        return new FilteredLimitReaderRamp<>(() -> false, item -> false, () -> limiter);
    }
}
