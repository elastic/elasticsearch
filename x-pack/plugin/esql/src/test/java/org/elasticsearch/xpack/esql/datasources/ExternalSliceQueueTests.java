/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.concurrent.UncategorizedExecutionException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

public class ExternalSliceQueueTests extends ESTestCase {

    public void testEmptyQueue() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of());
        assertEquals(0, queue.totalSlices());
        assertNull(queue.nextSplit());
        assertNull(queue.nextSplit());
    }

    public void testSingleSplit() {
        FileSplit split = fileSplit("s3://bucket/file1.parquet");
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(split));
        assertEquals(1, queue.totalSlices());
        assertSame(split, queue.nextSplit());
        assertNull(queue.nextSplit());
    }

    public void testMultipleSplits() {
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            splits.add(fileSplit("s3://bucket/file" + i + ".parquet"));
        }
        ExternalSliceQueue queue = new ExternalSliceQueue(splits);
        assertEquals(5, queue.totalSlices());

        Set<ExternalSplit> claimed = ConcurrentHashMap.newKeySet();
        for (int i = 0; i < 5; i++) {
            ExternalSplit s = queue.nextSplit();
            assertNotNull(s);
            assertTrue("each split claimed exactly once", claimed.add(s));
        }
        assertNull(queue.nextSplit());
        assertEquals(5, claimed.size());
    }

    public void testExhaustionReturnsNull() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.parquet")));
        assertNotNull(queue.nextSplit());
        for (int i = 0; i < 10; i++) {
            assertNull(queue.nextSplit());
        }
    }

    public void testNullSplitsThrows() {
        expectThrows(IllegalArgumentException.class, () -> new ExternalSliceQueue(null));
    }

    public void testConcurrentAccess() throws Exception {
        int splitCount = randomIntBetween(10, 100);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < splitCount; i++) {
            splits.add(fileSplit("s3://bucket/file" + i + ".parquet"));
        }
        ExternalSliceQueue queue = new ExternalSliceQueue(splits);

        int threadCount = randomIntBetween(2, 8);
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        CountDownLatch done = new CountDownLatch(threadCount);
        Set<ExternalSplit> claimed = ConcurrentHashMap.newKeySet();
        AtomicInteger nullCount = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            new Thread(() -> {
                try {
                    barrier.await();
                    while (true) {
                        ExternalSplit s = queue.nextSplit();
                        if (s == null) {
                            nullCount.incrementAndGet();
                            break;
                        }
                        assertTrue("duplicate split claimed", claimed.add(s));
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    done.countDown();
                }
            }).start();
        }

        done.await();
        assertEquals(splitCount, claimed.size());
        assertEquals(threadCount, nullCount.get());
    }

    public void testConcurrentAccessAllSplitsClaimed() throws Exception {
        int splitCount = 50;
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < splitCount; i++) {
            splits.add(fileSplit("s3://bucket/concurrent" + i + ".parquet"));
        }
        ExternalSliceQueue queue = new ExternalSliceQueue(splits);

        int threadCount = 10;
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        CountDownLatch done = new CountDownLatch(threadCount);
        List<List<ExternalSplit>> perThread = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            perThread.add(Collections.synchronizedList(new ArrayList<>()));
        }

        for (int t = 0; t < threadCount; t++) {
            final int threadIdx = t;
            new Thread(() -> {
                try {
                    barrier.await();
                    ExternalSplit s;
                    while ((s = queue.nextSplit()) != null) {
                        perThread.get(threadIdx).add(s);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    done.countDown();
                }
            }).start();
        }

        done.await();
        int totalClaimed = perThread.stream().mapToInt(List::size).sum();
        assertEquals(splitCount, totalClaimed);
    }

    public void testContinuationCtorKeepsFirstPageAndNeedsRefill() {
        FileSplit first = fileSplit("s3://bucket/a.csv");
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(first), continuation("tok-1"));
        assertTrue(queue.hasContinuation());
        assertEquals(1, queue.totalSlices());
        ExternalSliceQueue.ListingState before = queue.listingState();
        assertEquals(1, before.remaining());
        assertFalse(before.needsRefill());
        assertSame(first, queue.nextSplit());
        ExternalSliceQueue.ListingState after = queue.listingState();
        assertEquals(0, after.remaining());
        assertTrue(after.needsRefill());
        assertTrue(queue.needsRefill());
        assertNull(queue.nextSplit());
    }

    public void testListingStateAgreesAfterRefill() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        assertEquals(0, queue.listingState().remaining());
        assertTrue(queue.listingState().needsRefill());
        queue.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", null)));
        assertTrue(queue.refill(() -> false).isDone());
        ExternalSliceQueue.ListingState listed = queue.listingState();
        assertEquals(1, listed.remaining());
        assertFalse(listed.needsRefill());
        assertEquals(listed.remaining(), queue.remaining());
        assertEquals(listed.needsRefill(), queue.needsRefill());
    }

    public void testRefillIsSingleFlight() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            started.countDown();
            new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    listener.onResponse(pageOf("s3://bucket/b.csv", null));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        SubscribableListener<Void> first = queue.refill(() -> false);
        assertTrue(started.await(10, TimeUnit.SECONDS));
        SubscribableListener<Void> second = queue.refill(() -> false);
        assertSame(first, second);
        assertEquals(1, loads.get());
        release.countDown();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        first.addListener(done);
        done.actionGet(10, TimeUnit.SECONDS);
        assertEquals("s3://bucket/b.csv", ((FileSplit) queue.nextSplit()).path().toString());
        assertFalse(queue.needsRefill());
        assertEquals(1, queue.totalSlices());
    }

    public void testRefillFailureSurfaces() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        queue.setRefill((cont, cancelled, listener) -> listener.onFailure(new RuntimeException("invalid listing token")));
        SubscribableListener<Void> refill = queue.refill(() -> false);
        AtomicReference<Exception> failure = new AtomicReference<>();
        refill.addListener(ActionListener.wrap(v -> {}, failure::set));
        assertNotNull(failure.get());
        assertEquals("invalid listing token", failure.get().getMessage());
        assertFalse(queue.hasContinuation());
    }

    public void testRefillLoadThrowCompletesListener() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        queue.setRefill((cont, cancelled, listener) -> { throw new IllegalStateException("pool rejected"); });
        SubscribableListener<Void> refill = queue.refill(() -> false);
        AtomicReference<Exception> failure = new AtomicReference<>();
        refill.addListener(ActionListener.wrap(v -> {}, failure::set));
        assertNotNull(failure.get());
        assertEquals("pool rejected", failure.get().getMessage());
        assertFalse(queue.hasContinuation());
        SubscribableListener<Void> again = queue.refill(() -> false);
        AtomicReference<Exception> second = new AtomicReference<>();
        again.addListener(ActionListener.wrap(v -> {}, second::set));
        assertTrue("cleared inFlight so a later refill is not stuck", again.isDone());
    }

    public void testRefillCancelWhileParked() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        queue.setRefill((cont, cancelled, listener) -> {
            started.countDown();
            new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    if (cancelled.getAsBoolean()) {
                        listener.onFailure(new TaskCancelledException("cancelled"));
                    } else {
                        listener.onResponse(pageOf("s3://bucket/b.csv", null));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        AtomicBoolean cancelled = new AtomicBoolean();
        SubscribableListener<Void> refill = queue.refill(cancelled::get);
        assertTrue(started.await(10, TimeUnit.SECONDS));
        cancelled.set(true);
        release.countDown();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch failed = new CountDownLatch(1);
        refill.addListener(ActionListener.wrap(v -> {}, e -> {
            failure.set(e);
            failed.countDown();
        }));
        assertTrue(failed.await(10, TimeUnit.SECONDS));
        assertTrue(failure.get() instanceof TaskCancelledException);
    }

    public void testPageWarningsAccumulate() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        AtomicInteger pages = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            int n = pages.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/" + n + ".csv", n == 1 ? "tok-2" : null, "warn-" + n));
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertNotNull(queue.nextSplit());
        assertTrue(queue.needsRefill());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(List.of("warn-1", "warn-2"), queue.takePageWarnings());
        assertEquals(List.of(), queue.takePageWarnings());
    }

    public void testArrayCtorIgnoresRefill() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.parquet")));
        queue.setRefill((cont, cancelled, listener) -> fail("array queue must not refill"));
        assertFalse(queue.needsRefill());
        assertFalse(queue.hasContinuation());
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
    }

    public void testClaimedTracksNextSplitUntilRelease() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.csv")), continuation("tok-1"));
        assertEquals(0, queue.claimed());
        assertNotNull(queue.nextSplit());
        assertEquals(1, queue.claimed());
        assertTrue(queue.needsRefill());
        SubscribableListener<Void> wait = queue.waitForNoClaimed();
        assertFalse(wait.isDone());
        queue.releaseClaim();
        assertEquals(0, queue.claimed());
        assertTrue(wait.isDone());
        assertTrue(queue.waitForNoClaimed().isDone());
    }

    public void testPrefetchStartsAfterRefillOfNonFinalPage() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.csv")), continuation("tok-1"));
        AtomicInteger lists = new AtomicInteger(), plans = wireRefillAndPlan(queue, lists);
        setPrefetch(queue, (cont, cancelled, listener) -> {
            lists.incrementAndGet();
            listener.onResponse(prefetched("tok-3"));
        });
        assertNotNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals("refill LIST plus prefetch LIST", 2, lists.get());
        assertEquals("prefetch must not plan until consumed", 0, plans.get());
        assertTrue(queue.hasPrefetchedPage());
        assertNotNull("page 2 is still pending", queue.nextSplit());
    }

    public void testNoPrefetchWithoutRefill() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.csv")), continuation("tok-1"));
        setPrefetch(queue, (cont, cancelled, listener) -> fail("LIMIT 10 must not prefetch page 2"));
        queue.setPlanPage((page, cont, cancelled, listener) -> fail("LIMIT 10 must not plan a prefetch"));
        assertNotNull(queue.nextSplit());
        assertFalse(queue.hasPrefetchedPage());
        assertFalse(queue.isPrefetchInFlight());
    }

    public void testDropPrefetchDoesNotPlan() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicInteger plans = wireRefillAndPlan(queue);
        setLatchedPrefetch(queue, started, release, cont -> prefetched("tok-3"), null, null);
        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertTrue(queue.isPrefetchInFlight());
        queue.dropPrefetch();
        release.countDown();
        assertBusy(() -> assertFalse(queue.isPrefetchInFlight()));
        assertFalse(queue.hasPrefetchedPage());
        assertEquals(0, plans.get());
    }

    public void testThrowingPublisherStillCleansUpReservationsFanOutWaiterAndLeases() throws Exception {
        for (Throwable failure : new Throwable[] { new RuntimeException("boom"), new AssertionError("boom") }) {
            // (a) Landed dropPrefetch() and (c) close() with held page leases clean reservations, fanOut, and leases.
            for (boolean directClose : new boolean[] { false, true }) {
                AtomicInteger res = new AtomicInteger(), fanOut = new AtomicInteger(), pageLease = new AtomicInteger();
                ExternalSliceQueue q = throwingPublisherQueue(failure, res, fanOut, pageLease);
                setPrefetch(q, (cont, cancelled, listener) -> listener.onResponse(prefetchedWithRes("tok-3", cont.resume(), res)));
                assertTrue(q.refill(() -> false).isDone());
                assertTrue(q.hasPrefetchedPage());
                if (failure instanceof Error) {
                    expectThrows(AssertionError.class, directClose ? q::close : q::dropPrefetch);
                } else if (directClose) {
                    q.close();
                } else {
                    q.dropPrefetch();
                }
                assertEquals(1, res.get());
                assertEquals(1, fanOut.get());
                if (directClose) {
                    assertEquals(1, pageLease.get());
                    assertEquals(0, q.residentFiles());
                }
            }

            // (b) In-flight startPrefetch() completion after stop cleans listingReservation and settles waiter outside lock.
            AtomicInteger resB = new AtomicInteger(), fanOutB = new AtomicInteger();
            CountDownLatch startedB = new CountDownLatch(1), releaseB = new CountDownLatch(1);
            AtomicReference<Throwable> uncaughtB = new AtomicReference<>();
            AtomicReference<Thread> threadB = new AtomicReference<>();
            ExternalSliceQueue qB = throwingPublisherQueue(failure, resB, fanOutB, new AtomicInteger());
            setLatchedPrefetch(qB, startedB, releaseB, cont -> prefetchedWithRes("tok-3", cont.resume(), resB), threadB, uncaughtB);
            assertTrue(qB.refill(() -> false).isDone());
            assertTrue(startedB.await(10, TimeUnit.SECONDS));
            assertNotNull(qB.nextSplit());
            SubscribableListener<Void> waiterB = qB.refill(() -> false);
            assertFalse(waiterB.isDone());
            qB.dropPrefetch();
            assertTrue(waiterB.isDone());
            assertEquals("dropPrefetch must close fanOut", 1, fanOutB.get());
            releaseB.countDown();
            threadB.get().join(10_000);
            assertFalse("in-flight prefetch listener must settle without publishing after drop", qB.isPrefetchInFlight());
            assertEquals("in-flight completion must refund listingReservation", 1, resB.get());
            assertNull("late callback after drop must discard without calling publisher", uncaughtB.get());
        }
    }

    public void testSkipPlanAbandonmentPublisherErrorSettlesJoinedRefillOutsideLock() throws Exception {
        AtomicInteger res = new AtomicInteger();
        AtomicBoolean skipPlan = new AtomicBoolean(false);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        queue.setSkipPlan(skipPlan::get);
        queue.setPrefetchPublisher(page -> { throw new AssertionError("boom"); });
        CountDownLatch releasePrefetch = new CountDownLatch(1), inConsumeBeforeLock = new CountDownLatch(1), releaseConsume =
            new CountDownLatch(1);
        AtomicReference<Throwable> prefetchError = new AtomicReference<>();
        AtomicReference<Thread> prefetchThread = new AtomicReference<>();
        wireRefillAndPlan(queue);
        setLatchedPrefetch(
            queue,
            null,
            releasePrefetch,
            cont -> prefetchedWithRes("tok-3", cont.resume(), res),
            prefetchThread,
            prefetchError
        );

        assertTrue(queue.refill(() -> false).isDone());
        assertNotNull(queue.nextSplit());
        SubscribableListener<Void> r1 = queue.refill(() -> {
            inConsumeBeforeLock.countDown();
            try {
                assertTrue(releaseConsume.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return false;
        });
        assertFalse(r1.isDone());

        // Refill 3 joins r1; listener must settle outside queue lock even if abandonment publisher throws AssertionError.
        SubscribableListener<Void> r2 = queue.refill(() -> false);
        assertSame(r1, r2);
        CountDownLatch joinedListenerDone = new CountDownLatch(1);
        AtomicBoolean sawLockHeldInListener = new AtomicBoolean(true), otherThreadCheckedLock = new AtomicBoolean(false);
        r2.addListener(ActionListener.wrap(v -> {
            sawLockHeldInListener.set(queue.holdsLockForTest());
            Thread probe = new Thread(() -> otherThreadCheckedLock.set(queue.isRefillInFlight() || true));
            probe.start();
            try {
                probe.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            joinedListenerDone.countDown();
        }, e -> joinedListenerDone.countDown()));

        releasePrefetch.countDown();
        assertTrue(inConsumeBeforeLock.await(10, TimeUnit.SECONDS));
        skipPlan.set(true);
        releaseConsume.countDown();
        prefetchThread.get().join(10_000);

        assertThat(prefetchError.get(), org.hamcrest.Matchers.instanceOf(AssertionError.class));
        assertEquals("abandoned page lease must refund on publisher Error", 1, res.get());
        assertTrue("joined refill listener must settle instead of stranding", r1.isDone());
        assertTrue(joinedListenerDone.await(10, TimeUnit.SECONDS));
        assertFalse("joined refill listener must settle outside ExternalSliceQueue.lock", sawLockHeldInListener.get());
        assertTrue("another thread must be able to acquire lock during listener callback", otherThreadCheckedLock.get());
    }

    public void testNonAbandonRefillPathsPlanAndNullAbandonmentCompletesListener() throws Exception {
        for (boolean abandonNull : new boolean[] { false, true }) {
            ExternalSliceQueue q = new ExternalSliceQueue(List.of(), continuation("tok-1"));
            AtomicInteger plans = wireRefillAndPlan(q), published = new AtomicInteger();
            q.setSkipPlan(() -> false);
            q.setPrefetchPublisher(page -> published.incrementAndGet());
            CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1);
            AtomicReference<Thread> prefetchThread = new AtomicReference<>();
            setLatchedPrefetch(q, started, release, cont -> prefetched("tok-3"), prefetchThread, null);
            assertTrue(q.refill(() -> false).isDone());
            assertTrue(started.await(10, TimeUnit.SECONDS));
            assertNotNull(q.nextSplit());
            SubscribableListener<Void> waiter = q.refill(() -> false);
            assertFalse("waiter must not complete before slot settles", waiter.isDone());
            if (abandonNull) {
                q.dropPrefetch();
                assertTrue("null-page abandonment must still complete listener", waiter.isDone());
                release.countDown();
                prefetchThread.get().join(10_000);
                assertFalse(q.isPrefetchInFlight());
                assertEquals(0, plans.get());
                assertEquals("late callback after drop must discard without publishing", 0, published.get());
            } else {
                release.countDown();
                prefetchThread.get().join(10_000);
                assertBusy(() -> assertTrue(waiter.isDone()));
                assertEquals("non-abandon onPrefetchSlotDone->consumePrefetch must plan", 1, plans.get());
                assertEquals(0, published.get());
                assertEquals("s3://bucket/c.csv", ((FileSplit) q.nextSplit()).path().toString());
            }
        }
    }

    public void testConsumePrefetchPlansWithoutRelisting() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        AtomicInteger lists = new AtomicInteger(), plans = wireRefillAndPlan(queue, lists);
        setPrefetch(queue, (cont, cancelled, listener) -> {
            lists.incrementAndGet();
            listener.onResponse(prefetched("tok-3"));
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(2, lists.get());
        assertEquals(0, plans.get());
        assertNotNull(queue.nextSplit());
        assertTrue(queue.needsRefill());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals("second refill consumes prefetch; no extra LIST", 2, lists.get());
        assertEquals(1, plans.get());
        assertEquals("s3://bucket/c.csv", ((FileSplit) queue.nextSplit()).path().toString());
    }

    public void testWaiterDropPrefetchDoesNotPlan() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicInteger refillLists = new AtomicInteger(), plans = wireRefillAndPlan(queue, refillLists);
        setLatchedPrefetch(queue, started, release, cont -> prefetched("tok-3"), null, null);
        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertNotNull(queue.nextSplit());
        SubscribableListener<Void> waiter = queue.refill(() -> false);
        assertFalse("waiter parks on in-flight prefetch", waiter.isDone());
        queue.dropPrefetch();
        assertTrue(waiter.isDone());
        release.countDown();
        assertEquals(0, plans.get());
        assertEquals("drop must not fall back to another LIST", 1, refillLists.get());
    }

    public void testRegisterPrefetchCancelAbortsOnCloseAndCompletesJoinedWaiter() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        AtomicInteger cancelCalls = new AtomicInteger(), published = new AtomicInteger();
        AtomicReference<Releasable> registrationRef = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        wireRefillAndPlan(queue);
        queue.setPrefetchPublisher(page -> published.incrementAndGet());
        queue.setPrefetch((cont, abortBeforeList, listener) -> {
            registrationRef.set(queue.registerPrefetchCancel(cancelCalls::incrementAndGet));
            started.countDown();
        });

        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertNotNull(queue.nextSplit());
        SubscribableListener<Void> waiter = queue.refill(() -> false);
        assertFalse("joined waiter must wait for in-flight prefetch", waiter.isDone());

        queue.close();
        assertEquals("close must invoke registered prefetch cancel hook", 1, cancelCalls.get());
        assertTrue("joined waiter must complete on close without hanging", waiter.isDone());
        assertEquals("close with no landed page must publish nothing", 0, published.get());
        registrationRef.get().close();

        // Registering after close must invoke immediately outside the queue lock.
        AtomicBoolean immediateCancel = new AtomicBoolean(false);
        queue.registerPrefetchCancel(() -> immediateCancel.set(true)).close();
        assertTrue(immediateCancel.get());
    }

    public void testSkipPlanDoesNotPlanPrefetch() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        AtomicBoolean skip = new AtomicBoolean(false);
        AtomicInteger plans = wireRefillAndPlan(queue);
        queue.setSkipPlan(skip::get);
        setPrefetch(queue, (cont, cancelled, listener) -> listener.onResponse(prefetched("tok-3")));
        assertTrue(queue.refill(() -> false).isDone());
        assertNotNull(queue.nextSplit());
        skip.set(true);
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(0, plans.get());
        assertNull(queue.nextSplit());
    }

    public void testPrefetchFailureRetriesLoad() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        AtomicInteger refillLists = new AtomicInteger();
        AtomicInteger plans = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            refillLists.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/page-" + refillLists.get() + ".csv", "tok-" + (refillLists.get() + 1)));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> listener.onFailure(new RuntimeException("prefetch list failed")));
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            plans.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/planned.csv", null));
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertNotNull(queue.nextSplit());
        assertTrue("failed prefetch must not fail a later refill", queue.refill(() -> false).isDone());
        assertEquals(2, refillLists.get());
        assertEquals(0, plans.get());
        assertNotNull(queue.nextSplit());
    }

    public void testPrefetchCircuitBreakerTripSkipsSpeculativelyAndRefillsOnDemand() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/page-0.csv")), continuation("tok-1"), 1, 0);
        AtomicInteger refillLists = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            refillLists.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/page-1.csv", null));
        });
        setPrefetch(
            queue,
            (cont, cancelled, listener) -> listener.onFailure(
                new CircuitBreakingException("test", 2, 1, CircuitBreaker.Durability.TRANSIENT)
            )
        );
        queue.setPlanPage((page, cont, cancelled, listener) -> fail("aborted prefetch must not plan"));
        queue.kickPrefetch();
        assertFalse(queue.isPrefetchInFlight());
        assertNotNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(1, refillLists.get());
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
    }

    public void testLastPageDoesNotPrefetch() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        queue.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", null)));
        setPrefetch(queue, (cont, cancelled, listener) -> fail("last page must not prefetch"));
        queue.setPlanPage((page, cont, cancelled, listener) -> fail("last page must not plan a prefetch"));
        assertTrue(queue.refill(() -> false).isDone());
        assertFalse(queue.isPrefetchInFlight());
        assertFalse(queue.hasPrefetchedPage());
        assertNotNull(queue.nextSplit());
        assertFalse(queue.needsRefill());
    }

    public void testPrefetchCancelDoesNotStorePage() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean(false);
        queue.setCancelled(cancelled::get);
        queue.setRefill((cont, cancelledNow, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", "tok-2")));
        setPrefetch(queue, (cont, cancelledNow, listener) -> {
            started.countDown();
            new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    if (cancelledNow.getAsBoolean()) {
                        listener.onFailure(new TaskCancelledException("cancelled"));
                    } else {
                        listener.onResponse(prefetched("tok-3"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        queue.setPlanPage((page, cont, cancelledNow, listener) -> fail("cancelled prefetch must not plan"));
        assertTrue(queue.refill(cancelled::get).isDone());
        assertTrue(started.await(10, TimeUnit.SECONDS));
        cancelled.set(true);
        release.countDown();
        assertBusy(() -> assertFalse(queue.isPrefetchInFlight()));
        assertFalse(queue.hasPrefetchedPage());
    }

    public void testClaimTimeSkipDominatedSplit() {
        FileSplit keep = splitWithLongRange("s3://bucket/keep.parquet", "value", 1, 5);
        FileSplit drop = splitWithLongRange("s3://bucket/drop.parquet", "value", 20, 30);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(keep, drop));
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(10);
        try (DynamicThreshold threshold = new DynamicThreshold("value", ElementType.LONG, true, false, channel)) {
            queue.setThresholdSkip(split -> SplitThresholdSkip.dominated(split, threshold));
            assertSame(keep, queue.nextSplit());
            assertNull("dominated split is skipped, not opened", queue.nextSplit());
            assertEquals(1, queue.skippedByThreshold());
        }
    }

    public void testLowWaterFiresExactlyOneRefill() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1"),
            1,
            0
        );
        AtomicInteger loads = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/c.csv", null));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> fail("low-water must not prefetch"));
        assertNotNull(queue.nextSplit());
        assertEquals("pending at watermark starts one refill", 1, loads.get());
        assertNotNull(queue.nextSplit());
        assertEquals("later claims join the same refill", 1, loads.get());
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
        assertEquals(1, loads.get());
        assertFalse(queue.hasContinuation());
    }

    public void testLowWaterZeroMatchesToday() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1")
        );
        AtomicInteger loads = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/c.csv", null));
        });
        assertNotNull(queue.nextSplit());
        assertEquals(0, loads.get());
        assertFalse(queue.needsRefill());
        assertNotNull(queue.nextSplit());
        assertEquals(0, loads.get());
        assertTrue(queue.needsRefill());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(1, loads.get());
    }

    public void testLowWaterPrefetchListsThenPlans() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1"),
            1,
            0
        );
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger prefetches = new AtomicInteger();
        AtomicInteger plans = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/c.csv", "tok-2"));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> {
            prefetches.incrementAndGet();
            listener.onResponse(prefetched("tok-3"));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            plans.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/d.csv", null));
        });
        assertNotNull(queue.nextSplit());
        assertEquals("watermark refill LISTs once", 1, loads.get());
        assertEquals("non-final refill starts LIST+filter prefetch", 1, prefetches.get());
        assertEquals(0, plans.get());
        assertNotNull(queue.nextSplit());
        assertNotNull(queue.nextSplit());
        assertEquals("later claim plans the prefetched page without another LIST", 1, loads.get());
        assertEquals(1, prefetches.get());
        assertEquals(1, plans.get());
        assertEquals("s3://bucket/d.csv", ((FileSplit) queue.nextSplit()).path().toString());
        assertNull(queue.nextSplit());
    }

    public void testReducerKickPrefetchListsPageTwoBeforeFirstRefill() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1"),
            1,
            0
        );
        AtomicInteger prefetches = new AtomicInteger();
        setPrefetch(queue, (cont, cancelled, listener) -> {
            prefetches.incrementAndGet();
            listener.onResponse(prefetched("tok-2", "tok-1"));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> fail("kickPrefetch must not plan"));
        queue.kickPrefetch();
        assertEquals(1, prefetches.get());
        assertTrue(queue.hasPrefetchedPage());
        queue.kickPrefetch();
        assertEquals("second kick is a no-op while a page is stored", 1, prefetches.get());
    }

    public void testKickPrefetchSeesSeedCancelWithoutSetCancelled() {
        AtomicBoolean cancelled = new AtomicBoolean(true);
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true).withLive(cancelled::get, null);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            new ListingContinuation(seed, new ListingResume("tok-1", 0, 0)),
            1,
            0
        );
        AtomicBoolean sawCancel = new AtomicBoolean();
        setPrefetch(queue, (cont, isCancelled, listener) -> {
            sawCancel.set(isCancelled.getAsBoolean());
            listener.onResponse(prefetched("tok-2", "tok-1"));
        });
        queue.kickPrefetch();
        assertTrue("seed isCancelled is the task signal; setCancelled is not required", sawCancel.get());
    }

    public void testNoRefillWithoutContinuation() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/a.csv")), continuation("tok-1"), 1, 0);
        AtomicInteger loads = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/b.csv", null));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> fail("low-water must not prefetch"));
        assertNotNull(queue.nextSplit());
        assertEquals(1, loads.get());
        assertNotNull(queue.nextSplit());
        assertFalse(queue.hasContinuation());
        assertNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals("exhausted listing does not load again", 1, loads.get());
    }

    public void testConcurrentClaimDuringLowWaterRefillNeitherLosesNorDuplicates() throws Exception {
        List<ExternalSplit> first = List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv"));
        ExternalSliceQueue queue = new ExternalSliceQueue(first, continuation("tok-1"), 1, 0);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            loads.incrementAndGet();
            started.countDown();
            new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    listener.onResponse(pageOf("s3://bucket/c.csv", null));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        assertNotNull(queue.nextSplit());
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertEquals(1, loads.get());
        SubscribableListener<Void> second = queue.refill(() -> false);
        assertFalse(second.isDone());
        assertTrue(queue.isRefillInFlight());
        release.countDown();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        second.addListener(done);
        done.actionGet(10, TimeUnit.SECONDS);
        assertEquals(1, loads.get());
        Set<String> claimed = ConcurrentHashMap.newKeySet();
        ExternalSplit s;
        while ((s = queue.nextSplit()) != null) {
            assertTrue(claimed.add(((FileSplit) s).path().toString()));
        }
        assertEquals(Set.of("s3://bucket/b.csv", "s3://bucket/c.csv"), claimed);
    }

    public void testResidentFilesTracksUnclaimedPage() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1")
        );
        assertEquals(2, queue.residentFiles());
        assertNotNull(queue.nextSplit());
        assertEquals("claim decrements resident files of that split", 1, queue.residentFiles());
        assertNotNull(queue.nextSplit());
        assertEquals(0, queue.residentFiles());
    }

    public void testPageOneResidentFilesCountsUniquePaths() {
        FileSplit first = new FileSplit("test", StoragePath.of("s3://bucket/big.csv"), 0, 512, "csv", Map.of(), Map.of());
        FileSplit second = new FileSplit("test", StoragePath.of("s3://bucket/big.csv"), 512, 512, "csv", Map.of(), Map.of());
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(first, second), continuation("tok-1"));
        assertEquals("two byte-ranges of one file count as one resident file", 1, queue.residentFiles());
        assertNotNull(queue.nextSplit());
        assertEquals(0, queue.residentFiles());
        assertNotNull(queue.nextSplit());
        assertEquals(0, queue.residentFiles());
    }

    public void testPageReservationReturnsAfterDrain() {
        AtomicInteger released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                pageOf("s3://bucket/b.csv", null).withPlanningReservation(released::incrementAndGet)
            )
        );
        assertEquals(0, released.get());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(0, released.get());
        assertNotNull(queue.nextSplit());
        assertEquals("last split of the page refunds the reservation", 1, released.get());
        assertEquals(0, queue.residentFiles());
    }

    public void testPageReservationReturnsOnClose() {
        AtomicInteger released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                pageOf("s3://bucket/b.csv", "tok-2").withPlanningReservation(released::incrementAndGet)
            )
        );
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(0, released.get());
        queue.close();
        assertEquals(1, released.get());
        queue.close();
        assertEquals("close is idempotent", 1, released.get());
    }

    public void testPageReservationReturnsOnFailure() {
        AtomicInteger released = new AtomicInteger();
        AtomicInteger loads = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 2, 0);
        queue.setRefill((cont, cancelled, listener) -> {
            int n = loads.incrementAndGet();
            if (n == 1) {
                listener.onResponse(
                    new SplitDiscoveryResult(
                        List.of(fileSplit("s3://bucket/b.csv"), fileSplit("s3://bucket/c.csv")),
                        2,
                        false,
                        0L,
                        null,
                        null,
                        List.of()
                    ).withResume(new ListingResume("tok-2", 2, 2)).withPlanningReservation(released::incrementAndGet)
                );
            } else {
                listener.onFailure(new RuntimeException("listing failed"));
            }
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(0, released.get());
        assertNotNull("claiming into the watermark starts the failing refill", queue.nextSplit());
        assertEquals(2, loads.get());
        assertEquals("failure refunds the page still held", 1, released.get());
        assertFalse(queue.hasContinuation());
        assertNotNull(queue.nextSplit());
        assertTrue("empty pending plus stored failure must refill", queue.needsRefill());
        SubscribableListener<Void> afterDrain = queue.refill(() -> false);
        assertTrue(afterDrain.isDone());
        Exception failure = failureOf(afterDrain);
        assertNotNull("low-water listing failure is observed after drain", failure);
        assertEquals("listing failed", failure.getMessage());
    }

    public void testLowWaterRefillFailureObservedAfterDrain() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1"),
            1,
            0
        );
        queue.setRefill((cont, cancelled, listener) -> listener.onFailure(new RuntimeException("listing failed")));
        assertNotNull(queue.nextSplit());
        assertNotNull(queue.nextSplit());
        assertTrue(queue.needsRefill());
        Exception failure = failureOf(queue.refill(() -> false));
        assertNotNull(failure);
        assertEquals("listing failed", failure.getMessage());
        assertNull(queue.nextSplit());
    }

    public void testCloseFencesLateFinishAppend() throws Exception {
        AtomicInteger released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        queue.setRefill((cont, cancelled, listener) -> {
            started.countDown();
            new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    listener.onResponse(pageOf("s3://bucket/late.csv", null).withPlanningReservation(released::incrementAndGet));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        SubscribableListener<Void> inflight = queue.refill(() -> false);
        assertTrue(started.await(10, TimeUnit.SECONDS));
        queue.close();
        release.countDown();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        inflight.addListener(done);
        done.actionGet(10, TimeUnit.SECONDS);
        assertBusy(() -> assertEquals(1, released.get()));
        assertNull("late page must not append after close", queue.nextSplit());
        assertFalse(queue.hasContinuation());
    }

    public void testFailRefillFencesLateSuccess() {
        AtomicInteger released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        queue.setRefill((cont, cancelled, listener) -> {
            listener.onFailure(new RuntimeException("listing failed"));
            listener.onResponse(pageOf("s3://bucket/late.csv", null).withPlanningReservation(released::incrementAndGet));
        });
        Exception failure = failureOf(queue.refill(() -> false));
        assertNotNull(failure);
        assertEquals("listing failed", failure.getMessage());
        assertEquals("late success refunds rather than leaking", 1, released.get());
        assertNull(queue.nextSplit());
        assertFalse(queue.hasContinuation());
    }

    public void testFirstPageReservationRefundsOnLastClaim() {
        AtomicInteger released = new AtomicInteger();
        ListingContinuation firstPage = new ListingContinuation(
            continuation("tok-1").seed(),
            new ListingResume("tok-1", 0, 0),
            null,
            released::incrementAndGet
        );
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            firstPage
        );
        assertEquals(0, released.get());
        assertNotNull(queue.nextSplit());
        assertEquals(0, released.get());
        assertNotNull(queue.nextSplit());
        assertEquals("last claim of page 1 refunds the discovery reservation", 1, released.get());
        assertEquals(0, queue.residentFiles());
    }

    public void testReorderBestFirstAscDescNullsAndMissingStats() {
        FileSplit low = splitWithLongRange("s3://bucket/low.parquet", "value", 1, 5);
        FileSplit mid = splitWithLongRange("s3://bucket/mid.parquet", "value", 10, 20);
        FileSplit high = splitWithLongRange("s3://bucket/high.parquet", "value", 30, 40);
        FileSplit unknown = fileSplit("s3://bucket/unknown.parquet");
        SplitStats.Builder nullBuilder = new SplitStats.Builder().rowCount(10);
        nullBuilder.addColumn("value", 10L, null, null, 8L);
        FileSplit allNull = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://bucket/nulls.parquet"),
            0,
            1024,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            nullBuilder.build()
        );

        // ASC NULLS LAST: [low, mid, high, unknown, allNull]
        ExternalSliceQueue ascLast = new ExternalSliceQueue(List.of(allNull, unknown, high, low, mid));
        ascLast.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, true, false));
        assertEquals(List.of(low, mid, high, unknown, allNull), ascLast.nextSplits(5));

        // DESC NULLS LAST: [high, mid, low, unknown, allNull]
        ExternalSliceQueue descLast = new ExternalSliceQueue(List.of(low, unknown, allNull, mid, high));
        descLast.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));
        assertEquals(List.of(high, mid, low, unknown, allNull), descLast.nextSplits(5));

        // ASC NULLS FIRST: [allNull, low, mid, high, unknown]
        ExternalSliceQueue ascFirst = new ExternalSliceQueue(List.of(unknown, high, low, allNull, mid));
        ascFirst.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, true, true));
        assertEquals(List.of(allNull, low, mid, high, unknown), ascFirst.nextSplits(5));

        // Continuation path also reorders initial splits before claims
        ExternalSliceQueue contQueue = new ExternalSliceQueue(List.of(low, high), continuation("tok-1"));
        contQueue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));
        assertSame(high, contQueue.nextSplit());
        assertSame(low, contQueue.nextSplit());
    }

    public void testReorderAfterClaimAssertsAndSubsequentPagesStayOrdered() {
        ExternalSliceQueue arrayQueue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.parquet"), fileSplit("s3://bucket/b.parquet"))
        );
        assertNotNull(arrayQueue.nextSplit());
        expectThrows(
            AssertionError.class,
            () -> arrayQueue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, true, false))
        );

        ExternalSliceQueue contQueue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.parquet"), fileSplit("s3://bucket/b.parquet")),
            continuation("tok-1")
        );
        assertNotNull(contQueue.nextSplit());
        expectThrows(
            AssertionError.class,
            () -> contQueue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, true, false))
        );

        // Paged listing: an ordering installed before claims sorts later pages and merges with non-empty pending
        FileSplit p1Low = splitWithLongRange("s3://bucket/p1_low.parquet", "value", 1, 5);
        FileSplit p1High = splitWithLongRange("s3://bucket/p1_high.parquet", "value", 10, 20);
        FileSplit p2Low = splitWithLongRange("s3://bucket/p2_low.parquet", "value", 2, 6);
        FileSplit p2High = splitWithLongRange("s3://bucket/p2_high.parquet", "value", 30, 40);
        FileSplit p3Mid = splitWithLongRange("s3://bucket/p3_mid.parquet", "value", 12, 18);
        FileSplit p3Highest = splitWithLongRange("s3://bucket/p3_highest.parquet", "value", 50, 60);
        ExternalSliceQueue paged = new ExternalSliceQueue(List.of(p1Low, p1High), continuation("tok-2"));
        paged.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));
        assertSame(p1High, paged.nextSplit());
        assertSame(p1Low, paged.nextSplit());
        paged.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(List.of(p2Low, p2High), 2, false, 0L, null, null, List.of())
            )
        );
        assertTrue(paged.refill(() -> false).isDone());
        // Merge a third page while p2High and p2Low are still pending
        paged.appendPageForTest(new SplitDiscoveryResult(List.of(p3Mid, p3Highest), 2, false, 0L, null, null, List.of()));
        assertSame(p3Highest, paged.nextSplit());
        assertSame(p2High, paged.nextSplit());
        assertSame(p3Mid, paged.nextSplit());
        assertSame(p2Low, paged.nextSplit());
    }

    public void testRankedMergePreservesPerPageLeasesAndResidentFiles() {
        AtomicInteger p1Released = new AtomicInteger();
        AtomicInteger p2Released = new AtomicInteger();
        AtomicInteger p3Released = new AtomicInteger();

        // Page 1 has two coalesced splits of 3 files and 1 file (4 resident files total).
        CoalescedSplit p1Mid = new CoalescedSplit(
            "test",
            List.of(
                splitWithLongRange("s3://bucket/p1_a.parquet", "value", 10, 20),
                splitWithLongRange("s3://bucket/p1_b.parquet", "value", 12, 18),
                splitWithLongRange("s3://bucket/p1_c.parquet", "value", 14, 16)
            )
        );
        CoalescedSplit p1Low = new CoalescedSplit("test", List.of(splitWithLongRange("s3://bucket/p1_d.parquet", "value", 1, 5)));
        ListingContinuation firstPage = new ListingContinuation(
            continuation("tok-1").seed(),
            new ListingResume("tok-1", 0, 0),
            null,
            p1Released::incrementAndGet
        );
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(p1Low, p1Mid), firstPage, 2, 0);
        queue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));
        assertEquals(4, queue.residentFiles());

        // Page 2 has 1 split (1 file) with the highest rank, so it jumps ahead of Page 1.
        FileSplit p2Highest = splitWithLongRange("s3://bucket/p2_high.parquet", "value", 50, 60);
        queue.appendPageForTest(
            new SplitDiscoveryResult(List.of(p2Highest), 1, false, 0L, null, null, List.of()).withPlanningReservation(
                p2Released::incrementAndGet
            )
        );
        assertEquals(5, queue.residentFiles());

        // Page 3 has 1 coalesced split (2 files) ranking between p1Mid (max 20) and p1Low (max 5).
        CoalescedSplit p3Between = new CoalescedSplit(
            "test",
            List.of(
                splitWithLongRange("s3://bucket/p3_a.parquet", "value", 6, 15),
                splitWithLongRange("s3://bucket/p3_b.parquet", "value", 7, 14)
            )
        );
        queue.appendPageForTest(
            new SplitDiscoveryResult(List.of(p3Between), 2, false, 0L, null, null, List.of()).withPlanningReservation(
                p3Released::incrementAndGet
            )
        );
        assertEquals(7, queue.residentFiles());

        // Polling p2Highest must refund only Page 2 and debit 1 file, leaving Page 1 (4) + Page 3 (2) = 6.
        assertSame(p2Highest, queue.nextSplit());
        assertEquals(1, p2Released.get());
        assertEquals(0, p1Released.get());
        assertEquals(0, p3Released.get());
        assertEquals(6, queue.residentFiles());

        // Polling p1Mid (3 files) leaves p1Low (1 file) queued, so Page 1 stays unreleased and 3 files remain.
        assertSame(p1Mid, queue.nextSplit());
        assertEquals(0, p1Released.get());
        assertEquals(0, p3Released.get());
        assertEquals(3, queue.residentFiles());

        // Polling p3Between (2 files) refunds Page 3, leaving only p1Low (1 file).
        assertSame(p3Between, queue.nextSplit());
        assertEquals(1, p3Released.get());
        assertEquals(0, p1Released.get());
        assertEquals(1, queue.residentFiles());

        // Polling p1Low refunds Page 1 and drains residentFiles to 0.
        assertSame(p1Low, queue.nextSplit());
        assertEquals(1, p1Released.get());
        assertEquals(0, queue.residentFiles());
    }

    public void testReorderConcurrentAppendDoesNotDropSplits() throws Exception {
        int extraPages = 16;
        List<ExternalSplit> initial = List.of(splitWithLongRange("s3://bucket/init.parquet", "value", 5, 10));
        ExternalSliceQueue queue = new ExternalSliceQueue(initial, continuation("tok-1"), 0, 0);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread appender = new Thread(() -> {
            try {
                start.await();
                for (int i = 1; i <= extraPages; i++) {
                    FileSplit split = splitWithLongRange("s3://bucket/p_" + i + ".parquet", "value", 10L * i, 10L * i + 5L);
                    queue.appendPageForTest(new SplitDiscoveryResult(List.of(split), 1, false, 0L, null, null, List.of()));
                }
            } catch (Throwable t) {
                error.set(t);
            }
        });
        appender.start();
        start.countDown();
        queue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));
        appender.join();
        assertNull(error.get());

        List<ExternalSplit> drained = new ArrayList<>();
        ExternalSplit next;
        while ((next = queue.nextSplit()) != null) {
            drained.add(next);
        }
        assertEquals(1 + extraPages, drained.size());
    }

    public void testReleaseClaimsWakesWaiter() {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv"), fileSplit("s3://bucket/b.csv")),
            continuation("tok-1")
        );
        assertEquals(2, queue.nextSplits(2).size());
        assertEquals(2, queue.claimed());
        SubscribableListener<Void> wait = queue.waitForNoClaimed();
        assertFalse(wait.isDone());
        queue.releaseClaims(1);
        assertFalse(wait.isDone());
        queue.releaseClaims(1);
        assertTrue(wait.isDone());
        assertEquals(0, queue.claimed());
    }

    public void testFanOutHandleClosedOnExhaustionDropAndFailure() {
        AtomicInteger closedOnExhaustion = new AtomicInteger();
        ExternalSliceQueue exhausted = new ExternalSliceQueue(List.of(), fanOutContinuation(1, closedOnExhaustion::incrementAndGet), 1, 1);
        exhausted.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", null)));
        assertTrue(exhausted.refill(() -> false).isDone());
        assertEquals(1, closedOnExhaustion.get());
        exhausted.close();
        assertEquals(1, closedOnExhaustion.get());

        AtomicInteger closedOnClose = new AtomicInteger();
        ExternalSliceQueue dropped = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            fanOutContinuation(1, closedOnClose::incrementAndGet),
            1,
            1
        );
        assertEquals(0, closedOnClose.get());
        dropped.close();
        assertEquals(1, closedOnClose.get());
        dropped.close();
        assertEquals(1, closedOnClose.get());

        AtomicInteger closedOnFailure = new AtomicInteger();
        ExternalSliceQueue failed = new ExternalSliceQueue(List.of(), fanOutContinuation(1, closedOnFailure::incrementAndGet), 1, 1);
        failed.setRefill((cont, cancelled, listener) -> listener.onFailure(new RuntimeException("slot failed")));
        assertNotNull(failureOf(failed.refill(() -> false)));
        assertEquals(1, closedOnFailure.get());
    }

    public void testFanOutHandleClosedOnTransitionOffFanOut() {
        AtomicInteger closedOnTailTransition = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            fanOutContinuation(1, closedOnTailTransition::incrementAndGet),
            0,
            0
        );
        AtomicInteger refillCalls = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            if (refillCalls.getAndIncrement() == 0) {
                listener.onResponse(pageOf("s3://bucket/b.csv", "tok-tail"));
            } else {
                listener.onResponse(pageOf("s3://bucket/c.csv", null));
            }
        });
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals("fanOut must close as soon as continuation transitions off fanOut", 1, closedOnTailTransition.get());
        assertTrue(queue.needsRefill() || queue.remaining() > 0);
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals(1, closedOnTailTransition.get());
        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
        queue.close();
        assertEquals(1, closedOnTailTransition.get());
    }

    public void testAppendedPagesRecordRefillScanStats() {
        ExternalPlanningIo io = new ExternalPlanningIo();
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 0, 0), io);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/p1.csv")), cont);

        FileSplit knownChild = new FileSplit("test", StoragePath.of("s3://bucket/p2a.csv"), 0, 256, "csv", Map.of(), Map.of());
        FileSplit unknownChild = new FileSplit("test", StoragePath.of("s3://bucket/p2b.csv"), 0, -1, "csv", Map.of(), Map.of());
        CoalescedSplit coalesced = new CoalescedSplit("test", List.of(knownChild, unknownChild));
        assertEquals(-1L, coalesced.estimatedSizeInBytes());
        SplitDiscoveryResult page2 = new SplitDiscoveryResult(List.of(coalesced), 2, false, 0L, null, null, List.of()).withResume(
            new ListingResume("tok-2", 2, 2)
        );

        FileSplit page3Split = new FileSplit("test", StoragePath.of("s3://bucket/p3.csv"), 0, 512, "csv", Map.of(), Map.of());
        // filesScanned == 0 proves appendPage uses result.filesScanned() directly without fileCount(page) fallback.
        SplitDiscoveryResult page3 = new SplitDiscoveryResult(List.of(page3Split), 0, false, 0L, null, null, List.of());

        AtomicInteger calls = new AtomicInteger();
        queue.setRefill((c, cancelled, listener) -> listener.onResponse(calls.getAndIncrement() == 0 ? page2 : page3));

        assertNotNull(queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertSame(coalesced, queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertSame(page3Split, queue.nextSplit());

        assertEquals(new ExternalPlanningIo.RefillScanStats(2, 3, 768L), io.snapshotAndResetRefillScanStats());
        assertEquals(new ExternalPlanningIo.RefillScanStats(0, 0, 0L), io.snapshotAndResetRefillScanStats());
        assertEquals(new ExternalPlanningIo.RefillPagingStats(2, 0), io.snapshotAndResetRefillPagingStats());
        assertEquals(new ExternalPlanningIo.RefillPagingStats(0, 0), io.snapshotAndResetRefillPagingStats());
    }

    public void testEmptyWaitCountedOnlyAtParkSiteNotLowWaterOrReadyPrefetch() {
        ExternalPlanningIo io = new ExternalPlanningIo();
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 0, 0), io);
        // lowWater = 1 so claiming the single initial split triggers a fire-and-forget low-water kick.
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/p1.csv")), cont, 1, 0);

        AtomicInteger refillCalls = new AtomicInteger();
        AtomicReference<ActionListener<SplitDiscoveryResult>> pendingRefill = new AtomicReference<>();
        FileSplit p2 = fileSplit("s3://bucket/p2.csv");
        FileSplit p3 = fileSplit("s3://bucket/p3.csv");
        queue.setRefill((c, cancelled, listener) -> {
            if (refillCalls.getAndIncrement() == 0) {
                // First refill (low-water kick) stays in flight.
                pendingRefill.set(listener);
            } else {
                // Second refill completes synchronously (ready/prefetched path).
                listener.onResponse(new SplitDiscoveryResult(List.of(p3), 1, false, 0L, null, null, List.of()));
            }
        });

        // Claiming p1 triggers a low-water kick; no consumer parked yet.
        assertNotNull(queue.nextSplit());
        assertEquals(new ExternalPlanningIo.RefillPagingStats(0, 0), io.snapshotAndResetRefillPagingStats());

        // Consumer calls refill while empty and the first refill is still in flight: genuinely parks.
        SubscribableListener<Void> parked = queue.refill(() -> false);
        assertFalse(parked.isDone());
        queue.recordEmptyWait();
        assertEquals(new ExternalPlanningIo.RefillPagingStats(0, 1), io.snapshotAndResetRefillPagingStats());

        // Complete page 2 (still has tok-2); refill page increments, no extra empty wait.
        pendingRefill.get()
            .onResponse(
                new SplitDiscoveryResult(List.of(p2), 1, false, 0L, null, null, List.of()).withResume(new ListingResume("tok-2", 1, 1))
            );
        assertTrue(parked.isDone());
        assertEquals(new ExternalPlanningIo.RefillPagingStats(1, 0), io.snapshotAndResetRefillPagingStats());

        // Claiming p2 with lowWater=1 triggers a synchronous low-water refill for p3: 1 refill page, 0 empty waits.
        assertSame(p2, queue.nextSplit());
        assertTrue(queue.refill(() -> false).isDone());
        assertSame(p3, queue.nextSplit());
        assertEquals(new ExternalPlanningIo.RefillPagingStats(1, 0), io.snapshotAndResetRefillPagingStats());
    }

    public void testAppendPageComputesRefillStatsOutsideQueueLock() throws Exception {
        ExternalPlanningIo io = new ExternalPlanningIo();
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 0, 0), io);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/p1.csv")), cont, 1, 0);

        AtomicBoolean armed = new AtomicBoolean();
        CountDownLatch enteredSum = new CountDownLatch(1);
        CountDownLatch releaseSum = new CountDownLatch(1);
        CountDownLatch driverClaimed = new CountDownLatch(1);
        AtomicBoolean heldLockDuringSum = new AtomicBoolean();
        AtomicBoolean releaseTimedOut = new AtomicBoolean();
        AtomicReference<ExternalSplit> claimed = new AtomicReference<>();
        FileSplit baseSplit = fileSplit("s3://bucket/p2.csv");
        ExternalSplit blockingSizeSplit = new ExternalSplit() {
            @Override
            public String sourceType() {
                return baseSplit.sourceType();
            }

            @Override
            public long estimatedSizeInBytes() {
                if (armed.get()) {
                    heldLockDuringSum.set(queue.holdsLockForTest());
                    enteredSum.countDown();
                    try {
                        releaseTimedOut.set(releaseSum.await(30, TimeUnit.SECONDS) == false);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return baseSplit.estimatedSizeInBytes();
            }

            @Override
            public void writeTo(org.elasticsearch.common.io.stream.StreamOutput out) {}

            @Override
            public String getWriteableName() {
                return baseSplit.getWriteableName();
            }
        };
        CoalescedSplit coalesced = new CoalescedSplit("test", List.of(blockingSizeSplit));
        SplitDiscoveryResult page2 = new SplitDiscoveryResult(List.of(coalesced), 1, false, 0L, null, null, List.of());
        armed.set(true);

        queue.setRefill((c, cancelled, listener) -> listener.onResponse(page2));

        AtomicReference<Exception> refillFailure = new AtomicReference<>();
        Thread refillThread = new Thread(() -> {
            try {
                queue.refill(() -> false).addListener(ActionListener.wrap(v -> {}, refillFailure::set));
            } catch (Exception e) {
                refillFailure.set(e);
            }
        }, "test-refill");
        Thread claimThread = new Thread(() -> {
            claimed.set(queue.nextSplit());
            driverClaimed.countDown();
        }, "test-claim");
        refillThread.start();
        try {
            assertTrue("refill must enter sumPreCoalesceSplits", enteredSum.await(30, TimeUnit.SECONDS));
            assertFalse("sumPreCoalesceSplits must not hold queue lock", heldLockDuringSum.get());
            claimThread.start();
            assertTrue(
                "driver must claim page-1 split while sumPreCoalesceSplits runs outside queue lock",
                driverClaimed.await(30, TimeUnit.SECONDS)
            );
            assertNotNull("driver must claim page-1 split", claimed.get());
            releaseSum.countDown();
            refillThread.join(30_000);
            claimThread.join(30_000);
            assertFalse("refill thread must finish", refillThread.isAlive());
            assertFalse("claim thread must finish", claimThread.isAlive());
            assertFalse("refill must not time out waiting for releaseSum", releaseTimedOut.get());
            assertNull(refillFailure.get());
            assertEquals(new ExternalPlanningIo.RefillScanStats(1, 1, 1024L), io.snapshotAndResetRefillScanStats());
        } finally {
            releaseSum.countDown();
            refillThread.join(5_000);
            claimThread.join(5_000);
        }
    }

    private static ListingContinuation fanOutContinuation(int slotIndex, Releasable fanOut) {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        return new ListingContinuation(seed, new ListingResume(null, 0, 0, slotIndex, fanOut));
    }

    private static Exception failureOf(SubscribableListener<Void> listener) {
        AtomicReference<Exception> failure = new AtomicReference<>();
        listener.addListener(ActionListener.wrap(v -> {}, failure::set));
        return failure.get();
    }

    private static ListingContinuation continuation(String token) {
        return continuation(token, null);
    }

    private static ListingContinuation continuation(String token, @Nullable Releasable fanOut) {
        return continuation(token, fanOut, null);
    }

    private static ListingContinuation continuation(String token, @Nullable Releasable fanOut, @Nullable Releasable firstLease) {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        return new ListingContinuation(
            seed,
            new ListingResume(token, 0, 0, fanOut == null ? ListingResume.NO_SLOT : 0, fanOut),
            null,
            firstLease
        );
    }

    private static SplitDiscoveryResult pageOf(String path, String nextToken) {
        return pageOf(path, nextToken, new String[0]);
    }

    private static SplitDiscoveryResult pageOf(String path, String nextToken, String... warnings) {
        FileSplit split = fileSplit(path);
        SplitDiscoveryResult result = new SplitDiscoveryResult(List.of(split), 1, false, 0L, null, null, List.of(warnings));
        return nextToken == null ? result : result.withResume(new ListingResume(nextToken, 1, 1));
    }

    @FunctionalInterface
    private interface SimplePrefetch {
        void load(
            ListingContinuation continuation,
            BooleanSupplier abortBeforeList,
            ActionListener<ExternalSliceQueue.PrefetchedPage> listener
        );
    }

    private static AtomicInteger wireRefillAndPlan(ExternalSliceQueue queue) {
        return wireRefillAndPlan(queue, null);
    }

    private static AtomicInteger wireRefillAndPlan(ExternalSliceQueue queue, @Nullable AtomicInteger lists) {
        AtomicInteger plans = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            if (lists != null) {
                lists.incrementAndGet();
            }
            listener.onResponse(pageOf("s3://bucket/b.csv", "tok-2"));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            plans.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/c.csv", null));
        });
        return plans;
    }

    private static void setPrefetch(ExternalSliceQueue queue, SimplePrefetch prefetch) {
        queue.setPrefetch((cont, abortBeforeList, listener) -> prefetch.load(cont, abortBeforeList, listener));
    }

    private static void setLatchedPrefetch(
        ExternalSliceQueue queue,
        CountDownLatch started,
        CountDownLatch release,
        Function<ListingContinuation, ExternalSliceQueue.PrefetchedPage> pageFn,
        AtomicReference<Thread> threadRef,
        AtomicReference<Throwable> errorOut
    ) {
        setPrefetch(queue, (cont, cancelled, listener) -> {
            if (started != null) {
                started.countDown();
            }
            Thread t = new Thread(() -> {
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    listener.onResponse(pageFn.apply(cont));
                } catch (Throwable err) {
                    if (errorOut != null) {
                        errorOut.set(err);
                    } else if (err instanceof Exception ex) {
                        listener.onFailure(ex);
                    }
                }
            });
            if (threadRef != null) {
                threadRef.set(t);
            }
            t.start();
        });
    }

    private static ExternalSliceQueue throwingPublisherQueue(
        Throwable failure,
        AtomicInteger res,
        AtomicInteger fanOut,
        AtomicInteger pageLease
    ) {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1", fanOut::incrementAndGet));
        queue.setPrefetchPublisher(page -> {
            assertFalse("publisher must run outside ExternalSliceQueue.lock", queue.holdsLockForTest());
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            throw (Error) failure;
        });
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                pageOf("s3://bucket/b.csv", "tok-2").withPlanningReservation(pageLease::incrementAndGet)
            )
        );
        queue.setPlanPage((page, cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/c.csv", null)));
        return queue;
    }

    private static ExternalSliceQueue.PrefetchedPage prefetchedWithRes(String nextToken, ListingResume listedFrom, AtomicInteger res) {
        return new ExternalSliceQueue.PrefetchedPage(
            FileList.EMPTY,
            new ListingResume(nextToken, 2, 2),
            List.of(),
            listedFrom,
            res::incrementAndGet,
            null,
            null
        );
    }

    private static ExternalSliceQueue.PrefetchedPage prefetched(String nextToken) {
        return prefetched(nextToken, "tok-2");
    }

    private static ExternalSliceQueue.PrefetchedPage prefetched(String nextToken, String listedFrom) {
        ListingResume resume = nextToken == null ? null : new ListingResume(nextToken, 1, 1);
        return new ExternalSliceQueue.PrefetchedPage(FileList.EMPTY, resume, List.of(), new ListingResume(listedFrom, 1, 1));
    }

    private static FileSplit fileSplit(String path) {
        return new FileSplit("test", StoragePath.of(path), 0, 1024, "parquet", Map.of(), Map.of());
    }

    private static FileSplit splitWithLongRange(String path, String column, long min, long max) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
        builder.addColumn(column, 0L, min, max, 8L);
        SplitStats stats = builder.build();
        return FileSplit.withSplitStats("test", StoragePath.of(path), 0, 1024, "parquet", Map.of(), Map.of(), null, stats);
    }

    public void testThrowingAbortHookStillCleansUpReservationsFanOutAndJoinedWaiter() throws Exception {
        for (Throwable failure : new Throwable[] { new RuntimeException("abort boom"), new AssertionError("abort assert boom") }) {
            // 1. dropPrefetch() via close(): leave split unclaimed so page lease is held until close().
            AtomicInteger closeFanOut = new AtomicInteger(), closePageLease = new AtomicInteger();
            ExternalSliceQueue closeQueue = abortHookQueue(failure, closeFanOut, closePageLease);
            closeQueue.setRefill((cont, cancelled, listener) -> fail("joined refill must wait on prefetch"));
            closeQueue.kickPrefetch();
            PlainActionFuture<Void> closeWaiter = new PlainActionFuture<>();
            closeQueue.refill(() -> false).addListener(closeWaiter);
            assertFalse(closeWaiter.isDone());
            assertEquals("page lease must still be held before close", 0, closePageLease.get());

            runExpectingAbortFailure(failure, closeQueue::close);
            assertEquals("close must close fanOut even if abort hook throws", 1, closeFanOut.get());
            assertEquals("close must refund page lease even if abort hook throws", 1, closePageLease.get());
            assertTrue("close must settle joined refill waiter even if abort hook throws", closeWaiter.isDone());
            assertNull(closeWaiter.actionGet(1, TimeUnit.SECONDS));

            // 2. failRefill(): must refund page leases, close fanOut, fail prefetch waiter and fail refill listener.
            AtomicInteger failFanOut = new AtomicInteger(), failPageLease = new AtomicInteger();
            ExternalSliceQueue failQueue = abortHookQueue(failure, failFanOut, failPageLease);
            IOException refillError = new IOException("refill failed");
            AtomicReference<ActionListener<SplitDiscoveryResult>> refillCallback = new AtomicReference<>();
            failQueue.setRefill((cont, cancelled, listener) -> {
                failQueue.registerPrefetchCancel(throwingAbortHook(failure));
                refillCallback.set(listener);
            });
            PlainActionFuture<Void> failListener = new PlainActionFuture<>();
            failQueue.refill(() -> false).addListener(failListener);
            assertNotNull(refillCallback.get());

            runExpectingAbortFailure(failure, () -> refillCallback.get().onFailure(refillError));
            assertEquals("failRefill must close fanOut even if abort hook throws", 1, failFanOut.get());
            assertEquals("failRefill must refund page lease even if abort hook throws", 1, failPageLease.get());
            assertTrue("failRefill must fail refill listener even if abort hook throws", failListener.isDone());
            UncategorizedExecutionException seen = expectThrows(
                UncategorizedExecutionException.class,
                () -> failListener.actionGet(1, TimeUnit.SECONDS)
            );
            assertSame(refillError, seen.getCause().getCause());
        }
    }

    public void testClosingAfterPrefetchFallbackBindsCancellationAndSucceeds() throws Exception {
        ExternalSliceQueue loadQueue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        CountDownLatch prefetchStarted = new CountDownLatch(1);
        CountDownLatch releasePrefetch = new CountDownLatch(1);
        BlockingQueue<Runnable> queuedTasks = new LinkedBlockingQueue<>();
        AtomicInteger loadsStartedAfterClose = new AtomicInteger();
        AtomicBoolean loadSawClosed = new AtomicBoolean();
        loadQueue.setRefill((cont, cancelled, listener) -> {
            if (cancelled.getAsBoolean()) {
                listener.onFailure(new TaskCancelledException("cancelled"));
                return;
            }
            queuedTasks.add(() -> {
                loadSawClosed.set(cancelled.getAsBoolean());
                if (cancelled.getAsBoolean()) {
                    listener.onFailure(new TaskCancelledException("cancelled"));
                    return;
                }
                loadsStartedAfterClose.incrementAndGet();
                listener.onResponse(pageOf("s3://bucket/post-close.csv", null));
            });
        });
        setPrefetch(loadQueue, (cont, cancelled, listener) -> {
            prefetchStarted.countDown();
            new Thread(() -> {
                try {
                    assertTrue(releasePrefetch.await(10, TimeUnit.SECONDS));
                    listener.onFailure(new CircuitBreakingException("test", 2, 1, CircuitBreaker.Durability.TRANSIENT));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(e);
                }
            }).start();
        });
        loadQueue.setPlanPage((page, cont, cancelled, listener) -> fail("aborted prefetch must not plan"));
        loadQueue.kickPrefetch();
        assertTrue(prefetchStarted.await(10, TimeUnit.SECONDS));

        PlainActionFuture<Void> loadFuture = new PlainActionFuture<>();
        loadQueue.refill(() -> false).addListener(loadFuture);
        releasePrefetch.countDown();
        Runnable queuedLoad = queuedTasks.poll(10, TimeUnit.SECONDS);
        assertNotNull(queuedLoad);
        loadQueue.close();
        queuedLoad.run();
        loadFuture.actionGet(10, TimeUnit.SECONDS);
        assertTrue("queued refill cancellation must observe queue.close()", loadSawClosed.get());
        assertEquals("closed queue must not execute LIST", 0, loadsStartedAfterClose.get());
    }

    public void testClosingBeforePrefetchPlanBindsCancellationAndSucceeds() throws Exception {
        ExternalSliceQueue planQueue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        BlockingQueue<Runnable> queuedPlans = new LinkedBlockingQueue<>();
        AtomicInteger plansStartedAfterClose = new AtomicInteger();
        AtomicBoolean planSawClosed = new AtomicBoolean();
        planQueue.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", "tok-2")));
        setPrefetch(planQueue, (cont, cancelled, listener) -> listener.onResponse(prefetched("tok-3")));
        planQueue.setPlanPage((page, cont, cancelled, listener) -> queuedPlans.add(() -> {
            planSawClosed.set(cancelled.getAsBoolean());
            if (cancelled.getAsBoolean()) {
                listener.onFailure(new TaskCancelledException("cancelled"));
                return;
            }
            plansStartedAfterClose.incrementAndGet();
            listener.onResponse(pageOf("s3://bucket/c.csv", null));
        }));
        assertTrue(planQueue.refill(() -> false).isDone());
        assertTrue(planQueue.hasPrefetchedPage());
        assertNotNull(planQueue.nextSplit());

        PlainActionFuture<Void> planFuture = new PlainActionFuture<>();
        planQueue.refill(() -> false).addListener(planFuture);
        Runnable queuedPlan = queuedPlans.poll(10, TimeUnit.SECONDS);
        assertNotNull(queuedPlan);
        planQueue.close();
        queuedPlan.run();
        planFuture.actionGet(10, TimeUnit.SECONDS);
        assertTrue("queued detached page planning cancellation must observe queue.close()", planSawClosed.get());
        assertEquals("closed queue must not plan detached page", 0, plansStartedAfterClose.get());
    }

    public void testDetachedPrefetchThrowingListingReleaseSettlesRefillListener() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        AtomicInteger leaseCloseCount = new AtomicInteger();
        Releasable throwingLease = () -> {
            leaseCloseCount.incrementAndGet();
            throw new RuntimeException("lease close boom");
        };
        ExternalSliceQueue.PrefetchedPage prefetchedPage = new ExternalSliceQueue.PrefetchedPage(
            FileList.EMPTY,
            new ListingResume("tok-2", 2, 2),
            List.of(),
            continuation("tok-1").resume(),
            throwingLease,
            null,
            null
        );
        queue.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/a.csv", "tok-1")));
        setPrefetch(queue, (cont, cancelled, listener) -> listener.onResponse(prefetchedPage));
        queue.setPlanPage((page, cont, cancelled, listener) -> { throw new IllegalStateException("plan entry boom"); });
        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(queue.hasPrefetchedPage());
        assertNotNull(queue.nextSplit());

        SubscribableListener<Void> refill = queue.refill(() -> false);
        assertTrue("refill listener must settle when detached prefetch release throws", refill.isDone());
        assertFalse("inFlight must clear after detached prefetch failure", queue.isRefillInFlight());
        assertEquals("listing lease must close once", 1, leaseCloseCount.get());
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        refill.addListener(future);
        IllegalStateException seen = expectThrows(IllegalStateException.class, () -> future.actionGet(1, TimeUnit.SECONDS));
        assertEquals("plan entry boom", seen.getMessage());
        assertEquals(1, seen.getSuppressed().length);
        assertEquals("lease close boom", seen.getSuppressed()[0].getMessage());
        queue.close();
    }

    public void testClosedDemandRefillWithCancelledSeedFailsWithTaskCancelled() throws Exception {
        AtomicBoolean seedCancelled = new AtomicBoolean(false);
        ListingContinuation base = continuation("tok-1");
        ListingContinuation seeded = new ListingContinuation(
            base.seed().withLive(seedCancelled::get, PlanningMemory.NONE),
            base.resume(),
            base.planningIo(),
            base.planningReservation(),
            base.reducing()
        );
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), seeded, 1, 0);
        AtomicReference<ActionListener<SplitDiscoveryResult>> pendingListener = new AtomicReference<>();
        queue.setRefill((cont, cancelled, listener) -> pendingListener.set(listener));

        PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(refillFuture);
        ActionListener<SplitDiscoveryResult> listener = pendingListener.get();
        assertNotNull(listener);

        seedCancelled.set(true);
        queue.close();
        listener.onFailure(new TaskCancelledException("seed cancelled"));

        expectThrows(TaskCancelledException.class, () -> refillFuture.actionGet(10, TimeUnit.SECONDS));
    }

    public void testForRemotePullStreamsBatchesWarningsAndEof() throws Exception {
        FileSplit initial = fileSplit("s3://bucket/init.parquet");
        FileSplit b1 = fileSplit("s3://bucket/b1.parquet");
        FileSplit b2 = fileSplit("s3://bucket/b2.parquet");
        BlockingQueue<ActionListener<ExternalSliceQueue.RemoteBatch>> refills = new LinkedBlockingQueue<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(List.of(initial), (cancelled, listener) -> refills.add(listener), 0);

        assertSame(initial, queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.needsRefill());

        PlainActionFuture<Void> f1 = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(f1);
        ActionListener<ExternalSliceQueue.RemoteBatch> l1 = refills.poll(5, TimeUnit.SECONDS);
        assertNotNull(l1);
        l1.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(), false, List.of()));
        f1.actionGet(5, TimeUnit.SECONDS);
        assertNull(queue.nextSplit());
        assertTrue(queue.needsRefill());

        PlainActionFuture<Void> f2 = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(f2);
        ActionListener<ExternalSliceQueue.RemoteBatch> l2 = refills.poll(5, TimeUnit.SECONDS);
        assertNotNull(l2);
        l2.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(b1, b2), false, List.of("warn-remote")));
        f2.actionGet(5, TimeUnit.SECONDS);
        assertEquals(List.of("warn-remote"), queue.takePageWarnings());
        assertSame(b1, queue.nextSplit());
        assertSame(b2, queue.nextSplit());
        assertNull(queue.nextSplit());
        assertTrue(queue.needsRefill());

        PlainActionFuture<Void> f3 = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(f3);
        ActionListener<ExternalSliceQueue.RemoteBatch> l3 = refills.poll(5, TimeUnit.SECONDS);
        assertNotNull(l3);
        l3.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(), true, List.of()));
        f3.actionGet(5, TimeUnit.SECONDS);
        assertFalse(queue.needsRefill());
        assertEquals(3, queue.totalSlices());
        queue.close();
    }

    public void testForRemotePullFailureAndClose() {
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(
            List.of(),
            (cancelled, listener) -> listener.onFailure(new IOException("broker down")),
            1
        );
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(future);
        UncategorizedExecutionException thrown = expectThrows(
            UncategorizedExecutionException.class,
            () -> future.actionGet(5, TimeUnit.SECONDS)
        );
        Throwable cause = ExceptionsHelper.unwrap(thrown, IOException.class);
        assertNotNull(cause);
        assertEquals("broker down", cause.getMessage());
        assertTrue("failRefill keeps needsRefill true so subsequent callers observe the failure", queue.needsRefill());
        queue.close();
    }

    public void testForRemotePullCloseSetsLoaderCancellationSupplier() throws Exception {
        AtomicReference<BooleanSupplier> loaderCancel = new AtomicReference<>();
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> pending = new AtomicReference<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(List.of(), (cancelled, listener) -> {
            loaderCancel.set(cancelled);
            pending.set(listener);
        }, 0);

        PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(refillFuture);
        assertNotNull(loaderCancel.get());
        assertFalse(loaderCancel.get().getAsBoolean());

        queue.close();
        assertTrue(
            "closing a remote-pull queue must mark loader cancellation supplier true even when caller isCancelled is false",
            loaderCancel.get().getAsBoolean()
        );
        pending.get().onFailure(new TaskCancelledException("closed"));
        refillFuture.actionGet(5, TimeUnit.SECONDS);
    }

    public void testForRemotePullReorderRanksAndMergesRemoteBatches() throws Exception {
        FileSplit initLow = splitWithLongRange("s3://bucket/init_low.parquet", "value", 1, 5);
        FileSplit initHigh = splitWithLongRange("s3://bucket/init_high.parquet", "value", 10, 20);
        FileSplit b1Low = splitWithLongRange("s3://bucket/b1_low.parquet", "value", 2, 6);
        FileSplit b1High = splitWithLongRange("s3://bucket/b1_high.parquet", "value", 30, 40);
        FileSplit b2Mid = splitWithLongRange("s3://bucket/b2_mid.parquet", "value", 12, 18);
        FileSplit b2Highest = splitWithLongRange("s3://bucket/b2_highest.parquet", "value", 50, 60);
        BlockingQueue<ActionListener<ExternalSliceQueue.RemoteBatch>> refills = new LinkedBlockingQueue<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(
            List.of(initLow, initHigh),
            (cancelled, listener) -> refills.add(listener),
            2
        );
        queue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));

        // Claim initHigh; initLow remains (<= lowWater=2) and triggers low-water refill of batch 1.
        assertSame(initHigh, queue.nextSplit());
        ActionListener<ExternalSliceQueue.RemoteBatch> l1 = refills.poll(5, TimeUnit.SECONDS);
        assertNotNull(l1);
        l1.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(b1Low, b1High), false, List.of()));

        // b1High (30..40) must rank ahead of pending initLow (1..5) and b1Low (2..6); claiming it
        // leaves 2 pending (<= lowWater=2), triggering low-water refill of batch 2 while non-empty.
        assertSame(b1High, queue.nextSplit());
        ActionListener<ExternalSliceQueue.RemoteBatch> l2 = refills.poll(5, TimeUnit.SECONDS);
        assertNotNull(l2);
        l2.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(b2Mid, b2Highest), true, List.of()));

        assertSame(b2Highest, queue.nextSplit());
        assertSame(b2Mid, queue.nextSplit());
        assertSame(b1Low, queue.nextSplit());
        assertSame(initLow, queue.nextSplit());
        assertNull(queue.nextSplit());
        assertFalse(queue.needsRefill());
        assertEquals(6, queue.totalSlices());
        queue.close();

        // Empty initial splits + reorder still ranks later remote batches.
        BlockingQueue<ActionListener<ExternalSliceQueue.RemoteBatch>> emptyRefills = new LinkedBlockingQueue<>();
        ExternalSliceQueue emptyInitQueue = ExternalSliceQueue.forRemotePull(
            List.of(),
            (cancelled, listener) -> emptyRefills.add(listener),
            0
        );
        emptyInitQueue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, true, false));
        PlainActionFuture<Void> fEmpty = new PlainActionFuture<>();
        emptyInitQueue.refill(() -> false).addListener(fEmpty);
        ActionListener<ExternalSliceQueue.RemoteBatch> lEmpty = emptyRefills.poll(5, TimeUnit.SECONDS);
        assertNotNull(lEmpty);
        lEmpty.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(b1High, b1Low), true, List.of()));
        fEmpty.actionGet(5, TimeUnit.SECONDS);
        assertSame(b1Low, emptyInitQueue.nextSplit());
        assertSame(b1High, emptyInitQueue.nextSplit());
        assertNull(emptyInitQueue.nextSplit());
        emptyInitQueue.close();
    }

    public void testNextSplitsForBrokerDoesNotRegisterLocalClaims() {
        FileSplit s1 = fileSplit("s3://bucket/s1.parquet");
        FileSplit s2 = fileSplit("s3://bucket/s2.parquet");
        AtomicInteger p1Released = new AtomicInteger();
        AtomicInteger p2Released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1", null, p1Released::incrementAndGet), 0, 1);
        assertEquals(1, p1Released.get());

        queue.appendPageForTest(
            new SplitDiscoveryResult(List.of(s1, s2), 2, false, 0L, null, null, List.of()).withPlanningReservation(
                p2Released::incrementAndGet
            )
        );
        assertEquals(2, queue.residentFiles());

        assertEquals(List.of(s1), queue.nextSplitsForBroker(1));
        assertEquals(0, queue.claimed());
        assertTrue(queue.waitForNoClaimed().isDone());
        assertEquals(1, queue.residentFiles());
        assertEquals(0, p2Released.get());

        assertEquals(List.of(s2), queue.nextSplitsForBroker(1));
        assertEquals(0, queue.claimed());
        assertTrue(queue.waitForNoClaimed().isDone());
        assertEquals(0, queue.residentFiles());
        assertEquals(1, p2Released.get());
        queue.close();
    }

    public void testEmptyInitialQueueReleasesPageOneLeaseAndNextSplitsBoundsResidentFiles() {
        FileSplit s1 = fileSplit("s3://bucket/s1.parquet");
        FileSplit s2 = fileSplit("s3://bucket/s2.parquet");
        FileSplit s3 = fileSplit("s3://bucket/s3.parquet");
        AtomicInteger p1Released = new AtomicInteger();
        AtomicInteger p2Released = new AtomicInteger();
        AtomicInteger p3Released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1", null, p1Released::incrementAndGet), 0, 1);
        assertEquals("empty initial queue must release page-1 lease immediately", 1, p1Released.get());
        assertEquals(0, queue.remaining());
        assertEquals(0, queue.residentFiles());
        assertTrue(queue.needsRefill());

        queue.appendPageForTest(
            new SplitDiscoveryResult(List.of(s1, s2), 2, false, 0L, null, null, List.of()).withResume(new ListingResume("tok-2", 2, 2))
                .withPlanningReservation(p2Released::incrementAndGet)
        );
        assertEquals(2, queue.residentFiles());
        assertEquals(0, p2Released.get());

        assertEquals(List.of(s1), queue.nextSplits(1));
        assertEquals(1, queue.residentFiles());
        assertEquals(0, p2Released.get());

        assertEquals(List.of(s2), queue.nextSplits(1));
        assertEquals(0, queue.residentFiles());
        assertEquals(1, p2Released.get());

        queue.appendPageForTest(
            new SplitDiscoveryResult(List.of(s3), 1, false, 0L, null, null, List.of()).withPlanningReservation(p3Released::incrementAndGet)
        );
        assertEquals(1, queue.residentFiles());
        assertEquals(0, p3Released.get());

        assertEquals(List.of(s3), queue.nextSplits(2));
        assertEquals(0, queue.residentFiles());
        assertEquals(1, p3Released.get());
        assertFalse(queue.needsRefill());
        queue.close();
    }

    public void testLowWaterNeverExceedsTwoActivePagesOrThreeResidentPages() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 3, 0);
        queue.enableStrictResidency();
        AtomicInteger nextPage = new AtomicInteger(2);
        AtomicInteger prefetchLeases = new AtomicInteger();
        AtomicInteger planLeases = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePage(p, p < 6 ? "tok-" + (p + 1) : null, planLeases));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePrefetch(p, p < 6 ? "tok-" + (p + 1) : null, cont.resume(), prefetchLeases));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            int p = Integer.parseInt(page.files().path(0).toString().replaceAll(".*page-(\\d+)-.*", "$1"));
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            listener.onResponse(twoFilePage(p, page.resume() == null ? null : page.resume().token(), planLeases));
        });

        int peakActive = 0;
        int peakResidentPages = 0;
        int peakResidentFiles = 0;
        List<ExternalSplit> served = new ArrayList<>();
        while (true) {
            ExternalSliceQueue.ListingState state = queue.listingState();
            if (state.remaining() == 0) {
                if (state.needsRefill() == false) {
                    break;
                }
                assertNull(failureOf(queue.refill(() -> false)));
            } else {
                served.addAll(queue.nextSplits(1));
            }
            peakActive = Math.max(peakActive, queue.activePageCount());
            peakResidentPages = Math.max(peakResidentPages, queue.activePageCount() + (queue.hasPrefetchedPage() ? 1 : 0));
            peakResidentFiles = Math.max(peakResidentFiles, queue.residentFiles());
        }

        assertEquals(10, served.size());
        assertTrue("expected <= 2 active pages, got " + peakActive, peakActive <= 2);
        assertTrue("expected <= 3 resident pages, got " + peakResidentPages, peakResidentPages <= 3);
        assertTrue("expected <= 4 resident files, got " + peakResidentFiles, peakResidentFiles <= 4);
        assertEquals(0, queue.residentFiles());
        assertEquals(0, queue.activePageCount());
        assertEquals(0, prefetchLeases.get());
        assertEquals(0, planLeases.get());
        queue.close();
    }

    public void testTightDiscoveredCapDefersSpeculativePromotionAndBackgroundRefill() {
        // Subcase A: prefetched page stays deferred while pending holds splits and cap == pageSize (2).
        ExternalSliceQueue prefetchedQueue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 3, 0);
        prefetchedQueue.enableStrictResidency();
        prefetchedQueue.setMaxDiscoveredFiles(() -> 2);
        AtomicInteger nextPage = new AtomicInteger(2);
        AtomicInteger prefetchLeases = new AtomicInteger();
        AtomicInteger planLeases = new AtomicInteger();
        prefetchedQueue.setRefill((cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePage(p, p < 6 ? "tok-" + (p + 1) : null, planLeases));
        });
        setPrefetch(prefetchedQueue, (cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePrefetch(p, p < 6 ? "tok-" + (p + 1) : null, cont.resume(), prefetchLeases));
        });
        prefetchedQueue.setPlanPage((page, cont, cancelled, listener) -> {
            if (prefetchedQueue.residentFiles() + page.files().fileCount() > 2) {
                listener.onFailure(new DiscoveredFilesLimitException(prefetchedQueue.residentFiles() + page.files().fileCount(), 2, true));
                return;
            }
            int p = Integer.parseInt(page.files().path(0).toString().replaceAll(".*page-(\\d+)-.*", "$1"));
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            listener.onResponse(twoFilePage(p, page.resume() == null ? null : page.resume().token(), planLeases));
        });

        List<ExternalSplit> served = new ArrayList<>();
        int peakResidentFiles = 0;
        while (true) {
            ExternalSliceQueue.ListingState state = prefetchedQueue.listingState();
            if (state.remaining() == 0) {
                if (state.needsRefill() == false) {
                    break;
                }
                assertNull(failureOf(prefetchedQueue.refill(() -> false)));
            } else {
                served.addAll(prefetchedQueue.nextSplits(1));
            }
            peakResidentFiles = Math.max(peakResidentFiles, prefetchedQueue.residentFiles());
        }
        assertEquals(10, served.size());
        assertEquals(2, peakResidentFiles);
        assertEquals(0, prefetchLeases.get());
        assertEquals(0, planLeases.get());
        prefetchedQueue.close();

        // Subcase B: background direct refill hitting resident + page > cap retains the listed page in prefetched
        // instead of discarding and re-listing a stateful slot.
        ExternalSliceQueue bgQueue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/p1-a.csv"), fileSplit("s3://bucket/p1-b.csv")),
            continuation("tok-2"),
            2,
            0
        );
        bgQueue.enableStrictResidency();
        bgQueue.setMaxDiscoveredFiles(() -> 2);
        AtomicInteger bgCalls = new AtomicInteger();
        AtomicInteger listedLeases = new AtomicInteger();
        AtomicInteger bgPlanLeases = new AtomicInteger();
        bgQueue.setRefill((cont, cancelled, listener) -> {
            if (bgCalls.incrementAndGet() > 1) {
                throw new AssertionError("stateful slot [" + cont.resume().token() + "] must not be re-listed");
            }
            ExternalSliceQueue.PrefetchedPage page2 = twoFilePrefetch(2, null, cont.resume(), listedLeases);
            FileSplitProvider.ListedPage listed = new FileSplitProvider.ListedPage(
                page2.files(),
                page2.resume(),
                page2.warnings(),
                page2.listingReservation()
            );
            assertTrue(bgQueue.deferListedPageIfCapExceeded(cont, listed));
            listener.onResponse(null);
        });
        bgQueue.setPlanPage((page, cont, cancelled, listener) -> {
            assertTrue(bgQueue.residentFiles() + page.files().fileCount() <= 2);
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            listener.onResponse(twoFilePage(2, null, bgPlanLeases));
        });

        assertNotNull(bgQueue.nextSplit());
        assertEquals("background refill ran once and retained listed page in prefetched", 1, bgCalls.get());
        assertTrue(bgQueue.hasPrefetchedPage());
        assertEquals("retained listed page keeps its reservation until planned", 1, listedLeases.get());
        assertNotNull(bgQueue.nextSplit());
        assertEquals("draining page 1 planned retained page without re-invoking refill", 1, bgCalls.get());
        assertFalse(bgQueue.hasPrefetchedPage());
        assertEquals(0, listedLeases.get());
        assertEquals(2, bgQueue.residentFiles());
        assertEquals(2, bgQueue.nextSplits(2).size());
        assertEquals(0, bgQueue.residentFiles());
        assertEquals(0, bgPlanLeases.get());
        assertFalse(bgQueue.needsRefill());
        bgQueue.close();
    }

    public void testDefaultNonStrictResidencyPreservesSingleNodeOverlap() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(fileSplit("s3://bucket/p1-a.csv")), continuation("tok-2"), 2, 0);
        assertFalse(queue.strictResidency());
        queue.appendPageForTest(twoFilePage(2, "tok-3", new AtomicInteger()));
        assertEquals(2, queue.activePageCount());

        AtomicInteger prefetchCalls = new AtomicInteger();
        setPrefetch(queue, (cont, cancelled, listener) -> {
            prefetchCalls.incrementAndGet();
            listener.onResponse(twoFilePrefetch(3, null, cont.resume(), new AtomicInteger()));
        });
        queue.kickPrefetch();
        assertEquals("non-strict queue still prefetches with 2 active pages", 1, prefetchCalls.get());
        assertTrue(queue.hasPrefetchedPage());
        queue.close();
    }

    private static SplitDiscoveryResult twoFilePage(int pageNum, @Nullable String nextToken, AtomicInteger heldLeases) {
        heldLeases.incrementAndGet();
        List<ExternalSplit> splits = List.of(
            fileSplit("s3://bucket/page-" + pageNum + "-a.csv"),
            fileSplit("s3://bucket/page-" + pageNum + "-b.csv")
        );
        SplitDiscoveryResult result = new SplitDiscoveryResult(splits, 2, false, 0L, null, null, List.of()).withPlanningReservation(
            heldLeases::decrementAndGet
        );
        return nextToken == null ? result : result.withResume(new ListingResume(nextToken, pageNum * 2, pageNum * 2));
    }

    private static ExternalSliceQueue.PrefetchedPage twoFilePrefetch(
        int pageNum,
        @Nullable String nextToken,
        ListingResume listedFrom,
        AtomicInteger heldLeases
    ) {
        heldLeases.incrementAndGet();
        FileList files = GlobExpander.truncatedFileListOf(
            List.of(
                new StorageEntry(StoragePath.of("s3://bucket/page-" + pageNum + "-a.csv"), 10, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://bucket/page-" + pageNum + "-b.csv"), 10, Instant.EPOCH)
            ),
            "s3://bucket/*.csv"
        );
        ListingResume resume = nextToken == null ? null : new ListingResume(nextToken, pageNum * 2, pageNum * 2);
        return new ExternalSliceQueue.PrefetchedPage(files, resume, List.of(), listedFrom, heldLeases::decrementAndGet, null, null);
    }

    public void testFinishAppendNullResumeAbandonsPrefetchAndClosesFanOut() throws Exception {
        // Case A: planPage returns covered-demand (resume == null) after consuming prefetch -> closes fanOut & clears continuation.
        AtomicInteger fanOutA = new AtomicInteger();
        ExternalSliceQueue qA = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            continuation("tok-1", fanOutA::incrementAndGet),
            1,
            0
        );
        AtomicInteger planReleaseA = new AtomicInteger();
        setPrefetch(qA, (cont, cancelled, listener) -> listener.onResponse(prefetchedWithRes("tok-2", cont.resume(), planReleaseA)));
        qA.setPlanPage((page, cont, cancelled, listener) -> {
            if (page.listingReservation() != null) {
                page.listingReservation().close();
            }
            listener.onResponse(pageOf("s3://bucket/b.csv", null));
        });
        qA.kickPrefetch();
        assertTrue(qA.hasPrefetchedPage());
        assertNotNull(qA.nextSplit());
        PlainActionFuture<Void> futA = new PlainActionFuture<>();
        qA.refill(() -> false).addListener(futA);
        futA.actionGet(10, TimeUnit.SECONDS);
        assertFalse(qA.hasContinuation());
        assertEquals("covered-demand null resume must close fanOut", 1, fanOutA.get());
        assertEquals(1, planReleaseA.get());
        qA.close();

        // Case B: stored prefetch still present when loadAndAppend finishes with null resume -> must drop prefetch & release its lease.
        AtomicInteger fanOutB = new AtomicInteger();
        AtomicInteger prefetchLeaseB = new AtomicInteger();
        ExternalSliceQueue qB = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            continuation("tok-1", fanOutB::incrementAndGet),
            1,
            0
        );
        setPrefetch(qB, (cont, cancelled, listener) -> listener.onResponse(prefetchedWithRes("tok-2", cont.resume(), prefetchLeaseB)));
        qB.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/b.csv", null)));
        qB.kickPrefetch();
        assertTrue(qB.hasPrefetchedPage());
        assertNotNull(qB.nextSplit());
        PlainActionFuture<Void> futB = new PlainActionFuture<>();
        qB.refill(() -> false).addListener(futB);
        futB.actionGet(10, TimeUnit.SECONDS);
        assertFalse(qB.hasContinuation());
        assertFalse("null resume must drop any stored prefetch", qB.hasPrefetchedPage());
        assertEquals("dropped prefetch must release its listing reservation", 1, prefetchLeaseB.get());
        assertEquals("null resume must close fanOut", 1, fanOutB.get());
        qB.close();
    }

    private static ExternalSliceQueue abortHookQueue(Throwable failure, AtomicInteger fanOut, AtomicInteger pageLease) {
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            continuation("tok-1", fanOut::incrementAndGet, pageLease::incrementAndGet),
            1,
            0
        );
        setPrefetch(queue, (cont, cancelled, listener) -> queue.registerPrefetchCancel(throwingAbortHook(failure)));
        return queue;
    }

    private static Releasable throwingAbortHook(Throwable failure) {
        return () -> {
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            throw (AssertionError) failure;
        };
    }

    private static void runExpectingAbortFailure(Throwable failure, Runnable action) {
        if (failure instanceof RuntimeException) {
            action.run();
        } else {
            assertSame(failure, expectThrows(AssertionError.class, action::run));
        }
    }

    public void testSkipPlanStopsNextSplitAndRefillViaCloseDistinctFromSplitThresholdSkip() throws Exception {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, false);
        try (SharedNumericThreshold threshold = supplier.get()) {
            DynamicThreshold dynamic = new DynamicThreshold("v", ElementType.LONG, true, false, threshold);
            AtomicInteger pageLeaseReleased = new AtomicInteger();
            AtomicInteger listCalls = new AtomicInteger();
            ExternalSliceQueue queue = new ExternalSliceQueue(
                List.of(
                    splitWithLongRange("s3://bucket/a.parquet", "v", 1L, 5L),
                    splitWithLongRange("s3://bucket/b.parquet", "v", 10L, 15L),
                    splitWithLongRange("s3://bucket/c.parquet", "v", 20L, 30L)
                ),
                continuation("tok-1", null, pageLeaseReleased::incrementAndGet),
                1,
                0
            );
            queue.reorder(SplitThresholdSkip.bestFirstOrder("v", ElementType.LONG, true, false));
            queue.setThresholdSkip(split -> SplitThresholdSkip.dominated(split, dynamic));
            queue.setSkipPlan(threshold::noFurtherCandidates);
            queue.setRefill((cont, cancelled, listener) -> {
                listCalls.incrementAndGet();
                listener.onResponse(pageOf("s3://bucket/c.parquet", null));
            });

            assertNotNull(queue.nextSplit());
            assertEquals("lease stays held while b.parquet remains pending", 0, pageLeaseReleased.get());

            threshold.markNoFurtherCandidates();
            assertNull("skipPlan must stop before draining b.parquet", queue.nextSplit());
            assertTrue("nextSplits must return empty after skipPlan", queue.nextSplits(2).isEmpty());
            assertEquals(
                "TopN page-stop must close queue instead of counting pending splits as SplitThresholdSkip",
                0,
                queue.skippedByThreshold()
            );
            assertTrue("refill with skipPlan must settle immediately", queue.refill(() -> false).isDone());
            assertEquals("skipPlan must not issue subsequent LISTs", 0, listCalls.get());
            assertEquals("queue.close() must refund held page lease", 1, pageLeaseReleased.get());
            assertEquals(0, queue.remaining());
            assertEquals(0, queue.residentFiles());
            assertFalse(queue.hasContinuation());
        }
    }

    public void testLowWaterKickWithJoinedWaiterSettlesCleanlyOnExplicitCloseAndLateCancel() throws Exception {
        AtomicInteger pageLeaseReleased = new AtomicInteger();
        AtomicBoolean lateTaskCancel = new AtomicBoolean(false);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.parquet"), fileSplit("s3://bucket/b.parquet")),
            continuation("tok-1", null, pageLeaseReleased::incrementAndGet),
            1,
            0
        );
        queue.setCancelled(lateTaskCancel::get);
        AtomicReference<BooleanSupplier> recordedCancelled = new AtomicReference<>();
        AtomicReference<ActionListener<SplitDiscoveryResult>> callback = new AtomicReference<>();
        queue.setRefill((cont, cancelled, listener) -> {
            recordedCancelled.set(cancelled);
            callback.set(listener);
        });

        assertNotNull(queue.nextSplit());
        assertTrue("low-water poll must start refill", queue.isRefillInFlight());
        assertEquals("page lease must stay held while b.parquet remains pending", 0, pageLeaseReleased.get());

        PlainActionFuture<Void> joinedWaiter = new PlainActionFuture<>();
        queue.refill(() -> false).addListener(joinedWaiter);
        assertFalse(joinedWaiter.isDone());

        queue.close();
        assertEquals("close must release held page lease", 1, pageLeaseReleased.get());
        assertEquals(0, queue.residentFiles());
        assertEquals(0, queue.remaining());
        assertTrue("in-flight refill cancellation signal must observe close", recordedCancelled.get().getAsBoolean());

        callback.get().onFailure(new TaskCancelledException("cancelled"));
        assertTrue("joined waiter must settle on late cancellation callback", joinedWaiter.isDone());
        assertNull("explicit close must not fail joined waiter as cancelled", joinedWaiter.actionGet(1, TimeUnit.SECONDS));
    }

    public void testSkipPlanThrowingCloseSettlesDemandRefillListener() throws Exception {
        for (Throwable failure : new Throwable[] { new RuntimeException("abort boom"), new AssertionError("abort assert boom") }) {
            // 1. finishAppend drop path on skipPlan:
            AtomicInteger finishFanOut = new AtomicInteger(), finishPageLease = new AtomicInteger();
            AtomicBoolean finishSkip = new AtomicBoolean(false);
            ExternalSliceQueue finishQueue = new ExternalSliceQueue(
                List.of(),
                continuation("tok-1", finishFanOut::incrementAndGet, finishPageLease::incrementAndGet),
                1,
                0
            );
            finishQueue.setSkipPlan(finishSkip::get);
            AtomicReference<ActionListener<SplitDiscoveryResult>> finishCallback = new AtomicReference<>();
            finishQueue.setRefill((cont, cancelled, listener) -> {
                finishQueue.registerPrefetchCancel(throwingAbortHook(failure));
                finishCallback.set(listener);
            });
            PlainActionFuture<Void> finishWaiter = new PlainActionFuture<>();
            finishQueue.refill(() -> false).addListener(finishWaiter);
            finishSkip.set(true);
            runExpectingAbortFailure(failure, () -> finishCallback.get().onResponse(pageOf("s3://bucket/drop.parquet", null)));
            assertEquals(1, finishFanOut.get());
            assertEquals(1, finishPageLease.get());
            assertTrue("demand refill waiter must settle when finishAppend close throws", finishWaiter.isDone());
            assertNull(finishWaiter.actionGet(1, TimeUnit.SECONDS));

            // 2. handleAsyncRefillFailure path on skipPlan:
            AtomicInteger failFanOut = new AtomicInteger(), failPageLease = new AtomicInteger();
            AtomicBoolean failSkip = new AtomicBoolean(false);
            ExternalSliceQueue cancelQueue = new ExternalSliceQueue(
                List.of(),
                continuation("tok-2", failFanOut::incrementAndGet, failPageLease::incrementAndGet),
                1,
                0
            );
            cancelQueue.setSkipPlan(failSkip::get);
            AtomicReference<ActionListener<SplitDiscoveryResult>> cancelCallback = new AtomicReference<>();
            cancelQueue.setRefill((cont, cancelled, listener) -> {
                cancelQueue.registerPrefetchCancel(throwingAbortHook(failure));
                cancelCallback.set(listener);
            });
            PlainActionFuture<Void> cancelWaiter = new PlainActionFuture<>();
            cancelQueue.refill(() -> false).addListener(cancelWaiter);
            failSkip.set(true);
            runExpectingAbortFailure(failure, () -> cancelCallback.get().onFailure(new TaskCancelledException("cancelled")));
            assertEquals(1, failFanOut.get());
            assertEquals(1, failPageLease.get());
            assertTrue("demand refill waiter must settle when handleAsyncRefillFailure close throws", cancelWaiter.isDone());
            assertNull(cancelWaiter.actionGet(1, TimeUnit.SECONDS));
        }
    }

    public void testSkipPlanCancellationInFlightSettlesCleanlyWhileTaskCancelFails() throws Exception {
        AtomicInteger released = new AtomicInteger();
        AtomicBoolean skip = new AtomicBoolean(false);
        ExternalSliceQueue q = new ExternalSliceQueue(List.of(), continuation("tok-1", null, released::incrementAndGet), 1, 0);
        q.setSkipPlan(skip::get);
        CountDownLatch inList = new CountDownLatch(1), releaseList = new CountDownLatch(1);
        AtomicBoolean sawCancelled = new AtomicBoolean(false);
        AtomicReference<Thread> listThread = new AtomicReference<>();
        q.setRefill((cont, cancelled, listener) -> {
            inList.countDown();
            Thread t = new Thread(() -> {
                try {
                    assertTrue(releaseList.await(10, TimeUnit.SECONDS));
                    sawCancelled.set(cancelled.getAsBoolean());
                    if (cancelled.getAsBoolean()) {
                        listener.onFailure(new TaskCancelledException("cancelled"));
                    } else {
                        listener.onResponse(pageOf("s3://bucket/never.parquet", null));
                    }
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
            listThread.set(t);
            t.start();
        });
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        q.refill(() -> false).addListener(future);
        assertTrue(inList.await(10, TimeUnit.SECONDS));
        skip.set(true);
        releaseList.countDown();
        listThread.get().join(10_000);
        assertTrue("in-flight refill cancellation supplier must observe skipPlan", sawCancelled.get());
        assertNull("skipPlan cancellation without task cancel must settle cleanly", future.actionGet(10, TimeUnit.SECONDS));
        assertEquals(0, q.residentFiles());

        // Real task cancel (isCancelled == true) must still fail with TaskCancelledException even if closed.
        AtomicInteger cancelReleased = new AtomicInteger();
        ExternalSliceQueue cancelQ = new ExternalSliceQueue(List.of(), continuation("tok-2", null, cancelReleased::incrementAndGet), 1, 0);
        cancelQ.setRefill((cont, cancelled, listener) -> listener.onFailure(new TaskCancelledException("task cancelled")));
        PlainActionFuture<Void> cancelFuture = new PlainActionFuture<>();
        cancelQ.refill(() -> true).addListener(cancelFuture);
        Exception thrown = expectThrows(Exception.class, () -> cancelFuture.actionGet(10, TimeUnit.SECONDS));
        assertNotNull(ExceptionsHelper.unwrap(thrown, TaskCancelledException.class));
        cancelQ.close();
    }

    public void testDetachedCloseOnlyCancelPrefersDetachedLeaseReleaseFailure() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-1"), 1, 0);
        AtomicInteger leaseCloseCount = new AtomicInteger();
        Releasable throwingLease = () -> {
            leaseCloseCount.incrementAndGet();
            throw new RuntimeException("lease close boom");
        };
        ExternalSliceQueue.PrefetchedPage prefetchedPage = new ExternalSliceQueue.PrefetchedPage(
            FileList.EMPTY,
            new ListingResume("tok-2", 2, 2),
            List.of(),
            continuation("tok-1").resume(),
            throwingLease,
            null,
            null
        );
        queue.setRefill((cont, cancelled, listener) -> listener.onResponse(pageOf("s3://bucket/a.csv", "tok-1")));
        setPrefetch(queue, (cont, cancelled, listener) -> listener.onResponse(prefetchedPage));
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            queue.close();
            throw new TaskCancelledException("close-only cancel");
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(queue.hasPrefetchedPage());
        assertNotNull(queue.nextSplit());

        SubscribableListener<Void> refill = queue.refill(() -> false);
        assertTrue(refill.isDone());
        assertFalse(queue.isRefillInFlight());
        assertEquals(1, leaseCloseCount.get());
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        refill.addListener(future);
        RuntimeException seen = expectThrows(RuntimeException.class, () -> future.actionGet(1, TimeUnit.SECONDS));
        assertEquals("lease close boom", seen.getMessage());
        assertEquals(0, seen.getSuppressed().length);
    }

    public void testHoldDispatchedPageCountsAgainstStrictThreePageResidency() {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 3, 0);
        queue.enableStrictResidency();
        AtomicInteger page1Closes = new AtomicInteger();
        Releasable page1Hold = queue.holdDispatchedPage(
            List.of(fileSplit("s3://bucket/page-1-a.csv"), fileSplit("s3://bucket/page-1-b.csv")),
            page1Closes::incrementAndGet
        );
        assertNotNull(page1Hold);
        assertEquals(1, queue.activePageCount());
        assertEquals(2, queue.residentFiles());

        AtomicInteger nextPage = new AtomicInteger(2);
        AtomicInteger prefetchLeases = new AtomicInteger();
        AtomicInteger planLeases = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePage(p, p < 4 ? "tok-" + (p + 1) : null, planLeases));
        });
        setPrefetch(queue, (cont, cancelled, listener) -> {
            int p = nextPage.getAndIncrement();
            listener.onResponse(twoFilePrefetch(p, p < 4 ? "tok-" + (p + 1) : null, cont.resume(), prefetchLeases));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            int p = Integer.parseInt(page.files().path(0).toString().replaceAll(".*page-(\\d+)-.*", "$1"));
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            listener.onResponse(twoFilePage(p, page.resume() == null ? null : page.resume().token(), planLeases));
        });

        // Page 2 is prefetched on kick (page 1 dispatch-held + page 2 prefetched = 2 resident pages).
        queue.kickPrefetch();
        assertEquals(1, queue.activePageCount());
        assertTrue(queue.hasPrefetchedPage());

        // First worker pull triggers planning page 2 and prefetching page 3 (1 held + 1 planned + 1 prefetched = 3).
        assertNull(failureOf(queue.refill(() -> false)));
        assertEquals(2, queue.activePageCount());
        assertEquals(4, queue.residentFiles());
        assertTrue(queue.hasPrefetchedPage());

        // Low-water pull while page 1 is still dispatch-held must NOT promote page 3 or prefetch page 4.
        List<ExternalSplit> firstFromPage2 = queue.nextSplitsForBroker(1);
        assertEquals(1, firstFromPage2.size());
        assertEquals(2, queue.activePageCount());
        assertEquals(3, queue.residentFiles());
        assertTrue("page 3 must stay prefetched while page 1 is dispatch-held", queue.hasPrefetchedPage());
        assertEquals("page 4 must not be fetched while 3 pages are resident", 4, nextPage.get());

        // Releasing page 1 frees its active slot and residentFiles immediately.
        page1Hold.close();
        assertEquals(1, page1Closes.get());
        assertEquals(1, queue.activePageCount());
        assertEquals(1, queue.residentFiles());

        // Draining the rest of page 2 and page 3 completes cleanly with zero leaked leases.
        List<ExternalSplit> rest = new ArrayList<>();
        while (true) {
            ExternalSliceQueue.ListingState state = queue.listingState();
            if (state.remaining() == 0) {
                if (state.needsRefill() == false) {
                    break;
                }
                assertNull(failureOf(queue.refill(() -> false)));
            } else {
                rest.addAll(queue.nextSplitsForBroker(1));
            }
        }
        assertEquals(6, firstFromPage2.size() + rest.size());
        assertEquals(0, queue.activePageCount());
        assertEquals(0, queue.residentFiles());
        assertEquals(0, prefetchLeases.get());
        assertEquals(0, planLeases.get());
        queue.close();

        // Empty dispatched list releases its reservation immediately; queue.close() releases a held page idempotently.
        AtomicInteger emptyCloses = new AtomicInteger();
        assertNull(queue.holdDispatchedPage(List.of(), emptyCloses::incrementAndGet));
        assertEquals(1, emptyCloses.get());

        ExternalSliceQueue closeQueue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 2, 0);
        AtomicInteger closeHeld = new AtomicInteger();
        Releasable heldOnClose = closeQueue.holdDispatchedPage(List.of(fileSplit("s3://bucket/p1.csv")), closeHeld::incrementAndGet);
        assertNotNull(heldOnClose);
        assertEquals(1, closeQueue.activePageCount());
        assertEquals(1, closeQueue.residentFiles());
        closeQueue.close();
        assertEquals(1, closeHeld.get());
        assertEquals(0, closeQueue.activePageCount());
        assertEquals(0, closeQueue.residentFiles());
        heldOnClose.close();
        assertEquals(1, closeHeld.get());
    }

    /**
     * Reproduces Libra 4979167283: two 3-file pages with {@code max_discovered_files = 4}. When
     * {@code pending} is empty while page 1 is still dispatch-held ({@code residentFiles == 3}),
     * pulling page 2 defers without tripping {@code max_discovered_files}, parks the pull until page
     * 1 is released, and wakes the pull on release so page 2 plans and drains cleanly.
     */
    public void testHoldDispatchedPageDefersPage2WhenCapExceededAndWakesOnRelease() throws Exception {
        // Subcase A: direct refill hits residentFiles (3) + page2 (3) > cap (4) -> defers into prefetched & parks pull.
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 3, 0);
        queue.enableStrictResidency();
        queue.setMaxDiscoveredFiles(() -> 4);
        AtomicInteger page1Releases = new AtomicInteger();
        Releasable page1Hold = queue.holdDispatchedPage(
            List.of(fileSplit("s3://bucket/page-1-a.csv"), fileSplit("s3://bucket/page-1-b.csv"), fileSplit("s3://bucket/page-1-c.csv")),
            page1Releases::incrementAndGet
        );
        assertNotNull(page1Hold);
        assertEquals(3, queue.residentFiles());

        AtomicInteger refillCalls = new AtomicInteger();
        AtomicInteger listedLeases = new AtomicInteger();
        AtomicInteger planLeases = new AtomicInteger();
        AtomicInteger planCalls = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            if (refillCalls.incrementAndGet() > 1) {
                throw new AssertionError("page 2 must not be re-listed after deferral");
            }
            listedLeases.incrementAndGet();
            FileList files = GlobExpander.truncatedFileListOf(
                List.of(
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-a.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-b.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-c.csv"), 10, Instant.EPOCH)
                ),
                "s3://bucket/*.csv"
            );
            FileSplitProvider.ListedPage listed = new FileSplitProvider.ListedPage(files, null, List.of(), listedLeases::decrementAndGet);
            assertTrue("3 held + 3 listed > cap 4 must defer even when pending is empty", queue.deferListedPageIfCapExceeded(cont, listed));
            listener.onResponse(null);
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            planCalls.incrementAndGet();
            int total = queue.residentFiles() + page.files().fileCount();
            if (total > 4) {
                listener.onFailure(new DiscoveredFilesLimitException(total, 4, true));
                return;
            }
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            planLeases.incrementAndGet();
            List<ExternalSplit> page2Splits = List.of(
                fileSplit("s3://bucket/page-2-a.csv"),
                fileSplit("s3://bucket/page-2-b.csv"),
                fileSplit("s3://bucket/page-2-c.csv")
            );
            listener.onResponse(
                new SplitDiscoveryResult(page2Splits, 3, false, 0L, null, null, List.of()).withPlanningReservation(
                    planLeases::decrementAndGet
                )
            );
        });

        SubscribableListener<Void> pull1 = queue.refill(() -> false);
        assertFalse("pull must stay parked while page 1 is dispatch-held", pull1.isDone());
        assertTrue(queue.hasPrefetchedPage());
        assertFalse(queue.isRefillInFlight());
        assertEquals(0, planCalls.get());

        // A second pull shares the deferred waiter without spinning or re-listing.
        SubscribableListener<Void> pull2 = queue.refill(() -> false);
        assertSame(pull1, pull2);
        assertFalse(pull2.isDone());
        assertEquals(1, refillCalls.get());

        // Releasing page 1 refunds its residency first and wakes the parked pull.
        page1Hold.close();
        assertEquals(1, page1Releases.get());
        assertEquals(0, queue.residentFiles());
        assertTrue("releasing held page 1 must wake parked pull", pull1.isDone());
        assertNull(failureOf(pull1));

        // Woken pull re-enters refill -> plans deferred page 2 within cap without re-listing.
        assertNull(failureOf(queue.refill(() -> false)));
        assertEquals(1, refillCalls.get());
        assertEquals(1, planCalls.get());
        assertFalse(queue.hasPrefetchedPage());
        assertEquals(0, listedLeases.get());
        assertEquals(3, queue.residentFiles());
        assertEquals(3, queue.nextSplitsForBroker(3).size());
        assertEquals(0, queue.residentFiles());
        assertEquals(0, planLeases.get());
        assertFalse(queue.needsRefill());
        queue.close();

        // Subcase B: page 2 already prefetched (lowWater > 0) while page 1 (3 files) is held with cap 4;
        // and close() cleanly wakes a parked waiter.
        ExternalSliceQueue prefetchedQueue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 1, 0);
        prefetchedQueue.enableStrictResidency();
        prefetchedQueue.setMaxDiscoveredFiles(() -> 4);
        AtomicInteger p1HeldReleases = new AtomicInteger();
        Releasable p1Hold = prefetchedQueue.holdDispatchedPage(
            List.of(fileSplit("s3://bucket/page-1-a.csv"), fileSplit("s3://bucket/page-1-b.csv"), fileSplit("s3://bucket/page-1-c.csv")),
            p1HeldReleases::incrementAndGet
        );
        AtomicInteger prefetchedLeases = new AtomicInteger();
        setPrefetch(prefetchedQueue, (cont, cancelled, listener) -> {
            prefetchedLeases.incrementAndGet();
            FileList files = GlobExpander.truncatedFileListOf(
                List.of(
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-a.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-b.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-c.csv"), 10, Instant.EPOCH)
                ),
                "s3://bucket/*.csv"
            );
            listener.onResponse(
                new ExternalSliceQueue.PrefetchedPage(files, null, List.of(), cont.resume(), prefetchedLeases::decrementAndGet)
            );
        });
        AtomicInteger bPlanCalls = new AtomicInteger();
        prefetchedQueue.setPlanPage((page, cont, cancelled, listener) -> {
            bPlanCalls.incrementAndGet();
            Releasable res = page.listingReservation();
            if (res != null) {
                res.close();
            }
            listener.onResponse(
                new SplitDiscoveryResult(
                    List.of(
                        fileSplit("s3://bucket/page-2-a.csv"),
                        fileSplit("s3://bucket/page-2-b.csv"),
                        fileSplit("s3://bucket/page-2-c.csv")
                    ),
                    3,
                    false,
                    0L,
                    null,
                    null,
                    List.of()
                )
            );
        });
        prefetchedQueue.kickPrefetch();
        assertTrue(prefetchedQueue.hasPrefetchedPage());

        SubscribableListener<Void> parkedPrefetch = prefetchedQueue.refill(() -> false);
        assertFalse(parkedPrefetch.isDone());
        assertEquals(0, bPlanCalls.get());

        p1Hold.close();
        assertEquals(1, p1HeldReleases.get());
        assertTrue(parkedPrefetch.isDone());
        assertNull(failureOf(prefetchedQueue.refill(() -> false)));
        assertEquals(1, bPlanCalls.get());
        assertEquals(3, prefetchedQueue.nextSplitsForBroker(3).size());
        assertEquals(0, prefetchedLeases.get());
        prefetchedQueue.close();

        // Subcase C: queue.close() wakes a parked deferred waiter without throwing.
        ExternalSliceQueue closeParkedQueue = new ExternalSliceQueue(List.of(), continuation("tok-2"), 3, 0);
        closeParkedQueue.enableStrictResidency();
        closeParkedQueue.setMaxDiscoveredFiles(() -> 4);
        Releasable heldForClose = closeParkedQueue.holdDispatchedPage(
            List.of(fileSplit("s3://bucket/page-1-a.csv"), fileSplit("s3://bucket/page-1-b.csv"), fileSplit("s3://bucket/page-1-c.csv")),
            () -> {}
        );
        assertNotNull(heldForClose);
        setPrefetch(closeParkedQueue, (cont, cancelled, listener) -> {
            FileList files = GlobExpander.truncatedFileListOf(
                List.of(
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-a.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-b.csv"), 10, Instant.EPOCH),
                    new StorageEntry(StoragePath.of("s3://bucket/page-2-c.csv"), 10, Instant.EPOCH)
                ),
                "s3://bucket/*.csv"
            );
            listener.onResponse(new ExternalSliceQueue.PrefetchedPage(files, null, List.of(), cont.resume(), null));
        });
        closeParkedQueue.kickPrefetch();
        SubscribableListener<Void> closeWaiter = closeParkedQueue.refill(() -> false);
        assertFalse(closeWaiter.isDone());
        closeParkedQueue.close();
        assertTrue(closeWaiter.isDone());
        assertNull(failureOf(closeWaiter));
    }

    private static PagedStatsFoldSpec countMinMaxSpec(String colName, boolean implicitNulls) {
        FieldAttribute valAttr = new FieldAttribute(
            Source.EMPTY,
            colName,
            new EsField(colName, DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        return new PagedStatsFoldSpec(
            List.of(
                new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")),
                new Count(Source.EMPTY, valAttr),
                new Min(Source.EMPTY, valAttr),
                new Max(Source.EMPTY, valAttr)
            ),
            List.of(DataType.LONG, DataType.LONG, DataType.LONG, DataType.LONG),
            implicitNulls,
            Set.of(),
            AttributeSet.of(valAttr)
        );
    }

    private static FileSplit splitWithLongStats(
        String path,
        long offset,
        long length,
        String colName,
        long rows,
        long nulls,
        Long min,
        Long max
    ) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(rows);
        int col = builder.addColumn(colName);
        builder.nullCount(col, nulls);
        if (min != null) {
            builder.min(col, min);
        }
        if (max != null) {
            builder.max(col, max);
        }
        return FileSplit.withSplitStats("test", StoragePath.of(path), offset, length, "parquet", Map.of(), Map.of(), null, builder.build());
    }

    public void testPagedStatsFoldAllServableReleasesImmediatelyAndCompletesAtEof() throws Exception {
        AtomicInteger page1Released = new AtomicInteger();
        AtomicInteger page2Released = new AtomicInteger();
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 2, 5L, 20L)),
            continuation("tok-1", null, page1Released::incrementAndGet).withPagedStatsFoldSpec(spec),
            1,
            1
        );
        assertEquals("all-servable Page 1 must release reservation immediately", 1, page1Released.get());
        assertEquals(0, queue.residentFiles());
        assertEquals(1, queue.admittedFiles());
        assertEquals(0, queue.remaining());
        assertFalse(queue.isStatsFoldDone());

        PlainActionFuture<Void> waiter = new PlainActionFuture<>();
        queue.waitForStatsFold().addListener(waiter);
        assertFalse(waiter.isDone());

        queue.setRefill((cont, cancelled, listener) -> {
            SplitDiscoveryResult page2 = new SplitDiscoveryResult(
                List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 1, -3L, 12L)),
                1,
                false,
                0L,
                null,
                null,
                List.of()
            ).withPlanningReservation(page2Released::incrementAndGet);
            listener.onResponse(page2);
        });
        assertTrue(queue.refill(() -> false).isDone());
        assertEquals("all-servable Page 2 must release reservation immediately", 1, page2Released.get());
        assertEquals(0, queue.residentFiles());
        assertEquals(2, queue.admittedFiles());
        assertTrue(queue.isStatsFoldDone());
        assertNull(waiter.actionGet(1, TimeUnit.SECONDS));

        Page page = queue.takeStatsFoldPage();
        assertNotNull(page);
        assertEquals(15L, ((LongBlock) page.getBlock(0)).getLong(0));
        assertTrue(((BooleanBlock) page.getBlock(1)).getBoolean(0));
        assertEquals(12L, ((LongBlock) page.getBlock(2)).getLong(0));
        assertEquals(-3L, ((LongBlock) page.getBlock(4)).getLong(0));
        assertEquals(20L, ((LongBlock) page.getBlock(6)).getLong(0));
        assertNull("takeStatsFoldPage must consume page once", queue.takeStatsFoldPage());
    }

    public void testPagedStatsFoldMixedServableAndUnservableCoalescesRemainderOnly() throws Exception {
        AtomicInteger page1Released = new AtomicInteger();
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        List<ExternalSplit> page1 = new ArrayList<>();
        page1.add(splitWithLongStats("s3://bucket/servable.parquet", 0, 1024, "v", 4, 0, 100L, 200L));
        // 35 unservable splits (> SplitCoalescer.COALESCING_THRESHOLD) -> must coalesce remainder only.
        for (int i = 0; i < 35; i++) {
            page1.add(fileSplit("s3://bucket/unservable-" + i + ".parquet"));
        }
        ExternalSliceQueue queue = new ExternalSliceQueue(
            page1,
            continuation("tok-1", null, page1Released::incrementAndGet).withPagedStatsFoldSpec(spec),
            2,
            2
        );
        assertEquals(0, page1Released.get());
        assertEquals(35, queue.residentFiles());
        assertEquals(36, queue.admittedFiles());
        assertTrue("unservable remainder must coalesce without tainting servable splits", queue.remaining() < 35);
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()))
        );
        while (queue.nextSplit() != null) {
            queue.releaseClaim();
        }
        assertEquals(1, page1Released.get());
        assertTrue(queue.isStatsFoldDone());
        Page page = queue.takeStatsFoldPage();
        assertNotNull(page);
        assertEquals(4L, ((LongBlock) page.getBlock(0)).getLong(0));
        assertEquals(100L, ((LongBlock) page.getBlock(4)).getLong(0));
        assertEquals(200L, ((LongBlock) page.getBlock(6)).getLong(0));
    }

    public void testPagedStatsFoldMultiRangeSingleFileAndAllNullExtremum() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        // Multiple byte-range splits from one file: empty range, all-null range, and populated range.
        FileSplit emptyRange = splitWithLongStats("s3://bucket/multi.parquet", 0, 128, "v", 0, 0, null, null);
        FileSplit allNullRange = splitWithLongStats("s3://bucket/multi.parquet", 128, 256, "v", 7, 7, null, null);
        FileSplit valueRange = splitWithLongStats("s3://bucket/multi.parquet", 384, 512, "v", 3, 1, 11L, 42L);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(emptyRange, allNullRange, valueRange),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        assertEquals(0, queue.remaining());
        assertEquals(1, queue.admittedFiles());
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()))
        );
        assertTrue(queue.refill(() -> false).isDone());
        Page page = queue.takeStatsFoldPage();
        assertNotNull(page);
        assertEquals(10L, ((LongBlock) page.getBlock(0)).getLong(0));
        assertEquals(2L, ((LongBlock) page.getBlock(2)).getLong(0));
        assertEquals(11L, ((LongBlock) page.getBlock(4)).getLong(0));
        assertEquals(42L, ((LongBlock) page.getBlock(6)).getLong(0));

        // All-null across every range must still fold (COUNT(v) = 0, MIN(v) = null, MAX(v) = null).
        ExternalSliceQueue allNullQueue = new ExternalSliceQueue(
            List.of(
                splitWithLongStats("s3://bucket/nulls.parquet", 0, 128, "v", 0, 0, null, null),
                splitWithLongStats("s3://bucket/nulls.parquet", 128, 256, "v", 5, 5, null, null)
            ),
            continuation("tok-2").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        allNullQueue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()))
        );
        assertTrue(allNullQueue.refill(() -> false).isDone());
        Page allNullPage = allNullQueue.takeStatsFoldPage();
        assertNotNull(allNullPage);
        assertEquals(5L, ((LongBlock) allNullPage.getBlock(0)).getLong(0));
        assertEquals(0L, ((LongBlock) allNullPage.getBlock(2)).getLong(0));
        assertTrue(allNullPage.getBlock(4).isNull(0));
        assertTrue(allNullPage.getBlock(6).isNull(0));
    }

    public void testPagedStatsFoldCancelOrFailureFailsWaiterAndReleasesReservations() throws Exception {
        AtomicInteger page1Released = new AtomicInteger();
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        ExternalSliceQueue closeQueue = new ExternalSliceQueue(
            List.of(
                splitWithLongStats("s3://bucket/servable.parquet", 0, 1024, "v", 10, 0, 1L, 10L),
                fileSplit("s3://bucket/unservable.parquet")
            ),
            continuation("tok-1", null, page1Released::incrementAndGet).withPagedStatsFoldSpec(spec),
            1,
            1
        );
        PlainActionFuture<Void> closeWaiter = new PlainActionFuture<>();
        closeQueue.waitForStatsFold().addListener(closeWaiter);
        closeQueue.close();
        assertEquals("close before EOF must release Page 1 reservation", 1, page1Released.get());
        assertEquals(0, closeQueue.residentFiles());
        Exception closeErr = expectThrows(Exception.class, () -> closeWaiter.actionGet(1, TimeUnit.SECONDS));
        assertNotNull(ExceptionsHelper.unwrap(closeErr, TaskCancelledException.class));

        ExternalSliceQueue failQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/servable.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
            continuation("tok-2").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        PlainActionFuture<Void> failWaiter = new PlainActionFuture<>();
        failQueue.waitForStatsFold().addListener(failWaiter);
        failQueue.setRefill((cont, cancelled, listener) -> listener.onFailure(new IOException("listing boom")));
        PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
        failQueue.refill(() -> false).addListener(refillFuture);
        Exception refillErr = expectThrows(Exception.class, () -> refillFuture.actionGet(1, TimeUnit.SECONDS));
        assertNotNull(ExceptionsHelper.unwrap(refillErr, IOException.class));
        Exception failErr = expectThrows(Exception.class, () -> failWaiter.actionGet(1, TimeUnit.SECONDS));
        assertNotNull(ExceptionsHelper.unwrap(failErr, IOException.class));
    }

    public void testPagedStatsFoldAllUnservableEmitsNullPageAtEof() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", false);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(fileSplit("s3://bucket/a.csv")),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        assertEquals(1, queue.remaining());
        assertEquals(1, queue.admittedFiles());
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()))
        );
        assertNotNull(queue.nextSplit());
        queue.releaseClaim();
        assertTrue(queue.isStatsFoldDone());
        assertNull("zero folded splits must produce null MATCH page", queue.takeStatsFoldPage());
    }

    public void testPagedStatsFoldWaitsForEofCleanupAndAbortsIfCleanupThrows() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(new NoopCircuitBreaker("test"))) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            Releasable page1Lease = run.reservePage(1024);
            ExternalSliceQueue queue = new ExternalSliceQueue(
                List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
                continuation("tok-1", null, page1Lease).withPagedStatsFoldSpec(spec),
                1,
                1
            );
            assertEquals(0, run.held());

            PlainActionFuture<Void> waiter = new PlainActionFuture<>();
            queue.waitForStatsFold().addListener(waiter);

            CountDownLatch cleanupEntered = new CountDownLatch(1);
            CountDownLatch allowCleanupExit = new CountDownLatch(1);
            Releasable page2Lease = run.reservePage(2048);
            Releasable throwingEofLease = () -> {
                page2Lease.close();
                cleanupEntered.countDown();
                try {
                    assertTrue(allowCleanupExit.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                throw new RuntimeException("eof cleanup boom");
            };
            queue.setRefill(
                (cont, cancelled, listener) -> listener.onResponse(
                    new SplitDiscoveryResult(
                        List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 0, 2L, 20L)),
                        1,
                        false,
                        0L,
                        null,
                        null,
                        List.of()
                    ).withPlanningReservation(throwingEofLease)
                )
            );

            PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
            Thread worker = new Thread(() -> queue.refill(() -> false).addListener(refillFuture));
            worker.start();
            try {
                assertTrue(cleanupEntered.await(5, TimeUnit.SECONDS));
                assertFalse("statsFold must not publish before EOF cleanup finishes", waiter.isDone());
                assertFalse("queue must not report statsFold done before EOF cleanup finishes", queue.isStatsFoldDone());
                allowCleanupExit.countDown();

                Exception refillErr = expectThrows(Exception.class, () -> refillFuture.actionGet(5, TimeUnit.SECONDS));
                assertEquals("eof cleanup boom", ExceptionsHelper.unwrap(refillErr, RuntimeException.class).getMessage());
                Exception waiterErr = expectThrows(Exception.class, () -> waiter.actionGet(5, TimeUnit.SECONDS));
                assertEquals("eof cleanup boom", ExceptionsHelper.unwrap(waiterErr, RuntimeException.class).getMessage());
                RuntimeException takeErr = expectThrows(RuntimeException.class, queue::takeStatsFoldPage);
                assertEquals("eof cleanup boom", takeErr.getMessage());
                assertEquals(0, run.held());
            } finally {
                allowCleanupExit.countDown();
                worker.join(5000);
            }
        }
    }

    public void testPagedStatsFoldMixedPagesBoundPeakReservation() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        final long pageBytes = 4096L;
        final int pages = 10;
        try (ExternalPlanningReservation reservation = new ExternalPlanningReservation(new NoopCircuitBreaker("test"))) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            // Two unservable splits per page with lowWater=1: claiming the 1st leaves 1 unclaimed
            // on the old page (keeping its lease held) while kicking refill for the next page,
            // genuinely overlapping 2 page leases (8192 B). Claiming the 2nd drops back to 4096 B.
            ExternalSliceQueue queue = new ExternalSliceQueue(
                List.of(
                    splitWithLongStats("s3://bucket/p0-s.parquet", 0, 1024, "v", 2, 0, 1L, 2L),
                    fileSplit("s3://bucket/p0-u0.parquet"),
                    fileSplit("s3://bucket/p0-u1.parquet")
                ),
                continuation("tok-1", null, run.reservePage(pageBytes)).withPagedStatsFoldSpec(spec),
                1,
                1
            );
            long peakHeld = run.held();
            AtomicInteger pageCursor = new AtomicInteger(1);
            queue.setRefill((cont, cancelled, listener) -> {
                int p = pageCursor.getAndIncrement();
                String nextTok = p + 1 < pages ? "tok-" + (p + 1) : null;
                listener.onResponse(
                    new SplitDiscoveryResult(
                        List.of(
                            splitWithLongStats("s3://bucket/p" + p + "-s.parquet", 0, 1024, "v", 2, 0, 1L, 10L),
                            fileSplit("s3://bucket/p" + p + "-u0.parquet"),
                            fileSplit("s3://bucket/p" + p + "-u1.parquet")
                        ),
                        3,
                        false,
                        0L
                    ).withResume(nextTok == null ? null : new ListingResume(nextTok, 0, 0))
                        .withPlanningReservation(run.reservePage(pageBytes))
                );
            });
            for (int p = 0; p < pages; p++) {
                // Claiming 1st unservable split leaves 2nd unclaimed (<= lowWater=1) -> overlaps 2 pages.
                assertNotNull(queue.nextSplit());
                queue.releaseClaim();
                peakHeld = Math.max(peakHeld, run.held());
                // Claiming 2nd unservable split releases old page lease.
                assertNotNull(queue.nextSplit());
                queue.releaseClaim();
                peakHeld = Math.max(peakHeld, run.held());
            }
            assertNull(queue.nextSplit());
            assertEquals("peak held must stay bounded to the 2-page low-water window, not full dataset", 2 * pageBytes, peakHeld);
            assertEquals(0L, run.held());
            assertTrue(queue.isStatsFoldDone());
            Page page = queue.takeStatsFoldPage();
            assertNotNull(page);
            assertEquals(20L, ((LongBlock) page.getBlock(0)).getLong(0));
        }
    }

    public void testPagedStatsFoldCloseAfterEofPreservesMatchPageAndConsumerCloseReleasesUntakenPage() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);

        // 1. Scan shutdown (queue.close()) after clean EOF must preserve the MATCH page for its consumer.
        ExternalSliceQueue scanCloseQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 2, 5L, 20L)),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        scanCloseQueue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(
                    List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 1, -3L, 12L)),
                    1,
                    false,
                    0L,
                    null,
                    null,
                    List.of()
                )
            )
        );
        assertTrue(scanCloseQueue.refill(() -> false).isDone());
        assertTrue(scanCloseQueue.isStatsFoldDone());

        // Simulate final scan driver closing the queue before AsyncMatchSourceOperator runs.
        scanCloseQueue.close();
        Page preserved = scanCloseQueue.takeStatsFoldPage();
        assertNotNull("scan close after clean EOF must not discard published MATCH page", preserved);
        Block preservedBlock = preserved.getBlock(0);
        assertEquals(15L, ((LongBlock) preservedBlock).getLong(0));
        assertEquals(12L, ((LongBlock) preserved.getBlock(2)).getLong(0));
        assertEquals(-3L, ((LongBlock) preserved.getBlock(4)).getLong(0));
        assertEquals(20L, ((LongBlock) preserved.getBlock(6)).getLong(0));
        scanCloseQueue.closeStatsFoldConsumer();
        // Consumer close after page was already taken must not close the caller-owned page.
        assertFalse(preservedBlock.isReleased());
        assertEquals(15L, ((LongBlock) preserved.getBlock(0)).getLong(0));
        preserved.close();
        assertTrue(preservedBlock.isReleased());

        // 2. If MATCH consumer closes without taking the published page, closeStatsFoldConsumer() releases it.
        ExternalSliceQueue untakenQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/c.parquet", 0, 1024, "v", 7, 0, 1L, 7L)),
            continuation("tok-2").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        untakenQueue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()))
        );
        assertTrue(untakenQueue.refill(() -> false).isDone());
        Page untakenPage = untakenQueue.peekStatsFoldPageForTest();
        assertNotNull(untakenPage);
        Block untakenBlock = untakenPage.getBlock(0);
        assertFalse(untakenBlock.isReleased());
        untakenQueue.close();
        assertFalse("scan close must not release untaken MATCH page blocks", untakenBlock.isReleased());
        untakenQueue.closeStatsFoldConsumer();
        assertTrue("consumer close must release untaken MATCH page blocks", untakenBlock.isReleased());
        expectThrows(IllegalStateException.class, () -> untakenPage.getBlock(0));
        assertNull("untaken MATCH page must be claimed and released on consumer close", untakenQueue.takeStatsFoldPage());
    }

    public void testPagedStatsFoldCloseDuringGatedThrowingFanOutCloseFailsMatchWithoutStealingFanOut() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        CountDownLatch refundEntered = new CountDownLatch(1);
        CountDownLatch allowRefundExit = new CountDownLatch(1);
        Releasable gatedRefund = () -> {
            refundEntered.countDown();
            try {
                assertTrue(allowRefundExit.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        AtomicInteger fanOutCloseCalls = new AtomicInteger();
        Releasable throwingFanOut = () -> {
            fanOutCloseCalls.incrementAndGet();
            throw new RuntimeException("boom fanOut");
        };
        ListingContinuation cont = new ListingContinuation(
            new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "parquet", "file:///test/*.parquet"),
                FileList.EMPTY,
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true),
            new ListingResume("tok-1", 1, 1, 0, throwingFanOut)
        ).withPagedStatsFoldSpec(spec);

        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
            cont,
            1,
            1
        );
        PlainActionFuture<Void> waiter = new PlainActionFuture<>();
        queue.waitForStatsFold().addListener(waiter);
        queue.setRefill(
            (c, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(
                    List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 0, 2L, 20L)),
                    1,
                    false,
                    0L,
                    null,
                    null,
                    List.of()
                ).withPlanningReservation(gatedRefund)
            )
        );

        PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
        Thread worker = new Thread(() -> queue.refill(() -> false).addListener(refillFuture));
        worker.start();
        try {
            assertTrue(refundEntered.await(5, TimeUnit.SECONDS));
            assertTrue("queue must stay pending while EOF detached refund is in flight", queue.listingState().needsRefill());
            queue.close();
            assertEquals("close() must not steal fanOut while EOF detached refund is parked", 0, fanOutCloseCalls.get());
            assertFalse("MATCH must wait until EOF cleanup and fanOut.close() settle", waiter.isDone());
            assertFalse(queue.isStatsFoldDone());

            allowRefundExit.countDown();

            RuntimeException waiterErr = expectThrows(RuntimeException.class, () -> waiter.actionGet(5, TimeUnit.SECONDS));
            assertEquals("boom fanOut", waiterErr.getMessage());
            RuntimeException refillErr = expectThrows(RuntimeException.class, () -> refillFuture.actionGet(5, TimeUnit.SECONDS));
            assertEquals("boom fanOut", refillErr.getMessage());
            RuntimeException takeErr = expectThrows(RuntimeException.class, queue::takeStatsFoldPage);
            assertEquals("boom fanOut", takeErr.getMessage());
            assertEquals(1, fanOutCloseCalls.get());
        } finally {
            allowRefundExit.countDown();
            worker.join(5000);
        }
    }

    public void testPagedStatsFoldThrowingErrorWaiterPreservesPageAndSettlesRefill() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);

        // 1. Throwing Error from a statsFold callback must still settle refill and leave the stored page valid for take().
        ExternalSliceQueue takeQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        takeQueue.waitForStatsFold().addListener(ActionListener.wrap(v -> { throw new AssertionError("waiter error"); }, e -> {}));
        AtomicReference<Throwable> workerThrown = new AtomicReference<>();
        CountDownLatch workerDone = new CountDownLatch(1);
        takeQueue.setRefill((c, cancelled, listener) -> {
            Thread t = new Thread(() -> {
                try {
                    listener.onResponse(
                        new SplitDiscoveryResult(
                            List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 0, -3L, 20L)),
                            1,
                            false,
                            0L,
                            null,
                            null,
                            List.of()
                        )
                    );
                } catch (Throwable err) {
                    workerThrown.set(err);
                } finally {
                    workerDone.countDown();
                }
            });
            t.start();
        });
        SubscribableListener<Void> refillListener = takeQueue.refill(() -> false);
        assertTrue(workerDone.await(5, TimeUnit.SECONDS));
        assertTrue(workerThrown.get() instanceof AssertionError);
        assertEquals("waiter error", workerThrown.get().getMessage());
        assertTrue("refill must be settled even when statsFold callback throws Error", refillListener.isDone());
        assertTrue("refill must settle cleanly after statsFold stored page", refillListener.isSuccess());
        assertFalse(takeQueue.isRefillInFlight());
        assertFalse(takeQueue.listingState().needsRefill());
        assertTrue(takeQueue.isStatsFoldDone());

        Page preserved = takeQueue.takeStatsFoldPage();
        assertNotNull("stored MATCH page must remain valid after callback Error", preserved);
        Block preservedBlock = preserved.getBlock(0);
        assertFalse(preservedBlock.isReleased());
        assertEquals(15L, ((LongBlock) preservedBlock).getLong(0));
        assertEquals(-3L, ((LongBlock) preserved.getBlock(4)).getLong(0));
        assertEquals(20L, ((LongBlock) preserved.getBlock(6)).getLong(0));
        preserved.close();
        assertTrue(preservedBlock.isReleased());

        // 2. When the page is not taken after a callback Error, closeStatsFoldConsumer() still releases it cleanly.
        ExternalSliceQueue disposeQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/c.parquet", 0, 1024, "v", 7, 0, 2L, 9L)),
            continuation("tok-2").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        disposeQueue.waitForStatsFold().addListener(ActionListener.wrap(v -> { throw new AssertionError("waiter error"); }, e -> {}));
        AtomicReference<Throwable> disposeThrown = new AtomicReference<>();
        CountDownLatch disposeDone = new CountDownLatch(1);
        disposeQueue.setRefill((c, cancelled, listener) -> {
            Thread t = new Thread(() -> {
                try {
                    listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()));
                } catch (Throwable err) {
                    disposeThrown.set(err);
                } finally {
                    disposeDone.countDown();
                }
            });
            t.start();
        });
        SubscribableListener<Void> disposeRefill = disposeQueue.refill(() -> false);
        assertTrue(disposeDone.await(5, TimeUnit.SECONDS));
        assertTrue(disposeThrown.get() instanceof AssertionError);
        assertTrue(disposeRefill.isDone());
        assertTrue(disposeRefill.isSuccess());

        Page untakenPage = disposeQueue.peekStatsFoldPageForTest();
        assertNotNull(untakenPage);
        Block untakenBlock = untakenPage.getBlock(0);
        assertFalse(untakenBlock.isReleased());
        disposeQueue.closeStatsFoldConsumer();
        assertTrue(untakenBlock.isReleased());
        expectThrows(IllegalStateException.class, () -> untakenPage.getBlock(0));
        assertNull(disposeQueue.takeStatsFoldPage());
    }

    public void testPagedStatsFoldConsumerCloseBeforeRefundWithThrowingErrorWaiterReleasesCleanly() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);

        // 1. Consumer close while EOF refund is parked skips Page allocation even when a waiter throws Error.
        ExternalSliceQueue preClosedQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        preClosedQueue.waitForStatsFold().addListener(ActionListener.wrap(v -> { throw new AssertionError("waiter error"); }, e -> {}));
        CountDownLatch refundEntered = new CountDownLatch(1);
        CountDownLatch allowRefundExit = new CountDownLatch(1);
        Releasable gatedRefund = () -> {
            refundEntered.countDown();
            try {
                assertTrue(allowRefundExit.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        AtomicReference<Throwable> workerThrown = new AtomicReference<>();
        CountDownLatch workerDone = new CountDownLatch(1);
        preClosedQueue.setRefill((c, cancelled, listener) -> {
            Thread t = new Thread(() -> {
                try {
                    listener.onResponse(
                        new SplitDiscoveryResult(
                            List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 0, 2L, 20L)),
                            1,
                            false,
                            0L,
                            null,
                            null,
                            List.of()
                        ).withPlanningReservation(gatedRefund)
                    );
                } catch (Throwable err) {
                    workerThrown.set(err);
                } finally {
                    workerDone.countDown();
                }
            });
            t.start();
        });
        SubscribableListener<Void> refillListener = preClosedQueue.refill(() -> false);
        try {
            assertTrue(refundEntered.await(5, TimeUnit.SECONDS));
            preClosedQueue.closeStatsFoldConsumer();
            allowRefundExit.countDown();
            assertTrue(workerDone.await(5, TimeUnit.SECONDS));
            assertTrue(workerThrown.get() instanceof AssertionError);
            assertEquals("waiter error", workerThrown.get().getMessage());
            assertTrue(refillListener.isDone());
            assertTrue(refillListener.isSuccess());
            assertFalse(preClosedQueue.isRefillInFlight());
            assertFalse(preClosedQueue.listingState().needsRefill());
            assertTrue(preClosedQueue.isStatsFoldDone());
            assertNull(preClosedQueue.peekStatsFoldPageForTest());
            assertNull(preClosedQueue.takeStatsFoldPage());
        } finally {
            allowRefundExit.countDown();
        }

        // 2. Consumer close during onResponse (before an Error-throwing waiter aborts later callbacks) releases the Page cleanly.
        ExternalSliceQueue concurrentCloseQueue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/c.parquet", 0, 1024, "v", 7, 0, 2L, 9L)),
            continuation("tok-2").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        concurrentCloseQueue.waitForStatsFold().addListener(ActionListener.wrap(v -> {
            concurrentCloseQueue.closeStatsFoldConsumer();
            throw new AssertionError("waiter error");
        }, e -> {}));
        AtomicReference<Throwable> concurrentThrown = new AtomicReference<>();
        CountDownLatch concurrentDone = new CountDownLatch(1);
        concurrentCloseQueue.setRefill((c, cancelled, listener) -> {
            Thread t = new Thread(() -> {
                try {
                    listener.onResponse(new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of()));
                } catch (Throwable err) {
                    concurrentThrown.set(err);
                } finally {
                    concurrentDone.countDown();
                }
            });
            t.start();
        });
        SubscribableListener<Void> concurrentRefill = concurrentCloseQueue.refill(() -> false);
        assertTrue(concurrentDone.await(5, TimeUnit.SECONDS));
        assertTrue(concurrentThrown.get() instanceof AssertionError);
        assertTrue(concurrentRefill.isDone());
        assertTrue(concurrentRefill.isSuccess());
        Page releasedPage = concurrentCloseQueue.peekStatsFoldPageForTest();
        assertNotNull(releasedPage);
        expectThrows(IllegalStateException.class, () -> releasedPage.getBlock(0));
        assertNull(concurrentCloseQueue.takeStatsFoldPage());
    }

    public void testPagedStatsFoldCloseDuringInFlightEofCleanupPublishesSuccess() throws Exception {
        PagedStatsFoldSpec spec = countMinMaxSpec("v", true);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(splitWithLongStats("s3://bucket/a.parquet", 0, 1024, "v", 10, 0, 1L, 10L)),
            continuation("tok-1").withPagedStatsFoldSpec(spec),
            1,
            1
        );
        PlainActionFuture<Void> waiter = new PlainActionFuture<>();
        queue.waitForStatsFold().addListener(waiter);

        CountDownLatch cleanupEntered = new CountDownLatch(1);
        CountDownLatch allowCleanupExit = new CountDownLatch(1);
        Releasable gatedEofLease = () -> {
            cleanupEntered.countDown();
            try {
                assertTrue(allowCleanupExit.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(
                    List.of(splitWithLongStats("s3://bucket/b.parquet", 0, 1024, "v", 5, 0, 2L, 20L)),
                    1,
                    false,
                    0L,
                    null,
                    null,
                    List.of()
                ).withPlanningReservation(gatedEofLease)
            )
        );

        PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
        Thread worker = new Thread(() -> queue.refill(() -> false).addListener(refillFuture));
        worker.start();
        try {
            assertTrue(cleanupEntered.await(5, TimeUnit.SECONDS));
            assertTrue("queue must not report exhaustion while EOF cleanup is in flight", queue.listingState().needsRefill());
            queue.close();
            assertFalse("statsFold must wait for EOF cleanup to finish", waiter.isDone());
            assertFalse(queue.isStatsFoldDone());
            allowCleanupExit.countDown();

            assertNull(waiter.actionGet(5, TimeUnit.SECONDS));
            assertNull(refillFuture.actionGet(5, TimeUnit.SECONDS));
            Page page = queue.takeStatsFoldPage();
            assertNotNull("clean EOF in flight must still publish non-null MATCH page", page);
            assertEquals(15L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(1L, ((LongBlock) page.getBlock(4)).getLong(0));
            assertEquals(20L, ((LongBlock) page.getBlock(6)).getLong(0));
            page.close();
        } finally {
            allowCleanupExit.countDown();
            worker.join(5000);
        }
    }

    public void testNextSplitsForBrokerPreferringWindowAndWorkStealing() {
        FileSplit s1 = fileSplit("s3://bucket/w1.parquet");
        FileSplit s2 = fileSplit("s3://bucket/w2.parquet");
        FileSplit s3 = fileSplit("s3://bucket/w3.parquet");
        FileSplit s4 = fileSplit("s3://bucket/w4.parquet");
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(s1, s2, s3, s4), continuation("tok-w"));

        // Prefer s3 only within window=3; fills remaining slot FIFO from head (s1).
        List<ExternalSplit> first = queue.nextSplitsForBrokerPreferring(2, s -> s == s3, 3, 2);
        assertEquals(List.of(s3, s1), first);

        // Next pull prefers s4 (beyond window=1), so work-steals head (s2).
        List<ExternalSplit> second = queue.nextSplitsForBrokerPreferring(1, s -> s == s4, 1, 2);
        assertEquals(List.of(s2), second);
        assertEquals(List.of(s4), queue.nextSplitsForBrokerPreferring(2, s -> false, 2, 2));
    }

    public void testNextSplitsForBrokerPreferringHeadSkipBudgetReleasesLease() {
        FileSplit head = fileSplit("s3://bucket/head.parquet");
        FileSplit pref1 = fileSplit("s3://bucket/pref1.parquet");
        FileSplit pref2 = fileSplit("s3://bucket/pref2.parquet");
        FileSplit pref3 = fileSplit("s3://bucket/pref3.parquet");
        AtomicInteger page1Released = new AtomicInteger();
        ListingContinuation cont = continuation("tok-h", null, page1Released::incrementAndGet);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(head, pref1, pref2, pref3), cont, 0, 0);

        // Skip budget = 2: first two pulls may bypass head for preferred splits.
        assertEquals(List.of(pref1), queue.nextSplitsForBrokerPreferring(1, s -> s != head, 4, 2));
        assertEquals(0, page1Released.get());
        assertEquals(List.of(pref2), queue.nextSplitsForBrokerPreferring(1, s -> s != head, 4, 2));
        assertEquals(0, page1Released.get());

        // Third pull hits head skip budget -> MUST take head unconditionally.
        assertEquals(List.of(head), queue.nextSplitsForBrokerPreferring(1, s -> s != head, 4, 2));
        assertEquals(0, page1Released.get());

        // Draining the last split immediately releases the page lease and zeroes residentFiles.
        assertEquals(List.of(pref3), queue.nextSplitsForBrokerPreferring(1, s -> s != head, 4, 2));
        assertEquals(1, page1Released.get());
        assertEquals(0, queue.residentFiles());
    }

    public void testNextSplitsForBrokerPreferringIgnoresRankedTopNOrder() {
        FileSplit low = splitWithLongRange("s3://bucket/low.parquet", "value", 1, 10);
        FileSplit mid = splitWithLongRange("s3://bucket/mid.parquet", "value", 20, 30);
        FileSplit high = splitWithLongRange("s3://bucket/high.parquet", "value", 100, 200);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(low, mid, high), continuation("tok-topn"));
        queue.reorder(SplitThresholdSkip.bestFirstOrder("value", ElementType.LONG, false, false));

        // Even though predicate prefers `low`, ranked TopN queue must preserve best-first [high, mid, low].
        List<ExternalSplit> taken = queue.nextSplitsForBrokerPreferring(3, s -> s == low, 3, 2);
        assertEquals(List.of(high, mid, low), taken);
    }
}
