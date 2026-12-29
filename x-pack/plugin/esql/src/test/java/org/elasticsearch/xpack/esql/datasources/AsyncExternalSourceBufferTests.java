/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonReaderStatus;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Unit tests for {@link AsyncExternalSourceBuffer} backpressure via {@link AsyncExternalSourceBuffer#waitForSpace()}.
 */
public class AsyncExternalSourceBufferTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static Page createTestPage(int numColumns, int numRows) {
        IntBlock.Builder[] builders = new IntBlock.Builder[numColumns];
        for (int c = 0; c < numColumns; c++) {
            builders[c] = BLOCK_FACTORY.newIntBlockBuilder(numRows);
            for (int r = 0; r < numRows; r++) {
                builders[c].appendInt(r);
            }
        }
        IntBlock[] blocks = new IntBlock[numColumns];
        for (int c = 0; c < numColumns; c++) {
            blocks[c] = builders[c].build();
        }
        return new Page(blocks);
    }

    /**
     * Provenance is stamped on the final snapshot only, the one that reaches the coordinator, and never overrides a
     * key the producer set itself.
     */
    public void testFinalSnapshotCarriesProvenance() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        buffer.statsProvenance(
            path -> Map.of(ExternalStats.SOURCE_IDENTITY_KEY, "producer", ExternalStats.OBJECT_VERSION_KEY, "v-" + path)
        );
        List<Map<String, Object>> contributions = buffer.capturedSourceMetadataSink()
            .computeIfAbsent("a", k -> Collections.synchronizedList(new ArrayList<>()));
        contributions.add(Map.of(ExternalStats.MTIME_MILLIS_KEY, 1L));
        contributions.add(Map.of(ExternalStats.MTIME_MILLIS_KEY, 1L, ExternalStats.OBJECT_VERSION_KEY, "own"));

        assertEquals(
            "an in-flight snapshot is not stamped",
            List.of(Map.of(ExternalStats.MTIME_MILLIS_KEY, 1L), contributions.get(1)),
            buffer.capturedSourceMetadataSnapshot().get("a")
        );

        buffer.finish(true);
        assertTrue(buffer.isFinished());
        assertEquals(
            List.of(
                Map.of(
                    ExternalStats.MTIME_MILLIS_KEY,
                    1L,
                    ExternalStats.SOURCE_IDENTITY_KEY,
                    "producer",
                    ExternalStats.OBJECT_VERSION_KEY,
                    "v-a"
                ),
                Map.of(
                    ExternalStats.MTIME_MILLIS_KEY,
                    1L,
                    ExternalStats.SOURCE_IDENTITY_KEY,
                    "producer",
                    ExternalStats.OBJECT_VERSION_KEY,
                    "own"
                )
            ),
            buffer.capturedSourceMetadataSnapshot().get("a")
        );
    }

    public void testWaitForSpaceReturnsCompletedWhenBufferHasRoom() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        SubscribableListener<Void> space = buffer.waitForSpace();
        assertTrue("waitForSpace should be immediately done when buffer is empty", space.isDone());
        buffer.finish(true);
    }

    public void testWaitForSpaceReturnsPendingWhenBufferFull() {
        long maxBufferBytes = 1500;
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(maxBufferBytes);

        while (buffer.bytesInBuffer() < maxBufferBytes) {
            buffer.addPage(createTestPage(2, 50));
        }
        assertTrue(buffer.bytesInBuffer() >= maxBufferBytes);

        SubscribableListener<Void> space = buffer.waitForSpace();
        assertFalse("waitForSpace should NOT be done when buffer is full", space.isDone());

        buffer.pollPage().releaseBlocks();
        assertTrue("waitForSpace should complete after pollPage frees space", space.isDone());

        buffer.finish(true);
    }

    public void testPollPageCallbackRunsBeforeSizeDrops() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        buffer.addPage(createTestPage(2, 10));
        assertEquals(1, buffer.size());
        AtomicBoolean sawPageWhileSized = new AtomicBoolean();
        Page polled = buffer.pollPage(page -> {
            assertEquals(1, buffer.size());
            sawPageWhileSized.set(true);
        });
        assertTrue(sawPageWhileSized.get());
        assertEquals(0, buffer.size());
        polled.releaseBlocks();
        buffer.finish(true);
    }

    public void testWaitForSpaceCompletesOnFinish() {
        long maxBufferBytes = 1500;
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(maxBufferBytes);

        while (buffer.bytesInBuffer() < maxBufferBytes) {
            buffer.addPage(createTestPage(2, 50));
        }

        SubscribableListener<Void> space = buffer.waitForSpace();
        assertFalse(space.isDone());

        buffer.finish(true);
        assertTrue("waitForSpace should complete when buffer is finished (cancelled)", space.isDone());
    }

    /**
     * A producer parked on a signal the buffer does not own (the iterator's {@code waitForReady()})
     * must still be woken by a hard finish (cancel / DELETE), without that signal ever completing.
     */
    public void testWaitForReadyOrFinishedCompletesOnHardFinish() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        SubscribableListener<Void> signal = new SubscribableListener<>();
        SubscribableListener<Void> park = buffer.waitForReadyOrFinished(signal);
        assertNotSame("a pending signal must be wrapped", signal, park);
        assertFalse(park.isDone());

        buffer.finish(true);
        assertTrue("finish(true) must end a park on the iterator's readiness", park.isDone());
        assertTrue("wake is a successful completion, the producer exits on noMoreInputs", park.isSuccess());
        assertFalse("the upstream signal is not touched", signal.isDone());
    }

    /** STOP ({@code finish(false)}) wakes the park too: buffered pages stay, un-started work is dropped. */
    public void testWaitForReadyOrFinishedCompletesOnStop() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        Page queued = createTestPage(1, 4);
        buffer.addPage(queued);
        SubscribableListener<Void> signal = new SubscribableListener<>();
        SubscribableListener<Void> park = buffer.waitForReadyOrFinished(signal);
        assertFalse(park.isDone());

        assertTrue(buffer.finish(false));
        assertTrue(park.isDone());
        assertTrue(park.isSuccess());
        assertFalse(signal.isDone());
        assertSame("STOP keeps the queued page reachable", queued, buffer.pollPage());
        queued.releaseBlocks();
        buffer.finish(true);
    }

    /** STOP marks a running read partial before the buffer completes, so the driver's final status carries it. */
    public void testStopMarksPartialBeforeCompletion() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        AtomicBoolean partialAtCompletion = new AtomicBoolean();
        buffer.addCompletionListener(ActionListener.running(() -> partialAtCompletion.set(buffer.isPartial())));

        assertTrue(buffer.stop());
        assertTrue(buffer.isFinished());
        assertTrue(partialAtCompletion.get());
    }

    /** STOP after the producer finished on its own cuts nothing and leaves the read complete. */
    public void testStopAfterNaturalFinishIsNotPartial() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        assertTrue(buffer.finish(false));

        assertFalse(buffer.stop());
        assertFalse(buffer.isPartial());
    }

    /** STOP racing natural EOF: exactly one wins, and the read is partial only if STOP won. */
    public void testStopRacingNaturalFinishIsPartialOnlyIfStopWins() throws Exception {
        for (int i = 0; i < 100; i++) {
            AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
            CyclicBarrier barrier = new CyclicBarrier(2);
            AtomicBoolean eofWon = new AtomicBoolean();
            Thread producer = new Thread(() -> {
                safeAwait(barrier);
                eofWon.set(buffer.finish(false));
            });
            producer.start();
            safeAwait(barrier);
            boolean stopWon = buffer.stop();
            producer.join();

            assertNotEquals(stopWon, eofWon.get());
            assertEquals(stopWon, buffer.isPartial());
        }
    }

    public void testWaitForReadyOrFinishedCompletesOnFailure() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        SubscribableListener<Void> signal = new SubscribableListener<>();
        SubscribableListener<Void> park = buffer.waitForReadyOrFinished(signal);
        assertFalse(park.isDone());

        buffer.onFailure(new IOException("boom"));
        assertTrue(park.isDone());
        assertTrue("the park itself succeeds; the failure is reported through the buffer", park.isSuccess());
        assertFalse(signal.isDone());
        buffer.finish(true);
    }

    /** The iterator's own completion, success or failure, is forwarded unchanged so a failing read still fails the producer. */
    public void testWaitForReadyOrFinishedForwardsSignal() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);

        SubscribableListener<Void> ok = new SubscribableListener<>();
        SubscribableListener<Void> okPark = buffer.waitForReadyOrFinished(ok);
        ok.onResponse(null);
        assertTrue(okPark.isDone());
        assertTrue(okPark.isSuccess());

        SubscribableListener<Void> failing = new SubscribableListener<>();
        SubscribableListener<Void> failingPark = buffer.waitForReadyOrFinished(failing);
        IOException failure = new IOException("read failed");
        failing.onFailure(failure);
        assertTrue(failingPark.isDone());
        assertFalse(failingPark.isSuccess());
        AtomicReference<Exception> seen = new AtomicReference<>();
        failingPark.addListener(ActionListener.wrap(v -> fail("expected failure"), seen::set));
        assertSame(failure, seen.get());

        // A late completion of the signal after the buffer woke the park is a no-op.
        SubscribableListener<Void> late = new SubscribableListener<>();
        SubscribableListener<Void> latePark = buffer.waitForReadyOrFinished(late);
        buffer.finish(true);
        assertTrue(latePark.isSuccess());
        late.onFailure(new IOException("too late"));
        assertTrue("a wake already won; the late failure must not flip the park", latePark.isSuccess());
    }

    public void testWaitForReadyOrFinishedIsDoneWhenAlreadyFinished() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        buffer.finish(true);
        SubscribableListener<Void> signal = new SubscribableListener<>();
        SubscribableListener<Void> park = buffer.waitForReadyOrFinished(signal);
        assertTrue("a park registered after finish must be complete (publish-then-recheck)", park.isDone());
        assertTrue(park.isSuccess());
        assertFalse(signal.isDone());

        SubscribableListener<Void> done = SubscribableListener.newSucceeded(null);
        assertSame("an already-done signal is returned as is", done, buffer.waitForReadyOrFinished(done));
    }

    public void testBufferConsistentAfterFullAndDrain() {
        long maxBufferBytes = 1500;
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(maxBufferBytes);

        long expectedBytes = 0;
        while (buffer.bytesInBuffer() < maxBufferBytes) {
            Page p = createTestPage(2, 50);
            expectedBytes += p.ramBytesUsedByBlocks();
            buffer.addPage(p);
        }
        assertTrue(buffer.bytesInBuffer() >= maxBufferBytes);
        int sizeBeforeWait = buffer.size();

        assertEquals(sizeBeforeWait, buffer.size());
        assertEquals(expectedBytes, buffer.bytesInBuffer());
        assertFalse(buffer.noMoreInputs());

        for (int i = 0; i < sizeBeforeWait; i++) {
            Page p = buffer.pollPage();
            assertNotNull(p);
            p.releaseBlocks();
        }
        assertEquals(0, buffer.size());
        assertEquals(0, buffer.bytesInBuffer());
        buffer.finish(true);
    }

    /**
     * Regression test for a lost-wakeup race between {@link AsyncExternalSourceBuffer#addPage(Page)}
     * and {@link AsyncExternalSourceBuffer#pollPage()}.
     * <p>
     * The prior implementation guarded {@code notifyNotEmpty()} on a snapshot of {@code bytesInBuffer}
     * taken BEFORE the page was inserted into the queue, and guarded {@code notifyNotFull()} on a
     * threshold-crossing check using that same snapshot. A consumer that drained the queue and
     * installed a {@code notEmptyFuture} in the tiny window between a producer's {@code getAndAdd}
     * and {@code queue.add} would be orphaned — the producer would see {@code prevBytes != 0} and
     * skip the wakeup. On buffers with a low max capacity this deadlocks both sides.
     * <p>
     * This test runs tens of thousands of add/poll interleavings against a small buffer. Pre-fix it
     * reliably hangs; post-fix it completes in well under the safety deadline.
     */
    public void testNoLostWakeupUnderConcurrentAddAndPoll() throws Exception {
        // Tight buffer to force frequent back-pressure flips. Each test page is ~224 B (2 cols x 1 row
        // IntBlocks), so 3 * 8224 comfortably fits a handful of pages, with producer regularly waiting.
        final long maxBufferBytes = 3L * 8224;
        final int iterations = 50;
        final int pagesPerIteration = 5_000;
        final long deadlineNanos = TimeUnit.SECONDS.toNanos(30);

        for (int iter = 0; iter < iterations; iter++) {
            AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(maxBufferBytes);
            AtomicInteger pagesAdded = new AtomicInteger();
            AtomicInteger pagesConsumed = new AtomicInteger();
            AtomicReference<Throwable> producerError = new AtomicReference<>();

            Thread producer = new Thread(() -> {
                try {
                    for (int i = 0; i < pagesPerIteration; i++) {
                        SubscribableListener<Void> space = buffer.waitForSpace();
                        if (space.isDone() == false) {
                            PlainActionFuture<Void> fut = new PlainActionFuture<>();
                            space.addListener(fut);
                            fut.actionGet(TimeValue.timeValueSeconds(10));
                        }
                        buffer.addPage(createTestPage(2, 1));
                        pagesAdded.incrementAndGet();
                    }
                    buffer.finish(false);
                } catch (Throwable t) {
                    producerError.set(t);
                }
            }, "async-buffer-producer");
            producer.setDaemon(true);
            producer.start();

            long deadline = System.nanoTime() + deadlineNanos;
            while (buffer.isFinished() == false) {
                Page p = buffer.pollPage();
                if (p != null) {
                    p.releaseBlocks();
                    pagesConsumed.incrementAndGet();
                } else {
                    IsBlockedResult blk = buffer.waitForReading();
                    if (blk.listener().isDone() == false) {
                        PlainActionFuture<Void> fut = new PlainActionFuture<>();
                        blk.listener().addListener(fut);
                        try {
                            fut.actionGet(TimeValue.timeValueSeconds(10));
                        } catch (Exception e) {
                            throw new AssertionError(
                                "consumer stuck waiting for data (lost wakeup) iter="
                                    + iter
                                    + " addedSoFar="
                                    + pagesAdded.get()
                                    + " consumedSoFar="
                                    + pagesConsumed.get()
                                    + " queueSize="
                                    + buffer.size()
                                    + " bytesInBuffer="
                                    + buffer.bytesInBuffer(),
                                e
                            );
                        }
                    }
                }
                if (System.nanoTime() > deadline) {
                    throw new AssertionError(
                        "test deadline exceeded iter="
                            + iter
                            + " added="
                            + pagesAdded.get()
                            + " consumed="
                            + pagesConsumed.get()
                            + " queueSize="
                            + buffer.size()
                            + " bytesInBuffer="
                            + buffer.bytesInBuffer()
                    );
                }
            }

            producer.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse("producer thread should have exited", producer.isAlive());
            assertNull("producer threw", producerError.get());
            assertEquals("all pages should have been added", pagesPerIteration, pagesAdded.get());
            assertEquals("all pages should have been consumed", pagesPerIteration, pagesConsumed.get());
            assertEquals(0, buffer.size());
            assertEquals(0, buffer.bytesInBuffer());
        }
    }

    /**
     * Regression test for a leak where a page buffered before {@link AsyncExternalSourceBuffer#onFailure}
     * is never released.
     * <p>
     * {@code onFailure} deliberately leaves already-queued pages in place so the driver can drain them
     * via {@code getOutput()}/{@link AsyncExternalSourceBuffer#pollPage()} before the failure surfaces.
     * But {@link AsyncExternalSourceOperator#close()} always calls {@code finish(true)}, and the prior
     * implementation gated {@code AsyncExternalSourceBuffer#discardPages} behind the {@code noMoreInputs}
     * CAS transition — which {@code onFailure} had already performed, so {@code finish(true)} always lost
     * the race and skipped the discard. A close that arrives without the driver ever draining the queue
     * (e.g. cross-driver task cancellation cutting this operator's poll loop before it runs) leaked the
     * page's blocks forever.
     */
    public void testFinishAfterFailureStillDiscardsQueuedPages() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        Page page = createTestPage(2, 5);
        IntBlock block = page.getBlock(0);
        buffer.addPage(page);
        assertEquals(1, buffer.size());

        buffer.onFailure(new RuntimeException("simulated read failure"));
        assertEquals("onFailure must not itself discard: the driver may still drain via pollPage()", 1, buffer.size());
        assertFalse(block.isReleased());

        // Simulates AsyncExternalSourceOperator#close() -> finish() arriving without the driver ever
        // polling this page out (e.g. abrupt cancellation before the operator's own poll loop ran).
        boolean transitioned = buffer.finish(true);
        assertFalse("onFailure already performed the transition", transitioned);
        assertEquals("finish(true) must discard the page onFailure left queued", 0, buffer.size());
        assertEquals(0, buffer.bytesInBuffer());
        assertTrue("the page's blocks must be released, not leaked", block.isReleased());
    }

    /**
     * {@code addPage} consumes the page on entry. A throw from {@code notifyNotEmpty} (a
     * {@code waitForReading} listener) must not return ownership: the page stays pollable with
     * live blocks.
     */
    public void testAddPageThrowAfterEnqueueLeavesPagePollable() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        Page page = createTestPage(2, 5);
        IntBlock block = page.getBlock(0);
        IsBlockedResult blocked = buffer.waitForReading();
        assertFalse(blocked.listener().isDone());
        blocked.listener().addListener(new ActionListener<>() {
            @Override
            public void onResponse(Void unused) {
                throw new RuntimeException("notifyNotEmpty");
            }

            @Override
            public void onFailure(Exception e) {}
        });
        expectThrows(AssertionError.class, () -> buffer.addPage(page));
        Page polled = buffer.pollPage();
        assertSame(page, polled);
        assertFalse("blocks must stay live after addPage throws", block.isReleased());
        assertEquals(5, polled.getPositionCount());
        polled.releaseBlocks();
        buffer.finish(true);
    }

    /**
     * Companion to {@link #testFinishAfterFailureStillDiscardsQueuedPages} for the non-failure case: a
     * prior {@code finish(false)} (natural producer EOF, called before the driver drained every page)
     * must not prevent a later {@code finish(true)} — e.g. from {@code AsyncExternalSourceOperator#close()}
     * — from discarding whatever is still queued.
     */
    public void testFinishTrueAfterFinishFalseStillDiscardsQueuedPages() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        Page page = createTestPage(2, 5);
        IntBlock block = page.getBlock(0);
        buffer.addPage(page);
        assertEquals(1, buffer.size());

        // Producer reached natural EOF before the driver polled this page out.
        boolean firstTransitioned = buffer.finish(false);
        assertTrue(firstTransitioned);
        assertEquals(1, buffer.size());
        assertFalse(block.isReleased());

        boolean secondTransitioned = buffer.finish(true);
        assertFalse("finish(false) already performed the transition", secondTransitioned);
        assertEquals("finish(true) must discard the page finish(false) left queued", 0, buffer.size());
        assertEquals(0, buffer.bytesInBuffer());
        assertTrue("the page's blocks must be released, not leaked", block.isReleased());
    }

    public void testOnFailurePreservesFirstFailureAndSuppressesLaterFailures() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        // Use ElasticsearchException subtypes: classify() returns them as-is, so identity assertions hold.
        CircuitBreakingException first = new CircuitBreakingException("first", CircuitBreaker.Durability.TRANSIENT);
        CircuitBreakingException late = new CircuitBreakingException("late", CircuitBreaker.Durability.TRANSIENT);

        buffer.onFailure(first);
        buffer.onFailure(late);
        buffer.onFailure(first);  // same instance as winner — must be ignored, not double-suppressed

        assertSame(first, buffer.failure());
        assertArrayEquals(new Throwable[] { late }, first.getSuppressed());
    }

    /**
     * A later failure that already suppresses the first one (because both are shared with another split that attached
     * them in the opposite order) must not be suppressed back onto it. The first failure is still the one surfaced, so
     * the operator classifies it by its own type.
     */
    public void testSecondFailureDoesNotCreateACycle() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        CircuitBreakingException a = new CircuitBreakingException("[parquet reader]", CircuitBreaker.Durability.TRANSIENT);
        CircuitBreakingException b = new CircuitBreakingException("[parquet sliding window]", CircuitBreaker.Durability.TRANSIENT);
        b.addSuppressed(a);

        buffer.onFailure(a);
        buffer.onFailure(b);

        assertSame(a, buffer.failure());
        assertArrayEquals("b already reaches a, so suppressing it onto a would loop", new Throwable[0], a.getSuppressed());
    }

    /**
     * Losers arriving at {@link AsyncExternalSourceBuffer#onFailure} after the winner is stored must
     * be classified before being added to the suppressed list. Storage-URI messages in raw SDK
     * exceptions (e.g. {@link IOException} from an S3 read) must not surface through the
     * {@code suppressed[]} array that {@code innerToXContent} serialises into the API response.
     */
    public void testOnFailureClassifiesLosersBeforeSuppressing() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        CircuitBreakingException first = new CircuitBreakingException("first", CircuitBreaker.Durability.TRANSIENT);
        // A raw IOException with a storage URI in the message: classify() must strip it before the
        // exception enters the suppressed[] array that innerToXContent serialises into the API response.
        IOException rawIo = new IOException("s3://my-bucket/path/file.parquet: read failed");

        buffer.onFailure(first);
        buffer.onFailure(rawIo);

        Throwable[] suppressed = first.getSuppressed();
        assertEquals(1, suppressed.length);
        Throwable classifiedIo = suppressed[0];
        assertNotSame("loser IOException must be classified, not stored raw", rawIo, classifiedIo);
        assertTrue("classified suppressed message must be safe for users", ExternalFailures.safeForUserMessage(classifiedIo.getMessage()));
    }

    public void testConcurrentOnFailureSelectsExactlyOneFirstFailure() throws Exception {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        int failureCount = 10;
        List<RuntimeException> reported = new ArrayList<>(failureCount);
        CyclicBarrier start = new CyclicBarrier(failureCount);
        AtomicReference<Throwable> threadFailure = new AtomicReference<>();
        Thread[] reporters = new Thread[failureCount];

        for (int i = 0; i < failureCount; i++) {
            // CircuitBreakingException is an ElasticsearchException; classify() returns it as-is,
            // so identity assertions below remain valid after the classify-once change in onFailure.
            RuntimeException failure = new CircuitBreakingException("failure-" + i, CircuitBreaker.Durability.TRANSIENT);
            reported.add(failure);
            reporters[i] = new Thread(() -> {
                try {
                    start.await();
                    buffer.onFailure(failure);
                } catch (Throwable t) {
                    threadFailure.compareAndSet(null, t);
                }
            }, "async-buffer-failure-" + i);
            reporters[i].setDaemon(true);
            reporters[i].start();
        }
        for (Thread reporter : reporters) {
            reporter.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse("failure reporter should have exited", reporter.isAlive());
        }
        assertNull("failure reporter threw", threadFailure.get());

        Throwable retained = buffer.failure();
        assertTrue("the retained failure must be one of the reports", reported.contains(retained));
        List<Throwable> suppressed = List.of(retained.getSuppressed());
        assertEquals(failureCount - 1, suppressed.size());
        for (RuntimeException failure : reported) {
            long occurrences = suppressed.stream().filter(candidate -> candidate == failure).count();
            assertEquals(failure == retained ? 0L : 1L, occurrences);
        }
    }

    public void testFormatReaderStatusGetterMatchesLastRecorded() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertNull(buffer.formatReaderStatus());

        buffer.recordFormatReaderStatus(new NdJsonReaderStatus(3L, 0L));
        assertEquals(new NdJsonReaderStatus(3L, 0L), buffer.formatReaderStatus());

        // Latest snapshot replaces (does not merge) the prior one.
        buffer.recordFormatReaderStatus(new NdJsonReaderStatus(5L, 17L));
        assertEquals(new NdJsonReaderStatus(5L, 17L), buffer.formatReaderStatus());

        // Null clears the recorded snapshot.
        buffer.recordFormatReaderStatus(null);
        assertNull(buffer.formatReaderStatus());
    }

    public void testUntrackedBytesDoNotDropTrackedObject() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        buffer.trackStorageObject(object);
        object.setBytesRead(250);
        buffer.addBytesRead(46);
        assertEquals("schema fold plus live split bytes", 296L, buffer.bytesRead());
        object.setBytesRead(300);
        assertEquals("tracked object must still contribute live growth", 346L, buffer.bytesRead());
    }

    public void testBytesReadAccumulatesPositiveDeltas() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertEquals(0L, buffer.bytesRead());

        buffer.addBytesRead(100);
        buffer.addBytesRead(250);
        assertEquals(350L, buffer.bytesRead());

        // Non-positive deltas are ignored.
        buffer.addBytesRead(0);
        buffer.addBytesRead(-50);
        assertEquals(350L, buffer.bytesRead());
    }

    public void testRequestAndRetryCountsAccumulatePositiveDeltas() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.addRequestCount(2);
        buffer.addRetryCount(1);
        buffer.addRequestCount(3);
        buffer.addRetryCount(4);
        assertEquals(5L, buffer.requestCount());
        assertEquals(5L, buffer.retryCount());
        buffer.addRequestCount(0);
        buffer.addRetryCount(-1);
        assertEquals(5L, buffer.requestCount());
        assertEquals(5L, buffer.retryCount());
    }

    public void testInFlightRequestsVisibleBeforeCommit() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        object.setRequests(1);
        buffer.trackStorageObject(object);
        object.setRequests(3);
        object.setRetries(2);
        assertEquals(2L, buffer.requestCount());
        assertEquals(2L, buffer.retryCount());
        buffer.commitInFlightBytes();
        assertEquals(2L, buffer.requestCount());
        buffer.commitInFlightBytes();
        assertEquals("the same live request delta must not be added twice", 2L, buffer.requestCount());
    }

    public void testInFlightBytesVisibleBeforeCommit() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        buffer.trackStorageObject(object);

        object.setBytesRead(250);
        assertEquals("live delta must be visible before commit", 250L, buffer.bytesRead());
    }

    public void testCommitDoesNotDoubleCount() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        buffer.trackStorageObject(object);
        object.setBytesRead(250);

        buffer.commitInFlightBytes();
        assertEquals(250L, buffer.bytesRead());
        buffer.commitInFlightBytes();
        assertEquals("the same live delta must not be added twice", 250L, buffer.bytesRead());

        object.setBytesRead(300);
        assertEquals("commit must keep the object tracked", 300L, buffer.bytesRead());
    }

    public void testFinishInFlightBytesKeepsCommittedAndDropsLiveDelta() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        buffer.trackStorageObject(object);
        object.setBytesRead(250);

        buffer.finishInFlightBytes();
        assertEquals(250L, buffer.bytesRead());

        object.setBytesRead(400);
        assertEquals("finish must stop following later increments", 250L, buffer.bytesRead());
    }

    /**
     * {@link org.elasticsearch.xpack.esql.datasources.spi.MeteredInputStream} holds the last
     * partial 256 KiB until close. Finishing after that close folds the tail; finishing first
     * drops it.
     */
    public void testFinishAfterMeteredStreamCloseIncludesRemainder() throws Exception {
        byte[] payload = randomByteArrayOfLength(between(1, 1024));
        RemainderStorageObject object = new RemainderStorageObject(payload);
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.trackStorageObject(object);
        try (InputStream in = object.newStream()) {
            assertEquals(payload.length, in.read(payload));
            assertEquals("unpublished tail is invisible until close", 0L, buffer.bytesRead());
        }
        assertEquals("close publishes the tail while the object is still tracked", payload.length, buffer.bytesRead());
        buffer.finishInFlightBytes();
        assertEquals(payload.length, buffer.bytesRead());
    }

    public void testFinishBeforeMeteredStreamCloseDropsRemainder() throws Exception {
        byte[] payload = randomByteArrayOfLength(between(1, 1024));
        RemainderStorageObject object = new RemainderStorageObject(payload);
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.trackStorageObject(object);
        InputStream in = object.newStream();
        try {
            assertEquals(payload.length, in.read(payload));
            buffer.finishInFlightBytes();
        } finally {
            in.close();
        }
        assertEquals("untracking before close drops the unpublished tail", 0L, buffer.bytesRead());
    }

    public void testCommitIgnoresThrowAndDoesNotResetBaseline() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject object = new MutableMetricsStorageObject();
        buffer.trackStorageObject(object);
        object.setBytesRead(100);
        buffer.commitInFlightBytes();
        assertEquals(100L, buffer.bytesRead());

        object.failMetrics();
        buffer.commitInFlightBytes();
        assertEquals("bytesRead must stay at committed while metrics throws", 100L, buffer.bytesRead());

        object.recoverMetrics();
        assertEquals("a throw must not reset the baseline and double-count", 100L, buffer.bytesRead());

        object.setBytesRead(150);
        assertEquals("commit must keep tracking after a failed snapshot", 150L, buffer.bytesRead());
    }

    public void testTrackFoldsPreviousObject() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        MutableMetricsStorageObject first = new MutableMetricsStorageObject();
        MutableMetricsStorageObject second = new MutableMetricsStorageObject();
        buffer.trackStorageObject(first);
        first.setBytesRead(10);
        first.setBytesRead(15);

        buffer.trackStorageObject(second);
        assertEquals(15L, buffer.bytesRead());

        second.setBytesRead(7);
        assertEquals(22L, buffer.bytesRead());

        MutableMetricsStorageObject third = new MutableMetricsStorageObject();
        third.setBytesRead(5);
        buffer.trackStorageObject(third);
        assertEquals("only growth after track counts", 22L, buffer.bytesRead());
        third.setBytesRead(8);
        assertEquals(25L, buffer.bytesRead());
    }

    public void testSplitTrackingTriplet() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertEquals(0, buffer.splitsTotal());
        assertEquals(0, buffer.splitsProcessed());
        assertEquals(0, buffer.currentSplit());

        buffer.setSplitsTotal(4);
        assertEquals(4, buffer.splitsTotal());

        buffer.setCurrentSplit(1);
        buffer.incSplitsProcessed();
        assertEquals(1, buffer.currentSplit());
        assertEquals(1, buffer.splitsProcessed());

        buffer.setCurrentSplit(2);
        buffer.incSplitsProcessed();
        assertEquals(2, buffer.currentSplit());
        assertEquals(2, buffer.splitsProcessed());
    }

    public void testRecordInformationalWarningDoesNotFlipPartial() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.recordInformationalWarning("null-filled row 3");
        assertFalse("an informational reader warning is not a partial-result signal", buffer.isPartial());
        assertEquals("null-filled row 3", buffer.pollWarning());
        assertNull(buffer.pollWarning());
    }

    public void testRecordInformationalWarningSharesQueueWithPartialResultsWarnings() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.recordWarning("truncated at external_max_record_size");
        buffer.recordInformationalWarning("null-filled row 3");
        assertTrue(buffer.isPartial());
        assertEquals("truncated at external_max_record_size", buffer.pollWarning());
        assertEquals("null-filled row 3", buffer.pollWarning());
        assertNull(buffer.pollWarning());
    }

    /**
     * The whole point of the central cap: many independent per-segment/per-chunk {@link SkipWarnings}
     * instances feeding the same buffer must not multiply the header count by the segment/chunk count.
     * <p>
     * Uses the same real-thread-contention pattern as {@link #testNoLostWakeupUnderConcurrentAddAndPoll}
     * rather than a sequential loop, so the cap is exercised under genuine concurrent access to the
     * shared counter — matching how independent parse-worker threads actually drive
     * {@link AsyncExternalSourceBuffer#recordInformationalWarning} for one chunk/segment each. Regression
     * coverage for the streaming per-chunk flood. Admission through the shared budget and insertion into
     * the per-driver buffer are separate concurrent steps, so the contract does not assign the overflow
     * marker a global position among accepted payload warnings.
     */
    public void testRecordInformationalWarningAppliesOneGlobalCapAcrossManyCallers() throws Exception {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        InformationalWarningBudget budget = new InformationalWarningBudget(SkipWarnings.MAX_ADDED_WARNINGS);
        Consumer<String> recordWarning = warning -> {
            String accepted = budget.accept(warning);
            if (accepted != null) {
                buffer.recordInformationalWarning(accepted);
            }
        };
        // One thread per chunk, as 50 independent SkipWarnings instances would drive this method
        // concurrently on the streaming-parallel path.
        int chunks = 50;
        CyclicBarrier barrier = new CyclicBarrier(chunks);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread[] threads = new Thread[chunks];
        for (int c = 0; c < chunks; c++) {
            int chunk = c;
            threads[c] = new Thread(() -> {
                try {
                    barrier.await();
                    recordWarning.accept("chunk " + chunk + " summary");
                    recordWarning.accept("chunk " + chunk + " detail");
                } catch (Throwable t) {
                    error.set(t);
                }
            }, "informational-warning-chunk-" + chunk);
            threads[c].setDaemon(true);
        }
        for (Thread t : threads) {
            t.start();
        }
        for (Thread t : threads) {
            t.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse("chunk thread should have exited", t.isAlive());
        }
        assertNull("chunk thread threw", error.get());

        List<String> drained = new ArrayList<>();
        String w;
        while ((w = buffer.pollWarning()) != null) {
            drained.add(w);
        }

        int maxInformationalWarnings = SkipWarnings.MAX_ADDED_WARNINGS + 1;
        assertEquals(
            "total lines must be bounded regardless of how many chunk threads raced to contribute",
            maxInformationalWarnings,
            drained.size()
        );
        assertEquals("exactly one line must note suppression", 1L, drained.stream().filter(SkipWarnings.overflowMessage()::equals).count());
        assertFalse(buffer.isPartial());
    }

    /**
     * A hard-cutting {@code finish(true)} that wins the running→finishing transition (task cancel / async DELETE /
     * LIMIT teardown while the producer is still reading) must arm {@link AsyncExternalSourceBuffer#readCancelled()}
     * so the runtime read's {@code StorageRetryCancellation} scope aborts a parked storage backoff.
     */
    public void testFinishTrueArmsReadCancelledWhenTransitioning() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertFalse("a fresh buffer is not cancelled", buffer.readCancelled());
        assertTrue("first finish(true) makes the transition", buffer.finish(true));
        assertTrue("a transitioning draining finish is a hard cut and must arm read cancellation", buffer.readCancelled());
    }

    /**
     * Async STOP is {@code finish(false)}: it keeps buffered pages for a partial response and must NOT arm read
     * cancellation, otherwise an in-flight read would be aborted mid-backoff and the STOP contract (return what was
     * already produced) would degrade into a hard failure.
     */
    public void testFinishFalseDoesNotArmReadCancelled() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertTrue("first finish(false) makes the transition", buffer.finish(false));
        assertFalse("STOP must not arm read cancellation", buffer.readCancelled());
    }

    /**
     * Natural EOF: the producer's own {@code finish(false)} wins the transition, so the driver's later
     * {@code finish(true)} on operator close no longer transitions and must not be mistaken for a cancel.
     */
    public void testNaturalCompletionThenCloseDoesNotArmReadCancelled() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        assertTrue("producer's finish(false) wins the transition at natural EOF", buffer.finish(false));
        assertFalse("the driver's later close is a no-op transition and must not arm cancellation", buffer.finish(true));
        assertFalse("natural completion is not a cancel", buffer.readCancelled());
    }

    /**
     * A producer that fails on its own (real read error) sets {@code noMoreInputs} via {@link
     * AsyncExternalSourceBuffer#onFailure}; a subsequent close's {@code finish(true)} then loses the transition, so
     * read cancellation stays disarmed — there is no other in-flight read to abort.
     */
    public void testOnFailureThenCloseDoesNotArmReadCancelled() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        buffer.onFailure(new RuntimeException("boom"));
        assertFalse("close after a producer failure does not transition", buffer.finish(true));
        assertFalse("a producer's own failure is not a read cancellation", buffer.readCancelled());
    }

    /**
     * End-to-end coverage of the runtime producer read wiring. {@code AsyncExternalSourceOperatorFactory}'s
     * {@code openUnitThenDrain} / {@code drainCurrentUnit} / {@code startSyncWrapperRead} all install the buffer's
     * hard-cancel signal as the ambient {@link StorageRetryCancellation} scope exactly this way —
     * {@code callWithCancellation(buffer::readCancelled, <read>)} — so the read work is what this test reproduces
     * (the real factory adds only the two-executor producer loop around the same seam). A read parked in
     * retry/throttle backoff is modeled by {@link StorageRetryCancellation#sleepWithCancellationChecks}. A hard-cut
     * {@code finish(true)} (task cancel / async DELETE / LIMIT teardown) must arm {@code readCancelled()} so the
     * scoped backoff aborts promptly with {@link TaskCancelledException} instead of sleeping out its budget — the
     * long-lived post-cancel read this change fixes. The scope is the only thing that cuts a backoff already
     * entered; cooperative {@code noMoreInputs} only fires between pulls.
     */
    public void testHardCancelAbortsScopedReadBackoff() throws Exception {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        CountDownLatch readParked = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        long backoffMillis = TimeUnit.SECONDS.toMillis(60);
        long startNanos = System.nanoTime();

        Thread producer = new Thread(() -> {
            try {
                // Mirrors the factory: the read runs inside a scope keyed to buffer::readCancelled.
                StorageRetryCancellation.runWithCancellation(buffer::readCancelled, () -> {
                    readParked.countDown();
                    StorageRetryCancellation.sleepWithCancellationChecks(backoffMillis);
                });
            } catch (Throwable t) {
                thrown.set(t);
            } finally {
                done.countDown();
            }
        }, "async-buffer-read-backoff-hard-cancel");
        producer.setDaemon(true);
        producer.start();

        assertTrue("the read must have parked in backoff", readParked.await(10, TimeUnit.SECONDS));
        // Hard cut while the producer is parked in backoff.
        assertTrue("hard cancel wins the running->finishing transition", buffer.finish(true));

        assertTrue("the scoped backoff must abort after a hard cancel", done.await(10, TimeUnit.SECONDS));
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(
            "abort must not wait out the backoff budget (took " + elapsedMillis + "ms of " + backoffMillis + "ms)",
            elapsedMillis < backoffMillis / 2
        );
        assertTrue(
            "a cancelled read must surface as TaskCancelledException, got " + thrown.get(),
            thrown.get() instanceof TaskCancelledException
        );
        producer.join(TimeUnit.SECONDS.toMillis(10));
        assertFalse("the producer thread must have exited", producer.isAlive());
    }

    /**
     * Companion to {@link #testHardCancelAbortsScopedReadBackoff} proving the runtime scope is keyed to the
     * hard-cut signal only. Async STOP is {@code finish(false)}: it leaves {@code readCancelled()} disarmed, so the
     * same scoped read runs its backoff to completion rather than aborting mid-flight. Arming on STOP would turn a
     * graceful partial-result stop into a {@link TaskCancelledException}; the accepted cost is that STOP waits out
     * the in-flight backoff (bounded by the retry budget) before the producer exits on {@code noMoreInputs}.
     */
    public void testStopDoesNotAbortScopedReadBackoff() throws Exception {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024);
        CountDownLatch readParked = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        // A short real backoff the read is expected to sleep out: STOP must not cut it short.
        long backoffMillis = 200;

        Thread producer = new Thread(() -> {
            try {
                StorageRetryCancellation.runWithCancellation(buffer::readCancelled, () -> {
                    readParked.countDown();
                    StorageRetryCancellation.sleepWithCancellationChecks(backoffMillis);
                });
            } catch (Throwable t) {
                thrown.set(t);
            } finally {
                done.countDown();
            }
        }, "async-buffer-read-backoff-stop");
        producer.setDaemon(true);
        producer.start();

        assertTrue("the read must have parked in backoff", readParked.await(10, TimeUnit.SECONDS));
        // Graceful STOP: keeps buffered pages, must not arm read cancellation.
        assertTrue("STOP wins the running->finishing transition", buffer.finish(false));
        assertFalse("STOP must not arm read cancellation", buffer.readCancelled());

        assertTrue("the read completes its own backoff under STOP", done.await(10, TimeUnit.SECONDS));
        assertNull("STOP must not surface the read as a cancellation failure", thrown.get());
        producer.join(TimeUnit.SECONDS.toMillis(10));
        assertFalse("the producer thread must have exited", producer.isAlive());
    }

    /**
     * Test storage object whose {@link #metrics()} snapshot can be raised, forced to throw, or
     * restored so the in-flight bytes view can be asserted without a real provider.
     */
    private static final class MutableMetricsStorageObject extends AbstractTestStorageObject {
        private volatile long bytesRead;
        private volatile long requestCount;
        private volatile long retryCount;
        private volatile boolean throwOnMetrics;

        void setBytesRead(long bytes) {
            this.bytesRead = bytes;
        }

        void setRequests(long requests) {
            this.requestCount = requests;
        }

        void setRetries(long retries) {
            this.retryCount = retries;
        }

        void failMetrics() {
            throwOnMetrics = true;
        }

        void recoverMetrics() {
            throwOnMetrics = false;
        }

        @Override
        public StorageObjectMetrics metrics() {
            if (throwOnMetrics) {
                throw new IllegalStateException("metrics failed");
            }
            return new StorageObjectMetrics(requestCount, 0L, bytesRead, retryCount);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return InputStream.nullInputStream();
        }

        @Override
        public long length() {
            return 0;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("s3://bucket/test");
        }
    }

    public void testLateDiskCacheWriteAndEvictionRetainedAfterObjectTurnover() {
        AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(1024 * 1024);
        DiskCacheStatsCounters obj1Counters = new DiskCacheStatsCounters();
        StorageObject obj1 = new AttachableDiskCacheStorageObject(obj1Counters);
        StorageObject obj2 = new AttachableDiskCacheStorageObject(new DiskCacheStatsCounters());

        buffer.trackStorageObject(obj1);
        obj1Counters.recordDataMiss();
        obj1Counters.recordDataBytesFromSource(1024L);
        // Simulate object close/turnover before queued background cache write completes.
        buffer.finishInFlightBytes();
        buffer.trackStorageObject(obj2);

        // Background writer finishes old object's task after turnover.
        obj1Counters.recordDataWrite(1024L);
        obj1Counters.recordDataEviction();

        DiskCacheStats stats = buffer.diskCacheStats();
        assertEquals(1L, stats.dataMisses());
        assertEquals(1024L, stats.dataBytesFromSource());
        assertEquals(1L, stats.dataWrites());
        assertEquals(1024L, stats.dataBytesWritten());
        assertEquals(1L, stats.dataEvictions());
        assertTrue(obj1.diskCacheStats().isZero());
    }

    private static final class AttachableDiskCacheStorageObject extends AbstractTestStorageObject {
        private final DiskCacheStatsCounters counters;

        AttachableDiskCacheStorageObject(DiskCacheStatsCounters counters) {
            this.counters = counters;
        }

        @Override
        public boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
            counters.attachSink(target);
            return true;
        }

        @Override
        public DiskCacheStats diskCacheStats() {
            return counters.snapshot();
        }

        @Override
        public StorageIdentity storageIdentity() {
            return StorageIdentity.unique();
        }

        @Override
        public InputStream newStream(long position, long length) {
            return InputStream.nullInputStream();
        }

        @Override
        public long length() {
            return 0;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("s3://bucket/turnover.parquet");
        }
    }

    /** Leaf object whose {@code newStream} is wrapped in {@code MeteredInputStream}. */
    private static final class RemainderStorageObject extends AbstractMeteredStorageObject {
        private final byte[] payload;

        RemainderStorageObject(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return StorageIdentity.unique();
        }

        @Override
        public InputStream newStream(long position, long length) {
            int from = Math.toIntExact(position);
            int len = length == StorageObject.READ_TO_END ? payload.length - from : Math.toIntExact(length);
            int to = Math.min(payload.length, from + Math.max(0, len));
            return metered(new ByteArrayInputStream(payload, from, Math.max(0, to - from)));
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("s3://bucket/test.csv");
        }
    }
}
