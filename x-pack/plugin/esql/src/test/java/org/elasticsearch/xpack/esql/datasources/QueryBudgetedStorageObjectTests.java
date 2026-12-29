/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageObject;
import org.elasticsearch.xpack.esql.datasources.cache.CachingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The metrics-delegation test uses the {@link TestStorageObjects} real-class fixture per AGENTS.md.
 * The remaining tests retain Mockito because they simulate stream lifecycle, async listener callbacks
 * (via {@code doAnswer}), and exception-throwing I/O — a real-class subclass would have to reimplement
 * each, which is what AGENTS.md calls out as "the real class is complex". Tracked as follow-up to
 * incrementally extend {@code TestStorageObjects} with builders for those shapes.
 */
public class QueryBudgetedStorageObjectTests extends ESTestCase {

    private static final DirectBufferFactory FACTORY = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);

    /**
     * Covers the forwarding step in isolation: this decorator over a metered leaf. The full production stack is covered by
     * {@code StorageProviderRegistryTests#testAttachMetricsReachesMeteredLeafThroughProductionChain}.
     */
    public void testAttachMetricsReachesMeteredLeaf() throws Exception {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(
            TestStorageObjects.meteredLeaf(StoragePath.of("s3://bucket/key"), data),
            budget
        );

        obj.attachMetrics(new ExternalSourceMetrics(registry), "s3");
        try (InputStream stream = obj.newStream(0, data.length)) {
            assertArrayEquals(data, stream.readAllBytes());
        }

        Measurement requests = TestStorageObjects.singleMeasurement(
            registry,
            InstrumentType.LONG_COUNTER,
            ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL
        );
        assertEquals(1L, requests.getLong());
        assertEquals("s3", requests.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE));
        assertEquals(
            5L,
            TestStorageObjects.singleMeasurement(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL)
                .getLong()
        );
    }

    public void testStreamCloseReleasesBudget() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        assertEquals(0, budget.inFlight());

        InputStream stream = obj.newStream();
        assertEquals(1, budget.inFlight());

        stream.close();
        assertEquals(0, budget.inFlight());
    }

    public void testStreamDoubleCloseIsSafe() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        InputStream stream = obj.newStream();
        stream.close();
        stream.close();
        assertEquals(0, budget.inFlight());
    }

    public void testReadBytesReleasesOnException() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.readBytes(anyLong(), any(ByteBuffer.class))).thenThrow(new IOException("read error"));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        expectThrows(IOException.class, () -> obj.readBytes(0, ByteBuffer.allocate(10)));
        assertEquals(0, budget.inFlight());
    }

    public void testLengthBypassesBudget() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.length()).thenReturn(42L);

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        assertEquals(42L, obj.length());
        assertEquals(0, budget.inFlight());
    }

    /**
     * Starvation regression for #1151: metadata ops (length/lastModified/exists) must not acquire a
     * budget permit. With a single-permit budget already fully consumed by an open stream, a
     * permit-taking metadata call would block forever (single-threaded here, so it would
     * deadlock/time out). It must instead return immediately without changing the in-flight count.
     */
    public void testMetadataOpsBypassBudgetWhileStreamHoldsOnlyPermit() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        when(delegate.length()).thenReturn(42L);
        when(delegate.lastModified()).thenReturn(Instant.ofEpochMilli(123L));
        when(delegate.exists()).thenReturn(true);

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        InputStream stream = obj.newStream();
        assertEquals(1, budget.inFlight());

        assertEquals(42L, obj.length());
        assertEquals(Instant.ofEpochMilli(123L), obj.lastModified());
        assertTrue(obj.exists());
        assertEquals("metadata ops must not consume the held stream's budget slot", 1, budget.inFlight());

        stream.close();
        assertEquals(0, budget.inFlight());
    }

    @SuppressWarnings("unchecked")
    public void testAsyncReadReleasesBudgetOnSuccess() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        DirectReadBuffer result = new DirectReadBuffer(ByteBuffer.wrap("data".getBytes(StandardCharsets.UTF_8)), () -> {});
        // Decorators call startReadBytesAsync. Mockito mocks skip interface defaults,
        // so stubbing readBytesAsync never completes the listener.
        doAnswer(inv -> {
            ActionListener<DirectReadBuffer> listener = inv.getArgument(4);
            listener.onResponse(result);
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class), anyBoolean());

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<DirectReadBuffer> response = new AtomicReference<>();

        obj.readBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(r -> {
            response.set(r);
            latch.countDown();
        }, e -> latch.countDown()));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertSame(result, response.get());
        assertEquals(0, budget.inFlight());
    }

    @SuppressWarnings("unchecked")
    public void testAsyncReadReleasesBudgetOnFailure() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        doAnswer(inv -> {
            ActionListener<DirectReadBuffer> listener = inv.getArgument(4);
            listener.onFailure(new IOException("async error"));
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class), anyBoolean());

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        CountDownLatch latch = new CountDownLatch(1);

        obj.readBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(r -> latch.countDown(), e -> latch.countDown()));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(0, budget.inFlight());
    }

    public void testMetricsDelegatesToWrapped() {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObjectMetrics snapshot = new StorageObjectMetrics(5, 999, 2048, 1);
        StorageObject delegate = TestStorageObjects.metricsOnly(snapshot);

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        assertSame(snapshot, obj.metrics());
    }

    public void testNewStreamReleasesOnDelegateException() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenThrow(new IOException("connection refused"));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        expectThrows(IOException.class, obj::newStream);
        assertEquals(0, budget.inFlight());
    }

    /**
     * Regression guard: {@code abortStream} must (a) unwrap the {@code PermitReleasingInputStream}
     * and forward the abort to the delegate with the inner stream, and (b) release the budget
     * permit. Forwarding the wrapper would cascade through {@code FilterInputStream.close()} and
     * trigger close-time drain on providers like S3.
     */
    public void testAbortStreamForwardsInnerStreamAndReleasesBudget() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        InputStream wrapper = obj.newStream();
        assertEquals(1, budget.inFlight());

        obj.abortStream(wrapper);

        assertEquals("permit must be released by close", 0, budget.inFlight());
    }

    /**
     * Regression guard: {@code close()} on a wrapper that was already aborted must not
     * re-release the budget permit. Two releases for one acquire would leak budget and
     * eventually starve other queries.
     */
    public void testCloseAfterAbortDoesNotDoubleReleaseBudget() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        InputStream wrapper = obj.newStream();
        assertEquals(1, budget.inFlight());

        obj.abortStream(wrapper);
        assertEquals(0, budget.inFlight());

        wrapper.close();
        assertEquals("close after abort must not re-release the permit", 0, budget.inFlight());
    }

    /**
     * Regression guard: if the delegate's {@code abortStream} throws, the permit must still
     * be released — otherwise a single I/O failure during abort would leak a budget slot
     * for the lifetime of the query.
     */
    public void testAbortStreamReleasesBudgetEvenIfDelegateThrows() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                super.close();
                throw new IOException("abort failed");
            }
        });
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        InputStream wrapper = obj.newStream();
        assertEquals(1, budget.inFlight());

        expectThrows(IOException.class, () -> obj.abortStream(wrapper));
        assertEquals("permit must be released on close", 0, budget.inFlight());
    }

    public void testBindRowGroupStampsQueryIdWhenBudgetIsUnlimited() {
        TaskId queryId = new TaskId("coord", 11);
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(0, 60_000L, null, AdmissionTracker.NOOP, queryId);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(mock(StorageObject.class), budget);
        RowGroupIo lease = new RowGroupIo();
        obj.bindRowGroup(lease);
        assertEquals(queryId, lease.queryId());
        assertFalse(budget.isEnabled());
    }

    public void testAdmissionTimeoutFollowsBudgetConstructor() {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 50L, null);
        StorageObject delegate = mock(StorageObject.class);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        assertEquals(50L, obj.admissionWaitTimeoutMs());
        RangeStorageObject range = new RangeStorageObject(obj, 0, 10);
        assertEquals(50L, range.admissionWaitTimeoutMs());
    }

    @SuppressWarnings("unchecked")
    public void testCallbackReleaseGrantsCloserLease() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 60_000L, null);
        RowGroupIo farther = new RowGroupIo();
        farther.addUnissued(6);
        RowGroupIo closer = new RowGroupIo();
        closer.addUnissued(2);
        budget.bind(farther);
        budget.bind(closer);

        AtomicReference<ActionListener<DirectReadBuffer>> held = new AtomicReference<>();
        CountDownLatch firstStarted = new CountDownLatch(1);
        StorageObject delegate = mock(StorageObject.class);
        doAnswer(inv -> {
            held.set(inv.getArgument(4));
            firstStarted.countDown();
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class), anyBoolean());

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(farther, true)) {
            obj.startReadBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.noop());
        }
        assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
        assertEquals(1, budget.inFlight());

        CountDownLatch closerIssued = new CountDownLatch(1);
        Thread closerThread = new Thread(() -> {
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(closer, true)) {
                obj.startReadBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.noop());
                closerIssued.countDown();
            }
        });
        closerThread.start();
        assertBusy(() -> assertEquals(1, budget.waiterCount()));

        DirectReadBuffer firstResult = new DirectReadBuffer(ByteBuffer.wrap("data".getBytes(StandardCharsets.UTF_8)), () -> {});
        Thread helper = new Thread(() -> held.get().onResponse(firstResult));
        helper.start();
        helper.join(5_000);
        assertTrue("SDK callback on another thread must grant the closer lease", closerIssued.await(5, TimeUnit.SECONDS));
        closerThread.join(5_000);
        assertSame(closer, budget.favoured());
        held.get().onResponse(new DirectReadBuffer(ByteBuffer.wrap("more".getBytes(StandardCharsets.UTF_8)), () -> {}));
        assertEquals(0, budget.inFlight());
    }

    public void testAbortAndCloseRaceDoesNotOverGrantBudget() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(3, 60_000L, null);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenAnswer(inv -> new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        for (int i = 0; i < 200; i++) {
            QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
            InputStream wrapper = obj.newStream();
            CyclicBarrier barrier = new CyclicBarrier(2);
            Thread abortThread = new Thread(() -> {
                try {
                    barrier.await();
                    obj.abortStream(wrapper);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            Thread closeThread = new Thread(() -> {
                try {
                    barrier.await();
                    wrapper.close();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            abortThread.start();
            closeThread.start();
            abortThread.join();
            closeThread.join();
            assertEquals("abort+close must not over-grant the budget", 0, budget.inFlight());
        }
    }

    public void testCancelAfterGrantFailsListenerWithoutDelegate() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(1, 60_000L, null);
        budget.acquire();
        budget.pauseGrantDelivery();
        StorageObject delegate = mock(StorageObject.class);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        CountDownLatch failed = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        Releasable cancel = obj.startReadBytesAsync(
            0,
            4,
            FACTORY,
            Runnable::run,
            ActionListener.wrap(buf -> fail("cancelled grant must not succeed"), e -> {
                error.set(e);
                failed.countDown();
            })
        );
        assertBusy(() -> assertEquals(1, budget.waiterCount()));
        budget.release();
        assertEquals(0, budget.waiterCount());
        cancel.close();
        budget.resumeGrantDelivery();
        assertTrue(failed.await(5, TimeUnit.SECONDS));
        assertThat(error.get(), instanceOf(TaskCancelledException.class));
        assertEquals(0, budget.inFlight());
        verify(delegate, never()).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(), anyBoolean());
    }

    public void testStackedGrantsProgressWhenIoPoolBlocked() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(2, false), 5_000L);
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(2, 5_000L, null);
        limiter.acquire();
        limiter.acquire();
        budget.acquire();
        budget.acquire();
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(
            new ConcurrencyLimitedStorageObject(TestStorageObjects.nativeAsync("data".getBytes(StandardCharsets.UTF_8)), limiter),
            budget
        );
        ExecutorService pool = Executors.newFixedThreadPool(2, r -> new Thread(r, "io-pool"));
        try {
            CountDownLatch gets = new CountDownLatch(2);
            AtomicReference<Exception> getError = new AtomicReference<>();
            for (int i = 0; i < 2; i++) {
                obj.startReadBytesAsync(0, 4, FACTORY, pool, ActionListener.wrap(buf -> {
                    buf.close();
                    gets.countDown();
                }, e -> {
                    getError.set(e);
                    gets.countDown();
                }));
            }
            assertBusy(() -> assertEquals(2, budget.waiterCount()));

            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch syncDone = new CountDownLatch(2);
            for (int i = 0; i < 2; i++) {
                pool.execute(() -> {
                    entered.countDown();
                    try {
                        limiter.acquire();
                        limiter.release();
                    } catch (Exception e) {
                        getError.compareAndSet(null, e);
                    } finally {
                        syncDone.countDown();
                    }
                });
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            budget.release();
            budget.release();
            limiter.release();
            limiter.release();
            assertTrue("GETs must finish without the pool", gets.await(1, TimeUnit.SECONDS));
            assertNull(getError.get());
            assertTrue(syncDone.await(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(2, limiter.availablePermits());
        assertEquals(0, budget.inFlight());
    }

    public void testByteBufferThrowingCallbackReleasesPermitOnce() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(4, 60_000L, null);
        budget.acquire();
        ByteArrayStorageObject leaf = new ByteArrayStorageObject(
            StoragePath.of("mem://test"),
            "hello".getBytes(StandardCharsets.UTF_8),
            0,
            5
        );
        RetryableStorageObject retryable = new RetryableStorageObject(leaf, RetryPolicy.NONE);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(retryable, budget);
        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();

        try (MockLog mockLog = MockLog.capture(PermitGuard.class)) {
            mockLog.addExpectation(
                new MockLog.ExceptionSeenEventExpectation(
                    "dropped callback throw logged",
                    PermitGuard.class.getCanonicalName(),
                    Level.WARN,
                    "async read failed after terminal completion",
                    IllegalStateException.class,
                    "boom"
                )
            );
            obj.readBytesAsync(0, ByteBuffer.allocate(5), Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(Integer n) {
                    responses.incrementAndGet();
                    throw new IllegalStateException("boom");
                }

                @Override
                public void onFailure(Exception e) {
                    failures.incrementAndGet();
                }
            });
            mockLog.assertAllExpectationsMatched();
        }

        assertEquals(1, responses.get());
        assertEquals(0, failures.get());
        assertEquals("unrelated held permit must remain inFlight=1", 1, budget.inFlight());
        budget.release();
        budget.close();
    }

    @SuppressWarnings("unchecked")
    public void testBargeInlineThrowingCallbackReleasesPermitOnce() throws Exception {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(4, 60_000L, null);
        budget.acquire();
        AtomicInteger resultCloses = new AtomicInteger();
        DirectReadBuffer result = new DirectReadBuffer(
            ByteBuffer.wrap("data".getBytes(StandardCharsets.UTF_8)),
            resultCloses::incrementAndGet
        );
        StorageObject delegate = mock(StorageObject.class);
        doAnswer(inv -> {
            ActionListener<DirectReadBuffer> listener = inv.getArgument(4);
            try {
                listener.onResponse(result);
            } catch (Throwable t) {
                result.close();
                throw t;
            }
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class), anyBoolean());

        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();

        IllegalStateException thrown = expectThrows(
            IllegalStateException.class,
            () -> obj.startReadBytesAsync(0, 4, FACTORY, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer r) {
                    responses.incrementAndGet();
                    throw new IllegalStateException("boom");
                }

                @Override
                public void onFailure(Exception e) {
                    failures.incrementAndGet();
                }
            }, true)
        );
        assertEquals("boom", thrown.getMessage());
        assertEquals(1, resultCloses.get());
        assertEquals(1, responses.get());
        assertEquals(0, failures.get());
        assertEquals("unrelated held permit must remain inFlight=1", 1, budget.inFlight());
        budget.release();
        budget.close();
    }

    public void testFailedDirectBufferHandoffClosesBufferOnceThroughProductionStack() {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        StorageObject leaf = new ByteArrayStorageObject(StoragePath.of("s3://bucket/key"), data, 0, data.length);
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(4, false));
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(leaf, limiter);
        RetryableStorageObject retryable = new RetryableStorageObject(limited, RetryPolicy.NONE);
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(4, 60_000L, null);
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(retryable, budget);

        AtomicInteger closeCount = new AtomicInteger();
        DirectBufferFactory countingFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), closeCount::incrementAndGet);
        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();

        obj.startReadBytesAsync(0, 4, countingFactory, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                responses.incrementAndGet();
                throw new IllegalStateException("boom");
            }

            @Override
            public void onFailure(Exception e) {
                failures.incrementAndGet();
            }
        });
        assertEquals(1, closeCount.get());
        assertEquals(1, responses.get());
        assertEquals(0, failures.get());
        assertEquals(0, budget.inFlight());
        assertEquals(4, limiter.availablePermits());
        budget.close();

        // Also verify the default leaf preserves the original exception and closes once under Runnable::run.
        AtomicInteger leafCloses = new AtomicInteger();
        AtomicInteger leafFailures = new AtomicInteger();
        DirectBufferFactory leafFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), leafCloses::incrementAndGet);
        IllegalStateException thrown = expectThrows(
            IllegalStateException.class,
            () -> leaf.startReadBytesAsync(0, 4, leafFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    throw new IllegalStateException("boom");
                }

                @Override
                public void onFailure(Exception e) {
                    leafFailures.incrementAndGet();
                }
            })
        );
        assertEquals("boom", thrown.getMessage());
        assertEquals(1, leafCloses.get());
        assertEquals(0, leafFailures.get());
    }

    @SuppressWarnings("unchecked")
    public void testLateResponseAfterStartFailureDisposesBuffer() throws Exception {
        for (boolean barge : new boolean[] { false, true }) {
            QueryConcurrencyBudget budget = new QueryConcurrencyBudget(4, 60_000L, null);
            AtomicReference<ActionListener<DirectReadBuffer>> captured = new AtomicReference<>();
            StorageObject delegate = mock(StorageObject.class);
            doAnswer(inv -> {
                captured.set(inv.getArgument(4));
                throw new RuntimeException("sync start failure");
            }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class), anyBoolean());

            QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(delegate, budget);
            AtomicInteger responses = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            obj.startReadBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                responses.incrementAndGet();
                buf.close();
            }, e -> failures.incrementAndGet()), barge);

            assertEquals(1, failures.get());
            assertEquals(0, budget.inFlight());

            AtomicInteger lateCloses = new AtomicInteger();
            DirectReadBuffer lateBuffer = new DirectReadBuffer(ByteBuffer.allocate(4), lateCloses::incrementAndGet);
            captured.get().onResponse(lateBuffer);

            assertEquals("late onResponse must be suppressed for barge=" + barge, 0, responses.get());
            assertEquals("failure must fire once for barge=" + barge, 1, failures.get());
            assertEquals("late buffer must be closed once for barge=" + barge, 1, lateCloses.get());
            assertEquals("permit count must stay balanced for barge=" + barge, 0, budget.inFlight());
            budget.close();
        }
    }

    public void testZeroPermitQueryWrapperInlineThrowingCallbackDoesNotFailSubscriber() {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        StorageObject leaf = new ByteArrayStorageObject(StoragePath.of("mem://test"), data, 0, data.length);
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(
            0,
            QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS,
            null,
            AdmissionTracker.NOOP,
            new TaskId("coord", 1)
        );
        QueryBudgetedStorageObject obj = new QueryBudgetedStorageObject(leaf, budget);

        AtomicInteger closeCount = new AtomicInteger();
        DirectBufferFactory countingFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), closeCount::incrementAndGet);
        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();

        obj.startReadBytesAsync(0, 4, countingFactory, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                responses.incrementAndGet();
                throw new IllegalStateException("boom");
            }

            @Override
            public void onFailure(Exception e) {
                failures.incrementAndGet();
            }
        });

        assertEquals(1, responses.get());
        assertEquals(0, failures.get());
        assertEquals(1, closeCount.get());
        budget.close();
    }

    public void testDefaultLeafClosesBufferOnceOnQueuedExecutorException() {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        StorageObject leaf = new ByteArrayStorageObject(StoragePath.of("mem://test"), data, 0, data.length);
        List<Runnable> queued = new ArrayList<>();
        Executor queuingExecutor = queued::add;

        AtomicInteger consumerCloses = new AtomicInteger();
        AtomicInteger consumerFailures = new AtomicInteger();
        DirectBufferFactory consumerFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), consumerCloses::incrementAndGet);
        leaf.startReadBytesAsync(0, 4, consumerFactory, queuingExecutor, new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                throw new IllegalStateException("consumer exception");
            }

            @Override
            public void onFailure(Exception e) {
                consumerFailures.incrementAndGet();
            }
        });
        assertEquals(1, queued.size());
        assertEquals(0, consumerCloses.get());
        IllegalStateException consumerThrown = expectThrows(IllegalStateException.class, () -> queued.remove(0).run());
        assertEquals("consumer exception", consumerThrown.getMessage());
        assertEquals(1, consumerCloses.get());
        assertEquals(0, consumerFailures.get());

        StorageObject failingLeaf = new AbstractTestStorageObject() {
            @Override
            public StoragePath path() {
                return StoragePath.of("mem://failing");
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new IllegalStateException("read exception");
            }
        };
        AtomicInteger readCloses = new AtomicInteger();
        AtomicReference<Exception> readFailure = new AtomicReference<>();
        DirectBufferFactory readFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), readCloses::incrementAndGet);
        failingLeaf.startReadBytesAsync(0, 4, readFactory, queuingExecutor, new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                fail("read threw before response");
            }

            @Override
            public void onFailure(Exception e) {
                readFailure.set(e);
            }
        });
        assertEquals(1, queued.size());
        assertEquals(0, readCloses.get());
        queued.remove(0).run();
        assertEquals(1, readCloses.get());
        assertNotNull(readFailure.get());
        assertEquals("read exception", readFailure.get().getMessage());
    }

    public void testDefaultLeafCloseExceptionSuppression() {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        StorageObject leaf = new ByteArrayStorageObject(StoragePath.of("mem://test"), data, 0, data.length);

        // (a) Same Exception instance thrown by handoff and buffer.close() must not self-suppress.
        IllegalStateException sameEx = new IllegalStateException("same");
        AtomicInteger sameFailures = new AtomicInteger();
        DirectBufferFactory sameFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> { throw sameEx; });
        IllegalStateException sameThrown = expectThrows(
            IllegalStateException.class,
            () -> leaf.startReadBytesAsync(0, 4, sameFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    throw sameEx;
                }

                @Override
                public void onFailure(Exception e) {
                    sameFailures.incrementAndGet();
                }
            })
        );
        assertSame(sameEx, sameThrown);
        assertEquals(0, sameThrown.getSuppressed().length);
        assertEquals(0, sameFailures.get());

        // (b) Distinct Exception from buffer.close() must be suppressed on the handoff exception.
        IllegalStateException handoffEx = new IllegalStateException("handoff");
        IllegalArgumentException closeEx = new IllegalArgumentException("close");
        AtomicInteger distinctFailures = new AtomicInteger();
        DirectBufferFactory distinctFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> { throw closeEx; });
        IllegalStateException distinctThrown = expectThrows(
            IllegalStateException.class,
            () -> leaf.startReadBytesAsync(0, 4, distinctFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    throw handoffEx;
                }

                @Override
                public void onFailure(Exception e) {
                    distinctFailures.incrementAndGet();
                }
            })
        );
        assertSame(handoffEx, distinctThrown);
        assertEquals(1, distinctThrown.getSuppressed().length);
        assertSame(closeEx, distinctThrown.getSuppressed()[0]);
        assertEquals(0, distinctFailures.get());
    }

    public void testDefaultLeafPropagatesErrorWithoutBufferCleanup() {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        StorageObject leaf = new ByteArrayStorageObject(StoragePath.of("mem://test"), data, 0, data.length);

        AtomicInteger consumerErrorCloses = new AtomicInteger();
        AtomicInteger consumerErrorFailures = new AtomicInteger();
        DirectBufferFactory consumerFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), consumerErrorCloses::incrementAndGet);
        AssertionError consumerThrown = expectThrows(
            AssertionError.class,
            () -> leaf.startReadBytesAsync(0, 4, consumerFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    throw new AssertionError("consumer error");
                }

                @Override
                public void onFailure(Exception e) {
                    consumerErrorFailures.incrementAndGet();
                }
            })
        );
        assertEquals("consumer error", consumerThrown.getMessage());
        assertEquals(0, consumerErrorCloses.get());
        assertEquals(0, consumerErrorFailures.get());

        StorageObject errorLeaf = new AbstractTestStorageObject() {
            @Override
            public StoragePath path() {
                return StoragePath.of("mem://error");
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new AssertionError("read error");
            }
        };
        AtomicInteger readErrorCloses = new AtomicInteger();
        AtomicInteger readErrorFailures = new AtomicInteger();
        DirectBufferFactory readFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), readErrorCloses::incrementAndGet);
        AssertionError readThrown = expectThrows(
            AssertionError.class,
            () -> errorLeaf.startReadBytesAsync(0, 4, readFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    fail("read threw Error before response");
                }

                @Override
                public void onFailure(Exception e) {
                    readErrorFailures.incrementAndGet();
                }
            })
        );
        assertEquals("read error", readThrown.getMessage());
        assertEquals(0, readErrorCloses.get());
        assertEquals(0, readErrorFailures.get());

        AssertionError closeError = new AssertionError("close error");
        IllegalStateException handoffEx = new IllegalStateException("handoff");
        AtomicInteger closeErrorFailures = new AtomicInteger();
        DirectBufferFactory closeErrorFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> { throw closeError; });
        AssertionError closeThrown = expectThrows(
            AssertionError.class,
            () -> leaf.startReadBytesAsync(0, 4, closeErrorFactory, Runnable::run, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buf) {
                    throw handoffEx;
                }

                @Override
                public void onFailure(Exception e) {
                    closeErrorFailures.incrementAndGet();
                }
            })
        );
        assertSame(closeError, closeThrown);
        assertEquals(0, closeThrown.getSuppressed().length);
        assertEquals(0, closeErrorFailures.get());
    }

    public void testWrapPushesQueryBudgetBeneathCachingProviderForMissFanOut() throws Exception {
        Path dir = createTempDir("qbudget-caching-wrap");
        StorageIdentity id = StorageIdentity.unique();
        List<ActionListener<DirectReadBuffer>> pending = new ArrayList<>();
        List<DirectBufferFactory> factories = new ArrayList<>();
        List<Long> positions = new ArrayList<>();
        List<Long> lengths = new ArrayList<>();
        AtomicReference<byte[]> dataRef = new AtomicReference<>();
        StorageProvider raw = new StorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                return newObject(path, dataRef.get().length, Instant.EPOCH, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path, length, Instant.EPOCH, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path, length, lastModified, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
                return new AbstractTestStorageObject() {
                    @Override
                    public StorageIdentity storageIdentity() {
                        return id;
                    }

                    @Override
                    public StoragePath path() {
                        return path;
                    }

                    @Override
                    public long length() {
                        return dataRef.get().length;
                    }

                    @Override
                    public long knownLength() {
                        return dataRef.get().length;
                    }

                    @Override
                    public String version() {
                        return version;
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public Instant lastModified() {
                        return Instant.EPOCH;
                    }

                    @Override
                    public InputStream newStream(long position, long len) {
                        return new ByteArrayInputStream(dataRef.get(), (int) position, (int) len);
                    }

                    @Override
                    public Releasable startReadBytesAsync(
                        long position,
                        long len,
                        DirectBufferFactory factory,
                        java.util.concurrent.Executor executor,
                        ActionListener<DirectReadBuffer> listener
                    ) {
                        positions.add(position);
                        lengths.add(len);
                        factories.add(factory);
                        pending.add(listener);
                        return () -> {};
                    }
                };
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists(StoragePath path) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3");
            }

            @Override
            public void close() {}
        };

        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(dir, 32L * 1024L * 1024L, true, DiskSlabByteCache.DataAdmission.ALWAYS);
            QueryConcurrencyBudget budget = new QueryConcurrencyBudget(
                2,
                QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS,
                null,
                AdmissionTracker.NOOP,
                new TaskId("coord", 42)
            )
        ) {
            int blockSize = cache.blockSizeBytes();
            byte[] content = new byte[4 * blockSize];
            random().nextBytes(content);
            dataRef.set(content);

            CachingStorageProvider caching = new CachingStorageProvider(raw, cache);
            StorageProvider wrapped = QueryBudgetedStorageProvider.wrap(caching, budget);
            assertTrue("QueryBudgetedStorageProvider must sit beneath CachingStorageProvider", wrapped instanceof CachingStorageProvider);

            StorageObject obj = wrapped.newObject(StoragePath.of("s3://bucket/fanout.parquet"), content.length, Instant.EPOCH, "v1");
            DirectBufferFactory factory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});

            // Populate middle block [1] so reading [0, 3 * blockSize) fans out into 2 miss runs: [0] and [2].
            assertTrue(
                cache.offerBlockAsync(
                    new DiskSlabByteCache.BlockKey(id, "s3://bucket/fanout.parquet", "v1", content.length, 1L),
                    ByteBuffer.wrap(content, blockSize, blockSize)
                )
            );
            long writeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (cache.writes() < 1 && System.nanoTime() < writeDeadline) {
                Thread.onSpinWait();
            }
            assertEquals(1L, cache.writes());

            CountDownLatch done = new CountDownLatch(1);
            AtomicInteger responses = new AtomicInteger();
            AtomicReference<Exception> failure = new AtomicReference<>();
            obj.startReadBytesAsync(0, 3 * blockSize, factory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                responses.incrementAndGet();
                done.countDown();
            }, e -> {
                failure.set(e);
                done.countDown();
            }));

            assertEquals("both miss runs must reach delegate concurrently", 2, pending.size());
            assertEquals("each fanned-out miss GET must hold its own query permit", 2, budget.inFlight());

            for (int i = 0; i < 2; i++) {
                DirectReadBuffer buf = factories.get(i).allocate(lengths.get(i).intValue());
                buf.buffer().put(content, positions.get(i).intValue(), lengths.get(i).intValue()).flip();
                pending.get(i).onResponse(buf);
            }
            assertTrue(done.await(5, TimeUnit.SECONDS));
            assertNull(failure.get());
            assertEquals(1, responses.get());
            assertEquals("both query permits must be released on completion", 0, budget.inFlight());

            // Warm disk hit after writes drain consumes zero query permits.
            long warmDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (cache.writes() < 3 && System.nanoTime() < warmDeadline) {
                Thread.onSpinWait();
            }
            assertEquals(3L, cache.writes());
            CountDownLatch hitDone = new CountDownLatch(1);
            AtomicReference<Exception> hitFailure = new AtomicReference<>();
            obj.startReadBytesAsync(0, 3 * blockSize, factory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                hitDone.countDown();
            }, e -> {
                hitFailure.set(e);
                hitDone.countDown();
            }));
            assertTrue(hitDone.await(5, TimeUnit.SECONDS));
            assertNull(hitFailure.get());
            assertEquals("warm disk hit must not hit delegate", 2, pending.size());
            assertEquals(0, budget.inFlight());
        }
    }

    public void testWrapDescendsThroughDeferredPoolLeaseKeepingLazyBorrow() throws Exception {
        Path dir = createTempDir("qbudget-deferred-lease");
        StorageIdentity id = StorageIdentity.unique();
        List<ActionListener<DirectReadBuffer>> pending = new ArrayList<>();
        List<DirectBufferFactory> factories = new ArrayList<>();
        List<Long> positions = new ArrayList<>();
        List<Long> lengths = new ArrayList<>();
        AtomicInteger borrowCount = new AtomicInteger();
        AtomicReference<byte[]> dataRef = new AtomicReference<>();
        StorageProvider raw = new StorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                return newObject(path, dataRef.get().length, Instant.EPOCH, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path, length, Instant.EPOCH, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path, length, lastModified, "v1");
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
                return new AbstractTestStorageObject() {
                    @Override
                    public StorageIdentity storageIdentity() {
                        return id;
                    }

                    @Override
                    public StoragePath path() {
                        return path;
                    }

                    @Override
                    public long length() {
                        return dataRef.get().length;
                    }

                    @Override
                    public long knownLength() {
                        return dataRef.get().length;
                    }

                    @Override
                    public String version() {
                        return version;
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public Instant lastModified() {
                        return Instant.EPOCH;
                    }

                    @Override
                    public InputStream newStream(long position, long len) {
                        return new ByteArrayInputStream(dataRef.get(), (int) position, (int) len);
                    }

                    @Override
                    public Releasable startReadBytesAsync(
                        long position,
                        long len,
                        DirectBufferFactory factory,
                        java.util.concurrent.Executor executor,
                        ActionListener<DirectReadBuffer> listener
                    ) {
                        positions.add(position);
                        lengths.add(len);
                        factories.add(factory);
                        pending.add(listener);
                        return () -> {};
                    }
                };
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists(StoragePath path) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3");
            }

            @Override
            public void close() {}
        };

        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(dir, 32L * 1024L * 1024L, true, DiskSlabByteCache.DataAdmission.ALWAYS);
            QueryConcurrencyBudget budget = new QueryConcurrencyBudget(
                2,
                QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS,
                null,
                AdmissionTracker.NOOP,
                new TaskId("coord", 43)
            )
        ) {
            int blockSize = cache.blockSizeBytes();
            byte[] content = new byte[4 * blockSize];
            random().nextBytes(content);
            dataRef.set(content);

            FileSourceFactory.DeferredPoolLease deferred = new FileSourceFactory.DeferredPoolLease(() -> {
                borrowCount.incrementAndGet();
                return new CachingStorageProvider(raw, cache);
            });
            StorageProvider wrapped = QueryBudgetedStorageProvider.wrap(deferred, budget);
            assertEquals("wrap must not borrow DeferredPoolLease eagerly", 0, borrowCount.get());
            assertTrue(wrapped instanceof FileSourceFactory.DeferredPoolLease);

            try (FileSourceFactory.DeferredPoolLease lease = (FileSourceFactory.DeferredPoolLease) wrapped) {
                StorageObject obj = lease.newObject(
                    StoragePath.of("s3://bucket/deferred-fanout.parquet"),
                    content.length,
                    Instant.EPOCH,
                    "v1"
                );
                assertEquals(1, borrowCount.get());
                assertTrue("borrowed object must keep CachingStorageProvider outermost", obj instanceof CachingStorageObject);

                // Populate middle block [1] so reading [0, 3 * blockSize) fans out into 2 miss runs: [0] and [2].
                assertTrue(
                    cache.offerBlockAsync(
                        new DiskSlabByteCache.BlockKey(id, "s3://bucket/deferred-fanout.parquet", "v1", content.length, 1L),
                        ByteBuffer.wrap(content, blockSize, blockSize)
                    )
                );
                long preDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (cache.writes() < 1 && System.nanoTime() < preDeadline) {
                    Thread.onSpinWait();
                }
                assertEquals(1L, cache.writes());

                DirectBufferFactory factory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});
                CountDownLatch done = new CountDownLatch(1);
                AtomicReference<Exception> failure = new AtomicReference<>();
                AtomicInteger responses = new AtomicInteger();
                obj.startReadBytesAsync(0, 3 * blockSize, factory, Runnable::run, ActionListener.wrap(buf -> {
                    responses.incrementAndGet();
                    buf.close();
                    done.countDown();
                }, e -> {
                    failure.set(e);
                    done.countDown();
                }));

                assertEquals("both miss runs must reach delegate concurrently", 2, pending.size());
                assertEquals("each fanned-out miss GET must hold its own query permit", 2, budget.inFlight());

                for (int i = 0; i < 2; i++) {
                    DirectReadBuffer buf = factories.get(i).allocate(lengths.get(i).intValue());
                    buf.buffer().put(content, positions.get(i).intValue(), lengths.get(i).intValue()).flip();
                    pending.get(i).onResponse(buf);
                }
                assertTrue(done.await(5, TimeUnit.SECONDS));
                assertNull(failure.get());
                assertEquals(1, responses.get());
                assertEquals("both query permits must be released on completion", 0, budget.inFlight());

                long warmDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (cache.writes() < 3 && System.nanoTime() < warmDeadline) {
                    Thread.onSpinWait();
                }
                assertEquals(3L, cache.writes());
                CountDownLatch hitDone = new CountDownLatch(1);
                AtomicReference<Exception> hitFailure = new AtomicReference<>();
                obj.startReadBytesAsync(0, 3 * blockSize, factory, Runnable::run, ActionListener.wrap(buf -> {
                    buf.close();
                    hitDone.countDown();
                }, e -> {
                    hitFailure.set(e);
                    hitDone.countDown();
                }));
                assertTrue(hitDone.await(5, TimeUnit.SECONDS));
                assertNull(hitFailure.get());
                assertEquals("warm disk hit must not hit delegate", 2, pending.size());
                assertEquals(0, budget.inFlight());
            }
        }
    }
}
