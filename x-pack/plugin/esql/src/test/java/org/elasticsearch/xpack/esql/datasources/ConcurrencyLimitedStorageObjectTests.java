/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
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
public class ConcurrencyLimitedStorageObjectTests extends ESTestCase {

    private static final DirectBufferFactory FACTORY = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);

    /**
     * Production wraps remote schemes as {@code Retryable -> ConcurrencyLimited -> leaf}, so this decorator sits directly
     * above a metered leaf. {@link ConcurrencyLimitedStorageObject#attachMetrics} must reach that leaf or its
     * {@code storage.*} counters publish to nowhere.
     */
    public void testAttachMetricsReachesMeteredLeaf() throws Exception {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(
            TestStorageObjects.meteredLeaf(StoragePath.of("s3://bucket/key"), data),
            limiter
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

    public void testStreamCloseReleasesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        assertEquals(3, limiter.availablePermits());

        InputStream stream = obj.newStream();
        assertEquals(2, limiter.availablePermits());

        stream.close();
        assertEquals(3, limiter.availablePermits());
    }

    public void testStreamDoubleCloseIsSafe() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        InputStream stream = obj.newStream();
        stream.close();
        stream.close();
        assertEquals(3, limiter.availablePermits());
    }

    public void testReadBytesReleasesOnException() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.readBytes(anyLong(), any(ByteBuffer.class))).thenThrow(new IOException("read error"));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        expectThrows(IOException.class, () -> obj.readBytes(0, ByteBuffer.allocate(10)));
        assertEquals(3, limiter.availablePermits());
    }

    public void testLengthBypassesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.length()).thenReturn(42L);

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        assertEquals(42L, obj.length());
        assertEquals(3, limiter.availablePermits());
    }

    /**
     * Starvation regression for #1151: metadata ops (length/lastModified/exists) must not acquire the
     * concurrency permit. With a single permit already held by an open stream, a permit-taking metadata
     * call would block forever (single-threaded here, so it would deadlock/time out). It must instead
     * return immediately without touching the permit count.
     */
    public void testMetadataOpsBypassPermitWhileStreamHoldsOnlyPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        when(delegate.length()).thenReturn(42L);
        when(delegate.lastModified()).thenReturn(Instant.ofEpochMilli(123L));
        when(delegate.exists()).thenReturn(true);

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        InputStream stream = obj.newStream();
        assertEquals(0, limiter.availablePermits());

        assertEquals(42L, obj.length());
        assertEquals(Instant.ofEpochMilli(123L), obj.lastModified());
        assertTrue(obj.exists());
        assertEquals("metadata ops must not take the held stream's permit", 0, limiter.availablePermits());

        stream.close();
        assertEquals(1, limiter.availablePermits());
    }

    @SuppressWarnings("unchecked")
    public void testAsyncReadReleasesPermitOnSuccess() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        DirectReadBuffer result = new DirectReadBuffer(ByteBuffer.wrap("data".getBytes(StandardCharsets.UTF_8)), () -> {});
        // Decorators call startReadBytesAsync. Mockito mocks skip interface defaults,
        // so stubbing readBytesAsync never completes the listener.
        doAnswer(inv -> {
            ActionListener<DirectReadBuffer> listener = inv.getArgument(4);
            listener.onResponse(result);
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<DirectReadBuffer> response = new AtomicReference<>();

        obj.readBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(r -> {
            response.set(r);
            latch.countDown();
        }, e -> latch.countDown()));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertSame(result, response.get());
        assertEquals(3, limiter.availablePermits());
    }

    @SuppressWarnings("unchecked")
    public void testAsyncReadReleasesPermitOnFailure() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        doAnswer(inv -> {
            ActionListener<DirectReadBuffer> listener = inv.getArgument(4);
            listener.onFailure(new IOException("async error"));
            return (Releasable) () -> {};
        }).when(delegate).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any(ActionListener.class));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        CountDownLatch latch = new CountDownLatch(1);

        obj.readBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(r -> latch.countDown(), e -> latch.countDown()));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(3, limiter.availablePermits());
    }

    public void testMetricsDelegatesToWrapped() {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObjectMetrics snapshot = new StorageObjectMetrics(11, 2222, 8192, 3);
        StorageObject delegate = TestStorageObjects.metricsOnly(snapshot);

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        assertSame(snapshot, obj.metrics());
    }

    /**
     * Permit exhaustion is a back-pressure condition, so an acquire timeout must surface as the retryable
     * 503-class {@link ExternalUnavailableException} the retry layer acts on, not a non-retryable client error.
     * throttling() is false: a node-local semaphore is not a remote-store throttle, so it must not feed the
     * per-bucket adaptive backoff or the throttle retry budget.
     */
    public void testPermitExhaustionThrowsRetryable503() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 50);
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        // Hold the single permit by opening (and not closing) a stream, then force a second permit-taking
        // acquire (newStream is byte-transfer, so permit-governed) to time out.
        InputStream held = obj.newStream();
        try {
            ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, obj::newStream);
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
            assertFalse("node-local permit exhaustion is not a remote throttle", thrown.throttling());
            assertTrue("permit exhaustion must be retryable", RetryPolicy.DEFAULT.isRetryable(thrown));
            assertThat(thrown.getMessage(), containsString(thrown.getCause().getMessage()));
            assertEquals(1, thrown.getMessage().toLowerCase(Locale.ROOT).split("timed out", -1).length - 1);
        } finally {
            held.close();
        }
    }

    /**
     * An interrupt while waiting for a permit is a shutdown/cancellation signal, not back-pressure. It must surface as a
     * non-retryable {@link EsRejectedExecutionException} (429) so the storage retry layer does not loop on an interrupt
     * flag that fires again immediately, while preserving the interrupt as the cause and restoring the thread's
     * interrupt status for the caller.
     */
    public void testPermitAcquireInterruptThrowsNonRetryableRejection() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        // Hold the single permit so the next permit-taking acquire must wait, then set the interrupt flag so
        // tryAcquire throws immediately (newStream is byte-transfer, so permit-governed).
        InputStream held = obj.newStream();
        try {
            Thread.currentThread().interrupt();
            EsRejectedExecutionException thrown = expectThrows(EsRejectedExecutionException.class, obj::newStream);
            assertEquals("Interrupted while acquiring a concurrency permit", thrown.getMessage());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(thrown));
            assertFalse("an interrupt is not back-pressure and must not be retried", RetryPolicy.DEFAULT.isRetryable(thrown));
            assertTrue("the caught interrupt must be preserved as the cause", thrown.getCause() instanceof InterruptedException);
            assertTrue("the interrupt status must be restored for the caller", Thread.currentThread().isInterrupted());
        } finally {
            // Clear the interrupt flag re-set by acquirePermit so it does not leak into later tests.
            Thread.interrupted();
            held.close();
        }
    }

    public void testNewStreamReleasesPermitOnDelegateException() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenThrow(new IOException("connection refused"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        expectThrows(IOException.class, obj::newStream);
        assertEquals(3, limiter.availablePermits());
    }

    /**
     * Regression guard: {@code abortStream} must (a) unwrap the {@code PermitReleasingInputStream}
     * and forward the abort to the delegate with the inner stream, and (b) release the global
     * concurrency permit. Forwarding the wrapper would cascade through {@code FilterInputStream
     * .close()} and trigger close-time drain on providers like S3.
     */
    public void testAbortStreamForwardsInnerStreamAndReleasesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        InputStream wrapper = obj.newStream();
        assertEquals(2, limiter.availablePermits());

        obj.abortStream(wrapper);

        assertEquals("permit must be released by close", 3, limiter.availablePermits());
    }

    /**
     * Regression guard: {@code close()} on a wrapper that was already aborted must not
     * re-release the global permit. Two releases for one acquire would over-grant capacity
     * and break the global hard cap.
     */
    public void testCloseAfterAbortDoesNotDoubleReleasePermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        InputStream wrapper = obj.newStream();
        assertEquals(2, limiter.availablePermits());

        obj.abortStream(wrapper);
        assertEquals(3, limiter.availablePermits());

        wrapper.close();
        assertEquals("close after abort must not re-release the permit", 3, limiter.availablePermits());
    }

    /**
     * Regression guard: if the delegate's {@code abortStream} throws, the permit must still
     * be released — otherwise a single I/O failure during abort would permanently shrink the
     * global concurrency cap.
     */
    public void testAbortStreamReleasesPermitEvenIfDelegateThrows() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenReturn(new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                super.close();
                throw new IOException("abort failed");
            }
        });
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
        InputStream wrapper = obj.newStream();
        assertEquals(2, limiter.availablePermits());

        expectThrows(IOException.class, () -> obj.abortStream(wrapper));
        assertEquals("permit must be released on close", 3, limiter.availablePermits());
    }

    public void testAbortAndCloseRaceDoesNotOverGrantPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        int start = limiter.availablePermits();
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.newStream()).thenAnswer(inv -> new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));

        for (int i = 0; i < 200; i++) {
            ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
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
            assertEquals("abort+close must not over-grant the limiter", start, limiter.availablePermits());
        }
    }

    public void testCancelAfterGrantFailsListenerWithoutDelegate() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        limiter.acquire();
        limiter.pauseGrantDelivery();
        StorageObject delegate = mock(StorageObject.class);
        when(delegate.path()).thenReturn(StoragePath.of("s3://bucket/key"));
        ConcurrencyLimitedStorageObject obj = new ConcurrencyLimitedStorageObject(delegate, limiter);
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
        assertBusy(() -> assertEquals(1, limiter.asyncWaiterCount()));
        limiter.release();
        assertEquals(0, limiter.asyncWaiterCount());
        cancel.close();
        limiter.resumeGrantDelivery();
        assertTrue(failed.await(5, TimeUnit.SECONDS));
        assertThat(error.get(), instanceOf(TaskCancelledException.class));
        assertEquals(1, limiter.availablePermits());
        verify(delegate, never()).startReadBytesAsync(anyLong(), anyLong(), any(), any(), any());
    }

    public void testInlineRetryThrowingCallbackReleasesLimiterPermitOnce() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(2, false));
        limiter.acquire();
        assertEquals(1, limiter.availablePermits());

        byte[] data = "data".getBytes(StandardCharsets.UTF_8);
        AtomicInteger attempts = new AtomicInteger();
        StorageObject leaf = new AbstractTestStorageObject() {
            @Override
            public StoragePath path() {
                return StoragePath.of("s3://bucket/key");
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
                int toCopy = Math.min(target.remaining(), data.length - (int) position);
                target.put(data, (int) position, toCopy);
                return toCopy;
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (attempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, path(), "transient", "", false, 0L));
                    return () -> {};
                }
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };

        List<Runnable> scheduled = new ArrayList<>();
        RetryableStorageObject obj = new RetryableStorageObject(
            new ConcurrencyLimitedStorageObject(leaf, limiter),
            new RetryPolicy(3, 5, 50),
            (command, delayMillis, executor) -> scheduled.add(command)
        );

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

        assertEquals(1, attempts.get());
        assertEquals(1, scheduled.size());
        assertEquals(1, limiter.availablePermits());

        IllegalStateException thrown = expectThrows(IllegalStateException.class, () -> scheduled.remove(0).run());
        assertEquals("boom", thrown.getMessage());
        assertEquals(2, attempts.get());
        assertEquals("throwing success callback must not schedule another retry", 0, scheduled.size());
        assertEquals("sibling permit must remain held (no double release)", 1, limiter.availablePermits());
        assertEquals(1, closeCount.get());
        assertEquals(1, responses.get());
        assertEquals(0, failures.get());

        limiter.release();
        assertEquals(2, limiter.availablePermits());
    }
}
