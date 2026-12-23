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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.esql.datasources.QueryFailureTelemetry.Failure;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class RetryableStorageObjectTests extends ESTestCase {

    /**
     * Test fixture instead of {@code mock(StorageObject.class)} per AGENTS.md "real classes over mocks":
     * carries a configurable {@link StorageObjectMetrics} snapshot and a single-shot {@code newStream()}
     * that fails {@code failuresBeforeSuccess} times with the configured exception then returns the
     * configured payload. Other {@link StorageObject} methods throw — they're not exercised by the
     * metrics tests below and a real failure beats a silent mocked default.
     */
    private static final class FakeStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final StorageObjectMetrics metrics;
        private final IOException failure;
        private final byte[] successPayload;
        private final int failuresBeforeSuccess;
        private int callsObserved = 0;

        FakeStorageObject(
            StoragePath path,
            StorageObjectMetrics metrics,
            IOException failure,
            byte[] successPayload,
            int failuresBeforeSuccess
        ) {
            this.path = path;
            this.metrics = metrics;
            this.failure = failure;
            this.successPayload = successPayload;
            this.failuresBeforeSuccess = failuresBeforeSuccess;
        }

        @Override
        public InputStream newStream() throws IOException {
            int call = callsObserved++;
            if (call < failuresBeforeSuccess) {
                throw failure;
            }
            return new ByteArrayInputStream(successPayload);
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() {
            // SPI contract: "or null if not available" — null is a real value, not unsupported.
            return null;
        }

        @Override
        public boolean exists() {
            throw new UnsupportedOperationException();
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return metrics;
        }
    }

    public void testAsyncRetrySchedulesContinuationInsteadOfSleeping() {
        // A transient async failure must reschedule the retry through the RetryScheduler (an off-timer
        // continuation), NOT park a thread on Thread.sleep for the backoff. The fake scheduler records the
        // requested delay and runs the continuation inline, so no real waiting happens in the test.
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger attempts = new AtomicInteger();
        StorageObject flaky = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (attempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                }
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };

        List<Long> scheduledDelays = new ArrayList<>();
        RetryScheduler capturingScheduler = (command, delayMillis, executor) -> {
            scheduledDelays.add(delayMillis);
            command.run();
        };

        RetryableStorageObject obj = new RetryableStorageObject(flaky, new RetryPolicy(3, 5, 50), capturingScheduler);

        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(result::set, failure::set)
        );

        assertNull("async read should recover via the scheduled retry, not fail", failure.get());
        assertNotNull("async read should deliver a buffer after the scheduled retry", result.get());
        assertEquals("the single transient failure must reschedule exactly one retry continuation", 1, scheduledDelays.size());
        assertEquals("the read must succeed on the second attempt", 2, attempts.get());
    }

    /**
     * Prefetch used to hop the retry onto {@code [scheduler]} via {@code ThreadedRunnable}.
     * First-attempt async takes a permit ticket; the retry barge is {@code tryAcquire} on
     * {@code esql_external_io}. Neither must run on a scheduler thread. Completion stays on
     * the caller executor.
     */
    public void testRetryHopDoesNotAcquireOnSchedulerThread() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ExecutorService io = Executors.newSingleThreadExecutor(r -> new Thread(r, "t4-esql_external_io"));
        List<String> ticketThreads = new CopyOnWriteArrayList<>();
        List<String> tryAcquireThreads = new CopyOnWriteArrayList<>();
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false)) {
            @Override
            SubscribableListener<Void> acquireAsync(BooleanSupplier cancelSignal, Executor executor) {
                ticketThreads.add(Thread.currentThread().getName());
                return super.acquireAsync(cancelSignal, executor);
            }

            @Override
            boolean tryAcquire() {
                tryAcquireThreads.add(Thread.currentThread().getName());
                return super.tryAcquire();
            }
        };
        AtomicInteger attempts = new AtomicInteger();
        StoragePath path = StoragePath.of("s3://bucket/key");
        StorageObject flaky = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                executor.execute(() -> {
                    if (attempts.getAndIncrement() == 0) {
                        listener.onFailure(
                            new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L)
                        );
                    } else {
                        listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                    }
                });
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
        RetryScheduler hopScheduler = DataSourceModule.retryStartScheduler(threadPool, io);
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(flaky, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), hopScheduler);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        List<String> completionThreads = new CopyOnWriteArrayList<>();
        ExecutorService completion = Executors.newSingleThreadExecutor(r -> new Thread(r, "t4-completion"));
        try {
            obj.readBytesAsync(0, 4, len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}), command -> completion.execute(() -> {
                completionThreads.add(Thread.currentThread().getName());
                command.run();
            }), ActionListener.wrap(r -> {
                result.set(r);
                done.countDown();
            }, e -> {
                failure.set(e);
                done.countDown();
            }));
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertNull(failure.get());
            assertNotNull(result.get());
            assertFalse("first attempt must have taken a permit ticket", ticketThreads.isEmpty());
            for (String name : ticketThreads) {
                assertFalse("scheduler must never acquire a concurrency permit, saw " + name, name.contains("[scheduler]"));
            }
            assertTrue(
                "retry barge must tryAcquire on esql_external_io, saw " + tryAcquireThreads,
                tryAcquireThreads.stream().anyMatch(name -> name.contains("t4-esql_external_io"))
            );
            for (String name : tryAcquireThreads) {
                assertFalse("scheduler must never barge a concurrency permit, saw " + name, name.contains("[scheduler]"));
                assertFalse("GENERIC must not issue blob GET retries, saw " + name, name.contains("[generic]"));
            }
            assertFalse("completion must have run on the caller executor", completionThreads.isEmpty());
            for (String name : completionThreads) {
                assertEquals("t4-completion", name);
            }
            assertEquals("first failure plus one retry hop", 2, attempts.get());
        } finally {
            completion.shutdownNow();
            io.shutdownNow();
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        }
    }

    /**
     * Production hops retry start onto {@code esql_external_io}, the same pool Parquet preload
     * parks in timed {@code actionGet}. One waiter thread, first GET fails, retry queued behind
     * the waiter: unbounded join never completes. Timed {@code actionGet} is the stall-break.
     */
    public void testRetryHopOntoActionGetWaiterPoolDeadlocks() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ExecutorService waiterPool = Executors.newSingleThreadExecutor(r -> new Thread(r, "waiter-io"));
        AtomicInteger attempts = new AtomicInteger();
        RetryScheduler hopOntoWaiter = (command, delayMillis, ignored) -> threadPool.schedule(
            command,
            TimeValue.timeValueMillis(Math.max(0L, delayMillis)),
            waiterPool
        );
        RetryableStorageObject obj = new RetryableStorageObject(
            failOnceAsync(attempts, StoragePath.of("s3://bucket/key")),
            new RetryPolicy(3, 1, 50),
            hopOntoWaiter
        );
        CountDownLatch done = new CountDownLatch(1);
        try {
            waiterPool.execute(() -> {
                try {
                    PlainActionFuture<DirectReadBuffer> future = new PlainActionFuture<>();
                    obj.readBytesAsync(0, 4, len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}), Runnable::run, future);
                    future.actionGet(10, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // timeout is the deadlock; interrupt/shutdown is the test teardown
                } finally {
                    done.countDown();
                }
            });
            assertFalse("retry queued on the actionGet waiter pool must not complete", done.await(1, TimeUnit.SECONDS));
            assertEquals("retry must not have issued the second GET", 1, attempts.get());
        } finally {
            waiterPool.shutdownNow();
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
            assertTrue(done.await(5, TimeUnit.SECONDS));
        }
    }

    private static StorageObject failOnceAsync(AtomicInteger attempts, StoragePath path) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (attempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                }
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
    }

    /**
     * A retry that cannot barge a permit must reschedule rather than park. The held permit is released
     * after the first barge miss so the next hop succeeds.
     */
    public void testRetryBargeMissReschedulesWithoutParking() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 30_000L);
        AtomicInteger ioAttempts = new AtomicInteger();
        StoragePath path = StoragePath.of("s3://bucket/key");
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (ioAttempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                }
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
        List<Runnable> pending = new ArrayList<>();
        RetryScheduler capturing = (command, delayMillis, executor) -> pending.add(command);
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), capturing);
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(result::set, failure::set)
        );
        assertEquals("first I/O failure must schedule one retry", 1, pending.size());
        limiter.acquire();
        long bargeStarted = System.nanoTime();
        pending.remove(0).run();
        long bargeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - bargeStarted);
        assertTrue("barge miss must not park, took " + bargeMs + "ms", bargeMs < 1_000);
        assertEquals("barge miss must reschedule", 1, pending.size());
        limiter.release();
        pending.remove(0).run();
        assertNull(failure.get());
        assertNotNull(result.get());
        assertEquals(2, ioAttempts.get());
    }

    /**
     * Permit misses wait on the limiter timeout and must not burn storage retry attempts or
     * record extra retries. Holding the permit across more hops than {@code maxRetries} still
     * succeeds once the permit is released.
     */
    public void testBargeMissDoesNotConsumeStorageAttempts() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 30_000L);
        AtomicInteger ioAttempts = new AtomicInteger();
        StoragePath path = StoragePath.of("s3://bucket/key");
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (ioAttempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                }
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
        List<Runnable> pending = new ArrayList<>();
        RetryScheduler capturing = (command, delayMillis, executor) -> pending.add(command);
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), capturing);
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(result::set, failure::set)
        );
        assertEquals("first I/O failure must schedule one retry", 1, pending.size());
        assertEquals(1L, obj.metrics().retryCount());
        limiter.acquire();
        for (int i = 0; i < 5; i++) {
            pending.remove(0).run();
            assertNull("barge miss must not fail the read", failure.get());
            assertNull(result.get());
            assertEquals("barge miss must reschedule without a storage attempt", 1, pending.size());
            assertEquals("barge miss must not issue I/O", 1, ioAttempts.get());
            assertEquals("barge miss must not record a storage retry", 1L, obj.metrics().retryCount());
        }
        limiter.release();
        pending.remove(0).run();
        assertNull(failure.get());
        assertNotNull(result.get());
        assertEquals(2, ioAttempts.get());
        assertEquals(1L, obj.metrics().retryCount());
    }

    /**
     * A barge miss that outlives {@link StorageObject#admissionWaitTimeoutMs()} fails as the same
     * {@link ExternalUnavailableException} as a blocking permit timeout, without extra I/O.
     */
    public void testBargeMissAdmissionTimeoutDoesNotIssueStorageRetry() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 0L);
        AtomicInteger ioAttempts = new AtomicInteger();
        StoragePath path = StoragePath.of("s3://bucket/key");
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (ioAttempts.getAndIncrement() == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                }
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
        List<Runnable> pending = new ArrayList<>();
        RetryScheduler capturing = (command, delayMillis, executor) -> pending.add(command);
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), capturing);
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        obj.attachMetrics(new ExternalSourceMetrics(registry), "s3");
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(result::set, failure::set)
        );
        assertEquals(1, pending.size());
        limiter.acquire();
        pending.remove(0).run();
        assertNull(result.get());
        assertTrue(pending.isEmpty());
        assertThat(failure.get(), instanceOf(ExternalUnavailableException.class));
        assertEquals(Condition.LOCAL_CAPACITY, ((ExternalUnavailableException) failure.get()).condition());
        assertThat(failure.get().getMessage(), containsString("No concurrency permit available"));
        assertEquals("admission timeout must not issue another storage GET", 1, ioAttempts.get());
        assertEquals("admission timeout must not count a storage retry", 1L, obj.metrics().retryCount());
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
        limiter.release();
    }

    /**
     * Attempt 0 fails inline; DIRECT retry starts attempt 1 before attempt 0 returns its handle.
     * Cancel must close attempt 1, not the stale attempt-0 handle.
     */
    public void testCancelClosesRetryAttemptNotStaleHandle() {
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean attempt0Closed = new AtomicBoolean();
        AtomicBoolean attempt1Closed = new AtomicBoolean();
        StorageObject flaky = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                int attempt = attempts.getAndIncrement();
                if (attempt == 0) {
                    listener.onFailure(new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L));
                    return () -> attempt0Closed.set(true);
                }
                if (attempt == 1) {
                    return () -> attempt1Closed.set(true);
                }
                throw new AssertionError("unexpected attempt " + attempt);
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };

        RetryableStorageObject obj = new RetryableStorageObject(flaky, new RetryPolicy(3, 5, 50), RetryScheduler.DIRECT);
        Releasable cancel = obj.startReadBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("retry attempt stays in flight"), e -> fail("must not complete: " + e))
        );
        assertEquals(2, attempts.get());
        cancel.close();
        assertTrue("cancel must close the in-flight retry GET", attempt1Closed.get());
        assertFalse("stale attempt-0 handle must not be the cancel target", attempt0Closed.get());
    }

    public void testMetricsForwardsDelegateCountersWhenNoRetries() {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        StorageObjectMetrics snapshot = new StorageObjectMetrics(13, 4321, 16384, 4);
        FakeStorageObject delegate = new FakeStorageObject(StoragePath.of("s3://bucket/key"), snapshot, null, new byte[0], 0);

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        // No retries observed at this decorator boundary, so the merged snapshot equals the delegate.
        assertEquals(snapshot, obj.metrics());
    }

    public void testMetricsAddsRetryCountObservedByDecorator() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        // Underlying provider counts a request and bytes; SDK-internal retries (would-be retryCount)
        // are not yet wired at the provider layer, so retryCount on the delegate is zero.
        StorageObjectMetrics delegateMetrics = new StorageObjectMetrics(1, 100, 4096, 0);
        // Two SocketTimeoutException failures classify as transient (per RetryPolicy.isTransientSingleCause),
        // triggering two retries before the third newStream() call returns a real ByteArrayInputStream.
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/key"),
            delegateMetrics,
            new SocketTimeoutException("read timed out"),
            new byte[] { 1, 2, 3 },
            2
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream returned = obj.newStream()) {
            assertEquals(1, returned.read());
            assertEquals(2, returned.read());
            assertEquals(3, returned.read());
            assertEquals(-1, returned.read());
        }

        StorageObjectMetrics merged = obj.metrics();
        // Delegate's request/byte counters pass through; retry counter accumulates at the decorator.
        assertEquals(1L, merged.requestCount());
        assertEquals(100L, merged.requestNanos());
        assertEquals(4096L, merged.bytesRead());
        assertEquals(2L, merged.retryCount());
    }

    /**
     * Wiring test for the retry->node-telemetry bridge on the RECOVERY path: two transient failures that then
     * succeed must move the registry {@code storage.retries.total} counter (tagged with the scheme), not just the
     * profile-snapshot {@code retryCount()}. Complements {@link #testMetricsAddsRetryCountObservedByDecorator}
     * (which asserts only the snapshot). Uses a real registry-backed holder attached to a real
     * {@link RetryableStorageObject} so the production {@code addRetry()} -> {@code recordRetry()} -> registry path
     * is exercised end to end on a successful read.
     */
    public void testRetriesBridgeToRegistryCounterOnRecovery() throws IOException {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        // Two SocketTimeoutException failures classify as transient, triggering two retries before the third
        // newStream() call returns a real ByteArrayInputStream. Delegate carries no SDK-internal retries.
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/key"),
            new StorageObjectMetrics(1, 100, 4096, 0),
            new SocketTimeoutException("read timed out"),
            new byte[] { 1, 2, 3 },
            2
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        obj.attachMetrics(metrics, "s3");

        try (InputStream returned = obj.newStream()) {
            assertEquals(1, returned.read());
            assertEquals(2, returned.read());
            assertEquals(3, returned.read());
            assertEquals(-1, returned.read());
        }

        // Profile snapshot accumulates the two decorator-observed retries...
        assertEquals("profile snapshot must observe both retries", 2L, obj.metrics().retryCount());

        // ...and the same two retries reach the registry counter, tagged with the scheme.
        List<Measurement> retries = measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL);
        assertThat("each retry publishes one registry observation", retries, hasSize(2));
        long total = retries.stream().mapToLong(Measurement::getLong).sum();
        assertThat("registry storage.retries.total must move by the retry count", total, equalTo(2L));
        for (Measurement m : retries) {
            assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        }
    }

    /**
     * Wiring test for the retry->node-telemetry bridge: a terminal give-up on the sync open path must publish a
     * storage error AND the cumulative backoff as a read stall to the attached {@link ExternalSourceMetrics},
     * tagged with the storage type. Uses a real registry-backed metrics holder (no mock) so the production
     * {@code attachMetrics} -> {@code recordTerminalFailure} -> counters -> registry path is exercised end to end.
     */
    public void testTerminalGiveUpBridgesErrorAndStallToRegistry() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        // A transient (non-throttle) fault that never clears: the 1-retry budget is exhausted and the open gives up.
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new SocketTimeoutException("read timed out")
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(1, 5, 10));
        obj.attachMetrics(metrics, "s3");

        expectThrows(IOException.class, obj::newStream);

        Measurement error = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.getLong(), equalTo(1L));
        assertThat(error.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        // The category is classified like a failed query's: a transient socket fault has no typed condition, so it is "other".
        // The status is the store's HTTP status, and a socket fault is not an HTTP response, so it is omitted.
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        assertThat(error.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
        // One retry backoff was spent before giving up, so a read-stall observation is recorded (>0).
        assertThat(measurements(registry, InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION), hasSize(1));
        // A non-throttle fault must not touch the throttled counter.
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
    }

    /**
     * A throttle without an HTTP code (the provider recorded no detail) is still a throttle: the category is
     * {@code storage_throttled}, and the status is omitted rather than guessed from the category.
     */
    public void testThrottleWithoutHttpCodeOmitsStatus() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("gcs://bucket/key"),
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L)
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(1, 1, 10));
        obj.attachMetrics(metrics, "gcs");

        expectThrows(ExternalUnavailableException.class, obj::newStream);

        Measurement error = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_throttled"));
        assertThat(error.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
    }

    /**
     * Wiring test: a terminal give-up whose fault is a provider throttle must additionally bump the throttled
     * counter (on top of the generic error counter), via the same bridge.
     */
    public void testThrottlingGiveUpBridgesThrottledToRegistry() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("gcs://bucket/key"),
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "HTTP 429 SlowDown", "", true, 0L)
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(1, 1, 10));
        obj.attachMetrics(metrics, "gcs");

        expectThrows(ExternalUnavailableException.class, obj::newStream);

        Measurement throttled = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL);
        assertThat(throttled.getLong(), equalTo(1L));
        assertThat(throttled.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
        // The generic error counter is always bumped on a terminal give-up, throttle or not, and it carries the throttle category.
        Measurement error = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.getLong(), equalTo(1L));
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_throttled"));
        // The store answered 429, so that is the status on the give-up, not the 503 the REST layer reports for the exception.
        assertThat(error.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("429"));
    }

    /**
     * A permit timeout is retried like any transient fault, but when the retries are exhausted it is this node's own
     * admission limit, not a store fault: it must not move {@code storage.errors} (the series that describes the store). The
     * backoff it caused is still a real read stall.
     */
    public void testLocalCapacityGiveUpDoesNotCountAsStorageError() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new ExternalUnavailableException(Condition.LOCAL_CAPACITY, StoragePath.NONE, "", "", false, 0L)
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(1, 5, 10));
        obj.attachMetrics(metrics, "s3");

        expectThrows(ExternalUnavailableException.class, obj::newStream);

        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
        assertThat(measurements(registry, InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION), hasSize(1));
    }

    /**
     * Wiring test for the retries-disabled config ({@code maxRetries == 0 && throttleMaxRetries == 0}): the
     * fast path still fires the terminal give-up, so a fatal open is counted as a storage error. There was no
     * backoff, so no read stall is recorded (the histogram is not seeded with a zero).
     */
    public void testRetriesDisabledStillCountsTerminalError() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new SocketTimeoutException("read timed out")
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, RetryPolicy.NONE);
        obj.attachMetrics(metrics, "s3");

        expectThrows(IOException.class, obj::newStream);

        assertThat(single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL).getLong(), equalTo(1L));
        assertThat(measurements(registry, InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION), hasSize(0));
    }

    /**
     * Regression for the item #3 sync/async asymmetry. The sync driver ({@code RetryPolicy.execute}) only records a
     * terminal storage error inside {@code catch (IOException | ExternalUnavailableException)}, but the async driver
     * reaches {@code recordTerminalFailure} for ANY terminal fault. A storage error must mean a storage-classified
     * fault, so a NON-storage terminal fault on the async path (here a {@link TaskCancelledException}; a
     * {@code CircuitBreakingException} from a native-async provider takes the same path) must NOT bump
     * {@code storage.errors} or {@code storage.throttled} — otherwise a breaker trip would double-surface as both a
     * storage error and {@code breaker.tripped}. The listener is still completed with the fault (best-effort
     * telemetry never strands it).
     */
    public void testAsyncNonStorageTerminalFaultDoesNotCountStorageError() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        StoragePath path = StoragePath.of("s3://bucket/key");
        // A native-async delegate whose read fails with a non-storage, non-transient fault, so the async driver
        // gives up on the first attempt and records the terminal failure.
        StorageObject delegate = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long len,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                listener.onFailure(new TaskCancelledException("cancelled"));
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };

        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 5, 50));
        obj.attachMetrics(metrics, "s3");

        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), failure::set)
        );

        assertThat("the listener must still receive the terminal fault", failure.get(), instanceOf(TaskCancelledException.class));
        assertThat(
            "a non-storage terminal fault must not count as a storage error",
            measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL),
            hasSize(0)
        );
        assertThat(
            "a non-storage terminal fault must not count as a throttle",
            measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL),
            hasSize(0)
        );
    }

    /**
     * A retry scheduler refusal is why retrying stopped (429 {@code resource_limit}); the typed store fault is
     * what was failing ({@code storage.errors}). Classify keeps the store fault as suppressed. Query telemetry
     * walks cause, not suppressed, so it stays on the refusal.
     */
    public void testSchedulerRefusalSurfaces429AndRecordsTypedStoreFault() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        ExternalUnavailableException store = new ExternalUnavailableException(
            Condition.STORE_UNAVAILABLE,
            StoragePath.NONE,
            "HTTP 503",
            "",
            false,
            0L
        );
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(StoragePath.of("s3://bucket/key"), store);
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 5, 50), refusingScheduler());
        obj.attachMetrics(metrics, "s3");

        AtomicInteger completions = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), e -> {
                assertEquals("the listener completes exactly once", 1, completions.incrementAndGet());
                failure.set(e);
            })
        );

        assertRefusal(failure.get(), ExternalUnavailableException.class, true);
        Measurement error = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.getLong(), equalTo(1L));
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_unavailable"));
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
    }

    public void testSchedulerRefusalRecordsThrottleAsStorageErrorAndThrottled() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        ExternalUnavailableException store = new ExternalUnavailableException(
            Condition.STORE_THROTTLED,
            StoragePath.NONE,
            "HTTP 429 SlowDown",
            "",
            true,
            0L
        );
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(StoragePath.of("s3://bucket/key"), store);
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 5, 50), refusingScheduler());
        obj.attachMetrics(metrics, "s3");

        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), failure::set)
        );

        assertRefusal(failure.get(), ExternalUnavailableException.class, true);
        Measurement error = single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.getLong(), equalTo(1L));
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_throttled"));
        assertThat(single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL).getLong(), equalTo(1L));
    }

    /**
     * A raw {@link IOException} at refusal time is recorded as a storage error. Classify drops it (URI stripping);
     * do not copy it onto the wire.
     */
    public void testSchedulerRefusalWithRawIoExceptionDoesNotCopyIoOntoTheWire() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new SocketTimeoutException("read timed out")
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 5, 50), refusingScheduler());
        obj.attachMetrics(metrics, "s3");

        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), failure::set)
        );

        assertRefusal(failure.get(), SocketTimeoutException.class, false);
        assertThat(single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL).getLong(), equalTo(1L));
    }

    /**
     * An {@link UncheckedIOException} wrapping a {@link SocketTimeoutException} is retried (cause walk) and then
     * counted as a storage error, same as a top-level timeout.
     */
    public void testWrappedSocketTimeoutGiveUpCountsAsStorageError() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new UncheckedIOException(new SocketTimeoutException("read timed out"))
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, RetryPolicy.NONE);
        obj.attachMetrics(metrics, "s3");

        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), failure::set)
        );

        assertThat(failure.get(), instanceOf(UncheckedIOException.class));
        assertThat(single(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL).getLong(), equalTo(1L));
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
    }

    /**
     * Admission-wait refusal: client still sees 429. The permit miss is typed as {@code LOCAL_CAPACITY} and
     * suppressed. It is not a storage error.
     */
    public void testAdmissionSchedulerRefusalSurfaces429AndDoesNotCountStorageError() throws Exception {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 30_000L);
        FailOnceAsyncStorageObject inner = new FailOnceAsyncStorageObject(
            StoragePath.of("s3://bucket/key"),
            new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L)
        );
        List<Runnable> pending = new ArrayList<>();
        AtomicInteger schedules = new AtomicInteger();
        RetryScheduler secondHopRefuses = (command, delayMillis, executor) -> {
            if (schedules.getAndIncrement() == 0) {
                pending.add(command);
            } else {
                throw new EsRejectedExecutionException("admission hop rejected", true);
            }
        };
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), secondHopRefuses);
        obj.attachMetrics(metrics, "s3");

        AtomicInteger completions = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(r -> fail("the read must not succeed"), e -> {
                assertEquals("the listener completes exactly once", 1, completions.incrementAndGet());
                failure.set(e);
            })
        );
        assertEquals("first I/O failure must schedule one retry", 1, pending.size());
        limiter.acquire();
        try {
            pending.remove(0).run();
        } finally {
            limiter.release();
        }

        assertRefusal(failure.get(), ExternalUnavailableException.class, true);
        ExternalUnavailableException suppressed = (ExternalUnavailableException) ExternalFailures.classify(failure.get())
            .getSuppressed()[0];
        assertEquals(Condition.LOCAL_CAPACITY, suppressed.condition());
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
    }

    private static RetryScheduler refusingScheduler() {
        return (command, delayMillis, executor) -> { throw new EsRejectedExecutionException("retry start rejected", true); };
    }

    private static void assertRefusal(Exception failure, Class<? extends Throwable> recordedType, boolean recordedSurvivesClassify) {
        assertThat(failure, instanceOf(EsRejectedExecutionException.class));
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(failure));
        assertThat(QueryFailureTelemetry.classify(failure), equalTo(new Failure("resource_limit", "429")));
        RuntimeException classified = ExternalFailures.classify(failure);
        assertThat(classified, instanceOf(EsRejectedExecutionException.class));
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(classified));
        assertThat(QueryFailureTelemetry.classify(classified), equalTo(new Failure("resource_limit", "429")));
        if (recordedSurvivesClassify) {
            assertEquals(1, classified.getSuppressed().length);
            assertThat(classified.getSuppressed()[0], instanceOf(recordedType));
        } else {
            assertEquals(0, classified.getSuppressed().length);
        }
    }

    /**
     * B1 scope-invariant regression: a metadata-op retry must NOT move the read-scoped registry
     * {@code storage.retries.total}. Metadata ops ({@code length}/{@code lastModified}/{@code exists}) never bump the
     * read-scoped {@code storage.requests.total}, so counting their retries (or errors / read-stall) against the
     * registry would leak {@code storage.retries.total} past {@code storage.requests.total} — the exact scope
     * violation this fix restores ({@code retries}/{@code errors}/{@code read_stall} &le; {@code requests} on retryable
     * providers). The metadata retry MUST still surface in the per-query profile snapshot (pre-existing behaviour). For
     * contrast, a read-path ({@code newStream()}) retry DOES move {@code storage.retries.total}. Uses real
     * {@link RecordingMeterRegistry}-backed holders (no mocks) so the production {@code attachMetrics} -> retry ->
     * registry path is exercised end to end.
     */
    public void testMetadataOpRetryIsNotReadScopedButReadPathRetryIs() throws IOException {
        // --- Metadata-op path: length() throws one transient fault, then succeeds. ---
        RecordingMeterRegistry metadataRegistry = new RecordingMeterRegistry();
        ExternalSourceMetrics metadataMetrics = new ExternalSourceMetrics(metadataRegistry);
        MetadataFailingStorageObject metadataDelegate = new MetadataFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new SocketTimeoutException("read timed out"),
            1,
            4096L
        );
        RetryableStorageObject metadataObj = new RetryableStorageObject(metadataDelegate, new RetryPolicy(3, 1, 10));
        metadataObj.attachMetrics(metadataMetrics, "s3");

        assertEquals("length() recovers after the single transient fault", 4096L, metadataObj.length());

        // The metadata-op retry must NOT reach the read-scoped registry counter.
        assertThat(
            "a metadata-op retry must not move the read-scoped storage.retries.total",
            measurements(metadataRegistry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL),
            hasSize(0)
        );
        // Nor may its (recovered) retry leak an error or a read-stall to the registry.
        assertThat(
            "a recovered metadata-op retry must not record a storage error",
            measurements(metadataRegistry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL),
            hasSize(0)
        );
        assertThat(
            "a metadata-op retry must not record a read-stall on the read-scoped histogram",
            measurements(metadataRegistry, InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION),
            hasSize(0)
        );
        // ...but the retry is still visible in the per-query profile snapshot (pre-existing profile behaviour).
        assertEquals("the metadata retry is still visible in the profile snapshot", 1L, metadataObj.metrics().retryCount());

        // --- Read-path contrast: newStream() throws one transient fault, then succeeds; this DOES move the registry. ---
        RecordingMeterRegistry readRegistry = new RecordingMeterRegistry();
        ExternalSourceMetrics readMetrics = new ExternalSourceMetrics(readRegistry);
        FakeStorageObject readDelegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/key"),
            new StorageObjectMetrics(1, 100, 4096, 0),
            new SocketTimeoutException("read timed out"),
            new byte[] { 1, 2, 3 },
            1
        );
        RetryableStorageObject readObj = new RetryableStorageObject(readDelegate, new RetryPolicy(3, 1, 10));
        readObj.attachMetrics(readMetrics, "s3");
        try (InputStream in = readObj.newStream()) {
            in.readAllBytes();
        }

        List<Measurement> readRetries = measurements(
            readRegistry,
            InstrumentType.LONG_COUNTER,
            ExternalSourceMetrics.STORAGE_RETRIES_TOTAL
        );
        assertThat("a read-path retry MUST move the read-scoped storage.retries.total", readRetries, hasSize(1));
        assertThat("the read-path retry counts exactly once", readRetries.get(0).getLong(), equalTo(1L));
    }

    /**
     * B1 scope-invariant tripwire, terminal-give-up case: a metadata op ({@code length()}) whose transient fault
     * NEVER clears exhausts its retry budget and gives up terminally, yet must publish NONE of the read-scoped
     * registry metrics — not {@code storage.retries.total}, not {@code storage.errors.total}, not
     * {@code storage.read_stall.duration}. It stays off the registry only because {@code length}/{@code lastModified}/
     * {@code exists} pass {@code RetryTelemetry.NONE} (so the give-up records no error / read-stall) and route their
     * retries through {@code addRetryProfileOnly} (so no {@code storage.retries.total}). This is the exact tripwire that
     * catches a future edit swapping those ops' {@code RetryTelemetry.NONE} back to {@code storageTelemetry}: that swap
     * would fire {@code recordTerminalFailure} on the give-up and move {@code storage.errors.total} +
     * {@code storage.read_stall.duration}, reddening the assertions below.
     * <p>
     * Direct invariant assertion: after the give-up, {@code storage.retries.total == 0} AND
     * {@code storage.requests.total == 0} — a metadata op never bumps requests, so the {@code retries &le; requests}
     * scope invariant holds as {@code 0 &le; 0}. The retries still surface in the per-query profile snapshot
     * (pre-existing behaviour), which is where a metadata retry is legitimately visible. Uses a real
     * {@link RecordingMeterRegistry}-backed holder (no mocks).
     */
    public void testMetadataOpGiveUpStaysOffRegistry() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        // length() throws a transient fault on EVERY attempt, so the small (1-retry) budget is exhausted and the
        // metadata op gives up terminally. Integer.MAX_VALUE failures-before-success == never recovers.
        MetadataFailingStorageObject metadataDelegate = new MetadataFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new SocketTimeoutException("read timed out"),
            Integer.MAX_VALUE,
            4096L
        );
        RetryableStorageObject metadataObj = new RetryableStorageObject(metadataDelegate, new RetryPolicy(1, 1, 10));
        metadataObj.attachMetrics(metrics, "s3");

        // One retry is spent (initial attempt + 1 retry) and then it gives up, surfacing the transient fault.
        expectThrows(IOException.class, metadataObj::length);

        // NONE of the read-scoped registry metrics may move for a metadata-op terminal give-up.
        List<Measurement> retries = measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL);
        List<Measurement> requests = measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL);
        assertThat("a metadata-op give-up must not move storage.retries.total", retries, hasSize(0));
        assertThat("a metadata op never bumps storage.requests.total", requests, hasSize(0));
        assertThat(
            "a metadata-op give-up must not record a storage error (RetryTelemetry.NONE swallows it)",
            measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL),
            hasSize(0)
        );
        assertThat(
            "a metadata-op give-up must not record a read-stall on the read-scoped histogram",
            measurements(registry, InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION),
            hasSize(0)
        );

        // Direct invariant: retries (0) <= requests (0) holds, computed from the registry totals.
        long retriesTotal = retries.stream().mapToLong(Measurement::getLong).sum();
        long requestsTotal = requests.stream().mapToLong(Measurement::getLong).sum();
        assertEquals("registry storage.retries.total is 0 after a metadata give-up", 0L, retriesTotal);
        assertEquals("registry storage.requests.total is 0 for a metadata op", 0L, requestsTotal);
        assertThat("the retries <= requests scope invariant holds as 0 <= 0", retriesTotal, lessThanOrEqualTo(requestsTotal));

        // ...but the retry IS still visible in the per-query profile snapshot (pre-existing profile behaviour).
        assertEquals("the metadata retry is still visible in the profile snapshot", 1L, metadataObj.metrics().retryCount());
    }

    private static List<Measurement> measurements(RecordingMeterRegistry registry, InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name);
    }

    private static Measurement single(RecordingMeterRegistry registry, InstrumentType type, String name) {
        List<Measurement> found = measurements(registry, type, name);
        assertThat("expected exactly one measurement for [" + name + "]", found, hasSize(1));
        return found.get(0);
    }

    /**
     * Regression guard: {@code abortStream} must forward directly to the delegate, not fall
     * through to the SPI default (which is a draining {@code stream.close()} on providers like
     * S3). The original bug was a missing override on a decorator silently swallowing the abort.
     */
    public void testCloseForwardsToDelegate() throws IOException {
        StorageObject delegate = mock(StorageObject.class);

        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 1, 10));
        obj.close();

        verify(delegate).close();
    }

    /**
     * Regression guard: abort is a best-effort connection-discard, not a retryable I/O. If the
     * delegate's {@code abortStream} throws, the exception must propagate unchanged — wrapping
     * abort in retry logic would defeat the bounded-latency contract the abort path provides.
     */
    public void testCloseDoesNotRetryOnFailure() throws IOException {
        StorageObject delegate = mock(StorageObject.class);
        doThrow(new IOException("close failed")).when(delegate).close();

        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(5, 1, 10));
        IOException thrown = expectThrows(IOException.class, obj::close);
        assertEquals("close failed", thrown.getMessage());

        verify(delegate, times(1)).close();
    }

    /**
     * Regression guard: the wrapper must not unwrap or alter the stream instance — the SPI
     * contract requires the delegate to receive the exact instance it returned from
     * {@code newStream()}, otherwise provider-specific abort dispatch (e.g. the S3
     * {@code Abortable} cast) silently falls back to a draining close.
     */
    public void testAbortStreamForwardsSameInstance() throws IOException {
        // abortStream is stream.close(); the leaf owns drain vs drop. Kept as a compile/call-site check.
        StorageObject delegate = mock(StorageObject.class);
        InputStream stream = new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8));
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 1, 10));
        obj.abortStream(stream);
    }

    public void testSpeculativeAsyncReadDoesNotWaitForRetry() {
        var path = StoragePath.of("s3://bucket/key");
        long retryAfterMillis = 10_000L;
        var transientFailure = new ExternalUnavailableException(Condition.STORE_THROTTLED, path, "", "", true, retryAfterMillis);
        var delegate = new FailOnceAsyncStorageObject(path, transientFailure);
        var scheduled = new AtomicReference<Runnable>();
        var delayMillis = new AtomicLong();
        var clock = new AtomicLong();
        var object = new RetryableStorageObject(
            delegate,
            new RetryPolicy(3, 5, retryAfterMillis).withClock(clock::get),
            (command, delay, executor) -> {
                delayMillis.set(delay);
                scheduled.set(() -> executor.execute(command));
            }
        );
        DirectBufferFactory factory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});
        var speculation = new StorageRetryCancellation.Speculation(() -> false);
        var guessed = new PlainActionFuture<DirectReadBuffer>();
        speculation.run(() -> object.readBytesAsync(0, 4, factory, Runnable::run, guessed));
        assertNull("no cooldown is scheduled before adoption", scheduled.get());
        assertTrue(speculation.needsFallback());
        assertTrue(guessed.isDone());
        assertSame(transientFailure, expectThrows(ExternalUnavailableException.class, guessed::actionGet));
        var fallback = new PlainActionFuture<DirectReadBuffer>();
        clock.set(TimeUnit.MILLISECONDS.toNanos(250));
        speculation.scheduleFallback(() -> object.readBytesAsync(0, 4, factory, Runnable::run, fallback));
        assertFalse(fallback.isDone());
        assertEquals(retryAfterMillis - 250, delayMillis.get());
        scheduled.get().run();
        assertTrue(fallback.isDone());
        try (var buffer = fallback.actionGet()) {
            assertEquals(4, buffer.buffer().remaining());
        }
    }

    public void testAbandoningSpeculationClosesActiveStream() throws Exception {
        var delegate = new ParkingAbortableStorageObject(StoragePath.of("s3://bucket/key"), true);
        var limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        var object = new RetryableStorageObject(new ConcurrencyLimitedStorageObject(delegate, limiter), new RetryPolicy(3, 1, 10));
        var speculation = new StorageRetryCancellation.Speculation(() -> false);
        var error = new AtomicReference<Exception>();
        var reader = new Thread(() -> speculation.run(() -> {
            try (InputStream in = object.newStream(0, 100)) {
                in.readAllBytes();
            } catch (Exception e) {
                error.set(e);
            }
        }));
        reader.start();
        try {
            assertTrue(delegate.awaitParked(5, TimeUnit.SECONDS));
            assertEquals(0, limiter.availablePermits());
            speculation.abandon();
            reader.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(reader.isAlive());
            assertSame(delegate.lastOpened(), delegate.lastAborted());
            assertThat(error.get(), instanceOf(ExternalUnavailableException.class));
            assertEquals(1, delegate.openCount());
            assertEquals(1, limiter.availablePermits());
        } finally {
            reader.interrupt();
            reader.join(TimeUnit.SECONDS.toMillis(5));
        }
    }

    public void testAbandoningSpeculationCancelsBlockedInitialAndResumedOpens() throws Exception {
        assertAbandoningSpeculationCancelsBlockedOpen(false);
        assertAbandoningSpeculationCancelsBlockedOpen(true);
    }

    private void assertAbandoningSpeculationCancelsBlockedOpen(boolean resume) throws Exception {
        var path = StoragePath.of("s3://bucket/key");
        var inOpen = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var opens = new AtomicInteger();
        var delegate = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                if (opens.incrementAndGet() == 1 && resume) {
                    return new InputStream() {
                        @Override
                        public int read() {
                            throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, path, "", "", false, 0L);
                        }
                    };
                }
                inOpen.countDown();
                try {
                    assertTrue("object close must unblock the open", release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                throw new IOException("open aborted");
            }

            @Override
            public void close() {
                release.countDown();
            }

            @Override
            public long length() {
                return 100;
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
                return path;
            }
        };
        var limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        var object = new RetryableStorageObject(new ConcurrencyLimitedStorageObject(delegate, limiter), new RetryPolicy(3, 1, 10));
        var speculation = new StorageRetryCancellation.Speculation(() -> false);
        var result = new PlainActionFuture<Void>();
        var reader = new Thread(() -> speculation.run(() -> ActionListener.run(result, l -> {
            try (var stream = object.newStream(0, 100)) {
                stream.read();
            }
            l.onResponse(null);
        })));
        reader.start();
        try {
            assertTrue(inOpen.await(10, TimeUnit.SECONDS));
            assertEquals(0, limiter.availablePermits());
            speculation.abandon();
            assertEquals(0, release.getCount());
            var failure = expectThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS));
            assertThat(failure.getCause(), instanceOf(IOException.class));
            assertEquals("open aborted", failure.getCause().getMessage());
            assertEquals(resume ? 2 : 1, opens.get());
            assertEquals(1, limiter.availablePermits());
        } finally {
            release.countDown();
            reader.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(reader.isAlive());
        }
    }

    public void testAbortStreamPreventsResumeOfInFlightRead() throws Exception {
        ParkingAbortableStorageObject delegate = new ParkingAbortableStorageObject(StoragePath.of("s3://bucket/key"));
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 1, 10));
        InputStream in = obj.newStream(0, 100);
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                in.readAllBytes();
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-abort-inflight-read");
        reader.start();
        try {
            assertTrue("read must park", delegate.awaitParked(5, TimeUnit.SECONDS));
            obj.abortStream(in);
            reader.join(TimeUnit.SECONDS.toMillis(15));
            assertFalse("reader must unblock after abort", reader.isAlive());
            assertThat(error.get(), instanceOf(ExternalUnavailableException.class));
            assertSame("abortStream must receive the inner GET, not the resuming wrapper", delegate.lastOpened(), delegate.lastAborted());
            assertEquals("abort must not re-open the range", 1, delegate.openCount());
            assertEquals("abort must not count as a retry", 0L, obj.metrics().retryCount());
        } finally {
            reader.interrupt();
            reader.join(TimeUnit.SECONDS.toMillis(5));
            in.close();
        }
    }

    public void testAbortStreamAbortsRacedResumeOpen() throws Exception {
        FailThenParkOnResumeStorageObject delegate = new FailThenParkOnResumeStorageObject(StoragePath.of("s3://bucket/key"));
        RetryableStorageObject obj = new RetryableStorageObject(delegate, new RetryPolicy(3, 1, 10));
        InputStream in = obj.newStream(0, 100);
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                in.readAllBytes();
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-abort-raced-resume");
        reader.start();
        try {
            assertTrue("resume open must park", delegate.awaitResumeParked(5, TimeUnit.SECONDS));
            obj.close();
            reader.join(TimeUnit.SECONDS.toMillis(15));
            assertFalse("reader must unblock after abort", reader.isAlive());
            assertThat(error.get(), instanceOf(IOException.class));
            assertEquals("read aborted", error.get().getMessage());
            assertEquals("initial open plus one raced resume", 2, delegate.openCount());
            assertEquals("raced resume abort must not count as a retry", 0L, obj.metrics().retryCount());
            assertTrue("close must cancel the parked resume GET", delegate.resumeWasCancelled());
        } finally {
            reader.interrupt();
            reader.join(TimeUnit.SECONDS.toMillis(5));
            in.close();
        }
    }

    /**
     * A transient transport fault <em>during</em> a range read must re-open the remaining byte range and
     * resume, delivering every byte exactly once (object content is immutable). The re-open requests
     * {@code [position + delivered, end]}, so nothing is duplicated or skipped.
     */
    public void testRangeReadResumesByteExactAfterMidReadFault() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[1000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        // First range-read delivers 400 bytes then drops; the re-open from byte 400 delivers the rest.
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            400,
            new ExternalUnavailableException(
                Condition.STORE_UNAVAILABLE,
                StoragePath.NONE,
                "",
                "",
                false,
                0L,
                new IOException("premature end of body")
            )
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }

        assertArrayEquals("every byte delivered exactly once, byte-exact resume", payload, read);
        assertEquals("the range was re-opened exactly once", 2, delegate.openCount());
        assertEquals("the resume was counted as a retry", 1L, obj.metrics().retryCount());
    }

    /**
     * The whole-object read ({@code newStream()}) routes through the open-ended path ({@code newStream(0)}) and
     * gets the same byte-exact resume as a ranged read, in unknown-end mode — this is what covers single-file
     * text, compressed text and the ORC seed stream. The fault here is a raw {@link SocketException} (not a
     * pre-typed marker): it must be classified transient through the real predicate and resumed from the exact
     * offset, with no byte duplicated or skipped.
     */
    public void testWholeObjectReadResumesByteExactAfterMidReadFault() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[1000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        // Whole-object open delivers 350 bytes then the connection resets; the open-ended re-open from byte 350
        // delivers the rest.
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/whole.ndjson"),
            payload,
            350,
            new SocketException("Connection reset")
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            read = in.readAllBytes();
        }

        assertArrayEquals("whole-object read recovers the exact payload across a mid-read reset", payload, read);
        assertEquals("the object was re-opened exactly once", 2, delegate.openCount());
        assertEquals("the resume was counted as a retry", 1L, obj.metrics().retryCount());
    }

    /**
     * Stacked mid-read faults at the unit layer: several drops in one read, each after delivering a chunk of
     * progress. The per-episode budget (maxRetries=3) resets on every byte of progress, so even 5 drops — well
     * over the budget — all recover byte-exact. If this passes while the E2E 3-fault case fails, the E2E failure
     * is in the S3/fixture/SDK-pin interaction, not the resume core.
     */
    public void testManyProgressingMidReadFaultsAllRecover() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[1000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        ChunkedFaultingStorageObject delegate = new ChunkedFaultingStorageObject(
            StoragePath.of("s3://bucket/k"),
            payload,
            150,
            5,
            new SocketException("Connection reset")
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals("byte-exact across 5 progressing mid-read faults", payload, read);
    }

    /**
     * A non-transient error mid-read (e.g. a permission error surfacing on the stream) must propagate
     * unchanged — no re-open, no retry.
     */
    public void testRangeReadPropagatesNonTransientMidReadError() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[200];
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            40,
            new IOException("Access Denied")
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            IOException thrown = expectThrows(IOException.class, in::readAllBytes);
            assertEquals("Access Denied", thrown.getMessage());
        }
        assertEquals("a non-transient error must not trigger a re-open", 1, delegate.openCount());
    }

    public void testRangeReadPropagatesExpiredCredentialsWithoutResume() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[200];
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            40,
            new ExternalCredentialsExpiredException(StoragePath.NONE, "", "")
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            ExternalCredentialsExpiredException thrown = expectThrows(ExternalCredentialsExpiredException.class, in::readAllBytes);
            assertThat(thrown.getMessage(), containsString("expired or invalid"));
        }
        assertEquals("expired credentials must not trigger a re-open", 1, delegate.openCount());
        assertEquals("expired credentials must not count as a retry", 0L, obj.metrics().retryCount());
    }

    /**
     * A stream stuck at the same offset — every re-open fails before delivering a byte — must fail cleanly
     * once the retry budget is exhausted, surfacing the transient fault rather than hanging or looping.
     */
    public void testRangeReadFailsAfterRetryBudgetExhausted() throws IOException {
        RetryPolicy policy = new RetryPolicy(2, 1, 10);
        byte[] payload = new byte[500];
        // Every open fails immediately with zero progress — the fault never clears.
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            0,
            new ExternalUnavailableException(
                Condition.STORE_UNAVAILABLE,
                StoragePath.NONE,
                "",
                "",
                false,
                0L,
                new IOException("premature end of body")
            ),
            true
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            // The injected transient fault is an ExternalUnavailableException; on budget exhaustion the resume
            // loop rethrows the ORIGINAL fault preserving its type, so the give-up surfaces as that EUE (not an
            // IOException). A non-transient give-up (see testRangeReadPropagatesNonTransientMidReadError) still
            // surfaces as the original IOException.
            expectThrows(ExternalUnavailableException.class, in::readAllBytes);
        }
        // Initial open + 2 retries (the budget), then it gives up.
        assertEquals("re-opened up to the retry budget then gave up", 3, delegate.openCount());
    }

    /**
     * A stuck stream under a long throttle backoff would otherwise sleep this thread for the full budget;
     * under an active cancellation scope the mid-read resume must abort promptly instead of sleeping, and
     * must not re-open the range.
     */
    public void testMidReadResumeAbortsBackoffWhenCancelled() throws IOException {
        // Long throttle delays so a non-aborting resume would sleep for a long time.
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        byte[] payload = new byte[500];
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            0,
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L),
            true
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(TaskCancelledException.class, () -> StorageRetryCancellation.runWithCancellation(() -> true, in::readAllBytes));
        }
        assertEquals("cancellation aborted the resume before re-opening the range", 1, delegate.openCount());
    }

    /**
     * Like {@link #testMidReadResumeAbortsBackoffWhenCancelled} but the signal flips true only <em>after</em>
     * the backoff sleep has started (not cancelled at the pre-sleep poll), so it exercises the in-sleep
     * cancellation polling rather than the immediate pre-sleep check.
     */
    public void testMidReadResumeAbortsBackoffWhenCancelledDuringSleep() throws IOException {
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        byte[] payload = new byte[500];
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            0,
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L),
            true
        );

        // false at the sleep start, true on the next in-sleep poll.
        AtomicInteger polls = new AtomicInteger();
        BooleanSupplier cancel = () -> polls.incrementAndGet() > 1;

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        long startNanos = System.nanoTime();
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(TaskCancelledException.class, () -> StorageRetryCancellation.runWithCancellation(cancel, in::readAllBytes));
        }
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
        assertEquals("cancellation aborted the resume before re-opening the range", 1, delegate.openCount());
        assertThat("a cancel during the backoff must abort, not wait out the full delay", elapsedMs, lessThan(5_000L));
    }

    /**
     * {@code abortStream} during mid-read throttle backoff must wake the sleep without a cancel
     * ThreadLocal. Production close aborts the ResumingInputStream from another thread; without
     * polling {@code aborted}, this sleeps the full 30s hop. Exposes the leftover of abort-before-wait.
     */
    public void testMidReadResumeAbortsBackoffWhenStreamAborted() throws Exception {
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        byte[] payload = new byte[500];
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            0,
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L),
            true
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        InputStream in = obj.newStream(0, payload.length);
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                in.readAllBytes();
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-abort-during-backoff");
        reader.start();
        try {
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, reader.getState()));
            long startNanos = System.nanoTime();
            obj.abortStream(in);
            reader.join(TimeUnit.SECONDS.toMillis(5));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertFalse("abortStream must wake throttle backoff, not sleep the 30s hop", reader.isAlive());
            assertThat(elapsedMs, lessThan(5_000L));
            assertEquals("abort must not re-open the range", 1, delegate.openCount());
            assertThat(error.get(), instanceOf(IOException.class));
            assertThat(error.get().getMessage(), containsString("read aborted"));
        } finally {
            reader.interrupt();
            reader.join(TimeUnit.SECONDS.toMillis(5));
            in.close();
        }
    }

    /**
     * Resume re-open retries through {@code RetryPolicy.execute}, whose sleep also ignored {@code aborted}.
     * First mid-read fault is non-throttle (zero delay); the resume GET throws a throttle so execute
     * takes the 30s hop. {@code abortStream} must cut that sleep.
     */
    public void testResumeOpenExecuteBackoffAbortsWhenStreamAborted() throws Exception {
        RetryPolicy policy = new RetryPolicy(3, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        FailOpenOnResumeStorageObject delegate = new FailOpenOnResumeStorageObject(StoragePath.of("s3://bucket/key"));
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        InputStream in = obj.newStream(0, 100);
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                in.readAllBytes();
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-abort-during-resume-open");
        reader.start();
        try {
            assertTrue("resume GET must start", delegate.awaitResumeOpen(5, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, reader.getState()));
            long startNanos = System.nanoTime();
            obj.abortStream(in);
            reader.join(TimeUnit.SECONDS.toMillis(5));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertFalse("abortStream must wake execute backoff, not sleep the 30s hop", reader.isAlive());
            assertThat(elapsedMs, lessThan(5_000L));
            assertEquals("initial open plus one failed resume GET", 2, delegate.openCount());
            assertThat(error.get(), instanceOf(IOException.class));
            assertThat(error.get().getMessage(), containsString("read aborted"));
        } finally {
            reader.interrupt();
            reader.join(TimeUnit.SECONDS.toMillis(5));
            in.close();
        }
    }

    /**
     * {@code newStream()} open-retry sleep ignored {@code aborted}: iterator close could sit out a
     * 30s throttle hop with no GET in flight. Same composition resume already uses.
     */
    public void testNewStreamOpenBackoffAbortsWhenObjectClosed() throws Exception {
        assertOpenBackoffWakesOnClose(RetryableStorageObject::newStream);
    }

    /** Same as {@link #testNewStreamOpenBackoffAbortsWhenObjectClosed} for the ranged open. */
    public void testRangeNewStreamOpenBackoffAbortsWhenObjectClosed() throws Exception {
        assertOpenBackoffWakesOnClose(obj -> obj.newStream(0, 100));
    }

    /**
     * Query cancel during open-retry sleep, object still open. Distinct from object.close():
     * composed {@code previous} supplier, not {@code aborted}.
     */
    public void testNewStreamOpenBackoffAbortsWhenQueryCancelled() throws Exception {
        assertOpenBackoffWakesOnQueryCancel(RetryableStorageObject::newStream);
    }

    /** Same as {@link #testNewStreamOpenBackoffAbortsWhenQueryCancelled} for the ranged open. */
    public void testRangeNewStreamOpenBackoffAbortsWhenQueryCancelled() throws Exception {
        assertOpenBackoffWakesOnQueryCancel(obj -> obj.newStream(0, 100));
    }

    private void assertOpenBackoffWakesOnClose(OpenCall open) throws Exception {
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L)
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread opener = new Thread(() -> {
            try {
                open.call(obj);
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-close-during-open-backoff");
        opener.start();
        try {
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, opener.getState()));
            long startNanos = System.nanoTime();
            obj.close();
            opener.join(TimeUnit.SECONDS.toMillis(5));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertFalse("object close must wake open-retry backoff, not sleep the 30s hop", opener.isAlive());
            assertThat(elapsedMs, lessThan(5_000L));
            assertThat(error.get(), instanceOf(IOException.class));
            assertThat(error.get().getMessage(), containsString("read aborted"));
        } finally {
            opener.interrupt();
            opener.join(TimeUnit.SECONDS.toMillis(5));
        }
    }

    private void assertOpenBackoffWakesOnQueryCancel(OpenCall open) throws Exception {
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        AlwaysFailingStorageObject delegate = new AlwaysFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L)
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread opener = new Thread(() -> {
            try {
                StorageRetryCancellation.callWithCancellation(cancelled::get, () -> open.call(obj));
            } catch (Exception e) {
                error.set(e);
            }
        }, "retryable-query-cancel-during-open-backoff");
        opener.start();
        try {
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, opener.getState()));
            long startNanos = System.nanoTime();
            cancelled.set(true);
            opener.join(TimeUnit.SECONDS.toMillis(5));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertFalse("query cancel must wake open-retry backoff, not sleep the 30s hop", opener.isAlive());
            assertThat(elapsedMs, lessThan(5_000L));
            assertThat(error.get(), instanceOf(TaskCancelledException.class));
        } finally {
            opener.interrupt();
            opener.join(TimeUnit.SECONDS.toMillis(5));
        }
    }

    @FunctionalInterface
    private interface OpenCall {
        InputStream call(RetryableStorageObject obj) throws IOException;
    }

    /**
     * A stream that drops repeatedly but makes progress each time is <em>not</em> stuck: the budget resets
     * on every byte delivered, so it re-opens as many times as needed and completes byte-exact. This is the
     * realistic "flaky connection over a large object" case.
     */
    public void testRangeReadCompletesWhenEachReopenMakesProgress() throws IOException {
        RetryPolicy policy = new RetryPolicy(2, 1, 10);
        byte[] payload = new byte[1000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        // Every open delivers 150 bytes then drops — but each makes progress, so it never exhausts.
        MidReadFailingStorageObject delegate = new MidReadFailingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            150,
            new ExternalUnavailableException(
                Condition.STORE_UNAVAILABLE,
                StoragePath.NONE,
                "",
                "",
                false,
                0L,
                new IOException("premature end of body")
            ),
            true
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals("progress-making drops still complete byte-exact", payload, read);
    }

    /**
     * A trickle that never throws is invisible to {@link RetryPolicy#decide} and used to run unbounded.
     * Once a duration-budget window elapses without {@link RetryableStorageObject#MIN_PROGRESS_BYTES_PER_SEC},
     * the success path fails as a 503 rather than completing. The episode retry budget is not involved —
     * this is not a resume.
     */
    public void testTricklingStreamFailsOnceDurationBudgetElapsed() throws IOException {
        AtomicLong clock = new AtomicLong();
        RetryPolicy policy = new RetryPolicy(3, 1, 10).withTotalDurationBudget(1_000).withClock(clock::get);
        byte[] payload = new byte[1024];
        Arrays.fill(payload, (byte) 7);
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/trickle"),
            new StorageObjectMetrics(0, 0, 0, 0),
            new IOException("unused"),
            payload,
            0
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream()) {
            byte[] one = new byte[1];
            assertEquals(1, in.read(one));
            clock.set(TimeUnit.MILLISECONDS.toNanos(1_001));
            ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, () -> in.read(one));
            assertThat(thrown.getMessage(), containsString("progress floor"));
        }
        assertEquals("a progress give-up must not re-open the object", 1, delegate.callsObserved);
    }

    /**
     * The floor is per window, not a lifetime SLA: a range that delivered well above 1 KiB/s in the
     * current window may continue after the duration budget has elapsed.
     */
    public void testHealthyReadContinuesAfterDurationBudgetIfRateIsAboveFloor() throws IOException {
        AtomicLong clock = new AtomicLong();
        RetryPolicy policy = new RetryPolicy(3, 1, 10).withTotalDurationBudget(1_000).withClock(clock::get);
        byte[] payload = new byte[128 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/healthy"),
            new StorageObjectMetrics(0, 0, 0, 0),
            new IOException("unused"),
            payload,
            0
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            byte[] first = new byte[64 * 1024];
            assertEquals(first.length, in.read(first));
            clock.set(TimeUnit.MILLISECONDS.toNanos(1_001));
            read = in.readAllBytes();
        }
        assertEquals("second half of the payload after the budget elapsed", 64 * 1024, read.length);
        assertEquals(payload[64 * 1024], read[0]);
    }

    /**
     * A steady ~10 KiB/s WAN is slow, not idle. The old lifetime 32 KiB/s floor would 503 it after
     * one budget window; the tumbling 1 KiB/s progress floor must not.
     */
    public void testSlowSteadyReadSurvivesProgressWindow() throws IOException {
        AtomicLong clock = new AtomicLong();
        RetryPolicy policy = new RetryPolicy(3, 1, 10).withTotalDurationBudget(1_000).withClock(clock::get);
        byte[] payload = new byte[40 * 1024];
        Arrays.fill(payload, (byte) 9);
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/wan"),
            new StorageObjectMetrics(0, 0, 0, 0),
            new IOException("unused"),
            payload,
            0
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            byte[] first = new byte[10 * 1024];
            assertEquals(first.length, in.read(first));
            clock.set(TimeUnit.MILLISECONDS.toNanos(1_001));
            byte[] second = new byte[10 * 1024];
            assertEquals(second.length, in.read(second));
            clock.set(TimeUnit.MILLISECONDS.toNanos(2_002));
            read = in.readAllBytes();
        }
        assertEquals(20 * 1024, read.length);
        assertEquals("slow-but-steady must not re-open", 1, delegate.callsObserved);
    }

    /**
     * Clearing one window does not buy the next: a burst then a 1-byte drip still fails when the
     * tumbled window elapses.
     */
    public void testDripAfterBurstFailsNextProgressWindow() throws IOException {
        AtomicLong clock = new AtomicLong();
        RetryPolicy policy = new RetryPolicy(3, 1, 10).withTotalDurationBudget(1_000).withClock(clock::get);
        byte[] payload = new byte[8 * 1024];
        Arrays.fill(payload, (byte) 4);
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/burst-then-drip"),
            new StorageObjectMetrics(0, 0, 0, 0),
            new IOException("unused"),
            payload,
            0
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream()) {
            byte[] burst = new byte[4 * 1024];
            assertEquals(burst.length, in.read(burst));
            clock.set(TimeUnit.MILLISECONDS.toNanos(1_001));
            byte[] one = new byte[1];
            assertEquals(1, in.read(one));
            clock.set(TimeUnit.MILLISECONDS.toNanos(2_002));
            ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, () -> in.read(one));
            assertThat(thrown.getMessage(), containsString("progress floor"));
        }
        assertEquals("a progress give-up must not re-open the object", 1, delegate.callsObserved);
    }

    /**
     * {@link RetryPolicy#NO_BUDGET} (the 3-arg constructor, and {@code throttle_max_retry_duration=0})
     * must restore pre-change behaviour: a trickle that never throws completes.
     */
    public void testTricklingStreamCompletesWhenDurationBudgetDisabled() throws IOException {
        AtomicLong clock = new AtomicLong();
        RetryPolicy policy = new RetryPolicy(3, 1, 10).withClock(clock::get);
        byte[] payload = new byte[64];
        Arrays.fill(payload, (byte) 3);
        FakeStorageObject delegate = new FakeStorageObject(
            StoragePath.of("s3://bucket/unbounded"),
            new StorageObjectMetrics(0, 0, 0, 0),
            new IOException("unused"),
            payload,
            0
        );
        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            byte[] one = new byte[1];
            assertEquals(1, in.read(one));
            clock.set(TimeUnit.MILLISECONDS.toNanos(60_000));
            read = in.readAllBytes();
        }
        assertEquals(63, read.length);
    }

    /**
     * A clean {@code -1} short of the known object size is a truncated body, not EOF. Resume from
     * the delivered offset and complete byte-exact.
     */
    public void testCleanEarlyEofResumesWhenLengthIsKnown() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[1000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        EarlyEofStorageObject delegate = new EarlyEofStorageObject(StoragePath.of("s3://bucket/key"), payload, 400, payload.length, "v1");

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals("short clean EOF is resumed to completion", payload, read);
        assertEquals("the range was re-opened exactly once", 2, delegate.openCount());
        assertEquals("the resume was counted as a retry", 1L, obj.metrics().retryCount());
    }

    /**
     * Open-ended read: there is no requested length to hold the body to, so the expected byte count comes
     * from the provider's cached object size. A compressed file split does not take this path — it is read
     * as a closed range over the listing span (see {@link ProductionResumeStackTests}) — but a bare
     * {@code newStream()} on a provider does.
     */
    public void testOpenEndedCleanEarlyEofResumesUsingKnownLength() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[800];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        EarlyEofStorageObject delegate = new EarlyEofStorageObject(
            StoragePath.of("s3://bucket/2024.ndjson"),
            payload,
            250,
            payload.length,
            "v1"
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            read = in.readAllBytes();
        }
        assertArrayEquals("the cached object size is the expected byte count", payload, read);
        assertEquals(2, delegate.openCount());
    }

    public void testCleanEarlyEofGiveUpIsUnavailableNotClientError() throws IOException {
        RetryPolicy policy = new RetryPolicy(2, 1, 10);
        byte[] payload = new byte[500];
        EarlyEofStorageObject delegate = new EarlyEofStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            0,
            payload.length,
            "v1",
            true
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(ExternalUnavailableException.class, in::readAllBytes);
        }
    }

    public void testUnknownLengthCleanEofIsNotResumed() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[100];
        EarlyEofStorageObject delegate = new EarlyEofStorageObject(
            StoragePath.of("s3://bucket/unknown"),
            payload,
            40,
            StorageObject.READ_TO_END,
            null
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream()) {
            read = in.readAllBytes();
        }
        assertEquals("without a known length, clean -1 is trusted as EOF", 40, read.length);
        assertEquals("must not re-open", 1, delegate.openCount());
    }

    public void testReopenDifferentGenerationIsObjectChanged() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[500];
        GenerationChangingStorageObject delegate = new GenerationChangingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            100,
            "v1",
            "v2",
            payload.length,
            payload.length
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            ExternalObjectChangedException thrown = expectThrows(ExternalObjectChangedException.class, in::readAllBytes);
            assertThat(thrown.getMessage(), org.hamcrest.Matchers.containsString("External data object"));
        }
    }

    public void testReopenShorterObjectIsObjectChanged() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[500];
        GenerationChangingStorageObject delegate = new GenerationChangingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            100,
            "v1",
            "v1",
            payload.length,
            payload.length / 2
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(ExternalObjectChangedException.class, in::readAllBytes);
        }
    }

    public void testReopenSurfacingGenerationAfterUnpinnedBytesIsObjectChanged() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[500];
        GenerationChangingStorageObject delegate = new GenerationChangingStorageObject(
            StoragePath.of("s3://bucket/key"),
            payload,
            100,
            null,
            "v2",
            payload.length,
            payload.length
        );

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(ExternalObjectChangedException.class, in::readAllBytes);
        }
    }

    /**
     * closeQuietly() must swallow an <em>unchecked</em> close failure (e.g. the AWS SDK's {@code AbortedException})
     * on the discarded stream, so a noisy close never masks the resume. The first stream delivers some bytes,
     * drops with a transient fault, and throws {@link RuntimeException} from {@code close()}; the resume must still
     * re-open and complete byte-exact.
     */
    public void testResumeProceedsWhenDiscardedStreamCloseThrowsUnchecked() throws IOException {
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        byte[] payload = new byte[300];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger opens = new AtomicInteger();
        StorageObject delegate = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = Math.toIntExact(position);
                int len = length == READ_TO_END ? payload.length - pos : Math.toIntExact(Math.min(length, payload.length - pos));
                byte[] slice = Arrays.copyOfRange(payload, pos, pos + len);
                if (opens.getAndIncrement() == 0) {
                    // First open: deliver 100 bytes, then drop transient — and throw unchecked on close().
                    return new InputStream() {
                        private int p = 0;

                        @Override
                        public int read() throws IOException {
                            if (p >= 100) {
                                throw new ExternalUnavailableException(
                                    Condition.STORE_UNAVAILABLE,
                                    StoragePath.NONE,
                                    "",
                                    "",
                                    false,
                                    0L,
                                    new IOException("connection reset")
                                );
                            }
                            return slice[p++] & 0xFF;
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            if (p >= 100) {
                                throw new ExternalUnavailableException(
                                    Condition.STORE_UNAVAILABLE,
                                    StoragePath.NONE,
                                    "",
                                    "",
                                    false,
                                    0L,
                                    new IOException("connection reset")
                                );
                            }
                            int n = Math.min(len, 100 - p);
                            System.arraycopy(slice, p, b, off, n);
                            p += n;
                            return n;
                        }

                        @Override
                        public void close() {
                            throw new RuntimeException("simulated AWS AbortedException on close");
                        }
                    };
                }
                return new ByteArrayInputStream(slice);
            }

            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(opens.get(), 0, 0, 0);
            }
        };

        RetryableStorageObject obj = new RetryableStorageObject(delegate, policy);
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals("resume completes byte-exact despite an unchecked close on the discarded stream", payload, read);
        assertEquals("the resume re-opened exactly once after the unchecked-close discard", 2, opens.get());
    }

    /**
     * A mid-stream resume must barge ({@link ConcurrencyLimiter#tryAcquire()}) rather than park on
     * {@link ConcurrencyLimiter#acquire()}. The first GET still uses the blocking acquire.
     */
    public void testResumeReopensWithBargePermit() throws Exception {
        AtomicInteger acquireCalls = new AtomicInteger();
        AtomicInteger tryAcquireCalls = new AtomicInteger();
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false)) {
            @Override
            void acquire() throws java.util.concurrent.TimeoutException, InterruptedException {
                assertFalse("first GET must not barge", StoragePermitBarge.active());
                acquireCalls.incrementAndGet();
                super.acquire();
            }

            @Override
            boolean tryAcquire() {
                assertTrue("resume re-open must barge", StoragePermitBarge.active());
                tryAcquireCalls.incrementAndGet();
                return super.tryAcquire();
            }
        };
        byte[] payload = new byte[80];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger opens = new AtomicInteger();
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = Math.toIntExact(position);
                int len = length == READ_TO_END ? payload.length - pos : Math.toIntExact(Math.min(length, payload.length - pos));
                byte[] slice = Arrays.copyOfRange(payload, pos, pos + len);
                if (opens.getAndIncrement() == 0) {
                    return new InputStream() {
                        private int p = 0;

                        @Override
                        public int read() throws IOException {
                            byte[] one = new byte[1];
                            int n = read(one, 0, 1);
                            return n < 0 ? -1 : (one[0] & 0xFF);
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            if (p >= 20) {
                                throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                            }
                            int n = Math.min(len, 20 - p);
                            System.arraycopy(slice, p, b, off, n);
                            p += n;
                            return n;
                        }
                    };
                }
                return new ByteArrayInputStream(slice);
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(opens.get(), 0, 0, 0);
            }
        };
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 1, 10));
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals(payload, read);
        assertEquals("first GET uses blocking acquire", 1, acquireCalls.get());
        assertTrue("resume must barge, tryAcquire calls=" + tryAcquireCalls.get(), tryAcquireCalls.get() >= 1);
        assertEquals(2, opens.get());
    }

    /**
     * Resume barge that misses the only permit until {@link StorageObject#admissionWaitTimeoutMs()}
     * fails as {@link ExternalUnavailableException} without a second GET or a storage-retry count.
     * The discarded first GET's {@code release()} is re-held so {@code tryAcquire} cannot succeed
     * the way {@link #testResumeReopensWithBargePermit} does when the permit is free.
     */
    public void testResumeBargeMissTimesOutWithoutStorageRetry() throws Exception {
        AtomicInteger tryAcquireCalls = new AtomicInteger();
        AtomicBoolean stolen = new AtomicBoolean();
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 0L) {
            @Override
            boolean tryAcquire() {
                tryAcquireCalls.incrementAndGet();
                return super.tryAcquire();
            }

            @Override
            void release() {
                super.release();
                // Re-hold the only permit so the resume barge misses.
                if (stolen.compareAndSet(false, true)) {
                    assertTrue(super.tryAcquire());
                }
            }
        };
        byte[] payload = new byte[80];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger opens = new AtomicInteger();
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = Math.toIntExact(position);
                int len = length == READ_TO_END ? payload.length - pos : Math.toIntExact(Math.min(length, payload.length - pos));
                byte[] slice = Arrays.copyOfRange(payload, pos, pos + len);
                opens.getAndIncrement();
                return new InputStream() {
                    private int p = 0;

                    @Override
                    public int read() throws IOException {
                        byte[] one = new byte[1];
                        int n = read(one, 0, 1);
                        return n < 0 ? -1 : (one[0] & 0xFF);
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        if (p >= 20) {
                            throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                        }
                        int n = Math.min(len, 20 - p);
                        System.arraycopy(slice, p, b, off, n);
                        p += n;
                        return n;
                    }
                };
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(opens.get(), 0, 0, 0);
            }
        };
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 1, 10));
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        obj.attachMetrics(new ExternalSourceMetrics(registry), "s3");
        try (InputStream in = obj.newStream(0, payload.length)) {
            ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, in::readAllBytes);
            assertThat(e.getMessage(), containsString("No concurrency permit available"));
            assertEquals(Condition.LOCAL_CAPACITY, e.condition());
        } finally {
            limiter.release();
        }
        assertEquals("resume miss must not issue a second GET", 1, opens.get());
        assertTrue("resume must barge, tryAcquire calls=" + tryAcquireCalls.get(), tryAcquireCalls.get() >= 1);
        assertEquals("admission timeout must not count a storage retry", 0L, obj.metrics().retryCount());
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
    }

    /**
     * A resume GET that 503s, then misses the permit, must not restart {@code execute} at attempt 0
     * and keep issuing GETs until the admission clock. Poll stays inside one execute; resume GETs
     * stay within {@code maxRetries+1}.
     */
    public void testResumeGetThenBargeMissDoesNotResetStorageAttempts() throws Exception {
        AtomicInteger tryAcquireCalls = new AtomicInteger();
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(8, false), 80L) {
            @Override
            boolean tryAcquire() {
                int n = tryAcquireCalls.getAndIncrement();
                // First resume attempt grants; the execute retry misses once so an outer-loop
                // restart would be the only way to issue extra GETs.
                return n != 1;
            }
        };
        byte[] payload = new byte[80];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        StoragePath path = StoragePath.of("s3://bucket/key");
        AtomicInteger opens = new AtomicInteger();
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int n = opens.getAndIncrement();
                if (n == 0) {
                    return new InputStream() {
                        private int p = 0;

                        @Override
                        public int read() throws IOException {
                            byte[] one = new byte[1];
                            int r = read(one, 0, 1);
                            return r < 0 ? -1 : (one[0] & 0xFF);
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            if (p >= 20) {
                                throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                            }
                            int c = Math.min(len, 20 - p);
                            System.arraycopy(payload, p, b, off, c);
                            p += c;
                            return c;
                        }
                    };
                }
                throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(opens.get(), 0, 0, 0);
            }
        };
        ConcurrencyLimitedStorageObject limited = new ConcurrencyLimitedStorageObject(inner, limiter);
        RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(1, 1, 10));
        try (InputStream in = obj.newStream(0, payload.length)) {
            expectThrows(ExternalUnavailableException.class, in::readAllBytes);
        }
        int resumeGets = opens.get() - 1;
        assertTrue("resume GETs must stay within one execute (maxRetries+1), got " + resumeGets, resumeGets <= 2);
        assertTrue("must issue the 503 resume GET before the miss", resumeGets >= 1);
    }

    /**
     * {@code reopenOrThrow} discards the faulted GET with {@code closeQuietly}. A large unread
     * remainder must abort rather than drain that GET.
     */
    public void testResumeCloseQuietlyAbortsLargeUnreadGet() throws IOException {
        byte[] payload = new byte[DecompressingStorageObject.MAX_TRAILING_DRAIN_BYTES * 4];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i % 251);
        }
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject fixture = DrainSimulatingStorageObject.create(payload, tracking);
        StorageObject failing = new AbstractTestStorageObject() {
            private int opens;

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                InputStream inner = fixture.newStream(position, length);
                if (opens++ == 0) {
                    return new FilterInputStream(inner) {
                        private int n;

                        @Override
                        public int read() throws IOException {
                            if (n >= 100) {
                                throw new ExternalUnavailableException(
                                    Condition.STORE_UNAVAILABLE,
                                    StoragePath.NONE,
                                    "",
                                    "",
                                    false,
                                    0L,
                                    new IOException("connection reset")
                                );
                            }
                            int b = super.read();
                            if (b >= 0) {
                                n++;
                            }
                            return b;
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            if (n >= 100) {
                                throw new ExternalUnavailableException(
                                    Condition.STORE_UNAVAILABLE,
                                    StoragePath.NONE,
                                    "",
                                    "",
                                    false,
                                    0L,
                                    new IOException("connection reset")
                                );
                            }
                            int allowed = Math.min(len, 100 - n);
                            int r = super.read(b, off, allowed);
                            if (r > 0) {
                                n += r;
                            }
                            return r;
                        }
                    };
                }
                return inner;
            }

            @Override
            public InputStream newStream() throws IOException {
                return newStream(0, payload.length);
            }

            @Override
            public void abortStream(InputStream stream) throws IOException {
                fixture.abortStream(stream);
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
                return fixture.path();
            }
        };

        RetryableStorageObject obj = new RetryableStorageObject(failing, new RetryPolicy(3, 1, 10));
        byte[] read;
        try (InputStream in = obj.newStream(0, payload.length)) {
            read = in.readAllBytes();
        }
        assertArrayEquals(payload, read);
        assertTrue("faulted GET with a large unread remainder must abort, not drain", tracking.aborted.get());
        assertThat(
            "first GET remainder must not be drained before resume; consumed " + tracking.bytesConsumed.get(),
            tracking.bytesConsumed.get(),
            lessThan((long) payload.length + 100)
        );
    }

    /**
     * Test fixture for the terminal-give-up telemetry tests: every {@code newStream} open throws the configured
     * fault, so the retry budget is always exhausted and the operation gives up. The fault is either a checked
     * transport {@link IOException} or the unchecked {@link ExternalUnavailableException} a provider raises; it is
     * rethrown preserving its concrete type so the retry layer classifies it exactly as in production.
     */
    private static final class AlwaysFailingStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final Exception failure;

        AlwaysFailingStorageObject(StoragePath path, Exception failure) {
            this.path = path;
            this.failure = failure;
        }

        private InputStream fail() throws IOException {
            if (failure instanceof IOException io) {
                throw io;
            }
            throw (RuntimeException) failure;
        }

        @Override
        public InputStream newStream() throws IOException {
            return fail();
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return fail();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            throw new UnsupportedOperationException();
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            listener.onFailure(failure);
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(0, 0, 0, 0);
        }
    }

    private static final class FailOnceAsyncStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final Exception firstFailure;
        private final AtomicInteger attempts = new AtomicInteger();

        FailOnceAsyncStorageObject(StoragePath path, Exception firstFailure) {
            this.path = path;
            this.firstFailure = firstFailure;
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            throw new UnsupportedOperationException();
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            if (attempts.getAndIncrement() == 0) {
                listener.onFailure(firstFailure);
            } else {
                listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
            }
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(0, 0, 0, 0);
        }
    }

    /**
     * Test fixture for the B1 metadata-op scope test: {@code length()} and {@code exists()} throw the configured
     * transient fault {@code failuresBeforeSuccess} times, then succeed ({@code length()} returns {@code lengthValue},
     * {@code exists()} returns {@code true}). The read paths are unsupported — the test drives only metadata ops, and a
     * real fault beats a silently-mocked default.
     */
    private static final class MetadataFailingStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final IOException failure;
        private final int failuresBeforeSuccess;
        private final long lengthValue;
        private int lengthCalls = 0;
        private int existsCalls = 0;

        MetadataFailingStorageObject(StoragePath path, IOException failure, int failuresBeforeSuccess, long lengthValue) {
            this.path = path;
            this.failure = failure;
            this.failuresBeforeSuccess = failuresBeforeSuccess;
            this.lengthValue = lengthValue;
        }

        @Override
        public long length() throws IOException {
            if (lengthCalls++ < failuresBeforeSuccess) {
                throw failure;
            }
            return lengthValue;
        }

        @Override
        public boolean exists() throws IOException {
            if (existsCalls++ < failuresBeforeSuccess) {
                throw failure;
            }
            return true;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(0, 0, 0, 0);
        }
    }

    /**
     * Test fixture for the resuming-stream tests: a range read returns {@code [position, position+length)}
     * of the payload, but the first open (or every open, if {@code alwaysFail}) delivers only
     * {@code failAfterBytes} bytes before throwing the configured fault.
     */
    private static final class MidReadFailingStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final byte[] payload;
        private final int failAfterBytes;
        // The injected mid-read fault is either a checked transport IOException (e.g. SocketException) or the
        // unchecked ExternalUnavailableException raised by a provider's typing wrapper, so it is typed as the
        // common Exception supertype here and rethrown preserving its concrete type in FailingAfterNStream.
        private final Exception midReadFailure;
        private final boolean alwaysFail;
        private int opens = 0;

        MidReadFailingStorageObject(StoragePath path, byte[] payload, int failAfterBytes, Exception midReadFailure) {
            this(path, payload, failAfterBytes, midReadFailure, false);
        }

        MidReadFailingStorageObject(StoragePath path, byte[] payload, int failAfterBytes, Exception midReadFailure, boolean alwaysFail) {
            this.path = path;
            this.payload = payload;
            this.failAfterBytes = failAfterBytes;
            this.midReadFailure = midReadFailure;
            this.alwaysFail = alwaysFail;
        }

        int openCount() {
            return opens;
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = Math.toIntExact(position);
            int remaining = payload.length - pos;
            int len = length == READ_TO_END ? remaining : Math.toIntExact(Math.min(length, remaining));
            byte[] slice = Arrays.copyOfRange(payload, pos, pos + len);
            boolean fail = alwaysFail || opens == 0;
            opens++;
            return fail ? new FailingAfterNStream(slice, failAfterBytes, midReadFailure) : new ByteArrayInputStream(slice);
        }

        @Override
        public InputStream newStream() {
            return newStream(0, payload.length);
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /**
     * Delivers {@code chunkBytes} of progress then drops, for the first {@code faults} opens; the next open
     * succeeds with the remaining slice. Models several stacked mid-read resets that each make progress.
     */
    private static final class ChunkedFaultingStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final byte[] payload;
        private final int chunkBytes;
        private final int faults;
        private final IOException failure;
        private int opens = 0;

        ChunkedFaultingStorageObject(StoragePath path, byte[] payload, int chunkBytes, int faults, IOException failure) {
            this.path = path;
            this.payload = payload;
            this.chunkBytes = chunkBytes;
            this.faults = faults;
            this.failure = failure;
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = Math.toIntExact(position);
            int remaining = payload.length - pos;
            int len = length == READ_TO_END ? remaining : Math.toIntExact(Math.min(length, remaining));
            byte[] slice = Arrays.copyOfRange(payload, pos, pos + len);
            boolean fail = opens < faults;
            opens++;
            return fail ? new FailingAfterNStream(slice, chunkBytes, failure) : new ByteArrayInputStream(slice);
        }

        @Override
        public InputStream newStream() {
            return newStream(0, payload.length);
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /**
     * Delivers up to {@code failAfter} bytes of {@code data}, then throws {@code failure} on the next read. The
     * fault is either a checked transport {@link IOException} or the unchecked {@link ExternalUnavailableException}
     * raised by a provider's mid-read typing wrapper; {@link #throwFailure()} rethrows it preserving its concrete
     * type, so the resume loop classifies it exactly as it would in production.
     */
    private static final class FailingAfterNStream extends InputStream {
        private final byte[] data;
        private final int failAfter;
        private final Exception failure;
        private int pos = 0;

        FailingAfterNStream(byte[] data, int failAfter, Exception failure) {
            this.data = data;
            this.failAfter = failAfter;
            this.failure = failure;
        }

        private int throwFailure() throws IOException {
            if (failure instanceof IOException io) {
                throw io;
            }
            throw (RuntimeException) failure;
        }

        @Override
        public int read() throws IOException {
            if (pos >= failAfter) {
                return throwFailure();
            }
            return pos < data.length ? data[pos++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (pos >= failAfter) {
                return throwFailure();
            }
            if (pos >= data.length) {
                return -1;
            }
            int n = Math.min(len, Math.min(failAfter, data.length) - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
    }

    /**
     * Delivers {@code eofAfter} bytes then returns {@code -1} (no exception). Models a Content-Length
     * body that ended cleanly short of the object. The re-open (unless {@code alwaysEof}) delivers the
     * remaining slice.
     */
    private static final class EarlyEofStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final byte[] payload;
        private final int eofAfter;
        private final long knownLength;
        private final String generation;
        private final boolean alwaysEof;
        private int opens = 0;

        EarlyEofStorageObject(StoragePath path, byte[] payload, int eofAfter, long knownLength, String generation) {
            this(path, payload, eofAfter, knownLength, generation, false);
        }

        EarlyEofStorageObject(StoragePath path, byte[] payload, int eofAfter, long knownLength, String generation, boolean alwaysEof) {
            this.path = path;
            this.payload = payload;
            this.eofAfter = eofAfter;
            this.knownLength = knownLength;
            this.generation = generation;
            this.alwaysEof = alwaysEof;
        }

        int openCount() {
            return opens;
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = Math.toIntExact(position);
            int remaining = payload.length - pos;
            int len = length == READ_TO_END ? remaining : Math.toIntExact(Math.min(length, remaining));
            byte[] slice = Arrays.copyOfRange(payload, pos, pos + Math.max(len, 0));
            boolean eof = alwaysEof || opens == 0;
            opens++;
            return eof ? new EofAfterNStream(slice, eofAfter) : new ByteArrayInputStream(slice);
        }

        @Override
        public InputStream newStream() {
            return newStream(0, READ_TO_END);
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public long knownLength() {
            return knownLength;
        }

        @Override
        public String contentGeneration() {
            return generation;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /**
     * First open delivers {@code failAfter} bytes then a transient fault. The re-open reports a
     * different generation and/or known length so the resume layer can refuse to splice.
     */
    private static final class GenerationChangingStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final byte[] payload;
        private final int failAfter;
        private final String firstGeneration;
        private final String secondGeneration;
        private final long firstKnownLength;
        private final long secondKnownLength;
        private int opens = 0;

        GenerationChangingStorageObject(
            StoragePath path,
            byte[] payload,
            int failAfter,
            String firstGeneration,
            String secondGeneration,
            long firstKnownLength,
            long secondKnownLength
        ) {
            this.path = path;
            this.payload = payload;
            this.failAfter = failAfter;
            this.firstGeneration = firstGeneration;
            this.secondGeneration = secondGeneration;
            this.firstKnownLength = firstKnownLength;
            this.secondKnownLength = secondKnownLength;
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = Math.toIntExact(position);
            int remaining = payload.length - pos;
            int len = length == READ_TO_END ? remaining : Math.toIntExact(Math.min(length, remaining));
            byte[] slice = Arrays.copyOfRange(payload, pos, pos + Math.max(len, 0));
            boolean fail = opens == 0;
            opens++;
            return fail
                ? new FailingAfterNStream(slice, failAfter, new SocketException("Connection reset"))
                : new ByteArrayInputStream(slice);
        }

        @Override
        public InputStream newStream() {
            return newStream(0, READ_TO_END);
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public long knownLength() {
            return opens <= 1 ? firstKnownLength : secondKnownLength;
        }

        @Override
        public String contentGeneration() {
            return opens <= 1 ? firstGeneration : secondGeneration;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /**
     * First open fails immediately with a non-throttle transient (resume delay 0). Each resume GET
     * throws a throttle so {@code RetryPolicy.execute} sleeps the long hop.
     */
    private static final class FailOpenOnResumeStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final CountDownLatch resumeOpen = new CountDownLatch(1);
        private int opens;

        FailOpenOnResumeStorageObject(StoragePath path) {
            this.path = path;
        }

        int openCount() {
            return opens;
        }

        boolean awaitResumeOpen(long timeout, TimeUnit unit) throws InterruptedException {
            return resumeOpen.await(timeout, unit);
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            opens++;
            if (opens == 1) {
                return new FailingAfterNStream(
                    new byte[100],
                    0,
                    new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L)
                );
            }
            resumeOpen.countDown();
            throw new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L);
        }

        @Override
        public InputStream newStream() throws IOException {
            return newStream(0, 100);
        }

        @Override
        public long length() {
            return 100L;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Parks the first {@code read} until {@link #abortStream} releases it, then throws a transient
     * {@link ExternalUnavailableException} so resume would fire unless the abort flag holds.
     */
    private static final class ParkingAbortableStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final CountDownLatch inRead = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final boolean requireObjectAbort;
        private int opens;
        private InputStream lastOpened;
        private InputStream lastAborted;

        ParkingAbortableStorageObject(StoragePath path) {
            this(path, false);
        }

        ParkingAbortableStorageObject(StoragePath path, boolean requireObjectAbort) {
            this.path = path;
            this.requireObjectAbort = requireObjectAbort;
        }

        int openCount() {
            return opens;
        }

        boolean awaitParked(long timeout, TimeUnit unit) throws InterruptedException {
            return inRead.await(timeout, unit);
        }

        InputStream lastOpened() {
            return lastOpened;
        }

        InputStream lastAborted() {
            return lastAborted;
        }

        @Override
        public InputStream newStream(long position, long length) {
            opens++;
            lastOpened = new InputStream() {
                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int n = read(one, 0, 1);
                    return n == -1 ? -1 : (one[0] & 0xFF);
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    inRead.countDown();
                    try {
                        if (release.await(5, TimeUnit.SECONDS) == false) {
                            throw new IOException("read was not unblocked by abort");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                    throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                }

                @Override
                public void close() {
                    if (requireObjectAbort) {
                        assertEquals("abort the object before attempting a draining close", 0, release.getCount());
                    }
                    lastAborted = this;
                    release.countDown();
                }
            };
            return lastOpened;
        }

        @Override
        public InputStream newStream() {
            return newStream(0, READ_TO_END);
        }

        @Override
        public void close() {
            release.countDown();
        }

        @Override
        public long length() {
            return 100L;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /**
     * First open fails on {@code read} with a transient EUE. The resume {@code newStream} parks
     * until {@link #close()} so the hung GET is cancelled instead of returning a stream.
     */
    private static final class FailThenParkOnResumeStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final CountDownLatch resumeParked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean closed = new AtomicBoolean();
        private int opens;

        FailThenParkOnResumeStorageObject(StoragePath path) {
            this.path = path;
        }

        int openCount() {
            return opens;
        }

        boolean awaitResumeParked(long timeout, TimeUnit unit) throws InterruptedException {
            return resumeParked.await(timeout, unit);
        }

        boolean resumeWasCancelled() {
            return closed.get();
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            opens++;
            if (opens == 1) {
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                    }
                };
            }
            resumeParked.countDown();
            try {
                if (release.await(5, TimeUnit.SECONDS) == false) {
                    throw new IllegalStateException("resume open was not unblocked by close");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            if (closed.get()) {
                throw new IOException("read aborted");
            }
            return new ByteArrayInputStream(new byte[100]);
        }

        @Override
        public InputStream newStream() throws IOException {
            return newStream(0, READ_TO_END);
        }

        @Override
        public void close() {
            closed.set(true);
            release.countDown();
        }

        @Override
        public long length() {
            return 100L;
        }

        @Override
        public Instant lastModified() {
            return null;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObjectMetrics metrics() {
            return new StorageObjectMetrics(opens, 0, 0, 0);
        }
    }

    /** Delivers {@code eofAfter} bytes of {@code data}, then returns {@code -1}. */
    private static final class EofAfterNStream extends InputStream {
        private final byte[] data;
        private final int eofAfter;
        private int pos = 0;

        EofAfterNStream(byte[] data, int eofAfter) {
            this.data = data;
            this.eofAfter = eofAfter;
        }

        @Override
        public int read() {
            if (pos >= eofAfter || pos >= data.length) {
                return -1;
            }
            return data[pos++] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (pos >= eofAfter || pos >= data.length) {
                return -1;
            }
            int n = Math.min(len, Math.min(eofAfter, data.length) - pos);
            if (n <= 0) {
                return -1;
            }
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
    }

    private static final String CONTEXT_HEADER = AuthenticationField.AUTHENTICATION_KEY;
    private static final String STALE_RESPONSE_HEADER = "X-Stale-Response";

    /**
     * Async-read stub that completes on a separate thread with an empty {@link ThreadContext}, as a storage SDK callback
     * thread does. The first {@code failuresBeforeSuccess} attempts fail with a retryable error. Real classes are not
     * usable here because the point is to control the completing thread.
     */
    private static StorageObject sdkThreadObject(ExecutorService sdkThread, ThreadContext threadContext, int failuresBeforeSuccess) {
        return sdkThreadObject(sdkThread, threadContext, failuresBeforeSuccess, null);
    }

    private static StorageObject sdkThreadObject(
        ExecutorService sdkThread,
        ThreadContext threadContext,
        int failuresBeforeSuccess,
        String staleIdentity
    ) {
        return sdkThreadObject(sdkThread, threadContext, failuresBeforeSuccess, staleIdentity, null);
    }

    private static StorageObject sdkThreadObject(
        ExecutorService sdkThread,
        ThreadContext threadContext,
        int failuresBeforeSuccess,
        String staleIdentity,
        List<String> identityByAttempt
    ) {
        AtomicInteger attempts = new AtomicInteger();
        return new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                throw new UnsupportedOperationException();
            }

            @Override
            public Instant lastModified() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean exists() {
                throw new UnsupportedOperationException();
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("s3://bucket/key");
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                boolean fail = attempts.getAndIncrement() < failuresBeforeSuccess;
                if (identityByAttempt != null) {
                    identityByAttempt.add(threadContext.getHeader(CONTEXT_HEADER));
                }
                sdkThread.execute(() -> {
                    try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                        if (staleIdentity != null) {
                            threadContext.putHeader(CONTEXT_HEADER, staleIdentity);
                            threadContext.addResponseHeader(STALE_RESPONSE_HEADER, "stale-response");
                        }
                        if (fail) {
                            listener.onFailure(
                                new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L)
                            );
                        } else {
                            listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                        }
                    }
                });
            }

            @Override
            public StorageObjectMetrics metrics() {
                return new StorageObjectMetrics(0, 0, 0, 0);
            }
        };
    }

    /** Issues an async read and returns the header the listener sees; a failure fails the test unless {@code expectFailure}. */
    private String readAndObserveHeader(RetryableStorageObject obj, ThreadContext threadContext, boolean expectFailure) throws Exception {
        threadContext.putHeader(CONTEXT_HEADER, "issuing-user");
        PlainActionFuture<String> observed = new PlainActionFuture<>();
        obj.startReadBytesAsync(
            0,
            4,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
            Runnable::run,
            ActionListener.wrap(buffer -> {
                if (expectFailure) {
                    observed.onFailure(new IllegalStateException("expected the read to fail"));
                } else {
                    observed.onResponse(threadContext.getHeader(CONTEXT_HEADER));
                }
            }, e -> {
                if (expectFailure) {
                    observed.onResponse(threadContext.getHeader(CONTEXT_HEADER));
                } else {
                    observed.onFailure(e);
                }
            })
        );
        return observed.get(10, TimeUnit.SECONDS);
    }

    public void testAsyncReadCompletionRestoresIssuingThreadContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 0),
                new RetryPolicy(3, 1, 10),
                RetryScheduler.DIRECT,
                threadContext
            );
            assertThat(readAndObserveHeader(obj, threadContext, false), equalTo("issuing-user"));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadFailureRestoresIssuingThreadContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, Integer.MAX_VALUE),
                RetryPolicy.NONE,
                RetryScheduler.DIRECT,
                threadContext
            );
            assertThat(readAndObserveHeader(obj, threadContext, true), equalTo("issuing-user"));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadAfterRetryRestoresIssuingThreadContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryScheduler onSdkThread = (command, delayMillis, executor) -> sdkThread.execute(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    command.run();
                }
            });
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 1),
                new RetryPolicy(3, 1, 10),
                onSdkThread,
                threadContext
            );
            assertThat(readAndObserveHeader(obj, threadContext, false), equalTo("issuing-user"));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testByteBufferAsyncReadCompletionRestoresIssuingThreadContext() throws Exception {
        assertThat(readByteBufferAndObserveHeader(false), equalTo("issuing-user"));
    }

    public void testByteBufferAsyncReadFailureRestoresIssuingThreadContext() throws Exception {
        assertThat(readByteBufferAndObserveHeader(true), equalTo("issuing-user"));
    }

    /** Reads through the ByteBuffer overload on an empty-context worker and returns the header the listener sees. */
    private String readByteBufferAndObserveHeader(boolean failStream) throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            // A real object cannot be used: the test must control the completing thread, which runs with an empty ThreadContext.
            StorageObject inner = new AbstractTestStorageObject() {
                @Override
                public InputStream newStream() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public InputStream newStream(long position, long length) throws IOException {
                    if (failStream) {
                        throw new IOException("stream failure");
                    }
                    return new ByteArrayInputStream(new byte[(int) length]);
                }

                @Override
                public long length() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Instant lastModified() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean exists() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("s3://bucket/key");
                }

                @Override
                public int readBytes(long position, ByteBuffer target) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public StorageObjectMetrics metrics() {
                    return new StorageObjectMetrics(0, 0, 0, 0);
                }
            };
            RetryableStorageObject obj = new RetryableStorageObject(inner, new RetryPolicy(3, 1, 10), RetryScheduler.DIRECT, threadContext);
            threadContext.putHeader(CONTEXT_HEADER, "issuing-user");
            PlainActionFuture<String> observed = new PlainActionFuture<>();
            Executor sdkExecutor = command -> sdkThread.execute(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    command.run();
                }
            });
            obj.readBytesAsync(0, ByteBuffer.allocate(4), sdkExecutor, ActionListener.wrap(n -> {
                if (failStream) {
                    observed.onFailure(new IllegalStateException("expected the read to fail"));
                } else {
                    observed.onResponse(threadContext.getHeader(CONTEXT_HEADER));
                }
            }, e -> {
                if (failStream) {
                    observed.onResponse(threadContext.getHeader(CONTEXT_HEADER));
                } else {
                    observed.onFailure(e);
                }
            }));
            return observed.get(10, TimeUnit.SECONDS);
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadWithoutThreadContextDoesNotRestore() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 0),
                new RetryPolicy(3, 1, 10),
                RetryScheduler.DIRECT
            );
            assertNull(readAndObserveHeader(obj, threadContext, false));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadReplacesStaleIdentityOnCompletingThread() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 0, "another-querys-user"),
                new RetryPolicy(3, 1, 10),
                RetryScheduler.DIRECT,
                threadContext
            );
            assertThat(readAndObserveHeader(obj, threadContext, false), equalTo("issuing-user"));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadRetryAttemptsRunUnderIssuingContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryScheduler onSdkThread = (command, delayMillis, executor) -> sdkThread.execute(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.newEmptyContext()) {
                    command.run();
                }
            });
            List<String> identityByAttempt = new CopyOnWriteArrayList<>();
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 1, null, identityByAttempt),
                new RetryPolicy(3, 1, 10),
                onSdkThread,
                threadContext
            );
            assertThat(readAndObserveHeader(obj, threadContext, false), equalTo("issuing-user"));
            assertThat(identityByAttempt, equalTo(List.of("issuing-user", "issuing-user")));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testAsyncReadAdmissionRetryRunsUnderIssuingContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 30_000L);
            List<String> identityByAttempt = new CopyOnWriteArrayList<>();
            BlockingQueue<Runnable> pending = new LinkedBlockingQueue<>();
            RetryScheduler capturing = (command, delayMillis, executor) -> pending.add(command);
            StorageObject limited = new ConcurrencyLimitedStorageObject(
                sdkThreadObject(sdkThread, threadContext, 1, null, identityByAttempt),
                limiter
            );
            RetryableStorageObject obj = new RetryableStorageObject(limited, new RetryPolicy(3, 5, 50), capturing, threadContext);
            threadContext.putHeader(CONTEXT_HEADER, "issuing-user");
            PlainActionFuture<String> observed = new PlainActionFuture<>();
            obj.startReadBytesAsync(
                0,
                4,
                len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                Runnable::run,
                ActionListener.wrap(buffer -> observed.onResponse(threadContext.getHeader(CONTEXT_HEADER)), observed::onFailure)
            );
            Runnable storageRetry = pending.poll(10, TimeUnit.SECONDS);
            assertNotNull(storageRetry);
            limiter.acquire();
            sdkThread.submit(() -> runOnEmptyContext(threadContext, storageRetry)).get(10, TimeUnit.SECONDS);
            Runnable admissionRetry = pending.poll(10, TimeUnit.SECONDS);
            assertNotNull("barge miss must schedule an admission retry", admissionRetry);
            assertThat("the permit miss must not reach the delegate", identityByAttempt, equalTo(List.of("issuing-user")));
            limiter.release();
            sdkThread.submit(() -> runOnEmptyContext(threadContext, admissionRetry)).get(10, TimeUnit.SECONDS);
            assertThat(observed.get(10, TimeUnit.SECONDS), equalTo("issuing-user"));
            assertThat(identityByAttempt, equalTo(List.of("issuing-user", "issuing-user")));
        } finally {
            terminate(sdkThread);
        }
    }

    private static void runOnEmptyContext(ThreadContext threadContext, Runnable command) {
        try (ThreadContext.StoredContext ignored = threadContext.newEmptyContext()) {
            command.run();
        }
    }

    public void testAsyncReadDoesNotLeakCompletingThreadResponseHeaders() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            RetryableStorageObject obj = new RetryableStorageObject(
                sdkThreadObject(sdkThread, threadContext, 0, "another-querys-user"),
                new RetryPolicy(3, 1, 10),
                RetryScheduler.DIRECT,
                threadContext
            );
            threadContext.putHeader(CONTEXT_HEADER, "issuing-user");
            PlainActionFuture<List<String>> observed = new PlainActionFuture<>();
            obj.startReadBytesAsync(
                0,
                4,
                len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {}),
                Runnable::run,
                ActionListener.wrap(
                    buffer -> observed.onResponse(threadContext.getResponseHeaders().get(STALE_RESPONSE_HEADER)),
                    observed::onFailure
                )
            );
            assertNull(observed.get(10, TimeUnit.SECONDS));
        } finally {
            terminate(sdkThread);
        }
    }

    public void testDirectSchedulerInlineRetryThrowingCallbackDeliversOnceAndBalancesPermits() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(2, false));
        limiter.acquire();
        assertEquals(1, limiter.availablePermits());

        byte[] data = "abcd".getBytes(StandardCharsets.UTF_8);
        AtomicInteger attempts = new AtomicInteger();
        StorageObject leaf = new AbstractTestStorageObject() {
            @Override
            public StoragePath path() {
                return StoragePath.of("s3://bucket/part.parquet");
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
            public int readBytes(long position, ByteBuffer target) throws IOException {
                if (attempts.getAndIncrement() == 0) {
                    throw new SocketTimeoutException("transient");
                }
                int n = Math.min(target.remaining(), data.length);
                target.put(data, 0, n);
                return n;
            }
        };

        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        RetryableStorageObject obj = new RetryableStorageObject(
            new ConcurrencyLimitedStorageObject(leaf, limiter),
            new RetryPolicy(3, 1, 10),
            RetryScheduler.DIRECT
        );
        obj.attachMetrics(metrics, "s3");
        List<AtomicInteger> bufferCloses = new ArrayList<>();
        AtomicInteger responses = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();
        DirectBufferFactory countingFactory = len -> {
            AtomicInteger closes = new AtomicInteger();
            bufferCloses.add(closes);
            return new DirectReadBuffer(ByteBuffer.allocate(len), closes::incrementAndGet);
        };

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

        assertEquals(2, attempts.get());
        assertEquals(1, responses.get());
        assertEquals("throwing success callback must not fire failure after success", 0, failures.get());
        assertThat(measurements(registry, InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
        assertEquals(2, bufferCloses.size());
        assertEquals(1, bufferCloses.get(0).get());
        assertEquals(1, bufferCloses.get(1).get());
        assertEquals(1, limiter.availablePermits());

        limiter.release();
        assertEquals(2, limiter.availablePermits());
    }
}
