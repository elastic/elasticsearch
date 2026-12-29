/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.orc;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.datasources.DrainSimulatingStorageObject;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.hamcrest.Matchers;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class OrcStorageObjectAdapterTests extends ESTestCase {

    private static final StorageIdentity NOOP_IDENTITY = new StorageIdentity() {};

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    public void testNullStorageObjectThrows() {
        expectThrows(
            QlIllegalArgumentException.class,
            () -> new OrcStorageObjectAdapter(null, footerByteCache, NoopCircuitBreaker.INSTANCE)
        );
    }

    public void testNullBreakerThrows() {
        StorageObject storageObject = createStorageObject(new byte[16]);
        expectThrows(QlIllegalArgumentException.class, () -> new OrcStorageObjectAdapter(storageObject, footerByteCache, null));
    }

    public void testGetFileStatusReturnsCorrectLength() throws IOException {
        byte[] data = new byte[1024];
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        FileStatus status = adapter.getFileStatus(new Path("memory://test.orc"));
        assertEquals(1024L, status.getLen());
        assertFalse(status.isDirectory());
    }

    public void testOpenReturnsReadableStream() throws IOException {
        byte[] data = new byte[] { 1, 2, 3, 4, 5 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            assertNotNull(stream);
            assertEquals(1, stream.read());
            assertEquals(2, stream.read());
        }
    }

    public void testStreamSeekForward() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            stream.seek(3);
            assertEquals(3, stream.getPos());
            assertEquals(40, stream.read());
        }
    }

    public void testStreamSeekBackward() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createRangeReadStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            stream.read();
            stream.read();
            stream.read();
            assertEquals(3, stream.getPos());
            stream.seek(1);
            assertEquals(1, stream.getPos());
            assertEquals(20, stream.read());
        }
    }

    public void testSeekBackwardAbortsToEofGetRatherThanDraining() throws IOException {
        byte[] data = new byte[128 * 1024];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) i;
        }
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject storageObject = DrainSimulatingStorageObject.create(data, tracking, StoragePath.of("s3://bucket/test.orc"));
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("s3://bucket/test.orc"))) {
            assertEquals(data[0] & 0xFF, stream.read());
            assertEquals(data[1] & 0xFF, stream.read());
            assertEquals(data[2] & 0xFF, stream.read());
            stream.seek(1);
            assertEquals(1, stream.getPos());
            assertEquals(data[1] & 0xFF, stream.read());
        }

        assertTrue("backward seek must abort the to-EOF GET, not drain it", tracking.aborted.get());
        assertThat(tracking.bytesConsumed.get(), Matchers.lessThan((long) data.length / 2));
    }

    public void testStreamSeekNegativeThrows() throws IOException {
        byte[] data = new byte[] { 1, 2, 3 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            expectThrows(IOException.class, () -> stream.seek(-1));
        }
    }

    public void testStreamSeekBeyondEndThrows() throws IOException {
        byte[] data = new byte[] { 1, 2, 3 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            expectThrows(IOException.class, () -> stream.seek(100));
        }
    }

    public void testStreamReadArray() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            byte[] buf = new byte[3];
            int read = stream.read(buf, 0, 3);
            assertEquals(3, read);
            assertEquals(10, buf[0]);
            assertEquals(20, buf[1]);
            assertEquals(30, buf[2]);
        }
    }

    public void testPositionedRead() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createRangeReadStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            byte[] buf = new byte[2];
            int read = stream.read(2, buf, 0, 2);
            assertEquals(2, read);
            assertEquals(30, buf[0]);
            assertEquals(40, buf[1]);
            // Position should not change after positioned read
            assertEquals(0, stream.getPos());
        }
    }

    public void testReadFullyPositioned() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createRangeReadStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            byte[] buf = new byte[3];
            stream.readFully(1, buf);
            assertEquals(20, buf[0]);
            assertEquals(30, buf[1]);
            assertEquals(40, buf[2]);
        }
    }

    public void testSkip() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        StorageObject storageObject = createStorageObject(data);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(storageObject, footerByteCache, NoopCircuitBreaker.INSTANCE);

        try (FSDataInputStream stream = adapter.open(new Path("memory://test.orc"))) {
            long skipped = stream.skip(2);
            assertEquals(2, skipped);
            assertEquals(2, stream.getPos());
            assertEquals(30, stream.read());
        }
    }

    private StorageObject createStorageObject(byte[] data) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() throws IOException {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public long length() throws IOException {
                return data.length;
            }

            @Override
            public Instant lastModified() throws IOException {
                return Instant.now();
            }

            @Override
            public boolean exists() throws IOException {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://test.orc");
            }
        };
    }

    /**
     * Verifies that two readFully calls for the same tail region result in only one actual
     * storage read, with the second served from FooterByteCache.
     */
    public void testTailCacheCoalescesRepeatedReadFully() throws IOException {
        byte[] data = new byte[4096];
        random().nextBytes(data);
        AtomicInteger rangeReadCount = new AtomicInteger();

        StorageObject countingStorage = createCountingRangeReadStorageObject(data, rangeReadCount);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(countingStorage, footerByteCache, NoopCircuitBreaker.INSTANCE);

        int tailLen = 512;
        long tailPos = data.length - tailLen;

        byte[] first = new byte[tailLen];
        try (FSDataInputStream stream = adapter.open(new Path("memory://cache-test.orc"))) {
            stream.readFully(tailPos, first);
        }
        assertEquals(1, rangeReadCount.get());

        byte[] second = new byte[tailLen];
        try (FSDataInputStream stream = adapter.open(new Path("memory://cache-test.orc"))) {
            stream.readFully(tailPos, second);
        }
        assertEquals("Second tail read should be served from cache", 1, rangeReadCount.get());
        assertArrayEquals(first, second);

        byte[] expected = new byte[tailLen];
        System.arraycopy(data, (int) tailPos, expected, 0, tailLen);
        assertArrayEquals(expected, first);
    }

    /**
     * Verifies that positioned reads that hit the cache still return correct bytes.
     */
    public void testPositionedReadFromTailCache() throws IOException {
        byte[] data = new byte[2048];
        random().nextBytes(data);
        AtomicInteger rangeReadCount = new AtomicInteger();

        StorageObject countingStorage = createCountingRangeReadStorageObject(data, rangeReadCount);
        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(countingStorage, footerByteCache, NoopCircuitBreaker.INSTANCE);

        int tailLen = 1024;
        long tailPos = data.length - tailLen;

        byte[] fullTail = new byte[tailLen];
        try (FSDataInputStream stream = adapter.open(new Path("memory://pos-test.orc"))) {
            stream.readFully(tailPos, fullTail);
        }
        assertEquals(1, rangeReadCount.get());

        byte[] subRange = new byte[256];
        long subPos = data.length - 256;
        try (FSDataInputStream stream = adapter.open(new Path("memory://pos-test.orc"))) {
            int read = stream.read(subPos, subRange, 0, 256);
            assertEquals(256, read);
        }
        assertEquals("Sub-range read within cached tail should not cause extra storage reads", 1, rangeReadCount.get());

        byte[] expected = new byte[256];
        System.arraycopy(data, (int) subPos, expected, 0, 256);
        assertArrayEquals(expected, subRange);
    }

    public void testOpenSeekCloseOpensNoStream() throws IOException {
        byte[] data = new byte[256];
        AtomicInteger wholeStreams = new AtomicInteger();
        AtomicInteger rangeStreams = new AtomicInteger();
        AtomicInteger asyncReads = new AtomicInteger();
        StorageObject tracking = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() throws IOException {
                wholeStreams.incrementAndGet();
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                rangeStreams.incrementAndGet();
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReads.incrementAndGet();
                return StorageObject.super.startReadBytesAsync(position, length, factory, executor, listener);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://lazy-open.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(tracking, footerByteCache, NoopCircuitBreaker.INSTANCE);
        try (FSDataInputStream stream = adapter.open(new Path("memory://lazy-open.orc"))) {
            stream.seek(128);
            assertEquals(128L, stream.getPos());
            stream.seek(32);
            assertEquals(32L, stream.getPos());
        }
        assertEquals(0, wholeStreams.get());
        assertEquals(0, rangeStreams.get());
        assertEquals(0, asyncReads.get());

        // Subsequent sequential read after seek opens lazily at the sought position.
        try (FSDataInputStream stream = adapter.open(new Path("memory://lazy-open.orc"))) {
            data[64] = 42;
            stream.seek(64);
            assertEquals(0, wholeStreams.get());
            assertEquals(0, rangeStreams.get());
            assertEquals(42, stream.read());
            assertEquals(0, wholeStreams.get());
            assertEquals(1, rangeStreams.get());
        }
    }

    public void testSyncProviderInlineReadDoesNotDeadlockSingleThreadExecutor() throws Exception {
        byte[] data = new byte[] { 5, 6, 7, 8, 9 };
        StorageObject syncOnly = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("newStream() must not be called");
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public boolean readBytesAsyncReleasesExecutor() {
                return false;
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://sync-inline.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(syncOnly, footerByteCache, NoopCircuitBreaker.INSTANCE);
        ExecutorService singleThread = Executors.newSingleThreadExecutor();
        try {
            Future<byte[]> f = singleThread.submit(() -> {
                try (FSDataInputStream stream = adapter.open(new Path("memory://sync-inline.orc"))) {
                    byte[] out = new byte[3];
                    stream.readFully(1, out);
                    return out;
                }
            });
            assertArrayEquals(new byte[] { 6, 7, 8 }, f.get(5, TimeUnit.SECONDS));
        } finally {
            singleThread.shutdownNow();
        }
    }

    public void testInterruptCancelsHandleAndReleasesBreaker() throws Exception {
        byte[] data = new byte[64];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i + 1);
        }
        AtomicLong breakerBytes = new AtomicLong();
        CircuitBreaker trackingBreaker = trackingBreaker(breakerBytes);

        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<ActionListener<DirectReadBuffer>> savedListener = new AtomicReference<>();
        AtomicReference<DirectBufferFactory> savedFactory = new AtomicReference<>();
        StorageObject hanging = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("newStream() must not be called");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("newStream(pos, len) must not be called");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                savedFactory.set(factory);
                savedListener.set(listener);
                started.countDown();
                return () -> cancelled.set(true);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://interrupt.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(hanging, footerByteCache, trackingBreaker);
        byte[] target = new byte[16];
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlag = new AtomicBoolean();
        Thread reader = new Thread(() -> {
            try (FSDataInputStream stream = adapter.open(new Path("memory://interrupt.orc"))) {
                stream.readFully(0, target);
            } catch (Throwable t) {
                thrown.set(t);
                interruptFlag.set(Thread.currentThread().isInterrupted());
            }
        });
        reader.start();
        assertTrue(started.await(5, TimeUnit.SECONDS));
        reader.interrupt();
        reader.join(5_000L);
        assertFalse(reader.isAlive());
        assertTrue("handle must be cancelled on interrupt", cancelled.get());
        assertTrue("interrupt status must be preserved", interruptFlag.get());
        assertThat(thrown.get(), Matchers.instanceOf(InterruptedIOException.class));

        // Simulate late callback after interrupt: must close buffer and must not overwrite target.
        DirectReadBuffer late = savedFactory.get().allocateWritableWindow(16);
        late.buffer().put(data, 0, 16).flip();
        savedListener.get().onResponse(late);
        assertEquals("breaker bytes must return to 0 after late response", 0L, breakerBytes.get());
        assertArrayEquals("late callback must not write into cancelled target buffer", new byte[16], target);
    }

    public void testColdFooterInterruptPropagatesWithoutSecondRead() throws Exception {
        byte[] data = new byte[64];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i + 1);
        }
        int tailLen = 16;
        int tailPos = data.length - tailLen;
        AtomicLong breakerBytes = new AtomicLong();
        CircuitBreaker trackingBreaker = trackingBreaker(breakerBytes);

        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<ActionListener<DirectReadBuffer>> savedListener = new AtomicReference<>();
        AtomicReference<DirectBufferFactory> savedFactory = new AtomicReference<>();
        StorageObject versioned = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("newStream() must not be called");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("newStream(pos, len) must not be called");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                int attempt = attempts.incrementAndGet();
                if (attempt == 1) {
                    savedFactory.set(factory);
                    savedListener.set(listener);
                    started.countDown();
                    return () -> cancelled.set(true);
                }
                // Simulate an inline retry completion succeeding if the adapter erroneously falls through.
                try {
                    DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
                    drb.buffer().put(data, (int) position, (int) length).flip();
                    listener.onResponse(drb);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
                return () -> {};
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://cold-footer-interrupt.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(versioned, footerByteCache, trackingBreaker);
        byte[] target = new byte[tailLen];
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlag = new AtomicBoolean();
        Thread reader = new Thread(() -> {
            try (FSDataInputStream stream = adapter.open(new Path("memory://cold-footer-interrupt.orc"))) {
                stream.readFully(tailPos, target);
            } catch (Throwable t) {
                thrown.set(t);
                interruptFlag.set(Thread.currentThread().isInterrupted());
            }
        });
        reader.start();
        assertTrue(started.await(5, TimeUnit.SECONDS));
        reader.interrupt();
        reader.join(5_000L);
        assertFalse(reader.isAlive());
        assertEquals("interrupted cold footer read must not start a second GET", 1, attempts.get());
        assertTrue("handle must be cancelled on interrupt", cancelled.get());
        assertTrue("interrupt status must be preserved", interruptFlag.get());
        assertThat(thrown.get(), Matchers.instanceOf(InterruptedIOException.class));

        DirectReadBuffer late = savedFactory.get().allocateWritableWindow(tailLen);
        late.buffer().put(data, tailPos, tailLen).flip();
        savedListener.get().onResponse(late);
        assertEquals("breaker bytes must return to 0 after late response", 0L, breakerBytes.get());
        assertArrayEquals("late callback must not write into cancelled target buffer", new byte[tailLen], target);
    }

    public void testColdFooterCancellationPropagatesWithoutSecondRead() throws Exception {
        byte[] data = new byte[64];
        int tailLen = 16;
        int tailPos = data.length - tailLen;

        for (Exception cancellation : new Exception[] { new TaskCancelledException("cancelled"), new CancellationException("cancelled") }) {
            AtomicInteger attempts = new AtomicInteger();
            StorageObject versioned = new StorageObject() {
                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                @Override
                public String version() {
                    return "v-" + cancellation.getClass().getSimpleName();
                }

                @Override
                public StorageIdentity storageIdentity() {
                    return NOOP_IDENTITY;
                }

                @Override
                public InputStream newStream() {
                    throw new AssertionError("newStream() must not be called");
                }

                @Override
                public InputStream newStream(long position, long length) {
                    throw new AssertionError("newStream(pos, len) must not be called");
                }

                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    if (attempts.incrementAndGet() == 1) {
                        listener.onFailure(cancellation);
                        return () -> {};
                    }
                    try {
                        DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
                        drb.buffer().put(data, (int) position, (int) length).flip();
                        listener.onResponse(drb);
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                    return () -> {};
                }

                @Override
                public long length() {
                    return data.length;
                }

                @Override
                public Instant lastModified() {
                    return Instant.now();
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("memory://cold-footer-cancel-" + cancellation.getClass().getSimpleName() + ".orc");
                }
            };

            OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(versioned, footerByteCache, NoopCircuitBreaker.INSTANCE);
            try (FSDataInputStream stream = adapter.open(new Path(versioned.path().toString()))) {
                Exception thrown = expectThrows(cancellation.getClass(), () -> stream.readFully(tailPos, new byte[tailLen]));
                if (cancellation instanceof TaskCancelledException) {
                    assertSame(cancellation, thrown);
                }
            }
            assertEquals("cancelled cold footer read must not start a second GET", 1, attempts.get());
        }
    }

    public void testZeroLengthEofAndShortReadSemantics() throws IOException {
        byte[] data = new byte[] { 10, 20, 30, 40, 50 };
        AtomicInteger asyncReads = new AtomicInteger();
        AtomicLong breakerBytes = new AtomicLong();
        CircuitBreaker trackingBreaker = trackingBreaker(breakerBytes);
        StorageObject shortReading = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("newStream() must not be called");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("newStream(pos, len) must not be called");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReads.incrementAndGet();
                try {
                    // Return at most 2 bytes per call to exercise short reads and readFully looping.
                    int n = (int) Math.min(2L, Math.min(length, Math.max(0L, data.length - position)));
                    DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
                    drb.buffer().put(data, (int) position, n).flip();
                    listener.onResponse(drb);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
                return () -> {};
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://short-read.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(shortReading, footerByteCache, trackingBreaker);
        try (FSDataInputStream stream = adapter.open(new Path("memory://short-read.orc"))) {
            byte[] buf = new byte[5];
            assertEquals(0, stream.read(0, buf, 0, 0));
            stream.readFully(0, buf, 0, 0);
            assertEquals(-1, stream.read(5, buf, 0, 3));
            assertEquals(-1, stream.read(10, buf, 0, 3));
            expectThrows(EOFException.class, () -> stream.readFully(3, buf, 0, 4));
            assertEquals("zero-length and past-EOF reads must issue no I/O", 0, asyncReads.get());

            assertEquals(2, stream.read(1, buf, 0, 4));
            assertEquals(20, buf[0]);
            assertEquals(30, buf[1]);
            assertEquals(0L, breakerBytes.get());

            stream.readFully(0, buf, 0, 5);
            assertArrayEquals(data, buf);
            assertEquals(0L, breakerBytes.get());
        }
    }

    public void testBreakerReleasedOnAsyncFailure() throws IOException {
        byte[] data = new byte[64];
        AtomicLong breakerBytes = new AtomicLong();
        CircuitBreaker trackingBreaker = trackingBreaker(breakerBytes);
        StorageObject failing = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() {
                throw new AssertionError("newStream() must not be called");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("newStream(pos, len) must not be called");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                try {
                    DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
                    drb.close();
                } catch (IOException e) {
                    listener.onFailure(e);
                    return () -> {};
                }
                listener.onFailure(new IOException("boom"));
                return () -> {};
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://fail.orc");
            }
        };

        OrcStorageObjectAdapter adapter = new OrcStorageObjectAdapter(failing, footerByteCache, trackingBreaker);
        try (FSDataInputStream stream = adapter.open(new Path("memory://fail.orc"))) {
            IOException ex = expectThrows(IOException.class, () -> stream.readFully(0, new byte[16]));
            assertEquals("boom", ex.getMessage());
            assertEquals(0L, breakerBytes.get());
        }
    }

    private static CircuitBreaker trackingBreaker(AtomicLong breakerBytes) {
        return new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                breakerBytes.addAndGet(bytes);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                breakerBytes.addAndGet(bytes);
            }
        };
    }

    private StorageObject createRangeReadStorageObject(byte[] data) {
        return createCountingRangeReadStorageObject(data, new AtomicInteger());
    }

    public void testCloseCancelsInFlightPositionalReadAndSuppressesLateCopy() throws Exception {
        byte[] data = new byte[] { 10, 20, 30, 40, 50, 60, 70, 80 };
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean bufferClosed = new AtomicBoolean();
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<ActionListener<DirectReadBuffer>> pending = new AtomicReference<>();

        StorageObject obj = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("positional read must not open a stream");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                pending.set(listener);
                started.countDown();
                return () -> cancelled.set(true);
            }

            @Override
            public long length() {
                return data.length;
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
                return StoragePath.of("memory://close-cancel.orc");
            }
        };

        OrcStorageObjectAdapter.StorageObjectInputStream in = new OrcStorageObjectAdapter.StorageObjectInputStream(
            obj,
            footerByteCache,
            NoopCircuitBreaker.INSTANCE
        );
        byte[] target = new byte[4];
        AtomicReference<Throwable> readerError = new AtomicReference<>();
        CountDownLatch readerDone = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            try {
                in.readFully(0, target, 0, 4);
            } catch (Throwable t) {
                readerError.set(t);
            } finally {
                readerDone.countDown();
            }
        });
        reader.start();
        assertTrue(started.await(5, TimeUnit.SECONDS));

        in.close();
        assertTrue("close() must unblock in-flight positional read", readerDone.await(5, TimeUnit.SECONDS));
        assertTrue("close() must cancel in-flight handle", cancelled.get());
        assertThat(readerError.get(), Matchers.instanceOf(IOException.class));

        // Deliver a late response after close; target must remain untouched and buffer must be closed.
        DirectReadBuffer late = new DirectReadBuffer(ByteBuffer.wrap(new byte[] { 1, 2, 3, 4 }), () -> bufferClosed.set(true));
        pending.get().onResponse(late);
        assertArrayEquals(new byte[4], target);
        assertTrue("late response buffer must still be closed", bufferClosed.get());
    }

    public void testReadsAndReopenAfterCloseFail() throws Exception {
        byte[] data = new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 };
        AtomicInteger streamOpens = new AtomicInteger();
        StorageObject obj = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream(long position, long length) {
                streamOpens.incrementAndGet();
                return new ByteArrayInputStream(data, (int) position, (int) length);
            }

            @Override
            public long length() {
                return data.length;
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
                return StoragePath.of("memory://closed.orc");
            }
        };
        OrcStorageObjectAdapter.StorageObjectInputStream in = new OrcStorageObjectAdapter.StorageObjectInputStream(
            obj,
            footerByteCache,
            NoopCircuitBreaker.INSTANCE
        );
        in.close();

        byte[] buf = new byte[4];
        expectThrows(IOException.class, () -> in.seek(2));
        expectThrows(IOException.class, in::read);
        expectThrows(IOException.class, () -> in.read(0, buf, 0, 4));
        expectThrows(IOException.class, () -> in.readFully(0, buf, 0, 4));
        assertEquals("closed stream must never lazily open a backing stream", 0, streamOpens.get());
    }

    public void testBufferReleasedBeforeCompletionAndCloseErrorDoesNotEscape() throws Exception {
        // One-buffer breaker limit: if completion ran before drb.close(), the next allocation would trip the breaker.
        int bufSize = 4;
        long oneBufferCharge = HeapFootprint.byteArrayBytes(bufSize);
        AtomicLong used = new AtomicLong();
        CircuitBreaker oneBufferBreaker = new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                long next = used.addAndGet(bytes);
                if (next > oneBufferCharge) {
                    used.addAndGet(-bytes);
                    throw new CircuitBreakingException(
                        "exceeded 1-buffer limit",
                        next,
                        oneBufferCharge,
                        CircuitBreaker.Durability.TRANSIENT
                    );
                }
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                used.addAndGet(bytes);
            }
        };
        AtomicInteger closeCount = new AtomicInteger();
        AtomicBoolean throwOnClose = new AtomicBoolean();
        AtomicInteger providerCatchCount = new AtomicInteger();

        StorageObject obj = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("must not open stream");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                final DirectReadBuffer allocated;
                try {
                    allocated = factory.allocateWritableWindow((int) length);
                } catch (IOException e) {
                    listener.onFailure(e);
                    return () -> {};
                }
                allocated.buffer().put(new byte[] { 1, 2, 3, 4 });
                allocated.buffer().flip();
                DirectReadBuffer tracked = new DirectReadBuffer(allocated.buffer(), () -> {
                    closeCount.incrementAndGet();
                    allocated.close();
                    if (throwOnClose.get()) {
                        throw new IllegalStateException("close boom");
                    }
                });
                try {
                    listener.onResponse(tracked);
                } catch (Throwable t) {
                    providerCatchCount.incrementAndGet();
                    tracked.close();
                }
                return () -> {};
            }

            @Override
            public long length() {
                return 8;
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
                return StoragePath.of("memory://release-order.orc");
            }
        };

        try (
            OrcStorageObjectAdapter.StorageObjectInputStream in = new OrcStorageObjectAdapter.StorageObjectInputStream(
                obj,
                footerByteCache,
                oneBufferBreaker
            )
        ) {
            byte[] buf = new byte[bufSize];
            assertEquals(bufSize, in.read(0, buf, 0, bufSize));
            assertEquals(0L, used.get());
            assertEquals(1, closeCount.get());
            assertEquals(bufSize, in.read(4, buf, 0, bufSize));
            assertEquals(0L, used.get());
            assertEquals(2, closeCount.get());
            assertEquals(0, providerCatchCount.get());

            throwOnClose.set(true);
            IllegalStateException err = expectThrows(IllegalStateException.class, () -> in.read(0, buf, 0, bufSize));
            assertEquals("close boom", err.getMessage());
            assertEquals("close error must not escape onResponse and trigger provider double-close", 0, providerCatchCount.get());
            assertEquals(0L, used.get());
        }
    }

    public void testCloseProgressesWhileLazyOpenBlocksAndClosesLateStream() throws Exception {
        CountDownLatch openEntered = new CountDownLatch(1);
        CountDownLatch allowOpenReturn = new CountDownLatch(1);
        CountDownLatch asyncReadStarted = new CountDownLatch(1);
        AtomicBoolean asyncCancelled = new AtomicBoolean(false);
        AtomicBoolean lateStreamClosed = new AtomicBoolean(false);
        AtomicBoolean lateStreamInstalledAndRead = new AtomicBoolean(false);

        StorageObject obj = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() throws IOException {
                return newStream(0, length());
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                openEntered.countDown();
                try {
                    if (allowOpenReturn.await(10, TimeUnit.SECONDS) == false) {
                        throw new IOException("Timed out waiting to release blocked open");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting to release blocked open", e);
                }
                return new ByteArrayInputStream(new byte[] { 1, 2, 3, 4 }) {
                    @Override
                    public int read() {
                        lateStreamInstalledAndRead.set(true);
                        return super.read();
                    }

                    @Override
                    public void close() throws IOException {
                        lateStreamClosed.set(true);
                        super.close();
                    }
                };
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReadStarted.countDown();
                return () -> asyncCancelled.set(true);
            }

            @Override
            public long length() {
                return 4;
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
                return StoragePath.of("memory://blocked-open.orc");
            }
        };

        OrcStorageObjectAdapter.StorageObjectInputStream in = new OrcStorageObjectAdapter.StorageObjectInputStream(
            obj,
            footerByteCache,
            NoopCircuitBreaker.INSTANCE
        );
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Future<Exception> asyncReadFuture = executor.submit(() -> {
                try {
                    in.read(0, new byte[4], 0, 4);
                    return null;
                } catch (Exception e) {
                    return e;
                }
            });
            assertTrue("positional async read should start", asyncReadStarted.await(5, TimeUnit.SECONDS));

            Future<Exception> openReadFuture = executor.submit(() -> {
                try {
                    in.read();
                    return null;
                } catch (Exception e) {
                    return e;
                }
            });
            assertTrue("lazy newStream should be entered", openEntered.await(5, TimeUnit.SECONDS));

            // close() must finish immediately while newStream() is still blocked on allowOpenReturn,
            // and must cancel the in-flight positional async read right away.
            Future<Void> closeFuture = executor.submit(() -> {
                in.close();
                return null;
            });
            closeFuture.get(5, TimeUnit.SECONDS);
            assertTrue("close must cancel in-flight async read even while lazy open blocks", asyncCancelled.get());
            Exception asyncErr = asyncReadFuture.get(5, TimeUnit.SECONDS);
            assertNotNull("in-flight async read must fail on close", asyncErr);

            // Release the blocked open: the late stream must be closed and never installed or read.
            allowOpenReturn.countDown();
            Exception openErr = openReadFuture.get(5, TimeUnit.SECONDS);
            assertNotNull("lazy open completing after close must fail", openErr);
            assertTrue(openErr instanceof IOException);
            assertTrue("late stream returned after close must be closed", lateStreamClosed.get());
            assertFalse("late stream must not be read after close", lateStreamInstalledAndRead.get());
        } finally {
            allowOpenReturn.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private StorageObject createCountingRangeReadStorageObject(byte[] data, AtomicInteger rangeReadCount) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() throws IOException {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                rangeReadCount.incrementAndGet();
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                rangeReadCount.incrementAndGet();
                try {
                    int pos = (int) position;
                    int len = (int) Math.min(length, data.length - position);
                    DirectReadBuffer drb = factory.allocateWritableWindow((int) length);
                    if (len > 0) {
                        drb.buffer().put(data, pos, len);
                    }
                    drb.buffer().flip();
                    listener.onResponse(drb);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
                return () -> {};
            }

            @Override
            public long length() throws IOException {
                return data.length;
            }

            @Override
            public Instant lastModified() throws IOException {
                return Instant.now();
            }

            @Override
            public boolean exists() throws IOException {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://test.orc");
            }
        };
    }
}
