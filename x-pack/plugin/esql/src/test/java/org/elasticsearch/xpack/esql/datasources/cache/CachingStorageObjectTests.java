/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class CachingStorageObjectTests extends ESTestCase {

    private static final DirectBufferFactory HEAP_FACTORY = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});

    private static byte[] readAsync(StorageObject obj, long position, int length, Executor executor) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<byte[]> out = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        obj.readBytesAsync(position, length, HEAP_FACTORY, executor, ActionListener.wrap(buf -> {
            try {
                ByteBuffer bb = buf.buffer();
                byte[] bytes = new byte[bb.remaining()];
                bb.get(bytes);
                out.set(bytes);
            } finally {
                buf.close();
                latch.countDown();
            }
        }, e -> {
            failure.set(e);
            latch.countDown();
        }));
        assertTrue("async read timed out", latch.await(5, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw failure.get();
        }
        return out.get();
    }

    private static DiskSlabByteCache newAlwaysAdmitCache(Path dir, long maxEntry) throws IOException {
        return new DiskSlabByteCache(
            dir,
            new DiskSlabByteCache.Layout(64 * 1024, 2, 64 * 1024, 2, 4096, 1024),
            maxEntry,
            512 * 1024,
            1024,
            DiskSlabByteCache.DataAdmission.ALWAYS,
            16,
            32L * 1024L * 1024L,
            TimeUnit.SECONDS.toNanos(5),
            System::nanoTime,
            Files::deleteIfExists,
            path -> FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
            )
        );
    }

    public void testHitSkipsUnderlyingStorageObjectAndPreservesBytes() throws Exception {
        Path dir = createTempDir("caching-obj-hit");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/data.parquet", content, "etag-1", content.length, 0L);

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);

            byte[] first = readAsync(cached, 512, 1024, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 512, 1536), first);
            assertEquals(1, delegate.reads.get());
            cache.awaitPendingWritesForTests(5000);
            assertEquals(1L, cache.writes());

            byte[] second = readAsync(cached, 512, 1024, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 512, 1536), second);
            assertEquals(1, delegate.reads.get());
            assertEquals(1L, cache.hits());
        }
    }

    public void testVersionNullFileSchemeAndOversizedBypass() throws Exception {
        Path dir = createTempDir("caching-obj-bypass");
        byte[] content = randomByteArrayOfLength(8192);
        StorageIdentity id = StorageIdentity.unique();
        int maxEntry = 1024;

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, maxEntry)) {
            // version == null
            FakeStorageObject unversioned = new FakeStorageObject(id, "s3://bucket/no-ver.parquet", content, null, content.length, 0L);
            readAsync(new CachingStorageObject(unversioned, cache), 0, 512, Runnable::run);

            // file:// scheme
            FakeStorageObject localFile = new FakeStorageObject(id, "file:///tmp/local.parquet", content, "v1", content.length, 0L);
            readAsync(new CachingStorageObject(localFile, cache), 0, 512, Runnable::run);

            // length > maxEntryBytes
            FakeStorageObject bigRead = new FakeStorageObject(id, "s3://bucket/big.parquet", content, "v1", content.length, 0L);
            readAsync(new CachingStorageObject(bigRead, cache), 0, 2048, Runnable::run);

            // unknown length (<= 0)
            FakeStorageObject unknownLen = new FakeStorageObject(id, "s3://bucket/unknown.parquet", content, "v1", READ_TO_END_LEN, 0L);
            readAsync(new CachingStorageObject(unknownLen, cache), 0, 512, Runnable::run);

            cache.awaitPendingWritesForTests(5000);
            assertEquals(0L, cache.hits());
            assertEquals(0L, cache.misses());
            assertEquals(0L, cache.writes());
        }
    }

    private static final long READ_TO_END_LEN = StorageObject.READ_TO_END;

    public void testStorageIdentityIsolation() throws Exception {
        Path dir = createTempDir("caching-obj-id");
        byte[] dataA = randomByteArrayOfLength(1024);
        byte[] dataB = randomByteArrayOfLength(1024);
        dataB[0] = (byte) (dataA[0] ^ 0xFF);
        StorageIdentity idA = StorageIdentity.unique();
        StorageIdentity idB = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            FakeStorageObject objA = new FakeStorageObject(idA, "s3://bucket/shared.parquet", dataA, "v1", dataA.length, 0L);
            FakeStorageObject objB = new FakeStorageObject(idB, "s3://bucket/shared.parquet", dataB, "v1", dataB.length, 0L);

            assertArrayEquals(dataA, readAsync(new CachingStorageObject(objA, cache), 0, 1024, Runnable::run));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(dataB, readAsync(new CachingStorageObject(objB, cache), 0, 1024, Runnable::run));
            assertEquals(1, objA.reads.get());
            assertEquals(1, objB.reads.get());
            assertEquals(0L, cache.hits());
        }
    }

    public void testRangeViewCoordinateParity() throws Exception {
        Path dir = createTempDir("caching-obj-range");
        byte[] full = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            // Read absolute range [1024, 2048) via full-object view.
            FakeStorageObject fullObj = new FakeStorageObject(id, "s3://bucket/file.parquet", full, "etag-r", full.length, 0L);
            byte[] fromFull = readAsync(new CachingStorageObject(fullObj, cache), 1024, 1024, Runnable::run);
            cache.awaitPendingWritesForTests(5000);

            // Read same absolute range via a range view starting at offset 1024 (relative position 0).
            FakeStorageObject rangeView = new FakeStorageObject(id, "s3://bucket/file.parquet", full, "etag-r", full.length, 1024L);
            byte[] fromRange = readAsync(new CachingStorageObject(rangeView, cache), 0, 1024, Runnable::run);

            assertArrayEquals(fromFull, fromRange);
            assertEquals(1, fullObj.reads.get());
            assertEquals(0, rangeView.reads.get());
            assertEquals(1L, cache.hits());
        }
    }

    public void testHitDispatchesPreadOntoDedicatedDiskExecutor() throws Exception {
        Path dir = createTempDir("caching-obj-exec");
        byte[] content = randomByteArrayOfLength(2048);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/exec.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);

            readAsync(cached, 0, 1024, Runnable::run);
            cache.awaitPendingWritesForTests(5000);

            String callerThread = Thread.currentThread().getName();
            AtomicReference<String> callbackThread = new AtomicReference<>();
            CountDownLatch latch = new CountDownLatch(1);
            // Even when the caller passes Runnable::run (like ColumnChunkPrefetcher), hit pread must run off-thread.
            cached.readBytesAsync(0, 1024, HEAP_FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                callbackThread.set(Thread.currentThread().getName());
                buf.close();
                latch.countDown();
            }, e -> latch.countDown()));
            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertNotNull(callbackThread.get());
            assertTrue(
                "expected dedicated disk reader thread, got [" + callbackThread.get() + "]",
                callbackThread.get().startsWith("esql-disk-cache-reader-")
            );
            assertNotEquals(callerThread, callbackThread.get());
        }
    }

    public void testCorruptHitThrowingFallbackInvokesListenerOnFailureAndReleasesBuffer() throws Exception {
        Path dir = createTempDir("caching-obj-fallback-err");
        byte[] content = randomByteArrayOfLength(2048);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/throw.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);

            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(cached, 0, 1024, Runnable::run));
            cache.awaitPendingWritesForTests(5000);

            Path slab0 = cache.slabPathForTests(0);
            assertNotNull(slab0);
            try (FileChannel ch = FileChannel.open(slab0, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, 64);
                one.flip();
                one.put(0, (byte) (one.get(0) ^ 0xFF));
                ch.write(one, 64);
            }

            delegate.throwOnAsyncRead.set(new IllegalStateException("fallback boom"));
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Exception> failure = new AtomicReference<>();
            cached.readBytesAsync(0, 1024, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                latch.countDown();
            }, e -> {
                failure.set(e);
                latch.countDown();
            }));

            assertTrue("listener must not be stranded when fallback throws", latch.await(5, TimeUnit.SECONDS));
            assertNotNull(failure.get());
            assertEquals("fallback boom", failure.get().getMessage());
            assertEquals("allocated DirectReadBuffer must be released before fallback", 0, openBuffers.get());
        }
    }

    public void testQueuedHitAbortedOnCloseWithoutLeakingBufferOrLease() throws Exception {
        Path dir = createTempDir("caching-obj-close-abort");
        byte[] content = randomByteArrayOfLength(2048);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };

        DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024);
        try {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/abort.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);

            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(cached, 0, 1024, Runnable::run));
            cache.awaitPendingWritesForTests(5000);

            int threads = cache.readThreadsForTests();
            CountDownLatch entered = new CountDownLatch(threads);
            CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < threads; i++) {
                cache.submitRead(new DiskSlabByteCache.ReadTask() {
                    @Override
                    public void run() {
                        entered.countDown();
                        try {
                            release.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }

                    @Override
                    public void abort() {}
                });
            }
            assertTrue("expected all disk-read workers to be occupied", entered.await(5, TimeUnit.SECONDS));

            // Queue a hit behind the saturated workers; it must sit in the executor queue without allocating a buffer yet.
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Exception> failure = new AtomicReference<>();
            cached.readBytesAsync(0, 1024, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                done.countDown();
            }, e -> {
                failure.set(e);
                done.countDown();
            }));
            assertEquals("buffer must not be allocated before worker starts", 0, openBuffers.get());

            // Closing the cache interrupts workers and aborts queued ReadTasks so listeners always complete.
            cache.close();
            release.countDown();

            assertTrue("queued hit listener must complete on close", done.await(5, TimeUnit.SECONDS));
            assertNotNull("queued hit must fail cleanly on close", failure.get());
            assertEquals("DirectReadBuffer must not leak", 0, openBuffers.get());
            assertEquals("physical slabs must all be deleted on close", 0, cache.physicalSlabCount());
        } finally {
            cache.close();
        }
    }

    public void testCrcCorruptionFailsOpenToUnderlyingStorage() throws Exception {
        Path dir = createTempDir("caching-obj-corrupt");
        byte[] content = randomByteArrayOfLength(2048);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/corrupt.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);

            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(cached, 0, 1024, Runnable::run));
            cache.awaitPendingWritesForTests(5000);
            assertEquals(1, delegate.reads.get());

            Path slab0 = cache.slabPathForTests(0);
            assertNotNull(slab0);
            try (FileChannel ch = FileChannel.open(slab0, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, 64);
                one.flip();
                one.put(0, (byte) (one.get(0) ^ 0xFF));
                ch.write(one, 64);
            }

            // Fails open and returns exact uncorrupted bytes from underlying storage without double-counting misses.
            DiskCacheStats beforeCorrupt = cached.diskCacheStats();
            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(cached, 0, 1024, Runnable::run));
            assertEquals(2, delegate.reads.get());
            assertEquals(1L, cache.corruptOrIoErrors());
            DiskCacheStats afterCorrupt = cached.diskCacheStats();
            assertEquals(beforeCorrupt.dataMisses() + 1L, afterCorrupt.dataMisses());
            assertEquals(beforeCorrupt.dataHits(), afterCorrupt.dataHits());
            assertEquals(beforeCorrupt.dataBytesFromSource() + 1024L, afterCorrupt.dataBytesFromSource());
        }
    }

    public void testFooterByteCacheZeroHeapAdmissionWithDiskSlabByteCache() throws Exception {
        Path dir = createTempDir("caching-footer-zero-heap");
        Settings settings = Settings.builder().put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "1mb").build();
        try (DiskSlabByteCache diskCache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            FooterByteCache footerCache = FooterByteCache.fromSettings(settings, diskCache);
            assertFalse(footerCache.activeStore().isHeapBacked());
            assertEquals(0L, footerCache.maxWeightBytes());
            assertEquals(0L, footerCache.weightBytes());

            FooterByteCache.Key key = new FooterByteCache.Key(StorageIdentity.unique(), "s3://bucket/a.parquet", 4096L, "v1");
            byte[] payload = randomByteArrayOfLength(512);
            byte[] loaded = footerCache.getOrLoad(key, k -> payload);
            assertArrayEquals(payload, loaded);
            assertEquals(0L, footerCache.weightBytes());
            assertEquals(0, footerCache.entryCountForTests());

            diskCache.awaitPendingWritesForTests(5000);
            assertArrayEquals(payload, footerCache.get(key));
            assertEquals(0L, footerCache.weightBytes());
            assertEquals(0, footerCache.entryCountForTests());
        }
    }

    /**
     * P2 (#171435): buffer allocation on the disk reader thread must run under the issuing
     * {@link StorageIoAffinity.Scope}, and closing the buffer under a different scope must still
     * release from the issuing lease.
     */
    public void testAffinityPreservedAcrossWorkerAllocationAndCrossScopeClose() throws Exception {
        Path dir = createTempDir("caching-affinity");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/aff.parquet", content, "v1", content.length, 0);
        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            CachingStorageObject cached = new CachingStorageObject(delegate, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 512), readAsync(cached, 0, 512, Runnable::run));
            cache.awaitPendingWritesForTests(5000);

            RowGroupIo leaseA = new RowGroupIo();
            RowGroupIo leaseB = new RowGroupIo();
            AtomicReference<RowGroupIo> seenOnAlloc = new AtomicReference<>();
            AtomicReference<DirectReadBuffer> capturedBuf = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Exception> failure = new AtomicReference<>();
            DirectBufferFactory factory = len -> {
                StorageIoAffinity.Scope scope = StorageIoAffinity.current();
                RowGroupIo owner = scope == null ? null : scope.lease();
                seenOnAlloc.set(owner);
                if (owner != null) {
                    owner.addUntracked(len);
                }
                return new DirectReadBuffer(ByteBuffer.allocate(len), () -> {
                    if (owner != null) {
                        owner.releaseUntracked(len);
                    }
                });
            };
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(leaseA, true)) {
                cached.startReadBytesAsync(0, 512, factory, Runnable::run, ActionListener.wrap(buf -> {
                    capturedBuf.set(buf);
                    done.countDown();
                }, e -> {
                    failure.set(e);
                    done.countDown();
                }));
            }
            assertTrue(done.await(5, TimeUnit.SECONDS));
            assertNull(failure.get());
            assertSame(leaseA, seenOnAlloc.get());
            assertEquals(512L, leaseA.untracked());
            assertEquals(0L, leaseB.untracked());

            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(leaseB, true)) {
                capturedBuf.get().close();
            }
            assertEquals(0L, leaseA.untracked());
            assertEquals(0L, leaseB.untracked());
        }
    }

    /**
     * P2 (#171435): hit callback, abort on close, and miss/corrupt fallback initiated from the
     * disk reader thread must all run with the issuing {@link ThreadContext}, cancellation signal,
     * planning I/O tracker, and row-group affinity restored.
     */
    public void testContextRestoredForHitCallbackAbortAndFallback() throws Exception {
        Path dir = createTempDir("caching-context");
        byte[] content = randomByteArrayOfLength(2048);
        StorageIdentity id = StorageIdentity.unique();
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExternalPlanningIo io = new ExternalPlanningIo();
        RowGroupIo lease = new RowGroupIo();
        Releasable cancelHook = () -> {};
        CacheInsertionObserver observer = new CacheInsertionObserver() {
            @Override
            public void onListingInserted() {}

            @Override
            public void onSchemaInserted() {}

            @Override
            public void onFooterBytesInserted() {}

            @Override
            public void onParsedFooterInserted() {}
        };
        AtomicReference<String> seenHeader = new AtomicReference<>();
        AtomicReference<ExternalPlanningIo> seenIo = new AtomicReference<>();
        AtomicReference<RowGroupIo> seenLease = new AtomicReference<>();
        AtomicReference<Boolean> seenCancel = new AtomicReference<>();
        AtomicReference<Boolean> seenHook = new AtomicReference<>();
        AtomicReference<CacheInsertionObserver> seenObserver = new AtomicReference<>();
        FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/ctx.parquet", content, "v1", content.length, 0) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                seenHeader.set(threadContext.getHeader("x-query-id"));
                seenIo.set(ExternalPlanningIo.current());
                StorageIoAffinity.Scope scope = StorageIoAffinity.current();
                seenLease.set(scope == null ? null : scope.lease());
                seenCancel.set(StorageRetryCancellation.current() != null);
                List<Releasable> hooks = StorageRetryCancellation.currentCancelHooks();
                seenHook.set(hooks != null && hooks.contains(cancelHook));
                seenObserver.set(CacheInsertionObserver.current());
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, threadContext);
            // Warm cache entry
            assertArrayEquals(Arrays.copyOfRange(content, 0, 512), readAsync(cached, 0, 512, Runnable::run));
            cache.awaitPendingWritesForTests(5000);

            // (1) Hit callback sees issuing context
            CountDownLatch hitLatch = new CountDownLatch(1);
            AtomicReference<Exception> hitFailure = new AtomicReference<>();
            try (
                ThreadContext.StoredContext ignoredTc = threadContext.stashContext();
                Releasable ignoredIo = ExternalPlanningIo.activate(io);
                StorageIoAffinity.Scope ignoredAff = StorageIoAffinity.open(lease, true);
                Releasable ignoredObs = CacheInsertionObserver.activate(observer)
            ) {
                threadContext.putHeader("x-query-id", "q-hit");
                StorageRetryCancellation.runWithCancellation(
                    () -> false,
                    () -> StorageRetryCancellation.callWithCancelHooks(List.of(cancelHook), () -> {
                        cached.startReadBytesAsync(0, 512, HEAP_FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                            try {
                                seenHeader.set(threadContext.getHeader("x-query-id"));
                                seenIo.set(ExternalPlanningIo.current());
                                StorageIoAffinity.Scope s = StorageIoAffinity.current();
                                seenLease.set(s == null ? null : s.lease());
                                seenCancel.set(StorageRetryCancellation.current() != null);
                                List<Releasable> hooks = StorageRetryCancellation.currentCancelHooks();
                                seenHook.set(hooks != null && hooks.contains(cancelHook));
                                seenObserver.set(CacheInsertionObserver.current());
                            } finally {
                                buf.close();
                                hitLatch.countDown();
                            }
                        }, e -> {
                            hitFailure.set(e);
                            hitLatch.countDown();
                        }));
                        return null;
                    })
                );
            }
            assertTrue(hitLatch.await(5, TimeUnit.SECONDS));
            assertNull(hitFailure.get());
            assertEquals("q-hit", seenHeader.get());
            assertSame(io, seenIo.get());
            assertSame(lease, seenLease.get());
            assertEquals(Boolean.TRUE, seenCancel.get());
            assertEquals(Boolean.TRUE, seenHook.get());
            assertSame(observer, seenObserver.get());

            // (2) Corrupt slab -> fallback initiation sees issuing context
            try (FileChannel ch = FileChannel.open(dir.resolve("data-slab-0.bin"), StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, 32);
                one.flip();
                one.put(0, (byte) (one.get(0) ^ 0xFF));
                ch.write(one, 32);
            }
            seenHeader.set(null);
            seenIo.set(null);
            seenLease.set(null);
            seenCancel.set(null);
            seenHook.set(null);
            seenObserver.set(null);
            CountDownLatch fbLatch = new CountDownLatch(1);
            try (
                ThreadContext.StoredContext ignoredTc = threadContext.stashContext();
                Releasable ignoredIo = ExternalPlanningIo.activate(io);
                StorageIoAffinity.Scope ignoredAff = StorageIoAffinity.open(lease, true);
                Releasable ignoredObs = CacheInsertionObserver.activate(observer)
            ) {
                threadContext.putHeader("x-query-id", "q-fallback");
                StorageRetryCancellation.runWithCancellation(
                    () -> false,
                    () -> StorageRetryCancellation.callWithCancelHooks(List.of(cancelHook), () -> {
                        cached.startReadBytesAsync(0, 512, HEAP_FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                            buf.close();
                            fbLatch.countDown();
                        }, e -> fbLatch.countDown()));
                        return null;
                    })
                );
            }
            assertTrue(fbLatch.await(5, TimeUnit.SECONDS));
            assertEquals("q-fallback", seenHeader.get());
            assertSame(io, seenIo.get());
            assertSame(lease, seenLease.get());
            assertEquals(Boolean.TRUE, seenCancel.get());
            assertEquals(Boolean.TRUE, seenHook.get());
            assertSame(observer, seenObserver.get());

            // (3) Abort on close sees issuing context
            assertArrayEquals(Arrays.copyOfRange(content, 512, 1024), readAsync(cached, 512, 512, Runnable::run));
            cache.awaitPendingWritesForTests(5000);
            int readers = cache.readThreadsForTests();
            CountDownLatch blocked = new CountDownLatch(readers);
            CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < readers; i++) {
                cache.submitRead(new DiskSlabByteCache.ReadTask() {
                    @Override
                    public void run() {
                        blocked.countDown();
                        try {
                            release.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }

                    @Override
                    public void abort() {}
                });
            }
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            seenHeader.set(null);
            seenIo.set(null);
            seenLease.set(null);
            seenCancel.set(null);
            seenHook.set(null);
            seenObserver.set(null);
            CountDownLatch abortLatch = new CountDownLatch(1);
            try (
                ThreadContext.StoredContext ignoredTc = threadContext.stashContext();
                Releasable ignoredIo = ExternalPlanningIo.activate(io);
                StorageIoAffinity.Scope ignoredAff = StorageIoAffinity.open(lease, true);
                Releasable ignoredObs = CacheInsertionObserver.activate(observer)
            ) {
                threadContext.putHeader("x-query-id", "q-abort");
                StorageRetryCancellation.runWithCancellation(
                    () -> false,
                    () -> StorageRetryCancellation.callWithCancelHooks(List.of(cancelHook), () -> {
                        cached.startReadBytesAsync(512, 512, HEAP_FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                            buf.close();
                            abortLatch.countDown();
                        }, e -> {
                            seenHeader.set(threadContext.getHeader("x-query-id"));
                            seenIo.set(ExternalPlanningIo.current());
                            StorageIoAffinity.Scope s = StorageIoAffinity.current();
                            seenLease.set(s == null ? null : s.lease());
                            seenCancel.set(StorageRetryCancellation.current() != null);
                            List<Releasable> hooks = StorageRetryCancellation.currentCancelHooks();
                            seenHook.set(hooks != null && hooks.contains(cancelHook));
                            seenObserver.set(CacheInsertionObserver.current());
                            abortLatch.countDown();
                        }));
                        return null;
                    })
                );
            }
            try {
                cache.close();
                assertTrue(abortLatch.await(5, TimeUnit.SECONDS));
                assertEquals("q-abort", seenHeader.get());
                assertSame(io, seenIo.get());
                assertSame(lease, seenLease.get());
                assertEquals(Boolean.TRUE, seenCancel.get());
                assertEquals(Boolean.TRUE, seenHook.get());
                assertSame(observer, seenObserver.get());
            } finally {
                release.countDown();
            }
        }
    }

    public void testPerQueryDiskCacheStatsHitsMissesWritesAndBypasses() throws Exception {
        Path dir = createTempDir("caching-obj-profile-stats");
        byte[] content = randomByteArrayOfLength(8192);
        StorageIdentity id = StorageIdentity.unique();
        FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/stats.parquet", content, "v1", content.length, 0L);

        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 2048)) {
            CachingStorageObject firstQuery = new CachingStorageObject(delegate, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(firstQuery, 0, 1024, Runnable::run));
            cache.awaitPendingWritesForTests(5000);
            DiskCacheStats firstStats = firstQuery.diskCacheStats();
            assertEquals(1L, firstStats.dataMisses());
            assertEquals(1024L, firstStats.dataBytesFromSource());
            assertEquals(1L, firstStats.dataWrites());
            assertEquals(1024L, firstStats.dataBytesWritten());
            assertEquals(0L, firstStats.dataHits());
            assertEquals(0L, firstStats.dataBytesFromCache());

            // Separate per-query object sees only its own hit, not firstQuery's miss/write.
            CachingStorageObject secondQuery = new CachingStorageObject(delegate, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(secondQuery, 0, 1024, Runnable::run));
            DiskCacheStats secondStats = secondQuery.diskCacheStats();
            assertEquals(1L, secondStats.dataHits());
            assertEquals(1024L, secondStats.dataBytesFromCache());
            assertEquals(0L, secondStats.dataMisses());
            assertEquals(0L, secondStats.dataWrites());

            // Oversized read (> maxEntryBytes), stream opens, and sync readBytes bypasses.
            assertArrayEquals(Arrays.copyOfRange(content, 0, 4096), readAsync(secondQuery, 0, 4096, Runnable::run));
            try (InputStream s1 = secondQuery.newStream(); InputStream s2 = secondQuery.newStream(0, 128)) {
                assertNotNull(s1);
                assertNotNull(s2);
            }
            ByteBuffer bb = ByteBuffer.allocate(64);
            secondQuery.readBytes(0, bb);
            CountDownLatch syncLatch = new CountDownLatch(1);
            secondQuery.readBytesAsync(0, ByteBuffer.allocate(64), Runnable::run, ActionListener.wrap(n -> syncLatch.countDown(), e -> {
                syncLatch.countDown();
            }));
            assertTrue(syncLatch.await(5, TimeUnit.SECONDS));

            DiskCacheStats afterBypasses = secondQuery.diskCacheStats();
            assertEquals(0L, afterBypasses.dataMisses());
            assertEquals(1L, afterBypasses.dataBypassOversized());
            assertEquals(4096L, afterBypasses.dataBypassOversizedBytes());
            assertEquals(2L, afterBypasses.dataBypassStream());
            assertEquals(2L, afterBypasses.dataBypassSync());
        }
    }

    public void testPerQueryDiskCacheStatsDoorkeeperRejectAndMetadataPlanningIo() throws Exception {
        Path dir = createTempDir("caching-obj-doorkeeper-meta");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                new DiskSlabByteCache.Layout(64 * 1024, 2, 64 * 1024, 2, 4096, 1024),
                16 * 1024,
                512 * 1024,
                1024,
                DiskSlabByteCache.DataAdmission.SECOND_TOUCH,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
                )
            )
        ) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/dk.parquet", content, "v1", content.length, 0L);
            CachingStorageObject queryObj = new CachingStorageObject(delegate, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 512), readAsync(queryObj, 0, 512, Runnable::run));
            DiskCacheStats stats = queryObj.diskCacheStats();
            assertEquals(1L, stats.dataMisses());
            assertEquals(1L, stats.dataNotAdmitted());
            assertEquals(0L, stats.dataWrites());

            // Metadata planning-time attribution via ExternalPlanningIo.
            ExternalPlanningIo planningIo = new ExternalPlanningIo();
            FooterByteCache.Key key = new FooterByteCache.Key(id, "s3://bucket/meta.parquet", 4096L, "v1");
            byte[] footer = randomByteArrayOfLength(256);
            try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                assertArrayEquals(footer, cache.getOrLoad(key, k -> footer));
                cache.awaitPendingWritesForTests(5000);
                assertArrayEquals(footer, cache.get(key));
            }
            DiskCacheStats metaStats = planningIo.snapshotAndResetDiskCacheStats();
            assertTrue(metaStats.metadataMisses() >= 1L);
            assertEquals(256L, metaStats.metadataBytesFromSource());
            assertEquals(1L, metaStats.metadataWrites());
            assertEquals(256L, metaStats.metadataBytesWritten());
            assertEquals(1L, metaStats.metadataHits());
            assertEquals(256L, metaStats.metadataBytesFromCache());
            assertTrue(planningIo.snapshotAndResetDiskCacheStats().isZero());
        }
    }

    public void testPerQueryDiskCacheStatsWriteDropUnderPressure() throws Exception {
        Path dir = createTempDir("caching-obj-drop");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        // maxPendingWriteBytes=256 forces every 1024-byte writeBack offerAsync to drop immediately.
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                new DiskSlabByteCache.Layout(64 * 1024, 2, 64 * 1024, 2, 4096, 1024),
                16 * 1024,
                256,
                1024,
                DiskSlabByteCache.DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
                )
            )
        ) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/drop.parquet", content, "v1", content.length, 0L);
            CachingStorageObject queryObj = new CachingStorageObject(delegate, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(queryObj, 0, 1024, Runnable::run));
            DiskCacheStats stats = queryObj.diskCacheStats();
            assertEquals(1L, stats.dataMisses());
            assertEquals(1L, stats.dataDropped());
            assertEquals(0L, stats.dataWrites());
        }
    }

    public void testVerifiedChunkReaderAttributesListingHitsAndSkipsFailures() throws Exception {
        Path dir = createTempDir("caching-obj-chunk-hits");
        StorageIdentity id = StorageIdentity.unique();
        try (DiskSlabByteCache cache = newAlwaysAdmitCache(dir, 16 * 1024)) {
            byte[] payload = randomByteArrayOfLength(384);
            FooterByteCache.Key key = new FooterByteCache.Key(id, "s3://bucket/list.bin", payload.length, "v1");
            ExternalPlanningIo writeIo = new ExternalPlanningIo();
            try (Releasable ignored = ExternalPlanningIo.activate(writeIo)) {
                assertTrue(cache.offerStreamingAsync(key, payload.length, 0L, 0L, null, sink -> sink.write(payload, 0, payload.length)));
            }
            cache.awaitPendingWritesForTests(5000);
            DiskCacheStats writeStats = writeIo.snapshotAndResetDiskCacheStats();
            assertEquals(1L, writeStats.metadataWrites());
            assertEquals(payload.length, writeStats.metadataBytesWritten());

            // Capture lease under planningIo, then read & verify after deactivating (simulates async worker thread).
            ExternalPlanningIo readIo = new ExternalPlanningIo();
            final DiskSlabByteCache.ReadLease lease;
            try (Releasable ignored = ExternalPlanningIo.activate(readIo)) {
                lease = cache.tryAcquireMetadataRead(key);
            }
            assertNotNull(lease);
            ByteBuffer out = ByteBuffer.allocate(payload.length);
            try (DiskSlabByteCache.VerifiedChunkReader reader = cache.openChunkReader(lease)) {
                while (out.hasRemaining()) {
                    assertTrue(reader.read(out) > 0);
                }
                assertTrue(reader.verifyExactEofAndCrc());
            }
            DiskCacheStats readStats = readIo.snapshotAndResetDiskCacheStats();
            assertEquals(1L, readStats.metadataHits());
            assertEquals(payload.length, readStats.metadataBytesFromCache());

            // Partial read (not at EOF) must fail verification and credit zero hits.
            ExternalPlanningIo failIo = new ExternalPlanningIo();
            final DiskSlabByteCache.ReadLease failLease;
            try (Releasable ignored = ExternalPlanningIo.activate(failIo)) {
                failLease = cache.tryAcquireMetadataRead(key);
            }
            assertNotNull(failLease);
            try (DiskSlabByteCache.VerifiedChunkReader reader = cache.openChunkReader(failLease)) {
                assertEquals(16, reader.read(ByteBuffer.allocate(16)));
                assertFalse(reader.verifyExactEofAndCrc());
            }
            DiskCacheStats failStats = failIo.snapshotAndResetDiskCacheStats();
            assertEquals(0L, failStats.metadataHits());
            assertEquals(0L, failStats.metadataBytesFromCache());
        }
    }

    public void testLateWriteAndEvictionAfterSinkTurnoverRetainedExactlyOnce() throws Exception {
        Path dir = createTempDir("caching-obj-late-write");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        CountDownLatch writerEntered = new CountDownLatch(1);
        CountDownLatch allowWrite = new CountDownLatch(1);
        AtomicInteger openedSlabs = new AtomicInteger();

        // Force data slab rotation/eviction on 2nd 1536B entry (dataSlabSize=2048, dataMaxSlabs=1).
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                new DiskSlabByteCache.Layout(64 * 1024, 1, 2048, 1, 4096, 1024),
                2048,
                512 * 1024,
                1024,
                DiskSlabByteCache.DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> {
                    FileChannel real = FileChannel.open(
                        path,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE
                    );
                    boolean handoff = false;
                    try {
                        if (path.getFileName().toString().contains("data")) {
                            int idx = openedSlabs.incrementAndGet();
                            if (idx == 1) {
                                writerEntered.countDown();
                                try {
                                    assertTrue("timed out waiting for writer release", allowWrite.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(e);
                                }
                            }
                        }
                        handoff = true;
                        return real;
                    } finally {
                        if (handoff == false) {
                            real.close();
                        }
                    }
                }
            )
        ) {
            try {
                DiskCacheStatsCounters querySink = DiskCacheStatsCounters.root();
                FakeStorageObject delegate1 = new FakeStorageObject(id, "s3://bucket/late1.parquet", content, "v1", content.length, 0L);
                CachingStorageObject obj1 = new CachingStorageObject(delegate1, cache);
                assertTrue(obj1.attachDiskCacheStats(querySink));

                // First read queues 1536B WriteTask on blocked writer thread.
                assertArrayEquals(Arrays.copyOfRange(content, 0, 1536), readAsync(obj1, 0, 1536, Runnable::run));
                assertTrue("expected background writer to block opening slab", writerEntered.await(5, TimeUnit.SECONDS));

                // Simulate object turnover before the queued write publishes, then queue a 2nd 1536B entry to force eviction.
                FakeStorageObject delegate2 = new FakeStorageObject(id, "s3://bucket/late2.parquet", content, "v1", content.length, 0L);
                CachingStorageObject obj2 = new CachingStorageObject(delegate2, cache);
                assertTrue(obj2.attachDiskCacheStats(querySink));
                assertTrue(obj1.diskCacheStats().isZero());
                assertArrayEquals(Arrays.copyOfRange(content, 1536, 3072), readAsync(obj2, 1536, 1536, Runnable::run));

                // Unblock writer and let both late writes (plus slab eviction) complete.
                allowWrite.countDown();
                cache.awaitPendingWritesForTests(5000);

                DiskCacheStats snap = querySink.snapshot();
                assertEquals(2L, snap.dataMisses());
                assertEquals(3072L, snap.dataBytesFromSource());
                assertEquals(2L, snap.dataWrites());
                assertEquals(3072L, snap.dataBytesWritten());
                assertEquals(1L, snap.dataEvictions());
                // Ensure no double count via obj1/obj2 snapshots.
                assertTrue(obj1.diskCacheStats().isZero());
                assertTrue(obj2.diskCacheStats().isZero());
            } finally {
                allowWrite.countDown();
            }
        }
    }

    public void testConcurrentAttachSinkDoesNotStrandEvents() throws Exception {
        final int rounds = 200;
        final int threads = 4;
        final int opsPerThread = 50;
        final long expectedTotal = (long) threads * opsPerThread;

        for (int r = 0; r < rounds; r++) {
            DiskCacheStatsCounters local = new DiskCacheStatsCounters();
            DiskCacheStatsCounters sink = DiskCacheStatsCounters.root();
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads + 1);
            AtomicReference<Throwable> failure = new AtomicReference<>();

            Thread[] workers = new Thread[threads];
            for (int t = 0; t < threads; t++) {
                workers[t] = new Thread(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < opsPerThread; i++) {
                            local.recordDataWrite(8L);
                            local.recordDataMiss();
                            local.recordDataEviction();
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    } finally {
                        done.countDown();
                    }
                });
                workers[t].start();
            }
            Thread attacher = new Thread(() -> {
                try {
                    start.await();
                    local.attachSink(sink);
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                } finally {
                    done.countDown();
                }
            });
            attacher.start();

            start.countDown();
            assertTrue("concurrent attachSink timed out", done.await(10, TimeUnit.SECONDS));
            if (failure.get() != null) {
                throw new AssertionError("concurrent attachSink failed", failure.get());
            }

            DiskCacheStats snap = sink.snapshot();
            assertEquals("round " + r + " dataWrites", expectedTotal, snap.dataWrites());
            assertEquals("round " + r + " dataBytesWritten", expectedTotal * 8L, snap.dataBytesWritten());
            assertEquals("round " + r + " dataMisses", expectedTotal, snap.dataMisses());
            assertEquals("round " + r + " dataEvictions", expectedTotal, snap.dataEvictions());
            assertTrue("round " + r + " local collector must be drained", local.snapshot().isZero());
        }
    }

    public void testDiskCacheApmMetersRecordEndToEndWithoutDoubleCounting() throws Exception {
        Path dir = createTempDir("caching-obj-apm-meters");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                new DiskSlabByteCache.Layout(64 * 1024, 1, 8192, 2, 4096, 1024),
                1024,
                512 * 1024,
                1024,
                DiskSlabByteCache.DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
                )
            )
        ) {
            cache.attachMetrics(metrics);
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/apm.parquet", content, "v1", content.length, 0L);
            CachingStorageObject obj = new CachingStorageObject(delegate, cache);

            // 1. Cold data read -> 1 miss, 512B from source, 1 write, 512B written.
            assertArrayEquals(Arrays.copyOfRange(content, 0, 512), readAsync(obj, 0, 512, Runnable::run));
            cache.awaitPendingWritesForTests(5000);
            // 2. Warm data read -> 1 hit, 512B from cache.
            assertArrayEquals(Arrays.copyOfRange(content, 0, 512), readAsync(obj, 0, 512, Runnable::run));
            // 3. Bypasses: oversized (2048 > maxEntryBytes 1024), sync, stream, other (negative offset).
            assertArrayEquals(Arrays.copyOfRange(content, 0, 2048), readAsync(obj, 0, 2048, Runnable::run));
            assertEquals(16, obj.readBytes(0, ByteBuffer.allocate(16)));
            try (InputStream ignored = obj.newStream(0, 16)) {
                // opened only to record stream bypass
            }
            FakeStorageObject unversioned = new FakeStorageObject(id, "s3://bucket/no-ver.parquet", content, null, content.length, 0L);
            CachingStorageObject unversionedObj = new CachingStorageObject(unversioned, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 16), readAsync(unversionedObj, 0, 16, Runnable::run));

            // 4. Unattributed metadata read/write/hit (no ExternalPlanningIo active) still reaches APM.
            assertNull(ExternalPlanningIo.current());
            String metaKey = "meta-apm-key";
            byte[] metaBytes = randomByteArrayOfLength(64);
            assertNull(cache.getMetadata(metaKey));
            cache.offerMetadataAsync(metaKey, metaBytes, 0L, null, null);
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(metaBytes, cache.getMetadata(metaKey));

            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "data"));
            assertEquals(512L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "data"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "data"));
            assertEquals(512L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "data"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "data"));
            assertEquals(512L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "data"));

            assertEquals(1L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "oversized"));
            assertEquals(2048L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "oversized"));
            assertEquals(1L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "sync"));
            assertEquals(1L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "stream"));
            assertEquals(1L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "other"));

            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "metadata"));
            assertEquals(64L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "metadata"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "metadata"));
            assertEquals(64L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "metadata"));
        }
    }

    public void testMetadataGetOrLoadColdThenHitRecordsSingleMissAndHit() throws Exception {
        Path dir = createTempDir("caching-obj-meta-getorload-miss");
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        byte[] footer = randomByteArrayOfLength(128);

        try (DiskSlabByteCache cache = newApmTestCache(dir, metrics)) {
            FooterByteCache.Key key = new FooterByteCache.Key(id, "s3://bucket/cold-then-hit.parquet", footer.length, "v1");
            assertArrayEquals(footer, cache.getOrLoad(key, k -> footer));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(footer, cache.getOrLoad(key, k -> { throw new AssertionError("warm getOrLoad must not invoke loader"); }));

            assertEquals(1L, cache.misses());
            assertEquals(1L, cache.hits());
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "metadata"));
            assertEquals(footer.length, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "metadata"));
            assertEquals(footer.length, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "metadata"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "metadata"));
            assertEquals(footer.length, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "metadata"));
        }
    }

    public void testBypassBytesRecordedForKnownRequestLengths() throws Exception {
        Path dir = createTempDir("caching-obj-bypass-bytes");
        byte[] content = randomByteArrayOfLength(4096);
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);

        try (DiskSlabByteCache cache = newApmTestCache(dir, metrics)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/bypass.parquet", content, "v1", content.length, 0L);
            CachingStorageObject obj = new CachingStorageObject(delegate, cache);

            assertEquals(16, obj.readBytes(0, ByteBuffer.allocate(16)));
            CountDownLatch asyncDone = new CountDownLatch(1);
            AtomicReference<Integer> asyncRead = new AtomicReference<>();
            AtomicReference<Exception> asyncErr = new AtomicReference<>();
            obj.readBytesAsync(0, ByteBuffer.allocate(24), Runnable::run, ActionListener.wrap(n -> {
                asyncRead.set(n);
                asyncDone.countDown();
            }, e -> {
                asyncErr.set(e);
                asyncDone.countDown();
            }));
            assertTrue(asyncDone.await(5, TimeUnit.SECONDS));
            assertNull(asyncErr.get());
            assertEquals(Integer.valueOf(24), asyncRead.get());

            try (InputStream ignored = obj.newStream(0, 32)) {
                // ranged stream bypass with known length
            }
            try (InputStream ignored = obj.newStream()) {
                // full-object stream bypass has no requested length
            }

            FakeStorageObject unversioned = new FakeStorageObject(id, "s3://bucket/no-ver.parquet", content, null, content.length, 0L);
            CachingStorageObject unversionedObj = new CachingStorageObject(unversioned, cache);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 48), readAsync(unversionedObj, 0, 48, Runnable::run));
            assertEquals(0, readAsync(obj, 0, 0, Runnable::run).length);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 2048), readAsync(obj, 0, 2048, Runnable::run));

            assertEquals(2L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "sync"));
            assertEquals(40L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "sync"));
            assertEquals(2L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "stream"));
            assertEquals(32L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "stream"));
            assertEquals(2L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "other"));
            assertEquals(48L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "other"));
            assertEquals(1L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "oversized"));
            assertEquals(2048L, apmBypassSum(registry, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "oversized"));
        }
    }

    public void testMetadataGetPutRecordsSourceBytesWithoutDoubleCountingGetOrLoad() throws Exception {
        Path dir = createTempDir("caching-obj-meta-get-put-source-bytes");
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        byte[] putFooter = randomByteArrayOfLength(96);
        byte[] loadedFooter = randomByteArrayOfLength(160);

        try (DiskSlabByteCache cache = newApmTestCache(dir, metrics)) {
            FooterByteCache footerCache = FooterByteCache.fromSettings(Settings.EMPTY, cache);
            FooterByteCache.Key putKey = new FooterByteCache.Key(id, "s3://bucket/get-put.parquet", putFooter.length, "v1");
            assertNull(footerCache.get(putKey));
            footerCache.put(putKey, putFooter);
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(putFooter, footerCache.get(putKey));

            FooterByteCache.Key loadKey = new FooterByteCache.Key(id, "s3://bucket/get-or-load.parquet", loadedFooter.length, "v1");
            assertArrayEquals(loadedFooter, footerCache.getOrLoad(loadKey, k -> loadedFooter));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(
                loadedFooter,
                footerCache.getOrLoad(loadKey, k -> { throw new AssertionError("warm getOrLoad must not invoke loader"); })
            );

            assertEquals(2L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"));
            assertEquals(2L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "metadata"));
            assertEquals(
                putFooter.length + loadedFooter.length,
                apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "metadata")
            );
            assertEquals(
                putFooter.length + loadedFooter.length,
                apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "metadata")
            );
            assertEquals(2L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "metadata"));
            assertEquals(
                putFooter.length + loadedFooter.length,
                apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "metadata")
            );
        }
    }

    public void testOversizedFooterPutRecordsMetadataSourceBytes() throws Exception {
        Path dir = createTempDir("caching-obj-oversized-footer-put");
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        // Exceeds newApmTestCache's 1024-byte maxEntryBytes so FooterByteCache.put skips admission.
        byte[] oversized = randomByteArrayOfLength(2048);

        try (DiskSlabByteCache cache = newApmTestCache(dir, metrics)) {
            FooterByteCache footerCache = FooterByteCache.fromSettings(Settings.EMPTY, cache);
            FooterByteCache.Key key = new FooterByteCache.Key(id, "s3://bucket/oversized-footer.parquet", oversized.length, "v1");
            assertNull(footerCache.get(key));
            footerCache.put(key, oversized);
            cache.awaitPendingWritesForTests(5000);

            assertEquals(oversized.length, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "metadata"));
            assertEquals(0L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "metadata"));
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"));
        }
    }

    public void testMetadataGetOrLoadWinnerRecheckCorruptSlotRecordsSingleMiss() throws Exception {
        Path dir = createTempDir("caching-obj-meta-recheck-corrupt");
        StorageIdentity id = StorageIdentity.unique();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        byte[] badBytes = randomByteArrayOfLength(128);
        byte[] freshFooter = randomByteArrayOfLength(160);

        try (DiskSlabByteCache cache = newApmTestCache(dir, metrics)) {
            FooterByteCache.Key key = new FooterByteCache.Key(id, "s3://bucket/recheck-corrupt.parquet", freshFooter.length, "v1");
            AtomicBoolean raced = new AtomicBoolean();
            cache.setBeforeFooterRecheckForTests(k -> {
                if (k.equals(key) && raced.compareAndSet(false, true)) {
                    assertTrue(cache.offerMetadataAsync(k, badBytes, 0L, null, null));
                    try {
                        cache.awaitPendingWritesForTests(5000);
                        Path slab = cache.slabPathForTests(0);
                        assertNotNull(slab);
                        try (FileChannel ch = FileChannel.open(slab, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                            ByteBuffer one = ByteBuffer.allocate(1);
                            ch.read(one, ch.size() - 1);
                            one.flip();
                            one.put(0, (byte) (one.get(0) ^ 0xFF));
                            ch.write(one, ch.size() - 1);
                        }
                    } catch (Exception e) {
                        throw new AssertionError("failed to inject corrupt slot before recheck", e);
                    }
                }
            });

            ExternalPlanningIo io = new ExternalPlanningIo();
            DiskCacheStatsCounters stats = io.diskCacheStats();
            byte[] result;
            try (Releasable ignored = ExternalPlanningIo.activate(io)) {
                result = cache.getOrLoad(key, k -> freshFooter);
            }
            assertTrue("race hook must have run", raced.get());
            assertArrayEquals(freshFooter, result);
            assertEquals("corrupt slot must be detected and invalidated", 1L, cache.corruptOrIoErrors());
            assertEquals(1L, cache.misses());
            assertEquals(1L, stats.snapshot().metadataMisses());
            assertEquals(1L, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"));
            assertEquals(freshFooter.length, apmKindSum(registry, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "metadata"));

            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(freshFooter, cache.getOrLoad(key, k -> { throw new AssertionError("recovered footer must hit cache"); }));
            assertEquals(1L, cache.misses());
            assertEquals(1L, cache.hits());
        }
    }

    private static DiskSlabByteCache newApmTestCache(Path dir, ExternalSourceMetrics metrics) throws IOException {
        DiskSlabByteCache cache = new DiskSlabByteCache(
            dir,
            new DiskSlabByteCache.Layout(64 * 1024, 1, 8192, 2, 4096, 1024),
            1024,
            512 * 1024,
            1024,
            DiskSlabByteCache.DataAdmission.ALWAYS,
            16,
            32L * 1024L * 1024L,
            TimeUnit.SECONDS.toNanos(5),
            System::nanoTime,
            Files::deleteIfExists,
            path -> FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
            )
        );
        cache.attachMetrics(metrics);
        return cache;
    }

    private static long apmKindSum(RecordingMeterRegistry registry, String name, String kind) {
        return registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, name)
            .stream()
            .filter(m -> kind.equals(m.attributes().get(ExternalSourceMetrics.CACHE_KIND_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private static long apmBypassSum(RecordingMeterRegistry registry, String name, String reason) {
        return registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, name)
            .stream()
            .filter(m -> reason.equals(m.attributes().get(ExternalSourceMetrics.CACHE_BYPASS_REASON_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private static class FakeStorageObject implements StorageObject {
        private final StorageIdentity identity;
        private final StoragePath path;
        private final byte[] data;
        @Nullable
        private final String version;
        private final long knownLength;
        private final long viewOffset;
        final AtomicInteger reads = new AtomicInteger();
        final AtomicReference<RuntimeException> throwOnAsyncRead = new AtomicReference<>();

        FakeStorageObject(StorageIdentity identity, String uri, byte[] data, @Nullable String version, long knownLength, long viewOffset) {
            this.identity = identity;
            this.path = StoragePath.of(uri);
            this.data = data;
            this.version = version;
            this.knownLength = knownLength;
            this.viewOffset = viewOffset;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return identity;
        }

        @Override
        public InputStream newStream(long position, long length) {
            reads.incrementAndGet();
            int start = (int) (viewOffset + position);
            int len = length == READ_TO_END ? data.length - start : (int) Math.min(length, data.length - start);
            return new ByteArrayInputStream(data, start, Math.max(0, len));
        }

        @Override
        public long length() {
            return data.length - viewOffset;
        }

        @Override
        public long knownLength() {
            return knownLength == READ_TO_END ? READ_TO_END : knownLength - viewOffset;
        }

        @Override
        @Nullable
        public String version() {
            return version;
        }

        @Override
        public long lengthForFooterCacheKey() {
            return data.length;
        }

        @Override
        public long offsetForFooterCache(long position) {
            return viewOffset + position;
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

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public Releasable startReadBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            RuntimeException err = throwOnAsyncRead.get();
            if (err != null) {
                throw err;
            }
            return StorageObject.super.startReadBytesAsync(position, length, factory, executor, listener);
        }
    }
}
