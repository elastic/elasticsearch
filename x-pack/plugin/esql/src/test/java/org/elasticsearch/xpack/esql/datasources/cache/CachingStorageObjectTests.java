/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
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

            // Fails open and returns exact uncorrupted bytes from underlying storage.
            assertArrayEquals(Arrays.copyOfRange(content, 0, 1024), readAsync(cached, 0, 1024, Runnable::run));
            assertEquals(2, delegate.reads.get());
            assertEquals(1L, cache.corruptOrIoErrors());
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

    private static final class FakeStorageObject implements StorageObject {
        private final StorageIdentity identity;
        private final StoragePath path;
        private final byte[] data;
        @Nullable
        private final String version;
        private final long knownLength;
        private final long viewOffset;
        final AtomicInteger reads = new AtomicInteger();
        final AtomicReference<RuntimeException> throwOnAsyncRead = new AtomicReference<>();

        private FakeStorageObject(
            StorageIdentity identity,
            String uri,
            byte[] data,
            @Nullable String version,
            long knownLength,
            long viewOffset
        ) {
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
