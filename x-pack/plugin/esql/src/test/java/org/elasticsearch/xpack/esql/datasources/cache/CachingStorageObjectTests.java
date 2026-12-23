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
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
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

    public void testVersionNullFileSchemeAndUnknownLengthBypass() throws Exception {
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

            // unknown length (<= 0)
            FakeStorageObject unknownLen = new FakeStorageObject(id, "s3://bucket/unknown.parquet", content, "v1", READ_TO_END_LEN, 0L);
            readAsync(new CachingStorageObject(unknownLen, cache), 0, 512, Runnable::run);

            cache.awaitPendingWritesForTests(5000);
            assertEquals(0L, cache.hits());
            assertEquals(0L, cache.misses());
            assertEquals(0L, cache.writes());
        }
    }

    public void testOversizedReadCachesViaBlocks() throws Exception {
        Path dir = createTempDir("caching-obj-oversized-blocks");
        int blockSize = 2048;
        int maxEntry = 4096;
        byte[] content = randomByteArrayOfLength(12 * 1024);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newBlockCache(dir, maxEntry, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/big.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, 2 * blockSize);

            // 10 KiB > maxEntry (4 KiB): decomposed into 5 x 2 KiB blocks and cached cleanly.
            byte[] first = readAsync(cached, 0, 10 * 1024, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 10 * 1024), first);
            cache.awaitPendingWritesForTests(5000);
            assertEquals(0L, cache.oversizedBypasses());
            assertEquals(1L, cache.blockMisses());
            assertEquals(5L, cache.writes());
            int readsAfterCold = delegate.reads.get();
            assertEquals(3, readsAfterCold); // 4 KiB + 4 KiB + 2 KiB

            byte[] second = readAsync(cached, 0, 10 * 1024, Runnable::run);
            assertArrayEquals(first, second);
            assertEquals(readsAfterCold, delegate.reads.get());
            assertEquals(1L, cache.blockHits());
        }
    }

    public void testCrossProjectionBlockReuseAndSmallReadGuard() throws Exception {
        Path dir = createTempDir("caching-obj-cross-proj");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(16 * 1024);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/hits.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, 4 * blockSize);

            // Wide projection [0, 7300) aligns to [0, 8192) -> caches blocks 0 and 1.
            byte[] wide = readAsync(cached, 0, 7300, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 7300), wide);
            cache.awaitPendingWritesForTests(5000);
            assertEquals(1, delegate.reads.get());
            assertEquals(8192L - 7300L, cache.alignExpandExtraBytes());

            // Narrower projection [0, 3200) hits block 0 with zero backing reads.
            byte[] narrow = readAsync(cached, 0, 3200, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 0, 3200), narrow);
            assertEquals(1, delegate.reads.get());
            assertEquals(1L, cache.blockHits());

            // Small read inside populated block 1 [4100, 4600) hits block 1 for free.
            byte[] smallHit = readAsync(cached, 4100, 500, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 4100, 4600), smallHit);
            assertEquals(1, delegate.reads.get());
            assertEquals(2L, cache.blockHits());

            // Small cold miss in uncached block 3 [12_400, 12_900) (< B/2) uses exact RangeKey with 0 extra bytes.
            long extraBefore = cache.alignExpandExtraBytes();
            byte[] smallMiss = readAsync(cached, 12_400, 500, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(content, 12_400, 12_900), smallMiss);
            cache.awaitPendingWritesForTests(5000);
            assertEquals(2, delegate.reads.get());
            assertEquals(1L, cache.rangeFallbackMisses());
            assertEquals(extraBefore, cache.alignExpandExtraBytes());

            byte[] smallWarm = readAsync(cached, 12_400, 500, Runnable::run);
            assertArrayEquals(smallMiss, smallWarm);
            assertEquals(2, delegate.reads.get());
            assertEquals(1L, cache.rangeFallbackHits());
        }
    }

    public void testPartialHitTrimsSplitsAndRecoversFromCorruptBlock() throws Exception {
        Path dir = createTempDir("caching-obj-partial-corrupt");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(4 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/partial.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, 4 * blockSize);

            // Populate block 0 and block 2 (leave blocks 1 and 3 empty).
            assertArrayEquals(Arrays.copyOfRange(content, 0, blockSize), readAsync(cached, 0, blockSize, Runnable::run));
            assertArrayEquals(
                Arrays.copyOfRange(content, 2 * blockSize, 3 * blockSize),
                readAsync(cached, 2 * blockSize, blockSize, Runnable::run)
            );
            cache.awaitPendingWritesForTests(5000);
            assertEquals(2, delegate.reads.get());

            // Corrupt the first byte of the data slab (block 0 payload).
            Path dataSlab = cache.slabPathForTests(0);
            assertNotNull(dataSlab);
            try (FileChannel ch = FileChannel.open(dataSlab, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, 16);
                one.flip();
                one.put(0, (byte) (one.get(0) ^ 0xFF));
                ch.write(one, 16);
            }

            // Read [0, 4*B): blocks 0 and 2 hit initially, 1 and 3 split across cached block 2.
            // Block 0 fails CRC and transparently falls back to delegate without failing or leaking buffers.
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<byte[]> out = new AtomicReference<>();
            AtomicReference<Exception> err = new AtomicReference<>();
            cached.readBytesAsync(0, 4 * blockSize, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                try {
                    byte[] bytes = new byte[buf.buffer().remaining()];
                    buf.buffer().get(bytes);
                    out.set(bytes);
                } finally {
                    buf.close();
                    latch.countDown();
                }
            }, e -> {
                err.set(e);
                latch.countDown();
            }));
            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertNull(err.get());
            assertArrayEquals(content, out.get());
            assertEquals(0, openBuffers.get());
            assertEquals(1L, cache.blockPartialHits());
            assertEquals(1L, cache.corruptOrIoErrors());
        }
    }

    public void testInteriorMissRunUsesTargetSliceWithoutExtraAllocation() throws Exception {
        Path dir = createTempDir("caching-obj-interior-slice");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(4 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger allocCount = new AtomicInteger();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory countingFactory = len -> {
            allocCount.incrementAndGet();
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/interior.parquet", content, "v1", content.length, 0L);
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, 4 * blockSize);

            // Populate head block 0 and tail block 3 so blocks 1..2 form an interior miss run.
            assertArrayEquals(Arrays.copyOfRange(content, 0, blockSize), readAsync(cached, 0, blockSize, Runnable::run));
            assertArrayEquals(
                Arrays.copyOfRange(content, 3 * blockSize, 4 * blockSize),
                readAsync(cached, 3 * blockSize, blockSize, Runnable::run)
            );
            cache.awaitPendingWritesForTests(5000);

            allocCount.set(0);
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<byte[]> out = new AtomicReference<>();
            AtomicReference<Exception> err = new AtomicReference<>();
            cached.readBytesAsync(0, 4 * blockSize, countingFactory, Runnable::run, ActionListener.wrap(buf -> {
                try {
                    byte[] bytes = new byte[buf.buffer().remaining()];
                    buf.buffer().get(bytes);
                    out.set(bytes);
                } finally {
                    buf.close();
                    latch.countDown();
                }
            }, e -> {
                err.set(e);
                latch.countDown();
            }));
            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertNull(err.get());
            assertArrayEquals(content, out.get());
            // Only the single target buffer is allocated; interior miss run writes directly into its slice.
            assertEquals(1, allocCount.get());
            assertEquals(0, openBuffers.get());
        }
    }

    public void testPartialHitEvictedBeforeReadFallsBackSingleBlockAndReleasesLeases() throws Exception {
        Path dir = createTempDir("caching-obj-evicted-hit");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(3 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };
        List<long[]> seenGets = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/evicted.parquet", content, "v1", content.length, 0L) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                seenGets.add(new long[] { position, length });
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };

        DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS);
        try {
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, 4 * blockSize);
            // Warm blocks 0 and 2 (leave block 1 missing -> PARTIAL_HIT with hitBlocks=[0,2], missRuns=[1]).
            assertArrayEquals(Arrays.copyOfRange(content, 0, blockSize), readAsync(cached, 0, blockSize, Runnable::run));
            assertArrayEquals(
                Arrays.copyOfRange(content, 2 * blockSize, 3 * blockSize),
                readAsync(cached, 2 * blockSize, blockSize, Runnable::run)
            );
            cache.awaitPendingWritesForTests(5_000);
            seenGets.clear();

            // Saturate disk-read workers so the PARTIAL_HIT ReadTask queues after planning [0,2] as hits.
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

            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<byte[]> out = new AtomicReference<>();
            AtomicReference<Exception> err = new AtomicReference<>();
            cached.readBytesAsync(0, 3 * blockSize, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                try {
                    byte[] bytes = new byte[buf.buffer().remaining()];
                    buf.buffer().get(bytes);
                    out.set(bytes);
                } finally {
                    buf.close();
                    latch.countDown();
                }
            }, e -> {
                err.set(e);
                latch.countDown();
            }));

            // Evict only block 0 before the queued ReadTask calls tryAcquireRead.
            DiskSlabByteCache.BlockKey block0Key = new DiskSlabByteCache.BlockKey(
                id,
                "s3://bucket/evicted.parquet",
                "v1",
                content.length,
                0L
            );
            cache.invalidate(block0Key);
            release.countDown();

            assertTrue("partial hit read timed out", latch.await(5, TimeUnit.SECONDS));
            assertNull(err.get());
            assertArrayEquals(content, out.get());
            assertEquals(0, openBuffers.get());
            assertEquals(1L, cache.blockPartialHits());

            // Exactly 2 backing GETs: planned interior miss block 1 + single late aligned fallback for evicted block 0.
            // Block 2 stayed cached and was served from disk without re-fetching.
            assertEquals(2, seenGets.size());
            List<long[]> sorted = new java.util.ArrayList<>(seenGets);
            sorted.sort(java.util.Comparator.comparingLong(a -> a[0]));
            assertArrayEquals(new long[] { 0L, blockSize }, sorted.get(0));
            assertArrayEquals(new long[] { blockSize, blockSize }, sorted.get(1));

            cache.close();
            assertEquals("all physical slabs must be deleted (no leaked ReadLease)", 0, cache.physicalSlabCount());
        } finally {
            cache.close();
        }
    }

    public void testSingleExactFitShortReadFailsOnceWithoutCachingOrLeak() throws Exception {
        Path dir = createTempDir("caching-obj-short-fastpath");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(2 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        AtomicInteger closeCalls = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), () -> {
                closeCalls.incrementAndGet();
                openBuffers.decrementAndGet();
            });
        };

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            StorageObject shortDelegate = new FakeStorageObject(id, "s3://bucket/short.parquet", content, "v1", content.length, 0L) {
                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    try {
                        DirectReadBuffer buf = factory.allocateWritableWindow(Math.toIntExact(length));
                        // Return a buffer shorter than requested (exact-fit fast path must reject it).
                        buf.buffer().limit(Math.toIntExact(length) - 128);
                        listener.onResponse(buf);
                    } catch (IOException e) {
                        listener.onFailure(e);
                    }
                    return () -> {};
                }
            };
            CachingStorageObject cached = new CachingStorageObject(shortDelegate, cache, null, 4 * blockSize);
            AtomicInteger listenerCalls = new AtomicInteger();
            AtomicReference<Exception> failure = new AtomicReference<>();

            cached.startReadBytesAsync(0, 2 * blockSize, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                listenerCalls.incrementAndGet();
            }, e -> {
                failure.set(e);
                listenerCalls.incrementAndGet();
            }));

            cache.awaitPendingWritesForTests(5_000);
            assertEquals(1, listenerCalls.get());
            assertTrue("expected IOException for short read, got [" + failure.get() + "]", failure.get() instanceof IOException);
            assertEquals(0L, cache.writes());
            assertEquals(1, closeCalls.get());
            assertEquals(0, openBuffers.get());
        }
    }

    public void testScatterGatherFailureAndCancellationReleaseAllBuffersAndCallListenerOnce() throws Exception {
        Path dir = createTempDir("caching-obj-sg-cancel");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(4 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger openBuffers = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> {
            openBuffers.incrementAndGet();
            return new DirectReadBuffer(ByteBuffer.allocate(len), openBuffers::decrementAndGet);
        };

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            AtomicInteger cancelledHandles = new AtomicInteger();
            AtomicReference<ActionListener<DirectReadBuffer>> secondListener = new AtomicReference<>();
            AtomicInteger callCount = new AtomicInteger();
            StorageObject gatedDelegate = new FakeStorageObject(id, "s3://bucket/sg.parquet", content, "v1", content.length, 0L) {
                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    int n = callCount.incrementAndGet();
                    if (n == 1) {
                        // First miss GET fails immediately.
                        listener.onFailure(new IOException("simulated S3 error"));
                        return cancelledHandles::incrementAndGet;
                    }
                    // Second miss GET stays in flight until cancelled.
                    secondListener.set(listener);
                    return cancelledHandles::incrementAndGet;
                }
            };
            // maxMissGet = blockSize -> 2-block read issues 2 concurrent miss GETs.
            CachingStorageObject cached = new CachingStorageObject(gatedDelegate, cache, null, blockSize);
            AtomicInteger listenerCalls = new AtomicInteger();
            AtomicReference<Exception> failure = new AtomicReference<>();
            cached.startReadBytesAsync(0, 2 * blockSize, trackingFactory, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                listenerCalls.incrementAndGet();
            }, e -> {
                failure.set(e);
                listenerCalls.incrementAndGet();
            }));

            assertEquals(1, listenerCalls.get());
            assertTrue(failure.get() instanceof IOException);
            assertEquals(0, openBuffers.get());

            // Now test explicit cancellation while both miss GETs remain in flight.
            callCount.set(0);
            cancelledHandles.set(0);
            listenerCalls.set(0);
            failure.set(null);
            List<ActionListener<DirectReadBuffer>> pendingListeners = new java.util.ArrayList<>();
            StorageObject hangingDelegate = new FakeStorageObject(id, "s3://bucket/hang.parquet", content, "v1", content.length, 0L) {
                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    pendingListeners.add(listener);
                    return cancelledHandles::incrementAndGet;
                }
            };
            CachingStorageObject hangingCached = new CachingStorageObject(hangingDelegate, cache, null, blockSize);
            Releasable cancel = hangingCached.startReadBytesAsync(
                0,
                2 * blockSize,
                trackingFactory,
                Runnable::run,
                ActionListener.wrap(buf -> {
                    buf.close();
                    listenerCalls.incrementAndGet();
                }, e -> {
                    failure.set(e);
                    listenerCalls.incrementAndGet();
                })
            );
            assertEquals(2, pendingListeners.size());
            cancel.close();
            assertEquals(2, cancelledHandles.get());
            assertEquals(1, listenerCalls.get());
            // Target buffer stays alive until both in-flight ops complete, then frees cleanly with zero double-free.
            for (ActionListener<DirectReadBuffer> pending : pendingListeners) {
                pending.onFailure(new IOException("cancelled upstream"));
            }
            assertEquals(1, listenerCalls.get());
            assertEquals(0, openBuffers.get());
        }
    }

    public void testNonWholeFileViewUsesRangeKeyPath() throws Exception {
        Path dir = createTempDir("caching-obj-range-view-fallback");
        int blockSize = 4096;
        byte[] full = randomByteArrayOfLength(3 * blockSize);
        StorageIdentity id = StorageIdentity.unique();

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            AtomicReference<long[]> seenCall = new AtomicReference<>();
            // Non-aligned sub-file view covering [1000, 10000).
            long viewStart = 1000L;
            long viewLen = 9000L;
            StorageObject view = new FakeStorageObject(id, "s3://bucket/view.parquet", full, "v1", viewStart + viewLen, viewStart) {
                @Override
                public long lengthForFooterCacheKey() {
                    return full.length;
                }

                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    seenCall.set(new long[] { position, length });
                    return super.startReadBytesAsync(position, length, factory, executor, listener);
                }
            };
            CachingStorageObject cachedView = new CachingStorageObject(view, cache, null, 4 * blockSize);
            byte[] got = readAsync(cachedView, 0, (int) viewLen, Runnable::run);
            assertArrayEquals(Arrays.copyOfRange(full, (int) viewStart, (int) (viewStart + viewLen)), got);
            assertArrayEquals(new long[] { 0L, viewLen }, seenCall.get());
            cache.awaitPendingWritesForTests(5000);

            // Exact RangeKey cached; zero block keys written.
            assertEquals(1L, cache.rangeFallbackMisses());
            assertEquals(0L, cache.blockMisses());
            assertEquals(1L, cache.writes());
            assertFalse(cache.hasBlockEntry(new DiskSlabByteCache.BlockKey(id, "s3://bucket/view.parquet", "v1", full.length, 0L)));
            assertFalse(cache.hasBlockEntry(new DiskSlabByteCache.BlockKey(id, "s3://bucket/view.parquet", "v1", full.length, 1L)));
            assertFalse(cache.hasBlockEntry(new DiskSlabByteCache.BlockKey(id, "s3://bucket/view.parquet", "v1", full.length, 2L)));

            byte[] warm = readAsync(cachedView, 0, (int) viewLen, Runnable::run);
            assertArrayEquals(got, warm);
            assertEquals(1L, cache.rangeFallbackHits());
        }
    }

    private static DiskSlabByteCache newBlockCache(Path dir, long maxEntry, int blockSize, DiskSlabByteCache.DataAdmission admission)
        throws IOException {
        return new DiskSlabByteCache(
            dir,
            new DiskSlabByteCache.Layout(64 * 1024, 2, 64 * 1024, 2, 4096, 1024),
            maxEntry,
            512 * 1024,
            1024,
            admission,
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
            ),
            null,
            blockSize
        );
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

    public void testScatterGatherOriginalFailureNotMaskedBySiblingCancel() throws Exception {
        Path dir = createTempDir("caching-obj-failure-cas");
        int blockSize = 4096;
        byte[] content = randomByteArrayOfLength(4 * blockSize);
        StorageIdentity id = StorageIdentity.unique();
        IOException rootCause = new IOException("real storage boom");

        try (DiskSlabByteCache cache = newBlockCache(dir, 16 * 1024, blockSize, DiskSlabByteCache.DataAdmission.ALWAYS)) {
            AtomicReference<ActionListener<DirectReadBuffer>> run0Listener = new AtomicReference<>();
            AtomicReference<ActionListener<DirectReadBuffer>> run1Listener = new AtomicReference<>();
            AtomicInteger callCount = new AtomicInteger();
            FakeStorageObject delegate = new FakeStorageObject(id, "s3://bucket/fail-cas.parquet", content, "v1", content.length, 0L) {
                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    int call = callCount.getAndIncrement();
                    if (call == 0) {
                        run0Listener.set(listener);
                        return () -> {};
                    }
                    run1Listener.set(listener);
                    // Simulate a sibling handle that synchronously invokes cancellation on close.
                    return () -> listener.onFailure(new TaskCancelledException("sibling cancelled"));
                }
            };
            // maxMissGetBytes = blockSize forces [0, 2 * blockSize) into 2 separate miss runs.
            CachingStorageObject cached = new CachingStorageObject(delegate, cache, null, blockSize);
            AtomicReference<Exception> seenFailure = new AtomicReference<>();
            AtomicInteger failures = new AtomicInteger();
            cached.startReadBytesAsync(0, 2 * blockSize, HEAP_FACTORY, Runnable::run, ActionListener.wrap(buf -> {
                buf.close();
                fail("expected failure");
            }, e -> {
                failures.incrementAndGet();
                seenFailure.set(e);
            }));
            assertEquals(2, callCount.get());
            assertNotNull(run0Listener.get());
            assertNotNull(run1Listener.get());

            run0Listener.get().onFailure(rootCause);
            assertEquals(1, failures.get());
            assertSame("original failure must not be masked by synchronous sibling cancel", rootCause, seenFailure.get());
        }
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
