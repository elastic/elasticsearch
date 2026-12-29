/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsModule;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.BlockKey;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.DataAdmission;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.Kind;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.Layout;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.RangeKey;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.ReadLease;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.RotatingBloomDoorkeeper;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.SlabChannelFactory;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache.VerifiedChunkReader;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Unit and concurrency tests for hardened {@link DiskSlabByteCache} (Rev 4).
 */
public class DiskSlabByteCacheTests extends ESTestCase {

    private static FileChannel openDefault(Path path) throws IOException {
        return FileChannel.open(
            path,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.READ,
            StandardOpenOption.WRITE
        );
    }

    private static DiskSlabByteCache newCache(
        Path dir,
        Layout layout,
        long maxEntryBytes,
        long maxPendingWriteBytes,
        int queueCapacity,
        DataAdmission admission,
        int maxStreamingProducers,
        long maxStreamingHeapBytes,
        long pressureWindowNanos,
        LongSupplier nanoClock,
        DiskSlabByteCache.SlabDeleter deleter,
        SlabChannelFactory channelFactory
    ) throws IOException {
        return new DiskSlabByteCache(
            dir,
            layout,
            maxEntryBytes,
            maxPendingWriteBytes,
            queueCapacity,
            admission,
            maxStreamingProducers,
            maxStreamingHeapBytes,
            pressureWindowNanos,
            nanoClock,
            deleter,
            channelFactory
        );
    }

    private static DiskSlabByteCache newSimpleCache(Path dir, Layout layout, DataAdmission admission) throws IOException {
        return newCache(
            dir,
            layout,
            layout.metaSlabSizeBytes(),
            4L * 1024L * 1024L,
            1024,
            admission,
            DiskSlabByteCache.DEFAULT_MAX_PENDING_STREAMING_PRODUCERS,
            DiskSlabByteCache.DEFAULT_MAX_PENDING_STREAMING_HEAP_BYTES,
            TimeUnit.SECONDS.toNanos(5),
            System::nanoTime,
            Files::deleteIfExists,
            DiskSlabByteCacheTests::openDefault
        );
    }

    public void testDualRingIsolationDataFloodNeverEvictsMetadata() throws Exception {
        Path dir = createTempDir("disk-slab-dual-ring");
        StorageIdentity id = StorageIdentity.unique();
        Layout layout = new Layout(16 * 1024, 2, 8 * 1024, 2, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            FooterByteCache.Key metaKey = new FooterByteCache.Key(id, "s3://bucket/meta.parquet", 4096L, "v1");
            byte[] metaBytes = randomByteArrayOfLength(2048);
            cache.put(metaKey, metaBytes);
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(metaBytes, cache.get(metaKey));

            // Flood DATA ring with 10x its capacity.
            for (int i = 0; i < 40; i++) {
                RangeKey rk = new RangeKey(id, "s3://bucket/d" + i + ".parquet", "v1", 8192L, 0L, 4096);
                assertTrue(cache.offerAsync(rk, randomByteArrayOfLength(4096)));
            }
            cache.awaitPendingWritesForTests(5000);

            assertTrue("expected DATA evictions", cache.evictions() > 0);
            assertEquals(2, cache.physicalSlabCount(Kind.DATA));
            assertArrayEquals("METADATA entry must survive DATA flood", metaBytes, cache.get(metaKey));
        }
    }

    public void testSecondChanceRelocationAndNoResurrectionOnInvalidateOrReplace() throws Exception {
        Path dir = createTempDir("disk-slab-relocate");
        StorageIdentity id = StorageIdentity.unique();
        // 2 META slabs x 16 KiB -> relocationReserve = 4 KiB (25% cap), normal fill = 12 KiB/slab.
        Layout layout = new Layout(16 * 1024, 2, 0, 0, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            FooterByteCache.Key hotKey = new FooterByteCache.Key(id, "s3://bucket/hot.parquet", 4096L, "v1");
            FooterByteCache.Key coldKey = new FooterByteCache.Key(id, "s3://bucket/cold.parquet", 4096L, "v1");
            byte[] hotBytes = randomByteArrayOfLength(2048);
            byte[] coldBytes = randomByteArrayOfLength(2048);

            cache.put(hotKey, hotBytes);
            cache.put(coldKey, coldBytes);
            // Fill remaining 8 KiB of slab 0 so hotKey & coldKey live in oldest slab.
            for (int i = 0; i < 2; i++) {
                cache.put(new FooterByteCache.Key(id, "s3://bucket/s0-" + i, 4096L, "v1"), randomByteArrayOfLength(4096));
            }
            cache.awaitPendingWritesForTests(5000);

            // Touch hotKey so its hit bit is set; leave coldKey unhit.
            assertArrayEquals(hotBytes, cache.get(hotKey));

            // Fill slab 1 (12 KiB) and trigger wrap evicting slab 0.
            for (int i = 0; i < 3; i++) {
                cache.put(new FooterByteCache.Key(id, "s3://bucket/s1-" + i, 4096L, "v1"), randomByteArrayOfLength(4096));
            }
            cache.awaitPendingWritesForTests(5000);
            cache.put(new FooterByteCache.Key(id, "s3://bucket/s2-0", 4096L, "v1"), randomByteArrayOfLength(4096));
            cache.awaitPendingWritesForTests(5000);

            assertTrue("hotKey must be relocated", cache.relocations() >= 1);
            assertArrayEquals(hotBytes, cache.get(hotKey));
            assertNull("unhit coldKey must be evicted", cache.get(coldKey));
        }

        // Now verify concurrent invalidate mid-relocation never resurrects the key, and replacement keeps newer bytes.
        Path dir2 = createTempDir("disk-slab-relocate-race");
        CountDownLatch inRelocateRead = new CountDownLatch(1);
        CountDownLatch releaseRelocateRead = new CountDownLatch(1);
        AtomicBoolean triggerHook = new AtomicBoolean();
        AtomicInteger slabOpened = new AtomicInteger();
        SlabChannelFactory hookFactory = path -> {
            FileChannel raw = openDefault(path);
            int idx = slabOpened.getAndIncrement();
            if (idx == 0) {
                return new InterceptingFileChannel(raw) {
                    @Override
                    public int read(ByteBuffer dst, long position) throws IOException {
                        if (triggerHook.get() && position == 0L && dst.remaining() == 2048) {
                            triggerHook.set(false);
                            inRelocateRead.countDown();
                            try {
                                assertTrue(releaseRelocateRead.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return super.read(dst, position);
                    }
                };
            }
            return raw;
        };

        try (
            DiskSlabByteCache cache = newCache(
                dir2,
                layout,
                16 * 1024,
                4L * 1024L * 1024L,
                1024,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                hookFactory
            )
        ) {
            FooterByteCache.Key victim = new FooterByteCache.Key(id, "s3://bucket/victim.parquet", 4096L, "v1");
            byte[] v1 = randomByteArrayOfLength(2048);
            cache.put(victim, v1);
            cache.put(new FooterByteCache.Key(id, "s3://bucket/pad0", 4096L, "v1"), randomByteArrayOfLength(10 * 1024));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(v1, cache.get(victim));

            // Fill slab 1 to 12 KiB.
            cache.put(new FooterByteCache.Key(id, "s3://bucket/pad1", 4096L, "v1"), randomByteArrayOfLength(12 * 1024));
            cache.awaitPendingWritesForTests(5000);

            // Arm relocation intercept and trigger wrap.
            triggerHook.set(true);
            cache.put(new FooterByteCache.Key(id, "s3://bucket/pad2", 4096L, "v1"), randomByteArrayOfLength(4096));
            assertTrue("expected writer to enter relocation copy", inRelocateRead.await(5, TimeUnit.SECONDS));

            // Invalidate victim mid-relocation copy!
            cache.invalidate(victim);
            assertNull(cache.get(victim));

            releaseRelocateRead.countDown();
            cache.awaitPendingWritesForTests(5000);

            assertNull("invalidated key must NEVER be resurrected by relocation", cache.get(victim));
        }
    }

    public void testSecondChanceRelocationDoesNotOverwriteConcurrentReplacementOrExceedMaxSlabEntries() throws Exception {
        StorageIdentity id = StorageIdentity.unique();
        // 1. Replacement mid-relocation keeps newer bytes.
        Path dir = createTempDir("disk-slab-relocate-replace");
        Layout layout = new Layout(16 * 1024, 2, 0, 0, 4096, 256);
        CountDownLatch inRelocate = new CountDownLatch(1);
        CountDownLatch releaseRelocate = new CountDownLatch(1);
        AtomicBoolean arm = new AtomicBoolean();
        AtomicInteger opened = new AtomicInteger();
        SlabChannelFactory hookFactory = path -> {
            FileChannel raw = openDefault(path);
            if (opened.getAndIncrement() == 0) {
                return new InterceptingFileChannel(raw) {
                    @Override
                    public int read(ByteBuffer dst, long position) throws IOException {
                        if (arm.get() && position == 0L && dst.remaining() == 2048) {
                            arm.set(false);
                            inRelocate.countDown();
                            try {
                                assertTrue(releaseRelocate.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return super.read(dst, position);
                    }
                };
            }
            return raw;
        };

        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                16 * 1024,
                4L * 1024L * 1024L,
                1024,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                hookFactory
            )
        ) {
            FooterByteCache.Key target = new FooterByteCache.Key(id, "s3://bucket/target.parquet", 4096L, "v1");
            byte[] v1 = randomByteArrayOfLength(2048);
            byte[] v2 = randomByteArrayOfLength(2048);
            v2[0] = (byte) (v1[0] ^ 0xFF);
            cache.put(target, v1);
            cache.put(new FooterByteCache.Key(id, "s3://bucket/rpad0", 4096L, "v1"), randomByteArrayOfLength(10 * 1024));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(v1, cache.get(target));

            cache.put(new FooterByteCache.Key(id, "s3://bucket/rpad1", 4096L, "v1"), randomByteArrayOfLength(12 * 1024));
            cache.awaitPendingWritesForTests(5000);

            arm.set(true);
            cache.put(new FooterByteCache.Key(id, "s3://bucket/rpad2", 4096L, "v1"), randomByteArrayOfLength(4096));
            assertTrue(inRelocate.await(5, TimeUnit.SECONDS));

            // Queue replacement while relocation is paused, then let relocation finish.
            cache.put(target, v2);
            releaseRelocate.countDown();
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals("newer replacement must win over relocated slot", v2, cache.get(target));
        }

        // 2. Relocation respects maxSlabEntries on destination slab.
        Path dir2 = createTempDir("disk-slab-relocate-cap");
        Layout tightLayout = new Layout(16 * 1024, 2, 0, 0, 4096, 4);
        try (DiskSlabByteCache cache = newSimpleCache(dir2, tightLayout, DataAdmission.ALWAYS)) {
            // Fill slab 0 with 4 live hit entries (hits maxSlabEntries=4).
            FooterByteCache.Key[] s0 = new FooterByteCache.Key[4];
            for (int i = 0; i < 4; i++) {
                s0[i] = new FooterByteCache.Key(id, "s3://bucket/cap-s0-" + i, 4096L, "v1");
                cache.put(s0[i], randomByteArrayOfLength(512));
            }
            cache.awaitPendingWritesForTests(5000);
            for (FooterByteCache.Key k : s0) {
                assertNotNull(cache.get(k));
            }

            // Fill slab 1 with 4 live entries (hits maxSlabEntries=4).
            for (int i = 0; i < 4; i++) {
                cache.put(new FooterByteCache.Key(id, "s3://bucket/cap-s1-" + i, 4096L, "v1"), randomByteArrayOfLength(512));
            }
            cache.awaitPendingWritesForTests(5000);

            // Next write rotates slab 1 -> slab 2, attempting to relocate s0 into full slab 1.
            // Destination slab 1 already has 4 live entries (== maxSlabEntries), so 0 entries may relocate into it.
            cache.put(new FooterByteCache.Key(id, "s3://bucket/cap-s2-0", 4096L, "v1"), randomByteArrayOfLength(512));
            cache.awaitPendingWritesForTests(5000);
            assertEquals("relocation must stop when destination hits maxSlabEntries", 0L, cache.relocations());
        }
    }

    public void testOneSlabRingWrapSkipsRelocationAndLeaseRetainsPhysicalSlab() throws Exception {
        Path dir = createTempDir("disk-slab-one-slab-lease");
        StorageIdentity id = StorageIdentity.unique();
        // 1 META slab of 8 KiB.
        Layout layout = new Layout(8 * 1024, 1, 0, 0, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            FooterByteCache.Key k0 = new FooterByteCache.Key(id, "s3://bucket/k0", 4096L, "v1");
            byte[] b0 = randomByteArrayOfLength(4096);
            cache.put(k0, b0);
            cache.awaitPendingWritesForTests(5000);

            // Pin slab 0 with a ReadLease while wrapping.
            try (ReadLease lease = cache.tryAcquireMetadataRead(k0)) {
                assertNotNull(lease);
                assertTrue(cache.readInto(lease, ByteBuffer.allocate(4096)));

                // Next write exceeds slab 0 capacity while slab 0 is pinned -> dropped without exceeding maxSlabs=1!
                cache.put(new FooterByteCache.Key(id, "s3://bucket/k1", 4096L, "v1"), randomByteArrayOfLength(6000));
                cache.awaitPendingWritesForTests(5000);
                assertEquals(1, cache.physicalSlabCount(Kind.METADATA));
                assertEquals(0L, cache.relocations());
                assertTrue(cache.drops() >= 1);
                assertTrue("pinned-wrap drop must trigger write pressure", cache.isUnderWritePressure());
            }

            // Now that lease is released, wrap succeeds cleanly (without relocating on 1-slab ring).
            FooterByteCache.Key k2 = new FooterByteCache.Key(id, "s3://bucket/k2", 4096L, "v1");
            byte[] b2 = randomByteArrayOfLength(6000);
            cache.put(k2, b2);
            cache.awaitPendingWritesForTests(5000);
            assertEquals(1, cache.physicalSlabCount(Kind.METADATA));
            assertEquals(0L, cache.relocations());
            assertArrayEquals(b2, cache.get(k2));
        }
    }

    public void testWriteFullyLoopsOnShortWritesAndFailedBatchPublishesZeroSlots() throws Exception {
        Path dir = createTempDir("disk-slab-short-write");
        Path file = dir.resolve("short.bin");
        byte[] expected = randomByteArrayOfLength(1000);
        AtomicInteger writeCalls = new AtomicInteger();
        try (FileChannel ch = new InterceptingFileChannel(openDefault(file)) {
            @Override
            public int write(ByteBuffer src) throws IOException {
                writeCalls.incrementAndGet();
                int savedLimit = src.limit();
                int step = Math.min(137, src.remaining());
                src.limit(src.position() + step);
                try {
                    return super.write(src);
                } finally {
                    src.limit(savedLimit);
                }
            }
        }) {
            DiskSlabByteCache.writeFully(ch, ByteBuffer.wrap(expected), 0L);
            assertTrue("expected multiple short writes", writeCalls.get() > 1);
            ByteBuffer readBack = ByteBuffer.allocate(expected.length);
            assertEquals(expected.length, ch.read(readBack, 0L));
            assertArrayEquals(expected, readBack.array());
        }

        // Batch write IOException publishes 0 slots and releases all pendingWriteBytes / activeWrites.
        Path dir2 = createTempDir("disk-slab-batch-fail");
        AtomicBoolean failWrite = new AtomicBoolean(true);
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        try (
            DiskSlabByteCache cache = newCache(
                dir2,
                layout,
                16 * 1024,
                1024 * 1024,
                1024,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> new InterceptingFileChannel(openDefault(path)) {
                    @Override
                    public int write(ByteBuffer src) throws IOException {
                        if (failWrite.get()) {
                            throw new IOException("injected batch write failure");
                        }
                        return super.write(src);
                    }
                }
            )
        ) {
            StorageIdentity id = StorageIdentity.unique();
            for (int i = 0; i < 8; i++) {
                cache.put(new FooterByteCache.Key(id, "s3://bucket/fail-" + i, 4096L, "v1"), randomByteArrayOfLength(256));
            }
            cache.awaitPendingWritesForTests(5000);
            assertEquals(0, cache.indexSize());
            assertEquals(0L, cache.liveIndexedBytes());
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.activeWritesSizeForTests());
            assertTrue(cache.corruptOrIoErrors() >= 1);
            assertTrue(cache.isUnderWritePressure());

            // Subsequent write on new clean slab succeeds.
            failWrite.set(false);
            FooterByteCache.Key okKey = new FooterByteCache.Key(id, "s3://bucket/ok", 4096L, "v1");
            byte[] okBytes = randomByteArrayOfLength(256);
            cache.put(okKey, okBytes);
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(okBytes, cache.get(okKey));
        }
    }

    public void testStartupWipesAllThreeOwnedPrefixes() throws Exception {
        Path dir = createTempDir("disk-slab-wipe");
        Path legacy = Files.createFile(dir.resolve("slab-0.bin"));
        Path meta = Files.createFile(dir.resolve("meta-slab-1.bin"));
        Path data = Files.createFile(dir.resolve("data-slab-2.bin"));
        Path unrelated = Files.createFile(dir.resolve("keep-me.bin"));

        try (DiskSlabByteCache ignored = new DiskSlabByteCache(dir, 32L * 1024L * 1024L)) {
            assertFalse(Files.exists(legacy));
            assertFalse(Files.exists(meta));
            assertFalse(Files.exists(data));
            assertTrue(Files.exists(unrelated));
        }
    }

    public void testBoundedCloseDuringSlowWriteDoesNotDeadlock() throws Exception {
        Path dir = createTempDir("disk-slab-slow-close");
        CountDownLatch enteredWrite = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        DiskSlabByteCache cache = newCache(
            dir,
            layout,
            16 * 1024,
            1024 * 1024,
            1024,
            DataAdmission.ALWAYS,
            16,
            32L * 1024L * 1024L,
            TimeUnit.SECONDS.toNanos(5),
            System::nanoTime,
            Files::deleteIfExists,
            path -> new InterceptingFileChannel(openDefault(path)) {
                @Override
                public int write(ByteBuffer src) throws IOException {
                    enteredWrite.countDown();
                    try {
                        releaseWrite.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        throw new IOException("interrupted", e);
                    }
                    return super.write(src);
                }
            }
        );
        try {
            cache.put(new FooterByteCache.Key(StorageIdentity.unique(), "s3://bucket/slow", 4096L, "v1"), randomByteArrayOfLength(512));
            assertTrue(enteredWrite.await(5, TimeUnit.SECONDS));

            long start = System.nanoTime();
            cache.close();
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue("close() should complete promptly on interrupt, took " + elapsedMs + "ms", elapsedMs < 3000L);
            assertFalse(cache.writerThreadForTests().isAlive());
            assertTrue(cache.isReadExecutorTerminatedForTests());
            assertEquals(0, cache.physicalSlabCount());
        } finally {
            releaseWrite.countDown();
            cache.close();
        }
    }

    public void testDoorkeeperUniqueScanRejectRateAndRotation() {
        RotatingBloomDoorkeeper dk = new RotatingBloomDoorkeeper();
        StorageIdentity id = StorageIdentity.unique();
        int uniqueCount = 102_000;
        int falsePositives = 0;
        for (int i = 0; i < uniqueCount; i++) {
            RangeKey rk = new RangeKey(id, "s3://bucket/scan-" + i + ".parquet", "v" + (i & 7), 1_000_000L, i * 4096L, 4096);
            if (dk.shouldAdmit(rk)) {
                falsePositives++;
            }
        }
        double fpRate = (double) falsePositives / uniqueCount;
        assertTrue("expected < 3% FP rate on 102k unique keys, got " + fpRate, fpRate < 0.03);
        assertTrue("expected at least 1 rotation after 102k unique keys", dk.rotationCountForTests() >= 1);

        // Recently inserted key across rotation boundary must be admitted on 2nd touch.
        RangeKey recent = new RangeKey(id, "s3://bucket/scan-101999.parquet", "v7", 1_000_000L, 101_999L * 4096L, 4096);
        assertTrue("2nd touch across rotation must admit", dk.shouldAdmit(recent));
    }

    public void testDoorkeeperAppliesToBothOfferAsyncOverloads() throws Exception {
        Path dir = createTempDir("disk-slab-dk-overloads");
        StorageIdentity id = StorageIdentity.unique();
        Layout layout = new Layout(16 * 1024, 2, 64 * 1024, 2, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.SECOND_TOUCH)) {
            RangeKey k1 = new RangeKey(id, "s3://bucket/a.parquet", "v1", 4096L, 0L, 512);
            RangeKey k2 = new RangeKey(id, "s3://bucket/b.parquet", "v1", 4096L, 0L, 512);
            byte[] payload = randomByteArrayOfLength(512);

            // 1st touch rejected on both byte[] and ByteBuffer overloads.
            assertFalse(cache.offerAsync(k1, payload));
            assertFalse(cache.offerAsync(k2, ByteBuffer.wrap(payload)));
            assertEquals(2L, cache.doorkeeperRejects());

            // 2nd touch admitted on both overloads.
            assertTrue(cache.offerAsync(k1, payload));
            assertTrue(cache.offerAsync(k2, ByteBuffer.wrap(payload)));
            cache.awaitPendingWritesForTests(5000);
            assertEquals(2L, cache.writes());
        }
    }

    public void testBudgetAndSpaceScalingInvariants() {
        long giB = 1024L * 1024L * 1024L;
        long miB = 1024L * 1024L;
        assertEquals(0L, DiskSlabByteCache.computeEffectiveMaxBytes(giB, 10 * giB, giB));
        assertTrue(DiskSlabByteCache.computeEffectiveMaxBytes(10 * giB, 100 * giB, 50 * giB) <= 10 * giB);

        for (long budget : new long[] { 4 * miB, 32 * miB, 100 * giB }) {
            Layout l = DiskSlabByteCache.computeLayout(budget, true);
            assertTrue("budget exceeded at " + budget + ": " + l.totalPhysicalBytes(), l.totalPhysicalBytes() <= budget);
        }
    }

    public void testMaxSlabEntriesChurnCapAndGlobalMaxEntries() throws Exception {
        Path dir = createTempDir("disk-slab-churn-cap");
        StorageIdentity id = StorageIdentity.unique();
        // maxEntries = 8, maxSlabEntries = 4.
        Layout layout = new Layout(64 * 1024, 2, 64 * 1024, 2, 8, 4);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            // Repeated put -> invalidate -> put churn of small entries must stay bounded by maxSlabEntries via compact/rotate.
            for (int i = 0; i < 40; i++) {
                FooterByteCache.Key k = new FooterByteCache.Key(id, "s3://bucket/churn-" + i, 4096L, "v1");
                cache.put(k, randomByteArrayOfLength(128));
                cache.awaitPendingWritesForTests(5000);
                cache.invalidate(k);
            }
            assertTrue(
                "active slab entries must stay <= maxSlabEntries (4), got " + cache.activeSlabEntriesForTests(Kind.METADATA),
                cache.activeSlabEntriesForTests(Kind.METADATA) <= 4
            );
            assertEquals(0, cache.indexSize());
            assertEquals(0L, cache.liveIndexedBytes());

            // Global maxEntries (8) enforced across BOTH rings.
            for (int i = 0; i < 12; i++) {
                cache.put(new FooterByteCache.Key(id, "s3://bucket/m-" + i, 4096L, "v1"), randomByteArrayOfLength(256));
            }
            for (int i = 0; i < 12; i++) {
                cache.offerAsync(new RangeKey(id, "s3://bucket/d-" + i, "v1", 4096L, 0L, 256), randomByteArrayOfLength(256));
            }
            cache.awaitPendingWritesForTests(5000);
            assertTrue("global indexSize must stay <= 8, got " + cache.indexSize(), cache.indexSize() <= 8);
        }
    }

    public void testWrapSafeMonotonicTtlExpiryAndSkipsRelocation() throws Exception {
        Path dir = createTempDir("disk-slab-ttl-wrap");
        StorageIdentity id = StorageIdentity.unique();
        // Start just below Long.MAX_VALUE so TTL wraps across Long.MAX_VALUE -> negative.
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 500L);
        Layout layout = new Layout(16 * 1024, 2, 0, 0, 4096, 256);
        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                16 * 1024,
                1024 * 1024,
                1024,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                clock::get,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            byte[] payload = randomByteArrayOfLength(512);
            cache.offerMetadataAsync("ttl-key", payload, 1000L, null, null);
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(payload, cache.getMetadata("ttl-key"));

            // Advance past Long.MAX_VALUE wrap, still before expiry (expires at MAX_VALUE + 500).
            clock.set(Long.MAX_VALUE + 100L);
            assertArrayEquals(payload, cache.getMetadata("ttl-key"));

            // Advance past expiry.
            clock.set(Long.MAX_VALUE + 600L);
            assertNull("expired wrapped-TTL entry must miss", cache.getMetadata("ttl-key"));
            assertEquals(0, cache.indexSize());
        }
    }

    public void testStreamingProducerCapsOverrunAndVerifiedChunkReader() throws Exception {
        Path dir = createTempDir("disk-slab-streaming");
        CountDownLatch blockWriter = new CountDownLatch(1);
        CountDownLatch writerBlocked = new CountDownLatch(1);
        AtomicBoolean blockFirst = new AtomicBoolean(true);
        AtomicLong channelMaxWrittenPos = new AtomicLong();
        Layout layout = new Layout(128 * 1024, 2, 0, 0, 4096, 256);

        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                96 * 1024,
                64L * 1024L * 1024L,
                128,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(5),
                System::nanoTime,
                Files::deleteIfExists,
                path -> new InterceptingFileChannel(openDefault(path)) {
                    @Override
                    public int write(ByteBuffer src) throws IOException {
                        if (blockFirst.compareAndSet(true, false)) {
                            writerBlocked.countDown();
                            try {
                                blockWriter.await(5, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        long startPos = position();
                        int n = super.write(src);
                        channelMaxWrittenPos.accumulateAndGet(startPos + n, Math::max);
                        return n;
                    }
                }
            )
        ) {
            // Block writer thread with a normal metadata write.
            cache.offerMetadataAsync("blocker", randomByteArrayOfLength(128), 0L, null, null);
            assertTrue(writerBlocked.await(5, TimeUnit.SECONDS));

            // 1. Verify atomic streaming producer heap cap (32 MiB) & count cap (16).
            assertFalse(
                "single producer > 32 MiB heap cap must drop",
                cache.offerStreamingAsync("too-big-heap", 128, 33L * 1024L * 1024L, 0L, null, sink -> sink.write(new byte[128], 0, 128))
            );
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(0L, cache.pendingStreamingHeapBytes());

            for (int i = 0; i < 16; i++) {
                assertTrue(cache.offerStreamingAsync("p-" + i, 128, 1024L, 0L, null, sink -> sink.write(new byte[128], 0, 128)));
            }
            assertEquals(16, cache.pendingStreamingProducers());
            assertEquals(16 * 1024L, cache.pendingStreamingHeapBytes());
            assertFalse(
                "17th streaming producer must drop",
                cache.offerStreamingAsync("p-16", 128, 1024L, 0L, null, sink -> sink.write(new byte[128], 0, 128))
            );

            // Release writer and verify all reservations drop back to 0.
            blockWriter.countDown();
            cache.awaitPendingWritesForTests(5000);
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(0L, cache.pendingStreamingHeapBytes());
            assertEquals(0L, cache.pendingWriteBytes());

            // 2. Verify CountingBoundedSink rejects overrun before any extra byte reaches FileChannel.
            long beforeOverrunPos = channelMaxWrittenPos.get();
            assertTrue(cache.offerStreamingAsync("overrun", 100, 1024L, 0L, null, sink -> { sink.write(new byte[101], 0, 101); }));
            cache.awaitPendingWritesForTests(5000);
            assertEquals("overrun must write 0 bytes to FileChannel", beforeOverrunPos, channelMaxWrittenPos.get());
            assertNull(cache.getMetadata("overrun"));

            // 3. Verify underrun publishes 0 slots.
            assertTrue(cache.offerStreamingAsync("underrun", 200, 1024L, 0L, null, sink -> sink.write(new byte[100], 0, 100)));
            cache.awaitPendingWritesForTests(5000);
            assertNull(cache.getMetadata("underrun"));

            // 4. VerifiedChunkReader round-trip, early close, and CRC verification release lease.
            byte[] valid = randomByteArrayOfLength(70_000);
            assertTrue(
                cache.offerStreamingAsync("valid-stream", valid.length, 4096L, 0L, null, sink -> sink.write(valid, 0, valid.length))
            );
            cache.awaitPendingWritesForTests(5000);
            ReadLease lease = cache.tryAcquireMetadataRead("valid-stream");
            assertNotNull(lease);
            try (VerifiedChunkReader reader = cache.openChunkReader(lease)) {
                ByteBuffer out = ByteBuffer.allocate(valid.length);
                ByteBuffer chunk = ByteBuffer.allocate(16 * 1024);
                while (true) {
                    chunk.clear();
                    int n = reader.read(chunk);
                    if (n < 0) {
                        break;
                    }
                    chunk.flip();
                    out.put(chunk);
                }
                assertTrue(reader.verifyExactEofAndCrc());
                assertArrayEquals(valid, out.array());
            }
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(0L, cache.pendingStreamingHeapBytes());

            // 5. VerifiedChunkReader closes lease on CRC mismatch and invalidates only matching slot.
            byte[] corruptTarget = randomByteArrayOfLength(1024);
            assertTrue(
                cache.offerStreamingAsync(
                    "corrupt-stream",
                    corruptTarget.length,
                    1024L,
                    0L,
                    null,
                    sink -> sink.write(corruptTarget, 0, corruptTarget.length)
                )
            );
            cache.awaitPendingWritesForTests(5000);
            ReadLease corruptLease = cache.tryAcquireMetadataRead("corrupt-stream");
            assertNotNull(corruptLease);
            Path slabFile = cache.slabPathForTests(0);
            assertNotNull(slabFile);
            try (FileChannel ch = FileChannel.open(slabFile, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, ch.size() - 1);
                one.flip();
                one.put(0, (byte) (one.get(0) ^ 0xFF));
                ch.write(one, ch.size() - 1);
            }
            try (VerifiedChunkReader reader = cache.openChunkReader(corruptLease)) {
                ByteBuffer buf = ByteBuffer.allocate(corruptTarget.length);
                while (reader.read(buf) > 0) {
                    // consume
                }
                assertFalse("CRC mismatch must fail verification", reader.verifyExactEofAndCrc());
            }
            assertNull("corrupt slot must be invalidated", cache.getMetadata("corrupt-stream"));
            assertNotNull("unrelated valid entry must remain", cache.getMetadata("valid-stream"));
        }
    }

    public void testCacheInsertionObserverSinglePostWriteAttribution() throws Exception {
        Path dir = createTempDir("disk-slab-observer");
        StorageIdentity id = StorageIdentity.unique();
        AtomicInteger inserted = new AtomicInteger();
        CacheInsertionObserver observer = new CacheInsertionObserver() {
            @Override
            public void onListingInserted() {}

            @Override
            public void onSchemaInserted() {}

            @Override
            public void onFooterBytesInserted() {
                inserted.incrementAndGet();
            }

            @Override
            public void onParsedFooterInserted() {}
        };
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            FooterByteCache.Key dup = new FooterByteCache.Key(id, "s3://bucket/dup.parquet", 4096L, "v1");
            try (Releasable ignored = CacheInsertionObserver.activate(observer)) {
                assertFalse(
                    "putWithResult must always return false for async disk cache",
                    cache.putWithResult(dup, randomByteArrayOfLength(512))
                );
                assertFalse(cache.putWithResult(dup, randomByteArrayOfLength(512)));
            }
            cache.awaitPendingWritesForTests(5000);
            assertEquals("duplicate queued puts must credit exactly once post-write", 1, inserted.get());
        }
    }

    public void testWritePressureSignalForQueueAndPressureEvent() throws Exception {
        Path dir = createTempDir("disk-slab-pressure");
        AtomicLong clock = new AtomicLong(1000L);
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                16 * 1024,
                1024,
                16,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                500L,
                clock::get,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            assertFalse(cache.isUnderWritePressure());
            cache.triggerPressureForTests();
            assertTrue(cache.isUnderWritePressure());
            clock.addAndGet(600L);
            assertFalse("pressure window should expire", cache.isUnderWritePressure());
        }
    }

    /**
     * P2-1: completed streaming tasks in a multi-task batch must drop their producer references
     * before releasing their streaming budget so a blocked subsequent task cannot cause more than
     * the charged budget to remain strongly reachable.
     */
    public void testStreamingProducerReleasedBeforeBatchEnds() throws Exception {
        Path dir = createTempDir("disk-slab-p2-1");
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        long halfBudget = 16L * 1024L * 1024L;
        CountDownLatch task2Entered = new CountDownLatch(1);
        CountDownLatch releaseTask2 = new CountDownLatch(1);
        CountDownLatch task1Done = new CountDownLatch(1);

        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                16 * 1024,
                1024 * 1024,
                16,
                DataAdmission.ALWAYS,
                2,
                32L * 1024L * 1024L,
                1000L,
                System::nanoTime,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            byte[] payload = randomByteArrayOfLength(512);
            DiskSlabByteCache.StreamingWriter producer1 = sink -> {
                sink.write(payload, 0, payload.length);
                task1Done.countDown();
            };
            WeakReference<DiskSlabByteCache.StreamingWriter> ref1 = new WeakReference<>(producer1);
            assertTrue(cache.offerStreamingAsync("s1", payload.length, halfBudget, 0L, null, producer1));
            producer1 = null;
            assertTrue(cache.offerStreamingAsync("s2", payload.length, halfBudget, 0L, null, sink -> {
                task2Entered.countDown();
                try {
                    releaseTask2.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
                sink.write(payload, 0, payload.length);
            }));
            assertTrue(task1Done.await(5, TimeUnit.SECONDS));
            assertTrue(task2Entered.await(5, TimeUnit.SECONDS));

            // Producer 1's reservation was released; producer 3 can enqueue while producer 2 is blocked.
            assertEquals(1, cache.pendingStreamingProducers());
            assertEquals(halfBudget, cache.pendingStreamingHeapBytes());
            assertTrue(
                cache.offerStreamingAsync("s3", payload.length, halfBudget, 0L, null, sink -> sink.write(payload, 0, payload.length))
            );

            // Producer 1 must no longer be strongly retained by the in-progress batch.
            for (int i = 0; i < 20 && ref1.get() != null; i++) {
                System.gc();
                Thread.sleep(25);
            }
            assertNull("completed streaming producer must be cleared before releasing its budget", ref1.get());

            releaseTask2.countDown();
            cache.awaitPendingWritesForTests(5000);
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(0L, cache.pendingStreamingHeapBytes());
        }
    }

    /**
     * P2-2: a DATA ring flood at the global {@code maxEntries} cap must never evict warmed METADATA entries.
     */
    public void testDataFloodAtGlobalEntryCapNeverEvictsMetadata() throws Exception {
        Path dir = createTempDir("disk-slab-p2-2");
        StorageIdentity id = StorageIdentity.unique();
        Layout layout = new Layout(64 * 1024, 2, 16 * 1024, 2, 3, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            byte[] m1 = randomByteArrayOfLength(512);
            byte[] m2 = randomByteArrayOfLength(512);
            assertTrue(cache.offerMetadataAsync("meta-1", m1, 0L, null, null));
            assertTrue(cache.offerMetadataAsync("meta-2", m2, 0L, null, null));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(m1, cache.getMetadata("meta-1"));
            assertArrayEquals(m2, cache.getMetadata("meta-2"));

            for (int i = 0; i < 40; i++) {
                RangeKey rk = new RangeKey(id, "s3://bucket/data-" + i + ".parquet", "v1", 4096L, 0L, 1024);
                cache.offerAsync(rk, randomByteArrayOfLength(1024));
                cache.awaitPendingWritesForTests(5000);
            }
            assertTrue("index must stay within global maxEntries", cache.indexSize() <= 3);
            assertArrayEquals("DATA flood must never evict METADATA", m1, cache.getMetadata("meta-1"));
            assertArrayEquals("DATA flood must never evict METADATA", m2, cache.getMetadata("meta-2"));
        }
    }

    /**
     * P3-1: a failed relocation CAS after a completed physical copy must still count toward the
     * 25% slab relocation allowance.
     */
    public void testFailedRelocationCasStillCountsTowardQuarterSlabAllowance() throws Exception {
        Path dir = createTempDir("disk-slab-p3-1");
        Layout layout = new Layout(4096, 2, 0, 0, 64, 16);
        AtomicBoolean triggerInvalidate = new AtomicBoolean();
        AtomicBoolean invalidated = new AtomicBoolean();
        DiskSlabByteCache[] holder = new DiskSlabByteCache[1];
        SlabChannelFactory hookFactory = path -> {
            FileChannel delegate = openDefault(path);
            if (path.getFileName().toString().equals("meta-slab-0.bin")) {
                return new InterceptingFileChannel(delegate) {
                    @Override
                    public int read(ByteBuffer dst, long position) throws IOException {
                        int n = super.read(dst, position);
                        if (triggerInvalidate.get() && position == 0L && invalidated.compareAndSet(false, true)) {
                            holder[0].invalidate("m0");
                        }
                        return n;
                    }
                };
            }
            return delegate;
        };
        try (
            DiskSlabByteCache cache = newCache(
                dir,
                layout,
                2048,
                1024 * 1024,
                16,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                1000L,
                System::nanoTime,
                Files::deleteIfExists,
                hookFactory
            )
        ) {
            holder[0] = cache;
            for (int i = 0; i < 4; i++) {
                assertTrue(cache.offerMetadataAsync("m" + i, randomByteArrayOfLength(1024), 0L, null, null));
            }
            cache.awaitPendingWritesForTests(5000);
            // Mark both m0 and m1 as verified hits.
            assertNotNull(cache.getMetadata("m0"));
            assertNotNull(cache.getMetadata("m1"));

            // Fill slab 2 and trigger rotation of slab 1 -> m0 is invalidated mid-relocation (CAS fails),
            // but its 1024B copy already consumed the full 25% (1024B) allowance so m1 must not relocate.
            triggerInvalidate.set(true);
            for (int i = 4; i < 9; i++) {
                assertTrue(cache.offerMetadataAsync("m" + i, randomByteArrayOfLength(1024), 0L, null, null));
            }
            cache.awaitPendingWritesForTests(5000);
            assertTrue("expected mid-relocation invalidation hook to fire", invalidated.get());
            assertEquals("failed-CAS relocation must consume the full 25% allowance", 0L, cache.relocations());
        }
    }

    /**
     * P3-2: reading the final bytes of a {@link VerifiedChunkReader} must release the underlying
     * {@link ReadLease} immediately at EOF while still allowing subsequent {@link VerifiedChunkReader#verifyExactEofAndCrc()}.
     */
    public void testChunkReaderReleasesLeaseImmediatelyAtEofBeforeVerification() throws Exception {
        Path dir = createTempDir("disk-slab-p3-2");
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 4096, 256);
        try (DiskSlabByteCache cache = newSimpleCache(dir, layout, DataAdmission.ALWAYS)) {
            byte[] payload = randomByteArrayOfLength(1024);
            assertTrue(cache.offerMetadataAsync("eof-key", payload, 0L, null, null));
            cache.awaitPendingWritesForTests(5000);

            ReadLease lease = cache.tryAcquireMetadataRead("eof-key");
            assertNotNull(lease);
            int refWhileOpen = lease.slabRefCountForTests();
            assertEquals(2, refWhileOpen);
            try (VerifiedChunkReader reader = cache.openChunkReader(lease)) {
                ByteBuffer dst = ByteBuffer.allocate(payload.length);
                while (dst.hasRemaining()) {
                    assertTrue(reader.read(dst) > 0);
                }
                assertEquals("lease must be released immediately at EOF", refWhileOpen - 1, lease.slabRefCountForTests());
                assertTrue("CRC verification must still succeed after EOF lease release", reader.verifyExactEofAndCrc());
            }
            assertEquals(refWhileOpen - 1, lease.slabRefCountForTests());
        }
    }

    /**
     * P2 (#171435): runtime disk headroom gating must stop new slab allocation once usable space
     * drops below the effective low watermark headroom without failing callers, while preserving
     * already-indexed slabs.
     */
    public void testRuntimeHeadroomGateStopsNewSlabGrowthWithoutFailingQueries() throws Exception {
        Path dir = createTempDir("disk-slab-headroom");
        Layout layout = new Layout(4096, 4, 0, 0, 64, 16);
        long total = 100L * 1024L * 1024L * 1024L;
        long requiredHeadroom = 15L * 1024L * 1024L * 1024L;
        AtomicLong usable = new AtomicLong(50L * 1024L * 1024L * 1024L);
        DiskSlabByteCache.DiskSpaceProbe probe = new DiskSlabByteCache.DiskSpaceProbe() {
            @Override
            public long usableBytes() {
                return usable.get();
            }

            @Override
            public long totalBytes() {
                return total;
            }

            @Override
            public long requiredHeadroomBytes(long totalBytes) {
                return requiredHeadroom;
            }
        };
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                layout,
                2048,
                64 * 1024,
                64,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(1),
                System::nanoTime,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault,
                probe
            )
        ) {
            byte[] first = randomByteArrayOfLength(1024);
            assertTrue(cache.offerMetadataAsync("first", first, 0L, null, null));
            cache.awaitPendingWritesForTests(5000);
            assertArrayEquals(first, cache.getMetadata("first"));

            // Simulate index growth pushing usable space to the effective watermark headroom.
            usable.set(requiredHeadroom);
            for (int i = 0; i < 8; i++) {
                cache.offerMetadataAsync("grow-" + i, randomByteArrayOfLength(1024), 0L, null, null);
            }
            cache.awaitPendingWritesForTests(5000);
            assertNull("write that fits in active slab must not land at headroom", cache.getMetadata("grow-0"));
            assertFalse("slab 1 must not open when usable space is at headroom", Files.exists(dir.resolve("meta-slab-1.bin")));
            assertTrue("pressure event must be recorded when headroom blocks slab growth", cache.isUnderWritePressure());
            assertTrue("refused writes must count as drops", cache.drops() >= 8L);
            assertArrayEquals("existing slab 0 entry must stay readable", first, cache.getMetadata("first"));
        }
    }

    /**
     * P3 (PR4): {@code 0L} is a valid monotonic deadline when {@code hasExpiry} is {@code true},
     * whereas {@code hasExpiry == false} never expires even when {@code expiresAtNanos == 0L}.
     */
    public void testZeroDeadlineExpiresAtClockZero() throws Exception {
        Path dir = createTempDir("disk-slab-zero-deadline");
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 64, 16);
        AtomicLong clock = new AtomicLong(-TimeUnit.SECONDS.toNanos(10));
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                layout,
                512L * 1024L,
                4L * 1024L * 1024L,
                64,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(1),
                clock::get,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            byte[] payload = randomByteArrayOfLength(64);
            assertTrue(
                cache.offerStreamingAsync(
                    "exp-zero",
                    payload.length,
                    256L,
                    true,
                    0L,
                    1L,
                    null,
                    sink -> sink.write(payload, 0, payload.length)
                )
            );
            assertTrue(
                cache.offerStreamingAsync(
                    "no-exp",
                    payload.length,
                    256L,
                    false,
                    0L,
                    1L,
                    null,
                    sink -> sink.write(payload, 0, payload.length)
                )
            );
            assertTrue(cache.offerMetadataAsync("meta-zero", payload, TimeUnit.SECONDS.toNanos(10), null, null));
            cache.awaitPendingWritesForTests(5000);

            try (
                ReadLease l1 = cache.tryAcquireMetadataRead("exp-zero");
                ReadLease l2 = cache.tryAcquireMetadataRead("no-exp");
                ReadLease l3 = cache.tryAcquireMetadataRead("meta-zero")
            ) {
                assertNotNull(l1);
                assertTrue(l1.hasExpiry());
                assertEquals(0L, l1.expiresAtNanos());
                assertNotNull(l2);
                assertFalse(l2.hasExpiry());
                assertNotNull(l3);
                assertTrue(l3.hasExpiry());
                assertEquals(0L, l3.expiresAtNanos());
            }

            clock.set(0L);
            assertNull(
                "streaming entry with hasExpiry=true and deadline=0 must expire at clock=0",
                cache.tryAcquireMetadataRead("exp-zero")
            );
            assertNull("metadata entry expiring at clock=0 must expire at clock=0", cache.tryAcquireMetadataRead("meta-zero"));
            try (ReadLease l2 = cache.tryAcquireMetadataRead("no-exp")) {
                assertNotNull("entry with hasExpiry=false must not expire at clock=0", l2);
            }
            clock.set(TimeUnit.SECONDS.toNanos(100));
            try (ReadLease l2 = cache.tryAcquireMetadataRead("no-exp")) {
                assertNotNull("entry with hasExpiry=false must not expire at clock=100s", l2);
            }
        }
    }

    public void testTicketPublishFenceBoundaries() throws Exception {
        Path dir = createTempDir("disk-slab-ticket-fence");
        AtomicLong clock = new AtomicLong(1_000L);
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 64, 16);
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                layout,
                512L * 1024L,
                4L * 1024L * 1024L,
                64,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(1),
                clock::get,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            byte[] p1 = randomByteArrayOfLength(64);
            byte[] p2 = randomByteArrayOfLength(64);
            byte[] p3 = randomByteArrayOfLength(64);

            // Equal ticket on live unexpired slot must be rejected and keep the original slot.
            assertTrue(
                cache.offerStreamingAsync("eq-live", p1.length, 256L, true, 10_000L, 5L, null, sink -> sink.write(p1, 0, p1.length))
            );
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(1L, cache.writes());
            try (ReadLease live = cache.tryAcquireMetadataRead("eq-live")) {
                assertNotNull(live);
                assertTrue(
                    cache.offerStreamingAsync("eq-live", p2.length, 256L, true, 20_000L, 5L, null, sink -> sink.write(p2, 0, p2.length))
                );
                cache.awaitPendingWritesForTests(5_000);
                assertEquals(0L, cache.pendingWriteBytes());
                assertEquals(0, cache.pendingStreamingProducers());
                assertEquals(1L, cache.writes());
                assertTrue("equal-ticket live slot must stay current", cache.isLeaseCurrent(live));
            }
            assertArrayEquals(p1, cache.getMetadata("eq-live"));

            // Equal ticket on expired slot must allow an unexpired replacement with the same ticket.
            clock.set(10_000L);
            assertTrue(
                cache.offerStreamingAsync("eq-live", p2.length, 256L, true, 20_000L, 5L, null, sink -> sink.write(p2, 0, p2.length))
            );
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(2L, cache.writes());
            assertArrayEquals(p2, cache.getMetadata("eq-live"));

            // Strictly newer ticket, even when expired, must still reject an older ticket.
            clock.set(25_000L);
            assertTrue(
                cache.offerStreamingAsync("eq-live", p3.length, 256L, true, 40_000L, 4L, null, sink -> sink.write(p3, 0, p3.length))
            );
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.pendingStreamingProducers());
            assertEquals(2L, cache.writes());
            try (ReadLease unexpected = cache.tryAcquireMetadataRead("eq-live")) {
                assertNull("older ticket must not overwrite an expired newer ticket", unexpected);
            }

            // Unticketed (ticket == 0) metadata writes continue to overwrite normally.
            assertTrue(cache.offerMetadataAsync("zero-ticket", p1, 0L, null, null));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(3L, cache.writes());
            assertTrue(cache.offerMetadataAsync("zero-ticket", p2, 0L, null, null));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(4L, cache.writes());
            assertArrayEquals(p2, cache.getMetadata("zero-ticket"));
        }
    }

    /**
     * Regression for PR #171506 comment 5032199216: a duplicate streaming write carrying a ticket
     * that is already live and unexpired in an earlier unpinned slab must skip before
     * {@code ensureActiveSlab} rotates and evicts that slab, while releasing all producer budgets
     * and invoking {@link DiskSlabByteCache.PublishAction#onAborted()}. A strictly newer ticket must still rotate
     * and replace the entry.
     */
    public void testDuplicateStreamingTicketSkipsBeforeSlabRotation() throws Exception {
        Path dir = createTempDir("disk-slab-dup-ticket-rotate");
        AtomicLong clock = new AtomicLong(1_000L);
        Layout layout = new Layout(64 * 1024, 2, 0, 0, 64, 1);
        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                layout,
                512L * 1024L,
                4L * 1024L * 1024L,
                64,
                DataAdmission.ALWAYS,
                16,
                32L * 1024L * 1024L,
                TimeUnit.SECONDS.toNanos(1),
                clock::get,
                Files::deleteIfExists,
                DiskSlabByteCacheTests::openDefault
            )
        ) {
            byte[] p1 = randomByteArrayOfLength(64);
            byte[] p2 = randomByteArrayOfLength(64);
            byte[] p3 = randomByteArrayOfLength(64);

            // Slab 1 holds k1 (unpinned, ticket 5); slab 2 holds filler (ticket 6).
            assertTrue(cache.offerStreamingAsync("k1", p1.length, 256L, true, 10_000L, 5L, null, sink -> sink.write(p1, 0, p1.length)));
            cache.awaitPendingWritesForTests(5_000);
            assertTrue(cache.offerStreamingAsync("filler", p2.length, 256L, true, 10_000L, 6L, null, sink -> sink.write(p2, 0, p2.length)));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(2L, cache.writes());
            assertEquals(0L, cache.evictions());
            assertEquals(0L, cache.drops());

            // Duplicate ticket 5 on full 2-slab ring would evict slab 1 if ensureActiveSlab ran first.
            AtomicInteger dupProducerCalls = new AtomicInteger();
            AtomicInteger dupPublishCalls = new AtomicInteger();
            AtomicInteger dupAbortCalls = new AtomicInteger();
            CountDownLatch dupAborted = new CountDownLatch(1);
            DiskSlabByteCache.PublishAction dupAction = new DiskSlabByteCache.PublishAction() {
                @Override
                public void publish(Runnable commit) {
                    dupPublishCalls.incrementAndGet();
                    commit.run();
                }

                @Override
                public void onAborted() {
                    dupAbortCalls.incrementAndGet();
                    dupAborted.countDown();
                }
            };
            assertTrue(cache.offerStreamingAsync("k1", p3.length, 256L, true, 20_000L, 5L, dupAction, sink -> {
                dupProducerCalls.incrementAndGet();
                sink.write(p3, 0, p3.length);
            }));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals("duplicate ticket must skip before streaming producer runs", 0, dupProducerCalls.get());
            assertEquals("duplicate ticket must skip before publishAction.publish", 0, dupPublishCalls.get());
            assertTrue("duplicate ticket skip must complete publishAction.onAborted", dupAborted.await(5, TimeUnit.SECONDS));
            assertEquals("duplicate ticket skip must invoke publishAction.onAborted", 1, dupAbortCalls.get());
            assertEquals("duplicate ticket must not rotate/evict original slab", 0L, cache.evictions());
            assertEquals(2L, cache.writes());
            assertEquals(0L, cache.drops());
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.pendingStreamingProducers());
            assertArrayEquals(p1, cache.getMetadata("k1"));

            // Strictly newer ticket 7 must still rotate, evict slab 1, and publish replacement.
            AtomicInteger newerProducerCalls = new AtomicInteger();
            assertTrue(cache.offerStreamingAsync("k1", p3.length, 256L, true, 20_000L, 7L, null, sink -> {
                newerProducerCalls.incrementAndGet();
                sink.write(p3, 0, p3.length);
            }));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(1, newerProducerCalls.get());
            assertEquals(1L, cache.evictions());
            assertEquals(3L, cache.writes());
            assertEquals(0L, cache.drops());
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(0, cache.pendingStreamingProducers());
            assertArrayEquals(p3, cache.getMetadata("k1"));
        }
    }

    public void testDataAdmissionSettingParsing() {
        assertEquals(DataAdmission.SECOND_TOUCH, DataAdmission.parse("second_touch"));
        assertEquals(DataAdmission.ALWAYS, DataAdmission.parse("always"));
        assertEquals(DataAdmission.SECOND_TOUCH, DataAdmission.parse("SECOND_TOUCH"));
        assertThrows(IllegalArgumentException.class, () -> DataAdmission.parse("invalid"));
        Settings s = Settings.builder().put(ExternalSourceCacheSettings.DISK_CACHE_DATA_ADMISSION.getKey(), "always").build();
        assertEquals("always", ExternalSourceCacheSettings.DISK_CACHE_DATA_ADMISSION.get(s));
    }

    public void testBlockSizeSettingValidation() {
        assertEquals(2L * 1024L * 1024L, ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.get(Settings.EMPTY).getBytes());

        for (String valid : List.of("1mb", "2mb", "4mb")) {
            Settings s = Settings.builder().put(ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.getKey(), valid).build();
            assertEquals(valid, ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.get(s).getStringRep());
        }
        for (String invalid : List.of("512kb", "3mb", "8mb", "16mb", "0b")) {
            Settings s = Settings.builder().put(ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.getKey(), invalid).build();
            assertThrows(IllegalArgumentException.class, () -> ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.get(s));
        }

        // Setting must be registered in ExternalSourceCacheSettings.settings().
        Setting<?>[] settingsArray = ExternalSourceCacheSettings.settings().toArray(Setting<?>[]::new);
        assertNotNull(
            new SettingsModule(
                Settings.builder().put(ExternalSourceCacheSettings.DISK_CACHE_BLOCK_SIZE.getKey(), "4mb").build(),
                settingsArray
            )
        );
    }

    public void testBlockKeyWriteDedupReadSliceIntoAndDoorkeeperDomainSeparation() throws Exception {
        Path dir = createTempDir("disk-cache-block-key");
        int blockSize = 4096;
        StorageIdentity id = StorageIdentity.unique();
        long fileLength = blockSize + 1000L; // block 0 = 4096, block 1 = 1000 (short EOF block)
        BlockKey block0 = new BlockKey(id, "s3://b/f.parquet", "v1", fileLength, 0L);
        BlockKey block1 = new BlockKey(id, "s3://b/f.parquet", "v1", fileLength, 1L);
        byte[] data0 = randomByteArrayOfLength(blockSize);
        byte[] data1 = randomByteArrayOfLength(1000);

        try (
            DiskSlabByteCache cache = new DiskSlabByteCache(
                dir,
                new Layout(64 * 1024, 2, 64 * 1024, 2, 4096, 1024),
                16 * 1024,
                512 * 1024,
                1024,
                DataAdmission.ALWAYS,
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
            )
        ) {
            // Wrong length rejected before enqueueing.
            assertFalse(cache.offerBlockAsync(block0, ByteBuffer.wrap(new byte[blockSize - 1])));
            assertFalse(cache.offerBlockAsync(block1, ByteBuffer.wrap(new byte[blockSize])));

            assertTrue(cache.offerBlockAsync(block0, ByteBuffer.wrap(data0)));
            // Immediate re-offer before writer drains must be deduped via activeWrites or live index.
            assertFalse(cache.offerBlockAsync(block0, ByteBuffer.wrap(data0)));
            assertTrue(cache.offerBlockAsync(block1, ByteBuffer.wrap(data1)));
            cache.awaitPendingWritesForTests(5_000);
            assertEquals(0L, cache.pendingWriteBytes());
            assertEquals(2L, cache.writes());

            // Cheap write dedup skips already-indexed live block.
            assertFalse(cache.offerBlockAsync(block0, ByteBuffer.wrap(data0)));
            assertEquals(2L, cache.writes());

            // Partial readSliceInto verifies full CRC32C via breaker-tracked scratchFactory and releases buffer.
            AtomicInteger scratchAllocations = new AtomicInteger();
            AtomicInteger openScratchBuffers = new AtomicInteger();
            DirectBufferFactory trackingFactory = len -> {
                scratchAllocations.incrementAndGet();
                openScratchBuffers.incrementAndGet();
                return new DirectReadBuffer(ByteBuffer.allocate(len), openScratchBuffers::decrementAndGet);
            };
            try (ReadLease lease = cache.tryAcquireRead(block0)) {
                assertNotNull(lease);
                ByteBuffer dst = ByteBuffer.allocate(500);
                assertTrue(cache.readSliceInto(lease, 123, 500, dst, trackingFactory));
                dst.flip();
                byte[] got = new byte[500];
                dst.get(got);
                assertArrayEquals(Arrays.copyOfRange(data0, 123, 623), got);
            }
            assertEquals(1, scratchAllocations.get());
            assertEquals(0, openScratchBuffers.get());

            // Scratch allocation IOException fails open without evicting or marking the slot corrupt.
            DirectBufferFactory failingFactory = len -> { throw new IOException("scratch oom"); };
            try (ReadLease lease = cache.tryAcquireRead(block0)) {
                assertNotNull(lease);
                assertFalse(cache.readSliceInto(lease, 123, 500, ByteBuffer.allocate(500), failingFactory));
            }
            assertTrue("slot must stay valid after scratch allocation failure", cache.hasBlockEntry(block0));

            // Oddly-limited oversized scratch buffer is normalized by allocateWritableWindow.
            DirectBufferFactory oddlyLimitedFactory = len -> {
                openScratchBuffers.incrementAndGet();
                ByteBuffer raw = ByteBuffer.allocate(len + 17);
                raw.position(3).limit(10);
                return new DirectReadBuffer(raw, openScratchBuffers::decrementAndGet);
            };
            try (ReadLease lease = cache.tryAcquireRead(block0)) {
                assertNotNull(lease);
                ByteBuffer dst = ByteBuffer.allocate(500);
                assertTrue(cache.readSliceInto(lease, 123, 500, dst, oddlyLimitedFactory));
                dst.flip();
                byte[] got = new byte[500];
                dst.get(got);
                assertArrayEquals(Arrays.copyOfRange(data0, 123, 623), got);
            }
            assertEquals(0, openScratchBuffers.get());

            // Read-only scratch buffer is rejected and released by allocateWritableWindow without evicting the slot.
            DirectBufferFactory readOnlyFactory = len -> {
                openScratchBuffers.incrementAndGet();
                return new DirectReadBuffer(ByteBuffer.allocate(len).asReadOnlyBuffer(), openScratchBuffers::decrementAndGet);
            };
            try (ReadLease lease = cache.tryAcquireRead(block0)) {
                assertNotNull(lease);
                assertFalse(cache.readSliceInto(lease, 123, 500, ByteBuffer.allocate(500), readOnlyFactory));
            }
            assertEquals(0, openScratchBuffers.get());
            assertTrue("slot must stay valid after read-only scratch rejection", cache.hasBlockEntry(block0));

            // Full readSliceInto on EOF short block delegates directly to readInto (zero scratch allocation).
            try (ReadLease lease = cache.tryAcquireRead(block1)) {
                assertNotNull(lease);
                ByteBuffer dst = ByteBuffer.allocate(1000);
                assertTrue(cache.readSliceInto(lease, 0, 1000, dst, trackingFactory));
                dst.flip();
                byte[] got = new byte[1000];
                dst.get(got);
                assertArrayEquals(data1, got);
            }
            assertEquals(1, scratchAllocations.get());
            assertEquals(0, openScratchBuffers.get());
        }

        // Doorkeeper domain separation: admitting a RangeKey must not admit a BlockKey (first touch rejected).
        RotatingBloomDoorkeeper dk = new RotatingBloomDoorkeeper();
        RangeKey rk = new RangeKey(id, "s3://b/f.parquet", "v1", fileLength, 0L, blockSize);
        BlockKey bk = new BlockKey(id, "s3://b/f.parquet", "v1", fileLength, 0L);
        assertFalse(dk.shouldAdmit(rk));
        assertTrue(dk.shouldAdmit(rk));
        assertFalse(dk.shouldAdmit(bk));
        assertTrue(dk.shouldAdmit(bk));
    }

    private static class InterceptingFileChannel extends FileChannel {
        private final FileChannel delegate;

        private InterceptingFileChannel(FileChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return delegate.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            return delegate.read(dsts, offset, length);
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return delegate.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            return delegate.write(srcs, offset, length);
        }

        @Override
        public long position() throws IOException {
            return delegate.position();
        }

        @Override
        public FileChannel position(long newPosition) throws IOException {
            return delegate.position(newPosition);
        }

        @Override
        public long size() throws IOException {
            return delegate.size();
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            return delegate.truncate(size);
        }

        @Override
        public void force(boolean metaData) throws IOException {
            delegate.force(metaData);
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            return delegate.transferTo(position, count, target);
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
            return delegate.transferFrom(src, position, count);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            return delegate.read(dst, position);
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            return delegate.write(src, position);
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            return delegate.map(mode, position, size);
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            return delegate.lock(position, size, shared);
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            return delegate.tryLock(position, size, shared);
        }

        @Override
        protected void implCloseChannel() throws IOException {
            delegate.close();
        }
    }
}
