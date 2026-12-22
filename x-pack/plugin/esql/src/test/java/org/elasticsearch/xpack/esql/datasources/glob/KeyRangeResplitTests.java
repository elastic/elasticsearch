/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.InMemoryRangeStorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.Utf8KeyOrder;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests for bounded idle re-splitting (under per-slice locks) and giant-leaf {@link GlobExpander.Slot.Folder}
 * promotion sharing a single concurrency budget.
 */
public class KeyRangeResplitTests extends ESTestCase {

    private ExecutorService executor;

    @Before
    public void startExecutor() {
        executor = Executors.newFixedThreadPool(16);
    }

    @After
    public void stopExecutor() throws InterruptedException {
        if (executor != null) {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    public void testMidpointBetweenInvariants() {
        String wide = KeyRangeSplitter.midpointBetween("data/a000", "data/z000", "data/a000", 5);
        assertThat(wide, notNullValue());
        assertTrue(Utf8KeyOrder.compare(wide, "data/a000") > 0);
        assertTrue(Utf8KeyOrder.compare(wide, "data/z000") < 0);

        // Adjacent leading char (cHi - cLo == 1): splits at a subsequent position.
        String adjacent = KeyRangeSplitter.midpointBetween("events-2025-02-01-000", "events-2025-03-01-000", "events-2025-02-00-000", 7);
        assertThat(adjacent, notNullValue());
        assertTrue(Utf8KeyOrder.compare(adjacent, "events-2025-02-01-000") > 0);
        assertTrue(Utf8KeyOrder.compare(adjacent, "events-2025-03-01-000") < 0);

        // Prefix gap.
        String prefixGap = KeyRangeSplitter.midpointBetween("data/a", "data/az", "data/a", 5);
        assertThat(prefixGap, notNullValue());
        assertTrue(Utf8KeyOrder.compare(prefixGap, "data/a") > 0);
        assertTrue(Utf8KeyOrder.compare(prefixGap, "data/az") < 0);

        // Unbounded tail.
        String tail = KeyRangeSplitter.midpointBetween("data/part-001999", null, "data/part-000000", 5);
        assertThat(tail, notNullValue());
        assertTrue(Utf8KeyOrder.compare(tail, "data/part-001999") > 0);

        // Unbounded tail with .parquet suffix must step the most-significant varying position,
        // not the file extension (.parquew), so the child actually splits the remaining keyspace.
        String tailParquet = KeyRangeSplitter.midpointBetween("data/part-001500.parquet", null, "data/part-001000.parquet", 5);
        assertThat(tailParquet, notNullValue());
        assertTrue(Utf8KeyOrder.compare(tailParquet, "data/part-001500.parquet") > 0);
        assertTrue(
            "expected tail split after part-001501.parquet, got [" + tailParquet + "]",
            Utf8KeyOrder.compare(tailParquet, "data/part-001501.parquet") > 0
        );
        assertTrue(
            "expected tail split before part-001999.parquet, got [" + tailParquet + "]",
            Utf8KeyOrder.compare(tailParquet, "data/part-001999.parquet") < 0
        );

        String datedTailParquet = KeyRangeSplitter.midpointBetween(
            "data/events-2025-06-15-03000.parquet",
            null,
            "data/events-2025-06-15-00000.parquet",
            5
        );
        assertThat(datedTailParquet, notNullValue());
        int parentHalf = 0;
        int childHalf = 0;
        for (int i = 3001; i < 10_000; i++) {
            String key = String.format(Locale.ROOT, "data/events-2025-06-15-%05d.parquet", i);
            if (Utf8KeyOrder.compare(key, datedTailParquet) <= 0) {
                parentHalf++;
            } else {
                childHalf++;
            }
        }
        int remaining = parentHalf + childHalf;
        assertTrue(
            "expected both halves of tail split ["
                + datedTailParquet
                + "] to receive >= 10% of "
                + remaining
                + " keys, got parent="
                + parentHalf
                + ", child="
                + childHalf,
            parentHalf * 10 >= remaining && childHalf * 10 >= remaining
        );

        // Saturated varying digits carry into the preceding position instead of stepping the extension.
        String saturatedTail = KeyRangeSplitter.midpointBetween("data/part-001999.parquet", null, "data/part-001000.parquet", 5);
        assertThat(saturatedTail, notNullValue());
        assertTrue(
            "expected saturated tail split after part-002000.parquet, got [" + saturatedTail + "]",
            Utf8KeyOrder.compare(saturatedTail, "data/part-002000.parquet") > 0
        );
        assertTrue(
            "expected saturated tail split before part-009999.parquet, got [" + saturatedTail + "]",
            Utf8KeyOrder.compare(saturatedTail, "data/part-009999.parquet") < 0
        );

        // Non-ASCII / surrogate pair safety: returns null cleanly when no ASCII split exists.
        assertThat(KeyRangeSplitter.midpointBetween("data/\uD83D\uDE00", "data/\uD83D\uDE01", "data/\uD83D\uDE00", 5), nullValue());
    }

    public void testSkewedDatedKeysIdleResplitParity() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 250);
        // Spread light baseline across 2025-01..2025-12, and pack 90% of files into 2025-06-15.
        for (int month = 1; month <= 12; month++) {
            for (int i = 0; i < 40; i++) {
                provider.put(String.format(Locale.ROOT, "data/events-2025-%02d-01-%05d.parquet", month, i), 32L);
            }
        }
        for (int i = 0; i < 6_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/events-2025-06-15-%05d.parquet", i), 32L);
        }

        Set<String> distinctSliceStarts = ConcurrentHashMap.newKeySet();
        StorageProvider spy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (maxKeys != 1) {
                    distinctSliceStarts.add(startAfter);
                    Thread.yield();
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);
        FileList parallel = runAsync(pattern, spy, 4, 4);
        assertExactFileListParity(serial, parallel);
        // Initial Fix A emits at most 2 * 4 = 8 range slices; skew triggers idle re-split within the 4 * 4 total cap.
        assertThat(distinctSliceStarts.size(), greaterThan(2 * 4));
        assertThat(distinctSliceStarts.size(), lessThanOrEqualTo(4 * 4));
    }

    public void testConcurrentSplitTrimsParentPageAfterHiShrinks() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 100);
        StoragePath root = StoragePath.of("s3://bucket/data/**").patternPrefix();
        StoragePath giant = StoragePath.of("s3://bucket/data/giant");
        StoragePath small = StoragePath.of("s3://bucket/data/small");
        for (int i = 0; i < 600; i++) {
            provider.put(String.format(Locale.ROOT, "data/giant/part-%04d.parquet", i), 16L);
        }
        provider.put("data/small/tiny.parquet", 16L);

        CountDownLatch parentPage3Parked = new CountDownLatch(1);
        CountDownLatch releaseParentPage3 = new CountDownLatch(1);
        AtomicInteger giantPageCalls = new AtomicInteger();
        AtomicInteger childStarted = new AtomicInteger();

        StorageProvider spy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(root)) {
                    return new StorageChildren(List.of(), List.of(giant, small));
                }
                return null;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (dir.equals(giant)) {
                    int call = giantPageCalls.incrementAndGet();
                    if (call == 3) {
                        // Fetch the full remaining range so the page definitely extends past the shrunk hi bound.
                        InMemoryRangeStorageProvider tailProvider = new InMemoryRangeStorageProvider("s3", "bucket", 10_000);
                        for (int i = 200; i < 600; i++) {
                            tailProvider.put(String.format(Locale.ROOT, "data/giant/part-%04d.parquet", i), 16L);
                        }
                        ListingPage fullTail = tailProvider.listObjectsPage(dir, namePrefix, recursive, null);
                        parentPage3Parked.countDown();
                        try {
                            assertTrue("child split never arrived", releaseParentPage3.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        return new ListingPage(fullTail.entries(), "unused-page-4");
                    }
                }
                return super.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (dir.equals(giant)) {
                    childStarted.incrementAndGet();
                    releaseParentPage3.countDown();
                }
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);
        FileList parallel = runAsync(pattern, spy, 2, 2);
        assertExactFileListParity(serial, parallel);
        assertThat("child split must have started before releasing page 3", childStarted.get(), greaterThan(0));
        assertEquals("parent must trim page 3 and stop without fetching page 4", 3, giantPageCalls.get());
    }

    public void testFolderRailKeepsFullConcurrencyWithoutGiantLeaves() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 100);
        StoragePath root = StoragePath.of("s3://bucket/data/**").patternPrefix();
        List<StoragePath> folders = new ArrayList<>();
        for (int p = 0; p < 6; p++) {
            String dir = String.format(Locale.ROOT, "data/p%d", p);
            folders.add(StoragePath.of("s3://bucket/" + dir));
            provider.put(dir + "/f.parquet", 16L);
        }
        CountDownLatch threeActive = new CountDownLatch(3);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        StorageProvider folderSpy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(root)) {
                    return new StorageChildren(List.of(), folders);
                }
                return null;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                int now = active.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                threeActive.countDown();
                try {
                    assertTrue("folder rail must preserve full concurrency > keyRangeConcurrency", threeActive.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                } finally {
                    active.decrementAndGet();
                }
                return super.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public void close() {}
        };
        FileList result = runAsync("s3://bucket/data/**", folderSpy, 6, 2);
        assertEquals(6, result.fileCount());
        assertThat(peak.get(), greaterThan(2));
    }

    public void testFolderRailKeyRangeUnsupportedRetryDoesNotDoubleReserveMemory() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        StoragePath root = StoragePath.of("s3://bucket/data/**").patternPrefix();
        StoragePath p0 = StoragePath.of("s3://bucket/data/p0");
        StoragePath p1 = StoragePath.of("s3://bucket/data/p1");
        for (int i = 0; i < 3_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/p0/part-%05d.parquet", i), 16L);
        }
        provider.put("data/p1/tiny.parquet", 16L);

        AtomicLong serialReserved = new AtomicLong();
        StorageProvider folderProvider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(root)) {
                    return new StorageChildren(List.of(), List.of(p0, p1));
                }
                return null;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                throw new KeyRangeUnsupportedException("folder range split rejected");
            }

            @Override
            public void close() {}
        };

        StoragePath patternPath = StoragePath.of("s3://bucket/data/**");
        FileList serial = GlobExpander.expandAndCompact(
            "s3://bucket/data/**",
            folderProvider,
            List.of(),
            Map.of(),
            patternPath,
            1_000_000,
            100,
            1_000_000,
            ListingExtents.UNBOUNDED,
            serialReserved::addAndGet,
            () -> false,
            null,
            3_000
        );

        AtomicLong retryReserved = new AtomicLong();
        CompletableFuture<FileList> future = new CompletableFuture<>();
        GlobExpander.expandAndCompactAsync(
            "s3://bucket/data/**",
            folderProvider,
            List.of(),
            Map.of(),
            patternPath,
            1_000_000,
            100,
            1_000_000,
            ListingExtents.UNBOUNDED,
            retryReserved::addAndGet,
            2,
            () -> false,
            executor,
            ActionListener.wrap(future::complete, future::completeExceptionally),
            null,
            3_000,
            2
        );
        FileList parallel = future.get(30, TimeUnit.SECONDS);
        assertEquals(serial.fileCount(), parallel.fileCount());
        assertEquals(serialReserved.get(), retryReserved.get());
    }

    public void testFolderRailNullPageWithNonNullTokenThrows() {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 10);
        StoragePath root = StoragePath.of("s3://bucket/data/**").patternPrefix();
        StoragePath p0 = StoragePath.of("s3://bucket/data/p0");
        StoragePath p1 = StoragePath.of("s3://bucket/data/p1");
        for (int i = 0; i < 30; i++) {
            provider.put(String.format(Locale.ROOT, "data/p0/f-%03d.parquet", i), 16L);
        }
        provider.put("data/p1/tiny.parquet", 16L);

        StorageProvider nullPage2 = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(root)) {
                    return new StorageChildren(List.of(), List.of(p0, p1));
                }
                return null;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (dir.equals(p0) && token != null) {
                    return null;
                }
                return super.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public void close() {}
        };
        expectThrows(IllegalStateException.class, () -> runAsync("s3://bucket/data/**", nullPage2, 2, 2));
    }

    public void testConcurrentSplitUnderLockStressZeroGapZeroDuplicate() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 150);
        for (int i = 0; i < 5_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%06d.parquet", i), 16L);
        }
        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);

        StorageProvider jittery = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (maxKeys != 1) {
                    Thread.yield();
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        for (int iter = 0; iter < 5; iter++) {
            int concurrency = (iter % 2 == 0) ? 4 : 8;
            FileList parallel = runAsync(pattern, jittery, concurrency, concurrency);
            assertExactFileListParity(serial, parallel);
        }
    }

    public void testMixedFolderAndGiantLeafSharesSingleBudget() throws Exception {
        InMemoryRangeStorageProvider base = new InMemoryRangeStorageProvider("s3", "bucket", 250);
        for (int i = 0; i < 40; i++) {
            base.put(String.format(Locale.ROOT, "data/a_small/f-%03d.parquet", i), 10L);
            base.put(String.format(Locale.ROOT, "data/b_small/f-%03d.parquet", i), 10L);
            base.put(String.format(Locale.ROOT, "data/d_small/f-%03d.parquet", i), 10L);
        }
        for (int i = 0; i < 8_000; i++) {
            base.put(String.format(Locale.ROOT, "data/c_giant/part-%06d.parquet", i), 20L);
        }

        int concurrency = 4;
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        AtomicInteger rangeCalls = new AtomicInteger();
        StorageProvider foldered = wrapWithTopLevelChildren(
            base,
            List.of(
                StoragePath.of("s3://bucket/data/a_small"),
                StoragePath.of("s3://bucket/data/b_small"),
                StoragePath.of("s3://bucket/data/c_giant"),
                StoragePath.of("s3://bucket/data/d_small")
            ),
            active,
            peak,
            rangeCalls
        );

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, base);
        FileList parallel = runAsync(pattern, foldered, concurrency, concurrency);
        assertExactFileListParity(serial, parallel);
        // Giant leaf promoted into range slices while peak active LIST calls stay strictly <= concurrency.
        assertThat(rangeCalls.get(), greaterThan(0));
        assertThat(peak.get(), lessThanOrEqualTo(concurrency));
    }

    public void testGiantLeafFolderFallbackOnKeyRangeUnsupported() throws Exception {
        InMemoryRangeStorageProvider base = new InMemoryRangeStorageProvider("s3", "bucket", 250);
        for (int i = 0; i < 30; i++) {
            base.put(String.format(Locale.ROOT, "data/a_small/f-%03d.parquet", i), 10L);
        }
        for (int i = 0; i < 3_000; i++) {
            base.put(String.format(Locale.ROOT, "data/b_giant/part-%06d.parquet", i), 20L);
        }
        base.setIgnoreStartAfter(true);

        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        AtomicInteger rangeCalls = new AtomicInteger();
        StorageProvider foldered = wrapWithTopLevelChildren(
            base,
            List.of(StoragePath.of("s3://bucket/data/a_small"), StoragePath.of("s3://bucket/data/b_giant")),
            active,
            peak,
            rangeCalls
        );

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, base);
        FileList parallel = runAsync(pattern, foldered, 4, 4);
        assertExactFileListParity(serial, parallel);
    }

    public void testUnboundedTailResplitParity() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        // Warm-start sees only '0' prefix; bulk of dataset lives in 'z' tail past the last Fix A boundary.
        for (int i = 0; i < 600; i++) {
            provider.put(String.format(Locale.ROOT, "data/0-%05d.parquet", i), 16L);
        }
        for (int i = 0; i < 6_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/z-%05d.parquet", i), 16L);
        }
        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);
        FileList parallel = runAsync(pattern, provider, 4, 4);
        assertExactFileListParity(serial, parallel);
    }

    public void testResplitRespectsFourTimesConcurrencyCap() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 100);
        for (int i = 0; i < 10_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%06d.parquet", i), 16L);
        }
        int concurrency = 2;
        Object rangeLock = new Object();
        Set<String> distinctStarts = ConcurrentHashMap.newKeySet();
        List<String[]> initialRanges = new ArrayList<>();
        StorageProvider spy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (maxKeys != 1) {
                    if (token == null) {
                        synchronized (rangeLock) {
                            if (distinctStarts.add(startAfter)) {
                                boolean isResplit = false;
                                for (String[] root : initialRanges) {
                                    if (Utf8KeyOrder.compare(startAfter, root[0]) > 0
                                        && (root[1] == null || Utf8KeyOrder.compare(startAfter, root[1]) < 0)) {
                                        isResplit = true;
                                        break;
                                    }
                                }
                                if (isResplit == false) {
                                    initialRanges.add(new String[] { startAfter, endInclusive });
                                }
                            }
                        }
                    } else {
                        distinctStarts.add(startAfter);
                    }
                    Thread.yield();
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);
        FileList parallel = runAsync(pattern, spy, concurrency, concurrency);
        assertExactFileListParity(serial, parallel);
        // Initial Slot.Range roots (<= 2 * concurrency) share the 4 * concurrency total cap with dynamic resplits.
        assertThat("initial range roots must not exceed 2 * concurrency", initialRanges.size(), lessThanOrEqualTo(2 * concurrency));
        assertThat(
            "total range slices (initial + resplit) must not exceed 4 * concurrency",
            distinctStarts.size(),
            lessThanOrEqualTo(4 * concurrency)
        );
    }

    public void testTotalRangeSliceCapChargesInitialRootsAndDynamicResplits() throws Exception {
        // Skewed layout: R0 holds all 80 remaining data/a-* keys (8 pages at pageSize=10) while R1..R3
        // finish in 1 page each. Parking R0 on page 3 forces the idle worker to split R0 repeatedly so
        // the total 4 * concurrency (8) cap is hit deterministically with 4 initial roots + 4 resplits.
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 10);
        for (int i = 0; i < 100; i++) {
            provider.put(String.format(Locale.ROOT, "data/a-%04d.parquet", i), 16L);
        }
        provider.put("data/m-0000.parquet", 16L);
        provider.put("data/z-0000.parquet", 16L);

        int concurrency = 2;
        int totalCap = 4 * concurrency;
        Object rangeLock = new Object();
        Set<String> distinctStarts = ConcurrentHashMap.newKeySet();
        List<String[]> initialRanges = new ArrayList<>();
        Set<String> resplitStarts = ConcurrentHashMap.newKeySet();
        AtomicInteger r0Pages = new AtomicInteger();
        AtomicBoolean capReached = new AtomicBoolean();
        AtomicBoolean extraResplitSubmitted = new AtomicBoolean();
        ThreadLocal<Boolean> isFourthResplitTask = new ThreadLocal<>();
        CountDownLatch fourthResplitRedispatched = new CountDownLatch(1);
        Executor trackingExecutor = task -> {
            if (capReached.get()) {
                extraResplitSubmitted.set(true);
            }
            executor.execute(() -> {
                try {
                    task.run();
                } finally {
                    if (Boolean.TRUE.equals(isFourthResplitTask.get())) {
                        isFourthResplitTask.remove();
                        fourthResplitRedispatched.countDown();
                    }
                }
            });
        };

        StorageProvider spy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (maxKeys != 1) {
                    if (token == null) {
                        synchronized (rangeLock) {
                            if (distinctStarts.add(startAfter)) {
                                boolean isResplit = false;
                                for (String[] root : initialRanges) {
                                    if (Utf8KeyOrder.compare(startAfter, root[0]) > 0
                                        && (root[1] == null || Utf8KeyOrder.compare(startAfter, root[1]) < 0)) {
                                        isResplit = true;
                                        break;
                                    }
                                }
                                if (isResplit) {
                                    resplitStarts.add(startAfter);
                                    if (resplitStarts.size() == 4) {
                                        capReached.set(true);
                                        isFourthResplitTask.set(Boolean.TRUE);
                                    }
                                } else {
                                    initialRanges.add(new String[] { startAfter, endInclusive });
                                }
                            }
                        }
                    } else {
                        distinctStarts.add(startAfter);
                    }
                    if (token != null && startAfter.startsWith("data/a-00") && r0Pages.incrementAndGet() == 2) {
                        // This is R0's 3rd page call (pagesRead == 2); stay parked until the 4th dynamic
                        // child's worker task has completed its finally/dispatchHolder cap check.
                        try {
                            assertTrue(
                                "4th dynamic resplit worker never completed redispatch",
                                fourthResplitRedispatched.await(10, TimeUnit.SECONDS)
                            );
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        String pattern = "s3://bucket/data/**";
        FileList serial = runSerial(pattern, provider);
        FileList parallel = runAsync(pattern, spy, concurrency, concurrency, trackingExecutor);
        assertExactFileListParity(serial, parallel);
        assertEquals("expected 4 initial Slot.Range roots", 4, initialRanges.size());
        assertEquals("expected dynamic resplits to fill remaining 4 * concurrency budget", 4, resplitStarts.size());
        assertEquals("total Slot.Range slices (initial + dynamic) must cap at 4 * concurrency", totalCap, distinctStarts.size());
        assertFalse("no 5th dynamic resplit may be submitted after total cap reached", extraResplitSubmitted.get());
    }

    public void testFlatNonRecursiveGlobResplitsAndMatchesSerial() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        assertFalse(new GlobMatcher(StoragePath.of(pattern).globPart()).needsRecursion());

        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 10; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/a-%02d.parquet", i), 32L);
            provider.put(String.format(Locale.ROOT, "mlhd/z-%02d.parquet", i), 32L);
        }
        for (int i = 0; i < 6_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/hot-%05d.parquet", i), 32L);
        }
        provider.put("mlhd/sub/nested.parquet", 32L);

        Set<String> distinctSliceStarts = ConcurrentHashMap.newKeySet();
        AtomicBoolean sawRecursiveCall = new AtomicBoolean();
        StorageProvider spy = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                if (recursive) {
                    sawRecursiveCall.set(true);
                }
                if (maxKeys != 1) {
                    distinctSliceStarts.add(startAfter);
                    Thread.yield();
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        int concurrency = 4;
        FileList serial = runSerial(pattern, provider);
        assertEquals(6_020, serial.fileCount());
        FileList parallel = runAsync(pattern, spy, concurrency, concurrency);
        assertExactFileListParity(serial, parallel);
        assertFalse("flat glob resplit must pass recursive=false", sawRecursiveCall.get());
        assertThat(
            "expected dynamic resplitting on skewed flat glob (initial <= " + (2 * concurrency) + ")",
            distinctSliceStarts.size(),
            greaterThan(2 * concurrency)
        );
    }

    private static StorageProvider wrapWithTopLevelChildren(
        InMemoryRangeStorageProvider base,
        List<StoragePath> childDirs,
        AtomicInteger active,
        AtomicInteger peak,
        AtomicInteger rangeCalls
    ) {
        StoragePath root = StoragePath.of("s3://bucket/data/");
        return new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(root)) {
                    return new StorageChildren(List.of(), new ArrayList<>(childDirs));
                }
                return null;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                int now = active.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                try {
                    Thread.yield();
                    return base.listObjectsPage(dir, namePrefix, recursive, token);
                } finally {
                    active.decrementAndGet();
                }
            }

            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                int now = active.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                rangeCalls.incrementAndGet();
                try {
                    Thread.yield();
                    return base.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
                } finally {
                    active.decrementAndGet();
                }
            }

            @Override
            public void close() {}
        };
    }

    private static void assertExactFileListParity(FileList expected, FileList actual) {
        assertEquals("file count mismatch", expected.fileCount(), actual.fileCount());
        assertEquals("FileSetFingerprint mismatch", expected.fileSetFingerprint(), actual.fileSetFingerprint());
        for (int i = 0; i < expected.fileCount(); i++) {
            assertEquals("entry mismatch at index " + i, expected.path(i), actual.path(i));
        }
    }

    private FileList runSerial(String pattern, StorageProvider provider) throws IOException {
        return GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);
    }

    private FileList runAsync(String pattern, StorageProvider provider, int concurrency, int keyRangeConcurrency) throws Exception {
        return runAsync(pattern, provider, concurrency, keyRangeConcurrency, executor);
    }

    private FileList runAsync(
        String pattern,
        StorageProvider provider,
        int concurrency,
        int keyRangeConcurrency,
        Executor taskExecutor
    ) throws Exception {
        CompletableFuture<FileList> future = new CompletableFuture<>();
        GlobExpander.expandAndCompactAsync(
            pattern,
            provider,
            List.of(),
            Map.of(),
            StoragePath.of(pattern),
            1_000_000,
            100,
            1_000_000,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            concurrency,
            () -> false,
            taskExecutor,
            ActionListener.wrap(future::complete, future::completeExceptionally),
            null,
            3_000,
            keyRangeConcurrency
        );
        try {
            return future.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            throw e;
        }
    }
}
