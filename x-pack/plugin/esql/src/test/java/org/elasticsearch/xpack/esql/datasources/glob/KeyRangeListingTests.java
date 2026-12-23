/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.DatasetListingService;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.InMemoryRangeStorageProvider;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.CacheInsertionObserver;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Property and behavioral tests for async-only key-range listing ({@link GlobExpander} +
 * {@link KeyRangeSplitter}) backed by {@link InMemoryRangeStorageProvider}.
 */
public class KeyRangeListingTests extends ESTestCase {

    private static final int[] CONCURRENCIES = { 1, 2, 4, 8, 16 };
    private static final String PATTERN = "s3://bucket/data/**";
    private static final StoragePath STORAGE_PATH = StoragePath.of(PATTERN);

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

    public void testSettingDefaultIsFalse() {
        assertFalse(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.get(Settings.EMPTY));
        assertEquals("esql.external.listing.key_range_split.enabled", ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey());
    }

    public void testUniformHexKeysParityAcrossConcurrencies() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        Random rng = new Random(42L);
        for (int i = 0; i < 8_500; i++) {
            String key = String.format(Locale.ROOT, "data/%08x-%08x.parquet", rng.nextInt(), rng.nextInt());
            provider.put(key, 100L + i);
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testZeroPaddedCounterKeysParityAcrossConcurrencies() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        for (int i = 0; i <= 50_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%06d.parquet", i), 64L);
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testTwoYearDatedKeysParityAcrossConcurrencies() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        LocalDate start = LocalDate.of(2025, 1, 1);
        LocalDate end = LocalDate.of(2026, 12, 31);
        for (LocalDate day = start; day.isAfter(end) == false; day = day.plusDays(1)) {
            for (int seq = 0; seq < 12; seq++) {
                String key = String.format(Locale.ROOT, "data/events-%s-%04d.parquet", day, seq);
                provider.put(key, 128L);
            }
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testLongLcpUsesBoundedProbeRounds() throws Exception {
        String longPrefix = "data/" + "p".repeat(120) + "-";
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 4_500; i++) {
            provider.put(String.format(Locale.ROOT, "%s%05d.parquet", longPrefix, i), 32L);
        }

        AtomicInteger maxKeysOneCalls = new AtomicInteger();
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
                if (maxKeys == 1) {
                    maxKeysOneCalls.incrementAndGet();
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList serial = runSerial(provider);
        FileList parallel = runAsync(spy, 16, 16, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        // 120-char LCP at budget=16: stride round (<=16) + refine round (<=16) + upper anchor (<=16).
        assertThat(maxKeysOneCalls.get(), greaterThan(0));
        assertThat(maxKeysOneCalls.get(), lessThanOrEqualTo(48));
    }

    public void testBoundaryEqualKeysParity() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 3_200; i++) {
            provider.put(String.format(Locale.ROOT, "data/item-%04d.parquet", i), 16L);
        }
        // Explicitly insert keys matching likely single-char and mixed-radix split boundaries.
        for (char c = '0'; c <= '9'; c++) {
            provider.put("data/item-" + c, 16L);
            provider.put("data/item-" + c + "000.parquet", 16L);
            provider.put("data/item-" + c + "500.parquet", 16L);
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testUnseenAlphabetAndNonAsciiKeysParity() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        // Warm-start sees strictly '0'..'1' digits.
        for (int i = 0; i < 1_200; i++) {
            provider.put(String.format(Locale.ROOT, "data/0-%04d.parquet", i), 10L);
        }
        // Unseen ASCII letters, tilde, BMP PUA U+E000, supplementary U+1F600, and shared surrogate prefix.
        String emoji = "\uD83D\uDE00";
        String pua = "\uE000";
        for (int i = 0; i < 800; i++) {
            provider.put(String.format(Locale.ROOT, "data/z-%04d.parquet", i), 10L);
            provider.put(String.format(Locale.ROOT, "data/~-%04d.parquet", i), 10L);
            provider.put(String.format(Locale.ROOT, "data/%s-%04d.parquet", pua, i), 10L);
            provider.put(String.format(Locale.ROOT, "data/%s-%04d.parquet", emoji, i), 10L);
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testMidSurrogateLcpSkipsSurrogatePositionsSafely() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        String emojiPrefix = "data/tag-\uD83D\uDE00-";
        for (int i = 0; i < 3_500; i++) {
            provider.put(String.format(Locale.ROOT, "%s%05d.parquet", emojiPrefix, i), 20L);
        }
        assertParityAcrossConcurrencies(provider, true);
    }

    public void testSmallDatasetUsesZeroExtraRangeRequests() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        for (int i = 0; i < 2_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        FileList serial = runSerial(provider);
        provider.resetCounts();
        FileList parallel = runAsync(provider, 16, 16, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertThat(provider.rangeCalls(), equalTo(0));
        assertThat(provider.pageCalls(), lessThanOrEqualTo(2));
    }

    public void testIgnoreStartAfterFallsBackStickilyToSerialWithExactResults() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        FileList serial = runSerial(provider);
        provider.setIgnoreStartAfter(true);
        provider.resetCounts();
        FileList parallel = runAsync(provider, 8, 8, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertThat(provider.pageCalls(), greaterThan(2));
    }

    public void testMaxListedObjectsAndMaxDiscoveredFilesLimits() {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        // Probes must not count toward max_listed_objects: exact count N passes, N-1 fails with same exception type.
        FileList exact = runAsyncUnchecked(provider, 8, 8, 4_000, 4_000, () -> false);
        assertEquals(4_000, exact.fileCount());

        Exception listedSerial = expectThrows(Exception.class, () -> runSerialWithLimits(provider, 3_999, 10_000));
        Exception listedParallel = expectThrows(Exception.class, () -> runAsync(provider, 8, 8, 3_999, 10_000, () -> false));
        assertEquals(listedSerial.getClass(), listedParallel.getClass());

        Exception filesSerial = expectThrows(Exception.class, () -> runSerialWithLimits(provider, 10_000, 3_999));
        Exception filesParallel = expectThrows(Exception.class, () -> runAsync(provider, 8, 8, 10_000, 3_999, () -> false));
        assertEquals(filesSerial.getClass(), filesParallel.getClass());
    }

    public void testCancellationStopsRangeListing() {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        AtomicBoolean cancelled = new AtomicBoolean();
        StorageProvider cancelling = new DelegatingStorageProvider() {
            private final AtomicInteger calls = new AtomicInteger();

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
                if (calls.incrementAndGet() >= 2) {
                    cancelled.set(true);
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };
        Exception ex = expectThrows(Exception.class, () -> runAsync(cancelling, 8, 8, 1_000_000, 1_000_000, cancelled::get));
        assertThat(ex, instanceOf(TaskCancelledException.class));
    }

    public void testSyncEntryPointStaysStrictlySerial() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        provider.resetCounts();
        FileList result = runSerial(provider);
        assertEquals(4_000, result.fileCount());
        assertEquals(0, provider.pageCalls());
        assertEquals(0, provider.rangeCalls());
    }

    public void testThreadLocalPropagationAcrossRangeSlices() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        ExternalPlanningIo expectedIo = new ExternalPlanningIo();
        AtomicInteger listingInserts = new AtomicInteger();
        CacheInsertionObserver expectedCache = new CacheInsertionObserver() {
            @Override
            public void onListingInserted() {
                listingInserts.incrementAndGet();
            }

            @Override
            public void onSchemaInserted() {}

            @Override
            public void onFooterBytesInserted() {}

            @Override
            public void onParsedFooterInserted() {}
        };
        List<Releasable> expectedHooks = new ArrayList<>();
        AtomicInteger checkedRanges = new AtomicInteger();
        Set<String> mismatches = ConcurrentHashMap.newKeySet();

        StorageProvider checking = new DelegatingStorageProvider() {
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
                    checkedRanges.incrementAndGet();
                    if (ExternalPlanningIo.current() != expectedIo) {
                        mismatches.add("ExternalPlanningIo");
                    }
                    if (CacheInsertionObserver.current() != expectedCache) {
                        mismatches.add("CacheInsertionObserver");
                    }
                    if (StorageRetryCancellation.currentCancelHooks() != expectedHooks) {
                        mismatches.add("CancelHooks");
                    }
                }
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        try (
            Releasable ignoredIo = ExternalPlanningIo.activate(expectedIo);
            Releasable ignoredCache = CacheInsertionObserver.activate(expectedCache)
        ) {
            StorageRetryCancellation.callWithCancelHooks(expectedHooks, () -> {
                FileList result = runAsync(checking, 8, 8, 1_000_000, 1_000_000, () -> false);
                assertEquals(4_000, result.fileCount());
                return null;
            });
        }
        assertThat(checkedRanges.get(), greaterThan(0));
        assertTrue("Thread-local mismatches: " + mismatches, mismatches.isEmpty());
    }

    public void testFirstKeptObserverFiresDuringWarmStart() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        provider.put("data/_SUCCESS", 0L);
        for (int i = 0; i < 3_500; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        AtomicReference<StorageEntry> firstKept = new AtomicReference<>();
        // Force non-recursive observer wrap path directly by using a non-recursive pattern for observeFirstKept,
        // and verify warm-start fires on the first kept entry before range slices run.
        StorageProvider observed = GlobExpander.observeFirstKept(
            provider,
            "s3://bucket/data/*.parquet",
            List.of(),
            Map.of(),
            null,
            firstKept::set
        );
        // Verify warm-start fires on the first kept entry before range slices run.
        assertNotSame(provider, observed);
        FileList result = runAsync(observed, 8, 8, 1_000_000, 1_000_000, () -> false);
        assertEquals(3_500, result.fileCount());
        assertThat(firstKept.get(), notNullValue());
        assertEquals("s3://bucket/data/part-00000.parquet", firstKept.get().path().toString());
    }

    public void testWarmRunCapsRangeConcurrencyAtTwo() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 500);
        for (int i = 0; i < 6_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        StorageProvider tracking = new DelegatingStorageProvider() {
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
                int now = active.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                try {
                    if (maxKeys != 1) {
                        Thread.yield();
                    }
                    return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
                } finally {
                    active.decrementAndGet();
                }
            }

            @Override
            public void close() {}
        };

        Settings settings = Settings.builder().put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), true).build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            DatasetListingService service = new DatasetListingService(
                settings,
                cache,
                () -> 100_000,
                () -> 100,
                () -> 100_000,
                () -> 3_000
            );
            CompletableFuture<FileList> future = new CompletableFuture<>();
            service.cachedListingAsync(
                PATTERN,
                STORAGE_PATH,
                tracking,
                "s3-bucket",
                "none",
                List.of(),
                Map.of(),
                PlanningMemory.NONE,
                () -> false,
                16,
                executor,
                unused -> {},
                ListingExtents.UNBOUNDED,
                ActionListener.wrap(future::complete, future::completeExceptionally),
                null,
                true
            );
            FileList result = future.get(30, TimeUnit.SECONDS);
            assertEquals(6_000, result.fileCount());
            assertThat(provider.rangeCalls(), greaterThan(0));
            assertThat(peak.get(), lessThanOrEqualTo(2));
        }
    }

    public void testWarmListingWithFlagOffDoesNotCapFolderConcurrencyAtTwo() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 100);
        List<StoragePath> folders = new ArrayList<>();
        for (int p = 0; p < 6; p++) {
            String dir = String.format(Locale.ROOT, "data/p%d", p);
            folders.add(StoragePath.of("s3://bucket/" + dir));
            provider.put(dir + "/file.csv", 10L);
        }
        CountDownLatch threeActive = new CountDownLatch(3);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        StorageProvider folderProvider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                if (prefix.equals(STORAGE_PATH.patternPrefix())) {
                    return new StorageChildren(List.of(), folders);
                }
                return null;
            }

            @Override
            public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
                int now = active.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                threeActive.countDown();
                try {
                    assertTrue("expected >2 concurrent folder drains when flag is off", threeActive.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                } finally {
                    active.decrementAndGet();
                }
                return super.listObjects(directory, namePrefix, recursive);
            }

            @Override
            public void close() {}
        };

        Settings settings = Settings.builder().put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), false).build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            DatasetListingService service = new DatasetListingService(
                settings,
                cache,
                () -> 100_000,
                () -> 100,
                () -> 100_000,
                () -> 3_000
            );
            CompletableFuture<FileList> future = new CompletableFuture<>();
            service.cachedListingAsync(
                PATTERN,
                STORAGE_PATH,
                folderProvider,
                "s3-bucket",
                "none",
                List.of(),
                Map.of(),
                PlanningMemory.NONE,
                () -> false,
                6,
                executor,
                unused -> {},
                ListingExtents.UNBOUNDED,
                ActionListener.wrap(future::complete, future::completeExceptionally),
                null,
                true
            );
            FileList result = future.get(30, TimeUnit.SECONDS);
            assertEquals(6, result.fileCount());
            assertThat(peak.get(), greaterThan(2));
        }
    }

    public void testKeyRangeUnsupportedFallbackDoesNotDoubleReserveMemory() throws Exception {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1_000);
        for (int i = 0; i < 12_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.csv", i), 10L);
        }
        AtomicLong serialReserved = new AtomicLong();
        FileList serial = GlobExpander.expandAndCompact(
            PATTERN,
            provider,
            List.of(),
            Map.of(),
            STORAGE_PATH,
            1_000_000,
            100,
            1_000_000,
            ListingExtents.UNBOUNDED,
            serialReserved::addAndGet,
            () -> false,
            null,
            3_000
        );

        AtomicInteger probeCalls = new AtomicInteger();
        AtomicLong warmReserved = new AtomicLong(-1L);
        AtomicLong reservedAtFailure = new AtomicLong(-1L);
        AtomicLong fallbackReserved = new AtomicLong();
        StorageProvider flakyRange = new DelegatingStorageProvider() {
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
                if (maxKeys == 1) {
                    probeCalls.incrementAndGet();
                    return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
                }
                long baseline = warmReserved.get();
                if (baseline < 0L) {
                    warmReserved.compareAndSet(-1L, fallbackReserved.get());
                    return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
                }
                long current = fallbackReserved.get();
                if (current > baseline) {
                    reservedAtFailure.compareAndSet(-1L, current);
                    throw new KeyRangeUnsupportedException("reject mid-fan-out after drain reserved bytes");
                }
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        CompletableFuture<FileList> future = new CompletableFuture<>();
        GlobExpander.expandAndCompactAsync(
            PATTERN,
            flakyRange,
            List.of(),
            Map.of(),
            STORAGE_PATH,
            1_000_000,
            100,
            1_000_000,
            ListingExtents.UNBOUNDED,
            fallbackReserved::addAndGet,
            4,
            () -> false,
            executor,
            ActionListener.wrap(future::complete, future::completeExceptionally),
            null,
            3_000,
            4
        );
        FileList parallelFallback = future.get(30, TimeUnit.SECONDS);
        assertThat("expected maxKeys=1 probes to pass through before fan-out", probeCalls.get(), greaterThan(0));
        assertThat(
            "expected fan-out drain to reserve bytes before fallback triggered",
            reservedAtFailure.get(),
            greaterThan(warmReserved.get())
        );
        assertEquals(serial.fileCount(), parallelFallback.fileCount());
        assertEquals(serialReserved.get(), fallbackReserved.get());
    }

    public void testFlatWildcardGlobUsesKeyRangeListingAndExcludesNested() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        StoragePath storagePath = StoragePath.of(pattern);
        assertFalse(new GlobMatcher(storagePath.globPart()).needsRecursion());

        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/%04x-%04x.parquet", i / 256, i), 32L);
        }
        provider.put("mlhd/sub/nested-1.parquet", 32L);
        provider.put("mlhd/sub/nested-2.parquet", 32L);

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
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);
        assertEquals(4_000, serial.fileCount());
        provider.resetCounts();

        FileList parallel = runAsyncForPattern(pattern, storagePath, spy, 8, 8, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertThat("flat wildcard glob must invoke listObjectsRangePage", provider.rangeCalls(), greaterThan(0));
        assertFalse("flat wildcard glob must pass recursive=false to listObjectsRangePage", sawRecursiveCall.get());
    }

    public void testFlatParquetGlobUsesKeyRangeListingAndExcludesNested() throws Exception {
        String pattern = "s3://bucket/data/*.parquet";
        StoragePath storagePath = StoragePath.of(pattern);
        assertFalse(new GlobMatcher(storagePath.globPart()).needsRecursion());

        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "data/part-%05d.parquet", i), 32L);
        }
        provider.put("data/ignored.txt", 16L);
        provider.put("data/sub/nested.parquet", 32L);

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
                return provider.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);
        assertEquals(4_000, serial.fileCount());
        provider.resetCounts();

        FileList parallel = runAsyncForPattern(pattern, storagePath, spy, 8, 8, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertThat("flat parquet glob must invoke listObjectsRangePage", provider.rangeCalls(), greaterThan(0));
        assertFalse("flat parquet glob must pass recursive=false to listObjectsRangePage", sawRecursiveCall.get());
    }

    public void testUuidLayoutDiscoversHexUpperAnchorAndWidensSecondDigit() {
        String prefix = "mlhd/";
        int jStar = prefix.length();
        List<String> warmKeys = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            warmKeys.add(String.format(Locale.ROOT, "mlhd/00%02x%04x-0000-0000-0000-000000000000.txt.zst", i, i * 17));
        }
        String lastKey = warmKeys.get(warmKeys.size() - 1);

        char[] probes = KeyRangeSplitter.upperAnchorProbes('0', warmKeys, prefix, jStar);
        assertThat(probes.length, lessThanOrEqualTo(KeyRangeSplitter.MAX_UPPER_ANCHOR_PROBES));
        boolean foundF = false;
        for (int i = 0; i < probes.length; i++) {
            if (i > 0) {
                assertTrue("probes must be strictly ascending", probes[i] > probes[i - 1]);
            }
            if (probes[i] == 'f') {
                foundF = true;
            }
        }
        assertTrue("upperAnchorProbes must include 'f' for digit-only warm UUIDs", foundF);

        // Emulate MaxKeys=1 probe witnesses where every bucket's smallest key starts with '0' at jStar+1.
        List<String> witnesses = new ArrayList<>();
        for (char c : new char[] { '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'c', 'f' }) {
            witnesses.add("mlhd/" + c + "00060dc-0000-0000-0000-000000000000.txt.zst");
        }
        List<String> boundaries = KeyRangeSplitter.buildBoundaries(lastKey, prefix, jStar, 'f', warmKeys, witnesses, 32);
        assertThat(boundaries.size(), greaterThanOrEqualTo(16));
        int hexLetterCount = 0;
        int nonZeroSecondCount = 0;
        for (String b : boundaries) {
            char first = b.charAt(jStar);
            if (first >= 'a' && first <= 'f') {
                hexLetterCount++;
            }
            if (b.length() > jStar + 1 && b.charAt(jStar + 1) != '0') {
                nonZeroSecondCount++;
            }
        }
        assertThat("expected >= 5 boundaries in 'a'..'f', got " + boundaries, hexLetterCount, greaterThanOrEqualTo(5));
        assertThat("jStar+1 must not be frozen to '0', got " + boundaries, nonZeroSecondCount, greaterThanOrEqualTo(5));
    }

    public void testVariableWidthDatedLayoutMixedRadixAndParity() throws Exception {
        String pattern = "s3://bucket/gharchive/original/*";
        StoragePath storagePath = StoragePath.of(pattern);
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 100);
        List<String> warmKeys = new ArrayList<>();
        List<String> witnesses = List.of("gharchive/original/2026-12-22-23.json.gz");
        LocalDate start = LocalDate.of(2015, 1, 1);
        for (int day = 0; day < 12; day++) {
            LocalDate d = start.plusDays(day);
            for (int hour = 0; hour < 24; hour++) {
                String key = String.format(Locale.ROOT, "gharchive/original/%s-%d.json.gz", d, hour);
                provider.put(key, 64L);
                if (day < 8) {
                    warmKeys.add(key);
                }
            }
        }
        for (int year = 2016; year <= 2026; year++) {
            for (int hour : new int[] { 0, 5, 10, 23 }) {
                provider.put(String.format(Locale.ROOT, "gharchive/original/%d-06-15-%d.json.gz", year, hour), 64L);
            }
        }
        String prefix = "gharchive/original/20";
        int jStar = prefix.length();
        String lastKey = "gharchive/original/2015-01-01-0.json.gz";
        List<String> boundaries = KeyRangeSplitter.buildBoundaries(lastKey, prefix, jStar, '2', warmKeys, witnesses, 32);
        assertThat("variable-width dated keys must not yield no_boundaries", boundaries.size(), greaterThanOrEqualTo(12));
        assertTrue(boundaries.get(0).startsWith("gharchive/original/201"));
        assertTrue(boundaries.get(boundaries.size() - 1).startsWith("gharchive/original/202"));

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);
        provider.resetCounts();
        FileList parallel = runAsyncForPattern(pattern, storagePath, provider, 8, 8, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertThat("variable-width dated glob must invoke listObjectsRangePage", provider.rangeCalls(), greaterThan(0));
    }

    public void testSingleCharFallbackTwoCharAlphabet() {
        List<String> twoChar = KeyRangeSplitter.buildSingleCharBoundaries(
            "gharchive/original/2015-01-01-0.json.gz",
            "gharchive/original/20",
            new char[] { '1', '2' },
            32
        );
        assertEquals(List.of("gharchive/original/202"), twoChar);

        List<String> digits = KeyRangeSplitter.buildSingleCharBoundaries(
            "data/part-0",
            "data/part-",
            new char[] { '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' },
            32
        );
        assertEquals(9, digits.size());
        assertEquals("data/part-1", digits.get(0));
        assertEquals("data/part-9", digits.get(8));
    }

    private void assertParityAcrossConcurrencies(InMemoryRangeStorageProvider provider, boolean expectRangeCalls) throws Exception {
        FileList serial = runSerial(provider);
        for (int concurrency : CONCURRENCIES) {
            provider.resetCounts();
            FileList parallel = runAsync(provider, concurrency, concurrency, 1_000_000, 1_000_000, () -> false);
            assertExactFileListParity(serial, parallel);
            if (concurrency == 1) {
                assertEquals("concurrency=1 must not use range listing", 0, provider.rangeCalls());
            } else if (expectRangeCalls) {
                assertThat("expected range calls at concurrency=" + concurrency, provider.rangeCalls(), greaterThan(0));
            }
        }
    }

    public void testProbesFollowEmptyPagesWithContinuationToken() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        StoragePath storagePath = StoragePath.of(pattern);
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 4_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/%04x-%04x.parquet", i / 256, i), 32L);
        }

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);

        AtomicInteger pageCalls = new AtomicInteger();
        AtomicInteger fanOutCalls = new AtomicInteger();
        AtomicInteger probeSeq = new AtomicInteger();
        Map<String, String> pendingProbeBounds = new ConcurrentHashMap<>();
        Set<String> retriedBounds = ConcurrentHashMap.newKeySet();

        StorageProvider emptyFirstProbe = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                pageCalls.incrementAndGet();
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
                if (maxKeys == 1) {
                    if (token == null) {
                        String emptyToken = "empty-probe-" + probeSeq.incrementAndGet();
                        pendingProbeBounds.put(emptyToken, startAfter);
                        return new ListingPage(List.of(), emptyToken);
                    }
                    String expectedBound = pendingProbeBounds.remove(token);
                    assertEquals("continuation token reused for wrong probe bound", expectedBound, startAfter);
                    retriedBounds.add(startAfter);
                    return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, null);
                }
                fanOutCalls.incrementAndGet();
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList parallel = runAsyncForPattern(pattern, storagePath, emptyFirstProbe, 4, 4, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, parallel);
        assertEquals("probes must follow empty pages without falling back to serial", 2, pageCalls.get());
        assertThat("expected parallel range fan-out after probes", fanOutCalls.get(), greaterThan(0));
        assertTrue(
            "expected split-position probe round to retry empty page: " + retriedBounds,
            retriedBounds.contains("mlhd/0002") && retriedBounds.stream().anyMatch(b -> b.length() < 9)
        );
        assertTrue(
            "expected upper-anchor probe round to retry empty page: " + retriedBounds,
            retriedBounds.stream().anyMatch(b -> b.length() == 9 && b.compareTo("mlhd/0002") > 0)
        );
    }

    public void testProbeRepeatedContinuationTokenFallsBackToSerial() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        StoragePath storagePath = StoragePath.of(pattern);
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 1_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/%04x-%04x.parquet", i / 256, i), 32L);
        }

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);

        AtomicInteger pageCalls = new AtomicInteger();
        AtomicInteger repeatedProbeCalls = new AtomicInteger();
        StorageProvider stuckProbe = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                pageCalls.incrementAndGet();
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
                if (maxKeys == 1) {
                    if (token != null) {
                        repeatedProbeCalls.incrementAndGet();
                    }
                    return new ListingPage(List.of(), "stuck-probe-token");
                }
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList fallback = runAsyncForPattern(pattern, storagePath, stuckProbe, 4, 4, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, fallback);
        assertThat("expected repeated probe token to be detected", repeatedProbeCalls.get(), greaterThan(0));
        assertThat("expected fallback to serial pagination", pageCalls.get(), greaterThan(2));
    }

    public void testProbeCyclicContinuationTokensFallBackToSerial() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        StoragePath storagePath = StoragePath.of(pattern);
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 1_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/%04x-%04x.parquet", i / 256, i), 32L);
        }

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);

        AtomicInteger pageCalls = new AtomicInteger();
        AtomicInteger cycleCompletedCalls = new AtomicInteger();
        StorageProvider cyclicProbe = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                pageCalls.incrementAndGet();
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
                if (maxKeys == 1) {
                    if ("probe-token-b".equals(token)) {
                        cycleCompletedCalls.incrementAndGet();
                    }
                    String nextToken = "probe-token-a".equals(token) ? "probe-token-b" : "probe-token-a";
                    return new ListingPage(List.of(), nextToken);
                }
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList fallback = runAsyncForPattern(pattern, storagePath, cyclicProbe, 4, 4, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, fallback);
        assertThat("expected A->B->A probe token cycle to execute", cycleCompletedCalls.get(), greaterThan(0));
        assertThat("expected fallback to serial pagination", pageCalls.get(), greaterThan(2));
    }

    public void testProbeEmptyPageLimitFallsBackToSerial() throws Exception {
        String pattern = "s3://bucket/mlhd/*";
        StoragePath storagePath = StoragePath.of(pattern);
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 200);
        for (int i = 0; i < 1_000; i++) {
            provider.put(String.format(Locale.ROOT, "mlhd/%04x-%04x.parquet", i / 256, i), 32L);
        }

        FileList serial = GlobExpander.expandGlob(pattern, provider, List.of(), Map.of(), 1_000_000, 100, 1_000_000);

        AtomicInteger pageCalls = new AtomicInteger();
        AtomicReference<String> cappedBound = new AtomicReference<>();
        AtomicInteger cappedCalls = new AtomicInteger();
        StorageProvider endlessEmptyProbe = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return provider;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                pageCalls.incrementAndGet();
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
                if (maxKeys == 1) {
                    cappedBound.compareAndSet(null, startAfter);
                    if (startAfter.equals(cappedBound.get())) {
                        int call = cappedCalls.incrementAndGet();
                        return new ListingPage(List.of(), "fresh-empty-token-" + call);
                    }
                }
                return super.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token);
            }

            @Override
            public void close() {}
        };

        FileList fallback = runAsyncForPattern(pattern, storagePath, endlessEmptyProbe, 4, 4, 1_000_000, 1_000_000, () -> false);
        assertExactFileListParity(serial, fallback);
        assertEquals("expected exactly 64 range calls on capped probe bound", 64, cappedCalls.get());
        assertThat("expected fallback to serial pagination", pageCalls.get(), greaterThan(2));
    }

    private static void assertExactFileListParity(FileList expected, FileList actual) {
        assertEquals("file count mismatch", expected.fileCount(), actual.fileCount());
        assertEquals("FileSetFingerprint mismatch", expected.fileSetFingerprint(), actual.fileSetFingerprint());
        for (int i = 0; i < expected.fileCount(); i++) {
            assertEquals("entry mismatch at index " + i, expected.path(i), actual.path(i));
        }
    }

    private FileList runSerial(StorageProvider provider) throws IOException {
        return runSerialWithLimits(provider, 1_000_000, 1_000_000);
    }

    private FileList runSerialWithLimits(StorageProvider provider, int maxListedObjects, int maxDiscoveredFiles) throws IOException {
        return GlobExpander.expandGlob(PATTERN, provider, List.of(), Map.of(), maxDiscoveredFiles, 100, maxListedObjects);
    }

    private FileList runAsyncUnchecked(
        StorageProvider provider,
        int concurrency,
        int keyRangeConcurrency,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier isCancelled
    ) {
        try {
            return runAsync(provider, concurrency, keyRangeConcurrency, maxListedObjects, maxDiscoveredFiles, isCancelled);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private FileList runAsync(
        StorageProvider provider,
        int concurrency,
        int keyRangeConcurrency,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier isCancelled
    ) throws Exception {
        return runAsyncForPattern(
            PATTERN,
            STORAGE_PATH,
            provider,
            concurrency,
            keyRangeConcurrency,
            maxListedObjects,
            maxDiscoveredFiles,
            isCancelled
        );
    }

    private FileList runAsyncForPattern(
        String pattern,
        StoragePath storagePath,
        StorageProvider provider,
        int concurrency,
        int keyRangeConcurrency,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier isCancelled
    ) throws Exception {
        CompletableFuture<FileList> future = new CompletableFuture<>();
        Executor exec = executor;
        GlobExpander.expandAndCompactAsync(
            pattern,
            provider,
            List.of(),
            Map.of(),
            storagePath,
            maxDiscoveredFiles,
            100,
            maxListedObjects,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            concurrency,
            isCancelled,
            exec,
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
