/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configurator;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListedObjectsLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end tests exercising {@link ExternalSourceResolver}, {@link DatasetListingService},
 * {@link ClusterSettings} registration, and {@link GlobExpander} key-range splitting on
 * Gate-1-shaped {@code gharchive} and {@code mlhd} object layouts.
 */
public class KeyRangeListingEndToEndTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final String GHARCHIVE_PATTERN = "s3://bucket/gharchive/original/*";
    private static final String MLHD_PATTERN = "s3://bucket/mlhd/*";
    private static final List<PartitionFilterHint> NONEXISTENT_FILE_HINT = List.of(
        new PartitionFilterHint(FileMetadataColumns.NAME, Operator.EQUALS, List.of("__nonexistent__"))
    );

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

    /** Mirrors {@code EsqlPlugin.createComponents} setting registration and live dynamic watch. */
    public void testClusterSettingsRegistersAndWatchesKeyRangeSplitEnabled() {
        Set<Setting<?>> registered = new HashSet<>(Federation.settings());
        assertTrue(
            "Federation.settings() (added by EsqlPlugin#getSettings) must contain KEY_RANGE_SPLIT_ENABLED",
            registered.contains(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED)
        );
        Settings nodeSettings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), false)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, registered);
        AtomicBoolean liveFlag = new AtomicBoolean();
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED, liveFlag::set);
        assertFalse(liveFlag.get());

        clusterSettings.applySettings(Settings.builder().put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), true).build());
        assertTrue("dynamic update must flip liveFlag consumed by DatasetListingService", liveFlag.get());
    }

    /**
     * Reproduces Gate 1: {@code FROM gharchive METADATA _file.name | WHERE _file.name == "__nonexistent__" | STATS c = COUNT(*)}
     * with {@code schema_resolution=first_file_wins}, {@code cache.enabled=false},
     * {@code key_range_split.enabled=true}, and {@code external_paged_reducers=false}.
     */
    public void testGharchiveNonexistentFileNameFilterUsesKeyRangeSplit() throws Exception {
        InMemoryRangeStorageProvider provider = buildGharchiveProvider();
        verifyResolverNonexistentFileFilterSplits(GHARCHIVE_PATTERN, provider, "gharchive/original/20", ".json.gz", "json");
    }

    /**
     * Reproduces Gate 1: {@code FROM mlhd METADATA _file.name | WHERE _file.name == "__nonexistent__" | STATS c = COUNT(*)}
     * with {@code schema_resolution=first_file_wins}, {@code cache.enabled=false},
     * {@code key_range_split.enabled=true}, and {@code external_paged_reducers=false}.
     */
    public void testMlhdNonexistentFileNameFilterUsesKeyRangeSplit() throws Exception {
        InMemoryRangeStorageProvider provider = buildMlhdProvider(50_000);
        verifyResolverNonexistentFileFilterSplits(MLHD_PATTERN, provider, "mlhd/", ".txt.zst", "csv");
    }

    /** Direct unbounded async listing sanity check on the exact {@code gharchive} and {@code mlhd} layouts. */
    public void testUnboundedAsyncListingSplitsBothLayouts() throws Exception {
        verifyUnboundedSplits(GHARCHIVE_PATTERN, buildGharchiveProvider(), "gharchive/original/");
        verifyUnboundedSplits(MLHD_PATTERN, buildMlhdProvider(50_000), "mlhd/");
    }

    /**
     * Bounded {@code _file.*} listing whose filter matches more than {@code maxFiles} within the first
     * two warm-start pages must short-circuit with zero range calls and exact prefix truncation.
     */
    public void testBoundedFileNameFilterMatchingWarmStartShortCircuitsWithoutRangeCalls() throws Exception {
        InMemoryRangeStorageProvider provider = buildMlhdProvider(5_000);
        List<PartitionFilterHint> matchAll = List.of(
            new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*.txt.zst"))
        );
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), true)
            .build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            cache.setEnabled(false);
            DatasetListingService listingService = new DatasetListingService(
                settings,
                cache,
                () -> 1_000_000,
                () -> 100,
                () -> 1_000_000,
                () -> 3_000,
                () -> true
            );
            CompletableFuture<FileList> future = new CompletableFuture<>();
            listingService.expandAsync(
                MLHD_PATTERN,
                provider,
                matchAll,
                Map.of("schema_resolution", "first_file_wins"),
                StoragePath.of(MLHD_PATTERN),
                new ListingExtents(1_000),
                PlanningMemory.NONE,
                () -> false,
                16,
                executor,
                ActionListener.wrap(future::complete, future::completeExceptionally),
                null
            );
            FileList result = future.get(30, TimeUnit.SECONDS);
            assertEquals(1_000, result.fileCount());
            assertTrue("exceeding maxFiles during warm-start must set truncated=true", result.isTruncated());
            assertEquals("warm-start truncation must issue 0 range calls", 0, provider.rangeCalls());
            assertEquals("should stop at page 2 once >1000 matches seen", 2, provider.pageCalls());
        }
    }

    /**
     * Bounded {@code _file.*} listing whose matches start after the two warm-start pages must enter
     * key-range listing and return the exact same truncated prefix as the serial listing path.
     */
    public void testBoundedFileNameFilterPastWarmStartMatchesSerialResult() throws Exception {
        // 50,000 keys total; only keys starting with 'f' (~3,125 keys, all well past pages 1-2) match.
        List<PartitionFilterHint> lateMatch = List.of(
            new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("f*.txt.zst"))
        );
        InMemoryRangeStorageProvider parallelProvider = buildMlhdProvider(50_000);
        InMemoryRangeStorageProvider serialProvider = buildMlhdProvider(50_000);
        FileList parallelResult = expandWithKeyRangeFlag(parallelProvider, lateMatch, new ListingExtents(1_000), true);
        FileList serialResult = expandWithKeyRangeFlag(serialProvider, lateMatch, new ListingExtents(1_000), false);

        assertThat("late-matching bounded _file.* filter must use key-range listing", parallelProvider.rangeCalls(), greaterThan(0));
        assertEquals("serial path must not use key-range listing", 0, serialProvider.rangeCalls());
        assertEquals(1_000, serialResult.fileCount());
        assertEquals(serialResult.fileCount(), parallelResult.fileCount());
        assertEquals(serialResult.isTruncated(), parallelResult.isTruncated());
        assertTrue(parallelResult.isTruncated());
        List<StoragePath> expectedPaths = new ArrayList<>(serialResult.fileCount());
        List<StoragePath> actualPaths = new ArrayList<>(parallelResult.fileCount());
        for (int i = 0; i < serialResult.fileCount(); i++) {
            expectedPaths.add(serialResult.path(i));
            actualPaths.add(parallelResult.path(i));
        }
        assertEquals(expectedPaths, actualPaths);
    }

    private FileList expandWithKeyRangeFlag(
        InMemoryRangeStorageProvider provider,
        List<PartitionFilterHint> hints,
        ListingExtents extents,
        boolean keyRangeEnabled
    ) throws Exception {
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), keyRangeEnabled)
            .build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            cache.setEnabled(false);
            DatasetListingService listingService = new DatasetListingService(
                settings,
                cache,
                () -> 1_000_000,
                () -> 100,
                () -> 1_000_000,
                () -> 3_000,
                () -> keyRangeEnabled
            );
            CompletableFuture<FileList> future = new CompletableFuture<>();
            listingService.expandAsync(
                MLHD_PATTERN,
                provider,
                hints,
                Map.of("schema_resolution", "first_file_wins"),
                StoragePath.of(MLHD_PATTERN),
                extents,
                PlanningMemory.NONE,
                () -> false,
                16,
                executor,
                ActionListener.wrap(future::complete, future::completeExceptionally),
                null
            );
            return future.get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Bounded {@code _file.*} listing with sparse-but-plentiful matches (1 in 25 across 50k keys,
     * {@code maxFiles=100}) must stop once the key-ordered prefix satisfies {@code maxFiles + 1}:
     * it must not fail with {@code ListedObjectsLimitException} when {@code maxListedObjects} is just
     * above serial's count, must list far fewer keys than the whole bucket, must refund discarded
     * slice reservations, and must match serial paths and truncation flag.
     */
    public void testBoundedSparsePlentifulFileNameFilterStopsAtSatisfiedPrefix() throws Exception {
        int totalKeys = 50_000;
        int maxFiles = 100;
        List<PartitionFilterHint> sparseHit = List.of(
            new PartitionFilterHint(FileMetadataColumns.NAME, Operator.LIKE, List.of("*-hit.txt.zst"))
        );
        InMemoryRangeStorageProvider serialRaw = buildMlhdSparseProvider(totalKeys, 25);
        CountingStorageProvider serialProvider = new CountingStorageProvider(serialRaw);
        FileList serialResult = expandWithKeyRangeFlag(
            serialProvider,
            sparseHit,
            new ListingExtents(maxFiles),
            3_000,
            false,
            PlanningMemory.NONE
        );
        int serialListed = serialProvider.entriesReturned();
        assertEquals(maxFiles, serialResult.fileCount());
        assertTrue(serialResult.isTruncated());
        // Pages 1-2 (2,000 keys) contain 80 matches (<= maxFiles=100), so warm-start cannot short-circuit.
        assertThat("serial must list past warm-start pages 1-2", serialListed, greaterThan(2_000));

        // Set maxListedObjects just above serial's count (serialListed + 100), far below totalKeys (50,000).
        int tightListedLimit = serialListed + 100;
        InMemoryRangeStorageProvider parallelRaw = buildMlhdSparseProvider(totalKeys, 25);
        CountingStorageProvider parallelProvider = new CountingStorageProvider(parallelRaw);
        AtomicLong netReserved = new AtomicLong();
        AtomicLong refundedBytes = new AtomicLong();
        PlanningMemory trackingMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                netReserved.addAndGet(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                netReserved.addAndGet(bytes);
                AtomicBoolean closed = new AtomicBoolean();
                return () -> {
                    if (closed.compareAndSet(false, true)) {
                        netReserved.addAndGet(-bytes);
                        refundedBytes.addAndGet(bytes);
                    }
                };
            }
        };

        FileList parallelResult = expandWithKeyRangeFlag(
            parallelProvider,
            sparseHit,
            new ListingExtents(maxFiles),
            tightListedLimit,
            true,
            trackingMemory
        );

        assertEquals(serialResult.fileCount(), parallelResult.fileCount());
        assertEquals(serialResult.isTruncated(), parallelResult.isTruncated());
        List<StoragePath> expectedPaths = new ArrayList<>(serialResult.fileCount());
        List<StoragePath> actualPaths = new ArrayList<>(parallelResult.fileCount());
        for (int i = 0; i < serialResult.fileCount(); i++) {
            expectedPaths.add(serialResult.path(i));
            actualPaths.add(parallelResult.path(i));
        }
        assertEquals(expectedPaths, actualPaths);
        // Must cancel remaining slices promptly rather than scanning all 50k keys.
        int maxExpectedListed = serialListed + 16_000;
        assertTrue(
            "expected bounded prefix cancellation (serialListed="
                + serialListed
                + ", parallelListed="
                + parallelProvider.entriesReturned()
                + ", maxExpected="
                + maxExpectedListed
                + ")",
            parallelProvider.entriesReturned() <= maxExpectedListed
        );
        // Prefix-only failure parity: when maxListedObjects is strictly below what serial needs, parallel must also fail.
        InMemoryRangeStorageProvider tooTightRaw = buildMlhdSparseProvider(totalKeys, 25);
        CountingStorageProvider tooTightProvider = new CountingStorageProvider(tooTightRaw);
        ExecutionException failure = expectThrows(
            ExecutionException.class,
            () -> expandWithKeyRangeFlag(tooTightProvider, sparseHit, new ListingExtents(maxFiles), 2_000, true, PlanningMemory.NONE)
        );
        assertTrue(
            "expected ListedObjectsLimitException cause, got " + failure.getCause(),
            failure.getCause() instanceof ListedObjectsLimitException
        );
    }

    private FileList expandWithKeyRangeFlag(
        StorageProvider provider,
        List<PartitionFilterHint> hints,
        ListingExtents extents,
        int maxListedObjects,
        boolean keyRangeEnabled,
        PlanningMemory memory
    ) throws Exception {
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), keyRangeEnabled)
            .build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            cache.setEnabled(false);
            DatasetListingService listingService = new DatasetListingService(
                settings,
                cache,
                () -> 1_000_000,
                () -> 100,
                () -> maxListedObjects,
                () -> 3_000,
                () -> keyRangeEnabled
            );
            CompletableFuture<FileList> future = new CompletableFuture<>();
            listingService.expandAsync(
                MLHD_PATTERN,
                provider,
                hints,
                Map.of("schema_resolution", "first_file_wins"),
                StoragePath.of(MLHD_PATTERN),
                extents,
                memory,
                () -> false,
                16,
                executor,
                ActionListener.wrap(future::complete, future::completeExceptionally),
                null
            );
            return future.get(30, TimeUnit.SECONDS);
        }
    }

    private static InMemoryRangeStorageProvider buildMlhdSparseProvider(int count, int matchEvery) {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        long step = (1L << 32) / count;
        for (int i = 0; i < count; i++) {
            long val = i * step;
            String suffix = (i + 1) % matchEvery == 0 ? "-hit.txt.zst" : ".txt.zst";
            provider.put(String.format(Locale.ROOT, "mlhd/%08x-0000-0000-0000-000000000000%s", val, suffix), 64L);
        }
        return provider;
    }

    private static final class CountingStorageProvider extends DelegatingStorageProvider {
        private final StorageProvider delegate;
        private final AtomicInteger entriesReturned = new AtomicInteger();

        CountingStorageProvider(StorageProvider delegate) {
            this.delegate = delegate;
        }

        @Override
        protected StorageProvider delegate() {
            return delegate;
        }

        int entriesReturned() {
            return entriesReturned.get();
        }

        @Override
        public void close() {}

        @Override
        public StorageProvider.ListingPage listObjectsPage(
            StoragePath prefix,
            String namePrefix,
            boolean recursive,
            String continuationToken
        ) throws IOException {
            StorageProvider.ListingPage page = delegate.listObjectsPage(prefix, namePrefix, recursive, continuationToken);
            if (page != null) {
                entriesReturned.addAndGet(page.entries().size());
            }
            return page;
        }

        @Override
        public StorageProvider.ListingPage listObjectsRangePage(
            StoragePath prefix,
            String namePrefix,
            boolean recursive,
            String startAfter,
            String endInclusive,
            int maxKeys,
            String continuationToken
        ) throws IOException {
            StorageProvider.ListingPage page = delegate.listObjectsRangePage(
                prefix,
                namePrefix,
                recursive,
                startAfter,
                endInclusive,
                maxKeys,
                continuationToken
            );
            if (page != null) {
                entriesReturned.addAndGet(page.entries().size());
            }
            return page;
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
            StorageIterator inner = delegate.listObjects(prefix, namePrefix, recursive);
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return inner.hasNext();
                }

                @Override
                public StorageEntry next() {
                    StorageEntry entry = inner.next();
                    entriesReturned.incrementAndGet();
                    return entry;
                }

                @Override
                public void close() throws IOException {
                    inner.close();
                }
            };
        }
    }

    private void verifyUnboundedSplits(String pattern, InMemoryRangeStorageProvider provider, String keyPrefix) throws Exception {
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), true)
            .build();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            cache.setEnabled(false);
            DatasetListingService listingService = new DatasetListingService(
                settings,
                cache,
                () -> 1_000_000,
                () -> 100,
                () -> 1_000_000,
                () -> 3_000,
                () -> true
            );
            Level prevLevel = LogManager.getLogger(GlobExpander.class).getLevel();
            Configurator.setLevel(GlobExpander.class.getName(), Level.DEBUG);
            try (MockLog mockLog = MockLog.capture(GlobExpander.class)) {
                List<String> captured = Collections.synchronizedList(new ArrayList<>());
                MockLog.LoggingExpectation splitExpectation = new MockLog.LoggingExpectation() {
                    @Override
                    public void match(LogEvent event) {
                        captured.add(event.getLevel() + ": " + event.getMessage().getFormattedMessage());
                    }

                    @Override
                    public void assertMatched() {
                        boolean sawSplit = captured.stream()
                            .anyMatch(m -> m.contains("split at pos [") && m.contains("ranges (concurrency ["));
                        assertTrue(
                            "expected Key-range split log for "
                                + keyPrefix
                                + " (pageCalls="
                                + provider.pageCalls()
                                + ", rangeCalls="
                                + provider.rangeCalls()
                                + ", captured="
                                + captured
                                + ")",
                            sawSplit
                        );
                    }
                };
                mockLog.addExpectation(splitExpectation);
                CompletableFuture<FileList> future = new CompletableFuture<>();
                listingService.expandAsync(
                    pattern,
                    provider,
                    NONEXISTENT_FILE_HINT,
                    Map.of("schema_resolution", "first_file_wins"),
                    StoragePath.of(pattern),
                    ListingExtents.UNBOUNDED,
                    PlanningMemory.NONE,
                    () -> false,
                    16,
                    executor,
                    ActionListener.wrap(future::complete, future::completeExceptionally),
                    null
                );
                FileList result = future.get(30, TimeUnit.SECONDS);
                assertEquals(
                    "all-rejected _file.name filter should promote single anchor (isTruncated=" + result.isTruncated() + ")",
                    1,
                    result.fileCount()
                );
                assertThat(
                    "unbounded listing for "
                        + keyPrefix
                        + " must invoke listObjectsRangePage (pageCalls="
                        + provider.pageCalls()
                        + ", rangeCalls="
                        + provider.rangeCalls()
                        + ", captured="
                        + captured
                        + ")",
                    provider.rangeCalls(),
                    greaterThan(0)
                );
                mockLog.assertAllExpectationsMatched();
            } finally {
                Configurator.setLevel(GlobExpander.class.getName(), prevLevel);
            }
        }
    }

    private void verifyResolverNonexistentFileFilterSplits(
        String pattern,
        InMemoryRangeStorageProvider provider,
        String expectedPrefix,
        String ext,
        String formatName
    ) throws Exception {
        Map<String, Object> config = new HashMap<>();
        config.put("schema_resolution", "first_file_wins");
        config.put("format", formatName);
        ExternalSourceSpec spec = new ExternalSourceSpec(pattern, config);

        // Build exact logical plan: FROM <ds> METADATA _file.name | WHERE _file.name == "__nonexistent__" | STATS c = COUNT(*)
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(SRC, Literal.keyword(SRC, pattern), config);
        Filter filter = new Filter(
            SRC,
            relation,
            new Equals(SRC, new UnresolvedAttribute(SRC, FileMetadataColumns.NAME), Literal.keyword(SRC, "__nonexistent__"))
        );
        NamedExpression countExpr = new Alias(SRC, "c", new UnresolvedFunction(SRC, "COUNT", List.of()));
        LogicalPlan plan = new Aggregate(SRC, filter, List.of(), List.of(countExpr));

        Set<ExternalSourceSpec> specsRequiringStats = ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan);
        Set<ExternalSourceSpec> specsReadingNoRows = SchemaDiscoveryPathExtractor.specsReadingNoRows(plan);

        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), false)
            .put(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED.getKey(), true)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, new HashSet<>(Federation.settings()));
        AtomicBoolean liveKeyRangeEnabled = new AtomicBoolean();
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.KEY_RANGE_SPLIT_ENABLED, liveKeyRangeEnabled::set);
        assertTrue(liveKeyRangeEnabled.get());

        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings)) {
            cache.setEnabled(false);
            DatasetListingService listingService = new DatasetListingService(
                settings,
                cache,
                () -> 1_000_000,
                () -> 100,
                () -> 1_000_000,
                () -> 3_000,
                liveKeyRangeEnabled::get
            );
            DataSourceModule module = singleSchemeModule(withReadableObjects(provider), ext, formatName);
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                executor,
                module,
                settings,
                cache,
                null,
                16,
                null,
                () -> 1_000_000,
                () -> 100,
                () -> 1_000_000,
                () -> 3_000,
                listingService
            );

            Level prevLevel = LogManager.getLogger(GlobExpander.class).getLevel();
            Configurator.setLevel(GlobExpander.class.getName(), Level.DEBUG);
            try (MockLog mockLog = MockLog.capture(GlobExpander.class)) {
                List<String> captured = Collections.synchronizedList(new ArrayList<>());
                mockLog.addExpectation(new MockLog.LoggingExpectation() {
                    @Override
                    public void match(LogEvent event) {
                        captured.add(event.getLevel() + ": " + event.getMessage().getFormattedMessage());
                    }

                    @Override
                    public void assertMatched() {
                        boolean sawSplit = captured.stream()
                            .anyMatch(
                                m -> m.contains("Key-range listing [" + pattern + "] split at pos [") && m.contains("ranges (concurrency [")
                            );
                        assertTrue(
                            "expected Key-range split DEBUG log for "
                                + pattern
                                + " (pageCalls="
                                + provider.pageCalls()
                                + ", rangeCalls="
                                + provider.rangeCalls()
                                + ", captured="
                                + captured
                                + ")",
                            sawSplit
                        );
                    }
                });
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolver.resolve(
                    List.of(spec),
                    Map.of(spec, NONEXISTENT_FILE_HINT),
                    null,
                    specsRequiringStats,
                    specsReadingNoRows,
                    null,
                    false, // pragma external_paged_reducers = false
                    future
                );
                ExternalSourceResolution resolution = future.get(30, TimeUnit.SECONDS);
                FileList fileList = resolution.resolvedSource(spec).fileList();
                assertThat(
                    "expected key-range listing for "
                        + expectedPrefix
                        + " (pageCalls="
                        + provider.pageCalls()
                        + ", rangeCalls="
                        + provider.rangeCalls()
                        + ", specsRequiringStats="
                        + specsRequiringStats
                        + ", specsReadingNoRows="
                        + specsReadingNoRows
                        + ", isInferenceAnchor="
                        + fileList.isInferenceAnchor()
                        + ", isTruncated="
                        + fileList.isTruncated()
                        + ", fileCount="
                        + fileList.fileCount()
                        + ")",
                    provider.rangeCalls(),
                    greaterThan(0)
                );
                assertTrue(
                    "promoted anchor with truncated=false satisfies DatasetDiscovery.schemaListingIsComplete()",
                    DatasetDiscovery.shared(fileList).schemaListingIsComplete()
                );
                mockLog.assertAllExpectationsMatched();
            } finally {
                Configurator.setLevel(GlobExpander.class.getName(), prevLevel);
            }
        }
    }

    private static InMemoryRangeStorageProvider buildGharchiveProvider() {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        LocalDate start = LocalDate.of(2015, 1, 1);
        LocalDate end = LocalDate.of(2026, 12, 22);
        for (LocalDate d = start; d.isAfter(end) == false; d = d.plusDays(1)) {
            for (int hour = 0; hour < 24; hour++) {
                provider.put(String.format(Locale.ROOT, "gharchive/original/%s-%d.json.gz", d, hour), 64L);
            }
        }
        return provider;
    }

    private static InMemoryRangeStorageProvider buildMlhdProvider(int count) {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1000);
        long step = (1L << 32) / count;
        for (int i = 0; i < count; i++) {
            long val = i * step;
            provider.put(String.format(Locale.ROOT, "mlhd/%08x-0000-0000-0000-000000000000.txt.zst", val), 64L);
        }
        return provider;
    }

    private static StorageProvider withReadableObjects(StorageProvider delegate) {
        return new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return delegate;
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                return stubObject(path, 64L);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return stubObject(path, length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, java.time.Instant lastModified) {
                return stubObject(path, length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, java.time.Instant lastModified, String version) {
                return stubObject(path, length);
            }

            @Override
            public void close() {}
        };
    }

    private static StorageObject stubObject(StoragePath path, long length) {
        return new StorageObject() {
            @Override
            public void attachMetrics(org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public long length() {
                return length;
            }

            @Override
            public java.time.Instant lastModified() {
                return java.time.Instant.EPOCH;
            }

            @Override
            public java.io.InputStream newStream() {
                return java.io.InputStream.nullInputStream();
            }

            @Override
            public java.io.InputStream newStream(long position, long len) {
                return java.io.InputStream.nullInputStream();
            }

            @Override
            public org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity storageIdentity() {
                return org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject.NOOP;
            }
        };
    }

    private DataSourceModule singleSchemeModule(StorageProvider provider, String ext, String formatName) {
        NoConfigFormatReader reader = new NoConfigFormatReader() {
            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                String location = object.path().toString();
                return new SourceMetadata() {
                    @Override
                    public List<DatasetField> schema() {
                        return List.of(new DatasetField("id", DatasetField.Kind.VALUE, DataType.KEYWORD, true, Map.of()));
                    }

                    @Override
                    public String sourceType() {
                        return formatName;
                    }

                    @Override
                    public String location() {
                        return location;
                    }
                };
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String formatName() {
                return formatName;
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(ext);
            }

            @Override
            public void close() {}
        };

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of(formatName, ext));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", new StorageProviderFactory() {
                    @Override
                    public StorageProvider create(Settings s) {
                        return provider;
                    }

                    @Override
                    public Configured<StorageProvider> createTrackingConsumedKeys(Settings s, Map<String, Object> config) {
                        return Configured.empty(provider);
                    }
                });
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of(formatName, (s, bf) -> reader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        return new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            null,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            null,
            () -> false
        );
    }
}
