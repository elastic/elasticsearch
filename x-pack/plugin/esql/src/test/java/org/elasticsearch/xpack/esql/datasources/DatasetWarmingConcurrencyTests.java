/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.search.OnlinePrewarmingService;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.DatasetWarmingServiceTests.StubRangeAwareReader;
import org.elasticsearch.xpack.esql.datasources.DatasetWarmingServiceTests.StubStorageProvider;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.RecentUseHintStore;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.greaterThan;

/**
 * Concurrency tests for {@link DatasetWarmingService}:
 * <ul>
 *   <li>listing and footer flight coalescing across warmer + 4 overlapping live queries;</li>
 *   <li>leader-failure and leader-breaker-trip cancellation fallback when a live query overlaps warming;</li>
 *   <li>permit yielding when storage concurrency permits fall below half capacity;</li>
 *   <li>circuit-breaker trip handling and reservation cleanup.</li>
 * </ul>
 */
public class DatasetWarmingConcurrencyTests extends ESTestCase {

    private static final String IO_POOL = "esql_external_io_conc_test";

    private ThreadPool threadPool;

    @Before
    public void requireWarmingFeatureFlag() {
        assumeTrue("requires esql_external_cache_warming feature flag", ExternalSourceCacheSettings.WARMING_FEATURE_FLAG.isEnabled());
    }

    @After
    public void cleanupThreadPool() {
        if (threadPool != null) {
            terminate(threadPool);
            threadPool = null;
        }
    }

    public void testOverlappingFourLiveQueriesCoalesceOntoSingleWarmerListAndFooterGet() throws Exception {
        Settings settings = baseSettings();
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(settings, IO_POOL, 8, 100, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        Set<Setting<?>> registered = new HashSet<>(Federation.settings(true));
        registered.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        CountDownLatch warmerInListing = new CountDownLatch(1);
        CountDownLatch releaseListing = new CountDownLatch(1);
        AtomicInteger listAttempts = new AtomicInteger();
        StubStorageProvider storage = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                listAttempts.incrementAndGet();
                warmerInListing.countDown();
                try {
                    assertTrue(releaseListing.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.listObjects(prefix, recursive);
            }
        };
        storage.files.put(
            "s3://bucket/coalesce/a.parquet",
            new DatasetWarmingServiceTests.FileSpec("s3://bucket/coalesce/a.parquet", 128L, 1_000L, "v1")
        );

        CountDownLatch warmerInFooterGet = new CountDownLatch(1);
        CountDownLatch releaseFooterGet = new CountDownLatch(1);
        AtomicInteger footerLoads = new AtomicInteger();
        StubRangeAwareReader reader = new StubRangeAwareReader(settings);
        reader.onFooterLoadHook = () -> {
            footerLoads.incrementAndGet();
            warmerInFooterGet.countDown();
            try {
                assertTrue(releaseFooterGet.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        NoopCircuitBreaker breaker = new NoopCircuitBreaker("request");
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        DatasetListingService listingService = listingService(settings, cacheService);
        DataSourceModule module = buildModule(settings, bf, storage, reader, listingService);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
        RecentUseHintStore hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of());
        hintStore.recordDataset("ds_coalesce", "parquet");
        DatasetWarmingService warmer = createWarmer(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            hintStore,
            breaker,
            bf
        );

        try {
            warmer.start();
            Map<String, Object> datasetConfig = setDatasetState(clusterService, "ds_coalesce", "s3://bucket/coalesce/*.parquet");
            assertTrue("warmer did not enter listing", warmerInListing.await(10, TimeUnit.SECONDS));

            // Wait until all 4 live queries have submitted and attached to the warmer's in-flight listing entry.
            CountDownLatch listingSubscribed = new CountDownLatch(4);
            cacheService.setOnListingWaiterSubscribedForTests(k -> listingSubscribed.countDown());
            ExternalSourceSpec spec = new ExternalSourceSpec("s3://bucket/coalesce/*.parquet", datasetConfig);
            List<PlainActionFuture<ExternalSourceResolution>> resolveFutures = new ArrayList<>(4);
            for (int i = 0; i < 4; i++) {
                ExternalSourceResolver liveResolver = new ExternalSourceResolver(
                    threadPool.executor(IO_POOL),
                    module,
                    settings,
                    cacheService
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolveFutures.add(future);
                liveResolver.resolve(List.of(spec), null, null, null, null, null, false, future);
            }
            assertTrue("live queries did not attach to warmer listing flight", listingSubscribed.await(10, TimeUnit.SECONDS));
            assertEquals(1, listAttempts.get());
            for (PlainActionFuture<ExternalSourceResolution> future : resolveFutures) {
                assertFalse("live query must stay attached to in-flight warmer listing", future.isDone());
            }
            releaseListing.countDown();

            List<ExternalSourceResolution> resolutions = new ArrayList<>(4);
            for (PlainActionFuture<ExternalSourceResolution> future : resolveFutures) {
                resolutions.add(future.get(10, TimeUnit.SECONDS));
            }
            assertEquals(1, storage.listCalls.get());

            // Now warm enters Phase-2 footer GET; overlap 4 concurrent split discoveries onto the single footer flight.
            assertTrue("warmer did not enter footer GET", warmerInFooterGet.await(10, TimeUnit.SECONDS));
            CountDownLatch footerSubscribed = new CountDownLatch(4);
            reader.parsedFooters.setOnSyncWaiterSubscribedForTests(k -> footerSubscribed.countDown());
            FileSplitProvider querySplits = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                module.codecRegistry(),
                module.storageProviderRegistry(),
                module.formatReaderRegistry(),
                settings,
                threadPool.executor(IO_POOL),
                listingService,
                null,
                bf
            );
            List<PlainActionFuture<org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult>> splitFutures = new ArrayList<>(4);
            for (int i = 0; i < 4; i++) {
                ExternalSourceResolution.ResolvedSource resolved = resolutions.get(i).resolvedSource(spec);
                PlainActionFuture<org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult> sf = new PlainActionFuture<>();
                splitFutures.add(sf);
                querySplits.discoverSplitsAsync(
                    new org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext(
                        resolved.metadata(),
                        resolved.fileList(),
                        Map.of(),
                        datasetConfig,
                        null,
                        List.of(),
                        ExternalSchema.EMPTY
                    ),
                    threadPool.executor(IO_POOL),
                    sf
                );
            }
            assertTrue("split discoveries did not attach to warmer footer flight", footerSubscribed.await(10, TimeUnit.SECONDS));
            assertEquals(1, footerLoads.get());
            for (PlainActionFuture<org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult> sf : splitFutures) {
                assertFalse("split discovery must wait on coalesced warmer footer flight", sf.isDone());
            }
            releaseFooterGet.countDown();

            for (PlainActionFuture<org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult> sf : splitFutures) {
                assertEquals(1, sf.get(10, TimeUnit.SECONDS).splits().size());
            }
            assertEquals("must perform exactly 1 LIST across warmer + 4 queries", 1, storage.listCalls.get());
            assertEquals("must perform exactly 1 footer GET across warmer + 4 queries", 1, footerLoads.get());

            assertBusy(() -> {
                assertEquals(0, warmer.activeWarmCount());
                assertEquals(0L, breaker.getUsed());
            });
        } finally {
            releaseListing.countDown();
            releaseFooterGet.countDown();
            warmer.stop();
            warmer.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
        }
    }

    public void testOverlappingLiveQueryRetriesAsLeaderWhenWarmerListingFails() throws Exception {
        Settings settings = baseSettings();
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(settings, IO_POOL, 4, 100, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        Set<Setting<?>> registered = new HashSet<>(Federation.settings(true));
        registered.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        CountDownLatch warmerInListing = new CountDownLatch(1);
        CountDownLatch releaseWarmer = new CountDownLatch(1);
        AtomicInteger listCalls = new AtomicInteger();

        StubStorageProvider storage = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                int call = listCalls.getAndIncrement();
                if (call == 0) {
                    warmerInListing.countDown();
                    try {
                        assertTrue(releaseWarmer.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw ExceptionsHelper.convertToRuntime(new IOException("transient warmer S3 failure"));
                }
                return super.listObjects(prefix, recursive);
            }
        };
        storage.files.put(
            "s3://bucket/overlap/a.parquet",
            new DatasetWarmingServiceTests.FileSpec("s3://bucket/overlap/a.parquet", 128L, 1_000L, "v1")
        );

        StubRangeAwareReader reader = new StubRangeAwareReader(settings);
        NoopCircuitBreaker breaker = new NoopCircuitBreaker("request");
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        DatasetListingService listingService = listingService(settings, cacheService);
        DataSourceModule module = buildModule(settings, bf, storage, reader, listingService);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
        RecentUseHintStore hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of());
        hintStore.recordDataset("ds_overlap", "parquet");
        DatasetWarmingService warmer = createWarmer(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            hintStore,
            breaker,
            bf
        );

        try {
            warmer.start();
            Map<String, Object> datasetConfig = setDatasetState(clusterService, "ds_overlap", "s3://bucket/overlap/*.parquet");
            assertTrue("warmer did not enter listing", warmerInListing.await(10, TimeUnit.SECONDS));

            CountDownLatch listingSubscribed = new CountDownLatch(1);
            cacheService.setOnListingWaiterSubscribedForTests(k -> listingSubscribed.countDown());
            ExternalSourceResolver liveResolver = new ExternalSourceResolver(threadPool.executor(IO_POOL), module, settings, cacheService);
            ExternalSourceSpec spec = new ExternalSourceSpec("s3://bucket/overlap/*.parquet", datasetConfig);
            PlainActionFuture<ExternalSourceResolution> queryFuture = new PlainActionFuture<>();
            liveResolver.resolve(List.of(spec), null, null, null, null, null, false, queryFuture);
            assertTrue("live query did not attach to warmer listing flight", listingSubscribed.await(10, TimeUnit.SECONDS));
            assertFalse("live query must wait on coalesced warmer flight", queryFuture.isDone());

            releaseWarmer.countDown();

            ExternalSourceResolution resolution = queryFuture.get(10, TimeUnit.SECONDS);
            assertEquals(1, resolution.resolvedSource(spec).fileList().fileCount());
            assertBusy(() -> {
                assertEquals(0, warmer.activeWarmCount());
                assertEquals(0L, breaker.getUsed());
            });
            assertEquals(
                1L,
                module.externalSourceMetrics().usageAccumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR)
            );
        } finally {
            releaseWarmer.countDown();
            warmer.stop();
            warmer.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
        }
    }

    public void testOverlappingLiveQueryRetriesAsLeaderWhenWarmerHitsBreaker() throws Exception {
        Settings settings = baseSettings();
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(settings, IO_POOL, 4, 100, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        Set<Setting<?>> registered = new HashSet<>(Federation.settings(true));
        registered.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        CountDownLatch warmerInListing = new CountDownLatch(1);
        CountDownLatch releaseWarmer = new CountDownLatch(1);
        AtomicInteger listCalls = new AtomicInteger();

        StubStorageProvider storage = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                int call = listCalls.getAndIncrement();
                if (call == 0) {
                    warmerInListing.countDown();
                    try {
                        assertTrue(releaseWarmer.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new CircuitBreakingException("warmer breaker tripped", 128L, 64L, CircuitBreaker.Durability.TRANSIENT);
                }
                return super.listObjects(prefix, recursive);
            }
        };
        storage.files.put(
            "s3://bucket/cb-overlap/a.parquet",
            new DatasetWarmingServiceTests.FileSpec("s3://bucket/cb-overlap/a.parquet", 128L, 1_000L, "v1")
        );

        StubRangeAwareReader reader = new StubRangeAwareReader(settings);
        NoopCircuitBreaker breaker = new NoopCircuitBreaker("request");
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        DatasetListingService listingService = listingService(settings, cacheService);
        DataSourceModule module = buildModule(settings, bf, storage, reader, listingService);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
        RecentUseHintStore hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of());
        hintStore.recordDataset("ds_cb_overlap", "parquet");
        DatasetWarmingService warmer = createWarmer(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            hintStore,
            breaker,
            bf
        );

        try {
            warmer.start();
            Map<String, Object> datasetConfig = setDatasetState(clusterService, "ds_cb_overlap", "s3://bucket/cb-overlap/*.parquet");
            assertTrue("warmer did not enter listing", warmerInListing.await(10, TimeUnit.SECONDS));

            CountDownLatch listingSubscribed = new CountDownLatch(1);
            cacheService.setOnListingWaiterSubscribedForTests(k -> listingSubscribed.countDown());
            ExternalSourceResolver liveResolver = new ExternalSourceResolver(threadPool.executor(IO_POOL), module, settings, cacheService);
            ExternalSourceSpec spec = new ExternalSourceSpec("s3://bucket/cb-overlap/*.parquet", datasetConfig);
            PlainActionFuture<ExternalSourceResolution> queryFuture = new PlainActionFuture<>();
            liveResolver.resolve(List.of(spec), null, null, null, null, null, false, queryFuture);
            assertTrue("live query did not attach to warmer listing flight", listingSubscribed.await(10, TimeUnit.SECONDS));
            assertFalse("live query must wait on coalesced warmer flight", queryFuture.isDone());

            releaseWarmer.countDown();

            ExternalSourceResolution resolution = queryFuture.get(10, TimeUnit.SECONDS);
            assertEquals(1, resolution.resolvedSource(spec).fileList().fileCount());
            assertBusy(() -> {
                assertEquals(0, warmer.activeWarmCount());
                assertEquals(0L, breaker.getUsed());
                assertEquals(
                    1L,
                    module.externalSourceMetrics().usageAccumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BREAKER)
                );
            });
        } finally {
            releaseWarmer.countDown();
            warmer.stop();
            warmer.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
        }
    }

    public void testYieldsWhenStoragePermitsBelowHalfCapacity() throws Exception {
        Settings settings = Settings.builder().put(baseSettings()).put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build();
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(settings, IO_POOL, 4, 50, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        Set<Setting<?>> registered = new HashSet<>(Federation.settings(true));
        registered.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        CountDownLatch twoPermitsHeld = new CountDownLatch(2);
        CountDownLatch releasePermits = new CountDownLatch(1);
        StubStorageProvider storage = new StubStorageProvider();
        storage.files.put(
            "s3://bucket/permits/a.parquet",
            new DatasetWarmingServiceTests.FileSpec("s3://bucket/permits/a.parquet", 128L, 1_000L, "v1")
        );
        storage.onListHook = () -> {
            twoPermitsHeld.countDown();
            try {
                assertTrue(releasePermits.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        StubRangeAwareReader reader = new StubRangeAwareReader(settings);
        NoopCircuitBreaker breaker = new NoopCircuitBreaker("request");
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        DatasetListingService listingService = listingService(settings, cacheService);
        DataSourceModule module = buildModule(settings, bf, storage, reader, listingService);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
        setDatasetState(clusterService, "ds_permits", "s3://bucket/permits/*.parquet");
        RecentUseHintStore hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of());
        DatasetWarmingService warmer = createWarmer(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            hintStore,
            breaker,
            bf
        );

        StorageProvider s3 = module.storageProviderRegistry().createProvider("s3", settings, Map.of());
        for (int i = 0; i < 2; i++) {
            threadPool.executor(IO_POOL).execute(() -> {
                try (var it = s3.listObjects(StoragePath.of("s3://bucket/held/"), false)) {
                    it.hasNext();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
        assertTrue("permits were not held", twoPermitsHeld.await(10, TimeUnit.SECONDS));
        int callsBeforeWarm = storage.listCalls.get();

        try {
            warmer.start();
            warmer.onQueryUseDataset("ds_permits", "parquet");

            assertBusy(() -> {
                assertEquals(0, warmer.activeWarmCount());
                assertThat(
                    module.externalSourceMetrics().usageAccumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET),
                    greaterThan(0L)
                );
            });
            assertEquals(callsBeforeWarm, storage.listCalls.get());
        } finally {
            releasePermits.countDown();
            warmer.stop();
            warmer.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
        }
    }

    public void testCircuitBreakerTripAbortsAndReleasesReservation() throws Exception {
        Settings settings = baseSettings();
        threadPool = new TestThreadPool(
            getTestName(),
            new FixedExecutorBuilder(settings, IO_POOL, 2, 50, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        Set<Setting<?>> registered = new HashSet<>(Federation.settings(true));
        registered.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        StubStorageProvider storage = new StubStorageProvider();
        storage.files.put(
            "s3://bucket/cb/a.parquet",
            new DatasetWarmingServiceTests.FileSpec("s3://bucket/cb/a.parquet", 128L, 1_000L, "v1")
        );
        StubRangeAwareReader reader = new StubRangeAwareReader(settings);
        AtomicBoolean failOnReserve = new AtomicBoolean(true);
        CircuitBreaker trippingBreaker = new NoopCircuitBreaker("request") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (failOnReserve.get() && bytes > 0L) {
                    throw new CircuitBreakingException("test breaker tripped", bytes, 0L, Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(new NoopCircuitBreaker("bf")).build();
        ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
        DatasetListingService listingService = listingService(settings, cacheService);
        DataSourceModule module = buildModule(settings, bf, storage, reader, listingService);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, new ClusterSettings(settings, registered));
        setDatasetState(clusterService, "ds_cb", "s3://bucket/cb/*.parquet");
        RecentUseHintStore hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of());
        DatasetWarmingService warmer = createWarmer(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            hintStore,
            trippingBreaker,
            bf
        );

        try {
            warmer.start();
            warmer.onQueryUseDataset("ds_cb", "parquet");

            assertBusy(() -> {
                assertEquals(0, warmer.activeWarmCount());
                assertThat(
                    module.externalSourceMetrics().usageAccumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BREAKER),
                    greaterThan(0L)
                );
                assertEquals(0L, trippingBreaker.getUsed());
            });
        } finally {
            warmer.stop();
            warmer.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
        }
    }

    private static Settings baseSettings() {
        return Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), true)
            .put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "5m")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "5m")
            .put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), true)
            .build();
    }

    private static DatasetListingService listingService(Settings settings, ExternalSourceCacheService cacheService) {
        return new DatasetListingService(
            settings,
            cacheService,
            () -> ExternalSourceSettings.MAX_DISCOVERED_FILES.get(settings),
            () -> ExternalSourceSettings.MAX_GLOB_EXPANSION.get(settings),
            () -> ExternalSourceSettings.MAX_LISTED_OBJECTS.get(settings),
            () -> ExternalSourceSettings.MAX_DIRECTORY_LISTINGS.get(settings)
        );
    }

    private static DatasetWarmingService createWarmer(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DataSourceModule module,
        ExternalSourceCacheService cacheService,
        DatasetListingService listingService,
        RecentUseHintStore hintStore,
        CircuitBreaker breaker,
        BlockFactory bf
    ) {
        return new DatasetWarmingService(
            settings,
            clusterService,
            threadPool,
            module,
            cacheService,
            listingService,
            OnlinePrewarmingService.NOOP,
            hintStore,
            breaker,
            bf,
            IO_POOL,
            () -> 0L,
            System::currentTimeMillis
        );
    }

    private static DataSourceModule buildModule(
        Settings settings,
        BlockFactory bf,
        StubStorageProvider storage,
        StubRangeAwareReader reader,
        DatasetListingService listingService
    ) {
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings s) {
                return Map.of("s3", DatasetWarmingServiceTests.stubStorageProviderFactory(storage));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings s) {
                return Map.of("parquet", (s1, bf1) -> reader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        return new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            settings,
            bf,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(DatasetWarmingServiceTests.PASS_THROUGH_ENCRYPTION),
            () -> false,
            null,
            null,
            null,
            MeterRegistry.NOOP,
            LocalFileAccess.UNRESTRICTED,
            null,
            listingService
        );
    }

    private static Map<String, Object> setDatasetState(ClusterService clusterService, String datasetName, String resource) {
        DataSource ds = new DataSource("src1", "s3", null, Map.of("endpoint", new DataSourceSetting("http://127.0.0.1:9999", false)), true);
        Dataset dataset = new Dataset(datasetName, new DataSourceReference("src1"), resource, null, Map.of(), null, true);
        ProjectMetadata pm = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("src1", ds)))
            .putCustom(DatasetMetadata.TYPE, new DatasetMetadata(Map.of(datasetName, dataset)))
            .build();
        ClusterState next = ClusterState.builder(clusterService.state())
            .metadata(Metadata.builder(clusterService.state().metadata()).put(pm))
            .build();
        ClusterServiceUtils.setState(clusterService, next);
        return DatasetRewriter.datasetConfig(ds, dataset);
    }
}
