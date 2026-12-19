/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Pins coordinator listing memory bounds across Phase 1 bounded prefix discovery and Phase 2
 * fan-out paged listing ({@link FileSplitProvider.SlotListingCoordinator}).
 */
public class ExternalListingBoundsTests extends ESTestCase {

    private static final Map<String, Object> FFW = Map.of("schema_resolution", "first_file_wins");

    public void testPhase1BoundedPrefixCapAndExactCharge() throws Exception {
        int totalFiles = 50_000;
        List<StorageEntry> files = new ArrayList<>(totalFiles);
        for (int i = 0; i < totalFiles; i++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%05d.csv", i)));
        }
        ListingWalkHarness harness = new ListingWalkHarness(files, ListingWalkHarness.LIST_PAGE_SIZE);
        String glob = "s3://bucket/data/*.csv";

        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        long baseline = breaker.getUsed();

        // Default partition_sample_size (1,000) under max_discovered_files = 50,000.
        assertBoundedPhase1(
            harness,
            breaker,
            baseline,
            50_000,
            new ExternalSourceSpec(glob, Map.of("format", "csv", "schema_resolution", "first_file_wins")),
            PartitionConfig.DEFAULT_PARTITION_SAMPLE_SIZE
        );

        // Custom partition_sample_size (250) under max_discovered_files = 50,000.
        int customSample = 250;
        assertBoundedPhase1(
            harness,
            breaker,
            baseline,
            50_000,
            new ExternalSourceSpec(
                glob,
                Map.of("format", "csv", "schema_resolution", "first_file_wins", PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, customSample)
            ),
            customSample
        );

        // Smaller max_discovered_files (400 < default sampleSize = 1,000) still caps retained files.
        ExternalSourceResolver cappedResolver = createCsvResolver(harness, breaker, () -> 400);
        ExternalPlanningReservation cappedReservation = new ExternalPlanningReservation(breaker);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        info.externalPlanning(cappedReservation);
        cappedResolver.planning(cappedReservation);
        try {
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            cappedResolver.resolve(
                List.of(new ExternalSourceSpec(glob, Map.of("format", "csv", "schema_resolution", "first_file_wins"))),
                null,
                null,
                Set.of(),
                Set.of(),
                null,
                false,
                future
            );
            expectThrows(DiscoveredFilesLimitException.class, future::actionGet);
        } finally {
            cappedReservation.close();
            assertEquals(baseline, breaker.getUsed());
        }
    }

    private static void assertBoundedPhase1(
        ListingWalkHarness harness,
        CircuitBreaker breaker,
        long baseline,
        int maxDiscoveredFiles,
        ExternalSourceSpec spec,
        int expectedSampleSize
    ) throws Exception {
        ExternalSourceResolver resolver = createCsvResolver(harness, breaker, () -> maxDiscoveredFiles);
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        info.externalPlanning(reservation);
        resolver.planning(reservation);
        try {
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, future);
            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);
            FileList listing = resolution.resolvedSource(spec).fileList();

            assertTrue(listing.isTruncated());
            assertThat(listing.fileCount(), lessThanOrEqualTo(Math.min(expectedSampleSize, maxDiscoveredFiles)));
            assertEquals(Math.min(expectedSampleSize, maxDiscoveredFiles), listing.fileCount());

            long expectedCharge = ExternalSourceResolver.listingPlanningCharge(listing);
            long formulaCharge = Math.max((long) listing.fileCount() * FileList.LISTING_BYTES_PER_ENTRY, listing.planningBytes())
                + (long) listing.fileCount() * ExternalSourceResolver.SCHEMA_MAP_BYTES_PER_FILE;
            assertEquals(formulaCharge, expectedCharge);
            assertNotEquals((long) listing.fileCount() * ExternalSourceSettings.PLANNING_BYTES_PER_DISCOVERED_FILE, expectedCharge);
            assertEquals(expectedCharge, reservation.queryHeld());
            assertEquals(baseline + expectedCharge, breaker.getUsed());
        } finally {
            reservation.close();
            assertEquals(0L, reservation.queryHeld());
            assertEquals(baseline, breaker.getUsed());
        }
    }

    public void testPhase2SinglePrefixFifoPagedBoundsAndEarlyStopRefund() throws Exception {
        int numPages = 6;
        int pageFiles = 8;
        int lowWater = 2;
        String pattern = "s3://bucket/data/*.csv";
        List<StorageEntry> files = new ArrayList<>(numPages * pageFiles);
        for (int i = 0; i < numPages * pageFiles; i++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%04d.csv", i)));
        }
        ListingWalkHarness harness = new ListingWalkHarness(files, pageFiles);
        AtomicInteger pageCalls = new AtomicInteger();
        CountDownLatch page4InFlight = new CountDownLatch(1);
        CountDownLatch allowPage4 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (pageCalls.incrementAndGet() == 4) {
                page4InFlight.countDown();
                awaitQuietly(allowPage4);
            }
        });

        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicLong peakHeld = new AtomicLong();
        PlanningMemory trackingMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
                peakHeld.accumulateAndGet(run.held(), Math::max);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = run.reservePage(bytes);
                peakHeld.accumulateAndGet(run.held(), Math::max);
                return r;
            }
        };

        Settings settings = Settings.EMPTY;
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness, settings)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                settings,
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                GlobExpander.truncatedFileListOf(List.of(files.getFirst()), pattern),
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, trackingMemory);

            PlainActionFuture<SplitDiscoveryResult> p1Future = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(ctx, io, p1Future);
            SplitDiscoveryResult p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(p1.resume());
            assertFalse(p1.resume().hasFanOut());

            long pagePhase2Bytes = Phase2Reservation.bytesForDiscovered(
                ctx.querySchema(),
                ctx.metadataColumnNames(),
                p1.fileSet(),
                pageFiles
            );
            long expectedMaxHeld = 2L * ((long) pageFiles * FileList.LISTING_BYTES_PER_ENTRY + pagePhase2Bytes) + (long) pageFiles
                * FileList.LISTING_BYTES_PER_ENTRY;

            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                lowWater,
                0
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue, pattern));
            queue.kickPrefetch();
            assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));

            Runnable assertBounds = () -> {
                ExternalSliceQueue.QueuePageSnapshot snap = queue.pageSnapshotForTest();
                assertThat("single-prefix FIFO planned pages must stay <= 2", snap.plannedPages(), lessThanOrEqualTo(2));
                assertThat("single-prefix FIFO prefetched pages must stay <= 1", snap.prefetchedPages(), lessThanOrEqualTo(1));
                assertThat("single-prefix FIFO total pages must stay <= 3", snap.totalPages(), lessThanOrEqualTo(3));
            };

            // Claim down to lowWater: plans page 2 (2 planned) and publishes prefetch of page 3 (1 prefetched -> 3 total).
            for (int i = 0; i < pageFiles - lowWater; i++) {
                assertNotNull(queue.nextSplit());
                assertBounds.run();
            }
            assertBusy(() -> {
                ExternalSliceQueue.QueuePageSnapshot snap = queue.pageSnapshotForTest();
                assertEquals("lowWater overlap must hold 2 planned pages", 2, snap.plannedPages());
                assertEquals("lowWater overlap must publish 1 prefetched page", 1, snap.prefetchedPages());
                assertEquals(3, snap.totalPages());
            });

            // Advance through page 2 until page 4 LIST parks, then release page 4 and stop early before page 6.
            for (int i = 0; i < pageFiles; i++) {
                assertNotNull(queue.nextSplit());
                assertBounds.run();
            }
            assertTrue("page 4 prefetch must start once page 3 plans", page4InFlight.await(10, TimeUnit.SECONDS));
            assertBounds.run();
            allowPage4.countDown();
            for (int claimed = 0; claimed < pageFiles; claimed++) {
                ExternalSplit split = queue.nextSplit();
                if (split == null) {
                    assertTrue(queue.needsRefill());
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                    split = queue.nextSplit();
                    assertNotNull(split);
                }
                assertBounds.run();
            }

            assertThat(
                "peak held() must stay within 2 * (pageFiles * 700 + Phase2Reservation(pageFiles)) + 1 * (pageFiles * 700)",
                peakHeld.get(),
                lessThanOrEqualTo(expectedMaxHeld)
            );

            // Early stop before exhausting all 6 pages must release all held bytes.
            queue.close();
            assertBusy(() -> {
                assertEquals(0L, run.held());
                assertEquals(0L, breaker.getUsed());
            });
        } finally {
            allowPage4.countDown();
            Releasables.close(run, reservation);
            io.shutdownNow();
            assertTrue(io.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    public void testPhase2FanOutPagedBoundsAndEarlyStopRefund() throws Exception {
        assertFanOutBounds(4, 4);
        // Disable permit limiting (= 0) so small test JVMs do not clamp blobStoreConcurrency below 16.
        assertFanOutBounds(16, 0);
    }

    private void assertFanOutBounds(int concurrency, int configuredMaxConcurrentRequests) throws Exception {
        int numSlots = 24;
        int pageFiles = 8;
        int lowWater = 2;
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>(numSlots * pageFiles);
        for (int s = 0; s < numSlots; s++) {
            for (int f = 0; f < pageFiles; f++) {
                fanOutFiles.add(entry(String.format(Locale.ROOT, "s3://bucket/part=%02d/f%d.csv", s, f)));
            }
        }
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.getFirst()), w -> {});
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, pageFiles + 2);
        CountDownLatch wave1InFlight = new CountDownLatch(concurrency);
        CountDownLatch allowWave1 = new CountDownLatch(1);
        CountDownLatch allowWave2 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            int eq = prefix.indexOf("part=");
            if (eq < 0) {
                return;
            }
            int slot = Integer.parseInt(prefix.substring(eq + 5, eq + 7));
            if (slot >= 1 && slot <= concurrency) {
                wave1InFlight.countDown();
                awaitQuietly(allowWave1);
            } else if (slot > concurrency) {
                awaitQuietly(allowWave2);
            }
        });

        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(64));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicLong peakHeld = new AtomicLong();
        PlanningMemory trackingMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
                peakHeld.accumulateAndGet(run.held(), Math::max);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = run.reservePage(bytes);
                peakHeld.accumulateAndGet(run.held(), Math::max);
                return r;
            }
        };

        Settings settings = Settings.builder()
            .put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), configuredMaxConcurrentRequests)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(concurrency + 2);
        try (StorageProviderRegistry reg = registry(harness, settings)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                settings,
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            assertEquals("effective splitDiscoveryConcurrency must match target C", concurrency, fsp.splitDiscoveryConcurrency());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.getFirst()), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, trackingMemory);

            PlainActionFuture<SplitDiscoveryResult> p1Future = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(ctx, io, p1Future);
            SplitDiscoveryResult p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            assertEquals(concurrency, coord.concurrencyForTest());

            // Gate wave 1 at full concurrency C, then allow wave 1 to buffer C ready pages.
            assertTrue("coordinator must saturate all C look-ahead slots in flight", wave1InFlight.await(10, TimeUnit.SECONDS));
            FileSplitProvider.SlotListingCoordinator.CoordinatorPageSnapshot wave1Snap = coord.pageSnapshotForTest();
            assertEquals(concurrency, wave1Snap.inFlight());
            assertEquals(0, wave1Snap.buffered());
            allowWave1.countDown();
            assertBusy(() -> assertEquals(concurrency, coord.pageSnapshotForTest().buffered()));
            int maxBuffered = coord.pageSnapshotForTest().buffered();

            long pagePhase2Bytes = Phase2Reservation.bytesForDiscovered(
                ctx.querySchema(),
                ctx.metadataColumnNames(),
                p1.fileSet(),
                pageFiles
            );
            long expectedMaxHeld = (long) numSlots * FileList.LISTING_BYTES_PER_ENTRY + 2L * ((long) pageFiles
                * FileList.LISTING_BYTES_PER_ENTRY + pagePhase2Bytes) + (long) (concurrency + 1) * ((long) pageFiles
                    * FileList.LISTING_BYTES_PER_ENTRY);

            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                lowWater,
                0
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue, wildcardPattern));
            queue.kickPrefetch();
            assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));

            // Claim down to lowWater so the queue plans slot 1 while slot 0 still holds 2 splits (2 planned pages).
            for (int i = 0; i < pageFiles - lowWater; i++) {
                assertNotNull(queue.nextSplit());
            }
            assertBusy(() -> {
                ExternalSliceQueue.QueuePageSnapshot qSnap = queue.pageSnapshotForTest();
                assertEquals("lowWater overlap must hold 2 planned pages", 2, qSnap.plannedPages());
                assertEquals("lowWater overlap must publish 1 prefetched page while wave 2 is gated", 1, qSnap.prefetchedPages());
                assertEquals(concurrency, coord.pageSnapshotForTest().unplannedTotal());
            });

            FileSplitProvider.SlotListingCoordinator.CoordinatorPageSnapshot gatedCoord = coord.pageSnapshotForTest();
            ExternalSliceQueue.QueuePageSnapshot gatedQueue = queue.pageSnapshotForTest();
            assertEquals(2, gatedQueue.plannedPages());
            assertEquals(1, gatedQueue.prefetchedPages());
            assertEquals(concurrency, gatedCoord.unplannedTotal());
            assertEquals(
                "gated planned + prefetched + coordinator in-flight + buffered pages must equal C + 3",
                concurrency + 3,
                gatedQueue.totalPages() + gatedCoord.unplannedTotal()
            );

            Runnable assertPerOwnerBounds = () -> {
                FileSplitProvider.SlotListingCoordinator.CoordinatorPageSnapshot coordSnap = coord.pageSnapshotForTest();
                ExternalSliceQueue.QueuePageSnapshot queueSnap = queue.pageSnapshotForTest();
                assertThat("queue planned pages must stay <= 2", queueSnap.plannedPages(), lessThanOrEqualTo(2));
                assertThat("queue total pages must stay <= 3", queueSnap.totalPages(), lessThanOrEqualTo(3));
                assertThat(
                    "coordinator in-flight + buffered pages must stay <= C",
                    coordSnap.unplannedTotal(),
                    lessThanOrEqualTo(concurrency)
                );
            };
            assertPerOwnerBounds.run();

            allowWave2.countDown();
            for (int claimed = 0; claimed < 2 * pageFiles; claimed++) {
                ExternalSplit split = queue.nextSplit();
                if (split == null) {
                    if (queue.needsRefill() == false) {
                        break;
                    }
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                    split = queue.nextSplit();
                    assertNotNull(split);
                }
                assertPerOwnerBounds.run();
            }

            assertEquals(concurrency, maxBuffered);
            assertThat("peak held() must stay within coordinator + queue formula", peakHeld.get(), lessThanOrEqualTo(expectedMaxHeld));

            // Early stop before all 24 slots are drained must release all held bytes.
            queue.close();
            assertBusy(() -> {
                assertEquals(0L, run.held());
                assertEquals(0L, breaker.getUsed());
            });
        } finally {
            allowWave1.countDown();
            allowWave2.countDown();
            Releasables.close(run, reservation);
            io.shutdownNow();
            assertTrue(io.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (latch.await(30, TimeUnit.SECONDS) == false) {
                throw new AssertionError("timed out waiting for latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static ExternalSourceResolver createCsvResolver(
        ListingWalkHarness harness,
        CircuitBreaker breaker,
        IntSupplier maxDiscoveredFiles
    ) {
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        NoConfigFormatReader reader = new NoConfigFormatReader() {
            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return new SimpleSourceMetadata(List.of(DatasetField.value("id", DataType.LONG, true)), "csv", object.path().toString());
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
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
                return Set.of(FormatSpec.of("csv", ".csv"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("csv", (s, bf) -> reader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            factory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(new PassThroughEncryptionService()),
            () -> false
        );
        return new ExternalSourceResolver(
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            module,
            Settings.EMPTY,
            null,
            null,
            ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
            null,
            maxDiscoveredFiles,
            null,
            null
        );
    }

    private static StorageProviderRegistry registry(ListingWalkHarness harness, Settings settings) {
        StorageProviderRegistry registry = new StorageProviderRegistry(settings);
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
        return registry;
    }

    private static FormatReaderRegistry csvFormats() {
        FormatReaderRegistry r = new FormatReaderRegistry(new DecompressionCodecRegistry());
        r.registerLazy("csv", (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")), Settings.EMPTY, null);
        r.registerExtension(".csv", "csv");
        r.byName("csv");
        return r;
    }

    private static SourceOperatorContext wiredOpCtx(Executor io, ExternalSliceQueue queue, String pattern) {
        return SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of(pattern))
            .attributes(
                List.of(
                    new FieldAttribute(
                        Source.EMPTY,
                        "a",
                        new EsField("a", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    )
                )
            )
            .executor(io)
            .config(FFW)
            .sliceQueue(queue)
            .build();
    }

    private static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 10, Instant.EPOCH);
    }

    private static final class PassThroughEncryptionService implements EncryptionService {
        @Override
        public EncryptedData encrypt(byte[] bytes) {
            return new EncryptedData("test-key", bytes.clone());
        }

        @Override
        public byte[] decrypt(EncryptedData encryptedData) {
            return encryptedData.payload();
        }
    }
}
