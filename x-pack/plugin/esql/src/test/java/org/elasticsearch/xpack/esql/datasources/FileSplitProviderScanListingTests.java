/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.greaterThan;

/**
 * Phase-2 scan listing on {@link FileSplitProvider#discoverSplitsAsync}: prefix fan-out,
 * cancel, cache hits, and the bounded first attempt declining fan-out.
 */
public class FileSplitProviderScanListingTests extends ESTestCase {

    private static final String PATTERN = "s3://bucket/data/date=2024-01-0*/*.parquet";
    private static final Map<String, Object> FFW = Map.of("schema_resolution", "first_file_wins");
    private static final int MATCHING_FOLDERS = 9;
    private static final int PADDING_FOLDERS = 40;

    /**
     * An unfiltered scan over a truncated {@code first_file_wins} listing fans out on the scan rail:
     * {@code listChildren} is used, listing passes follow matching folders, padding is skipped, and
     * the kept keys match a serial {@link GlobExpander#expandAndCompact}.
     */
    public void testUnfilteredScanFansOutAcrossMatchingFolders() throws Exception {
        List<StorageEntry> tree = folderTree(PADDING_FOLDERS, MATCHING_FOLDERS);
        FileList expected = GlobExpander.expandAndCompact(PATTERN, new ListingWalkHarness(tree), null, Map.of(), StoragePath.of(PATTERN));

        ListingWalkHarness harness = new ListingWalkHarness(tree);
        CountDownLatch overlapped = new CountDownLatch(2);
        harness.setListObjectsDelayNanos(() -> {
            overlapped.countDown();
            awaitQuietly(overlapped);
            return 0L;
        });
        ExecutorService io = Executors.newFixedThreadPool(4);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(truncatedContext(tree, () -> false), io, future);
            SplitDiscoveryResult result = future.actionGet(30, TimeUnit.SECONDS);

            assertEquals(MATCHING_FOLDERS, result.splits().size());
            assertEquals(pathsOf(expected), pathsOf(result.fileSet()));
            assertEquals("one listChildren of the prefix", 1, harness.listChildrenRequests());
            assertEquals("one listObjects per matching folder", MATCHING_FOLDERS, harness.listObjectsRequests());
            assertThat("folder drains overlap on the scan rail", harness.maxListObjectsInFlight(), greaterThan(1));
            assertFalse(
                "padding folders the glob cannot match must not be listed",
                harness.listedPrefixes().stream().anyMatch(p -> p.contains("date=2023-"))
            );
            assertFalse(
                "and listChildren must not visit them either",
                harness.childListedPrefixes().stream().anyMatch(p -> p.contains("date=2023-"))
            );
        } finally {
            terminate(io);
        }
    }

    /**
     * A dense one-dir prefix has no sibling folders to fan out over, so it stays one serial
     * {@code listObjects} chain and never asks {@code listChildren}.
     */
    public void testDenseOneDirPrefixStaysSerial() throws Exception {
        String pattern = "s3://bucket/data/*.parquet";
        List<StorageEntry> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(entry("s3://bucket/data/part-" + i + ".parquet"));
        }
        ListingWalkHarness harness = new ListingWalkHarness(files);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(truncatedContext(pattern, files, () -> false), EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);

            assertEquals(5, result.splits().size());
            assertEquals(0, harness.listChildrenRequests());
            assertThat("one serial prefix listing", harness.listObjectsRequests(), greaterThan(0));
        }
    }

    /**
     * A bounded parquet first attempt is ineligible for prefix fan-out, so {@code listChildren}
     * is not required.
     */
    public void testBoundedParquetFirstAttemptDoesNotFanOut() throws Exception {
        List<StorageEntry> tree = folderTree(PADDING_FOLDERS, MATCHING_FOLDERS);
        ListingWalkHarness harness = new ListingWalkHarness(tree);
        Settings settings = Settings.builder().put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), 1).build();
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = rangeAwareProvider(registry, settings);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(truncatedContext(tree, () -> false, 1), EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertThat("a bound still lists the prefix serially", harness.listObjectsRequests(), greaterThan(0));
            assertEquals("a bound declines prefix fan-out", 0, harness.listChildrenRequests());
            assertTrue("the first attempt stopped on the bound", result.fileSet().isTruncated());
        }
    }

    /**
     * A cancel that lands after every folder drain was submitted, but before any of them runs,
     * fails the scan listing as cancelled and does not start further LIST work.
     */
    public void testCancelWhileFolderDrainsAreInFlightFailsAsCancelled() throws Exception {
        List<StorageEntry> tree = folderTree(0, 4);
        ListingWalkHarness harness = new ListingWalkHarness(tree);
        AtomicBoolean cancelled = new AtomicBoolean();
        List<Runnable> submitted = new ArrayList<>();
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 16).build();
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry, null, settings);
            provider.discoverSplitsAsync(truncatedContext(tree, cancelled::get), submitted::add, future);
            assertEquals("listing hops off the calling thread", 1, submitted.size());
            submitted.remove(0).run();
            assertEquals("one drain per matching folder", 4, submitted.size());
            assertFalse(future.isDone());

            cancelled.set(true);
            while (submitted.isEmpty() == false) {
                submitted.remove(0).run();
            }
            expectThrows(TaskCancelledException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
            assertEquals("cancelled drains must not list folders", 0, harness.listObjectsRequests());
        }
    }

    /**
     * A repeat unbounded scan is served from {@code cachedListingAsync}, so the second
     * {@link FileSplitProvider#discoverSplitsAsync} asks the store nothing.
     */
    public void testRepeatUnboundedScanHitsTheListingCache() throws Exception {
        List<StorageEntry> tree = folderTree(PADDING_FOLDERS, MATCHING_FOLDERS);
        ListingWalkHarness harness = new ListingWalkHarness(tree);
        try (
            StorageProviderRegistry registry = registry(harness);
            ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)
        ) {
            DatasetListingService listingService = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            FileSplitProvider provider = provider(registry, listingService);

            PlainActionFuture<SplitDiscoveryResult> cold = new PlainActionFuture<>();
            provider.discoverSplitsAsync(truncatedContext(tree, () -> false), EsExecutors.DIRECT_EXECUTOR_SERVICE, cold);
            assertEquals(MATCHING_FOLDERS, cold.actionGet(10, TimeUnit.SECONDS).splits().size());
            int coldObjects = harness.listObjectsRequests();
            int coldChildren = harness.listChildrenRequests();
            assertThat(coldObjects, greaterThan(0));
            assertThat(coldChildren, greaterThan(0));

            PlainActionFuture<SplitDiscoveryResult> warm = new PlainActionFuture<>();
            provider.discoverSplitsAsync(truncatedContext(tree, () -> false), EsExecutors.DIRECT_EXECUTOR_SERVICE, warm);
            assertEquals(MATCHING_FOLDERS, warm.actionGet(10, TimeUnit.SECONDS).splits().size());
            assertEquals("warm scan does not list objects", coldObjects, harness.listObjectsRequests());
            assertEquals("warm scan does not list children", coldChildren, harness.listChildrenRequests());
        }
    }

    private static List<StorageEntry> folderTree(int paddingFolders, int matchingFolders) {
        List<StorageEntry> files = new ArrayList<>(paddingFolders + matchingFolders);
        for (int f = 0; f < paddingFolders; f++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2023-%06d/part.parquet", f)));
        }
        for (int d = 1; d <= matchingFolders; d++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2024-01-%02d/part.parquet", d)));
        }
        return files;
    }

    private static SplitDiscoveryContext truncatedContext(List<StorageEntry> tree, BooleanSupplier cancelled) {
        return truncatedContext(PATTERN, matchingPrefix(tree), cancelled, FormatReader.NO_LIMIT);
    }

    private static SplitDiscoveryContext truncatedContext(List<StorageEntry> tree, BooleanSupplier cancelled, int rowLimit) {
        return truncatedContext(PATTERN, matchingPrefix(tree), cancelled, rowLimit);
    }

    private static SplitDiscoveryContext truncatedContext(String pattern, List<StorageEntry> files, BooleanSupplier cancelled) {
        return truncatedContext(pattern, files, cancelled, FormatReader.NO_LIMIT);
    }

    private static SplitDiscoveryContext truncatedContext(
        String pattern,
        List<StorageEntry> files,
        BooleanSupplier cancelled,
        int rowLimit
    ) {
        FileList prefix = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern);
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", pattern),
            prefix,
            Map.of(),
            FFW,
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            cancelled,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            rowLimit,
            PlanningMemory.NONE
        );
    }

    private static List<StorageEntry> matchingPrefix(List<StorageEntry> tree) {
        for (StorageEntry entry : tree) {
            if (entry.path().toString().contains("date=2024-01-0")) {
                return List.of(entry);
            }
        }
        return List.of(tree.get(0));
    }

    private static List<String> pathsOf(FileList listing) {
        List<String> paths = new ArrayList<>(listing.fileCount());
        for (int i = 0; i < listing.fileCount(); i++) {
            paths.add(listing.path(i).toString());
        }
        return paths;
    }

    private static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 10, Instant.EPOCH);
    }

    private static StorageProviderRegistry registry(ListingWalkHarness harness) {
        StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY);
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
        return registry;
    }

    private static FileSplitProvider provider(StorageProviderRegistry registry) {
        return provider(registry, null, Settings.EMPTY);
    }

    private static FileSplitProvider provider(StorageProviderRegistry registry, DatasetListingService listingService) {
        return provider(registry, listingService, Settings.EMPTY);
    }

    private static FileSplitProvider provider(StorageProviderRegistry registry, DatasetListingService listingService, Settings settings) {
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            null,
            registry,
            null,
            settings,
            null,
            listingService,
            null,
            null
        );
    }

    private static FileSplitProvider rangeAwareProvider(StorageProviderRegistry registry, Settings settings) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> parquetRangeReader(), Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            registry,
            formatRegistry,
            settings,
            null,
            null,
            null,
            null
        );
    }

    private static RangeAwareFormatReader parquetRangeReader() {
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
                return List.of(new SplitRange(0, object.length(), Map.of("_stats.row_count", 1L)));
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (latch.await(30, TimeUnit.SECONDS) == false) {
                throw new AssertionError("timed out waiting for overlapping listObjects");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for overlapping listObjects", e);
        }
    }
}
