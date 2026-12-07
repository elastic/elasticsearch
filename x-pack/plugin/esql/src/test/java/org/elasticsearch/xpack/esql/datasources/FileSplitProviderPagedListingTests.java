/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Paged split discovery: one LIST page plus resume, chained pages matching eager, ineligible
 * configs staying eager, caps across pages, empty first page then survivors, truncated FileList.
 */
public class FileSplitProviderPagedListingTests extends ESTestCase {

    private static final String PATTERN = "s3://bucket/logs/*.csv";
    private static final Map<String, Object> FFW = Map.of("schema_resolution", "first_file_wins");

    public void testOnePageReturnsResume() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryResult result = provider.discoverSplits(pagedContext());
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertEquals("2", result.resume().token());
            assertEquals(2, result.resume().listedSoFar());
            assertEquals(2, result.resume().keptSoFar());
            assertTrue(result.fileSet().isTruncated());
            assertEquals(1, harness.listObjectPages());
        }
    }

    public void testChainedResumesMatchEager() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            List<String> paged = new ArrayList<>();
            SplitDiscoveryContext ctx = pagedContext();
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            collectPaths(result, paged);
            while (result.resume() != null) {
                result = provider.discoverSplits(ctx.withResume(result.resume()));
                collectPaths(result, paged);
            }
            SplitDiscoveryResult eager = provider.discoverSplits(
                new SplitDiscoveryContext(metadata(), GlobExpander.fileListOf(files, PATTERN), FFW, PartitionMetadata.EMPTY, List.of())
            );
            List<String> eagerPaths = new ArrayList<>();
            collectPaths(eager, eagerPaths);
            assertEquals(eagerPaths, paged);
            assertNull(result.resume());
            assertFalse(result.fileSet().isTruncated());
        }
    }

    public void testIneligibleFileOrderStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryContext ubn = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "union_by_name"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ubn));
        SplitDiscoveryContext sortByName = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "file_sort_by", "name"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(sortByName));
        SplitDiscoveryContext orderDesc = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "file_order", "desc"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(orderDesc));
    }

    public void testHiveGlobStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/date=2024-01-0*/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testStarGlobWithPartitionInfoStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata star = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*/*.csv");
        PartitionMetadata parts = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(StoragePath.of("s3://bucket/logs/year=2024/a.csv"), Map.of("year", 2024))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(star, FileList.EMPTY, FFW, parts, List.of()).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testTemplatePartitioningStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "partition_detection", "template", "partition_path", "year={year}"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testHiveStrategyStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "partition_detection", "hive"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testCommaListStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata list = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/a/*.csv,s3://bucket/b/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(list, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testParquetGlobStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata parquet = new SimpleSourceMetadata(List.of(), "file", "s3://bucket/logs/*.parquet");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(parquet, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testIneligibleWalkStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata walk = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/" + "**/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(walk, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testEmptyPageThenSurvivors() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/aa.txt"),
            entry("s3://bucket/logs/ab.txt"),
            entry("s3://bucket/logs/c.csv"),
            entry("s3://bucket/logs/d.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryResult first = provider.discoverSplits(pagedContext());
            assertTrue(first.splits().isEmpty());
            assertNotNull(first.resume());
            assertTrue(first.fileSet().isTruncated());
            SplitDiscoveryResult second = provider.discoverSplits(pagedContext().withResume(first.resume()));
            assertEquals(2, second.splits().size());
            assertNull(second.resume());
        }
    }

    public void testTruncatedListingIsNotComplete() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(5), 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            SplitDiscoveryResult result = provider(registry).discoverSplits(pagedContext());
            assertTrue(result.fileSet().isTruncated());
            assertNotNull(result.resume());
        }
    }

    public void testNullPageOnFirstCallFallsBackToEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryResult result = provider.discoverSplits(pagedContext());
        assertTrue(result.splits().isEmpty());
        assertNull(result.resume());
    }

    public void testCapsUseResumeCounters() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_listed_objects", 3).build();
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(8), 2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = pagedContext();
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertEquals(2, first.splits().size());
            expectThrows(Exception.class, () -> provider.discoverSplits(ctx.withResume(first.resume())));
        }
    }

    private static void collectPaths(SplitDiscoveryResult result, List<String> into) {
        for (var split : result.splits()) {
            into.add(((FileSplit) split).path().toString());
        }
    }

    private static SplitDiscoveryContext pagedContext() {
        return new SplitDiscoveryContext(metadata(), FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true);
    }

    private static SourceMetadata metadata() {
        return new SimpleSourceMetadata(List.of(), "csv", PATTERN);
    }

    private static List<StorageEntry> csvFiles(int n) {
        List<StorageEntry> files = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            files.add(entry("s3://bucket/logs/part-" + i + ".csv"));
        }
        return files;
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
        return new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, Settings.EMPTY);
    }
}
