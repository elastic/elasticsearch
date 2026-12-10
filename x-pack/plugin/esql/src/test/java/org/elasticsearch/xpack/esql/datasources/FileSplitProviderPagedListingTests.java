/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Paged split discovery: one LIST page plus resume, chained pages matching eager, ineligible
 * configs staying eager, hive/template and globstar-prefix paging, caps across pages, empty
 * first page then survivors, truncated FileList.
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

    public void testHiveGlobPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/date=2024-01-0*/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
    }

    public void testStarGlobWithPartitionInfoPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata star = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*/*.csv");
        PartitionMetadata parts = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(StoragePath.of("s3://bucket/logs/year=2024/a.csv"), Map.of("year", 2024))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(star, FileList.EMPTY, FFW, parts, List.of()).withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
    }

    public void testTemplatePartitioningPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "partition_detection", "template", "partition_path", "year={year}"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
    }

    public void testHiveStrategyPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata(),
            FileList.EMPTY,
            Map.of("schema_resolution", "first_file_wins", "partition_detection", "hive"),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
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

    public void testGlobstarPrefixPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata globstar = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/raw/" + "**/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(globstar, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
        SourceMetadata ooni = new SimpleSourceMetadata(List.of(), "ndjson", "s3://bucket/raw/2024/03/" + "**/*.jsonl.gz");
        assertTrue(
            provider.listingShapeAllowsPaging(
                new SplitDiscoveryContext(ooni, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true)
            )
        );
    }

    public void testBraceFanOutStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata braces = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/{a,b}/" + "**/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(braces, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
        SourceMetadata enumerateKeys = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/{a}.csv");
        assertFalse(
            provider.listingShapeAllowsPaging(
                new SplitDiscoveryContext(enumerateKeys, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true)
            )
        );
    }

    public void testHivePruneHintsStayEager() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, FileList.EMPTY, FFW, hiveYearSchema(), List.of(yearEquals(2024)))
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
    }

    public void testHiveGlobstarWalkStaysEager() throws Exception {
        List<StorageEntry> files = hiveYearFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList schemaPrefix = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, schemaPrefix, FFW, hiveYearSchema(), List.of(yearEquals(2024)))
                .withPagedListing(true);
            assertFalse(provider.listingShapeAllowsPaging(ctx));
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertNull(result.resume());
            assertEquals(5, result.splits().size());
            assertTrue(harness.listChildrenRequests() > 0);
        }
    }

    public void testFolderRangeStaysEager() {
        FileSplitProvider provider = new FileSplitProvider();
        Map<String, Object> config = Map.of(
            "schema_resolution",
            "first_file_wins",
            "partition_spec",
            "year(@timestamp), month(@timestamp), day(@timestamp)"
        );
        FieldAttribute ts = new FieldAttribute(
            Source.EMPTY,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Expression bound = new GreaterThanOrEqual(
            Source.EMPTY,
            ts,
            new Literal(Source.EMPTY, Instant.parse("2024-06-15T00:00:00Z").toEpochMilli(), DataType.DATETIME)
        );
        SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, FileList.EMPTY, config, PartitionMetadata.EMPTY, List.of(bound))
            .withPagedListing(true);
        assertFalse(provider.listingShapeAllowsPaging(ctx));
        assertTrue(
            provider.listingShapeAllowsPaging(
                new SplitDiscoveryContext(hive, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true)
            )
        );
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

    public void testEmptyHivePageDoesNotWarnThenSurvivors() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/aa.txt"),
            entry("s3://bucket/logs/ab.txt"),
            entry("s3://bucket/logs/year=2024/c.csv"),
            entry("s3://bucket/logs/year=2024/d.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext("s3://bucket/logs/*/*.csv", hiveYearSchema());
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertTrue(first.splits().isEmpty());
            assertTrue(first.warnings().isEmpty());
            assertNotNull(first.resume());
            assertTrue(first.fileSet().isTruncated());
            SplitDiscoveryResult second = provider.discoverSplits(ctx.withResume(first.resume()));
            assertEquals(2, second.splits().size());
            assertTrue(second.warnings().isEmpty());
            assertNull(second.resume());
            for (var split : second.splits()) {
                assertEquals(Integer.valueOf(2024), ((FileSplit) split).partitionValues().get("year"));
            }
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
            Exception e = expectThrows(Exception.class, () -> provider.discoverSplits(ctx.withResume(first.resume())));
            assertTrue(e.getMessage().contains("esql.external.max_listed_objects"));
            assertTrue(e.getMessage().contains("Listing had already started when [esql.external.max_listed_objects] tripped."));
        }
    }

    public void testStreamedDiscoveredFilesCapIsResident() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_discovered_files", 3).build();
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(8), 2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = pagedContext();
            List<String> paths = new ArrayList<>();
            // Drain each page (resident = 0) so the cap is per-page, not cumulative keptSoFar.
            FileSplitProvider.ListedPage listed = provider.listListingPage(ctx, 0);
            SplitDiscoveryResult result = provider.planListedPage(ctx, listed);
            collectPaths(result, paths);
            while (result.resume() != null) {
                listed = provider.listListingPage(ctx.withResume(result.resume()), 0);
                result = provider.planListedPage(ctx.withResume(result.resume()), listed);
                collectPaths(result, paths);
            }
            assertEquals(8, paths.size());
        }
    }

    public void testSequentialPagedDiscoveredFilesCapIsCumulative() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_discovered_files", 3).build();
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(8), 2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = pagedContext();
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertEquals(2, first.splits().size());
            Exception e = expectThrows(Exception.class, () -> provider.discoverSplits(ctx.withResume(first.resume())));
            assertTrue(e.getMessage().contains("esql.external.max_discovered_files"));
        }
    }

    public void testStreamedDiscoveredFilesCapCountsResidentUnclaimed() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_discovered_files", 3).build();
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(8), 2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = pagedContext();
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertEquals(2, first.splits().size());
            Exception e = expectThrows(Exception.class, () -> provider.listListingPage(ctx.withResume(first.resume()), 2));
            assertTrue(e.getMessage().contains("esql.external.max_discovered_files"));
            assertTrue(e.getMessage().contains("Listing had already started when [esql.external.max_discovered_files] tripped."));
        }
    }

    public void testPlanPrefetchedPageTripsWhenResidentPlusPageExceedsCap() {
        Settings settings = Settings.builder().put("esql.external.max_discovered_files", 3).build();
        FileSplitProvider provider = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            null,
            new StorageProviderRegistry(settings),
            null,
            settings
        );
        DiscoveredFilesLimitException e = expectThrows(
            DiscoveredFilesLimitException.class,
            () -> provider.enforceResidentDiscoveredCap(2, 2)
        );
        assertTrue(e.getMessage().contains("esql.external.max_discovered_files"));
        provider.enforceResidentDiscoveredCap(1, 2);
    }

    public void testStreamedListingFloorRefundsWhenThePageIsPlanned() throws Exception {
        AtomicLong held = new AtomicLong();
        PlanningMemory memory = countingPageMemory(held);
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(4), 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, memory);
            FileSplitProvider.ListedPage listed = provider.listListingPage(ctx, 0);
            long afterList = held.get();
            assertTrue("streamed LIST charges the listing floor", afterList > 0);
            SplitDiscoveryResult result = provider.planListedPage(ctx, listed);
            assertTrue("planning refunds the listing FileList", held.get() < afterList);
            result.planningReservation().close();
            assertEquals(0, held.get());
        }
    }

    public void testEagerDiscoveredFilesCapIsCumulative() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_discovered_files", 3).build();
        List<StorageEntry> files = csvFiles(8);
        ListingWalkHarness harness = new ListingWalkHarness(files, 8);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            FileList prefix = GlobExpander.truncatedFileListOf(List.of(files.get(0)), PATTERN);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(metadata(), prefix, FFW, PartitionMetadata.EMPTY, List.of());
            Exception e = expectThrows(Exception.class, () -> provider.discoverSplits(ctx));
            assertTrue(e.getMessage().contains("esql.external.max_discovered_files"));
            assertFalse(e.getMessage().contains("Listing had already started"));
        }
    }

    public void testHiveYearStarPagesWithTypedPartitionValues() throws Exception {
        List<StorageEntry> files = hiveYearFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext("s3://bucket/logs/year=*/*.csv", hiveYearSchema());
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertTrue(result.warnings().isEmpty());
            assertEquals(1, harness.listObjectPages());
            for (var split : result.splits()) {
                assertEquals(Integer.valueOf(2024), ((FileSplit) split).partitionValues().get("year"));
            }
        }
    }

    public void testStarGlobOverYearFoldersPagesWithTypedPartitionValues() throws Exception {
        List<StorageEntry> files = hiveYearFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext("s3://bucket/logs/*/*.csv", hiveYearSchema());
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertTrue(result.warnings().isEmpty());
            assertEquals(1, harness.listObjectPages());
            for (var split : result.splits()) {
                assertEquals(Integer.valueOf(2024), ((FileSplit) split).partitionValues().get("year"));
            }
        }
    }

    public void testTemplateLayoutPages() throws Exception {
        List<StorageEntry> files = templateYearFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            Map<String, Object> config = Map.of(
                "schema_resolution",
                "first_file_wins",
                "partition_detection",
                "template",
                "partition_path",
                "{year}"
            );
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*/*.csv");
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, FileList.EMPTY, config, hiveYearSchema(), List.of())
                .withPagedListing(true);
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertTrue(result.warnings().isEmpty());
            assertEquals(1, harness.listObjectPages());
            for (var split : result.splits()) {
                assertEquals(Integer.valueOf(2024), ((FileSplit) split).partitionValues().get("year"));
            }
        }
    }

    public void testPagedHiveMatchesEagerRowIdentity() throws Exception {
        List<StorageEntry> files = hiveYearFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/year=*/*.csv";
            PartitionMetadata schema = hiveYearSchema();
            List<String> paged = new ArrayList<>();
            List<Object> pagedYears = new ArrayList<>();
            SplitDiscoveryContext ctx = hivePagedContext(pattern, schema);
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            collectPathsAndYears(result, paged, pagedYears);
            while (result.resume() != null) {
                result = provider.discoverSplits(ctx.withResume(result.resume()));
                collectPathsAndYears(result, paged, pagedYears);
            }
            FileList names = GlobExpander.fileListOf(files, pattern);
            PartitionMetadata valued = schema.valuedOver(names, PartitionConfig.fromConfig(FFW));
            SplitDiscoveryResult eager = provider.discoverSplits(
                new SplitDiscoveryContext(new SimpleSourceMetadata(List.of(), "csv", pattern), names, FFW, valued, List.of())
            );
            List<String> eagerPaths = new ArrayList<>();
            List<Object> eagerYears = new ArrayList<>();
            collectPathsAndYears(eager, eagerPaths, eagerYears);
            assertEquals(eagerPaths, paged);
            assertEquals(eagerYears, pagedYears);
            assertFalse(pagedYears.isEmpty());
            for (Object year : pagedYears) {
                assertEquals(Integer.valueOf(2024), year);
            }
        }
    }

    public void testUnfitPartitionValueOnPageTwoWarnsAndPages() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.csv"),
            entry("s3://bucket/logs/year=2024/b.csv"),
            entry("s3://bucket/logs/year=unknown/c.csv"),
            entry("s3://bucket/logs/year=2024/d.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext("s3://bucket/logs/year=*/*.csv", hiveYearSchema());
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertEquals(2, first.splits().size());
            assertNotNull(first.resume());
            assertTrue(first.warnings().isEmpty());
            assertEquals(1, harness.listObjectPages());
            SplitDiscoveryResult second = provider.discoverSplits(ctx.withResume(first.resume()));
            assertEquals(2, second.splits().size());
            assertEquals(2, harness.listObjectPages());
            boolean sawUnknown = false;
            Object typedYear = null;
            for (var split : second.splits()) {
                FileSplit file = (FileSplit) split;
                String path = file.path().toString();
                if (path.contains("year=unknown")) {
                    sawUnknown = true;
                    assertNull(file.partitionValues().get("year"));
                } else {
                    typedYear = file.partitionValues().get("year");
                }
            }
            assertTrue(sawUnknown);
            assertEquals(Integer.valueOf(2024), typedYear);
            assertFalse(second.warnings().isEmpty());
            assertTrue(second.warnings().stream().anyMatch(w -> w.contains("do not fit") && w.contains("unknown")));
        }
    }

    public void testOoniShapedGlobstarPagesOneList() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/raw/2024/03/a.jsonl.gz"),
            entry("s3://bucket/raw/2024/03/nested/b.jsonl.gz"),
            entry("s3://bucket/raw/2024/03/c.jsonl.gz"),
            entry("s3://bucket/raw/2024/03/d.jsonl.gz"),
            entry("s3://bucket/raw/2024/03/e.jsonl.gz")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "ndjson", "s3://bucket/raw/2024/03/" + "**/*.jsonl.gz");
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of())
                .withPagedListing(true);
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertEquals(1, harness.listObjectPages());
            List<String> paths = new ArrayList<>();
            collectPaths(result, paths);
            while (result.resume() != null) {
                result = provider.discoverSplits(ctx.withResume(result.resume()));
                collectPaths(result, paths);
            }
            assertTrue(paths.stream().anyMatch(p -> p.contains("/nested/")));
            assertEquals(3, harness.listObjectPages());
        }
    }

    private static void collectPaths(SplitDiscoveryResult result, List<String> into) {
        for (var split : result.splits()) {
            into.add(((FileSplit) split).path().toString());
        }
    }

    private static void collectPathsAndYears(SplitDiscoveryResult result, List<String> paths, List<Object> years) {
        for (var split : result.splits()) {
            FileSplit file = (FileSplit) split;
            paths.add(file.path().toString());
            years.add(file.partitionValues().get("year"));
        }
    }

    private static Expression yearEquals(int year) {
        FieldAttribute yearAttr = new FieldAttribute(
            Source.EMPTY,
            "year",
            new EsField("year", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        return new Equals(Source.EMPTY, yearAttr, new Literal(Source.EMPTY, year, DataType.INTEGER));
    }

    private static SplitDiscoveryContext pagedContext() {
        return new SplitDiscoveryContext(metadata(), FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true);
    }

    private static SplitDiscoveryContext hivePagedContext(String pattern, PartitionMetadata schema) {
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        return new SplitDiscoveryContext(meta, FileList.EMPTY, FFW, schema, List.of()).withPagedListing(true);
    }

    private static PartitionMetadata hiveYearSchema() {
        return new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
    }

    private static List<StorageEntry> hiveYearFiles(int n) {
        List<StorageEntry> files = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            files.add(entry("s3://bucket/logs/year=2024/part-" + i + ".csv"));
        }
        return files;
    }

    private static List<StorageEntry> templateYearFiles(int n) {
        List<StorageEntry> files = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            files.add(entry("s3://bucket/logs/2024/part-" + i + ".csv"));
        }
        return files;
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

    private static PlanningMemory countingPageMemory(AtomicLong held) {
        return new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                held.addAndGet(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                held.addAndGet(bytes);
                AtomicBoolean closed = new AtomicBoolean();
                return () -> {
                    if (closed.compareAndSet(false, true)) {
                        held.addAndGet(-bytes);
                    }
                };
            }
        };
    }
}
