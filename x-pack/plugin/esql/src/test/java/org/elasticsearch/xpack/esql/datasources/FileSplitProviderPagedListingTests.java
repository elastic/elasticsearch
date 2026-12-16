/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListedObjectsLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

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

    public void testPagedFanOutTwoFolderSlotsOutOfOrderCompletionEmitsInSlotOrder() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(20, 2, 1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        CountDownLatch slot0Started = new CountDownLatch(1);
        CountDownLatch releaseSlot0 = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("date=2024-01-01");
        harness.setListObjectsDelayNanos(() -> {
            slot0Started.countDown();
            awaitQuietly(releaseSlot0);
            return 0L;
        });
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);

            assertTrue(slot0Started.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertTrue(harness.enumeratedFiles().stream().anyMatch(p -> p.contains("date=2024-01-02"))));
            assertFalse("slot 1 finishing early must not emit before slot 0", page1Future.isDone());

            releaseSlot0.countDown();
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(1, page1.splits().size());
            assertEquals("s3://bucket/logs/date=2024-01-01/part-0.csv", ((FileSplit) page1.splits().get(0)).path().toString());
            assertNotNull(page1.resume());
            assertTrue(page1.resume().hasFanOut());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                0,
                0
            );
            queue.setRefill((cont, cancelled, listener) -> provider.discoverSplitsAsync(ctx.withResume(cont.resume()), io, listener));
            try {
                assertEquals("s3://bucket/logs/date=2024-01-01/part-0.csv", ((FileSplit) queue.nextSplit()).path().toString());
                assertNull("slot 1 must wait for refill, not jump ahead", queue.nextSplit());
                assertTrue(queue.needsRefill());

                PlainActionFuture<Void> refillDone = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(refillDone);
                refillDone.actionGet(10, TimeUnit.SECONDS);

                assertEquals("s3://bucket/logs/date=2024-01-02/part-0.csv", ((FileSplit) queue.nextSplit()).path().toString());
                assertNull(queue.nextSplit());
                assertFalse(queue.needsRefill());
                assertEquals(2, harness.listObjectPages());
                assertTrue(harness.listChildrenRequests() > 0);
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("date=2023-")));
            } finally {
                queue.close();
            }
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutMultiPageFoldersMatchEagerAndNeverMixTokens() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(15, 3, 5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            List<String> pagedPaths = new ArrayList<>();
            Releasable fanOut = null;
            try {
                PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, firstFuture);
                SplitDiscoveryResult result = firstFuture.actionGet(10, TimeUnit.SECONDS);
                fanOut = result.resume() != null ? result.resume().fanOut() : null;
                collectPaths(result, pagedPaths);
                Releasables.close(result.planningReservation());
                while (result.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(result.resume()), io, nextFuture);
                    result = nextFuture.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(result, pagedPaths);
                    Releasables.close(result.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }

            assertEquals(9, harness.listObjectPages());
            assertTrue(harness.listChildrenRequests() > 0);

            SplitDiscoveryContext eagerCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                GlobExpander.truncatedFileListOf(List.of(files.get(15)), pattern),
                FFW,
                PartitionMetadata.EMPTY,
                List.of()
            );
            PlainActionFuture<SplitDiscoveryResult> eagerFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(eagerCtx, io, eagerFuture);
            SplitDiscoveryResult eager = eagerFuture.actionGet(10, TimeUnit.SECONDS);
            List<String> eagerPaths = new ArrayList<>();
            collectPaths(eager, eagerPaths);

            assertEquals(eagerPaths, pagedPaths);
            assertEquals(15, pagedPaths.size());
        } finally {
            terminate(io);
        }
    }

    private record RecordedPageCall(String prefix, String namePrefix, boolean recursive, @Nullable String token) {}

    public void testPagedFanOutPushesLiteralNamePrefixAcrossPagesAndMultiSlotResume() throws Exception {
        String pattern = "s3://bucket/logs/*/01[0-1]*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/2022/010.csv"),
            entry("s3://bucket/logs/2022/011.csv"),
            entry("s3://bucket/logs/2022/019.csv"), // decoy: passes namePrefix="01", filtered by matcher
            entry("s3://bucket/logs/2022/999.csv"), // excluded by namePrefix="01"
            entry("s3://bucket/logs/2023/010.csv"),
            entry("s3://bucket/logs/2023/999.csv"),
            entry("s3://bucket/logs/2024/010.csv"),
            entry("s3://bucket/logs/2024/011.csv"), // slotIndex == 2 continuation page
            entry("s3://bucket/logs/2024/999.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        List<RecordedPageCall> pageCalls = Collections.synchronizedList(new ArrayList<>());
        ExecutorService io = Executors.newFixedThreadPool(4);
        AtomicInteger resumeAtSlot2PlusWithToken = new AtomicInteger();
        try {
            List<String> pagedPaths = runPagedListing(pattern, harness, pageCalls, io, resume -> {
                if (resume.slotIndex() >= 2 && resume.token() != null) {
                    resumeAtSlot2PlusWithToken.incrementAndGet();
                }
            });
            assertTrue("expected multi-page continuation resume at slotIndex >= 2", resumeAtSlot2PlusWithToken.get() > 0);
            assertEquals(
                List.of(
                    "s3://bucket/logs/2022/010.csv",
                    "s3://bucket/logs/2022/011.csv",
                    "s3://bucket/logs/2023/010.csv",
                    "s3://bucket/logs/2024/010.csv",
                    "s3://bucket/logs/2024/011.csv"
                ),
                pagedPaths
            );
            assertFalse(pageCalls.isEmpty());
            assertTrue("expected token != null continuation calls", pageCalls.stream().anyMatch(c -> c.token() != null));
            for (RecordedPageCall call : pageCalls) {
                assertEquals("01", call.namePrefix());
                assertTrue(call.recursive());
            }
            assertFalse("non-01 key must not be enumerated", harness.enumeratedFiles().contains("s3://bucket/logs/2022/999.csv"));
            assertFalse("non-01 key must not be enumerated", harness.enumeratedFiles().contains("s3://bucket/logs/2024/999.csv"));
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutGlobstarFallbackAndPreGlobstarPrefixPushdown() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/2022/sub_a/nested/x.csv"),
            entry("s3://bucket/logs/2022/other/x.csv"),
            entry("s3://bucket/logs/2023/sub_b/x.csv"),
            entry("s3://bucket/logs/2024/sub_c/x.csv"),
            entry("s3://bucket/logs/2022/01a.csv"),
            entry("s3://bucket/logs/2023/nested/01b.csv")
        );
        ExecutorService io = Executors.newFixedThreadPool(4);
        try {
            // 1. Globstar at or before dirDepth -> namePrefix == ""
            for (String pattern : List.of("s3://bucket/logs/**" + "/01*.csv", "s3://bucket/logs/*/**" + "/01*.csv")) {
                List<RecordedPageCall> pageCalls = Collections.synchronizedList(new ArrayList<>());
                List<String> pagedPaths = runPagedListing(pattern, new ListingWalkHarness(files, 1), pageCalls, io, null);
                assertEquals(List.of("s3://bucket/logs/2022/01a.csv", "s3://bucket/logs/2023/nested/01b.csv"), pagedPaths);
                assertFalse(pageCalls.isEmpty());
                for (RecordedPageCall call : pageCalls) {
                    assertEquals("", call.namePrefix());
                }
            }

            // 2. Globstar AFTER dirDepth -> depth 1 pushes namePrefix == "sub_"
            String preGlobstarPattern = "s3://bucket/logs/*/sub_*/**" + "/x.csv";
            ListingWalkHarness harness = new ListingWalkHarness(files, 1);
            List<RecordedPageCall> pageCalls = Collections.synchronizedList(new ArrayList<>());
            List<String> pagedPaths = runPagedListing(preGlobstarPattern, harness, pageCalls, io, null);
            assertEquals(
                List.of(
                    "s3://bucket/logs/2022/sub_a/nested/x.csv",
                    "s3://bucket/logs/2023/sub_b/x.csv",
                    "s3://bucket/logs/2024/sub_c/x.csv"
                ),
                pagedPaths
            );
            assertFalse(pageCalls.isEmpty());
            for (RecordedPageCall call : pageCalls) {
                assertEquals("sub_", call.namePrefix());
            }
            assertFalse(harness.enumeratedFiles().contains("s3://bucket/logs/2022/other/x.csv"));
        } finally {
            terminate(io);
        }
    }

    private static List<String> runPagedListing(
        String pattern,
        ListingWalkHarness harness,
        List<RecordedPageCall> pageCalls,
        ExecutorService io,
        @Nullable Consumer<ListingResume> onResume
    ) throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        StorageProvider recording = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return harness;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                pageCalls.add(new RecordedPageCall(dir.toString(), namePrefix, recursive, token));
                return harness.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public void close() throws IOException {
                harness.close();
            }
        };
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> recording));
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            List<String> pagedPaths = new ArrayList<>();
            Releasable fanOut = null;
            try {
                PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, firstFuture);
                SplitDiscoveryResult result = firstFuture.actionGet(10, TimeUnit.SECONDS);
                fanOut = result.resume() != null ? result.resume().fanOut() : null;
                collectPaths(result, pagedPaths);
                Releasables.close(result.planningReservation());
                while (result.resume() != null) {
                    if (onResume != null) {
                        onResume.accept(result.resume());
                    }
                    PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(result.resume()), io, nextFuture);
                    result = nextFuture.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(result, pagedPaths);
                    Releasables.close(result.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }
            return pagedPaths;
        }
    }

    public void testPagedFanOutMixedFileAndFolderSlots() throws Exception {
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/a.csv"),
            entry("s3://bucket/logs/b.csv"),
            entry("s3://bucket/logs/sub1/c.csv"),
            entry("s3://bucket/logs/sub1/d.csv"),
            entry("s3://bucket/logs/sub1/e.csv"),
            entry("s3://bucket/logs/sub2/f.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            List<String> pagedPaths = new ArrayList<>();
            Releasable fanOut = null;
            try {
                PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, firstFuture);
                SplitDiscoveryResult result = firstFuture.actionGet(10, TimeUnit.SECONDS);
                fanOut = result.resume() != null ? result.resume().fanOut() : null;
                collectPaths(result, pagedPaths);
                Releasables.close(result.planningReservation());
                while (result.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(result.resume()), io, nextFuture);
                    result = nextFuture.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(result, pagedPaths);
                    Releasables.close(result.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }
            assertEquals(
                List.of(
                    "s3://bucket/logs/a.csv",
                    "s3://bucket/logs/b.csv",
                    "s3://bucket/logs/sub1/c.csv",
                    "s3://bucket/logs/sub1/d.csv",
                    "s3://bucket/logs/sub1/e.csv",
                    "s3://bucket/logs/sub2/f.csv"
                ),
                pagedPaths
            );
            assertTrue(harness.listChildrenRequests() > 0);
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutCancelReleasesBufferedMemoryAndSkipsUnstartedSlots() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 6, 1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        CountDownLatch slot1Buffered = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("date=2024-01-02")) {
                slot1Buffered.countDown();
            }
        });
        AtomicLong held = new AtomicLong();
        PlanningMemory memory = countingPageMemory(held);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            AtomicBoolean cancelled = new AtomicBoolean();
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(cancelled::get, memory);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            assertTrue(page1.resume().hasFanOut());
            // Wait until the prefetched slot 1 page is buffered
            assertTrue(slot1Buffered.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertTrue(held.get() > 0));

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                1,
                1
            );
            cancelled.set(true);
            queue.close();
            assertBusy(() -> assertEquals("closing queue must refund both page 1 and buffered fan-out pages", 0L, held.get()));
            assertTrue("unstarted slots must not all be listed", harness.listObjectPages() < 6);

            PlainActionFuture<SplitDiscoveryResult> afterClose = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, afterClose);
            expectThrows(TaskCancelledException.class, () -> afterClose.actionGet(10, TimeUnit.SECONDS));
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutEnforcesMaxListedObjectsAcrossSlots() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 3, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        AtomicLong held = new AtomicLong();
        PlanningMemory memory = countingPageMemory(held);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder()
            .put("esql.external.max_concurrent_requests", 2)
            .put("esql.external.max_listed_objects", 3)
            .build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            Exception e = expectThrows(Exception.class, () -> {
                PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, firstFuture);
                SplitDiscoveryResult result = firstFuture.actionGet(10, TimeUnit.SECONDS);
                Releasables.close(result.planningReservation());
                try {
                    while (result.resume() != null) {
                        PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                        provider.discoverSplitsAsync(ctx.withResume(result.resume()), io, nextFuture);
                        result = nextFuture.actionGet(10, TimeUnit.SECONDS);
                        Releasables.close(result.planningReservation());
                    }
                } finally {
                    if (result.resume() != null) {
                        Releasables.close(result.resume().fanOut());
                    }
                }
            });
            assertTrue(e instanceof ListedObjectsLimitException || e.getCause() instanceof ListedObjectsLimitException);
            assertBusy(() -> assertEquals(0L, held.get()));
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutResidentDiscoveredCap() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 3, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder()
            .put("esql.external.max_concurrent_requests", 2)
            .put("esql.external.max_discovered_files", 3)
            .build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, firstFuture);
            SplitDiscoveryResult page1 = firstFuture.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, page1.splits().size());
            assertNotNull(page1.resume());

            PlainActionFuture<FileSplitProvider.ListedPage> page2ListedFuture = new PlainActionFuture<>();
            provider.listListingPageAsync(ctx.withResume(page1.resume()), 0, io, null, null, page2ListedFuture);
            FileSplitProvider.ListedPage page2Listed = page2ListedFuture.actionGet(10, TimeUnit.SECONDS);
            try {
                // With 2 splits still resident unclaimed, 2 + 2 = 4 > 3 trips the resident cap
                DiscoveredFilesLimitException e = expectThrows(
                    DiscoveredFilesLimitException.class,
                    () -> provider.enforceResidentDiscoveredCap(2, page2Listed.files().fileCount())
                );
                assertTrue(e.getMessage().contains("esql.external.max_discovered_files"));
                // After draining page 1 (0 resident), 0 + 2 <= 3 succeeds
                provider.enforceResidentDiscoveredCap(0, page2Listed.files().fileCount());
            } finally {
                Releasables.close(page2Listed.listingReservation());
                Releasables.close(page1.planningReservation());
                Releasables.close(page1.resume().fanOut());
            }
        } finally {
            terminate(io);
        }
    }

    public void testPagedLimitDoesNotFanOut() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(20, 4, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext limitCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                FileList.EMPTY,
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                10,
                null,
                0
            ).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(limitCtx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertFalse("paged LIMIT must not fan out", result.resume().hasFanOut());
            assertEquals(0, harness.listChildrenRequests());
            assertEquals(1, harness.listObjectPages());
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutDenseOneDirStaysSerialSinglePrefix() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(pagedContext().withReducingScan(true), io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, result.splits().size());
            assertNotNull(result.resume());
            assertFalse(result.resume().hasFanOut());
            assertEquals(0, harness.listChildrenRequests());
            assertEquals(1, harness.listObjectPages());
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutFallsBackWhenChildrenUnsupportedOrOutOfKeyOrder() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(5, 3, 2);
        for (boolean childrenUnsupported : new boolean[] { true, false }) {
            ListingWalkHarness harness = new ListingWalkHarness(files, 2);
            harness.setChildrenUnsupported(childrenUnsupported);
            harness.setListsInKeyOrder(childrenUnsupported);
            ExecutorService io = Executors.newFixedThreadPool(4);
            Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
            try (StorageProviderRegistry registry = registry(harness, settings)) {
                FileSplitProvider provider = new FileSplitProvider(
                    FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                    null,
                    registry,
                    null,
                    settings
                );
                PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
                provider.discoverSplitsAsync(reducingPagedContext(pattern), io, future);
                SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
                assertNotNull(result.resume());
                assertFalse(result.resume().hasFanOut());
                assertEquals(1, harness.listObjectPages());
            } finally {
                terminate(io);
            }
        }
    }

    public void testPagedFanOutFallsBackWhenListObjectsPageUnsupportedAcrossMultipleFolders() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 3, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        harness.setPageListingUnsupported(true);
        harness.setDelayListObjectsContaining("date=2024-01-01");
        harness.setListObjectsDelayNanos(TimeUnit.MILLISECONDS.toNanos(40));
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern),
                FFW,
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true).withReducingScan(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNull("fallback to eager listing should produce no resume", result.resume());
            assertEquals(6, result.splits().size());
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutFallsBackWhenListObjectsPageUnsupportedWithLeadingFileSlot() throws Exception {
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/a.csv"),
            entry("s3://bucket/logs/sub1/b.csv"),
            entry("s3://bucket/logs/sub2/c.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        harness.setPageListingUnsupported(true);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern),
                FFW,
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true).withReducingScan(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNull("fallback to eager listing should produce no resume", result.resume());
            assertEquals(3, result.splits().size());
        } finally {
            terminate(io);
        }
    }

    public void testPagedFanOutRejectsNextPageOnExhaustedSlot() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 2, 1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());

            // Slot 0 was exhausted on page 1; requesting slot 0 again must fail fast instead of hanging.
            ListingResume staleSlot0 = new ListingResume(null, 0, 0, 0, page1.resume().fanOut());
            PlainActionFuture<FileSplitProvider.ListedPage> staleFuture = new PlainActionFuture<>();
            provider.listListingPageAsync(ctx.withResume(staleSlot0), 0, io, null, null, staleFuture);
            try {
                IllegalStateException e = expectThrows(IllegalStateException.class, () -> staleFuture.actionGet(10, TimeUnit.SECONDS));
                assertTrue(e.getMessage().contains("exhausted"));
            } finally {
                Releasables.close(page1.resume().fanOut());
            }
        } finally {
            terminate(io);
        }
    }

    public void testNonReducingUnpushedLimitDoesNotFanOut() throws Exception {
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(20, 4, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            // rowLimit == NO_LIMIT and filteredLimit == false, yet reducingScan == false (e.g. MV_EXPAND | LIMIT).
            SplitDiscoveryContext ctx = pagedContext(pattern);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(result.resume());
            assertFalse("non-reducing unpushed LIMIT must not fan out", result.resume().hasFanOut());
            assertEquals(0, harness.listChildrenRequests());
            assertEquals(1, harness.listObjectPages());
        } finally {
            terminate(io);
        }
    }

    public void testPagedDiscoveryReusesCompleteFileListSyncAndAsync() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        FileList complete = GlobExpander.fileListOf(files, PATTERN);
        assertFalse(complete.isTruncated());
        assertFalse(complete.isEmpty());
        assertFalse(complete.isInferenceAnchor());

        Settings settings = Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 5).build();
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(metadata(), complete, FFW, PartitionMetadata.EMPTY, List.of())
                .withPagedListing(true)
                .withReducingScan(true);

            SplitDiscoveryResult sync = provider.discoverSplits(ctx);
            assertEquals(0, harness.listObjectPages());
            assertEquals(5, sync.splits().size());
            assertNull(sync.resume());

            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult async = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(0, harness.listObjectPages());
            assertEquals(5, async.splits().size());
            assertNull(async.resume());

            // Non-reducing LIMIT with complete Phase 1 FileList must still page via listObjectsPage.
            SplitDiscoveryContext limitCtx = new SplitDiscoveryContext(
                metadata(),
                complete,
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                2,
                null,
                1
            ).withPagedListing(true);
            SplitDiscoveryResult limitResult = provider.discoverSplits(limitCtx);
            assertTrue(harness.listObjectPages() >= 1);
            assertNotNull(limitResult.resume());
        } finally {
            terminate(io);
        }

        // Phase 1 max_discovered_files cap still prevents an oversized complete FileList from bypassing the limit.
        expectThrows(DiscoveredFilesLimitException.class, () -> GlobExpander.expand(PATTERN, harness, null, FFW, 4, 100));
    }

    public void testPagedDiscoveryExcludesInferenceAnchor() throws Exception {
        String hivePattern = "s3://bucket/logs/city=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/city=Paris/part-0.csv"),
            entry("s3://bucket/logs/city=Berlin/part-1.csv")
        );
        ListingWalkHarness anchorHarness = new ListingWalkHarness(files, 2);
        List<PartitionFilterHintExtractor.PartitionFilterHint> prunedHint = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint(
                "city",
                PartitionFilterHintExtractor.Operator.IN,
                List.of("London", "Madrid")
            )
        );
        FileList anchor = GlobExpander.expand(
            hivePattern,
            anchorHarness,
            prunedHint,
            Map.of("schema_resolution", "first_file_wins", "partition_detection", "hive"),
            100,
            100
        );
        assertTrue(anchor.isInferenceAnchor());
        assertEquals(1, anchor.fileCount());

        ListingWalkHarness emptyLiveStore = new ListingWalkHarness(List.of(), 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(emptyLiveStore)) {
            FileSplitProvider provider = provider(registry);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", hivePattern);
            PartitionMetadata citySchema = new PartitionMetadata(Map.of("city", DataType.KEYWORD), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, anchor, FFW, citySchema, List.of()).withPagedListing(true)
                .withReducingScan(true);

            SplitDiscoveryResult sync = provider.discoverSplits(ctx);
            assertTrue("inference anchor must not be scanned as a 1-file dataset", sync.splits().isEmpty());

            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult async = future.actionGet(10, TimeUnit.SECONDS);
            assertTrue("async inference anchor must not be scanned as a 1-file dataset", async.splits().isEmpty());
        } finally {
            terminate(io);
        }
    }

    public void testPagedRefillStillListsWithResume() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext page1Ctx = pagedContext().withReducingScan(true);
            SplitDiscoveryResult page1 = provider.discoverSplits(page1Ctx);
            assertEquals(2, page1.splits().size());
            assertNotNull(page1.resume());
            int pagesBefore = harness.listObjectPages();

            // Even if a caller carries a complete FileList on refill, resume != null must still call listObjectsPage.
            SplitDiscoveryContext refillCtx = page1Ctx.withScanFileSet(GlobExpander.fileListOf(files, PATTERN)).withResume(page1.resume());
            SplitDiscoveryResult page2 = provider.discoverSplits(refillCtx);
            assertEquals(pagesBefore + 1, harness.listObjectPages());
            assertEquals(2, page2.splits().size());
            assertNotNull(page2.resume());

            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(refillCtx.withResume(page2.resume()), io, future);
            SplitDiscoveryResult page3 = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(pagesBefore + 2, harness.listObjectPages());
            assertEquals(1, page3.splits().size());
            assertNull(page3.resume());
        } finally {
            terminate(io);
        }
    }

    public void testStaleObjectRetryRelistsAfterCompleteShortcut() throws Exception {
        long fileBytes = 2L * 1024 * 1024;
        List<StorageEntry> staleEntries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/logs/a.csv"), fileBytes, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/logs/b.csv"), fileBytes, Instant.EPOCH)
        );
        List<StorageEntry> liveEntries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/logs/a.csv"), fileBytes, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/logs/c.csv"), fileBytes, Instant.EPOCH)
        );
        AtomicInteger listings = new AtomicInteger();
        ListingWalkHarness harness = new ListingWalkHarness(liveEntries, 10);
        harness.setOnNewStream(path -> {
            if ("b.csv".equals(path.objectName())) {
                throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
            }
            return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
        });

        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = warmProvider(registry, null, csvFormats(), 512L * 1024);
            FileList staleComplete = GlobExpander.fileListOf(staleEntries, PATTERN);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                metadata(),
                staleComplete,
                Map.of("schema_resolution", "first_file_wins", "mode", "plain"),
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true).withReducingScan(true);

            SplitDiscoveryResult sync = provider.discoverSplits(ctx);
            assertEquals("stale shortcut retry must relist live store", 1, harness.listObjectsRequests());
            List<String> syncNames = sync.splits().stream().map(s -> ((FileSplit) s).path().objectName()).distinct().toList();
            assertEquals(List.of("a.csv", "c.csv"), syncNames);

            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult async = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals("async stale shortcut retry must relist live store", 2, harness.listObjectsRequests());
            List<String> asyncNames = async.splits().stream().map(s -> ((FileSplit) s).path().objectName()).distinct().toList();
            assertEquals(List.of("a.csv", "c.csv"), asyncNames);
        } finally {
            terminate(io);
        }
    }

    public void testPagedListingHonorsLiveDynamicCaps() throws Exception {
        Settings startup = Settings.builder()
            .put("esql.external.max_discovered_files", 2)
            .put("esql.external.max_listed_objects", 2)
            .put("esql.external.max_concurrent_requests", 2)
            .build();
        AtomicInteger liveDiscovered = new AtomicInteger(10);
        AtomicInteger liveListed = new AtomicInteger(100);
        DatasetListingService liveListingService = new DatasetListingService(startup, null, liveDiscovered::get, null, liveListed::get);

        ListingWalkHarness flatHarness = new ListingWalkHarness(csvFiles(5), 5);
        try (StorageProviderRegistry registry = registry(flatHarness, startup)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                null,
                registry,
                null,
                startup,
                null,
                liveListingService,
                null
            );

            // Live caps raised above startup settings (2) allow 5 files.
            FileSplitProvider.ListedPage page = provider.listListingPage(pagedContext(), 0);
            assertEquals(5, page.files().fileCount());
            Releasables.close(page.listingReservation());

            // Lowered live max_discovered_files takes effect in listListingPage and enforceResidentDiscoveredCap.
            liveDiscovered.set(3);
            expectThrows(DiscoveredFilesLimitException.class, () -> provider.listListingPage(pagedContext(), 0));
            provider.enforceResidentDiscoveredCap(1, 2);
            expectThrows(DiscoveredFilesLimitException.class, () -> provider.enforceResidentDiscoveredCap(2, 2));
            liveDiscovered.set(2);
            expectThrows(DiscoveredFilesLimitException.class, () -> provider.enforceResidentDiscoveredCap(1, 2));

            // Lowered live max_listed_objects takes effect in listListingPage.
            liveDiscovered.set(10);
            liveListed.set(3);
            expectThrows(ListedObjectsLimitException.class, () -> provider.listListingPage(pagedContext(), 0));
        }

        // Fan-out buildFanOutSlots and SlotListingCoordinator also honor live caps dynamically.
        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> folderFiles = paddedDateFolderFiles(5, 2, 2);
        ListingWalkHarness folderHarness = new ListingWalkHarness(folderFiles, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        liveDiscovered.set(10);
        liveListed.set(100);
        try (StorageProviderRegistry registry = registry(folderHarness, startup)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                null,
                registry,
                null,
                startup,
                io,
                liveListingService,
                null
            );
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);

            List<String> collected = new ArrayList<>();
            PlainActionFuture<SplitDiscoveryResult> f1 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, f1);
            SplitDiscoveryResult r = f1.actionGet(10, TimeUnit.SECONDS);
            collectPaths(r, collected);
            Releasables.close(r.planningReservation());
            Releasable successFanOut = r.resume() != null ? r.resume().fanOut() : null;
            try {
                while (r.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(r.resume()), io, next);
                    r = next.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(r, collected);
                    Releasables.close(r.planningReservation());
                }
            } finally {
                Releasables.close(successFanOut);
            }
            assertEquals(4, collected.size());

            liveListed.set(3);
            Exception listedEx = expectThrows(Exception.class, () -> {
                PlainActionFuture<SplitDiscoveryResult> firstFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, firstFuture);
                SplitDiscoveryResult page = firstFuture.actionGet(10, TimeUnit.SECONDS);
                Releasables.close(page.planningReservation());
                Releasable fanOut = page.resume() != null ? page.resume().fanOut() : null;
                try {
                    while (page.resume() != null) {
                        PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                        provider.discoverSplitsAsync(ctx.withResume(page.resume()), io, nextFuture);
                        page = nextFuture.actionGet(10, TimeUnit.SECONDS);
                        Releasables.close(page.planningReservation());
                    }
                } finally {
                    Releasables.close(fanOut);
                }
            });
            assertTrue(listedEx instanceof ListedObjectsLimitException || listedEx.getCause() instanceof ListedObjectsLimitException);

            liveListed.set(100);
            liveDiscovered.set(1);
            PlainActionFuture<SplitDiscoveryResult> discoveredCapFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, discoveredCapFuture);
            Exception discoveredEx = expectThrows(Exception.class, () -> discoveredCapFuture.actionGet(10, TimeUnit.SECONDS));
            assertTrue(
                discoveredEx instanceof DiscoveredFilesLimitException || discoveredEx.getCause() instanceof DiscoveredFilesLimitException
            );
        } finally {
            terminate(io);
        }

        // Direct objects at the fan-out root exercise buildFanOutSlots's live max_listed_objects check.
        List<StorageEntry> slotBuildFiles = new ArrayList<>(paddedDateFolderFiles(2, 2, 2));
        for (int i = 0; i < 3; i++) {
            slotBuildFiles.add(entry("s3://bucket/logs/root-" + i + ".csv"));
        }
        ListingWalkHarness slotBuildHarness = new ListingWalkHarness(slotBuildFiles, 2);
        ExecutorService slotBuildIo = Executors.newFixedThreadPool(4);
        liveDiscovered.set(10);
        liveListed.set(100);
        try (StorageProviderRegistry registry = registry(slotBuildHarness, startup)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                null,
                registry,
                null,
                startup,
                slotBuildIo,
                liveListingService,
                null
            );
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);

            // Raised live cap (100 > startup 2) admits slot building past the 3 direct root objects.
            PlainActionFuture<SplitDiscoveryResult> admitted = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, slotBuildIo, admitted);
            SplitDiscoveryResult page = admitted.actionGet(10, TimeUnit.SECONDS);
            Releasables.close(page.planningReservation());
            Releasable fanOut = page.resume() != null ? page.resume().fanOut() : null;
            try {
                while (page.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(page.resume()), slotBuildIo, next);
                    page = next.actionGet(10, TimeUnit.SECONDS);
                    Releasables.close(page.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }

            // Live cap below the 3 direct root objects rejects in buildFanOutSlots before any folder page fetch.
            int pagesBefore = slotBuildHarness.listObjectPages();
            liveListed.set(2);
            PlainActionFuture<SplitDiscoveryResult> rejected = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, slotBuildIo, rejected);
            Exception ex = expectThrows(Exception.class, () -> rejected.actionGet(10, TimeUnit.SECONDS));
            assertTrue(ex instanceof ListedObjectsLimitException || ex.getCause() instanceof ListedObjectsLimitException);
            assertEquals("slot-builder cap must reject before any folder page is fetched", pagesBefore, slotBuildHarness.listObjectPages());
        } finally {
            terminate(slotBuildIo);
        }
    }

    public void testFanOutPagingHonorsCapChangeBetweenPages() throws Exception {
        Settings startup = Settings.builder()
            .put("esql.external.max_discovered_files", 10)
            .put("esql.external.max_listed_objects", 6)
            .put("esql.external.max_concurrent_requests", 2)
            .build();
        AtomicInteger liveDiscovered = new AtomicInteger(10);
        AtomicInteger liveListed = new AtomicInteger(6);
        DatasetListingService liveListingService = new DatasetListingService(startup, null, liveDiscovered::get, null, liveListed::get);

        String pattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
        List<StorageEntry> files = paddedDateFolderFiles(0, 4, 2);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness, startup)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                null,
                registry,
                null,
                startup,
                io,
                liveListingService,
                null
            );
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);

            // 1. Raising max_listed_objects after page 1 allows slot 3 (objects 7..8) to pass despite initial cap 6.
            List<String> raisedCollected = new ArrayList<>();
            PlainActionFuture<SplitDiscoveryResult> f1 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, f1);
            SplitDiscoveryResult page = f1.actionGet(10, TimeUnit.SECONDS);
            collectPaths(page, raisedCollected);
            Releasables.close(page.planningReservation());
            Releasable fanOut = page.resume().fanOut();
            try {
                liveListed.set(100);
                while (page.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(page.resume()), io, next);
                    page = next.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(page, raisedCollected);
                    Releasables.close(page.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }
            assertEquals(8, raisedCollected.size());

            // 2. Lowering max_listed_objects after page 1 rejects slot 3 (objects 7..8) under the lowered cap 7.
            liveListed.set(100);
            PlainActionFuture<SplitDiscoveryResult> f2 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, f2);
            SplitDiscoveryResult pageTwo = f2.actionGet(10, TimeUnit.SECONDS);
            Releasables.close(pageTwo.planningReservation());
            Releasable fanOutLower = pageTwo.resume().fanOut();
            try {
                liveListed.set(7);
                Exception lowerEx = expectThrows(Exception.class, () -> {
                    SplitDiscoveryResult cur = pageTwo;
                    while (cur.resume() != null) {
                        PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                        provider.discoverSplitsAsync(ctx.withResume(cur.resume()), io, next);
                        cur = next.actionGet(10, TimeUnit.SECONDS);
                        Releasables.close(cur.planningReservation());
                    }
                });
                assertTrue(lowerEx instanceof ListedObjectsLimitException || lowerEx.getCause() instanceof ListedObjectsLimitException);
            } finally {
                Releasables.close(fanOutLower);
            }
        } finally {
            terminate(io);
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

    private static SplitDiscoveryContext pagedContext(String pattern) {
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        return new SplitDiscoveryContext(meta, FileList.EMPTY, FFW, PartitionMetadata.EMPTY, List.of()).withPagedListing(true);
    }

    private static SplitDiscoveryContext reducingPagedContext(String pattern) {
        return pagedContext(pattern).withReducingScan(true);
    }

    private static List<StorageEntry> paddedDateFolderFiles(int paddingFolders, int matchingFolders, int filesPerMatchingFolder) {
        List<StorageEntry> files = new ArrayList<>();
        for (int f = 0; f < paddingFolders; f++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/date=2023-%04d/part-0.csv", f)));
        }
        for (int d = 1; d <= matchingFolders; d++) {
            for (int f = 0; f < filesPerMatchingFolder; f++) {
                files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/date=2024-01-%02d/part-%d.csv", d, f)));
            }
        }
        return files;
    }

    private static StorageProviderRegistry registry(ListingWalkHarness harness, Settings settings) {
        StorageProviderRegistry registry = new StorageProviderRegistry(settings);
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
        return registry;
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

    private static void terminate(ExecutorService executor) throws InterruptedException {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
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

    private static StorageProviderRegistry registry(StorageProvider provider) {
        StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY);
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
        return registry;
    }

    private static FileSplitProvider provider(StorageProviderRegistry registry) {
        return new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, Settings.EMPTY);
    }

    public void testPagedLimitPagesListingMemoryAcrossAllCumulativeCapCallers() throws Exception {
        int pageSize = 100;
        int plannedPages = 5;
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles((plannedPages + 1) * pageSize), pageSize);
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(
            "csv",
            (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")),
            Settings.EMPTY,
            null
        );
        formatRegistry.registerExtension(".csv", "csv");
        try (
            StorageProviderRegistry registry = registry(harness);
            ExternalPlanningReservation reservation = new ExternalPlanningReservation(new NoopCircuitBreaker("test"))
        ) {
            ExternalPlanningReservation.Run run = reservation.openRun();
            AtomicLong peakHeld = new AtomicLong();
            PlanningMemory trackedRun = new PlanningMemory() {
                @Override
                public void reserve(long bytes) {
                    run.reserve(bytes);
                    peakHeld.accumulateAndGet(run.held(), Math::max);
                }

                @Override
                public Releasable reservePage(long bytes) {
                    Releasable page = run.reservePage(bytes);
                    peakHeld.accumulateAndGet(run.held(), Math::max);
                    return page;
                }
            };
            FileSourceFactory sourceFactory = new FileSourceFactory(
                registry,
                formatRegistry,
                new DecompressionCodecRegistry(),
                Settings.EMPTY,
                null,
                null,
                null,
                null,
                AdmissionTracker.NOOP,
                () -> false
            );
            FileSplitProvider provider = (FileSplitProvider) sourceFactory.splitProvider();
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, trackedRun);

            // Caller 1: page 1 via listAndPlanOnePage (FileSplitProvider#discoverSplits)
            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            assertEquals(pageSize, page1.splits().size());
            long onePageListingBytes = (long) pageSize * FileList.LISTING_BYTES_PER_ENTRY;
            long onePagePhase2Bytes = Phase2Reservation.bytesForDiscovered(null, Set.of(), page1.fileSet(), pageSize);
            long onePagePeakBound = onePageListingBytes + onePagePhase2Bytes;

            // Callers 2 & 3: real FileSourceFactory refill and prefetch callbacks on ExternalSliceQueue
            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation())
            );
            sourceFactory.operatorFactory()
                .create(
                    SourceOperatorContext.builder()
                        .sourceType("file")
                        .path(StoragePath.of(PATTERN))
                        .attributes(List.of())
                        .sliceQueue(queue)
                        .executor(Runnable::run)
                        .build()
                );

            try {
                for (int page = 0; page < plannedPages; page++) {
                    for (int i = 0; i < pageSize; i++) {
                        assertNotNull(queue.nextSplit());
                    }
                    if (page < plannedPages - 1) {
                        PlainActionFuture<Void> refilled = new PlainActionFuture<>();
                        queue.refill(() -> false).addListener(refilled);
                        refilled.actionGet(10, TimeUnit.SECONDS);
                    }
                }
                assertEquals(plannedPages + 1, harness.listObjectPages());
                assertTrue("page 6 should sit prefetched and unplanned", queue.hasPrefetchedPage());
                assertEquals(
                    "unplanned prefetched page 6 must hold its listing charge on Run before drop",
                    onePageListingBytes,
                    run.held()
                );
                // Drop unplanned prefetch + any queue leases (before run.close())
                queue.close();
                assertThat(
                    "peak Run.held() must stay bounded to one page across 5 planned + 1 prefetched pages",
                    peakHeld.get(),
                    lessThanOrEqualTo(onePagePeakBound)
                );
                assertEquals(
                    "releasing consumed pages and dropping prefetch must return Run.held() to zero before Run.close()",
                    0L,
                    run.held()
                );
            } finally {
                queue.close();
            }
        }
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

    public void testWarmPageOneDiscoverSplitsCbeDoesNotRetryOrFallBackToLive() throws Exception {
        List<StorageEntry> files = IntStream.range(0, 4)
            .mapToObj(i -> new StorageEntry(StoragePath.of("s3://bucket/logs/part-" + i + ".csv"), 2L << 20, Instant.EPOCH))
            .toList();
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        AtomicInteger probes = new AtomicInteger();
        harness.setOnNewStream(path -> {
            probes.incrementAndGet();
            throw new CircuitBreakingException("probe cbe", 1, 0, CircuitBreaker.Durability.TRANSIENT);
        });
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            publishWarm(cache, PATTERN, "", "", files, null);
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), 512L << 10);
            expectThrows(CircuitBreakingException.class, () -> p.discoverSplits(pagedContext()));
            assertEquals("discoverSplitsOver CBE must not retry page 1", 1, probes.get());
            assertEquals("discoverSplitsOver CBE must not fall back to live LIST", 0, harness.listObjectPages());
        }
    }

    public void testWarmSliceReservesPhase2BeforeRebuildingScanContext() throws Exception {
        Map<String, DataType> pTypes = new java.util.LinkedHashMap<>();
        List<DatasetField> schema = new ArrayList<>();
        StringBuilder prefix = new StringBuilder();
        for (int k = 0; k < 26; k++) {
            String c = "p" + k;
            pTypes.put(c, DataType.INTEGER);
            schema.add(DatasetField.value(c, DataType.INTEGER, true));
            prefix.append('/').append(c).append("=0");
        }
        List<StorageEntry> files = IntStream.range(0, 16)
            .mapToObj(
                i -> new StorageEntry(
                    StoragePath.of("s3://bucket/logs" + prefix + "/part-" + i + ".csv"),
                    i == 10 ? 2L << 20 : 10,
                    Instant.EPOCH
                )
            )
            .toList();
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        String pat = "s3://bucket/logs" + "/p*=*".repeat(26) + "/*";
        ListingWalkHarness harness = new ListingWalkHarness(files, 16);
        harness.setOnNewStream(path -> {
            if ("part-10.csv".equals(path.objectName())) {
                throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
            }
            return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
        });
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, pat, "", "", files, pm);
            long snapshotBytes = cache.getListingIfPresent(key).estimatedBytes();
            SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
            AtomicLong held = new AtomicLong();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                Map.of(),
                FFW,
                new PartitionMetadata(pTypes, Map.of()),
                List.of(),
                new ExternalSchema(schema)
            ).withPagedListing(true)
                .withLive(
                    () -> false,
                    cappedPageMemory(() -> snapshotBytes + 16L * FileList.LISTING_BYTES_PER_ENTRY, held, new AtomicInteger())
                );
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), 512L << 10);
            SplitDiscoveryResult cur = p.discoverSplits(ctx);
            assertEquals(2, cur.splits().size());
            Releasables.close(cur.planningReservation());
            for (int pg = 2; pg < 6; pg++) {
                cur = p.discoverSplits(ctx.withResume(cur.resume()));
                Releasables.close(cur.planningReservation());
            }
            final SplitDiscoveryContext p6Ctx = ctx.withResume(cur.resume());
            expectThrows(ExternalClientException.class, () -> p.discoverSplits(p6Ctx));
            p6Ctx.resume().fanOut().close();
            assertEquals(0, harness.listObjectPages());
            assertEquals(0L, held.get());
        }
    }

    public void testWarmAsyncRefillKeepsShrunkPageSizeWithZeroSubsequentTrips() throws Exception {
        List<StorageEntry> files = csvFiles(260);
        ListingWalkHarness harness = new ListingWalkHarness(files, 260);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, PATTERN, "", "", files, null);
            long snapshotBytes = cache.getListingIfPresent(key).estimatedBytes();
            FileSplitProvider p = cachedProvider(reg, ls);
            long oneCap = snapshotBytes + FileList.LISTING_BYTES_PER_ENTRY + Phase2Reservation.SHELL_BYTES;
            AtomicLong cap = new AtomicLong(oneCap), held = new AtomicLong();
            AtomicInteger trips = new AtomicInteger();
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, cappedPageMemory(cap::get, held, trips));
            List<String> paths = new ArrayList<>();
            SplitDiscoveryResult cur = discoverAsync(p, ctx, io);
            Releasable warmPager = cur.resume().fanOut();
            int p1Trips = trips.get(), maxSlice = 0;
            assertEquals(1, cur.splits().size());
            assertTrue("expected <= 9 total trips, got " + p1Trips, p1Trips <= 9);
            cur.splits().forEach(s -> paths.add(((FileSplit) s).path().toString()));
            Releasables.close(cur.planningReservation());
            for (int page = 2; cur.resume() != null; page++) {
                if (page == 17) {
                    assertEquals("pages 2..16 must have 0 trips", p1Trips, trips.get());
                    cap.set(Long.MAX_VALUE);
                }
                SplitDiscoveryContext nextCtx = ctx.withResume(cur.resume());
                PlainActionFuture<FileSplitProvider.ListedPage> listedFuture = new PlainActionFuture<>();
                p.listListingPageAsync(nextCtx, 0, io, null, null, listedFuture);
                FileSplitProvider.ListedPage listed = listedFuture.actionGet(10, TimeUnit.SECONDS);
                cur = p.planListedPage(nextCtx, listed.toPrefetch(cur.resume()));
                maxSlice = Math.max(maxSlice, cur.splits().size());
                cur.splits().forEach(s -> paths.add(((FileSplit) s).path().toString()));
                Releasables.close(cur.planningReservation());
            }
            warmPager.close();
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), paths);
            assertEquals(0, harness.listObjectPages());
            assertEquals(0L, held.get());
            assertTrue("expected regrow to >= 16 splits, got " + maxSlice, maxSlice >= 16);

            cap.set(oneCap);
            trips.set(0);
            SplitDiscoveryResult s1 = p.discoverSplits(ctx);
            int syncP1Trips = trips.get();
            Releasables.close(s1.planningReservation());
            Releasables.close(p.discoverSplits(ctx.withResume(s1.resume())).planningReservation());
            assertEquals("sync refill must keep shrunk pageSize", syncP1Trips, trips.get());
            s1.resume().fanOut().close();
            assertEquals(0L, held.get());
            expectThrows(IllegalStateException.class, () -> p.discoverSplits(ctx.withResume(s1.resume())));
        } finally {
            terminate(io);
        }
    }

    public void testWarmMixedLayoutConformingSliceProducesPartitionValuesWithoutContradictionWarning() throws Exception {
        String pattern = "s3://bucket/logs/year=*/*.csv";
        List<StorageEntry> files = new ArrayList<>(FileSplitProvider.SYNTHETIC_PAGE_SIZE + 2);
        for (int i = 0; i < FileSplitProvider.SYNTHETIC_PAGE_SIZE; i++) {
            files.add(entry("s3://bucket/logs/year=2024/f" + i + ".csv"));
        }
        files.add(entry("s3://bucket/logs/year=unknown/c.csv"));
        files.add(entry("s3://bucket/logs/year=2024/d.csv"));
        ListingWalkHarness harness = new ListingWalkHarness(files, FileSplitProvider.SYNTHETIC_PAGE_SIZE);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            publishWarm(cache, pattern, "", "", files, HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING));
            FileSplitProvider p = cachedProvider(reg, ls);
            SplitDiscoveryContext ctx = hivePagedContext(pattern, hiveYearSchema());
            SplitDiscoveryResult p1 = discoverAsync(p, ctx, io), p2 = discoverAsync(p, ctx.withResume(p1.resume()), io);
            assertTrue(p1.warnings().isEmpty());
            assertEquals(0, harness.listObjectPages());
            assertTrue(p2.warnings().stream().anyMatch(w -> w.contains("do not fit") && w.contains("unknown")));
            Releasables.close(p1.planningReservation(), p2.planningReservation());
        } finally {
            terminate(io);
        }
    }

    public void testCacheKeyIsolationAndPrewarmedPageOneBoundedSlice() throws Exception {
        List<StorageEntry> files = csvFiles(4);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry regA = identityReg(harness, "id-a", "secret-a");
            StorageProviderRegistry regB = identityReg(harness, "id-a", "secret-b")
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey keyA = publishWarm(cache, PATTERN, "id-a", "secret-a", files, null);
            FileSplitProvider pA = cachedProvider(regA, ls);
            Releasables.close(discoverAsync(pA, pagedContext(), io).planningReservation());
            assertEquals(0, harness.listObjectPages());
            Releasables.close(discoverAsync(cachedProvider(regB, ls), pagedContext(), io).planningReservation());
            assertEquals(1, harness.listObjectPages());
            SplitDiscoveryContext diffExcl = new SplitDiscoveryContext(
                metadata(),
                FileList.EMPTY,
                Map.of("schema_resolution", "first_file_wins", "file_exclusions", List.of("*.tmp")),
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true);
            Releasables.close(discoverAsync(pA, diffExcl, io).planningReservation());
            assertEquals(2, harness.listObjectPages());
            assertNotNull(cache.getListingIfPresent(keyA));
        } finally {
            terminate(io);
        }
    }

    public void testWarmPagerRetainsSnapshotBreakerChargeAcrossCacheEviction() throws Exception {
        List<StorageEntry> files = csvFiles(FileSplitProvider.SYNTHETIC_PAGE_SIZE + 5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, PATTERN, "", "", files, null);
            long snapshotBytes = cache.getListingIfPresent(key).estimatedBytes();
            assertTrue(snapshotBytes > FileList.LISTING_BYTES_PER_ENTRY + Phase2Reservation.SHELL_BYTES);
            FileSplitProvider p = cachedProvider(reg, ls);
            AtomicLong held = new AtomicLong();
            SplitDiscoveryContext ctx = pagedContext().withLive(
                () -> false,
                cappedPageMemory(() -> Long.MAX_VALUE, held, new AtomicInteger())
            );
            SplitDiscoveryResult p1 = p.discoverSplits(ctx);
            assertNotNull(p1.resume());
            Releasables.close(p1.planningReservation());
            cache.invalidateListings(List.of(key));
            assertNull(cache.getListingIfPresent(key));
            assertTrue("snapshot must remain charged after eviction, held=" + held.get(), held.get() >= snapshotBytes);
            p1.resume().fanOut().close();
            assertEquals(0L, held.get());

            publishWarm(cache, PATTERN, "", "", files, null);
            AtomicLong tightHeld = new AtomicLong();
            SplitDiscoveryContext tightCtx = pagedContext().withLive(
                () -> false,
                cappedPageMemory(() -> Math.max(1L, snapshotBytes - 1), tightHeld, new AtomicInteger())
            );
            SplitDiscoveryResult liveP1 = p.discoverSplits(tightCtx);
            assertEquals(1, harness.listObjectPages());
            Releasables.close(liveP1.planningReservation());
            assertEquals(0L, tightHeld.get());
        }
    }

    public void testWarmSnapshotLeaseChargesPartitionMetadataPlanningBytes() throws Exception {
        Map<String, DataType> pTypes = new java.util.LinkedHashMap<>();
        List<DatasetField> schema = new ArrayList<>();
        StringBuilder prefix = new StringBuilder();
        for (int k = 0; k < 26; k++) {
            String c = "p" + k;
            pTypes.put(c, DataType.INTEGER);
            schema.add(DatasetField.value(c, DataType.INTEGER, true));
            prefix.append('/').append(c).append("=0");
        }
        int totalFiles = FileSplitProvider.SYNTHETIC_PAGE_SIZE + 4;
        List<StorageEntry> files = IntStream.range(0, totalFiles)
            .mapToObj(i -> entry("s3://bucket/logs/p0=" + (i % 200) + prefix.substring("/p0=0".length()) + "/part-" + i + ".csv"))
            .toList();
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        String pat = "s3://bucket/logs" + "/p*=*".repeat(26) + "/*";
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, pat, "", "", files, pm);
            FileList cached = cache.getListingIfPresent(key);
            long estBytes = cached.estimatedBytes();
            long planBytes = cached.planningBytes();
            assertTrue("expected planningBytes > estimatedBytes", planBytes > estBytes);

            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
            SplitDiscoveryContext baseCtx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                Map.of(),
                FFW,
                new PartitionMetadata(pTypes, Map.of()),
                List.of(),
                new ExternalSchema(schema)
            ).withPagedListing(true);

            long tightCap = estBytes + (planBytes - estBytes) / 2;
            AtomicLong tightHeld = new AtomicLong();
            SplitDiscoveryResult liveP1 = p.discoverSplits(
                baseCtx.withLive(() -> false, cappedPageMemory(() -> tightCap, tightHeld, new AtomicInteger()))
            );
            assertEquals("warm path must decline when planningBytes exceeds headroom", 1, harness.listObjectPages());
            Releasables.close(liveP1.planningReservation());
            assertEquals(0L, tightHeld.get());

            AtomicLong ampleHeld = new AtomicLong();
            int pagesBeforeWarm = harness.listObjectPages();
            SplitDiscoveryResult warmP1 = p.discoverSplits(
                baseCtx.withLive(() -> false, cappedPageMemory(() -> Long.MAX_VALUE, ampleHeld, new AtomicInteger()))
            );
            assertEquals(
                "warm path must serve without live listing when headroom covers planningBytes",
                pagesBeforeWarm,
                harness.listObjectPages()
            );
            assertNotNull(warmP1.resume());
            Releasables.close(warmP1.planningReservation());
            assertTrue("snapshot lease must include planningBytes, held=" + ampleHeld.get(), ampleHeld.get() >= planBytes);
            warmP1.resume().fanOut().close();
            assertEquals(0L, ampleHeld.get());
        }
    }

    public void testWarmRefillShrinkReclaimsOversizedSliceBeforeReservingSmallerSlice() throws Exception {
        int tailFiles = 64;
        List<StorageEntry> files = csvFiles(FileSplitProvider.SYNTHETIC_PAGE_SIZE + tailFiles);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, PATTERN, "", "", files, null);
            long snapshotBytes = cache.getListingIfPresent(key).planningBytes();
            FileSplitProvider p = cachedProvider(reg, ls);
            AtomicLong cap = new AtomicLong(Long.MAX_VALUE), held = new AtomicLong();
            AtomicInteger trips = new AtomicInteger();
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, cappedPageMemory(cap::get, held, trips));

            SplitDiscoveryResult p1 = p.discoverSplits(ctx);
            assertNotNull(p1.resume());
            Releasables.close(p1.planningReservation());

            SplitDiscoveryContext nextCtx = ctx.withResume(p1.resume());
            PlainActionFuture<FileSplitProvider.ListedPage> listedFuture = new PlainActionFuture<>();
            p.listListingPageAsync(nextCtx, 0, io, null, null, listedFuture);
            FileSplitProvider.ListedPage listed = listedFuture.actionGet(10, TimeUnit.SECONDS);

            int halfFiles = tailFiles / 2;
            long retryListingBytes = (long) halfFiles * FileList.LISTING_BYTES_PER_ENTRY;
            long retryPhase2Bytes = (long) halfFiles * Phase2Reservation.SHELL_BYTES;
            // After releasing the N-file incoming listingReservation, N/2 listing + N/2 phase-2 fits;
            // while the N-file reservation stays held, even a 1-file slice cannot fit.
            cap.set(snapshotBytes + retryListingBytes + retryPhase2Bytes);

            SplitDiscoveryResult p2 = p.planListedPage(nextCtx, listed.toPrefetch(p1.resume()));
            assertEquals(1, trips.get());
            assertEquals("shrunk refill slice must be exactly N/2", halfFiles, p2.splits().size());
            assertEquals(snapshotBytes + retryPhase2Bytes, held.get());
            Releasables.close(p2.planningReservation(), p1.resume().fanOut());
            assertEquals("circuit breaker must return to zero", 0L, held.get());
        } finally {
            terminate(io);
        }
    }

    public void testWarmRefillRetryReleasesIncomingListingReservationBeforeShrink() throws Exception {
        Map<String, DataType> pTypes = new java.util.LinkedHashMap<>();
        List<DatasetField> schema = new ArrayList<>();
        StringBuilder prefix = new StringBuilder();
        for (int k = 0; k < 26; k++) {
            String c = "p" + k;
            pTypes.put(c, DataType.INTEGER);
            schema.add(DatasetField.value(c, DataType.INTEGER, true));
            prefix.append('/').append(c).append("=0");
        }
        int totalFiles = FileSplitProvider.SYNTHETIC_PAGE_SIZE + 4;
        List<StorageEntry> files = IntStream.range(0, totalFiles)
            .mapToObj(i -> entry("s3://bucket/logs" + prefix + "/part-" + i + ".csv"))
            .toList();
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        String pat = "s3://bucket/logs" + "/p*=*".repeat(26) + "/*";
        ListingWalkHarness harness = new ListingWalkHarness(files, totalFiles);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, pat, "", "", files, pm);
            long snapshotBytes = cache.getListingIfPresent(key).planningBytes();
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
            AtomicLong cap = new AtomicLong(Long.MAX_VALUE), held = new AtomicLong(), minHeldDuringRetry = new AtomicLong(Long.MAX_VALUE);
            AtomicInteger trips = new AtomicInteger();
            PlanningMemory mem = new PlanningMemory() {
                private final PlanningMemory inner = cappedPageMemory(cap::get, held, trips);

                @Override
                public void reserve(long bytes) {
                    inner.reserve(bytes);
                }

                @Override
                public Releasable reservePage(long bytes) {
                    if (trips.get() > 0) {
                        minHeldDuringRetry.accumulateAndGet(held.get(), Math::min);
                    }
                    return inner.reservePage(bytes);
                }
            };
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                Map.of(),
                FFW,
                new PartitionMetadata(pTypes, Map.of()),
                List.of(),
                new ExternalSchema(schema)
            ).withPagedListing(true).withLive(() -> false, mem);

            SplitDiscoveryResult p1 = p.discoverSplits(ctx);
            assertNotNull(p1.resume());
            Releasables.close(p1.planningReservation());

            SplitDiscoveryContext nextCtx = ctx.withResume(p1.resume());
            PlainActionFuture<FileSplitProvider.ListedPage> listedFuture = new PlainActionFuture<>();
            p.listListingPageAsync(nextCtx, 0, io, null, null, listedFuture);
            FileSplitProvider.ListedPage listed = listedFuture.actionGet(10, TimeUnit.SECONDS);
            long retryListingBytes = 2L * FileList.LISTING_BYTES_PER_ENTRY;
            long retryPhase2Bytes = 2L * (Phase2Reservation.perMap(26) + Phase2Reservation.SHELL_BYTES);
            cap.set(snapshotBytes + retryListingBytes + retryPhase2Bytes);

            SplitDiscoveryResult p2 = p.planListedPage(nextCtx, listed.toPrefetch(p1.resume()));
            assertEquals(1, trips.get());
            assertEquals(
                "incoming listing reservation must be released before reserving shrunk slice",
                snapshotBytes,
                minHeldDuringRetry.get()
            );
            assertEquals(snapshotBytes + retryPhase2Bytes, held.get());
            Releasables.close(p2.planningReservation(), p1.resume().fanOut());
            assertEquals(0L, held.get());
        } finally {
            terminate(io);
        }
    }

    public void testWarmAsyncPrefetchConsumeDropsIncomingSliceBeforeRetryReservation() throws Exception {
        List<DatasetField> schema = new ArrayList<>();
        schema.add(DatasetField.value("id", DataType.INTEGER, false));
        Map<String, DataType> pTypes = new java.util.LinkedHashMap<>();
        StringBuilder prefix = new StringBuilder();
        for (int k = 0; k < 26; k++) {
            String c = "p" + k;
            pTypes.put(c, DataType.INTEGER);
            schema.add(DatasetField.value(c, DataType.INTEGER, true));
            prefix.append('/').append(c).append("=0");
        }
        int totalFiles = FileSplitProvider.SYNTHETIC_PAGE_SIZE + 4;
        List<StorageEntry> files = IntStream.range(0, totalFiles)
            .mapToObj(i -> entry("s3://bucket/logs" + prefix + "/part-" + i + ".csv"))
            .toList();
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        String pat = "s3://bucket/logs" + "/p*=*".repeat(26) + "/*";
        ListingWalkHarness harness = new ListingWalkHarness(files, totalFiles);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, pat, "", "", files, pm);
            long snapshotBytes = cache.getListingIfPresent(key).planningBytes();
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
            AtomicLong cap = new AtomicLong(Long.MAX_VALUE), held = new AtomicLong(), minHeldDuringRetry = new AtomicLong(Long.MAX_VALUE);
            AtomicInteger trips = new AtomicInteger();
            AtomicReference<ExternalSliceQueue.PrefetchedPage> incomingPrefetched = new AtomicReference<>();
            AtomicReference<FileSplitProvider.ListedPage> incomingListed = new AtomicReference<>();
            AtomicBoolean sawIncomingBeforePlan = new AtomicBoolean();
            AtomicBoolean incomingReleasedOnRetry = new AtomicBoolean(true);
            PlanningMemory mem = new PlanningMemory() {
                private final PlanningMemory inner = cappedPageMemory(cap::get, held, trips);

                @Override
                public void reserve(long bytes) {
                    inner.reserve(bytes);
                }

                @Override
                public Releasable reservePage(long bytes) {
                    if (trips.get() > 0) {
                        minHeldDuringRetry.accumulateAndGet(held.get(), Math::min);
                        ExternalSliceQueue.PrefetchedPage prefetched = incomingPrefetched.get();
                        if (prefetched != null && prefetched.files() != null) {
                            incomingReleasedOnRetry.set(false);
                        }
                        FileSplitProvider.ListedPage listed = incomingListed.get();
                        if (listed != null && listed.files() != null) {
                            incomingReleasedOnRetry.set(false);
                        }
                    }
                    return inner.reservePage(bytes);
                }
            };
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                Map.of(),
                FFW,
                new PartitionMetadata(pTypes, Map.of()),
                List.of(),
                new ExternalSchema(schema)
            ).withPagedListing(true).withLive(() -> false, mem);

            SplitDiscoveryResult p1 = p.discoverSplits(ctx);
            assertNotNull(p1.resume());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                1,
                0
            );
            CountDownLatch planGate = new CountDownLatch(1);
            queue.setPrefetch(
                (cont, cancelled, listener) -> p.listListingPageAsync(
                    cont.refillContext(cancelled, cont.seed().listingMemory()),
                    0,
                    io,
                    null,
                    null,
                    ActionListener.wrap(listed -> listener.onResponse(listed.toPrefetch(cont.resume())), listener::onFailure)
                )
            );
            queue.setPlanPage((page, cont, cancelled, listener) -> io.execute(() -> {
                try {
                    planGate.await();
                    sawIncomingBeforePlan.set(page.files() != null);
                    incomingPrefetched.compareAndSet(null, page);
                    listener.onResponse(p.planListedPage(cont.refillContext(cancelled, cont.seed().listingMemory()), page));
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }));
            queue.kickPrefetch();
            assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));

            for (int i = 0; i < p1.splits().size(); i++) {
                assertNotNull(queue.nextSplit());
            }
            long retryListingBytes = 2L * FileList.LISTING_BYTES_PER_ENTRY;
            long retryPhase2Bytes = 2L * (Phase2Reservation.perMap(26) + Phase2Reservation.SHELL_BYTES);
            cap.set(snapshotBytes + retryListingBytes + retryPhase2Bytes);
            planGate.countDown();

            PlainActionFuture<Void> refillDone = new PlainActionFuture<>();
            SubscribableListener<Void> refill = queue.refill(() -> false);
            assertNotNull(refill);
            refill.addListener(refillDone);
            refillDone.actionGet(10, TimeUnit.SECONDS);

            assertEquals(1, trips.get());
            assertTrue(sawIncomingBeforePlan.get());
            assertTrue("incoming prefetched FileList must be released before retry reservation", incomingReleasedOnRetry.get());
            assertEquals(snapshotBytes, minHeldDuringRetry.get());
            queue.close();
            assertEquals(0L, held.get());

            // Also verify async ListedPage refill (wirePagedRefill / discoverSplitsAsync shape): failure
            // callback retains only listingReservation, and ListedPage clears its FileList before refund.
            trips.set(0);
            incomingPrefetched.set(null);
            incomingListed.set(null);
            sawIncomingBeforePlan.set(false);
            incomingReleasedOnRetry.set(true);
            minHeldDuringRetry.set(Long.MAX_VALUE);
            cap.set(Long.MAX_VALUE);
            SplitDiscoveryResult p1Refill = p.discoverSplits(ctx);
            assertNotNull(p1Refill.resume());
            Releasables.close(p1Refill.planningReservation());

            SplitDiscoveryContext refillCtx = ctx.withResume(p1Refill.resume());
            PlainActionFuture<SplitDiscoveryResult> refillAsync = new PlainActionFuture<>();
            p.listListingPageAsync(refillCtx, 0, io, null, null, ActionListener.wrap(listed -> {
                sawIncomingBeforePlan.set(listed.files() != null);
                incomingListed.compareAndSet(null, listed);
                Releasable listedRes = listed.listingReservation();
                ActionListener<SplitDiscoveryResult> ioListener = ActionListener.wrap(refillAsync::onResponse, e -> {
                    Releasables.close(listedRes);
                    refillAsync.onFailure(e);
                });
                cap.set(snapshotBytes + retryListingBytes + retryPhase2Bytes);
                io.execute(() -> ioListener.onResponse(p.planListedPage(refillCtx, listed)));
            }, refillAsync::onFailure));
            SplitDiscoveryResult p2Refill = refillAsync.actionGet(10, TimeUnit.SECONDS);
            assertEquals(1, trips.get());
            assertTrue(sawIncomingBeforePlan.get());
            assertTrue("incoming async ListedPage FileList must be released before retry reservation", incomingReleasedOnRetry.get());
            assertEquals(snapshotBytes, minHeldDuringRetry.get());
            Releasables.close(p2Refill.planningReservation(), p1Refill.resume().fanOut());
            assertEquals(0L, held.get());
        } finally {
            terminate(io);
        }
    }

    public void testWarmPageOneAdmitsSnapshotBeforeFormatCheckAndHonorsCancel() throws Exception {
        List<StorageEntry> files = csvFiles(FileSplitProvider.SYNTHETIC_PAGE_SIZE + 5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = DatasetListingService.listingCacheKey(
                PATTERN,
                StoragePath.of(PATTERN),
                "",
                "",
                null,
                FFW,
                ListingExtents.UNBOUNDED,
                null
            );
            FileList raw = GlobExpander.compact(GlobExpander.fileListOf(files, PATTERN), "s3://bucket/logs/");
            AtomicInteger pathCalls = new AtomicInteger();
            AtomicBoolean cancel = new AtomicBoolean();
            FileList counting = new FileList() {
                @Override
                public int fileCount() {
                    return raw.fileCount();
                }

                @Override
                public StoragePath path(int i) {
                    if (pathCalls.incrementAndGet() == 1 && cancel.get()) {
                        // already set
                    }
                    return raw.path(i);
                }

                @Override
                public long size(int i) {
                    return raw.size(i);
                }

                @Override
                public long lastModifiedMillis(int i) {
                    return raw.lastModifiedMillis(i);
                }

                @Override
                public String version(int i) {
                    return raw.version(i);
                }

                @Override
                public String originalPattern() {
                    return raw.originalPattern();
                }

                @Override
                public PartitionMetadata partitionMetadata() {
                    return raw.partitionMetadata();
                }

                @Override
                public boolean isResolved() {
                    return raw.isResolved();
                }

                @Override
                public boolean isEmpty() {
                    return raw.isEmpty();
                }

                @Override
                public long estimatedBytes() {
                    return raw.estimatedBytes();
                }
            };
            cache.publishListingIfAbsent(key, counting, cache.captureListingGeneration(key));
            long snapshotBytes = raw.estimatedBytes();
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);

            AtomicLong tightHeld = new AtomicLong();
            SplitDiscoveryContext tightCtx = pagedContext().withLive(
                () -> false,
                cappedPageMemory(() -> Math.max(1L, snapshotBytes - 1), tightHeld, new AtomicInteger())
            );
            SplitDiscoveryResult liveP1 = p.discoverSplits(tightCtx);
            assertEquals(1, harness.listObjectPages());
            assertEquals("tight breaker must decline before scanning cached paths", 0, pathCalls.get());
            Releasables.close(liveP1.planningReservation());

            AtomicLong cancelHeld = new AtomicLong();
            SplitDiscoveryContext preCancelled = pagedContext().withLive(
                () -> true,
                cappedPageMemory(() -> Long.MAX_VALUE, cancelHeld, new AtomicInteger())
            );
            expectThrows(TaskCancelledException.class, () -> p.discoverSplits(preCancelled));
            assertEquals(0, pathCalls.get());
            assertEquals(0L, cancelHeld.get());

            FileList midCancelList = new FileList() {
                @Override
                public int fileCount() {
                    return raw.fileCount();
                }

                @Override
                public StoragePath path(int i) {
                    if (pathCalls.incrementAndGet() == 1) {
                        cancel.set(true);
                    }
                    return raw.path(i);
                }

                @Override
                public long size(int i) {
                    return raw.size(i);
                }

                @Override
                public long lastModifiedMillis(int i) {
                    return raw.lastModifiedMillis(i);
                }

                @Override
                public String version(int i) {
                    return raw.version(i);
                }

                @Override
                public String originalPattern() {
                    return raw.originalPattern();
                }

                @Override
                public PartitionMetadata partitionMetadata() {
                    return raw.partitionMetadata();
                }

                @Override
                public boolean isResolved() {
                    return raw.isResolved();
                }

                @Override
                public boolean isEmpty() {
                    return raw.isEmpty();
                }

                @Override
                public long estimatedBytes() {
                    return raw.estimatedBytes();
                }
            };
            cache.invalidateListings(List.of(key));
            cache.publishListingIfAbsent(key, midCancelList, cache.captureListingGeneration(key));
            pathCalls.set(0);
            cancel.set(false);
            SplitDiscoveryContext midCancelCtx = pagedContext().withLive(
                cancel::get,
                cappedPageMemory(() -> Long.MAX_VALUE, cancelHeld, new AtomicInteger())
            );
            expectThrows(TaskCancelledException.class, () -> p.discoverSplits(midCancelCtx));
            assertTrue("expected bounded cancel check <= 257 path calls, got " + pathCalls.get(), pathCalls.get() <= 257);
            assertEquals(0L, cancelHeld.get());

            List<StorageEntry> manySuffixes = IntStream.range(0, 20)
                .mapToObj(i -> entry(String.format(Locale.ROOT, "s3://bucket/logs/events.%06d.csv", i)))
                .toList();
            ListingWalkHarness suffixHarness = new ListingWalkHarness(manySuffixes, 20);
            try (StorageProviderRegistry suffixReg = registry(suffixHarness)) {
                cache.invalidateListings(List.of(key));
                publishWarm(cache, PATTERN, "", "", manySuffixes, null);
                FileSplitProvider suffixProvider = warmProvider(suffixReg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                AtomicLong suffixHeld = new AtomicLong();
                SplitDiscoveryContext suffixCtx = pagedContext().withLive(
                    () -> false,
                    cappedPageMemory(() -> Long.MAX_VALUE, suffixHeld, new AtomicInteger())
                );
                SplitDiscoveryResult suffixRes = suffixProvider.discoverSplits(suffixCtx);
                assertEquals(20, suffixRes.splits().size());
                assertEquals(">16 distinct suffixes must conservatively decline warm to live", 1, suffixHarness.listObjectPages());
                Releasables.close(suffixRes.planningReservation());
                assertEquals(0L, suffixHeld.get());
            }
        }
    }

    public void testWarmReducerDeclinesOversizedCacheAfterLoweringMaxDiscoveredFiles() throws Exception {
        List<StorageEntry> files = csvFiles(20);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        AtomicInteger maxFiles = new AtomicInteger(20);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, maxFiles::get, null, null);
            publishWarm(cache, PATTERN, "", "", files, null);
            maxFiles.set(10);
            FileSplitProvider p = cachedProvider(reg, ls);
            SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(() -> false, PlanningMemory.NONE);
            SplitDiscoveryResult p1 = discoverAsync(p, ctx, io);
            assertEquals(1, harness.listObjectPages());
            assertEquals(2, p1.splits().size());
            PlainActionFuture<FileSplitProvider.ListedPage> listedFuture = new PlainActionFuture<>();
            p.listListingPageAsync(ctx.withResume(p1.resume()), 1, io, null, null, listedFuture);
            FileSplitProvider.ListedPage p2 = listedFuture.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, p2.files().fileCount());
            Releasables.close(p1.planningReservation(), p2.listingReservation());
        } finally {
            terminate(io);
        }
    }

    private static final Settings CACHE_SETTINGS = Settings.builder()
        .put("esql.external.cache.enabled", true)
        .put("esql.external.cache.size", "10mb")
        .put("esql.external.cache.listing.ttl", "5m")
        .build();

    private static ListingCacheKey publishWarm(
        ExternalSourceCacheService c,
        String pat,
        String id,
        String secret,
        List<StorageEntry> files,
        @Nullable PartitionMetadata pm
    ) {
        ListingCacheKey k = DatasetListingService.listingCacheKey(
            pat,
            StoragePath.of(pat),
            id,
            secret,
            null,
            FFW,
            ListingExtents.UNBOUNDED,
            null
        );
        FileList list = pm == null ? GlobExpander.fileListOf(files, pat) : GlobExpander.fileListOf(files, pat, pm);
        c.publishListingIfAbsent(k, GlobExpander.compact(list, "s3://bucket/logs/"), c.captureListingGeneration(k));
        return k;
    }

    private static StorageProviderRegistry identityReg(StorageProvider p, String id, String secret) {
        StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY);
        reg.registerFactory("s3", new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings s) {
                return p;
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings s, Map<String, Object> c) {
                return new Configured<>(p, Set.of(), id, secret);
            }
        });
        return reg;
    }

    private static FileSplitProvider cachedProvider(StorageProviderRegistry reg, DatasetListingService ls) {
        return warmProvider(reg, ls, null, FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
    }

    private static FileSplitProvider warmProvider(
        StorageProviderRegistry reg,
        @Nullable DatasetListingService ls,
        @Nullable FormatReaderRegistry formats,
        long splitBytes
    ) {
        return new FileSplitProvider(splitBytes, new DecompressionCodecRegistry(), reg, formats, Settings.EMPTY, null, ls, null);
    }

    private static SplitDiscoveryResult discoverAsync(FileSplitProvider p, SplitDiscoveryContext ctx, ExecutorService io) throws Exception {
        PlainActionFuture<SplitDiscoveryResult> f = new PlainActionFuture<>();
        p.discoverSplitsAsync(ctx, io, f);
        return f.actionGet(10, TimeUnit.SECONDS);
    }

    private static FormatReaderRegistry csvFormats() {
        FormatReaderRegistry r = new FormatReaderRegistry(new DecompressionCodecRegistry());
        r.registerLazy("csv", (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")), Settings.EMPTY, null);
        r.registerExtension(".csv", "csv");
        r.byName("csv");
        return r;
    }

    private static PlanningMemory cappedPageMemory(LongSupplier capBytes, AtomicLong held, AtomicInteger trips) {
        return new PlanningMemory() {
            private void charge(long delta) {
                long cap = capBytes.getAsLong(), updated = held.addAndGet(delta);
                if (updated > cap) {
                    held.addAndGet(-delta);
                    trips.incrementAndGet();
                    throw new CircuitBreakingException("cap exceeded", updated, cap, CircuitBreaker.Durability.TRANSIENT);
                }
            }

            @Override
            public void reserve(long bytes) {
                charge(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                charge(bytes);
                AtomicBoolean closed = new AtomicBoolean();
                return () -> { if (closed.compareAndSet(false, true)) held.addAndGet(-bytes); };
            }
        };
    }
}
