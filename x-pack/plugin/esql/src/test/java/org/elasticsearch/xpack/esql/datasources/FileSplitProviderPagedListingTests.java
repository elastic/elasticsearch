/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileLists;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListedObjectsLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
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

    public void testParquetGlobPages() {
        FileSplitProvider provider = new FileSplitProvider();
        SourceMetadata parquet = new SimpleSourceMetadata(List.of(), "file", "s3://bucket/logs/*.parquet");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(parquet, FileList.UNRESOLVED, FFW, PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        assertTrue(provider.listingShapeAllowsPaging(ctx));
    }

    public void testParquetAndOrcFilteredLimitGlobPages() {
        FileSplitProvider provider = new FileSplitProvider();
        for (String ext : List.of("parquet", "orc")) {
            String pattern = "s3://bucket/logs/*." + ext;
            FileList truncated = GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/part-0." + ext)), pattern);
            SplitDiscoveryContext ctx = rangeAwareContext(pattern, truncated, FFW, true).withPagedListing(true);
            assertTrue("filtered LIMIT on truncated " + ext + " glob must page", provider.listingShapeAllowsPaging(ctx));
        }
    }

    public void testParquetAndOrcIneligibleShapesStayEager() throws Exception {
        FileSplitProvider provider = new FileSplitProvider();
        for (String ext : List.of("parquet", "orc")) {
            String pattern = "s3://bucket/logs/*." + ext;
            StorageEntry file = entry("s3://bucket/logs/part-0." + ext);
            FileList truncated = GlobExpander.truncatedFileListOf(List.of(file), pattern);
            FileList complete = GlobExpander.fileListOf(List.of(file), pattern);
            assertTrue(
                "unfiltered LIMIT on truncated " + ext + " must page",
                provider.listingShapeAllowsPaging(rangeAwareContext(pattern, truncated, FFW, false).withPagedListing(true))
            );
            assertFalse(
                "complete Phase-1 listing on " + ext + " must stay eager",
                provider.listingShapeAllowsPaging(rangeAwareContext(pattern, complete, FFW, true).withPagedListing(true))
            );
            assertTrue(
                "reducing scan on " + ext + " must page",
                provider.listingShapeAllowsPaging(
                    rangeAwareContext(pattern, truncated, FFW, false).withPagedListing(true).withReducingScan(true)
                )
            );
            assertTrue(
                "reducing scan with filteredLimit=true on " + ext + " must page",
                provider.listingShapeAllowsPaging(
                    rangeAwareContext(pattern, truncated, FFW, true).withPagedListing(true).withReducingScan(true)
                )
            );
            for (String mode : List.of("union_by_name", "strict")) {
                assertFalse(
                    mode + " on " + ext + " must stay eager",
                    provider.listingShapeAllowsPaging(
                        rangeAwareContext(pattern, truncated, Map.of("schema_resolution", mode), true).withPagedListing(true)
                    )
                );
            }
            for (Map<String, Object> orderCfg : List.of(
                Map.<String, Object>of("schema_resolution", "first_file_wins", "file_sort_by", "name"),
                Map.<String, Object>of("schema_resolution", "first_file_wins", "file_order", "desc")
            )) {
                assertFalse(
                    "non-default file order " + orderCfg + " on " + ext + " must stay eager",
                    provider.listingShapeAllowsPaging(rangeAwareContext(pattern, truncated, orderCfg, false).withPagedListing(true))
                );
            }
            String recursive = "s3://bucket/logs/" + "**/*." + ext;
            FileList recSample = GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/a/part-0." + ext)), recursive);
            assertFalse(
                "hinted recursive glob on " + ext + " must stay eager",
                provider.listingShapeAllowsPaging(
                    fileMetaContext(recursive, recSample, FFW, List.of(fileNameLike("part-*")), Set.of(FileMetadataColumns.NAME), false)
                        .withPagedListing(true)
                )
            );
        }
    }

    private static SplitDiscoveryContext rangeAwareContext(
        String pattern,
        FileList fileList,
        Map<String, Object> config,
        boolean filteredLimit
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "file", pattern),
            fileList,
            Map.of(),
            config,
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            FormatReader.NO_LIMIT,
            null,
            1,
            TransportVersion.current(),
            filteredLimit
        );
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

    public void testHiveGlobstarWalkPagesSurvivors() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/year=2023/drop.csv"));
        files.addAll(hiveYearFiles(5));
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata hive = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList schemaPrefix = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(hive, schemaPrefix, FFW, hiveYearSchema(), List.of(yearEquals(2024)))
                .withPagedListing(true);
            assertTrue(provider.listingShapeAllowsPaging(ctx));
            List<String> all = new ArrayList<>();
            SplitDiscoveryResult result = provider.discoverSplits(ctx);
            assertNotNull("single surviving Hive partition should page", result.resume());
            all.addAll(drainAll(result));
            while (result.resume() != null) {
                result = provider.discoverSplits(ctx.withResume(result.resume()));
                all.addAll(drainAll(result));
            }
            assertEquals(5, all.size());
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

    public void testFileMetadataSizeAndModifiedHintsPageAndMatchEager() throws Exception {
        Instant oldTime = Instant.parse("2024-01-01T00:00:00Z");
        Instant newTime = Instant.parse("2025-01-01T00:00:00Z");
        List<StorageEntry> files = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/logs/a_small_new.csv"), 50L, newTime),
            new StorageEntry(StoragePath.of("s3://bucket/logs/b_big_old.csv"), 200L, oldTime),
            new StorageEntry(StoragePath.of("s3://bucket/logs/c_big_new_1.csv"), 200L, newTime),
            new StorageEntry(StoragePath.of("s3://bucket/logs/d_big_new_2.csv"), 300L, newTime),
            new StorageEntry(StoragePath.of("s3://bucket/logs/e_exact_100.csv"), 100L, newTime)
        );
        List<Expression> hints = List.of(
            new GreaterThan(
                Source.EMPTY,
                new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.SIZE, DataType.LONG),
                new Literal(Source.EMPTY, 100L, DataType.LONG),
                null
            ),
            new GreaterThanOrEqual(
                Source.EMPTY,
                new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.MODIFIED, DataType.DATETIME),
                new Literal(Source.EMPTY, Instant.parse("2024-06-01T00:00:00Z").toEpochMilli(), DataType.DATETIME),
                null
            )
        );
        try (StorageProviderRegistry registry = registry(new ListingWalkHarness(files, 2))) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = fileMetaContext(
                PATTERN,
                GlobExpander.truncatedFileListOf(List.of(files.get(0)), PATTERN),
                FFW,
                hints,
                Set.of(FileMetadataColumns.SIZE, FileMetadataColumns.MODIFIED),
                false
            ).withPagedListing(true);
            assertTrue(provider.listingShapeAllowsPaging(ctx));
            SplitDiscoveryResult r = provider.discoverSplits(ctx);
            assertNotNull(r.resume());
            List<String> paged = new ArrayList<>();
            collectPaths(r, paged);
            while (r.resume() != null) {
                r = provider.discoverSplits(ctx.withResume(r.resume()));
                collectPaths(r, paged);
            }
            assertEquals(drainAll(provider.discoverSplits(ctx.withPagedListing(false))), paged);
            assertEquals(List.of("s3://bucket/logs/c_big_new_1.csv", "s3://bucket/logs/d_big_new_2.csv"), paged);
        }
    }

    public void testFileMetadataHintEmptyPageOneContinuesToPageTwo() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/a_skip_0.csv"),
            entry("s3://bucket/logs/a_skip_1.csv"),
            entry("s3://bucket/logs/match_0.csv"),
            entry("s3://bucket/logs/match_1.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = fileMetaContext(
                PATTERN,
                GlobExpander.truncatedFileListOf(List.of(files.get(0)), PATTERN),
                FFW,
                List.of(fileNameLike("match_*")),
                Set.of(FileMetadataColumns.NAME),
                false
            ).withPagedListing(true);
            SplitDiscoveryResult first = provider.discoverSplits(ctx);
            assertTrue(first.splits().isEmpty());
            assertNotNull(first.resume());
            SplitDiscoveryResult second = provider.discoverSplits(ctx.withResume(first.resume()));
            assertNull(second.resume());
            assertEquals(2, harness.listObjectPages());
            assertEquals(List.of("s3://bucket/logs/match_0.csv", "s3://bucket/logs/match_1.csv"), drainAll(second));
        }
    }

    public void testHintedRecursiveGlobsStayEagerWhileUnhintedKeepBasePaging() throws Exception {
        String shardQuestion = "s3://bucket/logs/shard-?/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/shard-0archive/early-0.csv"),
            entry("s3://bucket/logs/shard-0/hit-0.csv"),
            entry("s3://bucket/logs/shard-1/hit-1.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            FileList truncatedQuestion = GlobExpander.truncatedFileListOf(List.of(files.get(1)), shardQuestion);
            SplitDiscoveryContext hintedQuestion = fileMetaContext(
                shardQuestion,
                truncatedQuestion,
                FFW,
                List.of(fileNameLike("hit-*")),
                Set.of(FileMetadataColumns.NAME),
                false
            ).withPagedListing(true);
            assertFalse("hinted shard-?/*.csv must stay eager", provider.listingShapeAllowsPaging(hintedQuestion));
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(hintedQuestion, io, future);
            SplitDiscoveryResult eagerResult = future.actionGet(10, TimeUnit.SECONDS);
            assertNull(eagerResult.resume());
            assertEquals(List.of("s3://bucket/logs/shard-0/hit-0.csv", "s3://bucket/logs/shard-1/hit-1.csv"), drainAll(eagerResult));
            assertTrue(harness.listChildrenRequests() > 0);
            assertFalse(harness.enumeratedFiles().contains("s3://bucket/logs/shard-0archive/early-0.csv"));

            String shardStarData = "s3://bucket/logs/shard-*/data-*.csv";
            List<StorageEntry> dataFiles = List.of(
                entry("s3://bucket/logs/shard-0/data-0.csv"),
                entry("s3://bucket/logs/shard-1/data-0.csv")
            );
            FileList truncatedData = GlobExpander.truncatedFileListOf(List.of(dataFiles.get(0)), shardStarData);
            SplitDiscoveryContext hintedData = fileMetaContext(
                shardStarData,
                truncatedData,
                FFW,
                List.of(fileNameLike("data-*")),
                Set.of(FileMetadataColumns.NAME),
                false
            ).withPagedListing(true);
            assertFalse("hinted shard-*/data-*.csv must stay eager", provider.listingShapeAllowsPaging(hintedData));

            SplitDiscoveryContext unhintedQuestion = fileMetaContext(shardQuestion, truncatedQuestion, FFW, List.of(), Set.of(), false)
                .withPagedListing(true);
            assertTrue("unhinted shard-?/*.csv preserves base paging", provider.listingShapeAllowsPaging(unhintedQuestion));

            SplitDiscoveryContext unhintedData = fileMetaContext(shardStarData, truncatedData, FFW, List.of(), Set.of(), false)
                .withPagedListing(true);
            assertTrue("unhinted shard-*/data-*.csv preserves base paging", provider.listingShapeAllowsPaging(unhintedData));
            try (StorageProviderRegistry unhintedReg = registry(new ListingWalkHarness(dataFiles, 1))) {
                SplitDiscoveryResult page1 = provider(unhintedReg).discoverSplits(unhintedData);
                assertNotNull("unhinted shard-*/data-*.csv keeps one-page early stop", page1.resume());
                assertEquals(List.of("s3://bucket/logs/shard-0/data-0.csv"), drainAll(page1));
            }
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
                null,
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
                null,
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
                null,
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
        // Each slot reads max_listed_objects once, after its LIST returns, while the listed count is shared across slots.
        // Holding slots 1..3 here until the cap changes keeps a prefetched slot from enforcing the cap it read before the
        // change against objects counted after it.
        AtomicReference<CountDownLatch> capChanged = new AtomicReference<>(new CountDownLatch(0));
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("date=2024-01-01") == false) {
                awaitQuietly(capChanged.get());
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(4);
        try (StorageProviderRegistry registry = registry(harness, startup)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                null,
                registry,
                null,
                startup,
                io,
                liveListingService,
                null,
                null
            );
            SplitDiscoveryContext ctx = reducingPagedContext(pattern);

            // 1. Raising max_listed_objects after page 1 lets slots 1..3 list 8 objects in total despite initial cap 6.
            List<String> raisedCollected = new ArrayList<>();
            capChanged.set(new CountDownLatch(1));
            PlainActionFuture<SplitDiscoveryResult> f1 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, f1);
            SplitDiscoveryResult page = f1.actionGet(10, TimeUnit.SECONDS);
            collectPaths(page, raisedCollected);
            Releasables.close(page.planningReservation());
            Releasable fanOut = page.resume().fanOut();
            try {
                liveListed.set(100);
                capChanged.get().countDown();
                while (page.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(page.resume()), io, next);
                    page = next.actionGet(10, TimeUnit.SECONDS);
                    collectPaths(page, raisedCollected);
                    Releasables.close(page.planningReservation());
                }
            } finally {
                capChanged.get().countDown();
                Releasables.close(fanOut);
            }
            assertEquals(8, raisedCollected.size());

            // 2. Lowering max_listed_objects after page 1 rejects the 8th listed object under the lowered cap 7.
            liveListed.set(100);
            capChanged.set(new CountDownLatch(1));
            PlainActionFuture<SplitDiscoveryResult> f2 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, f2);
            SplitDiscoveryResult pageTwo = f2.actionGet(10, TimeUnit.SECONDS);
            Releasables.close(pageTwo.planningReservation());
            Releasable fanOutLower = pageTwo.resume().fanOut();
            try {
                liveListed.set(7);
                capChanged.get().countDown();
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
                capChanged.get().countDown();
                Releasables.close(fanOutLower);
            }
        } finally {
            terminate(io);
        }
    }

    public void testFileMetadataHintWithParquetPages() {
        String pattern = "s3://bucket/logs/*.parquet";
        SplitDiscoveryContext ctx = fileMetaContext(
            pattern,
            GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/a0.parquet")), pattern),
            FFW,
            List.of(fileNameLike("a*")),
            Set.of(FileMetadataColumns.NAME),
            true
        ).withPagedListing(true);
        assertTrue(new FileSplitProvider().listingShapeAllowsPaging(ctx));
    }

    private static List<String> drainAll(SplitDiscoveryResult result) {
        List<String> paths = new ArrayList<>();
        collectPaths(result, paths);
        return paths;
    }

    private static Expression fileNameLike(String glob) {
        return new WildcardLike(
            Source.EMPTY,
            new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.NAME, DataType.KEYWORD),
            new WildcardPattern(glob)
        );
    }

    private static SplitDiscoveryContext fileMetaContext(
        String pattern,
        FileList fileList,
        Map<String, Object> config,
        List<Expression> filterHints,
        Set<String> metadataColumnNames,
        boolean filteredLimit
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "file", pattern),
            fileList,
            Map.of(),
            config,
            PartitionMetadata.EMPTY,
            filterHints,
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            metadataColumnNames,
            null,
            FormatReader.NO_LIMIT,
            null,
            1,
            TransportVersion.current(),
            filteredLimit
        );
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

    private static StorageProviderRegistry registry(StorageProvider harness, Settings settings) {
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
                cur = planPrefetchedAsync(p, nextCtx, listed.toPrefetch(cur.resume()), io);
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

            SplitDiscoveryResult p2 = planPrefetchedAsync(p, nextCtx, listed.toPrefetch(p1.resume()), io);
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

            SplitDiscoveryResult p2 = planPrefetchedAsync(p, nextCtx, listed.toPrefetch(p1.resume()), io);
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
                    p.planListedPageAsync(cont.refillContext(cancelled, cont.seed().listingMemory()), page, io, listener);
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

    /**
     * Deterministic regression for #171572: {@code finishAppend} must keep {@code inFlight} set
     * until {@code startPrefetch} returns, otherwise a concurrent {@code refill()} sees
     * {@code inFlight == null} with {@code pending > lowWater}, returns {@code nullSuccess()},
     * and {@code queue.close()} races with the synchronous warm prefetch reservation (1400 bytes).
     */
    public void testFinishAppendKeepsInFlightUntilStartPrefetchCompletes() throws Exception {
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
        CountDownLatch planGate = new CountDownLatch(1);
        CountDownLatch prefetchReserved = new CountDownLatch(1);
        CountDownLatch allowPrefetchReturn = new CountDownLatch(1);
        AtomicBoolean gateTrailingPrefetch = new AtomicBoolean();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            ListingCacheKey key = publishWarm(cache, pat, "", "", files, pm);
            long snapshotBytes = cache.getListingIfPresent(key).planningBytes();
            FileSplitProvider p = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
            AtomicLong cap = new AtomicLong(Long.MAX_VALUE), held = new AtomicLong();
            AtomicInteger trips = new AtomicInteger();
            PlanningMemory mem = cappedPageMemory(cap::get, held, trips);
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
            queue.setPrefetch(
                (cont, cancelled, listener) -> p.listListingPageAsync(
                    cont.refillContext(cancelled, cont.seed().listingMemory()),
                    0,
                    io,
                    null,
                    null,
                    ActionListener.wrap(listed -> {
                        if (gateTrailingPrefetch.get()) {
                            prefetchReserved.countDown();
                            awaitQuietly(allowPrefetchReturn);
                        }
                        listener.onResponse(listed.toPrefetch(cont.resume()));
                    }, listener::onFailure)
                )
            );
            queue.setPlanPage((page, cont, cancelled, listener) -> io.execute(() -> {
                try {
                    planGate.await();
                    p.planListedPageAsync(cont.refillContext(cancelled, cont.seed().listingMemory()), page, io, listener);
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
            gateTrailingPrefetch.set(true);
            planGate.countDown();

            assertTrue("startPrefetch must reserve trailing slice before refill settles", prefetchReserved.await(10, TimeUnit.SECONDS));
            assertEquals(1, trips.get());
            SubscribableListener<Void> refill = queue.refill(() -> false);
            assertFalse("refill must stay in flight until finishAppend finishes startPrefetch", refill.isDone());

            allowPrefetchReturn.countDown();
            PlainActionFuture<Void> refillDone = new PlainActionFuture<>();
            refill.addListener(refillDone);
            refillDone.actionGet(10, TimeUnit.SECONDS);

            queue.close();
            assertEquals(0L, held.get());
        } finally {
            planGate.countDown();
            allowPrefetchReturn.countDown();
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
        return new FileSplitProvider(splitBytes, new DecompressionCodecRegistry(), reg, formats, Settings.EMPTY, null, ls, null, null);
    }

    private static SplitDiscoveryResult discoverAsync(FileSplitProvider p, SplitDiscoveryContext ctx, ExecutorService io) throws Exception {
        PlainActionFuture<SplitDiscoveryResult> f = new PlainActionFuture<>();
        p.discoverSplitsAsync(ctx, io, f);
        return f.actionGet(10, TimeUnit.SECONDS);
    }

    private static SplitDiscoveryResult planPrefetchedAsync(
        FileSplitProvider p,
        SplitDiscoveryContext ctx,
        ExternalSliceQueue.PrefetchedPage page,
        Executor io
    ) throws Exception {
        PlainActionFuture<SplitDiscoveryResult> f = new PlainActionFuture<>();
        p.planListedPageAsync(ctx, page, io, f);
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
        return cappedPageMemory(capBytes, held, new AtomicLong(), trips);
    }

    private static PlanningMemory cappedPageMemory(LongSupplier capBytes, AtomicLong held, AtomicLong pageHeld, AtomicInteger trips) {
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
                pageHeld.addAndGet(bytes);
                AtomicBoolean closed = new AtomicBoolean();
                return () -> {
                    if (closed.compareAndSet(false, true)) {
                        held.addAndGet(-bytes);
                        pageHeld.addAndGet(-bytes);
                    }
                };
            }
        };
    }

    private enum WiredStopMode {
        LANDED,
        IN_FLIGHT_LIMIT_STOP,
        IN_FLIGHT_TASK_CANCEL
    }

    public void testWiredQueueNormalLimitStopPublishesLandedAndDiscardsInFlightPrefetch() throws Exception {
        List<StorageEntry> files = csvFiles(8);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            for (WiredStopMode mode : WiredStopMode.values()) {
                runWiredStopCase(io, files, mode);
            }
        } finally {
            terminate(io);
        }
    }

    private static StorageProvider parkedListProvider(
        StorageProvider base,
        BiPredicate<StoragePath, String> shouldIntercept,
        CheckedRunnable<IOException> onIntercept
    ) {
        return new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public StorageProvider.ListingPage listObjectsPage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                @Nullable String token
            ) throws IOException {
                if (shouldIntercept.test(dir, token)) {
                    onIntercept.run();
                }
                return base.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public void close() {}
        };
    }

    private static void parkWithCancel(
        CountDownLatch entered,
        CountDownLatch release,
        boolean throwOnCancel,
        @Nullable AtomicBoolean cancelledFlag,
        Supplier<Releasable> registerHooks
    ) throws IOException {
        try (Releasable ignored = registerHooks.get()) {
            entered.countDown();
            awaitQuietly(release);
            if (throwOnCancel && ((cancelledFlag != null && cancelledFlag.get()) || StorageRetryCancellation.isCancelled())) {
                throw new TaskCancelledException("cancelled");
            }
        }
    }

    private static Releasable registerThrowingCancelPair(Throwable failure, AtomicBoolean siblingAborted) {
        Releasable first = StorageRetryCancellation.registerCancel(() -> {
            if (failure instanceof RuntimeException re) {
                throw re;
            }
            throw (AssertionError) failure;
        });
        Releasable second = StorageRetryCancellation.registerCancel(() -> siblingAborted.set(true));
        return () -> Releasables.close(first, second);
    }

    private static DriverContext dummyDriverContext() {
        return new DriverContext(
            BigArrays.NON_RECYCLING_INSTANCE,
            BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build(),
            null
        );
    }

    private void runWiredStopCase(ExecutorService io, List<StorageEntry> files, WiredStopMode mode) throws Exception {
        ListingWalkHarness base = new ListingWalkHarness(files, 2);
        CountDownLatch inPage3List = new CountDownLatch(1), releasePage3List = new CountDownLatch(1);
        AtomicBoolean parkNextResume = new AtomicBoolean(false);
        StorageProvider provider = mode == WiredStopMode.LANDED
            ? base
            : parkedListProvider(
                base,
                (dir, token) -> "4".equals(token) && parkNextResume.get(),
                () -> parkWithCancel(inPage3List, releasePage3List, false, null, () -> () -> {})
            );
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
            FileSourceFactory factory = wiredFactory(reg, cache);
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            AtomicLong held = new AtomicLong(), pageHeld = new AtomicLong();
            AtomicBoolean cancelFlag = new AtomicBoolean(false);
            AtomicInteger ioActive = new AtomicInteger();
            Executor trackedIo = trackedExecutor(io, ioActive, null);
            SplitDiscoveryContext ctx = pagedContext().withLive(
                () -> false,
                cappedPageMemory(() -> Long.MAX_VALUE, held, pageHeld, new AtomicInteger())
            );
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation())
            );
            queue.setCancelled(cancelFlag::get);
            factory.operatorFactory().create(wiredOpCtx(trackedIo, queue));
            while (queue.nextSplit() != null) {
            }
            parkNextResume.set(mode != WiredStopMode.LANDED);
            PlainActionFuture<Void> refillDone = new PlainActionFuture<>();
            queue.refill(() -> false).addListener(refillDone);
            refillDone.actionGet(10, TimeUnit.SECONDS);

            if (mode == WiredStopMode.LANDED) {
                assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));
                assertFalse(queue.isPrefetchInFlight());
                queue.close();
            } else {
                assertTrue(inPage3List.await(10, TimeUnit.SECONDS));
                assertTrue(queue.isPrefetchInFlight());
                if (mode == WiredStopMode.IN_FLIGHT_TASK_CANCEL) {
                    cancelFlag.set(true);
                }
                queue.setSkipPlan(() -> true);
                queue.close();
                releasePage3List.countDown();
                assertBusy(() -> assertEquals(0, ioActive.get()));
            }

            var prefix = cache.getPrefixListingIfPresent(defaultPrefixKey());
            assertNotNull(prefix);
            int expectedCount = mode == WiredStopMode.LANDED ? 6 : 4;
            assertEquals(
                files.subList(0, expectedCount).stream().map(StorageEntry::path).toList(),
                prefix.entries().stream().map(StorageEntry::path).toList()
            );
            assertEquals(3, base.listObjectPages());
            assertEquals("all page reservations must return to baseline", 0L, pageHeld.get());
            assertEquals(0L, held.get());

            // Warm repeat reuses the published prefix with 0 extra LISTs.
            SplitDiscoveryResult warm = fsp.discoverSplits(ctx);
            assertEquals(3, base.listObjectPages());
            assertEquals(expectedCount, warm.splits().size());
        }
    }

    private static Executor trackedExecutor(
        ExecutorService io,
        AtomicInteger ioActive,
        @Nullable AtomicReference<Throwable> bodyThrowable
    ) {
        return r -> {
            ioActive.incrementAndGet();
            io.execute(() -> {
                try {
                    r.run();
                } catch (Throwable t) {
                    if (bodyThrowable != null) {
                        bodyThrowable.set(t);
                    } else {
                        throw t;
                    }
                } finally {
                    ioActive.decrementAndGet();
                }
            });
        };
    }

    private static final class ObservingBreaker extends LimitedBreaker {
        private final AtomicInteger admitCalls = new AtomicInteger();
        private final List<Long> negativeAdds = Collections.synchronizedList(new ArrayList<>());
        private final AtomicReference<Consumer<Long>> nextAdmitHook = new AtomicReference<>();
        private final AtomicLong cap = new AtomicLong(Long.MAX_VALUE);
        private final AtomicLong peakUsed = new AtomicLong();

        private ObservingBreaker() {
            super("test-request", ByteSizeValue.ofMb(64));
        }

        void parkNextAdmit(Consumer<Long> hook) {
            nextAdmitHook.set(hook);
        }

        void setCap(long bytes) {
            cap.set(bytes);
        }

        long peakUsed() {
            return peakUsed.get();
        }

        int admitCalls() {
            return admitCalls.get();
        }

        List<Long> negativeAddsSnapshot() {
            synchronized (negativeAdds) {
                return List.copyOf(negativeAdds);
            }
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            admitCalls.incrementAndGet();
            long limit = cap.get();
            if (getUsed() + bytes > limit) {
                throw new CircuitBreakingException("test cap exceeded", bytes, limit, Durability.TRANSIENT);
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
            peakUsed.accumulateAndGet(getUsed(), Math::max);
            Consumer<Long> hook = nextAdmitHook.getAndSet(null);
            if (hook != null) {
                hook.accept(bytes);
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            if (bytes < 0) {
                negativeAdds.add(bytes);
            }
            super.addWithoutBreaking(bytes);
        }
    }

    private record WiredPagedEnv(
        ExecutorService io,
        ExternalSourceCacheService cache,
        FileSourceFactory factory,
        FileSplitProvider fsp,
        Executor trackedIo,
        AtomicInteger ioActive,
        AtomicReference<Throwable> bodyThrowable
    ) {}

    private record QueuedRun(ExternalPlanningReservation reservation, ExternalPlanningReservation.Run run, ExternalSliceQueue queue)
        implements
            Releasable {
        @Override
        public void close() {
            Releasables.close(queue::close, run, reservation);
        }
    }

    private static void withWiredPagedEnv(int threads, StorageProvider provider, CheckedConsumer<WiredPagedEnv, Exception> body)
        throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(threads);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
            FileSourceFactory factory = wiredFactory(reg, cache);
            AtomicInteger ioActive = new AtomicInteger();
            AtomicReference<Throwable> bodyThrowable = new AtomicReference<>();
            body.accept(
                new WiredPagedEnv(
                    io,
                    cache,
                    factory,
                    (FileSplitProvider) factory.splitProvider(),
                    trackedExecutor(io, ioActive, bodyThrowable),
                    ioActive,
                    bodyThrowable
                )
            );
        } finally {
            terminate(io);
        }
    }

    private static QueuedRun openQueuedRun(
        FileSplitProvider fsp,
        CircuitBreaker breaker,
        IntUnaryOperator lowWaterForP1,
        int coalesceFloor
    ) {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, run);
        SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
        ExternalSliceQueue queue = new ExternalSliceQueue(
            p1.splits(),
            new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation()),
            lowWaterForP1.applyAsInt(p1.splits().size()),
            coalesceFloor
        );
        return new QueuedRun(reservation, run, queue);
    }

    private record ParkedEnv(
        List<StorageEntry> files,
        ExecutorService io,
        ObservingBreaker breaker,
        ExternalPlanningReservation reservation,
        ExternalPlanningReservation.Run run,
        ExternalSourceCacheService cache,
        FileSourceFactory factory,
        ExternalSliceQueue queue,
        CountDownLatch releasePage3List,
        @Nullable AtomicBoolean providerCancelled,
        AtomicInteger ioActive,
        AtomicReference<Throwable> bodyThrowable
    ) {}

    private static void withParkedPage3(int threads, boolean trackCancel, CheckedConsumer<ParkedEnv, Exception> scenario) throws Exception {
        List<StorageEntry> files = csvFiles(8);
        CountDownLatch inPage3List = new CountDownLatch(1), releasePage3List = new CountDownLatch(1);
        AtomicBoolean parkPage3 = new AtomicBoolean(false);
        AtomicBoolean providerCancelled = trackCancel ? new AtomicBoolean(false) : null;
        ObservingBreaker breaker = new ObservingBreaker();
        StorageProvider provider = parkedListProvider(
            new ListingWalkHarness(files, 2),
            (dir, token) -> "4".equals(token) && (providerCancelled != null ? parkPage3.compareAndSet(true, false) : parkPage3.get()),
            () -> parkWithCancel(
                inPage3List,
                releasePage3List,
                providerCancelled != null,
                providerCancelled,
                providerCancelled == null ? () -> () -> {} : () -> StorageRetryCancellation.registerCancel(() -> {
                    providerCancelled.set(true);
                    releasePage3List.countDown();
                })
            )
        );
        withWiredPagedEnv(threads, provider, env -> {
            QueuedRun qr = openQueuedRun(env.fsp(), breaker, n -> 0, 0);
            try {
                env.factory().operatorFactory().create(wiredOpCtx(env.trackedIo(), qr.queue()));
                while (qr.queue().nextSplit() != null) {
                }
                parkPage3.set(true);
                PlainActionFuture<Void> page2Done = new PlainActionFuture<>();
                qr.queue().refill(() -> false).addListener(page2Done);
                page2Done.actionGet(10, TimeUnit.SECONDS);
                assertTrue(inPage3List.await(10, TimeUnit.SECONDS));
                assertTrue(qr.queue().isPrefetchInFlight());
                scenario.accept(
                    new ParkedEnv(
                        files,
                        env.io(),
                        breaker,
                        qr.reservation(),
                        qr.run(),
                        env.cache(),
                        env.factory(),
                        qr.queue(),
                        releasePage3List,
                        providerCancelled,
                        env.ioActive(),
                        env.bodyThrowable()
                    )
                );
            } finally {
                releasePage3List.countDown();
            }
        });
    }

    public void testLatePrefetchListAfterClosedReservationDiscardsWithoutPublishingOrCharging() throws Exception {
        // 1. Late callback arriving after queue.close() and Run.close() makes zero admit calls.
        withParkedPage3(2, false, env -> {
            assertThat(env.breaker().getUsed(), org.hamcrest.Matchers.greaterThan(0L));
            env.queue().setSkipPlan(() -> true);
            Releasables.close(env.queue()::close, env.run(), env.reservation());
            assertEquals(0L, env.breaker().getUsed());
            assertEquals(0L, env.run().held());

            int admitsAfterClose = env.breaker().admitCalls();
            env.releasePage3List().countDown();
            assertBusy(() -> assertEquals(0, env.ioActive().get()));
            assertFalse(env.queue().isPrefetchInFlight());
            assertNull(env.bodyThrowable().get());
            assertEquals(
                "late callback after closed reservation must not call addEstimateBytesAndMaybeBreak",
                admitsAfterClose,
                env.breaker().admitCalls()
            );
            assertEquals("request breaker must stay at baseline after late discard", 0L, env.breaker().getUsed());
            assertEquals(0L, env.run().held());
            assertEquals(
                env.files().subList(0, 4).stream().map(StorageEntry::path).toList(),
                env.cache().getPrefixListingIfPresent(defaultPrefixKey()).entries().stream().map(StorageEntry::path).toList()
            );
        });

        // 2. Run.close() winning mid-admit: 1 debit in addEstimateBytesAndMaybeBreak + 1 rollback refund.
        withParkedPage3(2, false, env -> {
            CountDownLatch inAdmit = new CountDownLatch(1), releaseAdmit = new CountDownLatch(1);
            AtomicLong parkedAdmitBytes = new AtomicLong();
            env.breaker().parkNextAdmit(bytes -> {
                parkedAdmitBytes.set(bytes);
                inAdmit.countDown();
                awaitQuietly(releaseAdmit);
            });
            int admitsBefore = env.breaker().admitCalls();
            int refundsBefore = env.breaker().negativeAddsSnapshot().size();
            long heldBeforeClose = env.run().held();
            assertThat(heldBeforeClose, org.hamcrest.Matchers.greaterThan(0L));

            env.releasePage3List().countDown();
            assertTrue(inAdmit.await(10, TimeUnit.SECONDS));
            Releasables.close(env.run(), env.reservation(), env.queue()::close);
            releaseAdmit.countDown();

            assertBusy(() -> assertEquals(0, env.ioActive().get()));
            assertFalse(env.queue().isPrefetchInFlight());
            assertNull(env.bodyThrowable().get());
            assertEquals("mid-admit race must record exactly 1 admit attempt", admitsBefore + 1, env.breaker().admitCalls());
            List<Long> negativeAdds = env.breaker().negativeAddsSnapshot();
            assertEquals("expected 1 Run.close refund and 1 mid-admit rollback refund", refundsBefore + 2, negativeAdds.size());
            List<Long> newRefunds = negativeAdds.subList(refundsBefore, negativeAdds.size());
            assertTrue("expected Run.close refund", newRefunds.contains(-heldBeforeClose));
            assertTrue("expected mid-admit rollback refund", newRefunds.contains(-parkedAdmitBytes.get()));
            assertEquals(
                env.files().subList(0, 4).stream().map(StorageEntry::path).toList(),
                env.cache().getPrefixListingIfPresent(defaultPrefixKey()).entries().stream().map(StorageEntry::path).toList()
            );
            assertEquals("request breaker must return to baseline after mid-admit rollback", 0L, env.breaker().getUsed());
            assertEquals(0L, env.run().held());
        });
    }

    public void testCloseCancelsInFlightProviderListAndCompletesJoinedRefill() throws Exception {
        withParkedPage3(2, true, env -> {
            while (env.queue().nextSplit() != null) {
            }
            PlainActionFuture<Void> joinedRefillDone = new PlainActionFuture<>();
            var joinedRefill = env.queue().refill(() -> false);
            assertFalse("joined refill must wait on in-flight prefetch", joinedRefill.isDone());
            joinedRefill.addListener(joinedRefillDone);

            Releasables.close(env.queue()::close, env.run(), env.reservation());
            assertTrue("close must cancel the in-flight provider LIST immediately", env.providerCancelled().get());
            joinedRefillDone.actionGet(10, TimeUnit.SECONDS);
            assertBusy(() -> assertFalse(env.queue().isPrefetchInFlight()));
            assertEquals(0L, env.breaker().getUsed());
            assertEquals(0L, env.run().held());
            assertEquals(
                env.files().subList(0, 4).stream().map(StorageEntry::path).toList(),
                env.cache().getPrefixListingIfPresent(defaultPrefixKey()).entries().stream().map(StorageEntry::path).toList()
            );
        });
    }

    public void testCancelledPrefetchDoesNotBlockConcurrentQueryOnSameDataset() throws Exception {
        withParkedPage3(4, true, env -> {
            ExternalPlanningReservation resB = new ExternalPlanningReservation(env.breaker());
            ExternalPlanningReservation.Run runB = resB.openRun();
            FileSplitProvider fsp = (FileSplitProvider) env.factory().splitProvider();
            CountDownLatch queryBStarted = new CountDownLatch(1);
            PlainActionFuture<List<StoragePath>> queryBFuture = new PlainActionFuture<>();
            env.io().execute(() -> {
                try {
                    SplitDiscoveryContext ctxB = pagedContext().withLive(() -> false, runB);
                    SplitDiscoveryResult p1B = fsp.discoverSplits(ctxB);
                    ExternalSliceQueue queueB = new ExternalSliceQueue(
                        p1B.splits(),
                        new ListingContinuation(ctxB, p1B.resume(), null, p1B.planningReservation())
                    );
                    env.factory().operatorFactory().create(wiredOpCtx(env.io(), queueB));
                    queryBStarted.countDown();
                    List<StoragePath> seen = new ArrayList<>();
                    while (true) {
                        FileSplit split;
                        while ((split = (FileSplit) queueB.nextSplit()) != null) {
                            seen.add(split.path());
                        }
                        if (queueB.needsRefill() == false) {
                            break;
                        }
                        PlainActionFuture<Void> refillB = new PlainActionFuture<>();
                        queueB.refill(() -> false).addListener(refillB);
                        refillB.actionGet(10, TimeUnit.SECONDS);
                    }
                    Releasables.close(queueB::close, runB, resB);
                    queryBFuture.onResponse(seen);
                } catch (Exception e) {
                    queryBFuture.onFailure(e);
                }
            });

            assertTrue(queryBStarted.await(10, TimeUnit.SECONDS));
            assertEquals(env.files().stream().map(StorageEntry::path).toList(), queryBFuture.actionGet(10, TimeUnit.SECONDS));
            assertTrue("query A's prefetch must still be parked while query B finishes", env.queue().isPrefetchInFlight());

            Releasables.close(env.queue()::close, env.run(), env.reservation());
            assertTrue("query A's in-flight prefetch must be cancelled on close", env.providerCancelled().get());
            env.releasePage3List().countDown();
            assertBusy(() -> assertEquals(0, env.ioActive().get()));
            assertEquals(0L, env.run().held());
            assertEquals(0L, runB.held());
            assertEquals(0L, env.breaker().getUsed());
        });
    }

    public void testThrowingAbortHookInFileSourceFactoryAndSlotCoordinatorStillCleansUp() throws Exception {
        for (Throwable failure : new Throwable[] { new RuntimeException("hook boom"), new AssertionError("hook assert boom") }) {
            // 1. FileSourceFactory inner hook wrapper + queue.close()
            CountDownLatch inPage2List = new CountDownLatch(1), releasePage2List = new CountDownLatch(1);
            AtomicBoolean siblingAborted = new AtomicBoolean(false);
            StorageProvider provider = parkedListProvider(
                new ListingWalkHarness(csvFiles(4), 2),
                (dir, token) -> token != null,
                () -> parkWithCancel(inPage2List, releasePage2List, true, null, () -> registerThrowingCancelPair(failure, siblingAborted))
            );
            ObservingBreaker breaker = new ObservingBreaker();
            withWiredPagedEnv(2, provider, env -> {
                QueuedRun qr = openQueuedRun(env.fsp(), breaker, n -> 1, 0);
                try {
                    env.factory().operatorFactory().create(wiredOpCtx(env.trackedIo(), qr.queue()));
                    qr.queue().kickPrefetch();
                    assertTrue(inPage2List.await(10, TimeUnit.SECONDS));
                    assertNotNull(qr.queue().nextSplit());
                    assertNotNull(qr.queue().nextSplit());
                    PlainActionFuture<Void> joinedRefill = new PlainActionFuture<>();
                    qr.queue().refill(() -> false).addListener(joinedRefill);

                    if (failure instanceof RuntimeException) {
                        qr.queue().close();
                        assertTrue("RuntimeException in first abort hook must not skip sibling hooks", siblingAborted.get());
                    } else {
                        assertSame(failure, expectThrows(AssertionError.class, qr.queue()::close));
                    }
                    assertTrue("joined refill waiter must settle even if abort hook throws", joinedRefill.isDone());
                    assertNull(joinedRefill.actionGet(1, TimeUnit.SECONDS));
                    Releasables.close(qr.run(), qr.reservation());
                    assertEquals(0L, qr.run().held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    releasePage2List.countDown();
                    assertBusy(() -> assertEquals(0, env.ioActive().get()));
                }
            });

            // 2. SlotListingCoordinator inner hook wrapper + SlotListingCoordinator.close()
            String fanOutPattern = "s3://bucket/logs/date=2024-01-0*/*.csv";
            ExecutorService fanOutIo = Executors.newFixedThreadPool(4);
            try {
                CountDownLatch inSlot1 = new CountDownLatch(1), releaseSlot1 = new CountDownLatch(1);
                AtomicBoolean slot1SiblingAborted = new AtomicBoolean(false);
                StorageProvider fanOutProvider = parkedListProvider(
                    new ListingWalkHarness(paddedDateFolderFiles(0, 2, 1), 2),
                    (dir, token) -> dir.toString().contains("date=2024-01-02"),
                    () -> parkWithCancel(inSlot1, releaseSlot1, true, null, () -> registerThrowingCancelPair(failure, slot1SiblingAborted))
                );
                AtomicLong held = new AtomicLong();
                Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
                try (StorageProviderRegistry reg = new StorageProviderRegistry(settings)) {
                    reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> fanOutProvider));
                    FileSplitProvider fsp = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, reg, null, settings);
                    SplitDiscoveryContext ctx = reducingPagedContext(fanOutPattern).withLive(() -> false, countingPageMemory(held));
                    PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
                    fsp.discoverSplitsAsync(ctx, fanOutIo, page1Future);
                    SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
                    assertNotNull(page1.resume());
                    assertTrue(page1.resume().hasFanOut());
                    assertTrue(inSlot1.await(10, TimeUnit.SECONDS));

                    PlainActionFuture<FileSplitProvider.ListedPage> slot1Waiter = new PlainActionFuture<>();
                    fsp.listListingPageAsync(ctx.withResume(page1.resume()), 0, fanOutIo, null, null, slot1Waiter);
                    Releasables.close(page1.planningReservation());

                    if (failure instanceof RuntimeException) {
                        page1.resume().fanOut().close();
                        assertTrue("RuntimeException in slot hook must not skip sibling hooks", slot1SiblingAborted.get());
                    } else {
                        assertSame(failure, expectThrows(AssertionError.class, () -> page1.resume().fanOut().close()));
                    }
                    assertTrue("fan-out waiter must settle even if abort hook throws", slot1Waiter.isDone());
                    expectThrows(TaskCancelledException.class, () -> slot1Waiter.actionGet(1, TimeUnit.SECONDS));
                    assertEquals("coordinator close must release slot table reservation", 0L, held.get());
                } finally {
                    releaseSlot1.countDown();
                }
            } finally {
                terminate(fanOutIo);
            }
        }
    }

    public void testKickPrefetchDeferredUntilOperatorCreation() throws Exception {
        // Single-prefix reducer only: fan-out page-1 slot dispatch during planning is pre-existing (E2).
        CountDownLatch inPage2List = new CountDownLatch(1), releasePage2List = new CountDownLatch(1);
        AtomicInteger page2Calls = new AtomicInteger();
        AtomicBoolean page2Cancelled = new AtomicBoolean();
        StorageProvider provider = parkedListProvider(new ListingWalkHarness(csvFiles(4), 2), (dir, token) -> token != null, () -> {
            page2Calls.incrementAndGet();
            parkWithCancel(
                inPage2List,
                releasePage2List,
                true,
                null,
                () -> StorageRetryCancellation.registerCancel(() -> page2Cancelled.set(true))
            );
        });
        ObservingBreaker breaker = new ObservingBreaker();
        withWiredPagedEnv(4, provider, env -> {
            try {
                // 1. Pre-driver planning failure after operatorFactory().create(...): no prefetch LIST or charge.
                QueuedRun qrFail = openQueuedRun(env.fsp(), breaker, n -> n, 0);
                long afterPage1Used = breaker.getUsed();
                SourceOperator.SourceOperatorFactory unusedOpFactory = env.factory()
                    .operatorFactory()
                    .create(wiredOpCtx(env.trackedIo(), qrFail.queue()));
                assertNotNull(unusedOpFactory);
                assertEquals("operatorFactory().create must not kick prefetch LIST", 0, page2Calls.get());
                assertFalse("prefetch must not be in flight before driver creation", qrFail.queue().isPrefetchInFlight());
                assertEquals("no prefetch bytes may be charged before driver creation", afterPage1Used, breaker.getUsed());
                Releasables.close(qrFail);
                assertEquals(0L, qrFail.run().held());
                assertEquals(0L, breaker.getUsed());

                // 2. Driver creation (get(DriverContext)) starts kickPrefetch, and closing the operator aborts it.
                QueuedRun qrOk = openQueuedRun(env.fsp(), breaker, n -> n, 0);
                SourceOperator.SourceOperatorFactory opFactory = env.factory()
                    .operatorFactory()
                    .create(wiredOpCtx(env.trackedIo(), qrOk.queue()));
                assertEquals(0, page2Calls.get());

                SourceOperator op = opFactory.get(dummyDriverContext());
                assertTrue("get(DriverContext) must kick prefetch LIST", inPage2List.await(10, TimeUnit.SECONDS));
                assertEquals(1, page2Calls.get());
                assertTrue(qrOk.queue().isPrefetchInFlight());

                op.close();
                assertBusy(() -> assertTrue("operator close must abort parked prefetch LIST", page2Cancelled.get()));
                releasePage2List.countDown();
                assertBusy(() -> assertEquals(0, env.ioActive().get()));
                Releasables.close(qrOk.run(), qrOk.reservation());
                assertEquals(0L, qrOk.run().held());
                assertEquals(0L, breaker.getUsed());
            } finally {
                releasePage2List.countDown();
            }
        });
    }

    public void testSecondDriverGetDoesNotDuplicateParkedDirectRefillList() throws Exception {
        CountDownLatch inDirectRefill = new CountDownLatch(1), releaseDirectRefill = new CountDownLatch(1);
        AtomicInteger page2Calls = new AtomicInteger();
        StorageProvider provider = parkedListProvider(new ListingWalkHarness(csvFiles(4), 2), (dir, token) -> token != null, () -> {
            int call = page2Calls.incrementAndGet();
            if (call == 1) {
                throw new IOException("transient prefetch failure");
            }
            if (call == 2) {
                inDirectRefill.countDown();
                awaitQuietly(releaseDirectRefill);
            }
        });
        ObservingBreaker breaker = new ObservingBreaker();
        withWiredPagedEnv(4, provider, env -> {
            QueuedRun qr = openQueuedRun(env.fsp(), breaker, n -> n, 1);
            try {
                long page1Used = breaker.getUsed();
                long page1Peak = breaker.peakUsed();
                assertThat(page1Used, org.hamcrest.Matchers.greaterThan(0L));
                // Headroom for page 1 (phase 2) + one copy of page 2 (listing + phase 2); a duplicate LIST exceeds this.
                long singleCopyCap = page1Used + page1Peak;
                breaker.setCap(singleCopyCap);

                SourceOperator.SourceOperatorFactory opFactory = env.factory()
                    .operatorFactory()
                    .create(wiredOpCtx(env.trackedIo(), qr.queue()));
                SourceOperator op1 = opFactory.get(dummyDriverContext());
                assertTrue("first driver must fail prefetch and park in direct refill LIST", inDirectRefill.await(10, TimeUnit.SECONDS));
                assertEquals(2, page2Calls.get());

                SourceOperator op2 = opFactory.get(dummyDriverContext());
                assertEquals(
                    "second driver get() must not start duplicate LIST while direct refill owns continuation",
                    2,
                    page2Calls.get()
                );
                assertFalse("prefetch slot must stay empty while direct refill owns continuation", qr.queue().isPrefetchInFlight());

                releaseDirectRefill.countDown();
                assertBusy(() -> assertEquals(4, qr.queue().totalSlices()));
                Releasables.close(op1, op2);
                assertBusy(() -> assertEquals(0, env.ioActive().get()));
                Releasables.close(qr.run(), qr.reservation());
                assertEquals(0L, qr.run().held());
                assertEquals(0L, breaker.getUsed());
                assertEquals(0L, breaker.getTrippedCount());
                assertThat(breaker.peakUsed(), org.hamcrest.Matchers.lessThanOrEqualTo(singleCopyCap));
                assertEquals(2, page2Calls.get());
            } finally {
                releaseDirectRefill.countDown();
            }
        });
    }

    private record FaultEnv(
        List<StorageEntry> files,
        ListingWalkHarness harness,
        ExternalSourceCacheService cache,
        FileSplitProvider fsp,
        SplitDiscoveryContext ctx,
        AtomicReference<IOException> nextIo,
        AtomicReference<RuntimeException> nextRt,
        AtomicBoolean returnNull
    ) {}

    @FunctionalInterface
    private interface FaultTestBody {
        void run(FaultEnv env) throws Exception;
    }

    private void withFaultEnv(FaultTestBody body) throws Exception {
        List<StorageEntry> files = csvFiles(6);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        AtomicReference<IOException> nextIo = new AtomicReference<>();
        AtomicReference<RuntimeException> nextRt = new AtomicReference<>();
        AtomicBoolean returnNull = new AtomicBoolean();
        StorageProvider provider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return harness;
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (token != null) {
                    if (returnNull.get()) {
                        return null;
                    }
                    IOException ioErr = nextIo.getAndSet(null);
                    if (ioErr != null) {
                        throw ioErr;
                    }
                    RuntimeException rtErr = nextRt.getAndSet(null);
                    if (rtErr != null) {
                        throw rtErr;
                    }
                }
                return harness.listObjectsPage(dir, namePrefix, recursive, token);
            }

            @Override
            public void close() {}
        };
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
            body.run(new FaultEnv(files, harness, cache, cachedProvider(reg, cache), pagedContext(), nextIo, nextRt, returnNull));
        }
    }

    public void testContinuationTokenRejectionScopedWithGenAndTokenAndNullResume() throws Exception {
        withFaultEnv(env -> {
            ListingCacheKey prefixKey = defaultPrefixKey();
            ListingCacheKey completeVariantKey = variantKey("hint=variant", Map.of("schema_resolution", "first_file_wins"));

            // (a) Typed continuation rejection and null resume response invalidate prefix + complete variant without restarting page 1.
            for (boolean nullResume : new boolean[] { false, true }) {
                env.cache().clearAll();
                env.fsp().discoverSplits(env.ctx());
                env.cache()
                    .publishListingIfAbsent(
                        completeVariantKey,
                        GlobExpander.fileListOf(env.files(), PATTERN),
                        env.cache().captureListingGeneration(completeVariantKey)
                    );
                SplitDiscoveryResult hit = env.fsp().discoverSplits(env.ctx());
                long pagesBefore = env.harness().listObjectPages();
                if (nullResume) {
                    env.returnNull().set(true);
                    expectThrows(IllegalStateException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(hit.resume())));
                    env.returnNull().set(false);
                } else {
                    env.nextIo().set(invalidToken("The continuation token provided is incorrect"));
                    expectThrows(RuntimeException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(hit.resume())));
                }
                assertNull("invalid/null resume must invalidate prefix", env.cache().getPrefixListingIfPresent(prefixKey));
                assertNull("invalid/null resume must invalidate complete variant", env.cache().getListingIfPresent(completeVariantKey));
                assertEquals("failed query must not restart from page 1", pagesBefore, env.harness().listObjectPages());

                assertWalksAllUnique(env.fsp(), env.ctx(), 6);
            }

            // (b) Late old token failure after invalidation + fresh prefix publish must NOT wipe the fresh prefix.
            env.cache().clearAll();
            SplitDiscoveryResult oldWalk = env.fsp().discoverSplits(env.ctx());
            env.cache().invalidateListingsAt(StoragePath.of(PATTERN), "");
            SplitDiscoveryResult freshWalk = env.fsp().discoverSplits(env.ctx());
            assertNotNull(env.cache().getPrefixListingIfPresent(prefixKey));
            env.nextIo().set(invalidToken("stale"));
            expectThrows(RuntimeException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(oldWalk.resume())));
            assertNotNull("late old token failure must NOT wipe fresh prefix", env.cache().getPrefixListingIfPresent(prefixKey));
            assertEquals(freshWalk.resume().token(), env.cache().getPrefixListingIfPresent(prefixKey).nextToken());

            // (c) supportsDurableContinuation == false skips prefix caching.
            env.cache().clearAll();
            env.harness().setSupportsDurableContinuation(false);
            env.fsp().discoverSplits(env.ctx());
            assertNull(env.cache().getPrefixListingIfPresent(prefixKey));
        });
    }

    public void testDisabledCacheWalkDoesNotAdoptFreshGenerationOrAppendOnReenable() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(6), 2);
        withCachedEnv(CACHE_SETTINGS, harness, (cache, reg, fsp) -> {
            SplitDiscoveryContext ctx = pagedContext();
            cache.setEnabled(false);
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            assertNotNull(p1.resume());
            assertEquals(-1L, p1.resume().prefixChainId());

            cache.setEnabled(true);
            ListingCacheKey key = defaultPrefixKey();
            long freshGen = cache.captureListingGeneration(key);
            assertTrue(cache.publishPrefixListingIfLonger(key, csvFiles(2), "2", 2, freshGen) > 0);

            SplitDiscoveryResult p2 = fsp.discoverSplits(ctx.withResume(p1.resume()));
            assertEquals(2, p2.splits().size());
            assertNotNull(p2.resume());
            assertEquals("no-chainId walk must preserve -1L across live continuations", -1L, p2.resume().prefixChainId());
            assertEquals(
                "no-chainId walk resumed after cache re-enable must not append onto fresh prefix",
                2,
                cache.getPrefixListingIfPresent(key).entries().size()
            );
        });
    }

    public void testPrefixHitContinuesLiveExtendsChainAndThirdQueryPaysZero() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(8), 2);
        withCachedEnv(Settings.EMPTY, harness, (cache, reg, fsp) -> {
            SplitDiscoveryContext ctx = pagedContext();
            SplitDiscoveryResult q1 = fsp.discoverSplits(ctx);
            assertEquals(1, harness.listObjectPages());
            assertEquals(2, q1.splits().size());

            ListingCacheKey key = defaultPrefixKey();
            var storedPrefix = cache.getPrefixListingIfPresent(key);
            assertNotNull(storedPrefix);
            assertTrue(storedPrefix.chainId() > 0);
            assertEquals("cold page 1 must carry minted chainId on nextResume", storedPrefix.chainId(), q1.resume().prefixChainId());

            // Cold multi-page walk extends its own prefix past page 1.
            SplitDiscoveryResult q1p2 = fsp.discoverSplits(ctx.withResume(q1.resume()));
            assertEquals(2, harness.listObjectPages());
            assertEquals("4", q1p2.resume().token());
            assertEquals(4, cache.getPrefixListingIfPresent(key).entries().size());
            assertEquals(storedPrefix.chainId(), cache.getPrefixListingIfPresent(key).chainId());

            // Warm hit picks up chainId without locking and extends to page 3; Q3 pays 0 LISTs.
            SplitDiscoveryResult q2p1 = fsp.discoverSplits(ctx);
            assertEquals("Q2 page 1 must hit extended prefix cache", 2, harness.listObjectPages());
            assertEquals(4, q2p1.splits().size());
            assertEquals(
                "warm hit must take chainId from PrefixListingEntry without locking",
                storedPrefix.chainId(),
                q2p1.resume().prefixChainId()
            );
            SplitDiscoveryResult q2p2 = fsp.discoverSplits(ctx.withResume(q2p1.resume()));
            assertEquals("Q2 page 2 lists live and extends prefix", 3, harness.listObjectPages());
            assertEquals("6", q2p2.resume().token());

            SplitDiscoveryResult q3 = fsp.discoverSplits(ctx);
            assertEquals("Q3 must pay 0 LISTs for extended prefix", 3, harness.listObjectPages());
            assertEquals(6, q3.splits().size());
            assertEquals("6", q3.resume().token());

            // Pre-invalidation walk cannot extend fresh prefix after invalidation.
            cache.invalidateListingsAt(StoragePath.of(PATTERN), "");
            SplitDiscoveryResult freshP1 = fsp.discoverSplits(ctx);
            assertEquals(2, freshP1.splits().size());
            assertTrue(freshP1.resume().prefixChainId() > storedPrefix.chainId());
            fsp.discoverSplits(ctx.withResume(q1.resume()));
            assertEquals(2, cache.getPrefixListingIfPresent(key).entries().size());
        });
    }

    public void testLargePrefixSlicesViaCachedListingPagerReleasesLeaseAndTransitionsToLive() throws Exception {
        List<StorageEntry> files = csvFiles(1505);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        Settings largeCacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "32mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        withCachedEnv(largeCacheSettings, harness, (cache, reg, fsp) -> {
            ListingCacheKey key = defaultPrefixKey();
            long gen = cache.captureListingGeneration(key);
            assertTrue(cache.publishPrefixListingIfLonger(key, files.subList(0, 1500), "1500", 1500, gen) > 0);
            AtomicLong held = new AtomicLong();
            SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(
                () -> false,
                cappedPageMemory(() -> Long.MAX_VALUE, held, new AtomicInteger())
            );
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            assertEquals(0, harness.listObjectPages());
            assertEquals(1000, p1.splits().size());
            assertNotNull(p1.resume().fanOut());
            assertTrue("snapshot lease must be charged while pager is open", held.get() > 0L);

            // Slice p2 detaches its backing list and retains its own lease after cache clear + pager close.
            PlainActionFuture<FileSplitProvider.ListedPage> sliceFuture = new PlainActionFuture<>();
            fsp.listListingPageAsync(ctx.withResume(p1.resume()), 0, Runnable::run, null, null, sliceFuture);
            FileSplitProvider.ListedPage p2Listed = sliceFuture.actionGet(10, TimeUnit.SECONDS);
            assertEquals(500, p2Listed.files().fileCount());

            Releasables.close(p1.planningReservation());
            cache.clearAll();
            p1.resume().fanOut().close();
            long p2SliceBytes = 500L * FileList.LISTING_BYTES_PER_ENTRY;
            assertEquals("snapshotLease must refund while p2 slice reservation remains charged", p2SliceBytes, held.get());
            assertTrue(
                "slice FileList must hold a detached copy, not a subList view",
                ListingWalkHarness.isDetachedCopyList(p2Listed.files())
            );

            SplitDiscoveryResult p2 = fsp.planListedPage(ctx.withResume(p1.resume()), p2Listed);
            assertEquals(0, harness.listObjectPages());
            assertEquals(500, p2.splits().size());
            assertNull(p2.resume().fanOut());
            assertEquals("1500", p2.resume().token());

            ExternalSliceQueue queue = new ExternalSliceQueue(p1.splits(), new ListingContinuation(ctx, p2.resume()));
            SplitDiscoveryContext p3Ctx = ctx.withResume(p2.resume());
            SplitDiscoveryResult p3 = fsp.planListedPage(p3Ctx, fsp.listListingPage(p3Ctx, 0));
            assertEquals(1, harness.listObjectPages());
            assertEquals(5, p3.splits().size());
            assertNull(p3.resume());

            Releasables.close(p2.planningReservation(), p3.planningReservation());
            queue.close();
            assertEquals("snapshot and page reservations must all be released", 0L, held.get());
        });
    }

    public void testMultiPagePrefixReleasesPagerAfterFinalCachedSliceSoLiveTailFits() throws Exception {
        int prefixCount = FileSplitProvider.SYNTHETIC_PAGE_SIZE + 200;
        int liveCount = 900;
        List<StorageEntry> files = csvFiles(prefixCount + liveCount);
        files.sort(Comparator.comparing(e -> e.path().toString()));
        ListingWalkHarness harness = new ListingWalkHarness(files, liveCount);
        Settings largeCacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "32mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(largeCacheSettings);
            StorageProviderRegistry reg = registry(harness)
        ) {
            FileSourceFactory factory = wiredFactory(reg, cache, largeCacheSettings);
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            ListingCacheKey key = defaultPrefixKey();
            long gen = cache.captureListingGeneration(key);
            assertTrue(
                cache.publishPrefixListingIfLonger(key, files.subList(0, prefixCount), Integer.toString(prefixCount), prefixCount, gen) > 0
            );
            long snapshotBytes = cache.getPrefixListingIfPresent(key).estimatedBytes();
            long liveListingBytes = (long) liveCount * FileList.LISTING_BYTES_PER_ENTRY;
            long livePhase2Bytes = (long) liveCount * Phase2Reservation.SHELL_BYTES;
            long livePageBytes = liveListingBytes + livePhase2Bytes;
            long capBytes = snapshotBytes + 100L * (FileList.LISTING_BYTES_PER_ENTRY + Phase2Reservation.SHELL_BYTES);
            assertTrue("cap must fit a live tail page alone", livePageBytes <= capBytes);
            assertTrue("cap must reject live tail page while snapshot stays pinned", snapshotBytes + livePageBytes > capBytes);

            // Arm 1: deterministic refill-only check — drain cached slices, verify breaker drops to 0 before live tail,
            // then refill the live page and verify usage is only the live page's share.
            AtomicLong held = new AtomicLong();
            AtomicInteger trips = new AtomicInteger();
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, cappedPageMemory(() -> capBytes, held, trips));
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            assertEquals(0, harness.listObjectPages());
            assertNotNull(p1.resume());
            assertNotNull(p1.resume().fanOut());
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation())
            );
            queue.setRefill(
                (cont, cancelled, listener) -> fsp.listListingPageAsync(
                    cont.refillContext(cancelled, cont.seed().listingMemory()),
                    FileSplitProvider.CUMULATIVE_DISCOVERED_CAP,
                    io,
                    null,
                    null,
                    ActionListener.wrap(listed -> io.execute(() -> {
                        try {
                            listener.onResponse(fsp.planListedPage(cont.refillContext(cancelled, cont.seed().listingMemory()), listed));
                        } catch (Exception e) {
                            Releasables.close(listed.listingReservation());
                            listener.onFailure(e);
                        }
                    }), listener::onFailure)
                )
            );
            List<String> paths = new ArrayList<>();
            try {
                int cachedDrained = 0;
                while (cachedDrained < prefixCount) {
                    ExternalSplit split = queue.nextSplit();
                    if (split == null) {
                        PlainActionFuture<Void> refill = new PlainActionFuture<>();
                        queue.refill(() -> false).addListener(refill);
                        refill.actionGet(10, TimeUnit.SECONDS);
                        split = queue.nextSplit();
                    }
                    assertNotNull(split);
                    paths.add(((FileSplit) split).path().toString());
                    cachedDrained++;
                }
                assertEquals("all cached slices must finish with 0 live LISTs", 0, harness.listObjectPages());
                assertEquals("breaker usage must drop to 0 after draining the cached prefix", 0L, held.get());

                PlainActionFuture<Void> liveRefill = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(liveRefill);
                liveRefill.actionGet(10, TimeUnit.SECONDS);
                assertEquals("live tail must issue 1 LIST", 1, harness.listObjectPages());
                assertEquals("breaker usage must drop to only the live page's share", livePhase2Bytes, held.get());
                ExternalSplit liveSplit;
                while ((liveSplit = queue.nextSplit()) != null) {
                    paths.add(((FileSplit) liveSplit).path().toString());
                }
                assertFalse(queue.needsRefill());
            } finally {
                queue.close();
            }
            assertEquals(0L, held.get());
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), paths);

            // Arm 2: wired LIMIT path (lowWater = 0, prefetch active); live tail prefetch + plan must fit after final cached slice.
            cache.invalidateListingsAt(StoragePath.of(PATTERN), "");
            assertTrue(
                cache.publishPrefixListingIfLonger(
                    key,
                    files.subList(0, prefixCount),
                    Integer.toString(prefixCount),
                    prefixCount,
                    cache.captureListingGeneration(key)
                ) > 0
            );
            AtomicLong wiredHeld = new AtomicLong();
            SplitDiscoveryContext wiredCtx = pagedContext().withLive(
                () -> false,
                cappedPageMemory(() -> capBytes, wiredHeld, new AtomicInteger())
            );
            SplitDiscoveryResult w1 = fsp.discoverSplits(wiredCtx);
            assertNotNull(w1.resume());
            ExternalSliceQueue wiredQueue = new ExternalSliceQueue(
                w1.splits(),
                new ListingContinuation(wiredCtx, w1.resume(), null, w1.planningReservation())
            );
            List<String> wiredPaths = new ArrayList<>();
            try {
                factory.operatorFactory().create(wiredOpCtx(io, wiredQueue));
                while (true) {
                    ExternalSplit s = wiredQueue.nextSplit();
                    if (s != null) {
                        wiredPaths.add(((FileSplit) s).path().toString());
                        continue;
                    }
                    ExternalSliceQueue.ListingState state = wiredQueue.listingState();
                    if (state.remaining() > 0) {
                        continue;
                    }
                    if (state.needsRefill() == false) {
                        break;
                    }
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    wiredQueue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                wiredQueue.close();
            }
            assertEquals("wired LIMIT arm must issue 1 live tail LIST", 2, harness.listObjectPages());
            assertEquals(0L, wiredHeld.get());
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), wiredPaths);

            // Arm 3: wired reducing path (lowWater = 1) with prefetch + planPage; live tail prefetch and plan must both fit.
            cache.invalidateListingsAt(StoragePath.of(PATTERN), "");
            assertTrue(
                cache.publishPrefixListingIfLonger(
                    key,
                    files.subList(0, prefixCount),
                    Integer.toString(prefixCount),
                    prefixCount,
                    cache.captureListingGeneration(key)
                ) > 0
            );
            AtomicLong reducingHeld = new AtomicLong();
            SplitDiscoveryContext reducingCtx = reducingPagedContext(PATTERN).withLive(
                () -> false,
                cappedPageMemory(() -> capBytes, reducingHeld, new AtomicInteger())
            );
            SplitDiscoveryResult r1 = fsp.discoverSplits(reducingCtx);
            assertNotNull(r1.resume());
            ExternalSliceQueue reducingQueue = new ExternalSliceQueue(
                r1.splits(),
                new ListingContinuation(reducingCtx, r1.resume(), null, r1.planningReservation()),
                1,
                0
            );
            List<String> reducingPaths = new ArrayList<>();
            try {
                factory.operatorFactory().create(wiredOpCtx(io, reducingQueue));
                while (true) {
                    ExternalSplit s = reducingQueue.nextSplit();
                    if (s != null) {
                        reducingPaths.add(((FileSplit) s).path().toString());
                        continue;
                    }
                    ExternalSliceQueue.ListingState state = reducingQueue.listingState();
                    if (state.remaining() > 0) {
                        continue;
                    }
                    if (state.needsRefill() == false) {
                        break;
                    }
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    reducingQueue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                reducingQueue.close();
            }
            assertEquals("wired reducing arm must issue 1 live tail LIST", 3, harness.listObjectPages());
            assertEquals(0L, reducingHeld.get());
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), reducingPaths);
        } finally {
            terminate(io);
        }
    }

    public void testMultiPagePrefixAtomicListingStateSurvivesMidPollAppend() throws Exception {
        int cachedPage2Count = 200;
        int prefixCount = FileSplitProvider.SYNTHETIC_PAGE_SIZE + cachedPage2Count;
        int liveCount = 900;
        List<StorageEntry> files = csvFiles(prefixCount + liveCount);
        files.sort(Comparator.comparing(e -> e.path().toString()));
        ListingWalkHarness harness = new ListingWalkHarness(files, liveCount);
        Settings largeCacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "32mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        CountDownLatch cachedPage2Started = new CountDownLatch(1);
        CountDownLatch allowCachedPage2Append = new CountDownLatch(1);
        CountDownLatch cachedPage2Appended = new CountDownLatch(1);
        AtomicInteger gatedRefillSplitCount = new AtomicInteger();
        AtomicReference<Exception> gatedRefillFailure = new AtomicReference<>();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(largeCacheSettings);
            StorageProviderRegistry reg = registry(harness)
        ) {
            try {
                FileSourceFactory factory = wiredFactory(reg, cache, largeCacheSettings);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                ListingCacheKey key = defaultPrefixKey();
                long gen = cache.captureListingGeneration(key);
                assertTrue(
                    cache.publishPrefixListingIfLonger(
                        key,
                        files.subList(0, prefixCount),
                        Integer.toString(prefixCount),
                        prefixCount,
                        gen
                    ) > 0
                );
                long snapshotBytes = cache.getPrefixListingIfPresent(key).estimatedBytes();
                long livePageBytes = (long) liveCount * (FileList.LISTING_BYTES_PER_ENTRY + Phase2Reservation.SHELL_BYTES);
                long capBytes = snapshotBytes + 100L * (FileList.LISTING_BYTES_PER_ENTRY + Phase2Reservation.SHELL_BYTES);
                assertTrue("cap must fit a live tail page alone", livePageBytes <= capBytes);
                assertTrue("cap must reject live tail page while snapshot stays pinned", snapshotBytes + livePageBytes > capBytes);

                AtomicLong held = new AtomicLong();
                SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(
                    () -> false,
                    cappedPageMemory(() -> capBytes, held, new AtomicInteger())
                );
                SplitDiscoveryResult r1 = fsp.discoverSplits(ctx);
                assertEquals(0, harness.listObjectPages());
                assertNotNull(r1.resume());
                ExternalSliceQueue queue = new ExternalSliceQueue(
                    r1.splits(),
                    new ListingContinuation(ctx, r1.resume(), null, r1.planningReservation()),
                    1,
                    0
                );
                AtomicInteger refillCalls = new AtomicInteger();
                queue.setRefill((cont, cancelled, listener) -> {
                    boolean gateThisAppend = refillCalls.incrementAndGet() == 1;
                    fsp.listListingPageAsync(
                        cont.refillContext(cancelled, cont.seed().listingMemory()),
                        FileSplitProvider.CUMULATIVE_DISCOVERED_CAP,
                        io,
                        null,
                        null,
                        ActionListener.wrap(listed -> {
                            try {
                                io.execute(() -> {
                                    SplitDiscoveryResult planned;
                                    try {
                                        planned = fsp.planListedPage(cont.refillContext(cancelled, cont.seed().listingMemory()), listed);
                                    } catch (Exception e) {
                                        Releasables.close(listed.listingReservation());
                                        if (gateThisAppend) {
                                            gatedRefillFailure.compareAndSet(null, e);
                                            cachedPage2Started.countDown();
                                            cachedPage2Appended.countDown();
                                        }
                                        listener.onFailure(e);
                                        return;
                                    }
                                    if (gateThisAppend) {
                                        gatedRefillSplitCount.set(planned.splits().size());
                                        cachedPage2Started.countDown();
                                        try {
                                            if (allowCachedPage2Append.await(10, TimeUnit.SECONDS) == false) {
                                                IllegalStateException timeout = new IllegalStateException(
                                                    "gate to release cached refill append never opened"
                                                );
                                                Releasables.close(planned.planningReservation());
                                                gatedRefillFailure.compareAndSet(null, timeout);
                                                listener.onFailure(timeout);
                                                return;
                                            }
                                            listener.onResponse(planned);
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            Releasables.close(planned.planningReservation());
                                            gatedRefillFailure.compareAndSet(null, e);
                                            listener.onFailure(e);
                                        } finally {
                                            cachedPage2Appended.countDown();
                                        }
                                    } else {
                                        listener.onResponse(planned);
                                    }
                                });
                            } catch (Exception submitEx) {
                                Releasables.close(listed.listingReservation());
                                if (gateThisAppend) {
                                    gatedRefillFailure.compareAndSet(null, submitEx);
                                    cachedPage2Started.countDown();
                                    cachedPage2Appended.countDown();
                                }
                                listener.onFailure(submitEx);
                            }
                        }, e -> {
                            if (gateThisAppend) {
                                gatedRefillFailure.compareAndSet(null, e);
                                cachedPage2Started.countDown();
                                cachedPage2Appended.countDown();
                            }
                            listener.onFailure(e);
                        })
                    );
                });
                List<String> paths = new ArrayList<>();
                boolean verifiedMidPollAppend = false;
                try {
                    while (true) {
                        ExternalSplit s = queue.nextSplit();
                        if (s != null) {
                            paths.add(((FileSplit) s).path().toString());
                            continue;
                        }
                        if (verifiedMidPollAppend == false) {
                            // Force the first cached refill append strictly between nextSplit() == null and the EOF check.
                            assertTrue("low-water refill for cached slice never started", cachedPage2Started.await(10, TimeUnit.SECONDS));
                            allowCachedPage2Append.countDown();
                            assertTrue("cached slice append never delivered", cachedPage2Appended.await(10, TimeUnit.SECONDS));
                            assertNull("gated cached refill must succeed before EOF check", gatedRefillFailure.get());
                            int appendedCount = gatedRefillSplitCount.get();
                            assertTrue("gated cached refill must append splits", appendedCount > 0);
                            assertEquals("gated refill must stay cached with 0 live LISTs", 0, harness.listObjectPages());
                            assertFalse("separate needsRefill() must be false while splits sit in pending", queue.needsRefill());
                            ExternalSliceQueue.ListingState midState = queue.listingState();
                            assertEquals("gated cached splits must sit in pending", appendedCount, midState.remaining());
                            assertFalse(midState.needsRefill());
                            verifiedMidPollAppend = true;
                        }
                        ExternalSliceQueue.ListingState state = queue.listingState();
                        if (state.remaining() > 0) {
                            continue;
                        }
                        if (state.needsRefill() == false) {
                            break;
                        }
                        PlainActionFuture<Void> refill = new PlainActionFuture<>();
                        queue.refill(() -> false).addListener(refill);
                        refill.actionGet(10, TimeUnit.SECONDS);
                    }
                } finally {
                    allowCachedPage2Append.countDown();
                    queue.close();
                }
                assertTrue("mid-poll append boundary must have been exercised", verifiedMidPollAppend);
                assertEquals("must issue exactly 1 live tail LIST after cached prefix", 1, harness.listObjectPages());
                assertEquals(0L, held.get());
                assertEquals(files.stream().map(e -> e.path().toString()).toList(), paths);
            } finally {
                allowCachedPage2Append.countDown();
                terminate(io);
            }
        }
    }

    public void testFastConsumerJoinsInFlightPrefetchAfterPrefixWithoutSecondList() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(6), 2);
        withCachedEnv(Settings.EMPTY, harness, (cache, reg, fsp) -> {
            SplitDiscoveryContext ctx = pagedContext();
            fsp.discoverSplits(ctx);
            assertEquals(1, harness.listObjectPages());

            SplitDiscoveryResult hit = fsp.discoverSplits(ctx);
            assertEquals("page 1 hit must pay 0 LISTs", 1, harness.listObjectPages());
            ExternalSliceQueue queue = new ExternalSliceQueue(hit.splits(), new ListingContinuation(ctx, hit.resume()), 1, 0);
            CountDownLatch prefetchParked = new CountDownLatch(1), releasePrefetch = new CountDownLatch(1);
            queue.setRefill(
                (cont, c, l) -> ActionListener.run(
                    l,
                    out -> out.onResponse(fsp.planListedPage(cont.refillContext(c, null), fsp.listListingPage(cont.refillContext(c, null))))
                )
            );
            AtomicReference<Thread> prefetchThread = new AtomicReference<>();
            queue.setPrefetch((cont, abortBeforeList, l) -> {
                Thread t = new Thread(() -> {
                    try {
                        var page = fsp.listListingPage(cont.refillContext(abortBeforeList, null)).toPrefetch(cont.resume());
                        prefetchParked.countDown();
                        awaitQuietly(releasePrefetch);
                        l.onResponse(page);
                    } catch (Exception e) {
                        prefetchParked.countDown();
                        l.onFailure(e);
                    }
                });
                prefetchThread.set(t);
                t.start();
            });
            queue.setPlanPage((p, cont, c, l) -> fsp.planListedPageAsync(cont.refillContext(c, null), p, Runnable::run, l));
            assertNotNull(queue.nextSplit());
            assertTrue(queue.refill(() -> false).isDone());
            assertTrue(prefetchParked.await(10, TimeUnit.SECONDS));
            assertEquals("1 refill + 1 prefetch LIST", 3, harness.listObjectPages());

            while (queue.nextSplit() != null) {
            }
            var joinFuture = queue.refill(() -> false);
            assertFalse(joinFuture.isDone());
            releasePrefetch.countDown();
            prefetchThread.get().join(10_000);
            assertBusy(() -> assertTrue(joinFuture.isDone()));
            assertEquals("joining in-flight prefetch must not issue another LIST", 3, harness.listObjectPages());
        });
    }

    public void testUnrelatedDatasetInvalidationInSamePartitionDoesNotStrandRejectedPrefixToken() throws Exception {
        withFaultEnv(env -> {
            ListingCacheKey keyA = defaultPrefixKey();
            String patternB = null;
            for (int i = 0; i < 10_000; i++) {
                String cand = "s3://bucket/unrelated-" + i + "/*.csv";
                long before = env.cache().captureListingGeneration(keyA);
                env.cache().invalidateListingsAt(StoragePath.of(cand), "");
                if (env.cache().captureListingGeneration(keyA) != before) {
                    patternB = cand;
                    break;
                }
            }
            assertNotNull(patternB);

            // Arm 1: B invalidated in same partition -> A's token rejection must still invalidate A's prefix.
            env.fsp().discoverSplits(env.ctx());
            assertNotNull(env.cache().getPrefixListingIfPresent(keyA));
            env.cache().invalidateListingsAt(StoragePath.of(patternB), "");
            SplitDiscoveryResult warmHit = env.fsp().discoverSplits(env.ctx());
            assertEquals(1, env.harness().listObjectPages());
            env.nextIo().set(invalidToken("The continuation token provided is incorrect"));
            expectThrows(RuntimeException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(warmHit.resume())));
            assertNull("unrelated dataset B invalidation must not strand A's rejected prefix", env.cache().getPrefixListingIfPresent(keyA));

            assertWalksAllUnique(env.fsp(), env.ctx(), 6);

            // Arm 2: B invalidated in same partition -> A's warm live tail must still extend A's prefix.
            env.cache().clearAll();
            long pagesBefore = env.harness().listObjectPages();
            env.fsp().discoverSplits(env.ctx());
            assertEquals(2, env.cache().getPrefixListingIfPresent(keyA).entries().size());
            env.cache().invalidateListingsAt(StoragePath.of(patternB), "");
            SplitDiscoveryResult warmHit2 = env.fsp().discoverSplits(env.ctx());
            assertEquals(pagesBefore + 1, env.harness().listObjectPages());
            env.fsp().discoverSplits(env.ctx().withResume(warmHit2.resume()));
            assertEquals(
                "unrelated dataset B invalidation must not block A's live tail extension",
                4,
                env.cache().getPrefixListingIfPresent(keyA).entries().size()
            );
        });
    }

    public void testTokenRejectionIgnoresGenericErrorsAndCancelledNullResume() throws Exception {
        withFaultEnv(env -> {
            ListingCacheKey prefixKey = defaultPrefixKey();
            ListingCacheKey completeVariantKey = variantKey("hint=variant", Map.of("schema_resolution", "first_file_wins"));
            SplitDiscoveryResult p1 = env.fsp().discoverSplits(env.ctx());
            assertNotNull(env.cache().getPrefixListingIfPresent(prefixKey));
            env.cache()
                .publishListingIfAbsent(
                    completeVariantKey,
                    GlobExpander.fileListOf(env.files(), PATTERN),
                    env.cache().captureListingGeneration(completeVariantKey)
                );
            AtomicReference<ActionListener<FileList>> parkedFlight = new AtomicReference<>();
            ListingCacheKey flightKey = variantKey("flight", Map.of());
            env.cache().getOrComputeListingAsync(flightKey, parkedFlight::set, new PlainActionFuture<>());

            // (a) Transient, auth, generic client/HTTP 400, and nested IAE preserve prefix, complete variant, and active flight.
            List<Exception> nonRejections = List.of(
                new IOException("transient connection reset"),
                new ExternalCredentialsExpiredException(StoragePath.of(PATTERN), "HTTP 401", "refresh"),
                new ExternalClientException(ExternalException.Condition.ACCESS_DENIED, StoragePath.of(PATTERN), "HTTP 403", ""),
                new ExternalClientException(
                    ExternalException.Condition.LISTING_FAILED,
                    StoragePath.of(PATTERN),
                    "generic listing fail",
                    ""
                ),
                new IOException("Failed to list objects in the configured path: HTTP 400 InvalidRequest"),
                new IOException("Failed to list objects in the configured path: HTTP 400 InvalidArgument"),
                new IOException("wrapped", new IllegalArgumentException("bad arg"))
            );
            for (Exception nonRejection : nonRejections) {
                if (nonRejection instanceof IOException ioe) {
                    env.nextIo().set(ioe);
                } else {
                    env.nextRt().set((RuntimeException) nonRejection);
                }
                expectThrows(RuntimeException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(p1.resume())));
                assertNotNull("non-rejection must preserve prefix: " + nonRejection, env.cache().getPrefixListingIfPresent(prefixKey));
                assertNotNull(
                    "non-rejection must preserve complete variant: " + nonRejection,
                    env.cache().getListingIfPresent(completeVariantKey)
                );
            }
            parkedFlight.get().onResponse(GlobExpander.fileListOf(env.files(), PATTERN));
            assertNotNull("active flight must complete into listingStore", env.cache().getListingIfPresent(flightKey));

            // (b) Cancelled null resume response preserves both stores.
            env.returnNull().set(true);
            SplitDiscoveryContext cancelledResumeCtx = pagedContext().withLive(() -> true, PlanningMemory.NONE).withResume(p1.resume());
            expectThrows(IllegalStateException.class, () -> env.fsp().discoverSplits(cancelledResumeCtx));
            assertNotNull("cancelled null resume must preserve prefix", env.cache().getPrefixListingIfPresent(prefixKey));
            assertNotNull("cancelled null resume must preserve complete variant", env.cache().getListingIfPresent(completeVariantKey));
        });
    }

    private static ListingCacheKey defaultPrefixKey() {
        return DatasetListingService.listingCacheKey(PATTERN, StoragePath.of(PATTERN), "", "", null, FFW, ListingExtents.UNBOUNDED, null);
    }

    private static ListingCacheKey variantKey(String hint, Map<String, Object> config) {
        return ListingCacheKey.build("s3", "bucket", "/logs/*.csv", "", "", config, hint);
    }

    private static SourceOperatorContext wiredOpCtx(Executor io, ExternalSliceQueue queue) {
        return SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of(PATTERN))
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

    @FunctionalInterface
    private interface CachedBody {
        void run(ExternalSourceCacheService cache, StorageProviderRegistry reg, FileSplitProvider fsp) throws Exception;
    }

    private static void withCachedEnv(Settings settings, ListingWalkHarness harness, CachedBody body) throws Exception {
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings); StorageProviderRegistry reg = registry(harness)) {
            body.run(cache, reg, cachedProvider(reg, cache));
        }
    }

    private static FileSourceFactory wiredFactory(StorageProviderRegistry reg, ExternalSourceCacheService cache) {
        return wiredFactory(reg, cache, CACHE_SETTINGS);
    }

    private static FileSourceFactory wiredFactory(StorageProviderRegistry reg, ExternalSourceCacheService cache, Settings settings) {
        DatasetListingService ls = new DatasetListingService(settings, cache, null, null, null);
        return new FileSourceFactory(
            reg,
            csvFormats(),
            new DecompressionCodecRegistry(),
            settings,
            null,
            LocalFileAccess.UNRESTRICTED,
            ExternalSourceMetrics.NOOP,
            ls
        );
    }

    private static InvalidListingContinuationException invalidToken(String msg) {
        return new InvalidListingContinuationException("rejected token", new IOException(msg));
    }

    private static void assertWalksAllUnique(FileSplitProvider fsp, SplitDiscoveryContext ctx, int expected) {
        List<String> paths = new ArrayList<>();
        SplitDiscoveryResult r = fsp.discoverSplits(ctx);
        collectPaths(r, paths);
        while (r.resume() != null) {
            r = fsp.discoverSplits(ctx.withResume(r.resume()));
            collectPaths(r, paths);
        }
        assertEquals(expected, paths.size());
        assertEquals(expected, Set.copyOf(paths).size());
    }

    public void testTerminalFirstPageAndMultiPageEofPromoteCompactedListing() throws Exception {
        // 1. Terminal first page (page size 5 > 3 files): promotes compacted FileList, repeat pays 0 LISTs.
        List<StorageEntry> files3 = csvFiles(3);
        ListingWalkHarness termHarness = new ListingWalkHarness(files3, 5);
        withCachedEnv(CACHE_SETTINGS, termHarness, (cache, reg, fsp) -> {
            ListingCacheKey key = defaultPrefixKey();
            SplitDiscoveryResult p1 = fsp.discoverSplits(pagedContext());
            assertNull(p1.resume());
            assertEquals(3, p1.splits().size());
            assertEquals(1, termHarness.listObjectPages());

            FileList promoted = cache.getListingIfPresent(key);
            assertNotNull("terminal page 1 must promote to listingStore", promoted);
            assertNull("terminal page 1 must leave prefixListingStore empty", cache.getPrefixListingIfPresent(key));
            FileList eager = GlobExpander.expandAndCompact(
                PATTERN,
                new ListingWalkHarness(files3, 5),
                List.of(),
                FFW,
                StoragePath.of(PATTERN),
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE
            );
            assertEquals(eager.fileCount(), promoted.fileCount());
            assertEquals(eager.originalPattern(), promoted.originalPattern());
            assertEquals(eager.partitionMetadata(), promoted.partitionMetadata());
            assertEquals(eager.listingWarnings(), promoted.listingWarnings());
            for (int i = 0; i < eager.fileCount(); i++) {
                assertEquals(eager.path(i), promoted.path(i));
                assertEquals(eager.size(i), promoted.size(i));
            }

            long pagesBefore = termHarness.listObjectPages();
            SplitDiscoveryResult repeat = fsp.discoverSplits(pagedContext());
            assertNull(repeat.resume());
            assertEquals(3, repeat.splits().size());
            assertEquals("repeat after terminal page-1 promotion must pay 0 LISTs", pagesBefore, termHarness.listObjectPages());
        });

        // 2. Multi-page drain with non-matching trailing entries (G4: empty tail page promotes when total kept > 0).
        List<StorageEntry> mixedFiles = new ArrayList<>(csvFiles(4));
        mixedFiles.add(entry("s3://bucket/logs/_SUCCESS"));
        mixedFiles.add(entry("s3://bucket/logs/README.txt"));
        ListingWalkHarness multiHarness = new ListingWalkHarness(mixedFiles, 2);
        withCachedEnv(CACHE_SETTINGS, multiHarness, (cache, reg, fsp) -> {
            ListingCacheKey key = defaultPrefixKey();
            SplitDiscoveryContext ctx = pagedContext();
            List<String> drained = new ArrayList<>();
            SplitDiscoveryResult r = fsp.discoverSplits(ctx);
            collectPaths(r, drained);
            Releasables.close(r.planningReservation());
            while (r.resume() != null) {
                r = fsp.discoverSplits(ctx.withResume(r.resume()));
                collectPaths(r, drained);
                Releasables.close(r.planningReservation());
            }
            assertEquals(4, drained.size());
            assertEquals(3, multiHarness.listObjectPages());

            FileList promoted = cache.getListingIfPresent(key);
            assertNotNull("multi-page EOF with empty tail page must promote when total kept > 0", promoted);
            assertNull("multi-page promotion must invalidate prefixListingStore", cache.getPrefixListingIfPresent(key));
            FileList eager = GlobExpander.expandAndCompact(
                PATTERN,
                new ListingWalkHarness(mixedFiles, 2),
                List.of(),
                FFW,
                StoragePath.of(PATTERN),
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE
            );
            assertEquals(eager.fileCount(), promoted.fileCount());
            for (int i = 0; i < eager.fileCount(); i++) {
                assertEquals(eager.path(i), promoted.path(i));
            }

            long pagesBefore = multiHarness.listObjectPages();
            List<String> repeatPaths = new ArrayList<>();
            SplitDiscoveryResult rep = fsp.discoverSplits(ctx);
            collectPaths(rep, repeatPaths);
            Releasables.close(rep.planningReservation());
            while (rep.resume() != null) {
                rep = fsp.discoverSplits(ctx.withResume(rep.resume()));
                collectPaths(rep, repeatPaths);
                Releasables.close(rep.planningReservation());
            }
            assertEquals(drained, repeatPaths);
            assertEquals("repeat after multi-page EOF must pay 0 LISTs", pagesBefore, multiHarness.listObjectPages());
        });

        // 3. G2: non-default file_order and partition-pruning hints must not promote, while pure _file.*
        // hints on flat globs promote on EOF (matching eager listing cache keys) so repeats pay 0 LISTs.
        ListingWalkHarness narrowHarness = new ListingWalkHarness(csvFiles(2), 5);
        withCachedEnv(CACHE_SETTINGS, narrowHarness, (cache, reg, fsp) -> {
            Map<String, Object> orderedCfg = Map.of("schema_resolution", "first_file_wins", "file_sort_by", "mtime", "file_order", "desc");
            SplitDiscoveryContext orderedCtx = new SplitDiscoveryContext(
                metadata(),
                FileList.EMPTY,
                orderedCfg,
                PartitionMetadata.EMPTY,
                List.of()
            ).withPagedListing(true);
            SplitDiscoveryResult orderedRes = fsp.discoverSplits(orderedCtx);
            assertNull(orderedRes.resume());
            ListingCacheKey orderedKey = DatasetListingService.listingCacheKey(
                PATTERN,
                StoragePath.of(PATTERN),
                "",
                "",
                null,
                orderedCfg,
                ListingExtents.UNBOUNDED,
                null
            );
            assertNull("non-default file_order must not promote", cache.getListingIfPresent(orderedKey));

            // Partition-pruning hint must never promote even if listed via listListingPage.
            String hivePattern = "s3://bucket/logs/" + "*/*.csv";
            List<StorageEntry> hiveFiles = List.of(entry("s3://bucket/logs/year=2024/a.csv"), entry("s3://bucket/logs/year=2025/b.csv"));
            ListingWalkHarness hiveHarness = new ListingWalkHarness(hiveFiles, 5);
            withCachedEnv(CACHE_SETTINGS, hiveHarness, (hiveCache, hiveReg, hiveFsp) -> {
                Expression yearEq = new Equals(
                    Source.EMPTY,
                    new FieldAttribute(
                        Source.EMPTY,
                        "year",
                        new EsField("year", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    ),
                    new Literal(Source.EMPTY, new BytesRef("2024"), DataType.KEYWORD)
                );
                PartitionMetadata yearPart = new PartitionMetadata(Map.of("year", DataType.KEYWORD), Map.of());
                SplitDiscoveryContext hiveHintedCtx = new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "file", hivePattern),
                    FileList.EMPTY,
                    Map.of(),
                    FFW,
                    yearPart,
                    List.of(yearEq),
                    ExternalSchema.EMPTY,
                    Set.of()
                ).withPagedListing(true);
                FileSplitProvider.ListedPage hiveListed = hiveFsp.listListingPage(hiveHintedCtx);
                try {
                    SplitDiscoveryResult hiveRes = hiveFsp.planListedPage(hiveHintedCtx, hiveListed);
                    assertNull(hiveRes.resume());
                    Releasables.close(hiveRes.planningReservation());
                } finally {
                    Releasables.close(hiveListed.listingReservation());
                }
                assertNotNull(hiveListed.prefixKey());
                assertNull("G2: partition-pruning hint must not promote", hiveCache.getListingIfPresent(hiveListed.prefixKey()));
            });

            // Pure _file.* hint on a flat glob promotes on terminal page 1; repeat switches to eager cache hit.
            Expression fileNameEq = new Equals(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "_file.name",
                    new EsField("_file.name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, new BytesRef("part-0.csv"), DataType.KEYWORD)
            );
            FileList truncated = GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/part-0.csv")), PATTERN);
            SplitDiscoveryContext hintedCtx = new SplitDiscoveryContext(
                metadata(),
                truncated,
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(fileNameEq),
                ExternalSchema.EMPTY,
                Set.of("_file.name")
            ).withPagedListing(true);
            FileSplitProvider.ListedPage listed = fsp.listListingPage(hintedCtx);
            try {
                SplitDiscoveryResult hintedRes = fsp.planListedPage(hintedCtx, listed);
                assertNull(hintedRes.resume());
                assertEquals(1, hintedRes.splits().size());
                Releasables.close(hintedRes.planningReservation());
            } finally {
                Releasables.close(listed.listingReservation());
            }
            assertNotNull(listed.prefixKey());
            FileList promotedHinted = cache.getListingIfPresent(listed.prefixKey());
            assertNotNull("pure _file.* hinted terminal page must promote", promotedHinted);
            assertEquals(1, promotedHinted.fileCount());
            assertTrue("warm hinted listing must trigger cached eager fallback", fsp.hasCachedUnboundedListing(hintedCtx));
            int pagesBeforeHintedRepeat = narrowHarness.listObjectPages();
            SplitDiscoveryResult repeatHinted = fsp.discoverSplits(hintedCtx);
            assertNull(repeatHinted.resume());
            assertEquals(1, repeatHinted.splits().size());
            assertEquals(pagesBeforeHintedRepeat, narrowHarness.listObjectPages());
        });

        // 3b. Pure _file.* hint multi-page full drain promotes on EOF so repeat pays 0 LISTs.
        ListingWalkHarness hintedDrainHarness = new ListingWalkHarness(csvFiles(5), 2);
        withCachedEnv(CACHE_SETTINGS, hintedDrainHarness, (cache, reg, fsp) -> {
            Expression fileNameEq = new Equals(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "_file.name",
                    new EsField("_file.name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, new BytesRef("part-4.csv"), DataType.KEYWORD)
            );
            FileList truncated = GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/part-0.csv")), PATTERN);
            SplitDiscoveryContext hintedCtx = new SplitDiscoveryContext(
                metadata(),
                truncated,
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(fileNameEq),
                ExternalSchema.EMPTY,
                Set.of("_file.name")
            ).withPagedListing(true);
            assertWalksAllUnique(fsp, hintedCtx, 1);
            assertEquals(3, hintedDrainHarness.listObjectPages());
            assertTrue(fsp.hasCachedUnboundedListing(hintedCtx));
            SplitDiscoveryResult repeat = fsp.discoverSplits(hintedCtx);
            assertNull(repeat.resume());
            assertEquals(1, repeat.splits().size());
            assertEquals("repeat after hinted multi-page EOF must pay 0 LISTs", 3, hintedDrainHarness.listObjectPages());
        });

        // 4. G3: streamed reducer draining > max_discovered_files across pages must not promote.
        Settings cappedSettings = Settings.builder().put(CACHE_SETTINGS).put("esql.external.max_discovered_files", 3).build();
        ListingWalkHarness capHarness = new ListingWalkHarness(csvFiles(5), 2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(cappedSettings);
            StorageProviderRegistry reg = registry(capHarness)
        ) {
            DatasetListingService ls = new DatasetListingService(cappedSettings, cache, null, null, null);
            FileSplitProvider fsp = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                reg,
                null,
                cappedSettings,
                null,
                ls,
                null,
                null
            );
            SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(() -> false, PlanningMemory.NONE);
            SplitDiscoveryResult r = fsp.discoverSplits(ctx);
            Releasables.close(r.planningReservation());
            while (r.resume() != null) {
                // Streamed reducer passes residentUnclaimed = 0 so per-page checks succeed while cumulative total reaches 5 > 3.
                FileSplitProvider.ListedPage page = fsp.listListingPage(ctx.withResume(r.resume()), 0);
                try {
                    r = fsp.planListedPage(ctx.withResume(r.resume()), page);
                    Releasables.close(r.planningReservation());
                } finally {
                    Releasables.close(page.listingReservation());
                }
            }
            assertNull("G3: over-cap streamed drain (5 > 3) must not promote", cache.getListingIfPresent(defaultPrefixKey()));
        }
    }

    /**
     * Latched interleavings and failure pins: page-1 invalidation during LIST, multi-page stale Q-old vs
     * fresh chainId=2, and terminal-page cancellation / OBJECT_CHANGED must not promote.
     */
    public void testStalePage1AndMultiPageCancelledAndObjectChangedEofNeverPromote() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            // Arm 1 (Contrarian): terminal page-1 invalidation between startGen capture and publish.
            CountDownLatch inPage1 = new CountDownLatch(1), releasePage1 = new CountDownLatch(1);
            StorageProvider p1Parked = parkedListProvider(new ListingWalkHarness(csvFiles(2), 5), (dir, tok) -> tok == null, () -> {
                inPage1.countDown();
                awaitQuietly(releasePage1);
            });
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
            ) {
                reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> p1Parked));
                FileSplitProvider fsp = cachedProvider(reg, cache);
                PlainActionFuture<SplitDiscoveryResult> fut = new PlainActionFuture<>();
                fsp.discoverSplitsAsync(pagedContext(), io, fut);
                assertTrue(inPage1.await(10, TimeUnit.SECONDS));
                cache.invalidateListingsAt(StoragePath.of(PATTERN), "");
                releasePage1.countDown();
                SplitDiscoveryResult res = fut.actionGet(10, TimeUnit.SECONDS);
                assertNull(res.resume());
                assertEquals(2, res.splits().size());
                assertNull("invalidated page-1 EOF must not promote", cache.getListingIfPresent(defaultPrefixKey()));
            } finally {
                releasePage1.countDown();
            }

            // Arm 2: Q-old parked on terminal page 2 while dataset invalidates and Q-new installs fresh prefix (chainId=2).
            CountDownLatch inPage2 = new CountDownLatch(1), releasePage2 = new CountDownLatch(1);
            AtomicBoolean parkNextToken = new AtomicBoolean(false);
            StorageProvider p2Parked = parkedListProvider(new ListingWalkHarness(csvFiles(4), 2), (dir, tok) -> {
                if (tok != null && parkNextToken.compareAndSet(true, false)) {
                    return true;
                }
                return false;
            }, () -> {
                inPage2.countDown();
                awaitQuietly(releasePage2);
            });
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
            ) {
                reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> p2Parked));
                FileSplitProvider fsp = cachedProvider(reg, cache);
                ListingCacheKey key = defaultPrefixKey();

                SplitDiscoveryResult qOldP1 = fsp.discoverSplits(pagedContext());
                assertNotNull(qOldP1.resume());
                long oldChainId = qOldP1.resume().prefixChainId();
                assertTrue(oldChainId > 0);

                parkNextToken.set(true);
                PlainActionFuture<SplitDiscoveryResult> qOldP2Future = new PlainActionFuture<>();
                fsp.discoverSplitsAsync(pagedContext().withResume(qOldP1.resume()), io, qOldP2Future);
                assertTrue(inPage2.await(10, TimeUnit.SECONDS));

                cache.invalidateListingsAt(StoragePath.of(PATTERN), "");
                SplitDiscoveryResult qNewP1 = fsp.discoverSplits(pagedContext());
                assertNotNull(qNewP1.resume());
                long freshChainId = qNewP1.resume().prefixChainId();
                assertTrue(freshChainId > oldChainId);

                releasePage2.countDown();
                SplitDiscoveryResult qOldP2 = qOldP2Future.actionGet(10, TimeUnit.SECONDS);
                assertNull(qOldP2.resume());
                assertNull("stale Q-old must not promote after invalidation", cache.getListingIfPresent(key));
                var livePrefix = cache.getPrefixListingIfPresent(key);
                assertNotNull("fresh prefix chain must survive stale Q-old EOF", livePrefix);
                assertEquals(freshChainId, livePrefix.chainId());
            } finally {
                releasePage2.countDown();
            }

            // Arm 3: cancellation and OBJECT_CHANGED during terminal-page planning (after terminal LIST succeeds) do not promote.
            List<StorageEntry> termFiles = List.of(
                entry("s3://bucket/logs/part-0.csv"),
                entry("s3://bucket/logs/part-1.csv"),
                entry("s3://bucket/logs/part-2.csv"),
                new StorageEntry(StoragePath.of("s3://bucket/logs/part-3.csv"), 2L << 20, Instant.EPOCH)
            );
            ListingWalkHarness termHarness = new ListingWalkHarness(termFiles, 2);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(termHarness)
            ) {
                DatasetListingService ls = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), 512L << 10);
                ListingCacheKey key = defaultPrefixKey();
                SplitDiscoveryResult p1 = fsp.discoverSplits(pagedContext());
                assertNotNull(p1.resume());
                assertNotNull(cache.getPrefixListingIfPresent(key));
                assertEquals(1, termHarness.listObjectPages());

                AtomicBoolean cancelled = new AtomicBoolean(false);
                termHarness.setOnNewStream(path -> {
                    if ("part-3.csv".equals(path.objectName())) {
                        cancelled.set(true);
                    }
                    return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
                });
                SplitDiscoveryContext cancelledCtx = pagedContext().withLive(cancelled::get, PlanningMemory.NONE).withResume(p1.resume());
                expectThrows(TaskCancelledException.class, () -> fsp.discoverSplits(cancelledCtx));
                assertEquals("terminal LIST must succeed before planning cancellation", 2, termHarness.listObjectPages());
                assertNull("cancelled terminal planning must not promote", cache.getListingIfPresent(key));

                termHarness.setOnNewStream(path -> {
                    if ("part-3.csv".equals(path.objectName())) {
                        throw new ExternalClientException(ExternalException.Condition.OBJECT_CHANGED, path, "changed", "");
                    }
                    return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
                });
                expectThrows(ExternalException.class, () -> fsp.discoverSplits(pagedContext().withResume(p1.resume())));
                assertEquals("terminal LIST must succeed before planning OBJECT_CHANGED", 3, termHarness.listObjectPages());
                assertNull("OBJECT_CHANGED during terminal planning must not promote", cache.getListingIfPresent(key));
            }
        } finally {
            terminate(io);
        }
    }

    public void testLiveCapsAndPrefetchedVisitedCountPreventEofPromotion() throws Exception {
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/logs/file-0.csv"),
            entry("s3://bucket/logs/file-1.csv"),
            entry("s3://bucket/logs/_SUCCESS"),
            entry("s3://bucket/logs/README.txt"),
            entry("s3://bucket/logs/file-2.csv"),
            entry("s3://bucket/logs/other.parquet")
        );
        ListingWalkHarness harness = new ListingWalkHarness(entries, 4);
        AtomicInteger maxDiscovered = new AtomicInteger(100);
        AtomicInteger maxListed = new AtomicInteger(100);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, maxDiscovered::get, null, maxListed::get);
            FileSplitProvider fsp = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                reg,
                null,
                CACHE_SETTINGS,
                null,
                ls,
                null,
                null
            );
            ListingCacheKey key = defaultPrefixKey();
            SplitDiscoveryContext ctx = pagedContext();

            // 1. Lower live max_listed_objects below the consumed prefetch's visited count (6) while >= kept (3)
            // and >= resume.listedSoFar() + pf.fileCount() (4 + 1 = 5). Startup settings remain at default 1_000_000.
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            assertNotNull(p1.resume());
            assertEquals(4L, p1.resume().listedSoFar());
            FileSplitProvider.ListedPage p2Listed = fsp.listListingPage(ctx.withResume(p1.resume()), 0);
            ExternalSliceQueue.PrefetchedPage p2Prefetch = p2Listed.toPrefetch(p1.resume());
            maxListed.set(5);
            SplitDiscoveryResult p2 = planPrefetchedAsync(fsp, ctx.withResume(p1.resume()), p2Prefetch, Runnable::run);
            try {
                assertNull(p2.resume());
                assertEquals(1, p2.splits().size());
                assertNull("prefetched EOF exceeding live max_listed_objects must not promote", cache.getListingIfPresent(key));
            } finally {
                Releasables.close(p2.planningReservation(), p1.planningReservation());
            }

            // 2. Lower live max_discovered_files below kept (3) on a consumed prefetch -> no promotion.
            cache.clearAll();
            maxListed.set(100);
            maxDiscovered.set(100);
            p1 = fsp.discoverSplits(ctx);
            assertNotNull(p1.resume());
            p2Prefetch = fsp.listListingPage(ctx.withResume(p1.resume()), 0).toPrefetch(p1.resume());
            maxDiscovered.set(2);
            p2 = planPrefetchedAsync(fsp, ctx.withResume(p1.resume()), p2Prefetch, Runnable::run);
            try {
                assertNull(p2.resume());
                assertNull("prefetched EOF exceeding live max_discovered_files must not promote", cache.getListingIfPresent(key));
            } finally {
                Releasables.close(p2.planningReservation(), p1.planningReservation());
            }

            // 3. Control: under live caps, consumed prefetched EOF promotes.
            cache.clearAll();
            maxDiscovered.set(100);
            maxListed.set(100);
            p1 = fsp.discoverSplits(ctx);
            assertNotNull(p1.resume());
            p2Prefetch = fsp.listListingPage(ctx.withResume(p1.resume()), 0).toPrefetch(p1.resume());
            p2 = planPrefetchedAsync(fsp, ctx.withResume(p1.resume()), p2Prefetch, Runnable::run);
            try {
                assertNull(p2.resume());
                FileList promoted = cache.getListingIfPresent(key);
                assertNotNull("prefetched EOF within live caps must promote", promoted);
                assertEquals(3, promoted.fileCount());
            } finally {
                Releasables.close(p2.planningReservation(), p1.planningReservation());
            }
        }
    }

    /**
     * Best-effort EOF promotion failure pin (Contrarian P3 #2): an exception from promotion after page
     * planning must be logged and ignored so the already-planned query still succeeds without promoting.
     */
    public void testPromotionFailureDoesNotFailAlreadyPlannedQuery() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(4), 2);
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS) {
            @Override
            public boolean promotePrefixToCompleteListing(
                ListingCacheKey key,
                String listedFromToken,
                List<StorageEntry> tailEntries,
                long expectedChainId,
                long listedSoFar,
                int maxDiscoveredFiles,
                int maxListedObjects,
                Function<List<StorageEntry>, FileList> compactor
            ) {
                throw new IllegalStateException("inconsistent partition layout");
            }
        }; StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = cachedProvider(reg, cache);
            SplitDiscoveryResult p1 = fsp.discoverSplits(pagedContext());
            assertNotNull(p1.resume());
            SplitDiscoveryResult p2 = fsp.discoverSplits(pagedContext().withResume(p1.resume()));
            assertNull(p2.resume());
            assertEquals(2, p2.splits().size());
            assertNull("failed promotion must leave listing uncached", cache.getListingIfPresent(defaultPrefixKey()));
        }
    }

    /**
     * Pins Parquet filtered-LIMIT EOF promotion on terminal page 1 and multi-page full drains, plus the
     * concurrent cold-miss LIST budget (S2b-2 publishes after {@code listObjectsPage}, so two racing cold
     * callers issue two first-page LISTs vs one on eager {@code InFlightCache} before caching for repeats).
     */
    public void testParquetFilteredLimitTerminalFirstPageFullDrainAndConcurrentColdMisses() throws Exception {
        String parquetPattern = "s3://bucket/logs/*.parquet";
        ListingCacheKey parquetKey = DatasetListingService.listingCacheKey(
            parquetPattern,
            StoragePath.of(parquetPattern),
            "",
            "",
            null,
            FFW,
            ListingExtents.UNBOUNDED,
            null
        );

        // 1. Terminal first page (3 files, page size 5) promotes to listingStore; repeat pays 0 LISTs.
        List<StorageEntry> files3 = List.of(
            entry("s3://bucket/logs/part-0.parquet"),
            entry("s3://bucket/logs/part-1.parquet"),
            entry("s3://bucket/logs/part-2.parquet")
        );
        FileList sample3 = GlobExpander.truncatedFileListOf(List.of(files3.get(0)), parquetPattern);
        ListingWalkHarness termHarness = new ListingWalkHarness(files3, 5);
        withCachedEnv(CACHE_SETTINGS, termHarness, (cache, reg, fsp) -> {
            SplitDiscoveryContext ctx = rangeAwareContext(parquetPattern, sample3, FFW, true).withPagedListing(true);
            assertTrue(fsp.listingShapeAllowsPaging(ctx));
            SplitDiscoveryResult p1 = fsp.discoverSplits(ctx);
            assertNull(p1.resume());
            assertEquals(3, p1.splits().size());
            assertEquals(1, termHarness.listObjectPages());
            assertNotNull("terminal parquet page 1 must promote", cache.getListingIfPresent(parquetKey));

            assertTrue("warm listing must trigger cached eager fallback", fsp.hasCachedUnboundedListing(ctx));
            SplitDiscoveryResult repeat = fsp.discoverSplits(ctx);
            assertNull(repeat.resume());
            assertEquals(3, repeat.splits().size());
            assertEquals(1, termHarness.listObjectPages());
        });

        // 2. Multi-page full drain (5 files, page size 2 -> 3 pages) promotes on EOF; repeat pays 0 LISTs.
        List<StorageEntry> files5 = List.of(
            entry("s3://bucket/logs/part-0.parquet"),
            entry("s3://bucket/logs/part-1.parquet"),
            entry("s3://bucket/logs/part-2.parquet"),
            entry("s3://bucket/logs/part-3.parquet"),
            entry("s3://bucket/logs/part-4.parquet")
        );
        FileList sample5 = GlobExpander.truncatedFileListOf(List.of(files5.get(0)), parquetPattern);
        ListingWalkHarness multiHarness = new ListingWalkHarness(files5, 2);
        withCachedEnv(CACHE_SETTINGS, multiHarness, (cache, reg, fsp) -> {
            SplitDiscoveryContext ctx = rangeAwareContext(parquetPattern, sample5, FFW, true).withPagedListing(true);
            assertWalksAllUnique(fsp, ctx, 5);
            assertEquals(3, multiHarness.listObjectPages());
            FileList promoted = cache.getListingIfPresent(parquetKey);
            assertNotNull("multi-page parquet EOF must promote", promoted);
            assertEquals(5, promoted.fileCount());

            assertTrue(fsp.hasCachedUnboundedListing(ctx));
            SplitDiscoveryResult repeat = fsp.discoverSplits(ctx);
            assertNull(repeat.resume());
            assertEquals(5, repeat.splits().size());
            assertEquals(3, multiHarness.listObjectPages());
        });

        // 3. Concurrent cold misses: two racing page-1 calls both enter listObjectsPage before publication
        // (2 first-page LISTs vs 1 on eager InFlightCache); winner populates listingStore and repeat pays 0.
        ListingWalkHarness concurrentHarness = new ListingWalkHarness(files3, 5);
        CountDownLatch bothEntered = new CountDownLatch(2);
        CountDownLatch releaseBoth = new CountDownLatch(1);
        StorageProvider barrierProvider = parkedListProvider(concurrentHarness, (dir, tok) -> tok == null, () -> {
            bothEntered.countDown();
            awaitQuietly(releaseBoth);
        });
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> barrierProvider));
            FileSplitProvider fsp = cachedProvider(reg, cache);
            SplitDiscoveryContext ctx = rangeAwareContext(parquetPattern, sample3, FFW, true).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> f1 = new PlainActionFuture<>();
            PlainActionFuture<SplitDiscoveryResult> f2 = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(ctx, io, f1);
            fsp.discoverSplitsAsync(ctx, io, f2);
            assertTrue(bothEntered.await(10, TimeUnit.SECONDS));
            releaseBoth.countDown();
            SplitDiscoveryResult r1 = f1.actionGet(10, TimeUnit.SECONDS);
            SplitDiscoveryResult r2 = f2.actionGet(10, TimeUnit.SECONDS);
            assertEquals(3, r1.splits().size());
            assertEquals(3, r2.splits().size());
            assertEquals("concurrent cold misses issue one page-1 LIST each", 2, concurrentHarness.listObjectPages());
            assertNotNull(cache.getListingIfPresent(parquetKey));

            assertTrue(fsp.hasCachedUnboundedListing(ctx));
            SplitDiscoveryResult r3 = fsp.discoverSplits(ctx);
            assertNull(r3.resume());
            assertEquals(3, r3.splits().size());
            assertEquals("third query after concurrent cold misses pays 0 LISTs", 2, concurrentHarness.listObjectPages());
        } finally {
            releaseBoth.countDown();
            terminate(io);
        }
    }

    /**
     * P3 pin: {@link FileSplitProvider#discoverSplitsAsync} must run the provider-backed cache probe
     * on the discovery executor rather than on the calling ({@code SEARCH}) thread.
     */
    public void testParquetCacheProbeRunsOffCallingThread() throws Exception {
        String parquetPattern = "s3://bucket/logs/*.parquet";
        List<StorageEntry> files3 = List.of(
            entry("s3://bucket/logs/part-0.parquet"),
            entry("s3://bucket/logs/part-1.parquet"),
            entry("s3://bucket/logs/part-2.parquet")
        );
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files3.get(0)), parquetPattern);
        ListingWalkHarness harness = new ListingWalkHarness(files3, 5);
        Thread callerThread = Thread.currentThread();
        List<Thread> factoryThreads = Collections.synchronizedList(new ArrayList<>());
        ExecutorService io = Executors.newSingleThreadExecutor();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry coldReg = new StorageProviderRegistry(Settings.EMPTY);
            StorageProviderRegistry warmReg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            StorageProviderFactory factory = StorageProviderFactory.noConfigKeys(() -> {
                factoryThreads.add(Thread.currentThread());
                return harness;
            });
            coldReg.registerFactory("s3", factory);
            warmReg.registerFactory("s3", factory);
            FileSplitProvider coldFsp = cachedProvider(coldReg, cache);
            FileSplitProvider warmFsp = cachedProvider(warmReg, cache);
            SplitDiscoveryContext ctx = rangeAwareContext(parquetPattern, sample, FFW, true).withPagedListing(true);

            // Cold run: probe and page-1 listing run off caller thread and promote on EOF.
            SplitDiscoveryResult cold = discoverAsync(coldFsp, ctx, io);
            assertNull(cold.resume());
            assertEquals(3, cold.splits().size());
            assertFalse(factoryThreads.isEmpty());
            for (Thread t : factoryThreads) {
                assertNotSame("storage provider must not be created on calling thread", callerThread, t);
            }

            // Warm run on a fresh registry (provider miss + cache hit): probe runs off caller thread
            // and routes to eager cache hit with 0 additional LISTs.
            factoryThreads.clear();
            SplitDiscoveryResult warm = discoverAsync(warmFsp, ctx, io);
            assertNull(warm.resume());
            assertEquals(3, warm.splits().size());
            assertEquals(1, harness.listObjectPages());
            assertFalse(factoryThreads.isEmpty());
            for (Thread t : factoryThreads) {
                assertNotSame("warm cache probe must not acquire provider on calling thread", callerThread, t);
            }
        } finally {
            terminate(io);
        }
    }

    /**
     * P2-7 / P3 pin: pure {@code _file.*} hinted {@link FileSplitProvider#discoverSplitsAsync} must
     * run the provider-backed cache probe on the discovery executor rather than on the calling
     * ({@code SEARCH}) thread.
     */
    public void testHintedCacheProbeRunsOffCallingThread() throws Exception {
        ListingWalkHarness harness = new ListingWalkHarness(csvFiles(3), 5);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/part-0.csv")), PATTERN);
        Expression fileNameEq = new Equals(
            Source.EMPTY,
            new FieldAttribute(
                Source.EMPTY,
                "_file.name",
                new EsField("_file.name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            ),
            new Literal(Source.EMPTY, new BytesRef("part-1.csv"), DataType.KEYWORD)
        );
        Thread callerThread = Thread.currentThread();
        List<Thread> factoryThreads = Collections.synchronizedList(new ArrayList<>());
        ExecutorService io = Executors.newSingleThreadExecutor();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry coldReg = new StorageProviderRegistry(Settings.EMPTY);
            StorageProviderRegistry warmReg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            StorageProviderFactory factory = StorageProviderFactory.noConfigKeys(() -> {
                factoryThreads.add(Thread.currentThread());
                return harness;
            });
            coldReg.registerFactory("s3", factory);
            warmReg.registerFactory("s3", factory);
            FileSplitProvider coldFsp = cachedProvider(coldReg, cache);
            FileSplitProvider warmFsp = cachedProvider(warmReg, cache);
            SplitDiscoveryContext hintedCtx = new SplitDiscoveryContext(
                metadata(),
                sample,
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(fileNameEq),
                ExternalSchema.EMPTY,
                Set.of("_file.name")
            ).withPagedListing(true);

            // Cold run: probe and page-1 listing run off caller thread and promote on EOF.
            SplitDiscoveryResult cold = discoverAsync(coldFsp, hintedCtx, io);
            assertNull(cold.resume());
            assertEquals(1, cold.splits().size());
            assertEquals(1, harness.listObjectPages());
            assertFalse(factoryThreads.isEmpty());
            for (Thread t : factoryThreads) {
                assertNotSame("hinted storage provider must not be created on calling thread", callerThread, t);
            }

            // Warm run on a fresh registry (provider miss + cache hit): probe runs off caller thread
            // and routes to eager cache hit with 0 additional LISTs.
            factoryThreads.clear();
            SplitDiscoveryResult warm = discoverAsync(warmFsp, hintedCtx, io);
            assertNull(warm.resume());
            assertEquals(1, warm.splits().size());
            assertEquals(1, harness.listObjectPages());
            assertFalse(factoryThreads.isEmpty());
            for (Thread t : factoryThreads) {
                assertNotSame("warm hinted cache probe must not acquire provider on calling thread", callerThread, t);
            }
        } finally {
            terminate(io);
        }
    }

    private static FileSplitProvider cachedProvider(StorageProviderRegistry reg, ExternalSourceCacheService cache) {
        return cachedProvider(reg, new DatasetListingService(Settings.EMPTY, cache, null, null, null));
    }

    public void testPagedPagePlansFilesInParallelOnIoExecutor() throws Exception {
        String parquetPattern = "s3://bucket/logs/*.parquet";
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/part-0.parquet"), entry("s3://bucket/logs/part-1.parquet"));
        ListingWalkHarness harness = new ListingWalkHarness(files, 4);
        CountDownLatch bothEntered = new CountDownLatch(2);
        AtomicBoolean timedOut = new AtomicBoolean(false);
        RangeAwareFormatReader barrierReader = parallelBarrierReader(bothEntered, timedOut);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = warmProvider(reg, null, parquetFormats(barrierReader), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SplitDiscoveryContext ctx = parquetPagedContext(parquetPattern, files.get(0), () -> false, PlanningMemory.NONE, 2);
            SplitDiscoveryResult result = discoverAsync(fsp, ctx, io);
            assertFalse("paged page must plan files concurrently without joining esql_external_io", timedOut.get());
            assertEquals(2, result.splits().size());
        } finally {
            terminate(io);
        }
    }

    public void testCancelMidGatherReleasesPageReservationOnce() throws Exception {
        String parquetPattern = "s3://bucket/logs/*.parquet";
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/part-0.parquet"), entry("s3://bucket/logs/part-1.parquet"));
        ListingWalkHarness harness = new ListingWalkHarness(files, 4);
        CountDownLatch inGather = new CountDownLatch(1);
        CountDownLatch releaseGather = new CountDownLatch(1);
        RangeAwareFormatReader blockingReader = barrierRangeReader(() -> {
            inGather.countDown();
            awaitQuietly(releaseGather);
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(1024L * 1024L));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
        PlanningMemory countingMemory = trackingPageMemory(run, releaseCounts, new AtomicInteger());
        AtomicBoolean cancelled = new AtomicBoolean(false);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = warmProvider(reg, null, parquetFormats(blockingReader), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SplitDiscoveryContext ctx = parquetPagedContext(parquetPattern, files.get(0), cancelled::get, countingMemory, 2);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(ctx, io, future);
            assertTrue(inGather.await(10, TimeUnit.SECONDS));
            assertTrue("page reservation must be held while gather is in flight", run.held() > 0);
            cancelled.set(true);
            releaseGather.countDown();

            Exception e = expectThrows(Exception.class, () -> future.actionGet(10, TimeUnit.SECONDS));
            assertNotNull(ExceptionsHelper.unwrap(e, TaskCancelledException.class));
            assertEquals("cancelled mid-gather must release page and listing reservations", 0L, run.held());
            assertEquals(0L, breaker.getUsed());
            assertFalse(releaseCounts.isEmpty());
            for (AtomicInteger count : releaseCounts) {
                assertEquals("each reservation handle must be released once", 1, count.get());
            }
        } finally {
            releaseGather.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testPrefetchBreakerTripSkipsSpeculativePrefetchAndCompletesQuery() throws Exception {
        long onePageListingBytes = FileList.LISTING_BYTES_PER_ENTRY;
        long onePagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 1);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1.csv"),
            entry("s3://bucket/part=2/f2.csv"),
            entry("s3://bucket/part=3/f3.csv")
        );
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 4L * FileList.LISTING_BYTES_PER_ENTRY + 2L * onePageListingBytes + onePagePhase2Bytes;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 1);
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory trackingMemory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, trackingMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                1,
                0
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue));
            queue.kickPrefetch();
            assertBusy(() -> assertTrue("tight breaker must trip on look-ahead slot", trips.get() > 0));

            List<String> paths = new ArrayList<>();
            while (true) {
                ExternalSplit split = queue.nextSplit();
                if (split != null) {
                    paths.add(((FileSplit) split).path().toString());
                    continue;
                }
                ExternalSliceQueue.ListingState state = queue.listingState();
                if (state.remaining() > 0) {
                    continue;
                }
                if (state.needsRefill() == false) {
                    break;
                }
                PlainActionFuture<Void> refill = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(refill);
                refill.actionGet(10, TimeUnit.SECONDS);
            }
            queue.close();
            assertEquals(fanOutFiles.stream().map(e -> e.path().toString()).toList(), paths);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testDemandBreakerTripShedsBufferedSpeculativePages() throws Exception {
        long sixPagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 6);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=1/f1_" + i + ".csv"));
        }
        fanOutFiles.add(entry("s3://bucket/part=2/f2.csv"));
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 3L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY + sixPagePhase2Bytes;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSpeculative = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1") || prefix.contains("part=2")) {
                awaitQuietly(allowSpeculative);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory trackingMemory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, trackingMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false)
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue));
            List<String> paths = new ArrayList<>();
            ExternalSplit first = queue.nextSplit();
            assertNotNull(first);
            paths.add(((FileSplit) first).path().toString());
            assertBusy(() -> assertEquals(3L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSpeculative.countDown();
            assertBusy(() -> assertEquals(10L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));
            assertEquals(0, trips.get());

            while (true) {
                ExternalSplit split = queue.nextSplit();
                if (split != null) {
                    paths.add(((FileSplit) split).path().toString());
                    continue;
                }
                if (queue.needsRefill() == false) {
                    break;
                }
                PlainActionFuture<Void> refill = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(refill);
                refill.actionGet(10, TimeUnit.SECONDS);
            }
            queue.close();
            assertEquals(1, trips.get());
            assertEquals(fanOutFiles.stream().map(e -> e.path().toString()).toList(), paths);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            allowSpeculative.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testOnFailureCleanupRethrowsCoordinatorCloseErrorAfterNotifyingListener() throws Exception {
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = List.of(entry("s3://bucket/part=0/f0.csv"), entry("s3://bucket/part=1/f1.csv"));
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 1);
        harness.setOnListObjectsPageExit(prefix -> { throw new IllegalStateException("list boom"); });
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger reservations = new AtomicInteger();
        PlanningMemory closeErrorMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {}

            @Override
            public Releasable reservePage(long bytes) {
                if (reservations.getAndIncrement() == 0) {
                    return () -> {
                        events.add("closing");
                        throw new AssertionError("close boom");
                    };
                }
                return () -> {};
            }
        };
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, closeErrorMemory);

            AtomicReference<Exception> listenerFailure = new AtomicReference<>();
            ActionListener<SplitDiscoveryResult> listener = new ActionListener<>() {
                @Override
                public void onResponse(SplitDiscoveryResult result) {
                    fail("unexpected response");
                }

                @Override
                public void onFailure(Exception e) {
                    events.add("listener_failed");
                    listenerFailure.set(e);
                }
            };
            AssertionError err = expectThrows(AssertionError.class, () -> fsp.discoverSplitsAsync(ctx, Runnable::run, listener));
            assertEquals("close boom", err.getMessage());
            assertNotNull(listenerFailure.get());
            assertEquals("list boom", listenerFailure.get().getMessage());
            assertEquals(List.of("closing", "listener_failed"), events);
        }
    }

    public void testDemandBreakerTripDrainsInFlightSpeculativeSlot() throws Exception {
        long sixPagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 6);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=1/f1_" + i + ".csv"));
        }
        fanOutFiles.add(entry("s3://bucket/part=2/f2.csv"));
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 3L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY + sixPagePhase2Bytes;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                awaitQuietly(allowSlot1);
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        AtomicBoolean gateSlot2AfterCharge = new AtomicBoolean();
        CountDownLatch slot2Charged = new CountDownLatch(1);
        CountDownLatch allowSlot2Finish = new CountDownLatch(1);
        PlanningMemory baseTracking = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        PlanningMemory gatedMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                baseTracking.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = baseTracking.reservePage(bytes);
                if (gateSlot2AfterCharge.get()
                    && bytes == FileList.LISTING_BYTES_PER_ENTRY
                    && gateSlot2AfterCharge.compareAndSet(true, false)) {
                    slot2Charged.countDown();
                    awaitQuietly(allowSlot2Finish);
                }
                return r;
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, gatedMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false)
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue));
            List<String> paths = new ArrayList<>();
            ExternalSplit first = queue.nextSplit();
            assertNotNull(first);
            paths.add(((FileSplit) first).path().toString());
            assertBusy(() -> assertEquals(3L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSlot1.countDown();
            assertBusy(() -> assertEquals(9L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            gateSlot2AfterCharge.set(true);
            allowSlot2.countDown();
            assertTrue(slot2Charged.await(10, TimeUnit.SECONDS));
            assertEquals(10L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            assertEquals(0, trips.get());

            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
            queue.refill(() -> false).addListener(refillFuture);
            assertBusy(() -> {
                assertEquals(1, trips.get());
                assertTrue(coord.isAwaitingDemandDrain());
            });
            assertFalse(refillFuture.isDone());

            allowSlot2Finish.countDown();
            refillFuture.actionGet(10, TimeUnit.SECONDS);
            assertTrue(run.held() <= breakerCapBytes);

            while (true) {
                ExternalSplit split = queue.nextSplit();
                if (split != null) {
                    paths.add(((FileSplit) split).path().toString());
                    continue;
                }
                if (queue.needsRefill() == false) {
                    break;
                }
                PlainActionFuture<Void> refill = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(refill);
                refill.actionGet(10, TimeUnit.SECONDS);
            }
            queue.close();
            assertEquals(1, trips.get());
            assertEquals(fanOutFiles.stream().map(e -> e.path().toString()).toList(), paths);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            allowSlot1.countDown();
            allowSlot2.countDown();
            allowSlot2Finish.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testDemandBreakerTripWithFatalSlotFailureDrainsImmediately() throws Exception {
        long sixPagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 6);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=1/f1_" + i + ".csv"));
        }
        fanOutFiles.add(entry("s3://bucket/part=2/f2.csv"));
        fanOutFiles.add(entry("s3://bucket/part=3/f3.csv"));
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 4L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY + sixPagePhase2Bytes - 1L;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        CountDownLatch allowSlot3 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                awaitQuietly(allowSlot1);
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
                throw new IllegalStateException("fatal slot boom");
            } else if (prefix.contains("part=3")) {
                awaitQuietly(allowSlot3);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory trackingMemory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 3).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, trackingMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false)
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue));
            assertNotNull(queue.nextSplit());
            assertBusy(() -> assertEquals(4L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSlot1.countDown();
            assertBusy(() -> assertEquals(10L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
            queue.refill(() -> false).addListener(refillFuture);
            assertBusy(() -> {
                assertEquals(1, trips.get());
                assertTrue(coord.isAwaitingDemandDrain());
            });
            assertFalse(refillFuture.isDone());

            // Fatal failure on slot 2 while slot 3 is still blocked in flight must unblock demand drain immediately.
            allowSlot2.countDown();
            Exception ex = expectThrows(Exception.class, () -> refillFuture.actionGet(10, TimeUnit.SECONDS));
            assertTrue(ex.getMessage(), ex.getMessage().contains("fatal slot boom"));

            allowSlot3.countDown();
            queue.close();
            assertBusy(() -> {
                assertEquals(0L, run.held());
                assertEquals(0L, breaker.getUsed());
            });
        } finally {
            allowSlot1.countDown();
            allowSlot2.countDown();
            allowSlot3.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testDemandBreakerTripWithThrowingBufferedRefundFailsCleanlyWithoutLeak() throws Exception {
        long onePagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 1);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        fanOutFiles.add(entry("s3://bucket/part=1/f1.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=2/f2_" + i + ".csv"));
        }
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 3L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY
            + FileList.LISTING_BYTES_PER_ENTRY + onePagePhase2Bytes - 1L;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                awaitQuietly(allowSlot1);
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory baseTracking = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        PlanningMemory throwingBufferedCloseMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                baseTracking.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = baseTracking.reservePage(bytes);
                if (bytes == 6L * FileList.LISTING_BYTES_PER_ENTRY) {
                    return () -> {
                        r.close();
                        throw new IllegalStateException("shed close boom");
                    };
                }
                return r;
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, throwingBufferedCloseMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false)
            );
            factory.operatorFactory().create(wiredOpCtx(io, queue));
            assertNotNull(queue.nextSplit());
            assertBusy(() -> assertEquals(3L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSlot2.countDown();
            assertBusy(() -> {
                assertTrue(coord.hasBufferedSpeculativePages());
                assertEquals(9L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            allowSlot1.countDown();
            assertBusy(() -> {
                assertEquals(2, coord.bufferedSpeculativePageCount());
                assertEquals(10L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            PlainActionFuture<Void> refillFuture = new PlainActionFuture<>();
            queue.refill(() -> false).addListener(refillFuture);
            Exception ex = expectThrows(Exception.class, () -> refillFuture.actionGet(10, TimeUnit.SECONDS));
            assertTrue(ex.getMessage(), ex.getMessage().contains("shed close boom"));
            assertEquals(1, trips.get());
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
            queue.close();
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            allowSlot1.countDown();
            allowSlot2.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testDemandBreakerTripWithErrorClosingFirstBufferedPageStillClosesSecondAndDemandLease() throws Exception {
        long onePagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 1);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        fanOutFiles.add(entry("s3://bucket/part=1/f1.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=2/f2_" + i + ".csv"));
        }
        for (int i = 0; i < 5; i++) {
            fanOutFiles.add(entry("s3://bucket/part=3/f3_" + i + ".csv"));
        }
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 4L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY + 5L
            * FileList.LISTING_BYTES_PER_ENTRY + FileList.LISTING_BYTES_PER_ENTRY + onePagePhase2Bytes - 1L;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        CountDownLatch allowSlot3 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                awaitQuietly(allowSlot1);
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
            } else if (prefix.contains("part=3")) {
                awaitQuietly(allowSlot3);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        AtomicBoolean slot3Closed = new AtomicBoolean();
        PlanningMemory baseTracking = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        PlanningMemory throwingBufferedCloseMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                baseTracking.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = baseTracking.reservePage(bytes);
                if (bytes == 6L * FileList.LISTING_BYTES_PER_ENTRY) {
                    return () -> {
                        r.close();
                        throw new AssertionError("shed error boom");
                    };
                }
                if (bytes == 5L * FileList.LISTING_BYTES_PER_ENTRY) {
                    return () -> {
                        slot3Closed.set(true);
                        r.close();
                    };
                }
                return r;
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 3).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, throwingBufferedCloseMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            p1.planningReservation().close();
            assertBusy(() -> assertEquals(4L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSlot2.countDown();
            allowSlot3.countDown();
            assertBusy(() -> {
                assertTrue(coord.hasBufferedSpeculativePages());
                assertEquals(2, coord.bufferedSpeculativePageCount());
                assertEquals(15L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            allowSlot1.countDown();
            assertBusy(() -> {
                assertEquals(3, coord.bufferedSpeculativePageCount());
                assertEquals(16L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            AtomicReference<Exception> listenerFailure = new AtomicReference<>();
            ActionListener<SplitDiscoveryResult> listener = new ActionListener<>() {
                @Override
                public void onResponse(SplitDiscoveryResult result) {
                    fail("unexpected response");
                }

                @Override
                public void onFailure(Exception e) {
                    listenerFailure.set(e);
                }
            };
            AssertionError err = expectThrows(
                AssertionError.class,
                () -> fsp.discoverSplitsAsync(ctx.withResume(p1.resume()), Runnable::run, listener)
            );
            assertEquals("shed error boom", err.getMessage());
            assertNotNull(listenerFailure.get());
            assertTrue(listenerFailure.get().getMessage(), listenerFailure.get().getMessage().contains("shed error boom"));
            assertTrue(slot3Closed.get());
            assertEquals(1, trips.get());
            assertEquals(4L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            Releasables.close(coord);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            allowSlot1.countDown();
            allowSlot2.countDown();
            allowSlot3.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testDemandBreakerTripPromotesErrorOverEarlierRuntimeExceptionDuringShed() throws Exception {
        long onePagePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 1);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = new ArrayList<>();
        fanOutFiles.add(entry("s3://bucket/part=0/f0.csv"));
        fanOutFiles.add(entry("s3://bucket/part=1/f1.csv"));
        for (int i = 0; i < 6; i++) {
            fanOutFiles.add(entry("s3://bucket/part=2/f2_" + i + ".csv"));
        }
        for (int i = 0; i < 5; i++) {
            fanOutFiles.add(entry("s3://bucket/part=3/f3_" + i + ".csv"));
        }
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 4L * FileList.LISTING_BYTES_PER_ENTRY + 6L * FileList.LISTING_BYTES_PER_ENTRY + 5L
            * FileList.LISTING_BYTES_PER_ENTRY + FileList.LISTING_BYTES_PER_ENTRY + onePagePhase2Bytes - 1L;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        CountDownLatch allowSlot3 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                awaitQuietly(allowSlot1);
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
            } else if (prefix.contains("part=3")) {
                awaitQuietly(allowSlot3);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory baseTracking = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        PlanningMemory throwingBufferedCloseMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                baseTracking.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable r = baseTracking.reservePage(bytes);
                if (bytes == 6L * FileList.LISTING_BYTES_PER_ENTRY) {
                    return () -> {
                        r.close();
                        throw new IllegalStateException("first runtime boom");
                    };
                }
                if (bytes == 5L * FileList.LISTING_BYTES_PER_ENTRY) {
                    return () -> {
                        r.close();
                        throw new AssertionError("second error boom");
                    };
                }
                return r;
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 3).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, throwingBufferedCloseMemory);

            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            p1.planningReservation().close();
            assertBusy(() -> assertEquals(4L * FileList.LISTING_BYTES_PER_ENTRY, run.held()));

            allowSlot2.countDown();
            allowSlot3.countDown();
            assertBusy(() -> {
                assertTrue(coord.hasBufferedSpeculativePages());
                assertEquals(2, coord.bufferedSpeculativePageCount());
                assertEquals(15L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            allowSlot1.countDown();
            assertBusy(() -> {
                assertEquals(3, coord.bufferedSpeculativePageCount());
                assertEquals(16L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            });

            AtomicReference<Exception> listenerFailure = new AtomicReference<>();
            ActionListener<SplitDiscoveryResult> listener = new ActionListener<>() {
                @Override
                public void onResponse(SplitDiscoveryResult result) {
                    fail("unexpected response");
                }

                @Override
                public void onFailure(Exception e) {
                    listenerFailure.set(e);
                }
            };
            AssertionError err = expectThrows(
                AssertionError.class,
                () -> fsp.discoverSplitsAsync(ctx.withResume(p1.resume()), Runnable::run, listener)
            );
            assertEquals("second error boom", err.getMessage());
            assertTrue(
                List.of(err.getSuppressed())
                    .stream()
                    .anyMatch(t -> t instanceof IllegalStateException && "first runtime boom".equals(t.getMessage()))
            );
            assertNotNull(listenerFailure.get());
            assertTrue(listenerFailure.get().getMessage(), listenerFailure.get().getMessage().contains("second error boom"));
            assertEquals(1, trips.get());
            assertEquals(4L * FileList.LISTING_BYTES_PER_ENTRY, run.held());
            Releasables.close(coord);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            allowSlot1.countDown();
            allowSlot2.countDown();
            allowSlot3.countDown();
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testSyncPlanFailureWithCoordinatorCloseErrorNotifiesListenerOnce() throws Exception {
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = List.of(entry("s3://bucket/part=0/f0.csv"), entry("s3://bucket/part=1/f1.csv"));
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger reservations = new AtomicInteger();
        PlanningMemory syncFailCloseErrorMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {}

            @Override
            public Releasable reservePage(long bytes) {
                int idx = reservations.getAndIncrement();
                if (idx == 0) {
                    return () -> {
                        events.add("closing");
                        throw new AssertionError("close boom");
                    };
                }
                if (idx >= 2) {
                    throw new CircuitBreakingException("demand cbe", 1, 0, CircuitBreaker.Durability.TRANSIENT);
                }
                return () -> {};
            }
        };
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = new FileSourceFactory(
                reg,
                csvFormats(),
                new DecompressionCodecRegistry(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                LocalFileAccess.UNRESTRICTED,
                ExternalSourceMetrics.NOOP
            );
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
                Map.of(),
                FFW,
                pMeta,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, syncFailCloseErrorMemory);

            AtomicInteger failureCount = new AtomicInteger();
            AtomicReference<Exception> listenerFailure = new AtomicReference<>();
            ActionListener<SplitDiscoveryResult> listener = new ActionListener<>() {
                @Override
                public void onResponse(SplitDiscoveryResult result) {
                    fail("unexpected response");
                }

                @Override
                public void onFailure(Exception e) {
                    events.add("listener_failed");
                    failureCount.incrementAndGet();
                    listenerFailure.set(e);
                }
            };
            AssertionError err = expectThrows(AssertionError.class, () -> fsp.discoverSplitsAsync(ctx, Runnable::run, listener));
            assertEquals("close boom", err.getMessage());
            assertEquals(1, failureCount.get());
            assertTrue(listenerFailure.get() instanceof CircuitBreakingException);
            assertEquals(List.of("closing", "listener_failed"), events);
        }
    }

    public void testAsyncThrowingStaleCacheInvalidationCompletesListenerOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            for (boolean fanOut : new boolean[] { false, true }) {
                String pattern = fanOut ? "s3://bucket/part=*/*.csv" : PATTERN;
                List<StorageEntry> entries = fanOut
                    ? List.of(
                        new StorageEntry(StoragePath.of("s3://bucket/part=0/f0.csv"), 2L << 20, Instant.EPOCH),
                        new StorageEntry(StoragePath.of("s3://bucket/part=1/f1.csv"), 2L << 20, Instant.EPOCH)
                    )
                    : List.of(
                        new StorageEntry(StoragePath.of("s3://bucket/logs/f0.csv"), 2L << 20, Instant.EPOCH),
                        new StorageEntry(StoragePath.of("s3://bucket/logs/f1.csv"), 2L << 20, Instant.EPOCH)
                    );
                ListingWalkHarness harness = new ListingWalkHarness(entries, 1);
                harness.setOnNewStream(
                    path -> { throw new ExternalClientException(ExternalException.Condition.OBJECT_CHANGED, path, "changed", ""); }
                );
                try (ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS) {
                    @Override
                    public void invalidateListingsAt(StoragePath location, String storageIdentity) {
                        throw new IllegalStateException("invalidation boom");
                    }
                }; StorageProviderRegistry reg = registry(harness)) {
                    DatasetListingService ls = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
                    FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), 512L << 10);
                    SplitDiscoveryContext base = fanOutAsyncContext(pattern, List.of(entries.get(0)), entries, fanOut, PlanningMemory.NONE);

                    AtomicInteger responses = new AtomicInteger();
                    AtomicInteger failures = new AtomicInteger();
                    PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
                    fsp.discoverSplitsAsync(base, io, countingAsyncListener(future, responses, failures));
                    IllegalStateException err = expectThrows(IllegalStateException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
                    assertEquals("invalidation boom", err.getMessage());
                    assertEquals(0, responses.get());
                    assertEquals(1, failures.get());
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testAsyncThrowingListingReleaseBeforeHandoffCompletesListenerOnce() throws Exception {
        List<StorageEntry> entries = List.of(entry("s3://bucket/logs/f0.csv"));
        ListingWalkHarness harness = new ListingWalkHarness(entries, 1);
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(1024L * 1024L));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        List<AtomicInteger> pageReleaseCounts = Collections.synchronizedList(new ArrayList<>());
        PlanningMemory pageMemory = trackingPageMemory(run, pageReleaseCounts, new AtomicInteger());
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = warmProvider(reg, null, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, pageMemory);
            FileList pageFiles = GlobExpander.pageFileListOf(entries, PATTERN, null, PartitionConfig.fromConfig(Map.of()), false);
            AtomicInteger listingReleaseCalls = new AtomicInteger();
            Releasable throwingListingLease = () -> {
                listingReleaseCalls.incrementAndGet();
                throw new RuntimeException("release boom");
            };
            FileSplitProvider.ListedPage listed = new FileSplitProvider.ListedPage(pageFiles, null, List.of(), throwingListingLease);

            AtomicInteger responses = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            fsp.planListedPageAsync(ctx, listed, io, countingAsyncListener(future, responses, failures));

            RuntimeException err = expectThrows(RuntimeException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
            assertEquals("release boom", err.getMessage());
            assertEquals(0, responses.get());
            assertEquals(1, failures.get());
            assertEquals("throwing listing lease must be closed once", 1, listingReleaseCalls.get());
            assertEquals(1, pageReleaseCounts.size());
            assertEquals(1, pageReleaseCounts.get(0).get());
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testSpeculativeBreakerTripFollowedByDemandRetriesAndFailsOnPersistentDemandTrip() throws Exception {
        long oneListingBytes = FileList.LISTING_BYTES_PER_ENTRY;
        long onePhase2Bytes = Phase2Reservation.bytesForDiscovered(ExternalSchema.EMPTY, Set.of(), FileList.EMPTY, 1);
        String wildcardPattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> fanOutFiles = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=0/f1.csv"),
            entry("s3://bucket/part=0/f2.csv"),
            entry("s3://bucket/part=0/f3.csv"),
            entry("s3://bucket/part=0/f4.csv"),
            entry("s3://bucket/part=1/g0.csv"),
            entry("s3://bucket/part=1/g1.csv"),
            entry("s3://bucket/part=1/g2.csv"),
            entry("s3://bucket/part=1/g3.csv"),
            entry("s3://bucket/part=1/g4.csv"),
            entry("s3://bucket/part=1/g5.csv")
        );
        PartitionMetadata pMeta = HivePartitionDetector.INSTANCE.detect(List.of(fanOutFiles.get(0)), w -> {});
        long breakerCapBytes = 2L * oneListingBytes + 5L * oneListingBytes + 5L * onePhase2Bytes;
        ListingWalkHarness harness = new ListingWalkHarness(fanOutFiles, 10);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                reg,
                csvFormats(),
                Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2).build(),
                null,
                null,
                null,
                null
            );

            runSpeculativeBreakerScenario(fsp, harness, io, fanOutFiles, wildcardPattern, pMeta, breakerCapBytes, true);
            runSpeculativeBreakerScenario(fsp, harness, io, fanOutFiles, wildcardPattern, pMeta, breakerCapBytes, false);
        } finally {
            terminate(io);
        }
    }

    private void runSpeculativeBreakerScenario(
        FileSplitProvider fsp,
        ListingWalkHarness harness,
        ExecutorService io,
        List<StorageEntry> fanOutFiles,
        String wildcardPattern,
        PartitionMetadata pMeta,
        long breakerCapBytes,
        boolean releasePage1
    ) throws Exception {
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        harness.setOnListObjectsPageExit(p -> {
            if (p.contains("part=1")) {
                awaitQuietly(allowSlot1);
            }
        });
        LimitedBreaker breaker = new LimitedBreaker(releasePage1 ? "test1" : "test2", ByteSizeValue.ofBytes(breakerCapBytes));
        ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = res.openRun();
        CountDownLatch speculativeTripped = new CountDownLatch(1);
        CountDownLatch releaseSpeculativeFailure = new CountDownLatch(1);
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory mem = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                try {
                    return run.reservePage(bytes);
                } catch (CircuitBreakingException cbe) {
                    if (trips.incrementAndGet() == 1) {
                        speculativeTripped.countDown();
                        awaitQuietly(releaseSpeculativeFailure);
                    }
                    throw cbe;
                }
            }
        };
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", wildcardPattern),
            GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), wildcardPattern),
            Map.of(),
            FFW,
            pMeta,
            List.of(),
            ExternalSchema.EMPTY
        ).withPagedListing(true).withReducingScan(true).withLive(() -> false, mem);

        SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
        assertNotNull(p1.resume());
        assertTrue(p1.resume().hasFanOut());
        try {
            allowSlot1.countDown();
            assertTrue(speculativeTripped.await(10, TimeUnit.SECONDS));
            if (releasePage1) {
                Releasables.close(p1.planningReservation());
            }
            PlainActionFuture<FileSplitProvider.ListedPage> p2ListedFuture = new PlainActionFuture<>();
            fsp.listListingPageAsync(ctx.withResume(p1.resume()), 0, io, null, null, p2ListedFuture);
            releaseSpeculativeFailure.countDown();

            if (releasePage1) {
                FileSplitProvider.ListedPage p2Listed = p2ListedFuture.actionGet(10, TimeUnit.SECONDS);
                assertEquals(6, p2Listed.files().fileCount());
                assertEquals("speculative trip followed by demand must retry once and succeed", 1, trips.get());
                Releasables.close(p2Listed.listingReservation(), p1.resume().fanOut());
                assertEquals(0L, run.held());
            } else {
                expectThrows(CircuitBreakingException.class, () -> p2ListedFuture.actionGet(10, TimeUnit.SECONDS));
                assertEquals("speculative trip plus persistent demand trip must fail after 1 retry", 2, trips.get());
            }
        } finally {
            allowSlot1.countDown();
            releaseSpeculativeFailure.countDown();
            Releasables.close(p1.planningReservation(), p1.resume().fanOut(), run, res);
        }
        assertEquals(0L, breaker.getUsed());
    }

    public void testFanOutCoordinatorCloseThrowAtEofAndFailureCompletesListenerOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            String pattern = "s3://bucket/part=*/*.csv";
            // (a) EOF on page 1: planListedPageAsync runs before coordinator close, throwing close settles listener once.
            List<StorageEntry> eofEntries = List.of(entry("s3://bucket/part=0/f0.csv"));
            ListingWalkHarness eofHarness = new ListingWalkHarness(eofEntries, 10);
            try (StorageProviderRegistry reg = registry(eofHarness)) {
                FileSplitProvider fsp = warmProvider(reg, null, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                LimitedBreaker breaker = new LimitedBreaker("fanout-eof", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                AtomicInteger coordCloseCount = new AtomicInteger();
                PlanningMemory mem = nthReserveThrowingMemory(run, 1, coordCloseCount, "coord eof close boom");
                try {
                    SplitDiscoveryContext ctx = fanOutAsyncContext(pattern, eofEntries, eofEntries, true, mem);
                    AtomicInteger responses = new AtomicInteger();
                    AtomicInteger failures = new AtomicInteger();
                    PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
                    fsp.discoverSplitsAsync(ctx, io, countingAsyncListener(future, responses, failures));
                    RuntimeException err = expectThrows(RuntimeException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
                    assertEquals("coord eof close boom", err.getMessage());
                    assertEquals(0, responses.get());
                    assertEquals(1, failures.get());
                    assertEquals("coordinator must close once at EOF", 1, coordCloseCount.get());
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }

            // (b) Page-1 listing failure: throwing coordinator close attaches suppressed and settles listener once.
            List<StorageEntry> failEntries = List.of(entry("s3://bucket/part=0/f0.csv"), entry("s3://bucket/part=1/g0.csv"));
            ListingWalkHarness failHarness = new ListingWalkHarness(failEntries, 10);
            failHarness.setFailListObjectsContaining("part=0");
            failHarness.setFailListObjectsRuntime(true);
            try (StorageProviderRegistry reg = registry(failHarness)) {
                FileSplitProvider fsp = warmProvider(reg, null, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                LimitedBreaker breaker = new LimitedBreaker("fanout-fail", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                AtomicInteger coordCloseCount = new AtomicInteger();
                PlanningMemory mem = nthReserveThrowingMemory(run, 1, coordCloseCount, "coord fail close boom");
                try {
                    SplitDiscoveryContext ctx = fanOutAsyncContext(pattern, List.of(failEntries.get(0)), failEntries, true, mem);
                    AtomicInteger responses = new AtomicInteger();
                    AtomicInteger failures = new AtomicInteger();
                    PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
                    fsp.discoverSplitsAsync(ctx, io, countingAsyncListener(future, responses, failures));
                    Exception err = expectThrows(Exception.class, () -> future.actionGet(5, TimeUnit.SECONDS));
                    assertEquals(0, responses.get());
                    assertEquals(1, failures.get());
                    assertEquals("coordinator must close once on failure", 1, coordCloseCount.get());
                    boolean foundCloseSuppressed = false;
                    for (Throwable sup : err.getSuppressed()) {
                        if ("coord fail close boom".equals(sup.getMessage())) {
                            foundCloseSuppressed = true;
                        }
                    }
                    assertTrue("close throw must attach as suppressed", foundCloseSuppressed);
                    // The part=1 slot lists in parallel and close does not wait for it, so its page refunds after the failure.
                    assertBusy(() -> {
                        assertEquals(0L, run.held());
                        assertEquals(0L, breaker.getUsed());
                    });
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testWarmEofOwnershipClosesLeasesOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> warmEofFiles = csvFiles(3);
            ListingWalkHarness warmEofHarness = new ListingWalkHarness(warmEofFiles, 10);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(warmEofHarness)
            ) {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                publishWarm(cache, PATTERN, "", "", warmEofFiles, null);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                LimitedBreaker breaker = new LimitedBreaker("warm-eof", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
                PlanningMemory strictMem = strictSingleCloseMemory(run, releaseCounts);
                try {
                    SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, strictMem);
                    SplitDiscoveryResult syncRes = fsp.discoverSplits(ctx);
                    assertNull(syncRes.resume());
                    assertEquals(3, syncRes.splits().size());
                    Releasables.close(syncRes.planningReservation());

                    SplitDiscoveryResult asyncRes = discoverAsync(fsp, ctx, io);
                    assertNull(asyncRes.resume());
                    assertEquals(3, asyncRes.splits().size());
                    Releasables.close(asyncRes.planningReservation());

                    assertFalse(releaseCounts.isEmpty());
                    for (AtomicInteger count : releaseCounts) {
                        assertEquals("every lease must close once", 1, count.get());
                    }
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testWarmPage1FailureClosesLeasesOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> warmFailFiles = List.of(
                new StorageEntry(StoragePath.of("s3://bucket/logs/f0.csv"), 2L << 20, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://bucket/logs/f1.csv"), 2L << 20, Instant.EPOCH)
            );
            ListingWalkHarness warmFailHarness = new ListingWalkHarness(warmFailFiles, 10);
            warmFailHarness.setOnNewStream(path -> { throw new IllegalStateException("warm read failure"); });
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(warmFailHarness)
            ) {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                publishWarm(cache, PATTERN, "", "", warmFailFiles, null);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), 512L << 10);
                LimitedBreaker breaker = new LimitedBreaker("warm-fail", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
                PlanningMemory strictMem = strictSingleCloseMemory(run, releaseCounts);
                try {
                    SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, strictMem);
                    expectThrows(Exception.class, () -> discoverAsync(fsp, ctx, io));
                    assertFalse(releaseCounts.isEmpty());
                    for (AtomicInteger count : releaseCounts) {
                        assertEquals("every lease on warm failure must close once", 1, count.get());
                    }
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testConsumedPrefetchedPageFailureClosesLeasesOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> prefetchFiles = List.of(
                entry("s3://bucket/logs/f0.csv"),
                entry("s3://bucket/logs/f1.csv"),
                new StorageEntry(StoragePath.of("s3://bucket/logs/f2.csv"), 128L << 20, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://bucket/logs/f3.csv"), 128L << 20, Instant.EPOCH)
            );
            ListingWalkHarness prefetchHarness = new ListingWalkHarness(prefetchFiles, 2);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(prefetchHarness)
            ) {
                FileSourceFactory factory = wiredFactory(reg, cache);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                LimitedBreaker breaker = new LimitedBreaker("prefetch-fail", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
                PlanningMemory strictMem = strictSingleCloseMemory(run, releaseCounts);
                try {
                    SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, strictMem);
                    SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
                    assertNotNull(p1.resume());
                    ExternalSliceQueue queue = new ExternalSliceQueue(
                        p1.splits(),
                        new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                        1,
                        0
                    );
                    AtomicInteger strictPrefetchListingClose = new AtomicInteger();
                    queue.setPrefetch((cont, abortBeforeList, listener) -> ActionListener.run(listener, l -> {
                        FileSplitProvider.ListedPage listed = fsp.listListingPage(
                            cont.refillContext(abortBeforeList, strictMem),
                            FileSourceFactory.prefetchCapPrior(queue),
                            abortBeforeList
                        );
                        Releasable innerLease = listed.listingReservation();
                        Releasable strictLease = () -> {
                            int n = strictPrefetchListingClose.incrementAndGet();
                            if (n > 1) {
                                throw new AssertionError("duplicate prefetched listing lease close (" + n + ")");
                            }
                            Releasables.close(innerLease);
                        };
                        l.onResponse(
                            new ExternalSliceQueue.PrefetchedPage(
                                listed.files(),
                                listed.nextResume(),
                                listed.warnings(),
                                cont.resume(),
                                strictLease,
                                listed.prefixKey(),
                                listed.eof()
                            )
                        );
                    }));
                    factory.operatorFactory().create(wiredOpCtx(io, queue));
                    queue.kickPrefetch();
                    assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));

                    prefetchHarness.setOnNewStream(path -> { throw new IllegalStateException("prefetch plan boom"); });
                    assertNotNull(queue.nextSplit());
                    assertNotNull(queue.nextSplit());
                    assertTrue(queue.needsRefill());
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    expectThrows(Exception.class, () -> refill.actionGet(10, TimeUnit.SECONDS));
                    queue.close();
                    assertEquals("prefetched listing lease must close once on plan failure", 1, strictPrefetchListingClose.get());
                    assertFalse(releaseCounts.isEmpty());
                    for (AtomicInteger count : releaseCounts) {
                        assertEquals("prefetched listing lease must close once on plan failure", 1, count.get());
                    }
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testSinglePrefixRewrittenKeyedGlobPagesAndPromotesEof() throws Exception {
        String pattern = "s3://bucket/logs/region=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/region=eu-west/part-0.csv"),
            entry("s3://bucket/logs/region=eu-west/part-1.csv"),
            entry("s3://bucket/logs/region=eu-west/part-2.csv"),
            entry("s3://bucket/logs/region=eu-west/part-3.csv"),
            entry("s3://bucket/logs/region=us-east/part-0.csv"),
            entry("s3://bucket/logs/region=us-east/part-1.csv"),
            entry("s3://bucket/logs/region=us-east/part-2.csv"),
            entry("s3://bucket/logs/region=us-east/part-3.csv")
        );
        PartitionMetadata schema = new PartitionMetadata(Map.of("region", DataType.KEYWORD), Map.of());
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern, schema);
        Expression regionEq = new Equals(
            Source.EMPTY,
            new FieldAttribute(
                Source.EMPTY,
                "region",
                new EsField("region", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            ),
            new Literal(Source.EMPTY, new BytesRef("us-east"), DataType.KEYWORD)
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry registry = registry(harness)
        ) {
            FileSplitProvider provider = cachedProvider(registry, cache);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionEq)).withPagedListing(true);

            assertTrue("single-prefix rewritten keyed glob must allow paging", provider.listingShapeAllowsPaging(ctx));

            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            assertNotNull("page 1 must carry continuation", page1.resume());
            assertEquals(1, harness.listObjectPages());
            assertEquals(0, harness.listChildrenRequests());
            assertEquals(
                List.of("s3://bucket/logs/region=us-east/part-0.csv", "s3://bucket/logs/region=us-east/part-1.csv"),
                drainAll(page1)
            );

            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertNull("page 2 must reach EOF and promote", page2.resume());
            assertEquals(2, harness.listObjectPages());
            assertEquals(0, harness.listChildrenRequests());
            assertEquals(
                List.of("s3://bucket/logs/region=us-east/part-2.csv", "s3://bucket/logs/region=us-east/part-3.csv"),
                drainAll(page2)
            );

            // Both warm paged and warm eager repeats hit the promoted EOF cache with 0 LISTs.
            int pagesBeforeWarm = harness.listObjectPages();
            int objectsBeforeWarm = harness.listObjectsRequests();
            FileSplitProvider warmProvider = cachedProvider(registry, cache);
            SplitDiscoveryResult warmPaged = warmProvider.discoverSplits(ctx);
            assertEquals(pagesBeforeWarm, harness.listObjectPages());
            assertEquals(objectsBeforeWarm, harness.listObjectsRequests());
            List<String> warmPagedPaths = new ArrayList<>(drainAll(warmPaged));
            while (warmPaged.resume() != null) {
                warmPaged = warmProvider.discoverSplits(ctx.withResume(warmPaged.resume()));
                warmPagedPaths.addAll(drainAll(warmPaged));
            }
            assertEquals(4, warmPagedPaths.size());

            SplitDiscoveryResult warmEager = warmProvider.discoverSplits(ctx.withPagedListing(false));
            assertEquals(pagesBeforeWarm, harness.listObjectPages());
            assertEquals(objectsBeforeWarm, harness.listObjectsRequests());
            assertEquals(warmPagedPaths, drainAll(warmEager));

            // Unfiltered query must not reuse the narrowed cache entry.
            SplitDiscoveryContext unfiltered = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of()).withPagedListing(false);
            assertEquals(8, drainAll(warmProvider.discoverSplits(unfiltered)).size());
        } finally {
            terminate(io);
        }
    }

    public void testProductionWiredRefillClosedBeforeExecutionSkipsList() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> files = csvFiles(4);
            ListingWalkHarness harness = new ListingWalkHarness(files, 2);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(harness)
            ) {
                FileSourceFactory factory = wiredFactory(reg, cache);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                LimitedBreaker breaker = new LimitedBreaker("close-race-list", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                AtomicInteger reserveCalls = new AtomicInteger();
                PlanningMemory countingMem = countingReserveMemory(run, reserveCalls);
                try {
                    SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, countingMem);
                    SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
                    assertNotNull(p1.resume());

                    BlockingQueue<Runnable> deferredIo = new LinkedBlockingQueue<>();
                    ExternalSliceQueue queue = new ExternalSliceQueue(
                        p1.splits(),
                        new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                        1,
                        0
                    );
                    factory.operatorFactory().create(wiredOpCtx(deferredIo::add, queue));
                    while (queue.nextSplit() != null) {
                    }

                    int listPagesBefore = harness.listObjectPages();
                    int reservesBefore = reserveCalls.get();
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    Runnable task = deferredIo.poll(5, TimeUnit.SECONDS);
                    assertNotNull(task);
                    queue.close();
                    task.run();
                    Runnable r;
                    while ((r = deferredIo.poll()) != null) {
                        r.run();
                    }

                    refill.actionGet(10, TimeUnit.SECONDS);
                    assertEquals("closed queue must not call listObjectsPage", listPagesBefore, harness.listObjectPages());
                    assertEquals("closed queue must not reservePage", reservesBefore, reserveCalls.get());
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testRewrittenGlobEmptyRewriteFallbackAndExclusions() throws Exception {
        String pattern = "s3://bucket/logs/region=*/*.csv";
        List<StorageEntry> encodedFiles = List.of(
            entry("s3://bucket/logs/region=eu-west/b.csv"),
            entry("s3://bucket/logs/region=us%2Deast/a.csv")
        );
        PartitionMetadata schema = new PartitionMetadata(Map.of("region", DataType.KEYWORD), Map.of());
        FileList sample = GlobExpander.truncatedFileListOf(List.of(encodedFiles.get(0)), pattern, schema);
        Expression regionEq = new Equals(
            Source.EMPTY,
            new FieldAttribute(
                Source.EMPTY,
                "region",
                new EsField("region", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            ),
            new Literal(Source.EMPTY, new BytesRef("us-east"), DataType.KEYWORD)
        );
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            // 1a. Empty S3-style Page 1 on rewritten prefix falls back cleanly to eager and finds percent-encoded folder.
            ListingWalkHarness emptyHarness = new ListingWalkHarness(encodedFiles, 2);
            try (StorageProviderRegistry reg = registry(emptyHarness)) {
                FileSplitProvider fsp = provider(reg);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionEq)).withPagedListing(true);
                assertTrue(fsp.listingShapeAllowsPaging(ctx));
                SplitDiscoveryResult res = fsp.discoverSplits(ctx);
                assertNull(res.resume());
                assertEquals(List.of("s3://bucket/logs/region=us%2Deast/a.csv"), drainAll(res));
                assertEquals(3, emptyHarness.listObjectPages());
                assertTrue(emptyHarness.listedPrefixes().stream().anyMatch(p -> p.contains("region=us-east")));
                assertTrue("eager fallback must walk original glob", emptyHarness.listChildrenRequests() > 0);
            }

            // 1b. Local-FS-style NoSuchFileException on Page 1 of missing Hive rewrite prefix falls back to eager.
            ListingWalkHarness baseHarness = new ListingWalkHarness(encodedFiles, 2);
            StorageProvider missingPrefixHarness = new DelegatingStorageProvider() {
                @Override
                protected StorageProvider delegate() {
                    return baseHarness;
                }

                @Override
                public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                    throws IOException {
                    if (dir.toString().contains("region=us-east")) {
                        throw new NoSuchFileException(dir.toString());
                    }
                    return baseHarness.listObjectsPage(dir, namePrefix, recursive, token);
                }

                @Override
                public void close() throws IOException {
                    baseHarness.close();
                }
            };
            try (StorageProviderRegistry reg = registry(missingPrefixHarness)) {
                FileSplitProvider fsp = provider(reg);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionEq)).withPagedListing(true);
                SplitDiscoveryResult async = discoverAsync(fsp, ctx, io);
                assertNull(async.resume());
                assertEquals(List.of("s3://bucket/logs/region=us%2Deast/a.csv"), drainAll(async));
            }

            // 1c. Multi-page empty rewrite (2 sidecars under region=us-east/, pageSize=1) falls back before continuation.
            List<StorageEntry> multiEmptyFiles = List.of(
                entry("s3://bucket/logs/region=eu-west/b.csv"),
                entry("s3://bucket/logs/region=us-east/_SUCCESS"),
                entry("s3://bucket/logs/region=us-east/part-0.crc"),
                entry("s3://bucket/logs/region=us%2Deast/a.csv")
            );
            ListingWalkHarness multiEmptyHarness = new ListingWalkHarness(multiEmptyFiles, 1);
            try (StorageProviderRegistry reg = registry(multiEmptyHarness)) {
                FileSplitProvider fsp = provider(reg);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionEq)).withPagedListing(true);
                SplitDiscoveryResult res = fsp.discoverSplits(ctx);
                assertNull("empty rewritten Page 1 must fall back to eager without publishing continuation", res.resume());
                assertEquals(List.of("s3://bucket/logs/region=us%2Deast/a.csv"), drainAll(res));
            }

            // 1d. Rewritten folder with sidecar on Page 1 and matching CSV on Page 2 falls back cleanly without losing rows.
            List<StorageEntry> laterMatchFiles = List.of(
                entry("s3://bucket/logs/region=eu-west/b.csv"),
                entry("s3://bucket/logs/region=us-east/_SUCCESS"),
                entry("s3://bucket/logs/region=us-east/a.csv")
            );
            ListingWalkHarness laterMatchHarness = new ListingWalkHarness(laterMatchFiles, 1);
            try (StorageProviderRegistry reg = registry(laterMatchHarness)) {
                FileSplitProvider fsp = provider(reg);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionEq)).withPagedListing(true);
                SplitDiscoveryResult res = discoverAsync(fsp, ctx, io);
                assertNull(res.resume());
                assertEquals(List.of("s3://bucket/logs/region=us-east/a.csv"), drainAll(res));
            }
        } finally {
            terminate(io);
        }

        // 2. Exclusion guards stay eager (all use truncated samples so complete-listing never masks the guard).
        FileSplitProvider fsp = new FileSplitProvider();
        FieldAttribute regionField = (FieldAttribute) ((Equals) regionEq).left();
        String multiAxis = "s3://bucket/logs/region=*/month=*/*.csv";
        PartitionMetadata multiSchema = new PartitionMetadata(Map.of("region", DataType.KEYWORD, "month", DataType.INTEGER), Map.of());
        FileList multiSample = GlobExpander.truncatedFileListOf(
            List.of(entry("s3://bucket/logs/region=eu-west/month=1/a.csv")),
            multiAxis,
            multiSchema
        );
        Expression monthGte = new GreaterThanOrEqual(
            Source.EMPTY,
            new FieldAttribute(
                Source.EMPTY,
                "month",
                new EsField("month", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            ),
            new Literal(Source.EMPTY, 6, DataType.INTEGER)
        );
        assertTrue(
            "partial multi-axis rewrite with remaining range pruning hint pages post-walk survivors",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", multiAxis),
                    multiSample,
                    FFW,
                    multiSchema,
                    List.of(regionEq, monthGte)
                ).withPagedListing(true)
            )
        );

        Expression regionIn = new In(
            Source.EMPTY,
            regionField,
            List.of(
                new Literal(Source.EMPTY, new BytesRef("us-east"), DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef("eu-west"), DataType.KEYWORD)
            )
        );
        assertTrue(
            "multi-value IN pruning hint pages post-walk survivors",
            fsp.listingShapeAllowsPaging(new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(regionIn)).withPagedListing(true))
        );

        // Two-key positive control vs non-recursive pattern with an unspliced equality hint.
        String twoKey = "s3://bucket/logs/team=*/region=*/*.csv";
        String partialKeyed = "s3://bucket/logs/team=alpha-core/region=*/*.csv";
        PartitionMetadata teamSchema = new PartitionMetadata(Map.of("team", DataType.KEYWORD, "region", DataType.KEYWORD), Map.of());
        Expression teamEq = new Equals(
            Source.EMPTY,
            new FieldAttribute(
                Source.EMPTY,
                "team",
                new EsField("team", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            ),
            new Literal(Source.EMPTY, new BytesRef("alpha-core"), DataType.KEYWORD)
        );
        FileList twoKeySample = GlobExpander.truncatedFileListOf(
            List.of(entry("s3://bucket/logs/team=alpha-core/region=eu-west/a.csv")),
            twoKey,
            teamSchema
        );
        assertTrue(
            "two-key glob with both hints rewritten to single non-recursive prefix must page",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", twoKey),
                    twoKeySample,
                    FFW,
                    teamSchema,
                    List.of(teamEq, regionEq)
                ).withPagedListing(true)
            )
        );
        FileList partialSample = GlobExpander.truncatedFileListOf(
            List.of(entry("s3://bucket/logs/team=alpha-core/region=eu-west/a.csv")),
            partialKeyed,
            teamSchema
        );
        assertTrue(
            "non-recursive rewrite leaving an active hint unspliced pages post-walk survivors",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", partialKeyed),
                    partialSample,
                    FFW,
                    teamSchema,
                    List.of(teamEq, regionEq)
                ).withPagedListing(true)
            )
        );

        assertTrue(
            "partition_types: { region: keyword } walk pages post-walk survivors",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    meta,
                    sample,
                    Map.of("schema_resolution", "first_file_wins", "partition_types", "region:keyword"),
                    schema,
                    List.of(regionEq)
                ).withPagedListing(true)
            )
        );

        assertFalse(
            "file_order: desc must stay eager",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    meta,
                    sample,
                    Map.of("schema_resolution", "first_file_wins", "file_order", "desc"),
                    schema,
                    List.of(regionEq)
                ).withPagedListing(true)
            )
        );

        String recursivePattern = "s3://bucket/logs/region=*/" + "**/*.csv";
        assertTrue(
            "recursive rewritten glob pages post-walk survivors",
            fsp.listingShapeAllowsPaging(
                new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", recursivePattern),
                    GlobExpander.truncatedFileListOf(List.of(encodedFiles.get(0)), recursivePattern, schema),
                    FFW,
                    schema,
                    List.of(regionEq)
                ).withPagedListing(true)
            )
        );

        String pqPattern = "s3://bucket/logs/region=*/*.parquet";
        FileList pqSample = GlobExpander.truncatedFileListOf(
            List.of(entry("s3://bucket/logs/region=us-east/a.parquet")),
            pqPattern,
            schema
        );
        SplitDiscoveryContext pqCtx = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", pqPattern),
            pqSample,
            FFW,
            schema,
            List.of(regionEq)
        ).withPagedListing(true);
        assertTrue("non-reducing range-aware parquet with single-prefix rewrite hint must page", fsp.listingShapeAllowsPaging(pqCtx));
        assertTrue(
            "reducing range-aware parquet with single-prefix rewrite hint must page",
            fsp.listingShapeAllowsPaging(pqCtx.withReducingScan(true))
        );
    }

    public void testProductionWiredPrefetchRefillClosedBeforeExecutionSkipsPlan() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> prefetchFiles = csvFiles(6);
            ListingWalkHarness prefetchHarness = new ListingWalkHarness(prefetchFiles, 2);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(prefetchHarness)
            ) {
                FileSourceFactory factory = wiredFactory(reg, cache);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                LimitedBreaker breaker = new LimitedBreaker("close-race-plan", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                AtomicInteger reserveCalls = new AtomicInteger();
                PlanningMemory countingMem = countingReserveMemory(run, reserveCalls);
                try {
                    SplitDiscoveryContext ctx = pagedContext().withLive(() -> false, countingMem);
                    SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
                    assertNotNull(p1.resume());

                    BlockingQueue<Runnable> deferredIo = new LinkedBlockingQueue<>();
                    AtomicReference<Executor> execRef = new AtomicReference<>(io);
                    ExternalSliceQueue queue = new ExternalSliceQueue(
                        p1.splits(),
                        new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                        1,
                        0
                    );
                    factory.operatorFactory().create(wiredOpCtx(r -> execRef.get().execute(r), queue));
                    queue.kickPrefetch();
                    assertBusy(() -> assertTrue(queue.hasPrefetchedPage()));

                    execRef.set(deferredIo::add);
                    while (queue.nextSplit() != null) {
                    }
                    int listPagesBefore = prefetchHarness.listObjectPages();
                    int reservesBefore = reserveCalls.get();

                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    Runnable planTask = deferredIo.poll(5, TimeUnit.SECONDS);
                    assertNotNull(planTask);
                    queue.close();
                    planTask.run();
                    Runnable r;
                    while ((r = deferredIo.poll()) != null) {
                        r.run();
                    }

                    refill.actionGet(10, TimeUnit.SECONDS);
                    assertEquals("closed queue must not list after close", listPagesBefore, prefetchHarness.listObjectPages());
                    assertEquals("closed queue must not reservePage for detached prefetch", reservesBefore, reserveCalls.get());
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testWarmShrinkThrowingListingCloseClosesLeaseOnce() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> warmFiles = csvFiles(4);
            ListingWalkHarness harness = new ListingWalkHarness(warmFiles, 10);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(harness)
            ) {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                ListingCacheKey key = publishWarm(cache, PATTERN, "", "", warmFiles, null);
                FileList warmList = cache.getListingIfPresent(key);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                SplitDiscoveryContext baseCtx = pagedContext();
                long fourPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 4);
                long twoPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 2);
                long warmSnapPlusList = warmList.planningBytes() + 4L * FileList.LISTING_BYTES_PER_ENTRY;
                long limit = warmSnapPlusList + twoPhase2;
                assertTrue(warmSnapPlusList + fourPhase2 > limit);

                LimitedBreaker breaker1 = new LimitedBreaker("warm-shrink-throw", ByteSizeValue.ofBytes(limit));
                ExternalPlanningReservation res1 = new ExternalPlanningReservation(breaker1);
                ExternalPlanningReservation.Run run1 = res1.openRun();
                AtomicInteger listingCloseCount = new AtomicInteger();
                PlanningMemory mem1 = nthReserveThrowingMemory(run1, 2, listingCloseCount, "warm listing close boom");
                try {
                    RuntimeException err = expectThrows(
                        RuntimeException.class,
                        () -> discoverAsync(fsp, baseCtx.withLive(() -> false, mem1), io)
                    );
                    assertEquals("warm listing close boom", err.getMessage());
                    assertEquals("warm shrink listingReservation must close once", 1, listingCloseCount.get());
                    assertEquals(0L, run1.held());
                    assertEquals(0L, breaker1.getUsed());
                } finally {
                    Releasables.close(run1, res1);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testCachedListingPagerThrowingSnapshotCloseClearsOwner() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> warmFiles = csvFiles(4);
            ListingWalkHarness harness = new ListingWalkHarness(warmFiles, 10);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(harness)
            ) {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                ListingCacheKey key = publishWarm(cache, PATTERN, "", "", warmFiles, null);
                FileList warmList = cache.getListingIfPresent(key);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                SplitDiscoveryContext baseCtx = pagedContext();
                long fourPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 4);
                long twoPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 2);
                long warmSnapPlusList = warmList.planningBytes() + 4L * FileList.LISTING_BYTES_PER_ENTRY;
                long limit = warmSnapPlusList + twoPhase2;
                assertTrue(warmSnapPlusList + fourPhase2 > limit);

                LimitedBreaker breaker2 = new LimitedBreaker("warm-pager-throw", ByteSizeValue.ofBytes(limit));
                ExternalPlanningReservation res2 = new ExternalPlanningReservation(breaker2);
                ExternalPlanningReservation.Run run2 = res2.openRun();
                AtomicInteger snapshotCloseCount = new AtomicInteger();
                PlanningMemory mem2 = nthReserveThrowingMemory(run2, 1, snapshotCloseCount, "snapshot lease close boom");
                try {
                    SplitDiscoveryResult p1 = discoverAsync(fsp, baseCtx.withLive(() -> false, mem2), io);
                    assertNotNull(p1.resume());
                    assertNotNull(p1.resume().fanOut());
                    Releasables.close(p1.planningReservation());
                    RuntimeException closeErr = expectThrows(RuntimeException.class, () -> p1.resume().fanOut().close());
                    assertEquals("snapshot lease close boom", closeErr.getMessage());
                    p1.resume().fanOut().close();
                    assertEquals("CachedListingPager snapshotLease must close once", 1, snapshotCloseCount.get());
                    assertEquals(0L, run2.held());
                    assertEquals(0L, breaker2.getUsed());
                } finally {
                    Releasables.close(run2, res2);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testPlanListedPageThrowingListingCloseReleasesPageReservationAndWarmPager() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> warmFiles = csvFiles(4);
            ListingWalkHarness harness = new ListingWalkHarness(warmFiles, 10);
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                StorageProviderRegistry reg = registry(harness)
            ) {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                ListingCacheKey key = publishWarm(cache, PATTERN, "", "", warmFiles, null);
                FileList warmList = cache.getListingIfPresent(key);
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
                SplitDiscoveryContext baseCtx = pagedContext();
                long fourPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 4);
                long twoPhase2 = Phase2Reservation.bytesForDiscovered(baseCtx.querySchema(), baseCtx.metadataColumnNames(), warmList, 2);
                long warmSnapPlusList = warmList.planningBytes() + 4L * FileList.LISTING_BYTES_PER_ENTRY;
                long limit = warmSnapPlusList + twoPhase2;
                assertTrue(warmSnapPlusList + fourPhase2 > limit);

                LimitedBreaker breaker = new LimitedBreaker("plan-listing-throw", ByteSizeValue.ofBytes(limit));
                ExternalPlanningReservation res = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = res.openRun();
                AtomicInteger listingCloseCount = new AtomicInteger();
                // Reserve #1: snapshotLease; #2: shrunk 4-file listingReservation; #3: 2-file listingReservation; #4: pageReservation.
                PlanningMemory mem = nthReserveThrowingMemory(run, 3, listingCloseCount, "plan listing close boom");
                try {
                    RuntimeException err = expectThrows(
                        RuntimeException.class,
                        () -> discoverAsync(fsp, baseCtx.withLive(() -> false, mem), io)
                    );
                    assertEquals("plan listing close boom", err.getMessage());
                    assertEquals("listingReservation must close once", 1, listingCloseCount.get());
                    assertEquals("pageReservation and warmPager must both be released", 0L, run.held());
                    assertEquals(0L, breaker.getUsed());
                } finally {
                    Releasables.close(run, res);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testFinishPreparedPageHoldsListingReservationDuringPublish() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            List<StorageEntry> entries = csvFiles(2);
            ListingWalkHarness harness = new ListingWalkHarness(entries, 1);
            AtomicBoolean listingClosed = new AtomicBoolean();
            AtomicBoolean sawOpenDuringPublish = new AtomicBoolean();
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS) {
                @Override
                public long publishPrefixListingIfLonger(
                    ListingCacheKey key,
                    List<StorageEntry> entries,
                    String nextToken,
                    long listedSoFar,
                    long expectedGeneration
                ) {
                    sawOpenDuringPublish.set(listingClosed.get() == false);
                    return super.publishPrefixListingIfLonger(key, entries, nextToken, listedSoFar, expectedGeneration);
                }
            }; StorageProviderRegistry reg = registry(harness)) {
                FileSplitProvider fsp = warmProvider(
                    reg,
                    new DatasetListingService(CACHE_SETTINGS, cache, null, null, null),
                    csvFormats(),
                    FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE
                );
                SplitDiscoveryContext ctx = pagedContext();
                FileList pageFiles = GlobExpander.pageFileListOf(
                    entries.subList(0, 1),
                    PATTERN,
                    null,
                    PartitionConfig.fromConfig(Map.of()),
                    true
                );
                ListingCacheKey key = defaultPrefixKey();
                Releasable listingLease = () -> listingClosed.set(true);
                FileSplitProvider.ListedPage listed = new FileSplitProvider.ListedPage(
                    pageFiles,
                    new ListingResume("tok-1", 1, 1),
                    List.of(),
                    listingLease,
                    key,
                    0L,
                    null
                );

                PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
                fsp.planListedPageAsync(ctx, listed, io, future);
                SplitDiscoveryResult res = future.actionGet(10, TimeUnit.SECONDS);
                Releasables.close(res.planningReservation());

                assertTrue("listingReservation must stay held while publishPrefixProgress runs", sawOpenDuringPublish.get());
                assertTrue("listingReservation must close before planListedPageAsync completes", listingClosed.get());
            }
        } finally {
            terminate(io);
        }
    }

    public void testRunWithListingLeaseNotifiesListenerWhenLeaseCloseThrowsError() {
        AtomicInteger failures = new AtomicInteger();
        AtomicReference<Exception> seenFailure = new AtomicReference<>();
        AtomicInteger leaseClosed = new AtomicInteger();
        Releasable throwingLease = () -> {
            leaseClosed.incrementAndGet();
            throw new AssertionError("lease close error");
        };
        IllegalStateException bodyFailure = new IllegalStateException("body boom");
        AssertionError thrown = expectThrows(
            AssertionError.class,
            () -> FileSplitProvider.runWithListingLease(
                Runnable::run,
                null,
                () -> false,
                null,
                throwingLease,
                ActionListener.wrap(r -> fail("must not succeed"), e -> {
                    failures.incrementAndGet();
                    seenFailure.set(e);
                }),
                claimLease -> { throw bodyFailure; }
            )
        );
        assertEquals("lease close error", thrown.getMessage());
        assertEquals("listing lease must close once", 1, leaseClosed.get());
        assertEquals("listener.onFailure must still be invoked when lease.close throws Error", 1, failures.get());
        assertSame(bodyFailure, seenFailure.get());
        assertEquals(1, bodyFailure.getSuppressed().length);
        assertSame(thrown, bodyFailure.getSuppressed()[0]);
    }

    public void testStrictResidencyDirectRefillRetainsStatefulPageWithoutReinvokingSlot() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            // Subcase A: non-fan-out paged listing retains listed page in prefetched when resident + page > cap.
            List<StorageEntry> singlePrefixFiles = csvFiles(6);
            ListingWalkHarness innerSingle = new ListingWalkHarness(singlePrefixFiles, 2);
            Map<String, AtomicInteger> singleCounts = new ConcurrentHashMap<>();
            StorageProvider countingSingle = new CountingPagedStorageProvider(innerSingle, singleCounts);
            Settings settings = Settings.builder()
                .put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2)
                .put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2)
                .build();
            LimitedBreaker breaker = new LimitedBreaker("test-single", ByteSizeValue.ofMb(16));
            ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
            ExternalPlanningReservation.Run run = reservation.openRun();
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(settings);
                StorageProviderRegistry reg = registry(countingSingle)
            ) {
                FileSourceFactory factory = wiredFactory(reg, cache, settings);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(() -> false, run);
                SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
                assertNotNull(p1.resume());
                assertEquals(2, p1.splits().size());

                ExternalSliceQueue queue = new ExternalSliceQueue(
                    p1.splits(),
                    new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                    2,
                    0
                );
                queue.enableStrictResidency();
                factory.wirePagedRefill(queue, io);

                List<String> served = new ArrayList<>();
                try {
                    ExternalSplit first = queue.nextSplit();
                    assertNotNull(first);
                    served.add(((FileSplit) first).path().toString());
                    assertBusy(() -> assertTrue("direct background refill must retain page 2 in prefetched", queue.hasPrefetchedPage()));
                    assertEquals(1, queue.residentFiles());

                    while (true) {
                        ExternalSplit split = queue.nextSplit();
                        if (split != null) {
                            served.add(((FileSplit) split).path().toString());
                            continue;
                        }
                        ExternalSliceQueue.ListingState state = queue.listingState();
                        if (state.remaining() > 0) {
                            continue;
                        }
                        if (state.needsRefill() == false) {
                            break;
                        }
                        PlainActionFuture<Void> refill = new PlainActionFuture<>();
                        queue.refill(() -> false).addListener(refill);
                        refill.actionGet(10, TimeUnit.SECONDS);
                    }
                } finally {
                    queue.close();
                }
                assertEquals(singlePrefixFiles.stream().map(e -> e.path().toString()).toList(), served);
                singleCounts.forEach((k, v) -> assertEquals("page [" + k + "] must be listed once", 1, v.get()));
                assertEquals(0L, run.held());
                assertEquals(0L, breaker.getUsed());
            } finally {
                Releasables.close(run, reservation);
            }

            // Subcase B: fan-out SlotListingCoordinator retains listed page in prefetched without re-invoking exhausted slot.
            String recursivePattern = "s3://bucket/logs/" + "**/*.csv";
            List<StorageEntry> fanOutFiles = List.of(
                entry("s3://bucket/logs/d0/f0.csv"),
                entry("s3://bucket/logs/d0/f1.csv"),
                entry("s3://bucket/logs/d1/f2.csv"),
                entry("s3://bucket/logs/d1/f3.csv"),
                entry("s3://bucket/logs/d2/f4.csv"),
                entry("s3://bucket/logs/d2/f5.csv"),
                entry("s3://bucket/logs/d3/f6.csv"),
                entry("s3://bucket/logs/d3/f7.csv")
            );
            ListingWalkHarness innerFanOut = new ListingWalkHarness(fanOutFiles, 2);
            Map<String, AtomicInteger> fanOutCounts = new ConcurrentHashMap<>();
            StorageProvider countingFanOut = new CountingPagedStorageProvider(innerFanOut, fanOutCounts);
            LimitedBreaker fanOutBreaker = new LimitedBreaker("test-fanout", ByteSizeValue.ofMb(16));
            ExternalPlanningReservation fanOutReservation = new ExternalPlanningReservation(fanOutBreaker);
            ExternalPlanningReservation.Run fanOutRun = fanOutReservation.openRun();
            try (
                ExternalSourceCacheService cache = new ExternalSourceCacheService(settings);
                StorageProviderRegistry reg = registry(countingFanOut)
            ) {
                FileSourceFactory factory = wiredFactory(reg, cache, settings);
                FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", recursivePattern),
                    GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), recursivePattern),
                    Map.of(),
                    FFW,
                    PartitionMetadata.EMPTY,
                    List.of(),
                    ExternalSchema.EMPTY
                ).withPagedListing(true).withReducingScan(true).withLive(() -> false, fanOutRun);
                SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
                assertNotNull(p1.resume());
                assertTrue(p1.resume().hasFanOut());

                ExternalSliceQueue queue = new ExternalSliceQueue(
                    p1.splits(),
                    new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                    2,
                    0
                );
                queue.enableStrictResidency();
                factory.wirePagedRefill(queue, io);

                List<String> served = new ArrayList<>();
                try {
                    ExternalSplit first = queue.nextSplit();
                    assertNotNull(first);
                    served.add(((FileSplit) first).path().toString());
                    assertBusy(() -> assertTrue("fan-out refill must retain slot page in prefetched", queue.hasPrefetchedPage()));

                    while (true) {
                        ExternalSplit split = queue.nextSplit();
                        if (split != null) {
                            served.add(((FileSplit) split).path().toString());
                            continue;
                        }
                        ExternalSliceQueue.ListingState state = queue.listingState();
                        if (state.remaining() > 0) {
                            continue;
                        }
                        if (state.needsRefill() == false) {
                            break;
                        }
                        PlainActionFuture<Void> refill = new PlainActionFuture<>();
                        queue.refill(() -> false).addListener(refill);
                        refill.actionGet(10, TimeUnit.SECONDS);
                    }
                } finally {
                    queue.close();
                }
                assertEquals(fanOutFiles.stream().map(e -> e.path().toString()).toList(), served);
                assertEquals(
                    "slot d3 (deferred on cap while d2 was resident) must be listed exactly once",
                    1,
                    fanOutCounts.get("s3://bucket/logs/d3||true|null").get()
                );
                assertEquals(0L, fanOutRun.held());
                assertEquals(0L, fanOutBreaker.getUsed());
            } finally {
                Releasables.close(fanOutRun, fanOutReservation);
            }
        } finally {
            terminate(io);
        }
    }

    public void testNonStrictDirectRefillSamplesResidentFilesInsideIoCallback() throws Exception {
        List<StorageEntry> files = csvFiles(4);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        Settings settings = Settings.builder()
            .put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2)
            .put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 2)
            .build();
        LimitedBreaker breaker = new LimitedBreaker("test-ordinary-cap", ByteSizeValue.ofMb(16));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        ExecutorService io = Executors.newFixedThreadPool(2);
        AtomicReference<Runnable> queuedTask = new AtomicReference<>();
        CountDownLatch taskQueued = new CountDownLatch(1);
        Executor gatingIo = r -> {
            if (queuedTask.compareAndSet(null, r)) {
                taskQueued.countDown();
            } else {
                io.execute(r);
            }
        };
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(settings); StorageProviderRegistry reg = registry(harness)) {
            FileSourceFactory factory = wiredFactory(reg, cache, settings);
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = reducingPagedContext(PATTERN).withLive(() -> false, run);
            SplitDiscoveryResult p1 = discoverAsync(fsp, ctx, io);
            assertNotNull(p1.resume());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                1,
                0
            );
            assertFalse(queue.strictResidency());
            factory.wirePagedRefill(queue, gatingIo);

            List<String> served = new ArrayList<>();
            try {
                // First split drops residentFiles from 2 to 1 (<= lowWater=1) and schedules refill onto gatingIo.
                ExternalSplit s1 = queue.nextSplit();
                assertNotNull(s1);
                served.add(((FileSplit) s1).path().toString());
                assertTrue(taskQueued.await(10, TimeUnit.SECONDS));

                // Drain the last split of page 1 BEFORE the queued refill callback runs on gatingIo.
                ExternalSplit s2 = queue.nextSplit();
                assertNotNull(s2);
                served.add(((FileSplit) s2).path().toString());
                assertEquals(0, queue.residentFiles());

                // Run queued callback; it must sample residentFiles==0 inside the callback, so page 2 (2 files) fits cap 2.
                io.execute(queuedTask.get());
                while (true) {
                    ExternalSplit split = queue.nextSplit();
                    if (split != null) {
                        served.add(((FileSplit) split).path().toString());
                        continue;
                    }
                    ExternalSliceQueue.ListingState state = queue.listingState();
                    if (state.remaining() > 0) {
                        continue;
                    }
                    if (state.needsRefill() == false) {
                        break;
                    }
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                queue.close();
            }
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), served);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testMultiNodePagedRecursiveStartupAndRunWithinThreePageBudget() throws Exception {
        String recursivePattern = "s3://bucket/logs/" + "**/*.csv";
        List<StorageEntry> fanOutFiles = List.of(
            entry("s3://bucket/logs/d0/f0.csv"),
            entry("s3://bucket/logs/d0/f1.csv"),
            entry("s3://bucket/logs/d1/f2.csv"),
            entry("s3://bucket/logs/d1/f3.csv"),
            entry("s3://bucket/logs/d2/f4.csv"),
            entry("s3://bucket/logs/d2/f5.csv"),
            entry("s3://bucket/logs/d3/f6.csv"),
            entry("s3://bucket/logs/d3/f7.csv")
        );
        ListingWalkHarness inner = new ListingWalkHarness(fanOutFiles, 2);
        Map<String, AtomicInteger> pageCounts = new ConcurrentHashMap<>();
        Set<String> startedPrefixes = ConcurrentHashMap.newKeySet();
        AtomicInteger inFlightLists = new AtomicInteger();
        AtomicInteger peakInFlightLists = new AtomicInteger();
        AtomicInteger peakBuffered = new AtomicInteger();
        AtomicInteger peakCombined = new AtomicInteger();
        AtomicInteger reserveCalls = new AtomicInteger();
        AtomicInteger activeListedPageLeases = new AtomicInteger();
        AtomicInteger peakListedPageLeases = new AtomicInteger();
        AtomicReference<FileSplitProvider.SlotListingCoordinator> coordRef = new AtomicReference<>();
        AtomicReference<ExternalSliceQueue> queueRef = new AtomicReference<>();
        CountDownLatch d0Started = new CountDownLatch(1);
        CountDownLatch releaseD0 = new CountDownLatch(1);

        Runnable sampleBudget = () -> {
            FileSplitProvider.SlotListingCoordinator coord = coordRef.get();
            ExternalSliceQueue q = queueRef.get();
            int buffered = coord != null ? coord.bufferedSpeculativePageCount() : 0;
            int coordInFlight = coord != null ? coord.inFlightFolderCount() : 0;
            int qPages = q != null ? q.activePageCount() + (q.hasPrefetchedPage() ? 1 : 0) : 0;
            int inFlight = Math.max(inFlightLists.get(), coordInFlight);
            peakInFlightLists.accumulateAndGet(inFlight, Math::max);
            peakBuffered.accumulateAndGet(buffered, Math::max);
            peakCombined.accumulateAndGet(inFlight + buffered + qPages, Math::max);
        };

        StorageProvider gatedProvider = new CountingPagedStorageProvider(inner, pageCounts) {
            @Override
            public ListingPage listObjectsPage(StoragePath prefix, @Nullable String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                startedPrefixes.add(prefix.toString());
                inFlightLists.incrementAndGet();
                sampleBudget.run();
                try {
                    if (prefix.toString().endsWith("/d0") && token == null) {
                        d0Started.countDown();
                        awaitQuietly(releaseD0);
                    }
                    ListingPage page = super.listObjectsPage(prefix, namePrefix, recursive, token);
                    sampleBudget.run();
                    return page;
                } finally {
                    inFlightLists.decrementAndGet();
                }
            }
        };

        Settings settings = Settings.builder()
            .put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2)
            .put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 4)
            .build();
        LimitedBreaker breaker = new LimitedBreaker("test-pre-list-budget", ByteSizeValue.ofMb(16));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        PlanningMemory trackedMemory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable delegate = run.reservePage(bytes);
                if (reserveCalls.incrementAndGet() == 1) {
                    // First reservation is SlotListingCoordinator's slot-table entry; track page leases separately.
                    return delegate;
                }
                int active = activeListedPageLeases.incrementAndGet();
                peakListedPageLeases.accumulateAndGet(active, Math::max);
                AtomicBoolean released = new AtomicBoolean();
                return () -> {
                    try {
                        delegate.close();
                    } finally {
                        if (released.compareAndSet(false, true)) {
                            activeListedPageLeases.decrementAndGet();
                        }
                    }
                };
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(4);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(settings);
            StorageProviderRegistry reg = registry(gatedProvider)
        ) {
            FileSourceFactory factory = wiredFactory(reg, cache, settings);
            FileSplitProvider fsp = (FileSplitProvider) factory.splitProvider();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", recursivePattern),
                GlobExpander.truncatedFileListOf(List.of(fanOutFiles.get(0)), recursivePattern),
                Map.of(),
                FFW,
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY
            ).withPagedListing(true).withReducingScan(true).withSpeculativeLookAhead(false).withLive(() -> false, trackedMemory);

            PlainActionFuture<SplitDiscoveryResult> p1Future = new PlainActionFuture<>();
            fsp.discoverSplitsAsync(ctx, io, p1Future);

            // Startup BEFORE page 1 returns: only d0 is listed; no speculative look-ahead LISTs are submitted.
            assertTrue(d0Started.await(10, TimeUnit.SECONDS));
            sampleBudget.run();
            assertEquals("startup must issue at most 1 in-flight LIST before page 1 returns", 1, inFlightLists.get());
            assertEquals("only d0 may be listed before page 1 returns", Set.of("s3://bucket/logs/d0"), startedPrefixes);
            assertTrue("startup budget <= 3", peakCombined.get() <= 3);
            assertTrue("startup page leases <= 3", peakListedPageLeases.get() <= 3);

            releaseD0.countDown();
            SplitDiscoveryResult p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(p1.resume());
            assertTrue(p1.resume().hasFanOut());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
            coordRef.set(coord);
            assertEquals(0, coord.inFlightFolderCount());
            assertEquals(0, coord.bufferedSpeculativePageCount());
            sampleBudget.run();

            ExternalSliceQueue queue = new ExternalSliceQueue(
                p1.splits(),
                new ListingContinuation(ctx, p1.resume(), null, p1.planningReservation(), false),
                2,
                0
            );
            queueRef.set(queue);
            queue.enableStrictResidency();
            factory.wirePagedRefill(queue, io);
            queue.kickPrefetch();
            sampleBudget.run();

            List<String> served = new ArrayList<>();
            try {
                while (true) {
                    sampleBudget.run();
                    ExternalSplit split = queue.nextSplit();
                    if (split != null) {
                        served.add(((FileSplit) split).path().toString());
                        sampleBudget.run();
                        continue;
                    }
                    ExternalSliceQueue.ListingState state = queue.listingState();
                    if (state.remaining() > 0) {
                        continue;
                    }
                    if (state.needsRefill() == false) {
                        break;
                    }
                    PlainActionFuture<Void> refill = new PlainActionFuture<>();
                    queue.refill(() -> false).addListener(refill);
                    refill.actionGet(10, TimeUnit.SECONDS);
                    sampleBudget.run();
                }
            } finally {
                queue.close();
            }

            assertEquals("no speculative look-ahead LISTs allowed with allowSpeculativeLookAhead=false", 1, peakInFlightLists.get());
            assertEquals("no buffered speculative pages allowed", 0, peakBuffered.get());
            assertTrue("peak in-flight + buffered + queue pages must stay <= 3, got " + peakCombined.get(), peakCombined.get() <= 3);
            assertTrue("peak listed page leases must stay <= 3, got " + peakListedPageLeases.get(), peakListedPageLeases.get() <= 3);
            assertEquals(0, activeListedPageLeases.get());
            assertEquals(fanOutFiles.stream().map(e -> e.path().toString()).toList(), served);
            for (int d = 0; d < 4; d++) {
                assertEquals("slot d" + d + " must be listed once", 1, pageCounts.get("s3://bucket/logs/d" + d + "||true|null").get());
            }
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    private static class CountingPagedStorageProvider implements StorageProvider {
        private final StorageProvider delegate;
        private final Map<String, AtomicInteger> pageCounts;

        private CountingPagedStorageProvider(StorageProvider delegate, Map<String, AtomicInteger> pageCounts) {
            this.delegate = delegate;
            this.pageCounts = pageCounts;
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
            return delegate.listChildren(prefix, limit);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
            return delegate.listObjects(prefix, recursive);
        }

        @Override
        public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
            return delegate.listObjects(directory, namePrefix, recursive);
        }

        @Override
        public ListingPage listObjectsPage(StoragePath prefix, @Nullable String namePrefix, boolean recursive, @Nullable String token)
            throws IOException {
            String key = prefix + "|" + namePrefix + "|" + recursive + "|" + token;
            pageCounts.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
            return delegate.listObjectsPage(prefix, namePrefix, recursive, token);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return delegate.newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return delegate.newObject(path, length);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return delegate.newObject(path, length, lastModified);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
            return delegate.newObject(path, length, lastModified, version);
        }

        @Override
        public StorageEntry objectMetadata(StoragePath path) throws IOException {
            return delegate.objectMetadata(path);
        }

        @Override
        public boolean exists(StoragePath path) throws IOException {
            return delegate.exists(path);
        }

        @Override
        public List<String> supportedSchemes() {
            return delegate.supportedSchemes();
        }

        @Override
        public boolean supportsStableMetadata() {
            return delegate.supportsStableMetadata();
        }

        @Override
        public boolean listsInKeyOrder() {
            return delegate.listsInKeyOrder();
        }

        @Override
        public boolean supportsDurableContinuation() {
            return delegate.supportsDurableContinuation();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private static PlanningMemory strictSingleCloseMemory(ExternalPlanningReservation.Run run, List<AtomicInteger> releaseCounts) {
        return new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable inner = run.reservePage(bytes);
                AtomicInteger count = new AtomicInteger();
                releaseCounts.add(count);
                return () -> {
                    int n = count.incrementAndGet();
                    if (n > 1) {
                        throw new AssertionError("duplicate close (" + n + ")");
                    }
                    inner.close();
                };
            }
        };
    }

    private static PlanningMemory countingReserveMemory(ExternalPlanningReservation.Run run, AtomicInteger reserveCalls) {
        return new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                reserveCalls.incrementAndGet();
                return run.reservePage(bytes);
            }
        };
    }

    private static PlanningMemory nthReserveThrowingMemory(
        ExternalPlanningReservation.Run run,
        int throwingCall,
        AtomicInteger closeCount,
        String errorMessage
    ) {
        AtomicInteger calls = new AtomicInteger();
        return new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                Releasable inner = run.reservePage(bytes);
                if (calls.incrementAndGet() == throwingCall) {
                    return () -> {
                        closeCount.incrementAndGet();
                        inner.close();
                        throw new RuntimeException(errorMessage);
                    };
                }
                return inner;
            }
        };
    }

    private static ActionListener<SplitDiscoveryResult> countingAsyncListener(
        PlainActionFuture<SplitDiscoveryResult> future,
        AtomicInteger responses,
        AtomicInteger failures
    ) {
        return ActionListener.wrap(r -> {
            responses.incrementAndGet();
            future.onResponse(r);
        }, e -> {
            failures.incrementAndGet();
            future.onFailure(e);
        });
    }

    private static SplitDiscoveryContext fanOutAsyncContext(
        String pattern,
        List<StorageEntry> seedEntries,
        List<StorageEntry> partitionEntries,
        boolean fanOut,
        PlanningMemory memory
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", pattern),
            GlobExpander.truncatedFileListOf(seedEntries, pattern),
            Map.of(),
            FFW,
            fanOut ? HivePartitionDetector.INSTANCE.detect(partitionEntries, w -> {}) : null,
            List.of(),
            ExternalSchema.EMPTY,
            ExternalSchema.EMPTY,
            1 << 20,
            () -> false,
            null,
            Set.of(),
            Set.of(),
            FormatReader.NO_LIMIT,
            null,
            fanOut ? 2 : 1,
            TransportVersion.current(),
            false
        ).withPagedListing(true).withReducingScan(fanOut).withLive(() -> false, memory);
    }

    private static FormatReaderRegistry parquetFormats(RangeAwareFormatReader reader) {
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy("parquet", (s, bf) -> reader, Settings.EMPTY, null);
        formats.byName("parquet");
        return formats;
    }

    private static SplitDiscoveryContext parquetPagedContext(
        String pattern,
        StorageEntry sampleEntry,
        java.util.function.BooleanSupplier isCancelled,
        PlanningMemory memory,
        int taskConcurrency
    ) {
        return parquetPagedContext(pattern, sampleEntry, isCancelled, memory, taskConcurrency, true);
    }

    private static SplitDiscoveryContext parquetPagedContext(
        String pattern,
        StorageEntry sampleEntry,
        java.util.function.BooleanSupplier isCancelled,
        PlanningMemory memory,
        int taskConcurrency,
        boolean filteredLimit
    ) {
        SplitDiscoveryContext base = rangeAwareContext(
            pattern,
            GlobExpander.truncatedFileListOf(List.of(sampleEntry), pattern),
            FFW,
            filteredLimit
        );
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", pattern),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            isCancelled,
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            FormatReader.NO_LIMIT,
            null,
            taskConcurrency,
            TransportVersion.current(),
            filteredLimit
        ).withPagedListing(true).withLive(isCancelled, memory);
    }

    private static PlanningMemory trackingPageMemory(
        ExternalPlanningReservation.Run run,
        List<AtomicInteger> releaseCounts,
        AtomicInteger trips
    ) {
        return new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                try {
                    Releasable inner = run.reservePage(bytes);
                    AtomicInteger count = new AtomicInteger();
                    releaseCounts.add(count);
                    return () -> {
                        count.incrementAndGet();
                        inner.close();
                    };
                } catch (CircuitBreakingException e) {
                    trips.incrementAndGet();
                    throw e;
                }
            }
        };
    }

    private static RangeAwareFormatReader parallelBarrierReader(CountDownLatch entered, AtomicBoolean timedOut) {
        return barrierRangeReader(() -> {
            entered.countDown();
            try {
                if (entered.await(3, TimeUnit.SECONDS) == false) {
                    timedOut.set(true);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                timedOut.set(true);
            }
        });
    }

    private static RangeAwareFormatReader barrierRangeReader(Runnable onDiscover) {
        return countingRowCountRangeReader("parquet", ".parquet", onDiscover, 10L);
    }

    private static FormatReaderRegistry rangeFormats(String formatName, String ext, RangeAwareFormatReader reader) {
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy(formatName, (s, bf) -> reader, Settings.EMPTY, null);
        formats.registerExtension(ext, formatName);
        formats.byName(formatName);
        return formats;
    }

    private static RangeAwareFormatReader countingRowCountRangeReader(String formatName, String ext, Runnable onDiscover, long rows) {
        List<SplitRange> ranges = List.of(new SplitRange(0, 2000, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rows)));
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                onDiscover.run();
                return ranges;
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException();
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
                return formatName;
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(ext);
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    public void testParquetReducingScanPagesViaPlanSplitsAsyncWithBoundedMemory() throws Exception {
        String parquetPattern = "s3://bucket/logs/*.parquet";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/part-0.parquet"),
            entry("s3://bucket/logs/part-1.parquet"),
            entry("s3://bucket/logs/part-2.parquet"),
            entry("s3://bucket/logs/part-3.parquet")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(1024L * 1024L));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
        PlanningMemory countingMemory = trackingPageMemory(run, releaseCounts, new AtomicInteger());
        CountDownLatch bothEntered = new CountDownLatch(2);
        AtomicBoolean timedOut = new AtomicBoolean(false);
        RangeAwareFormatReader barrierReader = parallelBarrierReader(bothEntered, timedOut);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider fsp = warmProvider(reg, null, parquetFormats(barrierReader), FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE);
            SplitDiscoveryContext ctx = parquetPagedContext(parquetPattern, files.get(0), () -> false, countingMemory, 2, false)
                .withReducingScan(true);

            SplitDiscoveryResult page1 = discoverAsync(fsp, ctx, io);
            assertFalse("reducer must plan page files in parallel without serial deadlock", timedOut.get());
            assertEquals(0, bothEntered.getCount());
            assertNotNull("Parquet coordinator reducer must page", page1.resume());
            assertEquals(1, harness.listObjectPages());
            assertEquals(2, page1.splits().size());
            assertTrue("page 1 reservation must be held before release", run.held() > 0);
            Releasables.close(page1.planningReservation());
            assertEquals("closing page 1 reservation must drop held to 0", 0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testParquetAndOrcSafeLimitShapesPageAndDropResumeOnCoveredPageOne() throws Exception {
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            for (String format : List.of("parquet", "orc")) {
                String ext = "." + format;
                String pattern = "s3://bucket/logs/*" + ext;
                List<StorageEntry> files = numberedEntries("s3://bucket/logs/part-", ext, 4);
                FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern);
                ListingWalkHarness harness = new ListingWalkHarness(files, 2);
                AtomicInteger opened = new AtomicInteger();
                LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(1024L * 1024L));
                ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
                ExternalPlanningReservation.Run run = reservation.openRun();
                PlanningMemory memory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), new AtomicInteger());
                try (
                    ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
                    StorageProviderRegistry reg = registry(harness)
                ) {
                    FileSplitProvider fsp = rangeLimitProvider(reg, cache, Settings.EMPTY, format, ext, opened, 50L);
                    SplitDiscoveryContext limitCtx = limitDiscoveryContext(format, pattern, sample, FFW, Set.of(), 10, 2).withLive(
                        () -> false,
                        memory
                    );
                    assertTrue(format + " unfiltered LIMIT must page", fsp.listingShapeAllowsPaging(limitCtx));

                    SplitDiscoveryResult cold = discoverAsync(fsp, limitCtx, io);
                    assertNull(format + " covered Page 1 must drop ListingResume", cold.resume());
                    assertEquals(1, harness.listObjectPages());
                    assertTrue(cold.splits().size() >= 1 && cold.splits().size() <= 2);
                    assertEquals(cold.splits().size(), opened.get());
                    Releasables.close(cold.planningReservation());
                    assertEquals(0L, run.held());
                    assertEquals(0L, breaker.getUsed());

                    // The second footer is opened only if its gather slot starts before the first covers the LIMIT, and the
                    // reader has no footer cache, so each run may plan one or two files independently.
                    int openedBeforeWarm = opened.get();
                    SplitDiscoveryResult warm = discoverAsync(fsp, limitCtx, io);
                    assertNull(format + " warm covered Page 1 must drop ListingResume", warm.resume());
                    assertEquals(1, harness.listObjectPages());
                    assertTrue(warm.splits().size() >= 1 && warm.splits().size() <= 2);
                    assertEquals(warm.splits().size(), opened.get() - openedBeforeWarm);
                    Releasables.close(warm.planningReservation());
                    assertEquals("warm CachedListingPager fanOut must close with zero leaked reservations", 0L, run.held());
                    assertEquals(0L, breaker.getUsed());

                    // MV_EXPAND | LIMIT & skip_row | LIMIT wave Page 1.
                    List<StorageEntry> waveFiles = numberedEntries("s3://bucket/wave/part-", ext, 6);
                    String wavePattern = "s3://bucket/wave/*" + ext;
                    FileList waveSample = GlobExpander.truncatedFileListOf(List.of(waveFiles.get(0)), wavePattern);
                    for (boolean skipRow : new boolean[] { false, true }) {
                        ListingWalkHarness waveHarness = new ListingWalkHarness(waveFiles, 4);
                        AtomicInteger waveOpened = new AtomicInteger();
                        Map<String, Object> cfg = skipRow ? Map.of("schema_resolution", "first_file_wins", "error_mode", "skip_row") : FFW;
                        try (
                            ExternalSourceCacheService wCache = new ExternalSourceCacheService(CACHE_SETTINGS);
                            StorageProviderRegistry wReg = registry(waveHarness)
                        ) {
                            FileSplitProvider wFsp = rangeLimitProvider(wReg, wCache, Settings.EMPTY, format, ext, waveOpened, 50L);
                            SplitDiscoveryContext waveCtx = limitDiscoveryContext(
                                format,
                                wavePattern,
                                waveSample,
                                cfg,
                                Set.of(),
                                skipRow ? 10 : FormatReader.NO_LIMIT,
                                2
                            );
                            assertTrue(wFsp.listingShapeAllowsPaging(waveCtx));
                            SplitDiscoveryResult waveP1 = discoverAsync(wFsp, waveCtx, io);
                            assertNotNull(waveP1.resume());
                            assertEquals(1, waveHarness.listObjectPages());
                            assertEquals("non-budget LIMIT wave must open only taskConcurrency footers", 2, waveOpened.get());
                            assertEquals(4, waveP1.splits().size());
                            Releasables.close(waveP1.planningReservation(), waveP1.resume().fanOut());

                            SplitDiscoveryResult waveWarm = discoverAsync(wFsp, waveCtx, io);
                            assertNotNull(waveWarm.resume());
                            assertEquals("warm repeat must pay 0 LISTs", 1, waveHarness.listObjectPages());
                            Releasables.close(waveWarm.planningReservation(), waveWarm.resume().fanOut());
                        }
                    }

                    // Pure _file.name hint on flat Parquet/ORC glob pages with 1 LIST cold + 0 LIST warm repeat.
                    String metaPattern = "s3://bucket/meta/*" + ext;
                    List<StorageEntry> metaFiles = List.of(
                        entry("s3://bucket/meta/a0" + ext),
                        entry("s3://bucket/meta/a1" + ext),
                        entry("s3://bucket/meta/b0" + ext),
                        entry("s3://bucket/meta/b1" + ext)
                    );
                    FileList metaSample = GlobExpander.truncatedFileListOf(List.of(metaFiles.get(0)), metaPattern);
                    ListingWalkHarness metaHarness = new ListingWalkHarness(metaFiles, 2);
                    try (
                        ExternalSourceCacheService mCache = new ExternalSourceCacheService(CACHE_SETTINGS);
                        StorageProviderRegistry mReg = registry(metaHarness)
                    ) {
                        FileSplitProvider mFsp = rangeLimitProvider(mReg, mCache, Settings.EMPTY, format, ext, new AtomicInteger(), 50L);
                        SplitDiscoveryContext metaCtx = limitDiscoveryContext(
                            format,
                            metaPattern,
                            metaSample,
                            FFW,
                            List.of(fileNameLike("a*")),
                            Set.of(FileMetadataColumns.NAME),
                            10,
                            2
                        );
                        assertTrue(mFsp.listingShapeAllowsPaging(metaCtx));
                        SplitDiscoveryResult mCold = discoverAsync(mFsp, metaCtx, io);
                        assertNull(mCold.resume());
                        assertEquals(1, metaHarness.listObjectPages());
                        assertTrue(mCold.splits().size() >= 1 && mCold.splits().size() <= 2);
                        Releasables.close(mCold.planningReservation());

                        SplitDiscoveryResult mWarm = discoverAsync(mFsp, metaCtx, io);
                        assertNull(mWarm.resume());
                        assertEquals(1, metaHarness.listObjectPages());
                        Releasables.close(mWarm.planningReservation());
                    }
                } finally {
                    Releasables.close(run, reservation);
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testParquetCoveredPageOneClosesWarmCachedListingPager() throws Exception {
        String pattern = "s3://bucket/warm/*.parquet";
        int totalEntries = FileSplitProvider.SYNTHETIC_PAGE_SIZE + 50;
        List<StorageEntry> entries = numberedEntries("s3://bucket/warm/part-", ".parquet", totalEntries);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(entries.get(0)), pattern);
        ListingCacheKey key = DatasetListingService.listingCacheKey(
            pattern,
            StoragePath.of(pattern),
            "",
            "",
            null,
            FFW,
            ListingExtents.UNBOUNDED,
            null
        );
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofBytes(4L * 1024L * 1024L));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        List<AtomicInteger> releaseCounts = Collections.synchronizedList(new ArrayList<>());
        PlanningMemory memory = trackingPageMemory(run, releaseCounts, new AtomicInteger());
        ListingWalkHarness harness = new ListingWalkHarness(entries, 64);
        ExecutorService io = Executors.newFixedThreadPool(2);
        Settings warmCacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(warmCacheSettings);
            StorageProviderRegistry reg = registry(harness)
        ) {
            long gen = cache.captureListingGeneration(key);
            assertTrue(cache.publishPrefixListingIfLonger(key, entries, "tail", totalEntries, gen) > 0);
            AtomicInteger opened = new AtomicInteger();
            FileSplitProvider fsp = rangeLimitProvider(reg, cache, Settings.EMPTY, "parquet", ".parquet", opened, 50L);

            // Uncovered control (> SYNTHETIC_PAGE_SIZE entries): slice 1 returns a pager-backed resume.
            SplitDiscoveryContext uncoveredCtx = limitDiscoveryContext("parquet", pattern, sample, FFW, Set.of(), 100_000, 2).withLive(
                () -> false,
                memory
            );
            SplitDiscoveryResult uncovered = discoverAsync(fsp, uncoveredCtx, io);
            assertNotNull("uncovered slice 1 must return a pager-backed resume", uncovered.resume());
            assertNotNull("uncovered resume must carry CachedListingPager fanOut", uncovered.resume().fanOut());
            assertEquals(FileSplitProvider.SYNTHETIC_PAGE_SIZE, uncovered.resume().slotIndex());
            assertEquals(FileSplitProvider.SYNTHETIC_PAGE_SIZE, uncovered.splits().size());
            Releasables.close(uncovered.planningReservation(), uncovered.resume().fanOut());
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());

            // Covered case: slice 1 covers LIMIT 10 -> resume == null and snapshotLease closed once.
            opened.set(0);
            SplitDiscoveryContext coveredCtx = limitDiscoveryContext("parquet", pattern, sample, FFW, Set.of(), 10, 2).withLive(
                () -> false,
                memory
            );
            SplitDiscoveryResult warm = discoverAsync(fsp, coveredCtx, io);
            assertNull("covered Page 1 on multi-slice CachedListingPager must drop resume", warm.resume());
            assertEquals(0, harness.listObjectPages());
            assertTrue(warm.splits().size() >= 1 && warm.splits().size() < FileSplitProvider.SYNTHETIC_PAGE_SIZE);
            assertEquals(warm.splits().size(), opened.get());
            Releasables.close(warm.planningReservation());
            assertEquals("multi-slice CachedListingPager fanOut must close with zero leaked reservations", 0L, run.held());
            assertEquals(0L, breaker.getUsed());
            assertFalse(releaseCounts.isEmpty());
            for (AtomicInteger count : releaseCounts) {
                assertEquals("each reservation lease must close exactly once", 1, count.get());
            }
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    public void testWarmCachedListingPagerConcurrentCloseDuringDemandRefill() throws Exception {
        List<StorageEntry> files = csvFiles(1505);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        Settings largeCacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "32mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            withCachedEnv(largeCacheSettings, harness, (cache, reg, fsp) -> {
                ListingCacheKey key = defaultPrefixKey();
                long gen = cache.captureListingGeneration(key);
                assertTrue(cache.publishPrefixListingIfLonger(key, files.subList(0, 1500), "1500", 1500, gen) > 0);
                SplitDiscoveryContext page1Ctx = reducingPagedContext(PATTERN);

                // 1. Pager closed right after initial throwIfCancelled returns false (TOCTOU before snapshot check).
                SplitDiscoveryResult page1 = discoverAsync(fsp, page1Ctx, io);
                assertNotNull(page1.resume());
                assertNotNull(page1.resume().fanOut());
                AtomicBoolean firstCancelRead = new AtomicBoolean(true);
                PlainActionFuture<FileSplitProvider.ListedPage> beforeFuture = new PlainActionFuture<>();
                fsp.listListingPageAsync(page1Ctx.withResume(page1.resume()).withLive(() -> {
                    if (firstCancelRead.compareAndSet(true, false)) {
                        Releasables.close(page1.resume().fanOut());
                        return false;
                    }
                    return true;
                }, PlanningMemory.NONE), -1, io, null, null, beforeFuture);
                Exception beforeErr = expectThrows(Exception.class, () -> beforeFuture.actionGet(10, TimeUnit.SECONDS));
                assertNotNull(
                    "cancelled concurrent pager close before reserve must surface TaskCancelledException",
                    ExceptionsHelper.unwrap(beforeErr, TaskCancelledException.class)
                );
                Releasables.close(page1.planningReservation());

                // 2. Pager closed concurrently during reservePage with cancellation throws TaskCancelledException.
                SplitDiscoveryResult page1Mid = discoverAsync(fsp, page1Ctx, io);
                assertNotNull(page1Mid.resume());
                AtomicBoolean cancelledMid = new AtomicBoolean(false);
                PlanningMemory closeDuringReserve = new PlanningMemory() {
                    @Override
                    public void reserve(long bytes) {}

                    @Override
                    public Releasable reservePage(long bytes) {
                        cancelledMid.set(true);
                        Releasables.close(page1Mid.resume().fanOut());
                        return () -> {};
                    }
                };
                PlainActionFuture<FileSplitProvider.ListedPage> midFuture = new PlainActionFuture<>();
                fsp.listListingPageAsync(
                    page1Ctx.withResume(page1Mid.resume()).withLive(cancelledMid::get, closeDuringReserve),
                    -1,
                    io,
                    null,
                    null,
                    midFuture
                );
                Exception midErr = expectThrows(Exception.class, () -> midFuture.actionGet(10, TimeUnit.SECONDS));
                assertNotNull(
                    "cancelled concurrent pager close mid-reserve must surface TaskCancelledException",
                    ExceptionsHelper.unwrap(midErr, TaskCancelledException.class)
                );
                Releasables.close(page1Mid.planningReservation());

                // 3. Genuine uncancelled misuse of a closed pager still surfaces IllegalStateException.
                PlainActionFuture<FileSplitProvider.ListedPage> misuseFuture = new PlainActionFuture<>();
                fsp.listListingPageAsync(
                    page1Ctx.withResume(page1Mid.resume()).withLive(() -> false, PlanningMemory.NONE),
                    -1,
                    io,
                    null,
                    null,
                    misuseFuture
                );
                IllegalStateException misuse = expectThrows(
                    IllegalStateException.class,
                    () -> misuseFuture.actionGet(10, TimeUnit.SECONDS)
                );
                assertTrue(misuse.getMessage().contains("cached listing pager closed"));
            });
        } finally {
            terminate(io);
        }
    }

    public void testDenseLimitFirstPageCapTripFallsBackToBoundedEagerWhileRefillEnforcesCap() throws Exception {
        String pattern = "s3://bucket/dense/*.parquet";
        List<StorageEntry> files = numberedEntries("s3://bucket/dense/part-", ".parquet", 8);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern);
        Settings settings = Settings.builder()
            .put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), 2)
            .put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 4)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            // Cold dense LIMIT 10 with provider page=5 > max_discovered_files=4 falls back to bounded 2-file prefix.
            for (boolean async : new boolean[] { false, true }) {
                ListingWalkHarness harness = new ListingWalkHarness(files, 5);
                AtomicInteger opened = new AtomicInteger();
                try (
                    ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY);
                    StorageProviderRegistry reg = registry(harness, settings)
                ) {
                    FileSplitProvider fsp = rangeLimitProvider(reg, cache, settings, "parquet", ".parquet", opened, 5L);
                    SplitDiscoveryContext ctx = limitDiscoveryContext("parquet", pattern, sample, FFW, Set.of(), 10, 2);
                    SplitDiscoveryResult res = async ? discoverAsync(fsp, ctx, io) : fsp.discoverSplits(ctx);
                    assertNull("bounded fallback covering LIMIT 10 must drop resume", res.resume());
                    assertEquals(2, res.splits().size());
                    assertEquals(2, opened.get());
                    Releasables.close(res.planningReservation());
                }
            }

            // Refill control: Page 1 sparse (3 files * 1 row < 10) pages; Page 2 refill trips cumulative cap 4.
            for (boolean async : new boolean[] { false, true }) {
                ListingWalkHarness harness = new ListingWalkHarness(files, 3);
                AtomicInteger opened = new AtomicInteger();
                try (
                    ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY);
                    StorageProviderRegistry reg = registry(harness, settings)
                ) {
                    FileSplitProvider fsp = rangeLimitProvider(reg, cache, settings, "parquet", ".parquet", opened, 1L);
                    SplitDiscoveryContext ctx = limitDiscoveryContext("parquet", pattern, sample, FFW, Set.of(), 10, 2);
                    SplitDiscoveryResult p1 = async ? discoverAsync(fsp, ctx, io) : fsp.discoverSplits(ctx);
                    assertNotNull(p1.resume());
                    assertEquals(3, p1.splits().size());
                    SplitDiscoveryContext refillCtx = ctx.withResume(p1.resume());
                    Exception capTrip = expectThrows(Exception.class, () -> {
                        if (async) {
                            discoverAsync(fsp, refillCtx, io);
                        } else {
                            fsp.discoverSplits(refillCtx);
                        }
                    });
                    assertTrue(capTrip.getMessage().contains("esql.external.max_discovered_files"));
                    Releasables.close(p1.planningReservation(), p1.resume().fanOut());
                }
            }
        } finally {
            terminate(io);
        }
    }

    private static List<StorageEntry> numberedEntries(String prefix, String ext, int count) {
        List<StorageEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            entries.add(entry(String.format(Locale.ROOT, "%s%04d%s", prefix, i, ext)));
        }
        return entries;
    }

    private static FileSplitProvider rangeLimitProvider(
        StorageProviderRegistry reg,
        ExternalSourceCacheService cache,
        Settings settings,
        String format,
        String ext,
        AtomicInteger opened,
        long rowsPerFile
    ) {
        DatasetListingService ls = new DatasetListingService(settings, cache, null, null, null);
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            reg,
            rangeFormats(format, ext, countingRowCountRangeReader(format, ext, opened::incrementAndGet, rowsPerFile)),
            settings,
            null,
            ls,
            null,
            null
        );
    }

    private static SplitDiscoveryContext limitDiscoveryContext(
        String format,
        String pattern,
        FileList fileList,
        Map<String, Object> config,
        Set<String> metadataCols,
        int rowLimit,
        int concurrency
    ) {
        return limitDiscoveryContext(format, pattern, fileList, config, List.of(), metadataCols, rowLimit, concurrency);
    }

    private static SplitDiscoveryContext limitDiscoveryContext(
        String format,
        String pattern,
        FileList fileList,
        Map<String, Object> config,
        List<Expression> filterHints,
        Set<String> metadataCols,
        int rowLimit,
        int concurrency
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), format, pattern),
            fileList,
            Map.of(),
            config,
            PartitionMetadata.EMPTY,
            filterHints,
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            metadataCols,
            null,
            rowLimit,
            null,
            concurrency,
            TransportVersion.current(),
            false
        ).withPagedListing(true);
    }

    private static List<String> drainAsync(
        FileSplitProvider provider,
        SplitDiscoveryContext ctx,
        ExecutorService io,
        @Nullable AtomicInteger pagesOut
    ) {
        List<String> all = new ArrayList<>();
        PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
        provider.discoverSplitsAsync(ctx, io, first);
        SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
        Releasable fanOut = cur.resume() != null && cur.resume().fanOut() instanceof Releasable r ? r : null;
        try {
            while (true) {
                if (pagesOut != null) {
                    pagesOut.incrementAndGet();
                }
                all.addAll(drainAll(cur));
                Releasables.close(cur.planningReservation());
                if (cur.resume() == null) {
                    break;
                }
                PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx.withResume(cur.resume()), io, next);
                cur = next.actionGet(10, TimeUnit.SECONDS);
            }
        } finally {
            Releasables.close(fanOut);
        }
        return all;
    }

    private static final class RecordingPageHarness extends DelegatingStorageProvider {
        private final ListingWalkHarness delegate;
        private final List<StoragePath> listedPageDirs = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger listChildrenCalls = new AtomicInteger();

        RecordingPageHarness(ListingWalkHarness delegate) {
            this.delegate = delegate;
        }

        @Override
        protected StorageProvider delegate() {
            return delegate;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int maxChildren) throws IOException {
            listChildrenCalls.incrementAndGet();
            return delegate.listChildren(prefix, maxChildren);
        }

        @Override
        public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
            throws IOException {
            listedPageDirs.add(dir);
            return delegate.listObjectsPage(dir, namePrefix, recursive, token);
        }

        int listChildrenCalls() {
            return listChildrenCalls.get();
        }

        List<StoragePath> listedPageDirs() {
            return List.copyOf(listedPageDirs);
        }

        void clearListedPageDirs() {
            listedPageDirs.clear();
        }
    }

    private static PartitionMetadata regionYearSchema() {
        return new PartitionMetadata(Map.of("region", DataType.KEYWORD, "year", DataType.INTEGER), Map.of());
    }

    private static FileSplitProvider providerWithSettings(StorageProviderRegistry registry, Settings settings) {
        return new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
    }

    private static Expression intGte(String field, int value) {
        FieldAttribute attr = new FieldAttribute(
            Source.EMPTY,
            field,
            new EsField(field, DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        return new GreaterThanOrEqual(Source.EMPTY, attr, new Literal(Source.EMPTY, value, DataType.INTEGER));
    }

    private static Expression stringIn(String field, List<String> values) {
        FieldAttribute attr = new FieldAttribute(
            Source.EMPTY,
            field,
            new EsField(field, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        List<Expression> literals = new ArrayList<>(values.size());
        for (String v : values) {
            literals.add(new Literal(Source.EMPTY, new BytesRef(v), DataType.KEYWORD));
        }
        return new In(Source.EMPTY, attr, literals);
    }

    public void testPostWalkHiveLimitStopsAtSurvivorZeroWithoutSpeculativeLists() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        for (int y = 2023; y <= 2024; y++) {
            files.add(entry("s3://bucket/logs/year=" + y + "/part=0/drop.csv"));
        }
        for (int p = 0; p < 4; p++) {
            for (int i = 0; i < 3; i++) {
                files.add(entry("s3://bucket/logs/year=2025/part=" + p + "/file-" + i + ".csv"));
            }
        }
        ListingWalkHarness base = new ListingWalkHarness(files, 2);
        RecordingPageHarness harness = new RecordingPageHarness(base);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = providerWithSettings(registry, settings);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(2)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025), intGte("part", 0)))
                .withPagedListing(true);
            assertTrue(provider.listingShapeAllowsPaging(ctx));

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull("multi-survivor Hive LIMIT must page", page1.resume());
            assertEquals(
                List.of("s3://bucket/logs/year=2025/part=0/file-0.csv", "s3://bucket/logs/year=2025/part=0/file-1.csv"),
                drainAll(page1)
            );
            // Only survivor 0 was probed during survivor discovery and reused directly: zero LISTs on part=1..3.
            assertEquals(
                "LIMIT must issue only the single reused probe LIST on survivor 0",
                List.of(StoragePath.of("s3://bucket/logs/year=2025/part=0")),
                harness.listedPageDirs()
            );

            // Drain remaining pages and verify exact parity with eager discovery.
            List<String> paged = new ArrayList<>(drainAll(page1));
            Releasables.close(page1.planningReservation());
            Releasable fanOut = page1.resume().fanOut() instanceof Releasable r ? r : null;
            SplitDiscoveryResult cur = page1;
            try {
                while (cur.resume() != null) {
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(cur.resume()), io, next);
                    cur = next.actionGet(10, TimeUnit.SECONDS);
                    paged.addAll(drainAll(cur));
                    Releasables.close(cur.planningReservation());
                }
            } finally {
                Releasables.close(fanOut);
            }
            PlainActionFuture<SplitDiscoveryResult> eagerFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withPagedListing(false), io, eagerFuture);
            SplitDiscoveryResult eager = eagerFuture.actionGet(10, TimeUnit.SECONDS);
            assertEquals(drainAll(eager), paged);
            assertEquals(12, paged.size());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkTemplateLimitAndStatsPageSurvivors() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        for (String region : List.of("ap", "eu", "us", "zz")) {
            files.add(entry("s3://bucket/data/" + region + "/2024/drop.csv"));
            for (int i = 0; i < 3; i++) {
                files.add(entry("s3://bucket/data/" + region + "/2025/part-" + i + ".csv"));
            }
        }
        Map<String, Object> templateConfig = Map.of(
            "schema_resolution",
            "first_file_wins",
            "partition_detection",
            "template",
            "partition_path",
            "{region}/{year}",
            "partition_types",
            "region:keyword, year:integer"
        );
        ListingWalkHarness base = new ListingWalkHarness(files, 2);
        RecordingPageHarness harness = new RecordingPageHarness(base);
        Settings settings = Settings.builder()
            .put("esql.external.max_concurrent_requests", 3)
            .put("esql.external.paged_reducers", true)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = providerWithSettings(registry, settings);
            String pattern = "s3://bucket/data/*/*/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            SplitDiscoveryContext limitCtx = new SplitDiscoveryContext(
                meta,
                sample,
                templateConfig,
                regionYearSchema(),
                List.of(stringIn("region", List.of("ap", "eu", "us")), yearEquals(2025))
            ).withPagedListing(true);
            assertTrue("TEMPLATE walk must be eligible for post-walk paging", provider.listingShapeAllowsPaging(limitCtx));

            // 1. TEMPLATE LIMIT stops after survivor 0 Page 1 with zero speculative LISTs on later survivors.
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(limitCtx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            assertEquals(List.of("s3://bucket/data/ap/2025/part-0.csv", "s3://bucket/data/ap/2025/part-1.csv"), drainAll(page1));
            assertEquals(List.of(StoragePath.of("s3://bucket/data/ap/2025")), harness.listedPageDirs());
            Releasables.close(page1.planningReservation());
            if (page1.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }

            // 2. TEMPLATE STATS reducing scan drains all 9 surviving files across multiple pages matching eager parity.
            harness.clearListedPageDirs();
            SplitDiscoveryContext statsCtx = limitCtx.withReducingScan(true);
            AtomicInteger pages = new AtomicInteger();
            List<String> paged = drainAsync(provider, statsCtx, io, pages);
            assertTrue("expected multiple pages across template survivors, got " + pages.get(), pages.get() > 1);
            PlainActionFuture<SplitDiscoveryResult> eagerFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(statsCtx.withPagedListing(false), io, eagerFuture);
            assertEquals(drainAll(eagerFuture.actionGet(10, TimeUnit.SECONDS)), paged);
            assertEquals(9, paged.size());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkStatsReducerBoundsQueryHeld() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/year=2024/part=0/drop.csv"));
        for (int p = 0; p < 4; p++) {
            for (int i = 0; i < 16; i++) {
                files.add(entry("s3://bucket/logs/year=2025/part=" + p + "/file-" + i + ".csv"));
            }
        }
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        Settings settings = Settings.builder()
            .put("esql.external.max_concurrent_requests", 2)
            .put("esql.external.paged_reducers", true)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        AtomicLong held = new AtomicLong();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = providerWithSettings(registry, settings);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025), intGte("part", 0)))
                .withPagedListing(true)
                .withReducingScan(true)
                .withLive(() -> false, countingPageMemory(held));
            long fullDatasetBytes = 64L * FileList.LISTING_BYTES_PER_ENTRY;
            long peakHeld = 0L;
            List<String> all = new ArrayList<>();
            PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, first);
            SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
            Releasable fanOut = cur.resume() != null && cur.resume().fanOut() instanceof Releasable r ? r : null;
            try {
                while (true) {
                    peakHeld = Math.max(peakHeld, held.get());
                    all.addAll(drainAll(cur));
                    Releasables.close(cur.planningReservation());
                    if (cur.resume() == null) {
                        break;
                    }
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(cur.resume()), io, next);
                    cur = next.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                Releasables.close(fanOut);
            }
            assertEquals(64, all.size());
            assertTrue("expected bounded held < " + fullDatasetBytes + ", got " + peakHeld, peakHeld < fullDatasetBytes);
            assertEquals("all planning memory must release after EOF", 0L, held.get());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkSparseShouldFlattenFallsBackToEager() throws Exception {
        // One pruned dir and 20 tiny surviving dirs: PartitionPruningWalk.shouldFlatten returns true (gap = 19 - 1 > 0).
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/year=2024/part=0/drop.csv"));
        for (int p = 0; p < 20; p++) {
            files.add(entry("s3://bucket/logs/year=2025/part=" + p + "/f.csv"));
        }
        RecordingPageHarness harness = new RecordingPageHarness(new ListingWalkHarness(files, 10));
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025), intGte("part", 0)))
                .withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNull("sparse flatten fallback must complete eagerly", result.resume());
            assertEquals(20, result.splits().size());
            // One walk only (root + year=2025 + optional peek), never a second redundant walk.
            assertTrue("expected no rewalk listChildren calls, got " + harness.listChildrenCalls(), harness.listChildrenCalls() <= 3);
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkStrayFileFailsClosedOnLaterSurvivor() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/drop.csv"),
            entry("s3://bucket/logs/year=2025/a0.csv"),
            entry("s3://bucket/logs/year=2025/a1.csv"),
            entry("s3://bucket/logs/year=2026/b.csv")
        );
        ListingWalkHarness base = new ListingWalkHarness(files, 1);
        StorageEntry stray = entry("s3://bucket/logs/zz_unshaped/stray.csv");
        StorageProvider harness = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public void close() throws IOException {
                base.close();
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (token != null || dir.path().contains("year=2026")) {
                    return new ListingPage(List.of(stray), null);
                }
                return base.listObjectsPage(dir, namePrefix, recursive, null);
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = hiveYearSchema();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(intGte("year", 2025)))
                .withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());

            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            expectThrows(IllegalStateException.class, () -> page2Future.actionGet(10, TimeUnit.SECONDS));
            if (page1.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkBreakerAndCancellationRelease() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/drop.csv"),
            entry("s3://bucket/logs/year=2025/part=0/a.csv"),
            entry("s3://bucket/logs/year=2025/part=1/b.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());

            // 1. CircuitBreakingException on slot table reservation releases cleanly to 0 held.
            LimitedBreaker tightBreaker = new LimitedBreaker("post-walk-tight", ByteSizeValue.ofBytes(1L));
            ExternalPlanningReservation tight = new ExternalPlanningReservation(tightBreaker);
            try (ExternalPlanningReservation.Run run = tight.openRun()) {
                SplitDiscoveryContext cbeCtx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025)))
                    .withPagedListing(true)
                    .withLive(() -> false, run);
                PlainActionFuture<SplitDiscoveryResult> f = new PlainActionFuture<>();
                provider.discoverSplitsAsync(cbeCtx, io, f);
                expectThrows(CircuitBreakingException.class, () -> f.actionGet(10, TimeUnit.SECONDS));
                assertEquals(0L, tightBreaker.getUsed());
            }

            // 2. Cancellation before page 2 releases cleanly to 0 held.
            AtomicLong held = new AtomicLong();
            AtomicBoolean cancelled = new AtomicBoolean(false);
            SplitDiscoveryContext cancelCtx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025)))
                .withPagedListing(true)
                .withLive(cancelled::get, countingPageMemory(held));
            PlainActionFuture<SplitDiscoveryResult> p1 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(cancelCtx, io, p1);
            SplitDiscoveryResult page1 = p1.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());
            cancelled.set(true);
            PlainActionFuture<SplitDiscoveryResult> p2 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(cancelCtx.withResume(page1.resume()), io, p2);
            expectThrows(TaskCancelledException.class, () -> p2.actionGet(10, TimeUnit.SECONDS));
            if (page1.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
            assertEquals(0L, held.get());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkTypeWideningPageOneFallsBackToEager() throws Exception {
        // Pruned year=2023/month=abc widens month to KEYWORD in shadow values, while surviving year=2024 has only INTEGER months.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2023/month=abc/drop.csv"),
            entry("s3://bucket/logs/year=2024/month=1/a.csv"),
            entry("s3://bucket/logs/year=2024/month=2/b.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "month", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                sample,
                FFW,
                schema,
                List.of(intGte("year", 2024), stringIn("month", List.of("1", "2", "abc")))
            ).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNull("strict type mismatch against shadow KEYWORD must fall back eagerly on page 1", result.resume());
            assertEquals(2, result.splits().size());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkTypeWideningAndValueExcludedDriftFailClosed() throws Exception {
        // Value-excluded entry carrying month=abc must still be seen by validateWalkPage on both page 1 and continuation pages.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/month=1/drop.csv"),
            entry("s3://bucket/logs/year=2025/month=1/a0.csv"),
            entry("s3://bucket/logs/year=2025/month=1/a1.csv"),
            entry("s3://bucket/logs/year=2026/month=1/b.csv")
        );
        StorageEntry excludedWidener = entry("s3://bucket/logs/year=2024/month=abc/excluded.csv");
        ListingWalkHarness base = new ListingWalkHarness(files, 1);
        StorageProvider harness = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public void close() throws IOException {
                base.close();
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (token != null || dir.path().contains("year=2026")) {
                    return new ListingPage(List.of(files.get(2), excludedWidener), null);
                }
                return base.listObjectsPage(dir, namePrefix, recursive, null);
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "month", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                sample,
                FFW,
                schema,
                List.of(intGte("year", 2025), intGte("month", 0))
            ).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());

            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            expectThrows(IllegalStateException.class, () -> page2Future.actionGet(10, TimeUnit.SECONDS));
            if (page1.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
        } finally {
            terminate(io);
        }

        // Direct check: value-excluded entry still triggers page-1 validateWalkPage rejection.
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        GlobExpander.WalkFilterResult walkFiltered = GlobExpander.filterListingEntriesForWalk(
            List.of(files.get(1), excludedWidener),
            null,
            StoragePath.of("s3://bucket/logs/" + "**/*.csv").patternPrefix(),
            "**/*.csv",
            List.of(
                new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of(2025))
            ),
            partitionConfig,
            ExclusionConfig.fromConfig(FFW).compile(),
            PlanningMemory.NONE,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            0L,
            0L,
            0,
            new AtomicInteger(),
            null,
            true
        );
        assertEquals(1, walkFiltered.filtered().kept().size());
        assertEquals(2, walkFiltered.validationEntries().size());
        assertFalse(
            GlobExpander.validateWalkPage(
                walkFiltered.validationEntries(),
                partitionConfig,
                Set.of("year"),
                Map.of("year", DataType.INTEGER, "month", DataType.INTEGER)
            )
        );
    }

    public void testPostWalkLimitNeverProbesSecondSurvivor() throws Exception {
        // Wide pruned prefix keeps floorPrefix=true so non-reducing LIMIT stays paged with 1 file per survivor,
        // listing only survivor 0 once and never probing later survivors.
        List<StorageEntry> files = new ArrayList<>();
        for (int y = 1825; y < 2025; y++) {
            files.add(entry("s3://bucket/logs/year=" + y + "/drop.csv"));
        }
        files.add(entry("s3://bucket/logs/year=2025/a.csv"));
        files.add(entry("s3://bucket/logs/year=2026/b.csv"));
        files.add(entry("s3://bucket/logs/year=2027/c.csv"));
        RecordingPageHarness harness = new RecordingPageHarness(new ListingWalkHarness(files, 1000));
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(200)), pattern);
            PartitionMetadata schema = hiveYearSchema();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(intGte("year", 2025)))
                .withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull("wide pruned prefix must stay paged instead of eager flatten", result.resume());
            assertEquals(1, result.splits().size());
            assertEquals(1L, harness.listedPageDirs().stream().filter(d -> d.path().contains("year=2025")).count());
            assertTrue(
                "sequential LIMIT must never speculatively probe later survivors, got " + harness.listedPageDirs(),
                harness.listedPageDirs().stream().noneMatch(d -> d.path().contains("year=2026") || d.path().contains("year=2027"))
            );
            Releasables.close(result.planningReservation());
            if (result.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkProbeReservationReleasedOnFallbackAndCancel() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/year=2024/part=0/drop.csv"));
        for (int p = 0; p < 20; p++) {
            files.add(entry("s3://bucket/logs/year=2025/part=" + p + "/f.csv"));
        }
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());

            // Direct sparse flatten fallback releases probe reservation back to 0 held before returning.
            AtomicLong probeHeld = new AtomicLong();
            GlobExpander.WalkSurvivors sparse = GlobExpander.discoverSurvivors(
                harness,
                StoragePath.of(pattern).patternPrefix(),
                "**/*.csv",
                ExclusionConfig.fromConfig(FFW).compile(),
                List.of(
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        "year",
                        PartitionFilterHintExtractor.Operator.EQUALS,
                        List.of(2025)
                    ),
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        "part",
                        PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL,
                        List.of(0)
                    )
                ),
                PartitionConfig.fromConfig(FFW),
                null,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                () -> false,
                countingPageMemory(probeHeld),
                false
            );
            assertNotNull(sparse);
            assertTrue(sparse.flattenFallback());
            assertEquals(0L, probeHeld.get());

            // End-to-end sparse flatten fallback releases all breaker-charged memory when the planning run closes.
            LimitedBreaker breaker = new LimitedBreaker("post-walk-fallback", ByteSizeValue.ofMb(16));
            ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
            try (ExternalPlanningReservation.Run run = reservation.openRun()) {
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                    meta,
                    sample,
                    FFW,
                    schema,
                    List.of(yearEquals(2025), intGte("part", 0))
                ).withPagedListing(true).withLive(() -> false, run);
                PlainActionFuture<SplitDiscoveryResult> fallbackFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, fallbackFuture);
                SplitDiscoveryResult result = fallbackFuture.actionGet(10, TimeUnit.SECONDS);
                Releasables.close(result.planningReservation());
            }
            assertEquals(0L, breaker.getUsed());

            // Cancellation during probe discovery must release probe reservation back to 0 held.
            AtomicLong cancelHeld = new AtomicLong();
            SplitDiscoveryContext cancelCtx = new SplitDiscoveryContext(
                meta,
                sample,
                FFW,
                schema,
                List.of(yearEquals(2025), intGte("part", 0))
            ).withPagedListing(true).withLive(() -> true, countingPageMemory(cancelHeld));
            PlainActionFuture<SplitDiscoveryResult> cancelFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(cancelCtx, io, cancelFuture);
            expectThrows(TaskCancelledException.class, () -> cancelFuture.actionGet(10, TimeUnit.SECONDS));
            assertEquals(0L, cancelHeld.get());
        } finally {
            terminate(io);
        }
    }

    public void testDiscoverFlatAfterWalkAsyncRelistsOnceOnStaleObject() throws Exception {
        long fileBytes = 2L * 1024 * 1024;
        Map<String, Object> config = Map.of("schema_resolution", "first_file_wins", "mode", "plain");
        List<StorageEntry> files = new ArrayList<>();
        files.add(new StorageEntry(StoragePath.of("s3://bucket/logs/year=2024/part=0/drop.csv"), fileBytes, Instant.EPOCH));
        for (int p = 0; p < 20; p++) {
            files.add(new StorageEntry(StoragePath.of("s3://bucket/logs/year=2025/part=" + p + "/f.csv"), fileBytes, Instant.EPOCH));
        }
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
        PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());
        List<Expression> hints = List.of(yearEquals(2025), intGte("part", 0));

        // 0. Baseline non-failing sparse flat fallback (confirms flattenFallback and records baseline LIST count).
        int controlLists;
        ListingWalkHarness controlHarness = new ListingWalkHarness(files, 10);
        controlHarness.setOnNewStream(path -> new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8)));
        ExecutorService io0 = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(controlHarness)) {
            GlobExpander.WalkSurvivors sparse = GlobExpander.discoverSurvivors(
                controlHarness,
                StoragePath.of(pattern).patternPrefix(),
                "**/*.csv",
                ExclusionConfig.fromConfig(config).compile(),
                List.of(
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        "year",
                        PartitionFilterHintExtractor.Operator.EQUALS,
                        List.of(2025)
                    ),
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        "part",
                        PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL,
                        List.of(0)
                    )
                ),
                PartitionConfig.fromConfig(config),
                null,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                () -> false,
                PlanningMemory.NONE,
                false
            );
            assertNotNull(sparse);
            assertTrue(sparse.flattenFallback());
        } finally {
            terminate(io0);
        }
        ListingWalkHarness cleanHarness = new ListingWalkHarness(files, 10);
        cleanHarness.setOnNewStream(path -> new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8)));
        ExecutorService ioClean = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(cleanHarness)) {
            FileSplitProvider provider = warmProvider(registry, null, csvFormats(), 512L * 1024);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, config, schema, hints).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, ioClean, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(20L, result.splits().stream().map(s -> ((FileSplit) s).path().toString()).distinct().count());
            controlLists = cleanHarness.listObjectsRequests();
        } finally {
            terminate(ioClean);
        }

        // 1. Transient stale object between flat LIST and footer read relists once and succeeds.
        int transientLists;
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        AtomicInteger staleTargetReads = new AtomicInteger();
        harness.setOnNewStream(path -> {
            if (path.toString().endsWith("part=0/f.csv") && staleTargetReads.getAndIncrement() == 0) {
                throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
            }
            return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
        });
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = warmProvider(registry, null, csvFormats(), 512L * 1024);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, config, schema, hints).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);

            assertEquals(20L, result.splits().stream().map(s -> ((FileSplit) s).path().toString()).distinct().count());
            transientLists = harness.listObjectsRequests();
            assertTrue("stale object must trigger a relist", transientLists > controlLists);
            assertTrue("must retry reading stale object after relist", staleTargetReads.get() >= 2);
        } finally {
            terminate(io);
        }

        // 2. Persistent stale object on a fresh provider relists at most once and surfaces the failure.
        ListingWalkHarness persistHarness = new ListingWalkHarness(files, 10);
        AtomicInteger persistentReads = new AtomicInteger();
        persistHarness.setOnNewStream(path -> {
            if (path.toString().endsWith("part=0/f.csv")) {
                persistentReads.incrementAndGet();
                throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
            }
            return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
        });
        ExecutorService io2 = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(persistHarness)) {
            FileSplitProvider provider = warmProvider(registry, null, csvFormats(), 512L * 1024);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, config, schema, hints).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> failFuture = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io2, failFuture);
            expectThrows(ExternalClientException.class, () -> failFuture.actionGet(10, TimeUnit.SECONDS));
            assertEquals("persistent stale object must relist once", transientLists, persistHarness.listObjectsRequests());
            assertTrue("must attempt stale object on both initial and relisted passes", persistentReads.get() >= 2);
        } finally {
            terminate(io2);
        }
    }

    public void testPostWalkCarriesForwardWalkListedObjects() throws Exception {
        // Two glob-mismatching files at the walked root count toward max_listed_objects alongside the 2 surviving CSV files.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/ignore-1.txt"),
            entry("s3://bucket/logs/ignore-2.txt"),
            entry("s3://bucket/logs/year=2024/drop.csv"),
            entry("s3://bucket/logs/year=2025/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        Settings settings = Settings.builder().put("esql.external.max_listed_objects", 3).build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = new StorageProviderRegistry(settings)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = providerWithSettings(registry, settings);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(3)), pattern);
            PartitionMetadata schema = hiveYearSchema();
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025))).withPagedListing(
                true
            );
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult page1 = future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());

            PlainActionFuture<SplitDiscoveryResult> page2 = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2);
            expectThrows(Exception.class, () -> page2.actionGet(10, TimeUnit.SECONDS));
            if (page1.resume().fanOut() instanceof Releasable releasable) {
                Releasables.close(releasable);
            }
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkSyncContinuationFailureReleasesCoordinator() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/drop.csv"),
            entry("s3://bucket/logs/year=2025/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2025/c.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = hiveYearSchema();
            AtomicLong held = new AtomicLong();
            SplitDiscoveryContext page1Ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2025)))
                .withPagedListing(true)
                .withLive(() -> false, countingPageMemory(held));
            SplitDiscoveryResult page1 = provider.discoverSplits(page1Ctx);
            assertNotNull(page1.resume());
            Releasables.close(page1.planningReservation());
            assertTrue("coordinator reservation must remain held before continuation", held.get() > 0L);

            // Force planListedPage on sync continuation page 2 to fail after nextResume != null; coordinator must close.
            LimitedBreaker tightBreaker = new LimitedBreaker("sync-cont-tight", ByteSizeValue.ofBytes(1L));
            ExternalPlanningReservation tight = new ExternalPlanningReservation(tightBreaker);
            try (ExternalPlanningReservation.Run run = tight.openRun()) {
                SplitDiscoveryContext failCtx = page1Ctx.withResume(page1.resume()).withLive(() -> false, run);
                expectThrows(CircuitBreakingException.class, () -> provider.discoverSplits(failCtx));
            }
            assertEquals("coordinator reservation must be released when sync continuation planning fails", 0L, held.get());
        }
    }

    public void testPostWalkMixedWidthContinuationSucceeds() throws Exception {
        // year=0 is pruned by year > 0; year=2147483648 (LONG) on page 1 and year=9 (INTEGER) on page 2 must both succeed.
        // Give year=2147483648 two files with pageSize=1 so discoverSurvivors keeps the frontier rather than flattening.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=0/drop.csv"),
            entry("s3://bucket/logs/year=2147483648/a1.csv"),
            entry("s3://bucket/logs/year=2147483648/a2.csv"),
            entry("s3://bucket/logs/year=9/b.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.LONG), Map.of());
            Expression yearGtZero = new GreaterThan(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "year",
                    new EsField("year", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, 0L, DataType.LONG),
                null
            );
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearGtZero)).withPagedListing(true);
            List<String> paged = new ArrayList<>();
            PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, first);
            SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
            assertNotNull("mixed-width scan must page rather than falling back eagerly", cur.resume());
            Releasable fanOut = cur.resume().fanOut() instanceof Releasable r ? r : null;
            try {
                while (true) {
                    paged.addAll(drainAll(cur));
                    Releasables.close(cur.planningReservation());
                    if (cur.resume() == null) {
                        break;
                    }
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(cur.resume()), io, next);
                    cur = next.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                Releasables.close(fanOut);
            }
            assertEquals(3, paged.size());
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=2147483648/a1.csv")));
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=2147483648/a2.csv")));
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=9/b.csv")));
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkPrimedPageSingleBudgetDoesNotDoubleCharge() throws Exception {
        // Breaker fits exactly slot table + 1 primed page; double-charging the retained probe entries would trip the breaker.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/drop.csv"),
            entry("s3://bucket/logs/year=2025/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2026/c.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        StoragePath prefix = StoragePath.of(pattern).patternPrefix();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(FFW).compile();
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint(
                "year",
                PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL,
                List.of(2025)
            )
        );
        long exactBytes = (2L + 2L) * FileList.LISTING_BYTES_PER_ENTRY;
        LimitedBreaker tightBreaker = new LimitedBreaker("primed-exact-1-page", ByteSizeValue.ofBytes(exactBytes));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(tightBreaker);
        try (StorageProviderRegistry registry = registry(harness); ExternalPlanningReservation.Run run = reservation.openRun()) {
            FileSplitProvider provider = provider(registry);
            GlobExpander.WalkSurvivors discovery = GlobExpander.discoverSurvivors(
                harness,
                prefix,
                "**/*.csv",
                nameFilter,
                hints,
                partitionConfig,
                null,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                () -> false,
                run,
                false
            );
            assertNotNull(discovery);
            assertNotNull(discovery.probedPage());
            assertEquals(2, discovery.probedPage().entries().size());
            List<GlobExpander.Slot> slots = List.of(
                new GlobExpander.Slot.Folder(discovery.survivingDirs().get(0), ""),
                new GlobExpander.Slot.Folder(discovery.survivingDirs().get(1), "")
            );
            Releasable slotTable = run.reservePage((long) slots.size() * FileList.LISTING_BYTES_PER_ENTRY);
            FileSplitProvider.SlotListingCoordinator coordinator = new FileSplitProvider.SlotListingCoordinator(
                provider,
                pattern,
                prefix,
                "**/*.csv",
                true,
                FFW,
                hiveYearSchema(),
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTable,
                new AtomicInteger(discovery.listedObjects()),
                1,
                false,
                null,
                discovery.prunedColumns(),
                discovery.columnFullTypes(),
                true
            );
            coordinator.primeSlotPage(discovery.probedDirIndex(), discovery.probedPage(), discovery.probedReservation());
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, hiveYearSchema(), List.of(intGte("year", 2025)))
                .withPagedListing(true)
                .withLive(() -> false, run);
            PlainActionFuture<FileSplitProvider.ListedPage> pageFuture = new PlainActionFuture<>();
            coordinator.nextPage(0, null, ctx, Runnable::run, null, null, pageFuture);
            FileSplitProvider.ListedPage page = pageFuture.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, page.files().fileCount());
            Releasables.close(page.listingReservation(), coordinator);
            assertEquals(0L, tightBreaker.getUsed());
        }
    }

    public void testPostWalkDelayedMiddleSlotPreservesOrderedTypeProof() throws Exception {
        // Slot 2 (INTEGER) completes speculatively before delayed slot 1 (the sole LONG); ordered EOF must succeed.
        // Give year=1 two files with pageSize=1 so discoverSurvivors keeps the frontier rather than flattening.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=0/drop.csv"),
            entry("s3://bucket/logs/year=1/a1.csv"),
            entry("s3://bucket/logs/year=1/a2.csv"),
            entry("s3://bucket/logs/year=2147483648/b.csv"),
            entry("s3://bucket/logs/year=9/c.csv")
        );
        ListingWalkHarness base = new ListingWalkHarness(files, 1);
        CountDownLatch slot1Entered = new CountDownLatch(1);
        CountDownLatch releaseSlot1 = new CountDownLatch(1);
        AtomicBoolean gateArmed = new AtomicBoolean(false);
        StorageProvider harness = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public void close() throws IOException {
                base.close();
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                if (gateArmed.get() && dir.path().contains("year=2147483648")) {
                    slot1Entered.countDown();
                    try {
                        assertTrue("timed out waiting for slot 2 to be buffered", releaseSlot1.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
                return base.listObjectsPage(dir, namePrefix, recursive, token);
            }
        };
        Settings settings = Settings.builder()
            .put("esql.external.max_concurrent_requests", 3)
            .put("esql.external.paged_reducers", true)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(4);
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        StoragePath prefix = StoragePath.of(pattern).patternPrefix();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(FFW).compile();
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN, List.of(0))
        );
        PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.LONG), Map.of());
        Expression yearGtZero = new GreaterThan(
            Source.EMPTY,
            new FieldAttribute(Source.EMPTY, "year", new EsField("year", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE)),
            new Literal(Source.EMPTY, 0L, DataType.LONG),
            null
        );
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(
            new LimitedBreaker("delayed-slot", ByteSizeValue.ofMb(16))
        );
        try (
            StorageProviderRegistry registry = new StorageProviderRegistry(settings);
            ExternalPlanningReservation.Run run = reservation.openRun()
        ) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
            FileSplitProvider provider = providerWithSettings(registry, settings);
            GlobExpander.WalkSurvivors discovery = GlobExpander.discoverSurvivors(
                harness,
                prefix,
                "**/*.csv",
                nameFilter,
                hints,
                partitionConfig,
                null,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                () -> false,
                run,
                false
            );
            assertNotNull(discovery);
            assertEquals(3, discovery.survivingDirs().size());
            List<GlobExpander.Slot> slots = new ArrayList<>();
            for (StoragePath dir : discovery.survivingDirs()) {
                slots.add(new GlobExpander.Slot.Folder(dir, ""));
            }
            Releasable slotTable = run.reservePage((long) slots.size() * FileList.LISTING_BYTES_PER_ENTRY);
            FileSplitProvider.SlotListingCoordinator coordinator = new FileSplitProvider.SlotListingCoordinator(
                provider,
                pattern,
                prefix,
                "**/*.csv",
                true,
                FFW,
                schema,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTable,
                new AtomicInteger(discovery.listedObjects()),
                3,
                true,
                null,
                discovery.prunedColumns(),
                discovery.columnFullTypes(),
                true
            );
            if (discovery.probedPage() != null) {
                coordinator.primeSlotPage(discovery.probedDirIndex(), discovery.probedPage(), discovery.probedReservation());
            }
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearGtZero)).withPagedListing(true)
                .withSpeculativeLookAhead(true)
                .withReducingScan(true)
                .withLive(() -> false, run);
            List<String> paged = new ArrayList<>();
            try {
                // Arm gate before page 1 so speculative look-ahead dispatches slots 1 and 2 while slot 0 returns from cache.
                gateArmed.set(true);
                PlainActionFuture<FileSplitProvider.ListedPage> p1Future = new PlainActionFuture<>();
                coordinator.nextPage(0, null, ctx, io, null, null, p1Future);
                FileSplitProvider.ListedPage p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
                for (int i = 0; i < p1.files().fileCount(); i++) {
                    paged.add(p1.files().path(i).toString());
                }
                ListingResume resume = p1.nextResume();
                assertNotNull(resume);
                Releasables.close(p1.listingReservation());

                while (resume != null) {
                    if (resume.slotIndex() == 1) {
                        // Hold slot 1 until slot 2's speculative page is buffered inside the coordinator.
                        assertTrue("slot 1 must enter listObjectsPage", slot1Entered.await(10, TimeUnit.SECONDS));
                        assertBusy(() -> assertEquals(1, coordinator.bufferedSpeculativePageCount()));
                        releaseSlot1.countDown();
                    }
                    PlainActionFuture<FileSplitProvider.ListedPage> next = new PlainActionFuture<>();
                    coordinator.nextPage(resume.slotIndex(), resume.token(), ctx, io, null, null, next);
                    FileSplitProvider.ListedPage page = next.actionGet(10, TimeUnit.SECONDS);
                    for (int i = 0; i < page.files().fileCount(); i++) {
                        paged.add(page.files().path(i).toString());
                    }
                    resume = page.nextResume();
                    Releasables.close(page.listingReservation());
                }
            } finally {
                releaseSlot1.countDown();
                coordinator.close();
            }
            assertEquals(4, paged.size());
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=1/a1.csv")));
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=1/a2.csv")));
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=2147483648/b.csv")));
            assertTrue(paged.stream().anyMatch(s -> s.contains("year=9/c.csv")));
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkNegativeIntAndUnsignedLongJoinToKeyword() {
        // Negative INTEGER + value above Long.MAX_VALUE must join to KEYWORD, matching eager HivePartitionDetector.inferType.
        HivePartitionDetector.TypeEvidence page1 = new HivePartitionDetector.TypeEvidence();
        page1.observe("-1");
        assertEquals(DataType.INTEGER, page1.inferType());

        HivePartitionDetector.TypeEvidence page2 = new HivePartitionDetector.TypeEvidence();
        page2.observe("9223372036854775808");
        assertEquals(DataType.UNSIGNED_LONG, page2.inferType());

        GlobExpander.WalkPageEvidence accKeyword = GlobExpander.WalkPageEvidence.empty();
        assertTrue(
            GlobExpander.mergeAndValidateWalkEvidence(
                new GlobExpander.WalkPageEvidence(Map.of("year", page1), null),
                accKeyword,
                Map.of("year", DataType.KEYWORD),
                false
            )
        );
        assertTrue(
            GlobExpander.mergeAndValidateWalkEvidence(
                new GlobExpander.WalkPageEvidence(Map.of("year", page2), null),
                accKeyword,
                Map.of("year", DataType.KEYWORD),
                true
            )
        );
        assertEquals(HivePartitionDetector.inferType(List.of("-1", "9223372036854775808")), accKeyword.types().get("year").inferType());
        assertEquals(DataType.KEYWORD, accKeyword.types().get("year").inferType());

        // Same pair against UNSIGNED_LONG full type must fail closed because negative INTEGER cannot converge to UNSIGNED_LONG.
        GlobExpander.WalkPageEvidence accUnsigned = GlobExpander.WalkPageEvidence.empty();
        assertFalse(
            GlobExpander.mergeAndValidateWalkEvidence(
                new GlobExpander.WalkPageEvidence(Map.of("year", page1), null),
                accUnsigned,
                Map.of("year", DataType.UNSIGNED_LONG),
                false
            )
        );
        GlobExpander.WalkPageEvidence accUnsignedRev = GlobExpander.WalkPageEvidence.empty();
        assertTrue(
            GlobExpander.mergeAndValidateWalkEvidence(
                new GlobExpander.WalkPageEvidence(Map.of("year", page2), null),
                accUnsignedRev,
                Map.of("year", DataType.UNSIGNED_LONG),
                false
            )
        );
        assertFalse(
            GlobExpander.mergeAndValidateWalkEvidence(
                new GlobExpander.WalkPageEvidence(Map.of("year", page1), null),
                accUnsignedRev,
                Map.of("year", DataType.UNSIGNED_LONG),
                false
            )
        );
    }

    public void testPostWalkCrossPageHiveShapeMismatchFailsClosed() throws Exception {
        // Eager Hive detection rejects mixed key shapes when a non-empty key (region) is missing from one file.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=0/drop.csv"),
            entry("s3://bucket/logs/year=1/a1.csv"),
            entry("s3://bucket/logs/year=1/a2.csv"),
            entry("s3://bucket/logs/year=2/region=us/b.csv")
        );
        assertTrue(HivePartitionDetector.INSTANCE.detect(List.of(files.get(1), files.get(3)), ignored -> {}).isEmpty());

        // Direct monoid check: both directions fail, while a trailing-'=' empty-valued key dropped across pages stays consistent.
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        GlobExpander.WalkPageEvidence p1Ev = GlobExpander.collectWalkPageEvidence(List.of(files.get(1)), partitionConfig, Set.of("year"));
        GlobExpander.WalkPageEvidence p2Ev = GlobExpander.collectWalkPageEvidence(List.of(files.get(3)), partitionConfig, Set.of("year"));
        assertNotNull(p1Ev);
        assertNotNull(p2Ev);
        GlobExpander.WalkPageEvidence fwd = GlobExpander.WalkPageEvidence.empty();
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(p1Ev, fwd, Map.of("year", DataType.INTEGER), false));
        assertFalse(GlobExpander.mergeAndValidateWalkEvidence(p2Ev, fwd, Map.of("year", DataType.INTEGER), true));
        GlobExpander.WalkPageEvidence rev = GlobExpander.WalkPageEvidence.empty();
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(p2Ev, rev, Map.of("year", DataType.INTEGER), false));
        assertFalse(GlobExpander.mergeAndValidateWalkEvidence(p1Ev, rev, Map.of("year", DataType.INTEGER), true));

        StorageEntry emptyKeyEntry = entry("s3://bucket/logs/year=2/dXNlcjE=/b.csv");
        GlobExpander.WalkPageEvidence emptyKeyEv = GlobExpander.collectWalkPageEvidence(
            List.of(emptyKeyEntry),
            partitionConfig,
            Set.of("year")
        );
        assertNotNull(emptyKeyEv);
        GlobExpander.WalkPageEvidence withEmpty = GlobExpander.WalkPageEvidence.empty();
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(p1Ev, withEmpty, Map.of("year", DataType.INTEGER), false));
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(emptyKeyEv, withEmpty, Map.of("year", DataType.INTEGER), true));
        assertFalse(HivePartitionDetector.INSTANCE.detect(List.of(files.get(1), emptyKeyEntry), ignored -> {}).isEmpty());

        // End-to-end paged scan: page 1 (year=1/a1.csv) and page 2 (year=1/a2.csv) pass, page 3 (year=2/region=us/b.csv) fails closed.
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            Expression yearGtZero = new GreaterThan(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "year",
                    new EsField("year", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, 0, DataType.INTEGER),
                null
            );
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearGtZero)).withPagedListing(true);
            PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, first);
            SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
            assertNotNull("year=1 with two files must page post-walk", cur.resume());
            Releasable fanOut = cur.resume().fanOut() instanceof Releasable r ? r : null;
            Exception failure = null;
            try {
                while (cur != null && cur.resume() != null) {
                    ListingResume resume = cur.resume();
                    Releasables.close(cur.planningReservation());
                    cur = null;
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(resume), io, next);
                    try {
                        cur = next.actionGet(10, TimeUnit.SECONDS);
                    } catch (IllegalStateException e) {
                        failure = e;
                        break;
                    }
                }
            } finally {
                Releasables.close(cur != null ? cur.planningReservation() : null, fanOut);
            }
            assertNotNull("cross-page Hive key-shape mismatch must fail closed", failure);
            assertTrue(failure.getMessage().contains("partition pruning invariant failed"));
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkWalkExecutorPreservesPlanningIo() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=0/drop.csv"),
            entry("s3://bucket/logs/year=1/a1.csv"),
            entry("s3://bucket/logs/year=1/a2.csv"),
            entry("s3://bucket/logs/year=2/b1.csv"),
            entry("s3://bucket/logs/year=2/b2.csv")
        );
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        AtomicInteger listCalls = new AtomicInteger();
        AtomicInteger missingPlanningIo = new AtomicInteger();
        StorageProvider observing = new CountingPagedStorageProvider(harness, new ConcurrentHashMap<>()) {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
                listCalls.incrementAndGet();
                if (ExternalPlanningIo.current() == null) {
                    missingPlanningIo.incrementAndGet();
                }
                return super.listChildren(prefix, limit);
            }

            @Override
            public StorageProvider.ListingPage listObjectsPage(StoragePath prefix, String glob, boolean recursive, @Nullable String token)
                throws IOException {
                listCalls.incrementAndGet();
                if (ExternalPlanningIo.current() == null) {
                    missingPlanningIo.incrementAndGet();
                }
                return super.listObjectsPage(prefix, glob, recursive, token);
            }
        };
        ExecutorService io = Executors.newFixedThreadPool(2);
        ExternalPlanningIo planningIo = new ExternalPlanningIo();
        try (StorageProviderRegistry registry = registry(observing)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            Expression yearGtZero = new GreaterThan(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "year",
                    new EsField("year", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, 0, DataType.INTEGER),
                null
            );
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearGtZero)).withPagedListing(true)
                .withReducingScan(true);
            PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
            try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                provider.discoverSplitsAsync(ctx, io, first);
            }
            SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
            Releasable fanOut = cur.resume() != null && cur.resume().fanOut() instanceof Releasable r ? r : null;
            try {
                while (cur != null && cur.resume() != null) {
                    ListingResume resume = cur.resume();
                    Releasables.close(cur.planningReservation());
                    cur = null;
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                        provider.discoverSplitsAsync(ctx.withResume(resume), io, next);
                    }
                    cur = next.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                Releasables.close(cur != null ? cur.planningReservation() : null, fanOut);
            }
            assertTrue("expected walk listing calls on worker threads", listCalls.get() > 0);
            assertEquals("ExternalPlanningIo must remain active on walk worker threads", 0, missingPlanningIo.get());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkPruningNarrowedTypeSucceedsAtEof() throws Exception {
        // Pruned directory code=0drop widens columnFullTypes to KEYWORD; survivors are integer-only (1, 2).
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/code=0drop/drop.csv"),
            entry("s3://bucket/logs/code=1/a1.csv"),
            entry("s3://bucket/logs/code=1/a2.csv"),
            entry("s3://bucket/logs/code=2/b.csv")
        );
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        GlobExpander.WalkPageEvidence p1 = GlobExpander.collectWalkPageEvidence(List.of(files.get(1)), partitionConfig, Set.of("code"));
        GlobExpander.WalkPageEvidence p2 = GlobExpander.collectWalkPageEvidence(List.of(files.get(3)), partitionConfig, Set.of("code"));
        assertNotNull(p1);
        assertNotNull(p2);
        GlobExpander.WalkPageEvidence acc = GlobExpander.WalkPageEvidence.empty();
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(p1, acc, Map.of("code", DataType.KEYWORD), false));
        assertTrue(GlobExpander.mergeAndValidateWalkEvidence(p2, acc, Map.of("code", DataType.KEYWORD), true));
        assertEquals(DataType.INTEGER, acc.types().get("code").inferType());

        // End-to-end multi-page LIMIT scan: code != "0drop" keeps only integer survivors across EOF.
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
            PartitionMetadata schema = new PartitionMetadata(Map.of("code", DataType.KEYWORD), Map.of());
            Expression codeNeDrop = new NotEquals(
                Source.EMPTY,
                new FieldAttribute(
                    Source.EMPTY,
                    "code",
                    new EsField("code", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                ),
                new Literal(Source.EMPTY, new BytesRef("0drop"), DataType.KEYWORD),
                null
            );
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(codeNeDrop)).withPagedListing(true);
            List<String> paths = new ArrayList<>();
            PlainActionFuture<SplitDiscoveryResult> first = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, first);
            SplitDiscoveryResult cur = first.actionGet(10, TimeUnit.SECONDS);
            assertNotNull("multi-file integer survivor should page", cur.resume());
            Releasable fanOut = cur.resume().fanOut() instanceof Releasable r ? r : null;
            try {
                while (true) {
                    collectPaths(cur, paths);
                    ListingResume resume = cur.resume();
                    Releasables.close(cur.planningReservation());
                    cur = null;
                    if (resume == null) {
                        break;
                    }
                    PlainActionFuture<SplitDiscoveryResult> next = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx.withResume(resume), io, next);
                    cur = next.actionGet(10, TimeUnit.SECONDS);
                }
            } finally {
                Releasables.close(cur != null ? cur.planningReservation() : null, fanOut);
            }
            assertEquals(3, paths.size());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkLimitSkipsJunkDirForProbeWithoutPrimingLaterSlot() throws Exception {
        // Junk _temporary directory sorts before year=1 and has 1 file, while year=1 has 120 files.
        // Non-reducing LIMIT (allowSecondProbe == false) must measure year=1 (avoiding flatten) without
        // pre-priming slot 1's page.
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/_temporary/marker.csv"));
        files.add(entry("s3://bucket/logs/year=0/drop.csv"));
        for (int i = 0; i < 120; i++) {
            files.add(entry("s3://bucket/logs/year=1/part-" + i + ".csv"));
        }
        files.add(entry("s3://bucket/logs/year=2/other.csv"));
        ListingWalkHarness harness = new ListingWalkHarness(files, 100);
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(new NoopCircuitBreaker("junk-probe"));
        try (ExternalPlanningReservation.Run run = reservation.openRun()) {
            GlobExpander.WalkSurvivors discovery = GlobExpander.discoverSurvivors(
                harness,
                StoragePath.of("s3://bucket/logs/" + "**/*.csv").patternPrefix(),
                "**/*.csv",
                ExclusionConfig.fromConfig(FFW).compile(),
                List.of(
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        "year",
                        PartitionFilterHintExtractor.Operator.GREATER_THAN,
                        List.of(0)
                    )
                ),
                PartitionConfig.fromConfig(FFW),
                null,
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                () -> false,
                run,
                false
            );
            try {
                assertNotNull(discovery);
                assertFalse("junk _temporary dir in slot 0 must not trigger flatten", discovery.flattenFallback());
                assertEquals("LIMIT scan must not pre-prime a non-zero probed slot", -1, discovery.probedDirIndex());
                assertNull("LIMIT scan must not retain a non-zero probed page", discovery.probedPage());
            } finally {
                Releasables.close(discovery);
            }
        }
    }

    /**
     * Cold sample at depth 2 ({@code logs/2024/f*.csv}) followed by a Phase-2 page containing a deeper
     * path ({@code logs/2024/01/15/g.csv}): {@code year} must read {@code null} (never {@code 15}) and
     * emit the distinct template-depth warning without falsely reporting a type mismatch.
     */
    public void testTemplateDepthMismatchBeyondSampleReadsNullWithDistinctWarning() throws Exception {
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/2024/f0.csv"),
            entry("s3://bucket/logs/2024/f1.csv"),
            entry("s3://bucket/logs/2024/z/15/g.csv")
        );
        List<StorageEntry> sampleFiles = files.subList(0, 2);
        List<Map<String, Object>> configs = List.of(
            Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "template", PartitionConfig.CONFIG_PARTITIONING_PATH, "{year}"),
            Map.of(
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "template",
                PartitionConfig.CONFIG_PARTITIONING_PATH,
                "{year}",
                PartitionConfig.CONFIG_PARTITION_TYPES,
                "year:integer"
            ),
            Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "auto", PartitionConfig.CONFIG_PARTITIONING_PATH, "{year}")
        );
        for (Map<String, Object> config : configs) {
            PartitionConfig parsed = PartitionConfig.fromConfig(config);
            PartitionMetadata sampleMeta = parsed.strategy() == PartitionConfig.Strategy.AUTO
                ? new AutoPartitionDetector(parsed).detect(sampleFiles, w -> {})
                : new TemplatePartitionDetector("{year}", parsed.declaredTypes()).detect(sampleFiles, w -> {});
            assertEquals(2, sampleMeta.templateDepth());
            FileList sample = GlobExpander.truncatedFileListOf(sampleFiles, pattern, sampleMeta);

            ListingWalkHarness harness = new ListingWalkHarness(files, 2);
            try (StorageProviderRegistry registry = registry(harness)) {
                FileSplitProvider provider = provider(registry);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                    new SimpleSourceMetadata(List.of(), "csv", pattern),
                    sample,
                    Map.of(),
                    config,
                    sampleMeta,
                    List.of(),
                    ExternalSchema.EMPTY,
                    null,
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    () -> false,
                    DeclaredReadSpec.NONE,
                    Set.of(),
                    null,
                    FormatReader.NO_LIMIT,
                    null,
                    1,
                    TransportVersion.current(),
                    true
                ).withPagedListing(true);

                SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
                assertEquals(2, page1.splits().size());
                assertTrue("page 1 conforms to depth 2: " + page1.warnings(), page1.warnings().isEmpty());
                for (ExternalSplit raw : page1.splits()) {
                    assertEquals(2024, ((FileSplit) raw).partitionValues().get("year"));
                }
                assertNotNull(page1.resume());

                SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
                assertEquals(1, page2.splits().size());
                FileSplit deep = (FileSplit) page2.splits().get(0);
                assertEquals("s3://bucket/logs/2024/z/15/g.csv", deep.path().toString());
                assertNull("deep file must read null, never day=15", deep.partitionValues().get("year"));
                assertNull(page2.resume());
                assertTrue(
                    "must emit template-depth warning: " + page2.warnings(),
                    page2.warnings()
                        .stream()
                        .anyMatch(
                            w -> w.contains("sampled folder depth (2)")
                                && w.contains("partition_path")
                                && w.contains("logs/2024/z/15/g.csv")
                        )
                );
                assertFalse(
                    "must not conflate sampled folder depth with template length: " + page2.warnings(),
                    page2.warnings().stream().anyMatch(w -> w.contains("binds the last"))
                );
                assertFalse(
                    "must not claim every row reads null: " + page2.warnings(),
                    page2.warnings().stream().anyMatch(w -> w.contains("every row reads null"))
                );
                assertFalse(
                    "must not misreport depth mismatch as type mismatch: " + page2.warnings(),
                    page2.warnings().stream().anyMatch(w -> w.contains("do not fit the type"))
                );
            }
        }
    }

    /**
     * Paged Phase 2 under {@code AUTO} after a depth-2 template sample: conflicting Hive
     * {@code year=1999} folders at both matching and mismatched depths must bind exclusively
     * through the template (yielding {@code null}, never {@code 1999}).
     */
    public void testPagedAutoTemplateIgnoresConflictingHiveKeys() throws Exception {
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/2024/f0.csv"),
            entry("s3://bucket/logs/2024/f1.csv"),
            entry("s3://bucket/logs/year=1999/01/c.csv"),
            entry("s3://bucket/logs/year=1999/b.csv")
        );
        List<StorageEntry> sampleFiles = files.subList(0, 2);
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "auto",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );
        PartitionMetadata sampleMeta = new AutoPartitionDetector(PartitionConfig.fromConfig(config)).detect(sampleFiles, w -> {});
        assertEquals(2, sampleMeta.templateDepth());
        FileList sample = GlobExpander.truncatedFileListOf(sampleFiles, pattern, sampleMeta);

        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                sample,
                Map.of(),
                config,
                sampleMeta,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                FormatReader.NO_LIMIT,
                null,
                1,
                TransportVersion.current(),
                true
            ).withPagedListing(true);

            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            assertEquals(2, page1.splits().size());
            assertTrue(page1.warnings().isEmpty());
            for (ExternalSplit raw : page1.splits()) {
                assertEquals(2024, ((FileSplit) raw).partitionValues().get("year"));
            }
            assertNotNull(page1.resume());

            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertEquals(2, page2.splits().size());
            assertNull(page2.resume());
            for (ExternalSplit raw : page2.splits()) {
                FileSplit split = (FileSplit) raw;
                assertNull(
                    "conflicting Hive key must not bypass template provenance for " + split.path(),
                    split.partitionValues().get("year")
                );
            }
            assertTrue(
                "must emit sampled folder depth warning: " + page2.warnings(),
                page2.warnings().stream().anyMatch(w -> w.contains("sampled folder depth (2)") && w.contains("logs/year=1999/01/c.csv"))
            );
            assertFalse(
                "must not claim every row reads null: " + page2.warnings(),
                page2.warnings().stream().anyMatch(w -> w.contains("every row reads null"))
            );
        }
    }

    /**
     * End-to-end paged parity for a fully-declared, fixed-depth {@code TEMPLATE} dataset with a
     * non-fitting value beyond the Phase-1 sample: paged discovery yields the exact same file set,
     * typed partition values (including {@code null} for the non-fitting value), and fit warnings
     * as an unbounded listing, promotes the completed listing to cache on EOF, and serves the warm
     * repeat with zero additional LIST calls.
     */
    public void testFullyDeclaredTemplatePagedParityNonFittingAndWarmRepeat() throws Exception {
        String pattern = "s3://bucket/tmpl/?*/??/*.parquet";
        Map<String, Object> config = Map.of(
            "format",
            "parquet",
            "schema_resolution",
            "first_file_wins",
            "partition_detection",
            "template",
            "partition_path",
            "{year}/{month}",
            "partition_types",
            "year:integer,month:integer"
        );
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(pattern, config));
        List<StorageEntry> allFiles = List.of(
            entry("s3://bucket/tmpl/2024/01/a.parquet"),
            entry("s3://bucket/tmpl/2024/02/b.parquet"),
            entry("s3://bucket/tmpl/2025/03/c.parquet"),
            entry("s3://bucket/tmpl/not_a_year/04/d.parquet"),
            entry("s3://bucket/tmpl/2026/05/e.parquet")
        );
        // Bounded Phase-1 sample sees only the first 2 valid integer files.
        List<String> sampleWarnings = new ArrayList<>();
        PartitionMetadata sampleMeta = new TemplatePartitionDetector(
            "{year}/{month}",
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER)
        ).detect(allFiles.subList(0, 2), sampleWarnings::add);
        assertTrue(sampleWarnings.isEmpty());
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(pattern, config, sampleMeta));
        FileList sample = GlobExpander.truncatedFileListOf(allFiles.subList(0, 2), pattern, sampleMeta);

        // Forced-UNBOUNDED baseline sees all 5 files including non-fitting "not_a_year".
        List<String> unboundedWarnings = new ArrayList<>();
        PartitionMetadata unboundedMeta = new TemplatePartitionDetector(
            "{year}/{month}",
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER)
        ).detect(allFiles, unboundedWarnings::add);
        assertFalse("non-fitting declared year must emit a warning on unbounded detect", unboundedWarnings.isEmpty());
        Map<String, Object> unboundedYears = new HashMap<>();
        Map<String, Object> unboundedMonths = new HashMap<>();
        for (int i = 0; i < allFiles.size(); i++) {
            String p = allFiles.get(i).path().toString();
            unboundedYears.put(p, unboundedMeta.getValue(i, "year"));
            unboundedMonths.put(p, unboundedMeta.getValue(i, "month"));
        }
        assertNull(unboundedYears.get("s3://bucket/tmpl/not_a_year/04/d.parquet"));
        assertEquals(4, unboundedMonths.get("s3://bucket/tmpl/not_a_year/04/d.parquet"));

        ListingWalkHarness harness = new ListingWalkHarness(allFiles, 2);
        withCachedEnv(CACHE_SETTINGS, harness, (cache, reg, fsp) -> {
            // Cold paged run: drains 5 files across 3 pages (pageSize = 2).
            SplitDiscoveryContext pagedCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "parquet", pattern),
                sample,
                Map.of(),
                config,
                sampleMeta,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                FormatReader.NO_LIMIT,
                null,
                1,
                TransportVersion.current(),
                true
            ).withPagedListing(true);
            assertTrue(fsp.listingShapeAllowsPaging(pagedCtx));

            Map<String, Object> pagedYears = new HashMap<>();
            Map<String, Object> pagedMonths = new HashMap<>();
            List<String> pagedWarnings = new ArrayList<>();
            SplitDiscoveryContext cursor = pagedCtx;
            while (true) {
                SplitDiscoveryResult res = fsp.discoverSplits(cursor);
                for (ExternalSplit rawSplit : res.splits()) {
                    FileSplit split = (FileSplit) rawSplit;
                    String p = split.path().toString();
                    pagedYears.put(p, split.partitionValues().get("year"));
                    pagedMonths.put(p, split.partitionValues().get("month"));
                }
                pagedWarnings.addAll(res.warnings());
                if (res.resume() == null) {
                    break;
                }
                cursor = cursor.withResume(res.resume());
            }

            assertEquals(unboundedYears, pagedYears);
            assertEquals(unboundedMonths, pagedMonths);
            assertFalse("non-fitting declared year beyond sample must emit a warning", pagedWarnings.isEmpty());
            assertEquals(3, harness.listObjectPages());

            // EOF promoted the completed listing to cache; warm repeat triggers unbounded cache hit with 0 extra LISTs.
            assertTrue("warm repeat must see cached unbounded listing", fsp.hasCachedUnboundedListing(pagedCtx));
            SplitDiscoveryResult warm = fsp.discoverSplits(pagedCtx);
            assertNull(warm.resume());
            assertEquals(allFiles.size(), warm.splits().size());
            assertEquals(3, harness.listObjectPages());
        });
    }

    /**
     * Verifies Phase-2 warnings for Hive-sampled datasets:
     * (a) out-of-sample type mismatch ({@code p=us}) reads {@code null} with the {@code do not fit} warning;
     * (b) stray keyless / different-key files ({@code q=us/b.csv}) read {@code null} with the
     *     {@code lacks-partition-key} warning;
     * (c) {@code __HIVE_DEFAULT_PARTITION__} reads {@code null} with NO missing-key warning;
     * (d) reserved Hive keys ({@code _index=alpha} surfaced as {@code _partition._index}) distinguish
     *     present keys (no missing-key warning) from missing keys (emits missing-key warning).
     */
    public void testHiveSampledPagedTypeMismatchMissingKeyDefaultAndReserved() throws Exception {
        String pattern = "s3://bucket/hive/*/*.csv";
        Map<String, Object> hiveConfig = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "hive"
        );

        // (a) Out-of-sample type mismatch: sample sees p=1 (INTEGER), page 2 sees p=us.
        List<StorageEntry> typeFiles = List.of(entry("s3://bucket/hive/p=1/a.csv"), entry("s3://bucket/hive/p=us/b.csv"));
        PartitionMetadata intSample = HivePartitionDetector.INSTANCE.detect(typeFiles.subList(0, 1), w -> {});
        FileList intSampleList = GlobExpander.truncatedFileListOf(typeFiles.subList(0, 1), pattern, intSample);
        try (StorageProviderRegistry registry = registry(new ListingWalkHarness(typeFiles, 1))) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext(pattern, intSampleList, intSample, hiveConfig);
            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            assertEquals(1, ((FileSplit) page1.splits().get(0)).partitionValues().get("p"));
            assertTrue(page1.warnings().isEmpty());
            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertNull(((FileSplit) page2.splits().get(0)).partitionValues().get("p"));
            assertTrue(
                "must warn about type mismatch: " + page2.warnings(),
                page2.warnings().stream().anyMatch(w -> w.contains("do not fit the type the sample produced") && w.contains("us"))
            );
            assertFalse(
                "present key must not emit missing-key warning: " + page2.warnings(),
                page2.warnings().stream().anyMatch(w -> w.contains("have no") && w.contains("key in their path"))
            );
        }

        // (b) Missing partition key beyond sample (q=us/b.csv) emits the missing-key warning.
        List<StorageEntry> missingFiles = List.of(entry("s3://bucket/hive/p=1/a.csv"), entry("s3://bucket/hive/q=us/b.csv"));
        PartitionMetadata pSample = HivePartitionDetector.INSTANCE.detect(missingFiles.subList(0, 1), w -> {});
        FileList pSampleList = GlobExpander.truncatedFileListOf(missingFiles.subList(0, 1), pattern, pSample);
        try (StorageProviderRegistry registry = registry(new ListingWalkHarness(missingFiles, 1))) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext(pattern, pSampleList, pSample, hiveConfig);
            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            assertTrue(page1.warnings().isEmpty());
            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertNull(((FileSplit) page2.splits().get(0)).partitionValues().get("p"));
            assertTrue(
                "must emit missing-key warning: " + page2.warnings(),
                page2.warnings()
                    .stream()
                    .anyMatch(w -> w.contains("have no") && w.contains("key in their path") && w.contains("q=us/b.csv"))
            );
        }

        // (c) __HIVE_DEFAULT_PARTITION__ reads null with NO missing-key warning.
        List<StorageEntry> defaultFiles = List.of(
            entry("s3://bucket/hive/p=1/a.csv"),
            entry("s3://bucket/hive/p=__HIVE_DEFAULT_PARTITION__/b.csv")
        );
        PartitionMetadata dSample = HivePartitionDetector.INSTANCE.detect(defaultFiles.subList(0, 1), w -> {});
        FileList dSampleList = GlobExpander.truncatedFileListOf(defaultFiles.subList(0, 1), pattern, dSample);
        try (StorageProviderRegistry registry = registry(new ListingWalkHarness(defaultFiles, 1))) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext(pattern, dSampleList, dSample, hiveConfig);
            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertNull(((FileSplit) page2.splits().get(0)).partitionValues().get("p"));
            assertTrue(
                "__HIVE_DEFAULT_PARTITION__ must not emit missing-key or type-fit warning: " + page2.warnings(),
                page2.warnings().isEmpty()
            );
        }

        // (d) Reserved key (_index -> _partition._index): present emits no missing-key warning; absent emits it.
        List<StorageEntry> reservedFiles = List.of(
            entry("s3://bucket/hive/_index=alpha/a.csv"),
            entry("s3://bucket/hive/_index=beta/b.csv"),
            entry("s3://bucket/hive/other=gamma/c.csv")
        );
        PartitionMetadata rSample = HivePartitionDetector.INSTANCE.detect(reservedFiles.subList(0, 1), w -> {});
        assertEquals(Set.of("_partition._index"), rSample.partitionColumns().keySet());
        FileList rSampleList = GlobExpander.truncatedFileListOf(reservedFiles.subList(0, 1), pattern, rSample);
        try (StorageProviderRegistry registry = registry(new ListingWalkHarness(reservedFiles, 1))) {
            FileSplitProvider provider = provider(registry);
            SplitDiscoveryContext ctx = hivePagedContext(pattern, rSampleList, rSample, hiveConfig);
            SplitDiscoveryResult page1 = provider.discoverSplits(ctx);
            SplitDiscoveryResult page2 = provider.discoverSplits(ctx.withResume(page1.resume()));
            assertEquals("beta", ((FileSplit) page2.splits().get(0)).partitionValues().get("_partition._index"));
            assertFalse(
                "present reserved key _index=beta must not trigger missing-key warning: " + page2.warnings(),
                page2.warnings().stream().anyMatch(w -> w.contains("have no") && w.contains("key in their path"))
            );
            SplitDiscoveryResult page3 = provider.discoverSplits(ctx.withResume(page2.resume()));
            assertNull(((FileSplit) page3.splits().get(0)).partitionValues().get("_partition._index"));
            assertTrue(
                "missing reserved key must trigger missing-key warning: " + page3.warnings(),
                page3.warnings()
                    .stream()
                    .anyMatch(w -> w.contains("_partition._index") && w.contains("have no") && w.contains("other=gamma/c.csv"))
            );
        }
    }

    private static SplitDiscoveryContext hivePagedContext(
        String pattern,
        FileList sample,
        PartitionMetadata sampleMeta,
        Map<String, Object> config
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", pattern),
            sample,
            Map.of(),
            config,
            sampleMeta,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            FormatReader.NO_LIMIT,
            null,
            1,
            TransportVersion.current(),
            true
        ).withPagedListing(true);
    }

    public void testPostWalkFilterUsesWalkTypesOverDeclaredTypes() {
        // Declared type is LONG, but validated walk inferred DOUBLE (due to 1.5 elsewhere).
        // Under DOUBLE, 9007199254740993 equals 9007199254740992; under LONG they differ.
        StorageEntry odd = entry("s3://bucket/logs/code=9007199254740993/a.csv");
        Map<String, Object> config = Map.of(
            "schema_resolution",
            "first_file_wins",
            "partition_detection",
            "hive",
            "partition_types",
            "code:long"
        );
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint(
                "code",
                PartitionFilterHintExtractor.Operator.EQUALS,
                List.of(9007199254740992.0)
            )
        );
        GlobExpander.WalkFilterResult withWalkTypes = GlobExpander.filterListingEntriesForWalk(
            List.of(odd),
            null,
            StoragePath.of("s3://bucket/logs/" + "**/*.csv").patternPrefix(),
            "**/*.csv",
            hints,
            partitionConfig,
            ExclusionConfig.fromConfig(config).compile(),
            PlanningMemory.NONE,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            0L,
            0L,
            0,
            new AtomicInteger(),
            null,
            true,
            Map.of("code", DataType.DOUBLE)
        );
        assertEquals(
            "walk-validated DOUBLE type must keep 9007199254740993 matching 9007199254740992.0",
            1,
            withWalkTypes.filtered().kept().size()
        );
    }

    public void testTryShedSpeculativeForDemandShedsPrePrimedPage() throws Exception {
        StorageEntry f0 = entry("s3://bucket/logs/year=2025/a.csv");
        StorageEntry f1 = entry("s3://bucket/logs/year=2026/b.csv");
        RecordingPageHarness harness = new RecordingPageHarness(new ListingWalkHarness(List.of(f0, f1), 10));
        AtomicBoolean reservationClosed = new AtomicBoolean();
        Releasable prePrimedRes = () -> reservationClosed.set(true);
        try (StorageProviderRegistry registry = registry(harness)) {
            FileSplitProvider provider = provider(registry);
            String pattern = "s3://bucket/logs/" + "**/*.csv";
            StoragePath prefix = StoragePath.of("s3://bucket/logs/");
            List<GlobExpander.Slot> slots = List.of(
                new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/logs/year=2025/"), ""),
                new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/logs/year=2026/"), "")
            );
            FileSplitProvider.SlotListingCoordinator coordinator = new FileSplitProvider.SlotListingCoordinator(
                provider,
                pattern,
                prefix,
                "**/*.csv",
                true,
                FFW,
                hiveYearSchema(),
                List.of(),
                PartitionConfig.fromConfig(FFW),
                ExclusionConfig.fromConfig(FFW).compile(),
                slots,
                () -> {},
                new AtomicInteger(),
                1,
                false,
                null,
                Set.of("year"),
                Map.of("year", DataType.INTEGER),
                true
            );
            coordinator.primeSlotPage(1, new StorageProvider.ListingPage(List.of(f1), null), prePrimedRes);
            assertEquals(FileSplitProvider.SlotListingCoordinator.ShedResult.SHED_NOW, coordinator.tryShedSpeculativeForDemand(null));
            assertTrue("prePrimedReservation must be released when shed", reservationClosed.get());

            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "csv", pattern),
                FileList.EMPTY,
                FFW,
                hiveYearSchema(),
                List.of()
            ).withPagedListing(true);
            PlainActionFuture<FileSplitProvider.ListedPage> p0 = new PlainActionFuture<>();
            coordinator.nextPage(0, null, ctx, Runnable::run, null, null, p0);
            FileSplitProvider.ListedPage page0 = p0.actionGet(10, TimeUnit.SECONDS);
            assertEquals(1, page0.files().fileCount());
            ListingResume next = page0.nextResume();
            assertNotNull(next);
            page0.releaseFiles();

            PlainActionFuture<FileSplitProvider.ListedPage> p1 = new PlainActionFuture<>();
            coordinator.nextPage(next.slotIndex(), next.token(), ctx, Runnable::run, null, null, p1);
            FileSplitProvider.ListedPage page1 = p1.actionGet(10, TimeUnit.SECONDS);
            assertEquals(1, page1.files().fileCount());
            assertEquals(1L, harness.listedPageDirs().stream().filter(d -> d.path().contains("year=2026")).count());
            page1.releaseFiles();
            Releasables.close(coordinator);
        }
    }

    public void testPostWalkNoMatchReusesWalkResultSyncAndAsync() throws Exception {
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/year=2024/a.csv"), entry("s3://bucket/logs/year=2025/b.csv"));
        String pattern = "s3://bucket/logs/" + "**/*.csv";
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(0)), pattern);
        PartitionMetadata schema = hiveYearSchema();
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, sample, FFW, schema, List.of(yearEquals(2099))).withPagedListing(true);

        // Sync path must walk root prefix only once.
        RecordingPageHarness syncHarness = new RecordingPageHarness(new ListingWalkHarness(files, 10));
        try (StorageProviderRegistry registry = registry(syncHarness)) {
            SplitDiscoveryResult result = provider(registry).discoverSplits(ctx);
            assertNull(result.resume());
            assertTrue(result.splits().isEmpty());
            assertEquals("sync no-match must not re-walk", 1, syncHarness.listChildrenCalls());
        }

        // Async path must walk root prefix only once.
        RecordingPageHarness asyncHarness = new RecordingPageHarness(new ListingWalkHarness(files, 10));
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry registry = registry(asyncHarness)) {
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider(registry).discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);
            assertNull(result.resume());
            assertTrue(result.splits().isEmpty());
            assertEquals("async no-match must not re-walk", 1, asyncHarness.listChildrenCalls());
        } finally {
            terminate(io);
        }
    }

    public void testPostWalkFlattenFallbackUsesBoundedExtentsAndRetriesUnbounded() throws Exception {
        // Sparse layout triggers flattenFallback (20 subdirs, 1 file each, pageSize=10).
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/logs/year=2024/part=0/drop.parquet"));
        for (int p = 0; p < 20; p++) {
            files.add(entry("s3://bucket/logs/year=2025/part=" + p + "/f.parquet"));
        }
        String pattern = "s3://bucket/logs/" + "**/*.parquet";
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", pattern);
        FileList sample = GlobExpander.truncatedFileListOf(List.of(files.get(1)), pattern);
        PartitionMetadata schema = new PartitionMetadata(Map.of("year", DataType.INTEGER, "part", DataType.INTEGER), Map.of());
        Settings settings = Settings.builder().put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), 3).build();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try {
            for (boolean async : new boolean[] { false, true }) {
                // Case 1: 3-file bounded prefix (1 pruned year=2024 + 2 year=2025) covers rowLimit=10 (5 rows/file)
                // -> stops short, 1 listObjects call, 2 splits.
                AtomicInteger coveredLists = new AtomicInteger();
                AtomicInteger coveredOpened = new AtomicInteger();
                ListingWalkHarness baseCovered = new ListingWalkHarness(files, 10);
                StorageProvider coveredHarness = new DelegatingStorageProvider() {
                    @Override
                    protected StorageProvider delegate() {
                        return baseCovered;
                    }

                    @Override
                    public void close() throws IOException {
                        baseCovered.close();
                    }

                    @Override
                    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                        coveredLists.incrementAndGet();
                        return baseCovered.listObjects(prefix, recursive);
                    }

                    @Override
                    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
                        coveredLists.incrementAndGet();
                        return baseCovered.listObjects(prefix, namePrefix, recursive);
                    }

                    @Override
                    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                        throws IOException {
                        coveredLists.incrementAndGet();
                        return baseCovered.listObjectsPage(dir, namePrefix, recursive, token);
                    }
                };
                try (
                    ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY);
                    StorageProviderRegistry reg = registry(coveredHarness, settings)
                ) {
                    FileSplitProvider fsp = rangeLimitProvider(reg, cache, settings, "parquet", ".parquet", coveredOpened, 5L);
                    SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                        meta,
                        sample,
                        Map.of(),
                        FFW,
                        schema,
                        List.of(yearEquals(2025), intGte("part", 0)),
                        ExternalSchema.EMPTY,
                        null,
                        SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                        () -> false,
                        DeclaredReadSpec.NONE,
                        Set.of(),
                        null,
                        10,
                        null,
                        1,
                        TransportVersion.current(),
                        false
                    ).withPagedListing(true);
                    SplitDiscoveryResult res = async ? discoverAsync(fsp, ctx, io) : fsp.discoverSplits(ctx);
                    assertNull(res.resume());
                    // 1 cost probe page + 1 bounded flat list (no unbounded retry).
                    assertEquals("bounded prefix covering demand must not retry unbounded (async=" + async + ")", 2, coveredLists.get());
                    assertTrue(
                        "bounded prefix covering demand must stop within 3 files (async=" + async + "), got " + res.splits().size(),
                        res.splits().size() >= 2 && res.splits().size() <= 3
                    );
                    Releasables.close(res.planningReservation());
                }

                // Case 2: 3-file bounded prefix (2 matching files * 1 row = 2 < rowLimit=10) -> retries once with UNBOUNDED.
                AtomicInteger retryLists = new AtomicInteger();
                AtomicInteger retryOpened = new AtomicInteger();
                ListingWalkHarness baseRetry = new ListingWalkHarness(files, 10);
                StorageProvider retryHarness = new DelegatingStorageProvider() {
                    @Override
                    protected StorageProvider delegate() {
                        return baseRetry;
                    }

                    @Override
                    public void close() throws IOException {
                        baseRetry.close();
                    }

                    @Override
                    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                        retryLists.incrementAndGet();
                        return baseRetry.listObjects(prefix, recursive);
                    }

                    @Override
                    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
                        retryLists.incrementAndGet();
                        return baseRetry.listObjects(prefix, namePrefix, recursive);
                    }

                    @Override
                    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                        throws IOException {
                        retryLists.incrementAndGet();
                        return baseRetry.listObjectsPage(dir, namePrefix, recursive, token);
                    }
                };
                try (
                    ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY);
                    StorageProviderRegistry reg = registry(retryHarness, settings)
                ) {
                    FileSplitProvider fsp = rangeLimitProvider(reg, cache, settings, "parquet", ".parquet", retryOpened, 1L);
                    SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                        meta,
                        sample,
                        Map.of(),
                        FFW,
                        schema,
                        List.of(yearEquals(2025), intGte("part", 0)),
                        ExternalSchema.EMPTY,
                        null,
                        SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                        () -> false,
                        DeclaredReadSpec.NONE,
                        Set.of(),
                        null,
                        10,
                        null,
                        1,
                        TransportVersion.current(),
                        false
                    ).withPagedListing(true);
                    SplitDiscoveryResult res = async ? discoverAsync(fsp, ctx, io) : fsp.discoverSplits(ctx);
                    assertNull(res.resume());
                    if (async) {
                        assertTrue(
                            "short uncovered bounded prefix must retry unbounded to cover demand, got " + res.splits().size(),
                            res.splits().size() >= 10
                        );
                    } else {
                        assertEquals("short uncovered bounded prefix must retry unbounded to cover demand", 10, res.splits().size());
                    }
                    assertTrue(
                        "short uncovered bounded prefix must retry listing (async=" + async + "), got " + retryLists.get(),
                        retryLists.get() >= 3
                    );
                    Releasables.close(res.planningReservation());
                }
            }
        } finally {
            terminate(io);
        }
    }

    public void testWalkFilterExcludesFileRejectsFromValidationEntries() {
        StorageEntry kept = entry("s3://bucket/logs/year=2025/month=1/keep.csv");
        StorageEntry fileRejected = entry("s3://bucket/logs/year=2025/month=abc/skip.csv");
        StorageEntry partRejected = entry("s3://bucket/logs/year=2024/month=xyz/keep.csv");
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(FFW);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of(2025)),
            new PartitionFilterHintExtractor.PartitionFilterHint(
                "_file.name",
                PartitionFilterHintExtractor.Operator.EQUALS,
                List.of("keep.csv")
            )
        );
        GlobExpander.WalkFilterResult walkFiltered = GlobExpander.filterListingEntriesForWalk(
            List.of(kept, fileRejected, partRejected),
            null,
            StoragePath.of("s3://bucket/logs/" + "**/*.csv").patternPrefix(),
            "**/*.csv",
            hints,
            partitionConfig,
            ExclusionConfig.fromConfig(FFW).compile(),
            PlanningMemory.NONE,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            0L,
            0L,
            0,
            new AtomicInteger(),
            null,
            true
        );
        assertEquals(List.of(kept), walkFiltered.filtered().kept());
        assertEquals(
            "_file.* reject must be excluded while partition-value reject stays in validationEntries",
            List.of(kept, partRejected),
            walkFiltered.validationEntries()
        );
    }

    /**
     * Deterministic reproduction of the Phase-1 post-callback alias race: the bounded async listener
     * delivers the tagged complete listing and parks before {@code cachedListingAsync} calls
     * {@code publishListingIfAbsent}. Phase 2 (non-reducing {@code LIMIT 3}) must reuse the handed
     * list with zero live {@code listObjectsPage} calls and zero writes back to the shared cache.
     * Release/join stays inside the resource scope so cache and registry remain open until the
     * parked producer settles.
     */
    public void testHandedCompleteListingReusesWithoutCanonicalAliasOrWriteBack() throws Exception {
        List<StorageEntry> files = csvFiles(9);
        ListingWalkHarness harness = new ListingWalkHarness(files, 20);
        AtomicInteger pageTwoCalls = new AtomicInteger();
        harness.setOnListObjectsPageExit(prefix -> pageTwoCalls.incrementAndGet());
        ExecutorService producerExec = Executors.newSingleThreadExecutor();
        ExecutorService io = Executors.newFixedThreadPool(2);
        CountDownLatch releaseProducer = new CountDownLatch(1);
        PlainActionFuture<FileList> deliveredFuture = new PlainActionFuture<>();
        AtomicReference<Throwable> producerError = new AtomicReference<>();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            try {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                ListingCacheKey canonicalKey = DatasetListingService.listingCacheKey(
                    PATTERN,
                    StoragePath.of(PATTERN),
                    "",
                    "",
                    null,
                    FFW,
                    ListingExtents.UNBOUNDED,
                    null
                );
                long genBefore = cache.captureListingGeneration(canonicalKey);

                producerExec.execute(
                    () -> ls.cachedListingAsync(
                        PATTERN,
                        StoragePath.of(PATTERN),
                        harness,
                        "",
                        "",
                        null,
                        FFW,
                        bytes -> {},
                        () -> false,
                        2,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE,
                        k -> {},
                        new ListingExtents(100),
                        ActionListener.wrap(listing -> {
                            deliveredFuture.onResponse(listing);
                            try {
                                if (releaseProducer.await(10, TimeUnit.SECONDS) == false) {
                                    producerError.compareAndSet(null, new IllegalStateException("timed out waiting for releaseProducer"));
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                producerError.compareAndSet(null, e);
                            }
                        }, deliveredFuture::onFailure),
                        null,
                        false
                    )
                );

                FileList delivered = deliveredFuture.actionGet(10, TimeUnit.SECONDS);
                assertEquals(new FileList.CanonicalListingProvenance(canonicalKey, genBefore), delivered.canonicalListingProvenance());
                assertNull("canonical alias must still be absent while listener is parked", cache.getListingIfPresent(canonicalKey));
                assertEquals("Phase 1 must cost exactly 1 eager LIST page", 1, harness.listObjectPages());

                FileSplitProvider fsp = cachedProvider(reg, ls);
                SplitDiscoveryContext handedCtx = new SplitDiscoveryContext(
                    metadata(),
                    delivered,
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
                    3,
                    null,
                    1
                ).withPagedListing(true);

                SplitDiscoveryResult result = discoverAsync(fsp, handedCtx, io);
                try {
                    assertEquals(9, result.splits().size());
                    assertEquals("Phase 2 must issue 0 live listObjectsPage calls", 0, pageTwoCalls.get());
                    assertEquals("total LIST pages across Phase 1 + Phase 2 must be 1", 1, harness.listObjectPages());
                    assertNull("handed shortcut must not write canonical alias", cache.getListingIfPresent(canonicalKey));
                    assertNull("handed shortcut must not write prefix entry", cache.getPrefixListingIfPresent(canonicalKey));
                } finally {
                    closeDiscoveryResult(result);
                }
            } finally {
                releaseProducer.countDown();
                producerExec.shutdown();
                try {
                    if (producerExec.awaitTermination(10, TimeUnit.SECONDS) == false) {
                        producerError.compareAndSet(null, new IllegalStateException("timed out waiting for producer exit"));
                    }
                } finally {
                    try {
                        if (producerExec.isTerminated() == false) {
                            terminate(producerExec);
                        }
                    } finally {
                        terminate(io);
                    }
                }
            }
            assertNull("parked producer gate failed: " + producerError.get(), producerError.get());
        }
    }

    /**
     * Isolated negative controls for the Phase-1 handed-listing shortcut. Clears shared cache before
     * every case so live EOF promotion from an earlier case cannot mask the next rejection.
     */
    public void testHandedCompleteListingRejectsInvalidationCollisionMismatchAndSubset() throws Exception {
        List<StorageEntry> files = csvFiles(5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        AtomicInteger pageTwoCalls = new AtomicInteger();
        harness.setOnListObjectsPageExit(prefix -> pageTwoCalls.incrementAndGet());
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry regA = identityReg(harness, "id-a", "secret-a");
            StorageProviderRegistry regB = identityReg(harness, "id-a", "secret-b");
            StorageProviderRegistry regOtherStore = identityReg(harness, "id-b", "secret-a")
        ) {
            try {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                FileSplitProvider fspA = cachedProvider(regA, ls);
                FileSplitProvider fspB = cachedProvider(regB, ls);
                FileSplitProvider fspOtherStore = cachedProvider(regOtherStore, ls);
                ListingCacheKey keyA = DatasetListingService.listingCacheKey(
                    PATTERN,
                    StoragePath.of(PATTERN),
                    "id-a",
                    "secret-a",
                    null,
                    FFW,
                    ListingExtents.UNBOUNDED,
                    null
                );
                FileList rawComplete = GlobExpander.fileListOf(files, PATTERN);

                // Baseline: matching key and current generation reuses with 0 live pages.
                clearAndAssertAbsent(cache, keyA);
                long gen0 = cache.captureListingGeneration(keyA);
                FileList tagged0 = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, gen0)
                );
                SplitDiscoveryResult ok = discoverAsync(fspA, handedPagedCtx(tagged0, FFW), io);
                closeDiscoveryResult(ok);
                assertEquals(0, pageTwoCalls.get());

                // Invalidation between Phase 1 and Phase 2 rejects stale generation.
                clearAndAssertAbsent(cache, keyA);
                long genInv = cache.captureListingGeneration(keyA);
                FileList taggedInv = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, genInv)
                );
                cache.invalidateListingsAt(StoragePath.of(PATTERN), "id-a");
                assertNull(cache.getListingIfPresent(keyA));
                SplitDiscoveryResult afterInvalidation = discoverAsync(fspA, handedPagedCtx(taggedInv, FFW), io);
                closeDiscoveryResult(afterInvalidation);
                assertEquals(1, pageTwoCalls.get());

                // Unrelated dataset invalidation in same partition is a safe false negative (keyA stays absent).
                clearAndAssertAbsent(cache, keyA);
                long gen1 = cache.captureListingGeneration(keyA);
                FileList tagged1 = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, gen1)
                );
                String patternB = null;
                for (int i = 0; i < 10_000; i++) {
                    String cand = "s3://bucket/unrelated-" + i + "/*.csv";
                    long before = cache.captureListingGeneration(keyA);
                    cache.invalidateListingsAt(StoragePath.of(cand), "id-a");
                    if (cache.captureListingGeneration(keyA) != before) {
                        patternB = cand;
                        break;
                    }
                }
                assertNotNull(patternB);
                assertNull(cache.getListingIfPresent(keyA));
                assertNotEquals(gen1, cache.captureListingGeneration(keyA));
                SplitDiscoveryResult afterCollision = discoverAsync(fspA, handedPagedCtx(tagged1, FFW), io);
                closeDiscoveryResult(afterCollision);
                assertEquals(2, pageTwoCalls.get());

                // Narrowed-source provenance (identity-changing _file.name hint on flat glob) must not satisfy an unnarrowed scan.
                clearAndAssertAbsent(cache, keyA);
                List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
                    new PartitionFilterHintExtractor.PartitionFilterHint(
                        FileMetadataColumns.NAME,
                        PartitionFilterHintExtractor.Operator.EQUALS,
                        List.of("part-0.csv")
                    )
                );
                ListingCacheKey hintedKey = DatasetListingService.listingCacheKey(
                    PATTERN,
                    StoragePath.of(PATTERN),
                    "id-a",
                    "secret-a",
                    hints,
                    FFW,
                    ListingExtents.UNBOUNDED,
                    null
                );
                assertNotEquals("file metadata hint must change canonical listing key", keyA, hintedKey);
                FileList taggedHinted = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(hintedKey, cache.captureListingGeneration(hintedKey))
                );
                SplitDiscoveryResult afterHintMismatch = discoverAsync(fspA, handedPagedCtx(taggedHinted, FFW), io);
                try {
                    assertEquals(files.size(), afterHintMismatch.splits().size());
                } finally {
                    closeDiscoveryResult(afterHintMismatch);
                }
                assertEquals(3, pageTwoCalls.get());

                // Folder-range provenance mismatch must not satisfy a scan without that folder-range predicate.
                clearAndAssertAbsent(cache, keyA);
                FolderRangePredicate folderRange = new FolderRangePredicate() {
                    @Override
                    public boolean mayContain(Map<String, String> boundKeyValues) {
                        return true;
                    }

                    @Override
                    public String identity() {
                        return "year>=2025";
                    }

                    @Override
                    public List<String> bindKeys() {
                        return List.of("year");
                    }
                };
                ListingCacheKey folderRangeKey = DatasetListingService.listingCacheKey(
                    PATTERN,
                    StoragePath.of(PATTERN),
                    "id-a",
                    "secret-a",
                    null,
                    FFW,
                    ListingExtents.UNBOUNDED,
                    folderRange
                );
                assertNotEquals("folder-range predicate must change canonical listing key", keyA, folderRangeKey);
                FileList taggedFolderRange = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(folderRangeKey, cache.captureListingGeneration(folderRangeKey))
                );
                SplitDiscoveryResult afterFolderRangeMismatch = discoverAsync(fspA, handedPagedCtx(taggedFolderRange, FFW), io);
                try {
                    assertEquals(files.size(), afterFolderRangeMismatch.splits().size());
                } finally {
                    closeDiscoveryResult(afterFolderRangeMismatch);
                }
                assertEquals(4, pageTwoCalls.get());

                // Secret identity mismatch rejects reuse.
                clearAndAssertAbsent(cache, keyA);
                long gen2 = cache.captureListingGeneration(keyA);
                FileList tagged2 = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, gen2)
                );
                SplitDiscoveryResult afterMismatch = discoverAsync(fspB, handedPagedCtx(tagged2, FFW), io);
                closeDiscoveryResult(afterMismatch);
                assertEquals(5, pageTwoCalls.get());

                // Storage identity mismatch rejects reuse.
                clearAndAssertAbsent(cache, keyA);
                long gen3 = cache.captureListingGeneration(keyA);
                FileList tagged3 = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, gen3)
                );
                SplitDiscoveryResult afterStoreMismatch = discoverAsync(fspOtherStore, handedPagedCtx(tagged3, FFW), io);
                closeDiscoveryResult(afterStoreMismatch);
                assertEquals(6, pageTwoCalls.get());

                // Config drift (different file_exclusions) rejects reuse.
                clearAndAssertAbsent(cache, keyA);
                long genCfg = cache.captureListingGeneration(keyA);
                FileList taggedCfg = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, genCfg)
                );
                Map<String, Object> exclCfg = Map.of("schema_resolution", "first_file_wins", "file_exclusions", List.of("*.tmp"));
                SplitDiscoveryResult afterConfigMismatch = discoverAsync(fspA, handedPagedCtx(taggedCfg, exclCfg), io);
                closeDiscoveryResult(afterConfigMismatch);
                assertEquals(7, pageTwoCalls.get());

                // Real FileLists.subset derived from a tagged parent must drop provenance and reject reuse.
                clearAndAssertAbsent(cache, keyA);
                FileList taggedParent = FileList.withCanonicalListingProvenance(
                    rawComplete,
                    new FileList.CanonicalListingProvenance(keyA, cache.captureListingGeneration(keyA))
                );
                FileList prunedSubset = FileLists.subset(taggedParent, new int[] { 0, 1 });
                assertNull(prunedSubset.canonicalListingProvenance());
                SplitDiscoveryResult afterSubset = discoverAsync(fspA, handedPagedCtx(prunedSubset, FFW), io);
                closeDiscoveryResult(afterSubset);
                assertEquals(8, pageTwoCalls.get());

                // Untracked complete list carries null provenance and rejects reuse.
                clearAndAssertAbsent(cache, keyA);
                assertNull(rawComplete.canonicalListingProvenance());
                SplitDiscoveryResult afterUntracked = discoverAsync(fspA, handedPagedCtx(rawComplete, FFW), io);
                closeDiscoveryResult(afterUntracked);
                assertEquals(9, pageTwoCalls.get());

                // Live-store added-file control: after invalidation, Phase 2 observes the newly added file.
                clearAndAssertAbsent(cache, keyA);
                List<StorageEntry> expandedFiles = new ArrayList<>(files);
                expandedFiles.add(entry("s3://bucket/logs/part-new.csv"));
                ListingWalkHarness expandedHarness = new ListingWalkHarness(expandedFiles, 10);
                try (StorageProviderRegistry expandedReg = identityReg(expandedHarness, "id-a", "secret-a")) {
                    FileSplitProvider expandedFsp = cachedProvider(expandedReg, ls);
                    long gen4 = cache.captureListingGeneration(keyA);
                    FileList tagged4 = FileList.withCanonicalListingProvenance(
                        rawComplete,
                        new FileList.CanonicalListingProvenance(keyA, gen4)
                    );
                    cache.invalidateListingsAt(StoragePath.of(PATTERN), "id-a");
                    SplitDiscoveryResult freshRes = discoverAsync(expandedFsp, handedPagedCtx(tagged4, FFW), io);
                    try {
                        assertEquals(1, expandedHarness.listObjectPages());
                        assertEquals(6, freshRes.splits().size());
                        assertTrue(freshRes.splits().stream().anyMatch(s -> "part-new.csv".equals(((FileSplit) s).path().objectName())));
                    } finally {
                        closeDiscoveryResult(freshRes);
                    }
                }
            } finally {
                terminate(io);
            }
        }
    }

    /**
     * Handed-complete reuse must match alias-present splits, order, lengths, partition values,
     * warnings, {@code usedPagedListing}, and positive-then-zero breaker accounting when both contexts
     * carry the same Phase-1 complete list (differing only in provenance).
     */
    public void testHandedCompleteListingMatchesAliasPresentEquivalence() throws Exception {
        Map<String, DataType> pTypes = new java.util.LinkedHashMap<>();
        pTypes.put("year", DataType.INTEGER);
        List<DatasetField> schema = List.of(DatasetField.value("year", DataType.INTEGER, true));
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2025/part-0.csv"),
            entry("s3://bucket/logs/year=2025/part-1.csv"),
            entry("s3://bucket/logs/year=2026/part-2.csv"),
            entry("s3://bucket/logs/year=2026/part-3.csv")
        );
        String pat = "s3://bucket/logs/year=*/*.csv";
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService aliasCache = new ExternalSourceCacheService(CACHE_SETTINGS);
            ExternalSourceCacheService handedCache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            try {
                ListingCacheKey key = publishWarm(aliasCache, pat, "", "", files, pm);
                FileList untagged = GlobExpander.compact(GlobExpander.fileListOf(files, pat, pm), "s3://bucket/logs/");
                FileList tagged = FileList.withCanonicalListingProvenance(
                    untagged,
                    new FileList.CanonicalListingProvenance(key, handedCache.captureListingGeneration(key))
                );
                SourceMetadata meta = new SimpleSourceMetadata(schema, "csv", pat);
                AtomicLong aliasHeld = new AtomicLong();
                AtomicLong handedHeld = new AtomicLong();
                SplitDiscoveryContext aliasCtx = new SplitDiscoveryContext(
                    meta,
                    untagged,
                    Map.of(),
                    FFW,
                    new PartitionMetadata(pTypes, Map.of()),
                    List.of(),
                    new ExternalSchema(schema)
                ).withPagedListing(true).withLive(() -> false, cappedPageMemory(() -> Long.MAX_VALUE, aliasHeld, new AtomicInteger()));
                SplitDiscoveryContext handedCtx = new SplitDiscoveryContext(
                    meta,
                    tagged,
                    Map.of(),
                    FFW,
                    new PartitionMetadata(pTypes, Map.of()),
                    List.of(),
                    new ExternalSchema(schema)
                ).withPagedListing(true).withLive(() -> false, cappedPageMemory(() -> Long.MAX_VALUE, handedHeld, new AtomicInteger()));

                final boolean aliasUsedPaged;
                final List<String> aliasWarnings;
                final List<StoragePath> aliasPaths;
                final List<Long> aliasLengths;
                final List<Map<String, Object>> aliasPartitions;
                SplitDiscoveryResult aliasRes = discoverAsync(
                    cachedProvider(reg, new DatasetListingService(CACHE_SETTINGS, aliasCache, null, null, null)),
                    aliasCtx,
                    io
                );
                try {
                    assertTrue("alias path must charge memory", aliasHeld.get() > 0L);
                    aliasUsedPaged = aliasRes.usedPagedListing();
                    aliasWarnings = aliasRes.warnings();
                    aliasPaths = aliasRes.splits().stream().map(s -> ((FileSplit) s).path()).toList();
                    aliasLengths = aliasRes.splits().stream().map(s -> ((FileSplit) s).length()).toList();
                    aliasPartitions = aliasRes.splits().stream().map(s -> ((FileSplit) s).partitionValues()).toList();
                } finally {
                    closeDiscoveryResult(aliasRes);
                }
                assertEquals(0L, aliasHeld.get());

                SplitDiscoveryResult handedRes = discoverAsync(
                    cachedProvider(reg, new DatasetListingService(CACHE_SETTINGS, handedCache, null, null, null)),
                    handedCtx,
                    io
                );
                try {
                    assertEquals(0, harness.listObjectPages());
                    assertTrue("handed path must charge memory", handedHeld.get() > 0L);
                    assertEquals(aliasUsedPaged, handedRes.usedPagedListing());
                    assertEquals(aliasWarnings, handedRes.warnings());
                    assertEquals(aliasPaths, handedRes.splits().stream().map(s -> ((FileSplit) s).path()).toList());
                    assertEquals(aliasLengths, handedRes.splits().stream().map(s -> ((FileSplit) s).length()).toList());
                    assertEquals(aliasPartitions, handedRes.splits().stream().map(s -> ((FileSplit) s).partitionValues()).toList());
                    assertNull(handedCache.getListingIfPresent(key));
                } finally {
                    closeDiscoveryResult(handedRes);
                }
                assertEquals(0L, handedHeld.get());
            } finally {
                terminate(io);
            }
        }
    }

    /**
     * Covers priority (complete cache > handed complete > cached prefix), multi-slice handed drain
     * with zero cache write-back, early close, async cancellation, and breaker-tripped fallback.
     */
    public void testHandedCompleteListingPriorityMultiSliceCancelAndBreakerFallback() throws Exception {
        List<StorageEntry> files = csvFiles(FileSplitProvider.SYNTHETIC_PAGE_SIZE + 5);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        AtomicInteger pageTwoCalls = new AtomicInteger();
        harness.setOnListObjectsPageExit(prefix -> pageTwoCalls.incrementAndGet());
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            try {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                FileSplitProvider fsp = cachedProvider(reg, ls);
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
                FileList complete = GlobExpander.compact(GlobExpander.fileListOf(files, PATTERN), "s3://bucket/logs/");
                long gen = cache.captureListingGeneration(key);
                FileList tagged = FileList.withCanonicalListingProvenance(complete, new FileList.CanonicalListingProvenance(key, gen));

                // Priority 1: valid complete cache (5 entries) wins over handed tagged list (2 entries).
                List<StorageEntry> five = csvFiles(5);
                publishWarm(cache, PATTERN, "", "", five, null);
                FileList twoTagged = FileList.withCanonicalListingProvenance(
                    GlobExpander.compact(GlobExpander.fileListOf(csvFiles(2), PATTERN), "s3://bucket/logs/"),
                    new FileList.CanonicalListingProvenance(key, cache.captureListingGeneration(key))
                );
                SplitDiscoveryResult cacheWon = discoverAsync(fsp, handedPagedCtx(twoTagged, FFW), io);
                try {
                    assertEquals(5, cacheWon.splits().size());
                    assertEquals(0, pageTwoCalls.get());
                } finally {
                    closeDiscoveryResult(cacheWon);
                }

                // Priority 2: eligible handed complete (5 entries) wins over cached durable prefix (2 entries).
                clearAndAssertAbsent(cache, key);
                long pfxGen = cache.captureListingGeneration(key);
                assertTrue(cache.publishPrefixListingIfLonger(key, csvFiles(2), "tok-1", 2L, pfxGen) >= 0L);
                assertNotNull(cache.getPrefixListingIfPresent(key));
                FileList fiveTagged = FileList.withCanonicalListingProvenance(
                    GlobExpander.compact(GlobExpander.fileListOf(five, PATTERN), "s3://bucket/logs/"),
                    new FileList.CanonicalListingProvenance(key, pfxGen)
                );
                SplitDiscoveryResult handedWon = discoverAsync(fsp, handedPagedCtx(fiveTagged, FFW), io);
                try {
                    assertEquals(5, handedWon.splits().size());
                    assertNull("handed complete must skip prefix tail", handedWon.resume());
                    assertEquals(0, pageTwoCalls.get());
                } finally {
                    closeDiscoveryResult(handedWon);
                }

                // Multi-slice handed full drain with zero write-back and zero leaked bytes.
                clearAndAssertAbsent(cache, key);
                FileList freshTagged = FileList.withCanonicalListingProvenance(
                    complete,
                    new FileList.CanonicalListingProvenance(key, cache.captureListingGeneration(key))
                );
                AtomicLong drainHeld = new AtomicLong();
                SplitDiscoveryContext drainCtx = handedPagedCtx(freshTagged, FFW).withLive(
                    () -> false,
                    cappedPageMemory(() -> Long.MAX_VALUE, drainHeld, new AtomicInteger())
                );
                int totalSplits = 0;
                ListingResume resume = null;
                try {
                    do {
                        SplitDiscoveryResult slice = discoverAsync(fsp, resume == null ? drainCtx : drainCtx.withResume(resume), io);
                        try {
                            totalSplits += slice.splits().size();
                            resume = slice.resume();
                        } finally {
                            Releasables.close(slice.planningReservation());
                        }
                    } while (resume != null);
                } finally {
                    if (resume != null) {
                        Releasables.close(resume.fanOut());
                    }
                }
                assertEquals(files.size(), totalSplits);
                assertEquals(0, pageTwoCalls.get());
                assertEquals(0L, drainHeld.get());
                assertNull(cache.getListingIfPresent(key));
                assertNull(cache.getPrefixListingIfPresent(key));

                // Multi-slice early close releases all leased bytes.
                AtomicLong earlyHeld = new AtomicLong();
                SplitDiscoveryContext earlyCtx = handedPagedCtx(freshTagged, FFW).withLive(
                    () -> false,
                    cappedPageMemory(() -> Long.MAX_VALUE, earlyHeld, new AtomicInteger())
                );
                SplitDiscoveryResult page1 = discoverAsync(fsp, earlyCtx, io);
                try {
                    assertNotNull(page1.resume());
                } finally {
                    closeDiscoveryResult(page1);
                }
                assertEquals(0L, earlyHeld.get());

                // Async cancellation armed on the first successful reservePage exercises real pager.close() cleanup.
                clearAndAssertAbsent(cache, key);
                AtomicLong cancelHeld = new AtomicLong();
                AtomicLong cancelPeak = new AtomicLong();
                AtomicBoolean cancelFlag = new AtomicBoolean();
                AtomicBoolean cancelArmed = new AtomicBoolean();
                FileList cancelTagged = FileList.withCanonicalListingProvenance(
                    complete,
                    new FileList.CanonicalListingProvenance(key, cache.captureListingGeneration(key))
                );
                PlanningMemory cancelBase = cappedPageMemory(() -> Long.MAX_VALUE, cancelHeld, new AtomicInteger());
                PlanningMemory cancelOnReserve = new PlanningMemory() {
                    @Override
                    public void reserve(long bytes) {
                        cancelBase.reserve(bytes);
                    }

                    @Override
                    public Releasable reservePage(long bytes) {
                        Releasable lease = cancelBase.reservePage(bytes);
                        cancelPeak.accumulateAndGet(cancelHeld.get(), Math::max);
                        if (cancelArmed.compareAndSet(false, true)) {
                            cancelFlag.set(true);
                        }
                        return lease;
                    }
                };
                SplitDiscoveryContext cancelCtx = handedPagedCtx(cancelTagged, FFW).withLive(cancelFlag::get, cancelOnReserve);
                expectThrows(TaskCancelledException.class, () -> discoverAsync(fsp, cancelCtx, io));
                assertTrue("cancel must arm after snapshot lease acquired", cancelPeak.get() >= complete.planningBytes());
                assertEquals(0L, cancelHeld.get());

                // Breaker-tripped fallback on snapshotBytes falls back cleanly to live listObjectsPage.
                clearAndAssertAbsent(cache, key);
                FileList tightTagged = FileList.withCanonicalListingProvenance(
                    complete,
                    new FileList.CanonicalListingProvenance(key, cache.captureListingGeneration(key))
                );
                AtomicLong tightHeld = new AtomicLong();
                AtomicLong tightPeak = new AtomicLong();
                int pagesBeforeFallback = pageTwoCalls.get();
                long cap = Math.max(1L, complete.planningBytes() - 1);
                PlanningMemory tightBase = cappedPageMemory(() -> cap, tightHeld, new AtomicInteger());
                PlanningMemory tightMemory = new PlanningMemory() {
                    @Override
                    public void reserve(long bytes) {
                        tightBase.reserve(bytes);
                    }

                    @Override
                    public Releasable reservePage(long bytes) {
                        Releasable lease = tightBase.reservePage(bytes);
                        tightPeak.accumulateAndGet(tightHeld.get(), Math::max);
                        return lease;
                    }
                };
                SplitDiscoveryContext tightCtx = handedPagedCtx(tightTagged, FFW).withLive(() -> false, tightMemory);
                SplitDiscoveryResult liveFallback = discoverAsync(fsp, tightCtx, io);
                try {
                    assertTrue("tight breaker must fall back to live paging", pageTwoCalls.get() > pagesBeforeFallback);
                    assertTrue("peak held bytes must stay within cap", tightPeak.get() <= cap);
                } finally {
                    closeDiscoveryResult(liveFallback);
                }
                assertEquals(0L, tightHeld.get());
            } finally {
                terminate(io);
            }
        }
    }

    /**
     * When a handed complete listing references an object that disappeared, {@code RELIST_EAGER}
     * invalidates and retries once against the live store without looping.
     */
    public void testHandedCompleteListingStaleObjectRelistsOnce() throws Exception {
        long fileBytes = 2L * 1024 * 1024;
        List<StorageEntry> staleEntries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/logs/a.csv"), fileBytes, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/logs/b.csv"), fileBytes, Instant.EPOCH)
        );
        List<StorageEntry> liveEntries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/logs/a.csv"), fileBytes, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/logs/c.csv"), fileBytes, Instant.EPOCH)
        );
        ListingWalkHarness harness = new ListingWalkHarness(liveEntries, 10);
        harness.setOnNewStream(path -> {
            if ("b.csv".equals(path.objectName())) {
                throw new ExternalClientException(ExternalClientException.Condition.OBJECT_NOT_FOUND, path, "", "");
            }
            return new ByteArrayInputStream("id,v\n1,ok\n".getBytes(StandardCharsets.UTF_8));
        });
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            try {
                DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
                Map<String, Object> cfg = Map.of("schema_resolution", "first_file_wins", "mode", "plain");
                ListingCacheKey key = DatasetListingService.listingCacheKey(
                    PATTERN,
                    StoragePath.of(PATTERN),
                    "",
                    "",
                    null,
                    cfg,
                    ListingExtents.UNBOUNDED,
                    null
                );
                FileList staleTagged = FileList.withCanonicalListingProvenance(
                    GlobExpander.fileListOf(staleEntries, PATTERN),
                    new FileList.CanonicalListingProvenance(key, cache.captureListingGeneration(key))
                );
                FileSplitProvider fsp = warmProvider(reg, ls, csvFormats(), 512L * 1024);
                SplitDiscoveryResult result = discoverAsync(fsp, handedPagedCtx(staleTagged, cfg), io);
                try {
                    assertEquals("stale handed shortcut must relist live store once", 1, harness.listObjectsRequests());
                    List<String> names = result.splits().stream().map(s -> ((FileSplit) s).path().objectName()).distinct().toList();
                    assertEquals(List.of("a.csv", "c.csv"), names);
                } finally {
                    closeDiscoveryResult(result);
                }
            } finally {
                terminate(io);
            }
        }
    }

    private static SplitDiscoveryContext handedPagedCtx(FileList fileList, Map<String, Object> config) {
        return new SplitDiscoveryContext(metadata(), fileList, config, PartitionMetadata.EMPTY, List.of()).withPagedListing(true);
    }

    private static void clearAndAssertAbsent(ExternalSourceCacheService cache, ListingCacheKey key) {
        cache.clearAll();
        assertNull(cache.getListingIfPresent(key));
        assertNull(cache.getPrefixListingIfPresent(key));
    }

    private static void closeDiscoveryResult(SplitDiscoveryResult result) {
        Releasables.close(result.resume() == null ? null : result.resume().fanOut(), result.planningReservation());
    }

    public void testNonDurableContinuationMultiPageAndTokenRejection() throws Exception {
        // Exercises the generic non-durable continuation contract (supportsDurableContinuation=false):
        // multi-page walk covers every entry without prefix caching, and a canned continuation-token
        // rejection propagates cleanly on page 2. Real GCS provider coverage lives in GcsStorageProviderTests.
        withFaultEnv(env -> {
            env.harness().setSupportsDurableContinuation(false);
            ListingCacheKey key = defaultPrefixKey();

            assertWalksAllUnique(env.fsp(), env.ctx(), 6);
            assertEquals(3, env.harness().listObjectPages());
            assertNull(env.cache().getPrefixListingIfPresent(key));

            SplitDiscoveryResult p1 = env.fsp().discoverSplits(env.ctx());
            assertNotNull(p1.resume());
            env.nextIo().set(invalidToken("Provider rejected continuation token"));
            expectThrows(RuntimeException.class, () -> env.fsp().discoverSplits(env.ctx().withResume(p1.resume())));
            assertNull(env.cache().getPrefixListingIfPresent(key));
        });
    }

    /**
     * Regression for PR #171491 comment 5032199223: untagged, truncated, and stale-generation
     * handed listings must be rejected by the cheap eligibility and provenance checks before
     * {@code isRangeAwareShape} resolves the format reader, while eligible listings still reuse.
     */
    public void testCanReuseHandedCompleteListingSkipsReaderResolutionUntilEligible() throws Exception {
        List<StorageEntry> files = csvFiles(3);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        AtomicInteger readerResolutions = new AtomicInteger();
        FormatReaderRegistry countingFormats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        countingFormats.registerLazy("csv", (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")) {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                readerResolutions.incrementAndGet();
                return super.withConfigTrackingConsumedKeys(config);
            }
        }, Settings.EMPTY, null);
        countingFormats.registerExtension(".csv", "csv");
        countingFormats.byName("csv");

        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(CACHE_SETTINGS);
            StorageProviderRegistry reg = registry(harness)
        ) {
            DatasetListingService ls = new DatasetListingService(CACHE_SETTINGS, cache, null, null, null);
            FileSplitProvider fsp = warmProvider(reg, ls, countingFormats, 512L * 1024);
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
            FileList rawComplete = GlobExpander.fileListOf(files, PATTERN);
            long gen = cache.captureListingGeneration(key);
            FileList tagged = FileList.withCanonicalListingProvenance(rawComplete, new FileList.CanonicalListingProvenance(key, gen));
            FileList truncatedTagged = FileList.withCanonicalListingProvenance(
                GlobExpander.truncatedFileListOf(files, PATTERN),
                new FileList.CanonicalListingProvenance(key, gen)
            );
            FileList staleTagged = FileList.withCanonicalListingProvenance(
                rawComplete,
                new FileList.CanonicalListingProvenance(key, gen + 1L)
            );

            assertFalse(fsp.canReuseHandedCompleteListing(handedPagedCtx(rawComplete, FFW), cache, key, 100));
            assertEquals("untagged handed listing must not resolve reader", 0, readerResolutions.get());

            assertFalse(fsp.canReuseHandedCompleteListing(handedPagedCtx(truncatedTagged, FFW), cache, key, 100));
            assertEquals("truncated handed listing must not resolve reader", 0, readerResolutions.get());

            assertFalse(fsp.canReuseHandedCompleteListing(handedPagedCtx(staleTagged, FFW), cache, key, 100));
            assertEquals("stale-generation handed listing must not resolve reader", 0, readerResolutions.get());

            Map<String, Object> nonDefaultOrder = Map.of("schema_resolution", "first_file_wins", "file_order", "desc");
            assertFalse(fsp.canReuseHandedCompleteListing(handedPagedCtx(tagged, nonDefaultOrder), cache, key, 100));
            assertEquals("non-default file order must reject before reader resolution", 0, readerResolutions.get());

            assertTrue(fsp.canReuseHandedCompleteListing(handedPagedCtx(tagged, FFW), cache, key, 100));
            assertEquals("eligible handed listing must resolve reader once", 1, readerResolutions.get());
        }
    }

    /**
     * Verifies a demand LIST breaker trip with {@code concurrency=1}, no speculative request in flight,
     * and no buffered {@code readyPage} still sheds a later slot's {@code prePrimedPage} and retries
     * to completion.
     */
    public void testDemandListBreakerTripShedsPrePrimedPageAndRetries() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        // 3 * unit slotTable + 2 * unit room: part=2 pre-primed (1 * unit) blocks part=1 (2 * unit) until shed.
        LimitedBreaker breaker = new LimitedBreaker("test-shed-preprimed", ByteSizeValue.ofBytes(5L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory memory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        AtomicInteger slot1Calls = new AtomicInteger();
        AtomicInteger slot2Calls = new AtomicInteger();
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                slot1Calls.incrementAndGet();
            } else if (prefix.contains("part=2")) {
                slot2Calls.incrementAndGet();
                awaitQuietly(allowSlot2);
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 1);
            Releasable prePrimedRes = memory.reservePage(unit);
            coord.primeSlotPage(2, new StorageProvider.ListingPage(List.of(files.get(3)), null), prePrimedRes);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            List<String> got = new ArrayList<>();
            try {
                FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
                collectAndRelease(p0, got);
                // Wait for speculative part=1 (concurrency=1) to trip and finish so nothing is in flight or buffered.
                assertBusy(() -> {
                    assertEquals(1, slot1Calls.get());
                    var snap = coord.pageSnapshotForTest();
                    assertEquals(0, snap.inFlight());
                    assertEquals(0, snap.buffered());
                });
                assertEquals(1, trips.get());

                // Demand part=1 trips (3 + 1 prePrimed + 2 > 5), sheds slot 2's pre-primed page, and succeeds on retry.
                FileSplitProvider.ListedPage p1 = awaitPage(coord, 1, null, ctx, io);
                collectAndRelease(p1, got);
                // Release part=2 only after p1's reservation is freed so speculative part=2 does not trip against p1.
                allowSlot2.countDown();
                assertEquals(3, slot1Calls.get());
                assertEquals(2, trips.get());

                // Slot 2 was shed so it must be re-listed from storage.
                FileSplitProvider.ListedPage p2 = awaitPage(coord, 2, null, ctx, io);
                collectAndRelease(p2, got);
                assertEquals(1, slot2Calls.get());
            } finally {
                allowSlot2.countDown();
                coord.close();
            }
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), got);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    /**
     * Deterministically forces a non-speculative demand LIST slot to hit {@link CircuitBreakingException}
     * while a later speculative slot is already buffered, verifying {@code shedAndRetryDemandSlot}
     * sheds the buffered page, frees its reservation, and retries the demand slot to completion.
     */
    public void testDemandListBreakerTripShedsBufferedSpeculativeAndRetries() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        // 3 * unit for slotTable + 2 * unit room (fits part=1 alone, not part=1 + buffered part=2).
        LimitedBreaker breaker = new LimitedBreaker("test-shed-buffered", ByteSizeValue.ofBytes(5L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory memory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        AtomicInteger slot1Calls = new AtomicInteger();
        CountDownLatch slot1Entered = new CountDownLatch(1);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                if (slot1Calls.incrementAndGet() == 1) {
                    slot1Entered.countDown();
                    awaitQuietly(allowSlot1);
                }
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 2);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            List<String> got = new ArrayList<>();
            try {
                // Page 0 emits part=0 while part=1 is held and speculative part=2 buffers (1 * unit held).
                FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
                collectAndRelease(p0, got);
                assertTrue("part=1 must enter before releasing", slot1Entered.await(10, TimeUnit.SECONDS));
                assertBusy(() -> assertEquals("part=2 must be buffered before part=1 resumes", 1, coord.pageSnapshotForTest().buffered()));

                // Register demand waiter for part=1 while part=1 is still in-flight as speculative.
                PlainActionFuture<FileSplitProvider.ListedPage> p1Future = new PlainActionFuture<>();
                coord.nextPage(1, null, ctx, io, null, null, p1Future);
                // Release part=1: attempt 1 (speculative) trips -> attempt 2 (demand) trips -> sheds part=2 -> attempt 3 succeeds.
                allowSlot1.countDown();

                FileSplitProvider.ListedPage p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
                collectAndRelease(p1, got);
                assertEquals(3, slot1Calls.get());
                assertEquals(2, trips.get());

                FileSplitProvider.ListedPage p2 = awaitPage(coord, 2, null, ctx, io);
                collectAndRelease(p2, got);
            } finally {
                coord.close();
            }
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), got);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    /**
     * Deterministically forces a non-speculative demand LIST slot to trip while a later speculative
     * slot is still in flight ({@code AWAITING_DRAIN}), verifying the retry waits until the in-flight
     * speculative slot drains, then succeeds cleanly with no leaks.
     */
    public void testDemandListBreakerTripDrainsInFlightSpeculativeAndRetries() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        LimitedBreaker breaker = new LimitedBreaker("test-shed-inflight", ByteSizeValue.ofBytes(16L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger slot1Calls = new AtomicInteger();
        AtomicInteger slot1ReserveAttempts = new AtomicInteger();
        CountDownLatch slot1FirstEntered = new CountDownLatch(1);
        CountDownLatch allowSlot1First = new CountDownLatch(1);
        CountDownLatch slot2Entered = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        CountDownLatch demandTripped = new CountDownLatch(1);
        PlanningMemory memory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                // Fail part=1's speculative (1st) and demand (2nd) 2-entry reservations while part=2 is in flight.
                if (bytes == 2L * unit && slot1ReserveAttempts.incrementAndGet() <= 2) {
                    if (slot1ReserveAttempts.get() == 2) {
                        demandTripped.countDown();
                    }
                    throw new CircuitBreakingException("forced demand LIST trip", bytes, 0L, CircuitBreaker.Durability.PERMANENT);
                }
                return run.reservePage(bytes);
            }
        };
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                if (slot1Calls.incrementAndGet() == 1) {
                    slot1FirstEntered.countDown();
                    awaitQuietly(allowSlot1First);
                }
            } else if (prefix.contains("part=2")) {
                slot2Entered.countDown();
                awaitQuietly(allowSlot2);
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 2);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            List<String> got = new ArrayList<>();
            try {
                FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
                collectAndRelease(p0, got);
                assertTrue(slot1FirstEntered.await(10, TimeUnit.SECONDS));
                assertTrue("speculative part=2 must be in flight", slot2Entered.await(10, TimeUnit.SECONDS));

                PlainActionFuture<FileSplitProvider.ListedPage> p1Future = new PlainActionFuture<>();
                coord.nextPage(1, null, ctx, io, null, null, p1Future);
                allowSlot1First.countDown();
                assertTrue("demand trip must occur while part=2 is still in flight", demandTripped.await(10, TimeUnit.SECONDS));
                assertBusy(() -> assertTrue("coordinator must register demand drain waiter", coord.isAwaitingDemandDrain()));
                assertEquals(2, slot1Calls.get());
                assertFalse("retry must wait for in-flight speculative slot to drain", p1Future.isDone());
                assertEquals(2, slot1ReserveAttempts.get());

                allowSlot2.countDown();
                FileSplitProvider.ListedPage p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
                collectAndRelease(p1, got);
                assertEquals(3, slot1Calls.get());
                assertEquals(3, slot1ReserveAttempts.get());

                FileSplitProvider.ListedPage p2 = awaitPage(coord, 2, null, ctx, io);
                collectAndRelease(p2, got);
            } finally {
                coord.close();
            }
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), got);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    /**
     * Verifies persistent breaker pressure after shedding speculative work terminates with a single
     * {@link CircuitBreakingException} notification and bounded retries, leaving zero held bytes.
     */
    public void testDemandListBreakerTripPersistentPressureFailsOnceWithoutInfiniteRetry() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        // 3 * unit slotTable + 1 * unit room: part=2 fits, part=1 (2 * unit) can never fit even after shedding part=2.
        LimitedBreaker breaker = new LimitedBreaker("test-shed-persistent", ByteSizeValue.ofBytes(4L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger trips = new AtomicInteger();
        PlanningMemory memory = trackingPageMemory(run, Collections.synchronizedList(new ArrayList<>()), trips);
        AtomicInteger slot1Calls = new AtomicInteger();
        CountDownLatch slot1Entered = new CountDownLatch(1);
        CountDownLatch allowSlot1 = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                if (slot1Calls.incrementAndGet() == 1) {
                    slot1Entered.countDown();
                    awaitQuietly(allowSlot1);
                }
            } else if (prefix.contains("part=2")) {
                awaitQuietly(allowSlot2);
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 2);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            try {
                FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
                collectAndRelease(p0, new ArrayList<>());
                // Release part=2 only after p0's reservation is freed so part=2 buffers instead of tripping.
                allowSlot2.countDown();
                assertTrue(slot1Entered.await(10, TimeUnit.SECONDS));
                assertBusy(() -> assertEquals(1, coord.pageSnapshotForTest().buffered()));

                AtomicInteger notifications = new AtomicInteger();
                AtomicReference<Exception> failure = new AtomicReference<>();
                CountDownLatch done = new CountDownLatch(1);
                coord.nextPage(1, null, ctx, io, null, null, ActionListener.wrap(page -> {
                    notifications.incrementAndGet();
                    Releasables.close(page.listingReservation());
                    page.releaseFiles();
                    done.countDown();
                }, e -> {
                    notifications.incrementAndGet();
                    failure.compareAndSet(null, e);
                    done.countDown();
                }));
                allowSlot1.countDown();

                assertTrue(done.await(10, TimeUnit.SECONDS));
                assertEquals(1, notifications.get());
                assertNotNull(ExceptionsHelper.unwrap(failure.get(), CircuitBreakingException.class));
                // Speculative (1) -> demand (2) -> shed part=2 + single post-shed demand retry (3), then stop.
                assertEquals(3, slot1Calls.get());
                assertEquals(3, trips.get());
            } finally {
                allowSlot2.countDown();
                allowSlot1.countDown();
                coord.close();
            }
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    /**
     * Verifies closing the coordinator while a demand trip is awaiting an in-flight speculative
     * drain completes the waiter exactly once, does not retry after close, and releases all memory.
     */
    public void testDemandListBreakerTripClosedDuringInFlightDrainCleansUp() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        LimitedBreaker breaker = new LimitedBreaker("test-shed-close", ByteSizeValue.ofBytes(16L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger slot1Calls = new AtomicInteger();
        AtomicInteger slot1ReserveAttempts = new AtomicInteger();
        CountDownLatch slot1FirstEntered = new CountDownLatch(1);
        CountDownLatch allowSlot1First = new CountDownLatch(1);
        CountDownLatch slot2Entered = new CountDownLatch(1);
        CountDownLatch allowSlot2 = new CountDownLatch(1);
        CountDownLatch demandTripped = new CountDownLatch(1);
        PlanningMemory memory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                if (bytes == 2L * unit && slot1ReserveAttempts.incrementAndGet() <= 2) {
                    if (slot1ReserveAttempts.get() == 2) {
                        demandTripped.countDown();
                    }
                    throw new CircuitBreakingException("forced demand LIST trip", bytes, 0L, CircuitBreaker.Durability.PERMANENT);
                }
                return run.reservePage(bytes);
            }
        };
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                if (slot1Calls.incrementAndGet() == 1) {
                    slot1FirstEntered.countDown();
                    awaitQuietly(allowSlot1First);
                }
            } else if (prefix.contains("part=2")) {
                slot2Entered.countDown();
                awaitQuietly(allowSlot2);
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(3);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 2);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            AtomicInteger notifications = new AtomicInteger();
            AtomicReference<Exception> failure = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);

            FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
            collectAndRelease(p0, new ArrayList<>());
            assertTrue(slot1FirstEntered.await(10, TimeUnit.SECONDS));
            assertTrue(slot2Entered.await(10, TimeUnit.SECONDS));

            coord.nextPage(1, null, ctx, io, null, null, ActionListener.wrap(page -> {
                notifications.incrementAndGet();
                Releasables.close(page.listingReservation());
                page.releaseFiles();
                done.countDown();
            }, e -> {
                notifications.incrementAndGet();
                failure.compareAndSet(null, e);
                done.countDown();
            }));
            allowSlot1First.countDown();
            assertTrue(demandTripped.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertTrue("coordinator must register demand drain waiter", coord.isAwaitingDemandDrain()));
            assertEquals(2, slot1ReserveAttempts.get());

            coord.close();
            allowSlot2.countDown();

            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(1, notifications.get());
            assertNotNull(failure.get());
            assertEquals(2, slot1Calls.get());
            assertBusy(() -> {
                assertEquals(0L, run.held());
                assertEquals(0L, breaker.getUsed());
            });
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    /**
     * Covers the interleaving where a demand breaker trip starts shedding a buffered speculative page
     * and a later in-flight slot completes while the shed refund is still blocked: the tripped demand
     * slot must stay claimed (never redispatched as speculative), the later slot's page must be dropped,
     * and the single demand retry must run only after both the shed refund and later-slot drain finish.
     */
    public void testDemandBreakerTripClaimsSlotAndDropsLaterSlotCompletionDuringShed() throws Exception {
        String pattern = "s3://bucket/part=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/part=0/f0.csv"),
            entry("s3://bucket/part=1/f1_0.csv"),
            entry("s3://bucket/part=1/f1_1.csv"),
            entry("s3://bucket/part=2/f2_0.csv"),
            entry("s3://bucket/part=2/f2_1.csv"),
            entry("s3://bucket/part=2/f2_2.csv"),
            entry("s3://bucket/part=3/f3_0.csv"),
            entry("s3://bucket/part=3/f3_1.csv"),
            entry("s3://bucket/part=3/f3_2.csv"),
            entry("s3://bucket/part=3/f3_3.csv"),
            entry("s3://bucket/part=3/f3_4.csv")
        );
        List<GlobExpander.Slot> slots = List.of(
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=0/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=1/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=2/"), ""),
            new GlobExpander.Slot.Folder(StoragePath.of("s3://bucket/part=3/"), "")
        );
        long unit = FileList.LISTING_BYTES_PER_ENTRY;
        LimitedBreaker breaker = new LimitedBreaker("test-shed-claim-race", ByteSizeValue.ofBytes(32L * unit));
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        ExternalPlanningReservation.Run run = reservation.openRun();
        AtomicInteger slot1Calls = new AtomicInteger();
        AtomicInteger slot1ReserveAttempts = new AtomicInteger();
        AtomicBoolean shedClosed = new AtomicBoolean();
        AtomicBoolean slot3Closed = new AtomicBoolean();
        AtomicBoolean retrySawShedAndSlot3Done = new AtomicBoolean();
        CountDownLatch slot1FirstEntered = new CountDownLatch(1);
        CountDownLatch allowSlot1First = new CountDownLatch(1);
        CountDownLatch slot3Entered = new CountDownLatch(1);
        CountDownLatch allowSlot3 = new CountDownLatch(1);
        CountDownLatch shedCloseEntered = new CountDownLatch(1);
        CountDownLatch allowShedClose = new CountDownLatch(1);
        CountDownLatch slot3Refunded = new CountDownLatch(1);
        PlanningMemory memory = new PlanningMemory() {
            @Override
            public void reserve(long bytes) {
                run.reserve(bytes);
            }

            @Override
            public Releasable reservePage(long bytes) {
                if (bytes == 2L * unit) {
                    int attempt = slot1ReserveAttempts.incrementAndGet();
                    if (attempt <= 2) {
                        throw new CircuitBreakingException("forced demand LIST trip", bytes, 0L, CircuitBreaker.Durability.PERMANENT);
                    }
                    retrySawShedAndSlot3Done.set(shedClosed.get() && slot3Closed.get());
                    return run.reservePage(bytes);
                }
                Releasable real = run.reservePage(bytes);
                if (bytes == 3L * unit) {
                    AtomicBoolean closed = new AtomicBoolean();
                    return () -> {
                        if (closed.compareAndSet(false, true)) {
                            shedCloseEntered.countDown();
                            awaitQuietly(allowShedClose);
                            try {
                                real.close();
                            } finally {
                                shedClosed.set(true);
                            }
                        }
                    };
                }
                // slotTable is 4 * unit, so part=3 uses 5 files (5 * unit) to keep reservation sizes distinct.
                if (bytes == 5L * unit) {
                    AtomicBoolean closed = new AtomicBoolean();
                    return () -> {
                        if (closed.compareAndSet(false, true)) {
                            try {
                                real.close();
                            } finally {
                                slot3Closed.set(true);
                                slot3Refunded.countDown();
                            }
                        }
                    };
                }
                return real;
            }
        };
        ListingWalkHarness harness = new ListingWalkHarness(files, 10);
        harness.setOnListObjectsPageExit(prefix -> {
            if (prefix.contains("part=1")) {
                if (slot1Calls.incrementAndGet() == 1) {
                    slot1FirstEntered.countDown();
                    awaitQuietly(allowSlot1First);
                }
            } else if (prefix.contains("part=3")) {
                slot3Entered.countDown();
                awaitQuietly(allowSlot3);
            }
        });
        ExecutorService io = Executors.newFixedThreadPool(4);
        try (StorageProviderRegistry reg = registry(harness)) {
            FileSplitProvider.SlotListingCoordinator coord = newCoordinator(reg, pattern, slots, memory, 3);
            SplitDiscoveryContext ctx = reducingPagedContext(pattern).withLive(() -> false, memory);
            List<String> got = new ArrayList<>();
            try {
                FileSplitProvider.ListedPage p0 = awaitPage(coord, 0, null, ctx, io);
                collectAndRelease(p0, got);
                assertTrue(slot1FirstEntered.await(10, TimeUnit.SECONDS));
                assertTrue("later speculative part=3 must be in flight", slot3Entered.await(10, TimeUnit.SECONDS));
                assertBusy(() -> assertEquals(1, coord.pageSnapshotForTest().buffered()));

                PlainActionFuture<FileSplitProvider.ListedPage> p1Future = new PlainActionFuture<>();
                coord.nextPage(1, null, ctx, io, null, null, p1Future);
                allowSlot1First.countDown();
                assertTrue("part=2 shed refund must start after part=1 demand trip", shedCloseEntered.await(10, TimeUnit.SECONDS));

                // Complete later slot part=3 while part=2's shed refund is still blocked.
                allowSlot3.countDown();
                assertTrue("part=3 completion must be dropped and refunded during shed", slot3Refunded.await(10, TimeUnit.SECONDS));
                assertEquals("slot 1 must remain claimed and not redispatched as speculative", 2, slot1Calls.get());
                assertEquals("slot 1 must not start another demand attempt while shed is refunding", 2, slot1ReserveAttempts.get());
                assertEquals("later slot completion during shed must not buffer", 0, coord.bufferedSpeculativePageCount());
                assertEquals("only the claimed demand slot should remain in flight", 1, coord.inFlightFolderCount());
                assertFalse("demand waiter must not complete while shed is refunding", p1Future.isDone());

                allowShedClose.countDown();
                FileSplitProvider.ListedPage p1 = p1Future.actionGet(10, TimeUnit.SECONDS);
                collectAndRelease(p1, got);
                assertTrue("demand retry must start only after shed refund and later-slot drain finish", retrySawShedAndSlot3Done.get());
                assertEquals(3, slot1Calls.get());
                assertEquals(3, slot1ReserveAttempts.get());

                FileSplitProvider.ListedPage p2 = awaitPage(coord, 2, null, ctx, io);
                collectAndRelease(p2, got);
                FileSplitProvider.ListedPage p3 = awaitPage(coord, 3, null, ctx, io);
                collectAndRelease(p3, got);
            } finally {
                allowSlot1First.countDown();
                allowSlot3.countDown();
                allowShedClose.countDown();
                coord.close();
            }
            assertEquals(files.stream().map(e -> e.path().toString()).toList(), got);
            assertEquals(0L, run.held());
            assertEquals(0L, breaker.getUsed());
        } finally {
            Releasables.close(run, reservation);
            terminate(io);
        }
    }

    private static FileSplitProvider.SlotListingCoordinator newCoordinator(
        StorageProviderRegistry reg,
        String pattern,
        List<GlobExpander.Slot> slots,
        PlanningMemory memory,
        int concurrency
    ) {
        Settings settings = Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), concurrency).build();
        FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, reg, null, settings);
        Releasable slotTable = memory.reservePage((long) slots.size() * FileList.LISTING_BYTES_PER_ENTRY);
        return new FileSplitProvider.SlotListingCoordinator(
            provider,
            pattern,
            StoragePath.of("s3://bucket/"),
            "part=*/*.csv",
            true,
            FFW,
            PartitionMetadata.EMPTY,
            List.of(),
            PartitionConfig.fromConfig(FFW),
            ExclusionConfig.fromConfig(FFW).compile(),
            slots,
            slotTable,
            new AtomicInteger(),
            concurrency,
            true,
            null,
            Set.of(),
            Map.of(),
            false
        );
    }

    private static FileSplitProvider.ListedPage awaitPage(
        FileSplitProvider.SlotListingCoordinator coord,
        int slotIndex,
        @Nullable String token,
        SplitDiscoveryContext ctx,
        Executor io
    ) throws Exception {
        PlainActionFuture<FileSplitProvider.ListedPage> pf = new PlainActionFuture<>();
        coord.nextPage(slotIndex, token, ctx, io, null, null, pf);
        return pf.actionGet(10, TimeUnit.SECONDS);
    }

    private static void collectAndRelease(FileSplitProvider.ListedPage page, List<String> out) {
        try {
            for (int i = 0; i < page.files().fileCount(); i++) {
                out.add(page.files().path(i).toString());
            }
        } finally {
            Releasables.close(page.listingReservation());
            page.releaseFiles();
        }
    }
}
