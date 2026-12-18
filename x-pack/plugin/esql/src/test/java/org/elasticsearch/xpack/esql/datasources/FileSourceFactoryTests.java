/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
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
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * Regression tests for the wiring inside {@link FileSourceFactory#operatorFactory()}.
 */
public class FileSourceFactoryTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    /**
     * The config-aware {@code canHandle} lets the file factory claim an extensionless resource when the
     * query config names an explicit, registered format on a scheme we have a storage provider for. Without
     * the override the path-only form rejects extensionless objects, which is why a dataset registered with
     * an explicit {@code format} on an extensionless resource failed to read end to end.
     */
    /** A headered text file binds by provenance only while a node that predates header binding on every split is present. */
    public void testHeaderBindingByProvenanceFollowsTheMinimumTransportVersion() {
        assertFalse(FileSourceFactory.bindsHeaderByProvenance(TransportVersion.current()));
        assertFalse(FileSourceFactory.bindsHeaderByProvenance(FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT));
        assertTrue(
            FileSourceFactory.bindsHeaderByProvenance(
                TransportVersionUtils.getPreviousVersion(FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT)
            )
        );
    }

    public void testCanHandleWithConfigClaimsExtensionlessWhenFormatIsExplicit() {
        FileSourceFactory fileSourceFactory = newFileSourceFactory();

        // Extension still wins on its own, with or without config.
        assertTrue(fileSourceFactory.canHandle("s3://bucket/data.parquet", Map.of()));

        // Extensionless: only claimed when an explicit, registered format is supplied.
        String extensionless = "s3://bucket/data";
        assertFalse("no config -> nothing to infer the format from", fileSourceFactory.canHandle(extensionless, Map.of()));
        assertTrue(
            "explicit registered format claims the extensionless resource",
            fileSourceFactory.canHandle(extensionless, Map.of(FileSourceFactory.CONFIG_FORMAT, "test-parquet"))
        );
        assertFalse(
            "an unregistered format is not claimed",
            fileSourceFactory.canHandle(extensionless, Map.of(FileSourceFactory.CONFIG_FORMAT, "not-a-real-format"))
        );
        assertFalse(
            "no storage provider for the scheme -> not claimed even with an explicit format",
            fileSourceFactory.canHandle("gs://bucket/data", Map.of(FileSourceFactory.CONFIG_FORMAT, "test-parquet"))
        );
    }

    /**
     * An explicit `format` is authoritative: it names the reader directly, so the factory must claim the
     * resource regardless of whether the location has an object name to infer an extension from. Detection
     * (extension-based inference) is only for `auto`/absent, which still require an object name. This mirrors
     * resolveReader, which honors an explicit format unconditionally; canHandle must not reject what
     * resolveReader would resolve.
     */
    public void testCanHandleWithExplicitFormatIsAuthoritativeRegardlessOfObjectName() {
        FileSourceFactory fileSourceFactory = newFileSourceFactory();
        Map<String, Object> explicitFormat = Map.of(FileSourceFactory.CONFIG_FORMAT, "test-parquet");

        // Empty-objectName resources: a bare prefix and a bare authority carry no extension, but an explicit
        // format resolves the reader, so they are claimed.
        assertTrue(
            "trailing-slash prefix with an explicit format is claimed",
            fileSourceFactory.canHandle("s3://bucket/logs/", explicitFormat)
        );
        assertTrue("bare authority with an explicit format is claimed", fileSourceFactory.canHandle("s3://bucket", explicitFormat));

        // file:// has an empty authority but a real absolute path; with an explicit format it must be claimed.
        // Regression: an over-eager host check rejected every file:// URI, breaking extensionless file datasets.
        assertTrue(
            "file:// with an empty authority but a real path is claimed",
            fileSourceFactory.canHandle("file:///opt/data/employees_no_ext", explicitFormat)
        );

        // Regression: a glob already has a non-empty object name ("*") and stays claimed with an explicit format.
        assertTrue("glob with an explicit format is claimed", fileSourceFactory.canHandle("s3://bucket/logs/*", explicitFormat));

        // Without an authoritative format, empty-objectName resources stay on the detection path, which has no
        // extension to work with -> not claimed. `auto` is equivalent to absent here.
        assertFalse(
            "trailing-slash prefix, no format -> detection has no extension",
            fileSourceFactory.canHandle("s3://bucket/logs/", Map.of())
        );
        assertFalse(
            "trailing-slash prefix, format=auto -> falls through to detection, not claimed",
            fileSourceFactory.canHandle("s3://bucket/logs/", Map.of(FileSourceFactory.CONFIG_FORMAT, "auto"))
        );

        // A scheme-only location has no host and is never claimed, even with an explicit format.
        assertFalse("scheme-only location is not claimed", fileSourceFactory.canHandle("s3://", explicitFormat));
    }

    public void testCanHandleRefusesMixedFormatsWithoutExplicitFormat() {
        FileSourceFactory fileSourceFactory = newFileSourceFactory();
        assertFalse(fileSourceFactory.canHandle("s3://bucket/a.parquet,s3://bucket/b.csv", Map.of()));
        assertFalse(fileSourceFactory.canHandle("s3://bucket/*.{parquet,csv}"));
        assertTrue(fileSourceFactory.canHandle("s3://bucket/*.parquet"));
        assertTrue(fileSourceFactory.canHandle("s3://bucket/a.parquet,s3://bucket/b.parquet"));
    }

    /**
     * {@link FileSourceFactory#validateConfig} is the query-time validator for inline-config
     * queries. It must emit the same value-aware deprecation warning as the CRUD-time path
     * ({@link FileDataSourceValidator#validateDataset}) — inline queries have no CRUD path, so this is the only
     * site that fires for them.
     */
    public void testValidateConfigEmitsHivePartitioningDeprecationWarning() {
        FileSourceFactory factory = newFileSourceFactory();
        // false: names the canonical replacement
        factory.validateConfig("s3://bucket/data.parquet", Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, "false"));
        assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
        factory.validateConfig("s3://bucket/data.parquet", Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, false));
        assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
        // non-false: tells the user to remove the key
        for (Object value : List.of("true", true, "yes", "banana")) {
            factory.validateConfig("s3://bucket/data.parquet", Map.of(PartitionConfig.CONFIG_PARTITIONING_HIVE, value));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE);
        }
    }

    /**
     * A bare budget (max_errors or max_error_ratio without error_mode) emits a warning through the
     * warningSink so the message reaches the client regardless of which thread validateConfig runs on.
     * Datasets with an explicit mode and bare configs with no budget keys stay quiet.
     */
    public void testValidateConfigEmitsBareBudgetWarning() {
        FileSourceFactory factory = newFileSourceFactory();
        String maxErrorsWarning = "[max_errors] set without [error_mode]; skipping rows with errors";

        // bare max_errors — warned, naming only that key
        factory.validateConfig("s3://bucket/data.parquet", Map.of("max_errors", "100"));
        assertWarnings(maxErrorsWarning);

        // bare max_error_ratio — warned, naming only that key
        factory.validateConfig("s3://bucket/data.parquet", Map.of("max_error_ratio", "0.1"));
        assertWarnings("[max_error_ratio] set without [error_mode]; skipping rows with errors");

        // both — warned, naming both
        factory.validateConfig("s3://bucket/data.parquet", Map.of("max_errors", "100", "max_error_ratio", "0.1"));
        assertWarnings("[max_errors] and [max_error_ratio] set without [error_mode]; skipping rows with errors");

        // explicit mode alongside budget — no warning
        factory.validateConfig("s3://bucket/data.parquet", Map.of("max_errors", "100", "error_mode", "skip_row"));

        // mode only, no budget — no warning
        factory.validateConfig("s3://bucket/data.parquet", Map.of("error_mode", "fail_fast"));

        // The sink variant (what the metadata-read executor calls): warning goes to the caller's sink.
        List<String> sink = new ArrayList<>();
        factory.validateConfig("s3://bucket/data.parquet", Map.of("max_errors", "50"), sink::add);
        assertEquals(List.of(maxErrorsWarning), sink);
    }

    /**
     * The harvest scope the node resolves is whatever the reader is handed, and nothing else below the
     * integration layer asserts that the setting reaches a read at all. The grid is not asserted here: the
     * whole-file read this drives carries none either way (only the split path passes one), so a grid
     * assertion would hold whatever the factory did with the flag.
     */
    public void testTheCacheFlagDecidesTheHarvestScopeHandedToTheReader() {
        // Not the default scope, so the enabled arm cannot pass on a factory that ignores the setting.
        Settings settings = Settings.builder().put(ExternalSourceCacheSettings.STRIPE_COLUMNS.getKey(), "count").build();

        FormatReadContext off = readContextWithCache(false, settings);
        assertEquals("the cache off harvests nothing", StripeColumnScope.NONE, off.statsColumnScope());

        // The control. Without it NONE would also be met by a factory that never read the setting.
        FormatReadContext on = readContextWithCache(true, settings);
        assertEquals("the cache on carries the configured scope", StripeColumnScope.COUNT, on.statsColumnScope());
    }

    /**
     * The planner hands a LIMIT pushed with a filter to the operator factory as a row limit plus a pushed filter; the
     * factory built from that context must open splits through the filtered-LIMIT reader ramp, starting at the readers
     * the planner asked for. Without the pushed filter the same LIMIT bounds the scan and does not ramp.
     */
    public void testPushedFilterLimitBuildsARampingFactory() {
        Settings settings = Settings.EMPTY;
        FormatReader reader = new StubFormatReader("test-csv", ".csv", new AtomicReference<>());
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("test-csv", (s, bf) -> reader, settings, null);
        formatRegistry.registerExtension(".csv", "test-csv");
        StorageProviderRegistry storageRegistry = new StorageProviderRegistry(settings);
        storageRegistry.registerFactory("s3", StorageProviderFactory.noConfigKeys(StubStorageProvider::new));
        FileSourceFactory factory = new FileSourceFactory(
            storageRegistry,
            formatRegistry,
            new DecompressionCodecRegistry(),
            settings,
            null,
            null,
            null,
            null,
            AdmissionTracker.NOOP,
            () -> false
        );

        for (boolean filterPushed : new boolean[] { true, false }) {
            SourceOperatorContext context = SourceOperatorContext.builder()
                .sourceType("file")
                .path(StoragePath.of("s3://bucket/data.csv"))
                .attributes(List.of(field("value", DataType.INTEGER)))
                .executor(Runnable::run)
                .rowLimit(10_000)
                .pushedFilter(filterPushed ? "pushed-filter" : null)
                .parallelism(8)
                .filteredLimitRampStart(3)
                .build();
            AsyncExternalSourceOperatorFactory built = (AsyncExternalSourceOperatorFactory) factory.operatorFactory().create(context);
            assertEquals("filterPushed=" + filterPushed, filterPushed, built.filteredLimitRampEnabled());
            if (filterPushed) {
                assertEquals(3, built.filteredLimitRampCap());
            }
        }
    }

    public void testRefillPageCoalescesForAReducerNotForPagedLimit() {
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < SplitCoalescer.COALESCING_THRESHOLD + 8; i++) {
            splits.add(new FileSplit("file", StoragePath.of("s3://bucket/part-" + i + ".csv"), 0, 1024, "csv", Map.of(), Map.of()));
        }
        SplitDiscoveryResult page = new SplitDiscoveryResult(splits, splits.size(), false, 0L);
        SplitDiscoveryResult coalesced = FileSourceFactory.coalesceRefillPage(page, 8);
        assertTrue("reducer floor coalesces a refill page", coalesced.splits().size() < splits.size());
        assertThat(coalesced.splits().size(), greaterThanOrEqualTo(8));
        SplitDiscoveryResult limit = FileSourceFactory.coalesceRefillPage(page, 0);
        assertEquals("paged LIMIT keeps listing order and count", splits.size(), limit.splits().size());
        assertSame(page, limit);
    }

    public void testPrefetchCapPriorIsCumulativeForLimitAndZeroForReducers() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation continuation = new ListingContinuation(seed, new ListingResume("tok-2", 2, 2));
        ExternalSliceQueue limit = new ExternalSliceQueue(List.of(), continuation);
        ExternalSliceQueue reducer = new ExternalSliceQueue(List.of(), continuation, 1, 1);
        assertEquals(FileSplitProvider.CUMULATIVE_DISCOVERED_CAP, FileSourceFactory.prefetchCapPrior(limit));
        assertEquals(0, FileSourceFactory.prefetchCapPrior(reducer));

        PagedStatsFoldSpec foldSpec = new PagedStatsFoldSpec(
            List.of(new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*"))),
            List.of(DataType.LONG),
            true,
            Set.of(),
            AttributeSet.EMPTY
        );
        ExternalSliceQueue folded = new ExternalSliceQueue(
            List.of(
                new FileSplit("file", StoragePath.of("s3://bucket/a.parquet"), 0, 1024, "parquet", Map.of(), Map.of()),
                new FileSplit("file", StoragePath.of("s3://bucket/b.parquet"), 0, 1024, "parquet", Map.of(), Map.of())
            ),
            continuation.withPagedStatsFoldSpec(foldSpec),
            1,
            1
        );
        assertEquals(2, FileSourceFactory.prefetchCapPrior(folded));
        assertNotNull(folded.nextSplit());
        assertNotNull(folded.nextSplit());
        assertEquals(0, folded.residentFiles());
        assertEquals("admittedFiles stays cumulative after unservable splits are claimed", 2, FileSourceFactory.prefetchCapPrior(folded));
    }

    /**
     * A refill {@link SplitDiscoveryResult#warnings()} must land in {@link DriverContext} after operator
     * close. Exclusion notices do not: a listing that still has files logs them and does not carry them.
     * This stub is the listing-warning source the emit path still has to carry, including
     * partition-fit warnings a hive page can now produce.
     */
    public void testPagedRefillWarningsReachTheDriverSink() {
        String warning = "paged listing warning from page 2";
        FileSplit pageTwo = new FileSplit("file", StoragePath.of("s3://bucket/part-0002.csv"), 0, 1024, "csv", Map.of(), Map.of());
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), new ListingContinuation(seed, new ListingResume("tok-2", 2, 2)));
        queue.setRefill(
            (cont, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(List.of(pageTwo), 1, false, 0L, null, null, List.of(warning))
            )
        );

        FormatReader csvReader = new StubFormatReader("test-csv", ".csv", new AtomicReference<>());
        AsyncExternalSourceOperatorFactory factory = AsyncExternalSourceOperatorFactory.builder(
            new StubStorageProvider(),
            csvReader,
            StoragePath.of("s3://bucket/*.csv"),
            List.of(field("value", DataType.INTEGER)),
            100,
            10,
            Runnable::run
        ).sliceQueue(queue).producerExecutor(Runnable::run).build();

        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        SourceOperator operator = factory.get(driverContext);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (operator.isFinished() == false && System.nanoTime() < deadline) {
                Page page = operator.getOutput();
                if (page != null) {
                    page.releaseBlocks();
                }
            }
            assertTrue("producer must finish after the refill page", operator.isFinished());
        } finally {
            operator.close();
        }
        driverContext.finish();
        assertThat(driverContext.warnings(), hasItem(warning));
    }

    /** Opens one read through the whole factory and hands back the context the reader was called with. */
    private static FormatReadContext readContextWithCache(boolean cacheEnabled, Settings settings) {
        AtomicReference<FormatReadContext> captured = new AtomicReference<>();
        FormatReader reader = new StubFormatReader("test-csv", ".csv", captured);
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("test-csv", (s, bf) -> reader, settings, null);
        formatRegistry.registerExtension(".csv", "test-csv");

        StorageProviderRegistry storageRegistry = new StorageProviderRegistry(settings);
        storageRegistry.registerFactory("s3", StorageProviderFactory.noConfigKeys(StubStorageProvider::new));

        FileSourceFactory factory = new FileSourceFactory(
            storageRegistry,
            formatRegistry,
            new DecompressionCodecRegistry(),
            settings,
            null,
            null,
            null,
            null,
            AdmissionTracker.NOOP,
            () -> cacheEnabled
        );

        SourceOperatorContext context = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/data.csv"))
            .attributes(List.of(field("value", DataType.INTEGER)))
            .executor(Runnable::run)
            .build();

        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        SourceOperator operator = factory.operatorFactory().create(context).get(driverContext);
        try {
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page != null) {
                    page.releaseBlocks();
                }
            }
        } finally {
            operator.close();
        }
        assertNotNull("the read never reached the reader", captured.get());
        return captured.get();
    }

    public void testPruningConditionsBindingAndExclusions() {
        AtomicReference<List<Expression>> captured = new AtomicReference<>();
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy(
            "test-parquet",
            (s, bf) -> new StubFormatReader("test-parquet", ".parquet", new AtomicReference<>(), captured),
            Settings.EMPTY,
            null
        );
        formats.registerExtension(".parquet", "test-parquet");
        StorageProviderRegistry storages = new StorageProviderRegistry(Settings.EMPTY);
        storages.registerFactory("s3", StorageProviderFactory.noConfigKeys(StubStorageProvider::new));
        FileSourceFactory factory = new FileSourceFactory(storages, formats, new DecompressionCodecRegistry(), Settings.EMPTY);

        NameId id1 = new NameId();
        ReferenceAttribute stale = new ReferenceAttribute(Source.EMPTY, null, "logical_id", DataType.INTEGER, Nullability.TRUE, id1, false);
        ReferenceAttribute bound = new ReferenceAttribute(Source.EMPTY, null, "renamed_id", DataType.INTEGER, Nullability.TRUE, id1, false);
        ReferenceAttribute retyped = new ReferenceAttribute(Source.EMPTY, null, "logical_id", DataType.LONG, Nullability.TRUE, id1, false);
        ReferenceAttribute wrongId = new ReferenceAttribute(Source.EMPTY, "renamed_id", DataType.INTEGER);
        ReferenceAttribute dropped = new ReferenceAttribute(Source.EMPTY, "dropped", DataType.INTEGER);
        ReferenceAttribute part = new ReferenceAttribute(Source.EMPTY, "year", DataType.INTEGER);
        ReferenceAttribute synth = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "synth",
            DataType.INTEGER,
            Nullability.TRUE,
            new NameId(),
            true
        );
        Attribute virt = new ExternalMetadataAttribute(Source.EMPTY, "_file.name", DataType.KEYWORD);
        Attribute meta = new MetadataAttribute(Source.EMPTY, MetadataAttribute.INDEX, DataType.KEYWORD, true);

        List<Expression> conds = List.of(
            new Equals(Source.EMPTY, stale, new Literal(Source.EMPTY, 5, DataType.INTEGER)),
            new Equals(Source.EMPTY, retyped, new Literal(Source.EMPTY, 5L, DataType.LONG)),
            new Equals(Source.EMPTY, dropped, new Literal(Source.EMPTY, 1, DataType.INTEGER)),
            new Equals(Source.EMPTY, wrongId, new Literal(Source.EMPTY, 2, DataType.INTEGER)),
            new Equals(Source.EMPTY, part, new Literal(Source.EMPTY, 2024, DataType.INTEGER)),
            new Equals(Source.EMPTY, synth, new Literal(Source.EMPTY, 3, DataType.INTEGER)),
            new Equals(Source.EMPTY, virt, new Literal(Source.EMPTY, new BytesRef("a.parquet"), DataType.KEYWORD)),
            new Equals(Source.EMPTY, meta, new Literal(Source.EMPTY, new BytesRef("idx"), DataType.KEYWORD))
        );
        SourceOperatorContext.Builder ctx = SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .partitionColumnNames(Set.of("year"))
            .declaredReadSpec(DeclaredReadSpec.of(Map.of("renamed_id", "phys_id"), null, null, null))
            .pruningConditions(conds)
            .executor(Runnable::run);
        factory.operatorFactory().create(ctx.attributes(List.of(bound, part, synth, virt, meta)).build());
        assertEquals(1, captured.get().size());
        assertEquals("phys_id", captured.get().get(0).references().iterator().next().name());

        // Zero-column projection must drop conditions instead of reviving unifiedSchema by name.
        captured.set(null);
        factory.operatorFactory()
            .create(
                ctx.attributes(List.of())
                    .unifiedSchema(new ExternalSchema(List.of(DatasetField.value("logical_id", DataType.INTEGER, true))))
                    .build()
            );
        assertTrue(captured.get() == null || captured.get().isEmpty());

        // Strict DATE_NANOS cross-file adapter cast preserves pruning conditions in readerForFile (Hive row-group contract).
        DriverContext dc = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        FileSplit nanosSplit = FileSplit.withReadSchema(
            "file",
            StoragePath.of("s3://bucket/data.parquet"),
            0L,
            10L,
            "test-parquet",
            Map.of(),
            Map.of(),
            new ColumnMapping(new int[] { 0 }, new DataType[] { DataType.DATE_NANOS }),
            List.of(DatasetField.value("phys_id", DataType.DATETIME, false))
        );
        SourceOperatorContext strictNanos = ctx.attributes(List.of(bound))
            .unifiedSchema(new ExternalSchema(List.of(DatasetField.value("renamed_id", DataType.DATE_NANOS, false))))
            .sliceQueue(new ExternalSliceQueue(List.of(nanosSplit)))
            .build();
        try (SourceOperator op = factory.operatorFactory().create(strictNanos).get(dc)) {
            while (op.isFinished() == false) {
                Page page = op.getOutput();
                if (page != null) {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(1, captured.get().size());
    }

    /** The filters go to the base reader, so every per-file reader derived from it applies them. */
    public void testNestedFiltersReachTheReader() {
        AtomicReference<List<NestedFilter>> captured = new AtomicReference<>();
        FileSourceFactory factory = factoryWith(new StubFormatReader("test-parquet", ".parquet", null, null, captured));
        NestedFilter filter = nestedFilter();

        factory.operatorFactory().create(contextWith(List.of(filter)));

        assertEquals(List.of(filter), captured.get());
    }

    public void testScanWithoutNestedFiltersNeverAsksTheReaderToFilter() {
        AtomicReference<List<NestedFilter>> captured = new AtomicReference<>();
        FileSourceFactory factory = factoryWith(new StubFormatReader("test-parquet", ".parquet", null, null, captured));

        factory.operatorFactory().create(contextWith(List.of()));

        assertNull(captured.get());
    }

    /** A reader that ignores a filter would return the rows it rejects, so the default hook refuses. */
    public void testReaderThatCannotFilterRefusesTheScan() {
        FileSourceFactory factory = factoryWith(new StubFormatReader("test-parquet", ".parquet"));

        UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> factory.operatorFactory().create(contextWith(List.of(nestedFilter())))
        );

        assertEquals("format [test-parquet] cannot filter by NESTED_ANY over [answers]", e.getMessage());
    }

    private static FileSourceFactory factoryWith(FormatReader reader) {
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy("test-parquet", (s, bf) -> reader, Settings.EMPTY, null);
        formats.registerExtension(".parquet", "test-parquet");
        StorageProviderRegistry storages = new StorageProviderRegistry(Settings.EMPTY);
        storages.registerFactory("s3", StorageProviderFactory.noConfigKeys(StubStorageProvider::new));
        return new FileSourceFactory(storages, formats, new DecompressionCodecRegistry(), Settings.EMPTY);
    }

    private static SourceOperatorContext contextWith(List<NestedFilter> nestedFilters) {
        return SourceOperatorContext.builder()
            .sourceType("file")
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .attributes(List.of(field("id", DataType.INTEGER)))
            .nestedFilters(nestedFilters)
            .executor(Runnable::run)
            .build();
    }

    private static NestedFilter nestedFilter() {
        Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
        DatasetNestedPredicate predicate = DatasetNestedPredicates.of(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            EsqlTestUtils.TEST_CFG
        );
        return NestedFilter.of(predicate, false);
    }

    private static Attribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static FileSourceFactory newFileSourceFactory() {
        FormatReader parquetReader = new StubFormatReader("test-parquet", ".parquet");
        FormatReader csvReader = new StubFormatReader("test-csv", ".csv");
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("test-parquet", (s, bf) -> parquetReader, Settings.EMPTY, null);
        formatRegistry.registerExtension(".parquet", "test-parquet");
        formatRegistry.registerLazy("test-csv", (s, bf) -> csvReader, Settings.EMPTY, null);
        formatRegistry.registerExtension(".csv", "test-csv");

        StorageProviderRegistry storageRegistry = new StorageProviderRegistry(Settings.EMPTY);
        StorageProvider stubProvider = new StubStorageProvider();
        storageRegistry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> stubProvider));
        // file:// has an empty authority; registering it lets the tests exercise that shape (a real path,
        // no host) as well as the s3 host-bearing shape.
        storageRegistry.registerFactory("file", StorageProviderFactory.noConfigKeys(() -> stubProvider));

        return new FileSourceFactory(storageRegistry, formatRegistry, new DecompressionCodecRegistry(), Settings.EMPTY);
    }

    /** Stub reader: no-op {@code read}, claims the given format/extension so the factory registry resolves. */
    private static final class StubFormatReader implements NoConfigFormatReader {
        private final String formatName;
        private final List<String> extensions;
        /** Set only by the harvest-scope test, which is the one case that drives a read. */
        @Nullable
        private final AtomicReference<FormatReadContext> captured;
        @Nullable
        private final AtomicReference<List<Expression>> capturedPruning;
        @Nullable
        private final AtomicReference<List<NestedFilter>> capturedNested;

        StubFormatReader(String formatName, String extension) {
            this(formatName, extension, null, null);
        }

        StubFormatReader(String formatName, String extension, @Nullable AtomicReference<FormatReadContext> captured) {
            this(formatName, extension, captured, null);
        }

        StubFormatReader(
            String formatName,
            String extension,
            @Nullable AtomicReference<FormatReadContext> captured,
            @Nullable AtomicReference<List<Expression>> capturedPruning
        ) {
            this(formatName, extension, captured, capturedPruning, null);
        }

        StubFormatReader(
            String formatName,
            String extension,
            @Nullable AtomicReference<FormatReadContext> captured,
            @Nullable AtomicReference<List<Expression>> capturedPruning,
            @Nullable AtomicReference<List<NestedFilter>> capturedNested
        ) {
            this.formatName = formatName;
            this.extensions = List.of(extension);
            this.captured = captured;
            this.capturedPruning = capturedPruning;
            this.capturedNested = capturedNested;
        }

        @Override
        public FormatReader withNestedFilters(List<NestedFilter> filters) {
            if (capturedNested == null) {
                return NoConfigFormatReader.super.withNestedFilters(filters);
            }
            capturedNested.set(filters);
            return this;
        }

        @Override
        public FormatReader withPruningConditions(List<Expression> pruningConditions) {
            if (capturedPruning != null) {
                capturedPruning.set(pruningConditions);
            }
            return this;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            if (captured == null) {
                throw new UnsupportedOperationException("operator is not driven in these tests");
            }
            captured.set(context);
            return new CloseableIterator<>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public Page next() {
                    throw new NoSuchElementException();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public String formatName() {
            return formatName;
        }

        @Override
        public List<String> fileExtensions() {
            return extensions;
        }

        @Override
        public void close() {}
    }

    /** Minimal storage provider: hands back a stub object for any path. Never actually read. */
    private static final class StubStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return true;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    public void testCoalescingFailureRefundsPageReservationAndFailsListener() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://bucket/logs/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 1, 1));
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), cont, 2, 2);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i <= SplitCoalescer.COALESCING_THRESHOLD; i++) {
            final boolean shouldThrow = i == SplitCoalescer.COALESCING_THRESHOLD;
            splits.add(new ExternalSplit() {
                @Override
                public String sourceType() {
                    return "file";
                }

                @Override
                public long estimatedSizeInBytes() {
                    if (shouldThrow) {
                        throw new IllegalStateException("coalesce boom");
                    }
                    return 1024L;
                }

                @Override
                public void writeTo(StreamOutput out) {}

                @Override
                public String getWriteableName() {
                    return "test";
                }
            });
        }
        AtomicInteger closeCount = new AtomicInteger();
        SplitDiscoveryResult result = new SplitDiscoveryResult(splits, splits.size(), false, 0L, null, null, List.of())
            .withPlanningReservation(closeCount::incrementAndGet);

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        ActionListener<SplitDiscoveryResult> adapter = FileSourceFactory.coalescingRefillListener(cont, queue, future);
        adapter.onResponse(result);

        ElasticsearchException err = expectThrows(ElasticsearchException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
        assertThat(err.getMessage(), containsString("coalesce boom"));
        assertEquals("page reservation must be closed once when coalescing fails", 1, closeCount.get());
    }

    private static final class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;

        StubStorageObject(StoragePath path) {
            this.path = path;
        }

        @Override
        public InputStream newStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public InputStream newStream(long position, long length) {
            return InputStream.nullInputStream();
        }

        @Override
        public long length() {
            return 0;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }

}
