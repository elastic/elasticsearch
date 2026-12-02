/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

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
     * Deferred extraction is off exactly when the read can drop a row: {@code skip_row} over files whose values
     * the scan may have to convert. Both halves are read the same way the two planner rules read them, so the
     * plan and the factory cannot reach different verdicts for one read.
     * <p>
     * Every arm runs once with a spec that declares a column type and once with one that declares none, to show that
     * a declaration does not move the answer.
     */
    public void testDeferredExtractionFollowsWhetherAValueCanFailToConvert() {
        FileSourceFactory factory = newFileSourceFactory(new ExtractorAwareStubFormatReader("test-parquet", ".parquet"));
        DeclaredReadSpec declared = DeclaredReadSpec.of(Map.of(), Map.of(), Set.of("x"));
        DeclaredReadSpec inferred = DeclaredReadSpec.NONE;

        for (DeclaredReadSpec spec : List.of(declared, inferred)) {
            String who = spec.declaredTypeColumns().isEmpty() ? "an inferred" : "a declared";
            for (String errorMode : List.of("fail_fast", "null_field", "skip_row")) {
                assertTrue(
                    who + " read of files that convert nothing keeps deferred extraction under " + errorMode,
                    deferredExtraction(factory, errorMode, spec, false)
                );
            }
            assertTrue(who + " read under fail_fast", deferredExtraction(factory, "fail_fast", spec, true));
            assertTrue(who + " read under null_field", deferredExtraction(factory, "null_field", spec, true));
            assertFalse(
                who + " read under skip_row can drop a row, so no deferred extraction",
                deferredExtraction(factory, "skip_row", spec, true)
            );
        }
    }

    /**
     * The factory reads an UNSTAMPED plan - one from a coordinator that predates the stamp - CONSERVATIVELY, as
     * though a value may fail. It does not reproduce what that coordinator decided, which would mean asking which
     * columns were declared. It shares one helper with the two planner rules, so this also covers their copy;
     * before they shared it, the factory held the only inline copy and nothing exercised it.
     */
    public void testAnUnstampedPlanIsReadConservatively() {
        FileSourceFactory factory = newFileSourceFactory(new ExtractorAwareStubFormatReader("test-parquet", ".parquet"));
        DeclaredReadSpec declared = DeclaredReadSpec.of(Map.of(), Map.of(), Set.of("x"));

        // No stamp means a value may fail, so skip_row withholds deferred extraction - and the declared column set
        // does not enter into it, because answering a read from declaredness is the defect being removed.
        assertFalse("no stamp, skip_row", deferredExtractionUnstamped(factory, "skip_row", declared));
        assertFalse("and the declared set changes nothing", deferredExtractionUnstamped(factory, "skip_row", DeclaredReadSpec.NONE));
        assertTrue("a mode that keeps every row is unaffected", deferredExtractionUnstamped(factory, "null_field", declared));
    }

    /** The same cell as {@link #deferredExtraction}, but with NO stamp in {@code sourceMetadata} at all. */
    private static boolean deferredExtractionUnstamped(FileSourceFactory factory, String errorMode, DeclaredReadSpec spec) {
        SourceOperatorContext context = SourceOperatorContext.builder()
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .attributes(List.of(new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG)))
            .executor(EsExecutors.DIRECT_EXECUTOR_SERVICE)
            .config(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, errorMode))
            .sourceMetadata(Map.of())
            .deferredExtraction(true)
            .declaredReadSpec(spec)
            .build();
        AsyncExternalSourceOperatorFactory built = (AsyncExternalSourceOperatorFactory) factory.operatorFactory().create(context);
        return built.deferredExtractionEnabled();
    }

    /**
     * Builds the operator factory for one ({@code error_mode}, read spec, may-narrow) cell and returns its
     * deferred-extraction decision. The last argument is stamped into {@code sourceMetadata} the way resolution
     * stamps it.
     */
    private static boolean deferredExtraction(
        FileSourceFactory factory,
        String errorMode,
        DeclaredReadSpec declaredReadSpec,
        boolean conversionMayNarrow
    ) {
        SourceOperatorContext context = SourceOperatorContext.builder()
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .attributes(List.of(new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG)))
            .executor(EsExecutors.DIRECT_EXECUTOR_SERVICE)
            .config(Map.of(ErrorPolicy.CONFIG_ERROR_MODE, errorMode))
            // Stamped explicitly either way: an ABSENT stamp means a coordinator that predates it and is read
            // conservatively, which testAnUnstampedPlanIsReadConservatively covers.
            .sourceMetadata(Map.of(SourceStatisticsSerializer.CONVERSION_MAY_NARROW_KEY, conversionMayNarrow))
            .deferredExtraction(true)
            .declaredReadSpec(declaredReadSpec)
            .build();
        AsyncExternalSourceOperatorFactory built = (AsyncExternalSourceOperatorFactory) factory.operatorFactory().create(context);
        return built.deferredExtractionEnabled();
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

    private static Attribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static FileSourceFactory newFileSourceFactory() {
        return newFileSourceFactory(new StubFormatReader("test-parquet", ".parquet"));
    }

    private static FileSourceFactory newFileSourceFactory(FormatReader parquetReader) {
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

    /** {@link StubFormatReader} that also claims {@link ColumnExtractorAware}, the first conjunct of the deferred-extraction decision. */
    private static final class ExtractorAwareStubFormatReader extends StubFormatReader implements ColumnExtractorAware {
        ExtractorAwareStubFormatReader(String formatName, String extension) {
            super(formatName, extension);
        }
    }

    /** Stub reader: no-op {@code read}, claims the given format/extension so the factory registry resolves. */
    private static class StubFormatReader implements NoConfigFormatReader {
        private final String formatName;
        private final List<String> extensions;
        /** Set only by the harvest-scope test, which is the one case that drives a read. */
        @Nullable
        private final AtomicReference<FormatReadContext> captured;

        StubFormatReader(String formatName, String extension) {
            this(formatName, extension, null);
        }

        StubFormatReader(String formatName, String extension, @Nullable AtomicReference<FormatReadContext> captured) {
            this.formatName = formatName;
            this.extensions = List.of(extension);
            this.captured = captured;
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
