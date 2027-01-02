/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfObjectColumns;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.NameOrDefinition;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.cache.bitset.BitsetFilterCache;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextHelper;
import org.elasticsearch.index.query.support.NestedScope;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.similarity.SimilarityService;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.TelemetryPlugin;
import org.elasticsearch.plugins.internal.InternalVectorFormatProviderPlugin;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.search.aggregations.Aggregator;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.ValuesSourceRegistry;
import org.elasticsearch.search.internal.SubSearchContext;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.search.sort.BucketedSort;
import org.elasticsearch.search.sort.BucketedSort.ExtraData;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.sourcebatch.KeyValueWriter;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceRowCursor;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.telemetry.TelemetryLogResourceProvider;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.FieldMaskingReader;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Collections.emptyList;
import static java.util.stream.Collectors.toList;
import static org.elasticsearch.index.mapper.BlockLoaderTestCase.TIME_SERIES_DIMENSION_FIELD;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.Mockito.mock;

/**
 * Test case that lets you easily build {@link MapperService} based on some
 * mapping. Useful when you don't need to spin up an entire index but do
 * need most of the trapping of the mapping.
 */
public abstract class MapperServiceTestCase extends FieldTypeTestCase {

    protected static final Settings SETTINGS = Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
        .build();

    protected static final ToXContent.Params INCLUDE_DEFAULTS = new ToXContent.MapParams(Map.of("include_defaults", "true"));

    protected Collection<? extends Plugin> getPlugins() {
        return emptyList();
    }

    protected Settings getIndexSettings() {
        return SETTINGS;
    }

    protected XContentMeteringParserDecorator xContentMeteringParserDecorator() {
        return XContentMeteringParserDecorator.NOOP;
    }

    protected final Settings.Builder getIndexSettingsBuilder() {
        return Settings.builder().put(getIndexSettings());
    }

    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        return createIndexAnalyzers();
    }

    protected static IndexAnalyzers createIndexAnalyzers() {
        return IndexAnalyzers.of(Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())));
    }

    protected static String randomIndexOptions() {
        return randomFrom("docs", "freqs", "positions", "offsets");
    }

    protected final DocumentMapper createDocumentMapper(XContentBuilder mappings, IndexMode indexMode) throws IOException {
        return switch (indexMode) {
            case STANDARD, LOOKUP -> createDocumentMapper(mappings);
            case VECTORDB_DOCUMENT -> createVectordbDocumentModeDocumentMapper(mappings);
            case VECTORDB_COLUMNAR -> createVectordbColumnarModeDocumentMapper(mappings);
            case TIME_SERIES -> createTimeSeriesModeDocumentMapper(mappings);
            case LOGSDB -> createLogsModeDocumentMapper(mappings);
            case COLUMNAR -> createColumnarModeDocumentMapper(mappings);
            case LOGSDB_COLUMNAR -> createColumnarLogsdbModeDocumentMapper(mappings);
        };
    }

    protected final DocumentMapper createDocumentMapper(XContentBuilder mappings) throws IOException {
        return createMapperService(mappings).documentMapper();
    }

    protected final DocumentMapper createTimeSeriesModeDocumentMapper(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), "time_series")
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "uid")
            .build();
        return createMapperService(settings, mappings).documentMapper();
    }

    protected final DocumentMapper createLogsModeDocumentMapper(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName()).build();
        return createMapperService(settings, mappings).documentMapper();
    }

    protected final DocumentMapper createColumnarModeDocumentMapper(XContentBuilder mappings) throws IOException {
        return createColumnarModeMapperService(mappings).documentMapper();
    }

    protected final MapperService createColumnarModeMapperService(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(settings, mappings);
    }

    /**
     * Like {@link #createColumnarModeDocumentMapper(XContentBuilder)} but with an explicit index version,
     * for testing pre-gate BWC behavior.
     */
    protected final DocumentMapper createColumnarModeDocumentMapper(IndexVersion indexVersion, XContentBuilder mappings)
        throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(indexVersion, settings, mappings).documentMapper();
    }

    protected final DocumentMapper createColumnarLogsdbModeDocumentMapper(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName()).build();
        return createMapperService(settings, mappings).documentMapper();
    }

    protected final DocumentMapper createVectordbDocumentModeDocumentMapper(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.VECTORDB_DOCUMENT.getName())
            .put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true)
            .build();
        return createMapperService(settings, mappings).documentMapper();
    }

    protected final DocumentMapper createVectordbColumnarModeDocumentMapper(XContentBuilder mappings) throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.VECTORDB_COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true)
            .build();
        return createMapperService(settings, mappings).documentMapper();
    }

    protected final DocumentMapper createDocumentMapper(IndexVersion version, XContentBuilder mappings) throws IOException {
        return createMapperService(version, mappings).documentMapper();
    }

    protected final DocumentMapper createDocumentMapper(String mappings) throws IOException {
        var mapperService = createMapperService(mapping(b -> {}));
        merge(mapperService, mappings);
        return mapperService.documentMapper();
    }

    public final MappingBuilder parseMappings(XContentBuilder mappings) throws IOException {
        try (MapperService mapperService = createMapperService("{\"_doc\":{}}")) {
            return mapperService.parseMappings(new CompressedXContent(BytesReference.bytes(mappings)));
        }
    }

    public final MapperService createMapperService(XContentBuilder mappings) throws IOException {
        return createMapperService(getVersion(), mappings);
    }

    public final MapperService createSytheticSourceMapperService(XContentBuilder mappings) throws IOException {
        return createSytheticSourceMapperService(mappings, false);
    }

    public final MapperService createSytheticSourceMapperService(XContentBuilder mappings, boolean isColumnar) throws IOException {
        Settings settings;
        if (isColumnar) {
            settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        } else {
            settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        }
        return createMapperService(getVersion(), settings, () -> true, mappings);
    }

    protected IndexVersion getVersion() {
        return IndexVersion.current();
    }

    protected final MapperService createMapperServiceWithParams(Settings settings, org.elasticsearch.datageneration.Mapping mapping)
        throws IOException {
        return createMapperServiceWithParams(settings, mapping.raw());
    }

    protected final MapperService createMapperServiceWithParams(Settings settings, Map<String, Object> mapping) throws IOException {
        IndexMode indexMode = IndexMode.fromString(settings.get(IndexSettings.MODE.getKey()));
        var mappingWithDimensions = addTimeSeriesDimensionsIfNeeded(mapping, indexMode);
        var mappingXContent = XContentBuilder.builder(XContentType.JSON.xContent()).map(mappingWithDimensions);
        return createMapperService(getVersion(), settings, () -> true, mappingXContent);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> addTimeSeriesDimensionsIfNeeded(Map<String, Object> mapping, IndexMode indexMode) {
        if (indexMode != IndexMode.TIME_SERIES) {
            return mapping;
        }

        // Copies all tha maps down the path to _doc.properties.sensor_id
        var mappingRawCopy = new HashMap<>(mapping);
        var doc = (Map<String, Object>) mappingRawCopy.get("_doc");
        var docCopy = new HashMap<>(doc);
        var propertiesCopy = new HashMap<>((Map<String, Object>) docCopy.get("properties"));
        propertiesCopy.put(TIME_SERIES_DIMENSION_FIELD, Map.of("type", "keyword", "time_series_dimension", true));
        docCopy.put("properties", propertiesCopy);
        mappingRawCopy.put("_doc", docCopy);
        return mappingRawCopy;
    }

    protected final MapperService createMapperService(Settings settings, XContentBuilder mappings) throws IOException {
        return createMapperService(getVersion(), settings, () -> true, mappings);
    }

    protected final MapperService createMapperService(BooleanSupplier idFieldEnabled, XContentBuilder mappings) throws IOException {
        return createMapperService(getVersion(), getIndexSettings(), idFieldEnabled, mappings);
    }

    public final MapperService createMapperService(String mappings) throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        merge(mapperService, mappings);
        return mapperService;
    }

    protected final MapperService createMapperService(Settings settings, String mappings) throws IOException {
        MapperService mapperService = createMapperService(IndexVersion.current(), settings, () -> true, mapping(b -> {}));
        merge(mapperService, mappings);
        return mapperService;
    }

    /**
     * A random index version on which strict-columnar indices still honour {@code doc_values: false}, i.e. one created before
     * {@link IndexVersions#DOC_VALUES_NO_OP_IN_COLUMNAR}.
     */
    protected static IndexVersion randomVersionBeforeDocValuesNoOp() {
        return IndexVersionUtils.randomVersionBetween(
            IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR)
        );
    }

    protected final MapperService createMapperService(IndexVersion indexVersion, Settings settings, XContentBuilder mappings)
        throws IOException {
        MapperService mapperService = createMapperService(indexVersion, settings, () -> true, mappings);
        return mapperService;
    }

    protected final MapperService createMapperService(IndexVersion version, XContentBuilder mapping) throws IOException {
        return createMapperService(version, getIndexSettings(), () -> true, mapping);
    }

    /**
     * Create a {@link MapperService} like we would for an index.
     */
    protected final MapperService createMapperService(
        IndexVersion version,
        Settings settings,
        BooleanSupplier idFieldDataEnabled,
        XContentBuilder mapping
    ) throws IOException {
        MapperService mapperService = createMapperService(version, settings, idFieldDataEnabled);
        return withMapping(mapperService, mapping);
    }

    protected final MapperService createMapperService(IndexVersion version, Settings settings, BooleanSupplier idFieldDataEnabled) {
        return new TestMapperServiceBuilder().indexVersion(version).settings(settings).idFieldDataEnabled(idFieldDataEnabled).build();
    }

    public MapperService createMapperServiceWithNamespaceValidator(String mappings, RootObjectMapperNamespaceValidator validator)
        throws IOException {
        MapperService mapperService = new TestMapperServiceBuilder().indexVersion(getVersion())
            .settings(getIndexSettings())
            .idFieldDataEnabled(() -> true)
            .namespaceValidator(validator)
            .build();

        merge(mapperService, mappings);
        return mapperService;
    }

    protected final MapperService withMapping(MapperService mapperService, XContentBuilder mapping) throws IOException {
        merge(mapperService, mapping);
        return mapperService;
    };

    protected class TestMapperServiceBuilder {
        private IndexVersion indexVersion;
        private Settings settings;
        private BooleanSupplier idFieldDataEnabled;
        private ScriptCompiler scriptCompiler;
        private MapperMetrics mapperMetrics;
        private boolean applyDefaultMapping;
        private RootObjectMapperNamespaceValidator namespaceValidator;
        private Predicate<NodeFeature> clusterSupportsFeature;

        public TestMapperServiceBuilder() {
            indexVersion = getVersion();
            settings = getIndexSettings();
            idFieldDataEnabled = () -> true;
            scriptCompiler = MapperServiceTestCase.this::compileScript;
            mapperMetrics = MapperMetrics.NOOP;
            applyDefaultMapping = true;
            clusterSupportsFeature = f -> true;
        }

        public TestMapperServiceBuilder indexVersion(IndexVersion indexVersion) {
            this.indexVersion = indexVersion;
            return this;
        }

        public TestMapperServiceBuilder settings(Settings settings) {
            this.settings = settings;
            return this;
        }

        public TestMapperServiceBuilder idFieldDataEnabled(BooleanSupplier idFieldDataEnabled) {
            this.idFieldDataEnabled = idFieldDataEnabled;
            return this;
        }

        public TestMapperServiceBuilder mapperMetrics(MapperMetrics mapperMetrics) {
            this.mapperMetrics = mapperMetrics;
            return this;
        }

        public TestMapperServiceBuilder applyDefaultMapping(boolean applyDefaultMapping) {
            this.applyDefaultMapping = applyDefaultMapping;
            return this;
        }

        public TestMapperServiceBuilder namespaceValidator(RootObjectMapperNamespaceValidator validator) {
            this.namespaceValidator = validator;
            return this;
        }

        public TestMapperServiceBuilder clusterSupportsFeature(Predicate<NodeFeature> clusterSupportsFeature) {
            this.clusterSupportsFeature = clusterSupportsFeature;
            return this;
        }

        public MapperService build() {
            Collection<? extends Plugin> plugins = getPlugins();
            Collection<Setting<?>> pluginIndexSettings = plugins.stream()
                .flatMap(plugin -> plugin.getSettings().stream())
                .filter(Setting::hasIndexScope)
                .toList();
            IndexSettings indexSettings = createIndexSettings(indexVersion, settings, pluginIndexSettings);
            SimilarityService similarityService = new SimilarityService(indexSettings, null, Map.of());
            MapperRegistry mapperRegistry = new IndicesModule(
                plugins.stream().filter(p -> p instanceof MapperPlugin).map(p -> (MapperPlugin) p).collect(toList()),
                plugins.stream()
                    .filter(p -> p instanceof InternalVectorFormatProviderPlugin)
                    .map(p -> (InternalVectorFormatProviderPlugin) p)
                    .collect(toList()),
                namespaceValidator
            ).getMapperRegistry();

            BitsetFilterCache bitsetFilterCache = new BitsetFilterCache(indexSettings, BitsetFilterCache.Listener.NOOP);

            var mapperService = new MapperService(
                () -> TransportVersion.current(),
                clusterSupportsFeature,
                indexSettings,
                createIndexAnalyzers(indexSettings),
                parserConfig(),
                similarityService,
                mapperRegistry,
                () -> {
                    throw new UnsupportedOperationException();
                },
                idFieldDataEnabled,
                scriptCompiler,
                bitsetFilterCache::getBitSetProducer,
                mapperMetrics,
                null,
                null
            );

            if (applyDefaultMapping && indexSettings.getMode().getDefaultMapping(indexSettings) != null) {
                mapperService.merge(
                    null,
                    indexSettings.getMode().getDefaultMapping(indexSettings),
                    MapperService.MergeReason.MAPPING_UPDATE
                );
            }

            return mapperService;
        }
    }

    /**
     *  This is the injection point for tests that require mock scripts.  Test cases should override this to return the
     *  mock script factory of their choice.
     */
    protected <T> T compileScript(Script script, ScriptContext<T> context) {
        throw new UnsupportedOperationException("Cannot compile script " + Strings.toString(script));
    }

    protected static IndexSettings createIndexSettings(IndexVersion version, Settings settings) {
        return createIndexSettings(version, settings, List.of());
    }

    protected static IndexSettings createIndexSettings(
        IndexVersion version,
        Settings settings,
        Collection<Setting<?>> pluginIndexSettings
    ) {
        settings = indexSettings(1, 0).put(settings).put(IndexMetadata.SETTING_VERSION_CREATED, version).build();
        IndexMetadata meta = IndexMetadata.builder("index").settings(settings).build();
        Set<Setting<?>> indexSettings = new HashSet<>(IndexScopedSettings.BUILT_IN_INDEX_SETTINGS);
        indexSettings.addAll(pluginIndexSettings);
        return new IndexSettings(meta, settings, new IndexScopedSettings(Settings.EMPTY, indexSettings));
    }

    protected MapperMetrics createTestMapperMetrics() {
        Settings envSettings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir()).build();
        Environment env = TestEnvironment.newEnvironment(envSettings);
        var telemetryProvider = getPlugins().stream()
            .filter(p -> p instanceof TelemetryPlugin)
            .map(
                p -> ((TelemetryPlugin) p).getTelemetryProvider(
                    new ThreadContext(Settings.EMPTY),
                    env,
                    List.of(),
                    new TelemetryLogResourceProvider.Default()
                )
            )
            .findFirst()
            .orElse(TelemetryProvider.NOOP);
        return new MapperMetrics(new SourceFieldMetrics(telemetryProvider.getMeterRegistry(), new LongSupplier() {
            private long value = 1;

            @Override
            public long getAsLong() {
                return value++;
            }
        }));
    }

    protected static void withLuceneIndex(
        MapperService mapperService,
        CheckedConsumer<RandomIndexWriter, IOException> builder,
        CheckedConsumer<DirectoryReader, IOException> test
    ) throws IOException {
        try (
            Directory dir = newDirectory();
            RandomIndexWriter iw = TestIndexWriterBuilder.mapped(mapperService)
                .overrideAnalyzer(IndexShard.buildIndexAnalyzer(mapperService))
                .build(dir)
        ) {
            builder.accept(iw);
            try (DirectoryReader reader = iw.getReader()) {
                assertDocValuesWrittenAsMapped(mapperService, reader);
                test.accept(reader);
            }
        }
    }

    /**
     * Build a {@link SourceToParse} with the id {@code "1"} and without any dynamic templates.
     */
    public SourceToParse source(CheckedConsumer<XContentBuilder, IOException> build) throws IOException {
        return source("1", build, null);
    }

    /**
     * Build a {@link SourceToParse} without any dynamic templates.
     */
    protected SourceToParse source(@Nullable String id, CheckedConsumer<XContentBuilder, IOException> build, @Nullable String routing)
        throws IOException {
        return source(id, build, routing, Map.of());
    }

    /**
     * Build a {@link SourceToParse}.
     */
    protected SourceToParse source(
        @Nullable String id,
        CheckedConsumer<XContentBuilder, IOException> build,
        @Nullable String routing,
        Map<String, String> dynamicTemplates
    ) throws IOException {
        return source(id, build, routing, dynamicTemplates, Map.of());
    }

    /**
     * Build a {@link SourceToParse}.
     */
    protected SourceToParse source(
        @Nullable String id,
        CheckedConsumer<XContentBuilder, IOException> build,
        @Nullable String routing,
        Map<String, String> dynamicTemplates,
        Map<String, Map<String, String>> dynamicTemplateParams
    ) throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        build.accept(builder);
        builder.endObject();
        return new SourceToParse(
            id,
            new BytesSource(BytesReference.bytes(builder), XContentType.JSON, true),
            routing,
            dynamicTemplates,
            dynamicTemplateParams,
            xContentMeteringParserDecorator(),
            null
        );
    }

    /**
     * Build a {@link SourceToParse} with an id of {@code "1"}.
     */
    protected static SourceToParse source(String source) {
        return new SourceToParse("1", new BytesArray(source), XContentType.JSON);
    }

    /**
     * Builds the documents whose {@code field} is the object that {@code writer} writes: one where the object went to a column
     * for each of its fields, and one where it went into the payload of an object. Both are read back from the batch they were
     * written to, so they are what a mapper gets on the row path.
     */
    protected static List<SourceToParse> sourcesOfWrittenObject(String field, Consumer<ObjectFieldSink> writer) throws IOException {
        List<SourceToParse> sources = new ArrayList<>();
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder()) {
            EscfObjectColumns columns = builder.objectColumns(field);
            columns.row(0);
            writer.accept(columns);
            columns.row(1);
            KeyValueWriter payload = KeyValueWriter.forObjectPayload();
            writer.accept(payload);
            columns.whole().addKeyValue(payload.toBytes());
            builder.commitRows(2);
            try (EscfBatch batch = builder.build()) {
                SourceRowCursor rows = batch.rowCursor();
                for (int row = 0; row < batch.docCount(); row++) {
                    try (XContentBuilder json = JsonXContent.contentBuilder()) {
                        SourceRowToXContent.writeRow(rows.advanceTo(row), batch.schema(), json);
                        sources.add(new SourceToParse("1", BytesReference.bytes(json), XContentType.JSON));
                    }
                }
            }
        }
        return sources;
    }

    /**
     * Parse a dynamic mapping update {@link CompressedXContent} back into a {@link Mapping} for test assertions.
     */
    protected Mapping parseDynamicUpdate(CompressedXContent update) {
        try {
            return createMapperService(mapping(b -> {})).parseMapping("_doc", MapperService.MergeReason.MAPPING_UPDATE, update);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Merge a new mapping into the one in the provided {@link MapperService}.
     */
    protected static void merge(MapperService mapperService, XContentBuilder mapping) throws IOException {
        merge(mapperService, MapperService.MergeReason.MAPPING_UPDATE, mapping);
    }

    /**
     * Merge a new mapping into the one in the provided {@link MapperService}.
     */
    protected static void merge(MapperService mapperService, String mapping) throws IOException {
        mapperService.merge(null, new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
    }

    protected static void merge(MapperService mapperService, MapperService.MergeReason reason, String mapping) throws IOException {
        mapperService.merge(null, new CompressedXContent(mapping), reason);
    }

    /**
     * Merge a new mapping into the one in the provided {@link MapperService} with a specific {@code MergeReason}
     */
    protected static void merge(MapperService mapperService, MapperService.MergeReason reason, XContentBuilder mapping) throws IOException {
        mapperService.merge(null, new CompressedXContent(BytesReference.bytes(mapping)), reason);
    }

    protected static XContentBuilder topMapping(CheckedConsumer<XContentBuilder, IOException> buildFields) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        buildFields.accept(builder);
        return builder.endObject().endObject();
    }

    protected static XContentBuilder mappingNoSubobjects(CheckedConsumer<XContentBuilder, IOException> buildFields) throws IOException {
        return mappingWithSubobjects(buildFields, "false");
    }

    protected static XContentBuilder mappingWithSubobjects(CheckedConsumer<XContentBuilder, IOException> buildFields, String subobjects)
        throws IOException {
        return topMapping(xContentBuilder -> {
            xContentBuilder.field("subobjects", subobjects);
            xContentBuilder.startObject("properties");
            buildFields.accept(xContentBuilder);
            xContentBuilder.endObject();
        });
    }

    public static XContentBuilder mapping(CheckedConsumer<XContentBuilder, IOException> buildFields) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc").startObject("properties");
        buildFields.accept(builder);
        return builder.endObject().endObject().endObject();
    }

    /**
     * The mapping a mapper service holds, as a builder parsed from its source. That is how a mapping is read back, for Get Field Mappings
     * or for anything else that is not the source as it was stored.
     */
    protected static MappingBuilder parsedMapping(MapperService mapperService) {
        return mapperService.parseMappings(mapperService.documentMapper().mappingSource(), MapperService.MergeReason.MAPPING_RECOVERY);
    }

    protected static void mappingToXContent(MapperService mapperService, XContentBuilder builder, ToXContent.Params params)
        throws IOException {
        parsedMapping(mapperService).toXContent(builder, params);
    }

    /**
     * Writes the {@code {"<field>": {...}}} fragment for a single field, as Get Field Mappings does: from the builder parsed out of the
     * mapping source, so that {@code include_defaults} can be asked for.
     */
    protected static void fieldToXContent(MapperService mapperService, String field, XContentBuilder builder, ToXContent.Params params)
        throws IOException {
        List<Mapper.Builder> found = new ArrayList<>();
        parsedMapping(mapperService).collectFieldBuilders(MapperService.MergeReason.MAPPING_RECOVERY, (path, b) -> {
            if (path.equals(field)) {
                found.add(b);
            }
        });
        assertThat("no field [" + field + "] in the mapping", found, hasSize(1));
        found.get(0).toXContent(builder, params);
    }

    /** The {@code {"<field>": {...}}} JSON for a single field, without {@code include_defaults}. */
    protected static String fieldMappingToString(MapperService mapperService, String field) throws IOException {
        return fieldMappingToString(mapperService, field, ToXContent.EMPTY_PARAMS);
    }

    protected static String fieldMappingToString(MapperService mapperService, String field, ToXContent.Params params) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        fieldToXContent(mapperService, field, builder, params);
        return Strings.toString(builder.endObject());
    }

    protected static void mergeDynamicUpdate(MapperService mapperService, CompressedXContent dynamicUpdate) {
        mapperService.merge("_doc", dynamicUpdate, MapperService.MergeReason.MAPPING_AUTO_UPDATE);
    }

    public static XContentBuilder fieldMapping(CheckedConsumer<XContentBuilder, IOException> buildField) throws IOException {
        return mapping(b -> {
            b.startObject("field");
            buildField.accept(b);
            b.endObject();
        });
    }

    protected static XContentBuilder runtimeFieldMapping(CheckedConsumer<XContentBuilder, IOException> buildField) throws IOException {
        return runtimeMapping(b -> {
            b.startObject("field");
            buildField.accept(b);
            b.endObject();
        });
    }

    protected static XContentBuilder runtimeMapping(CheckedConsumer<XContentBuilder, IOException> buildFields) throws IOException {
        XContentBuilder builder = XContentFactory.jsonBuilder().startObject().startObject("_doc").startObject("runtime");
        buildFields.accept(builder);
        return builder.endObject().endObject().endObject();
    }

    private AggregationContext aggregationContext(
        ValuesSourceRegistry valuesSourceRegistry,
        MapperService mapperService,
        IndexSearcher searcher,
        Query query,
        Supplier<SearchLookup> lookupSupplier
    ) {
        return new AggregationContext() {
            private final CircuitBreaker breaker = mock(CircuitBreaker.class);

            @Override
            public IndexSearcher searcher() {
                return searcher;
            }

            @Override
            public Aggregator profileIfEnabled(Aggregator agg) throws IOException {
                return agg;
            }

            @Override
            public boolean profiling() {
                return false;
            }

            @Override
            public Query query() {
                return query;
            }

            @Override
            public long nowInMillis() {
                return 0;
            }

            @Override
            public Analyzer getNamedAnalyzer(String analyzer) {
                return null;
            }

            @Override
            public Analyzer buildCustomAnalyzer(
                IndexSettings indexSettings,
                boolean normalizer,
                NameOrDefinition tokenizer,
                List<NameOrDefinition> charFilters,
                List<NameOrDefinition> tokenFilters
            ) {
                return null;
            }

            @Override
            public SearchLookup lookup() {
                return lookupSupplier.get();
            }

            @Override
            public ValuesSourceRegistry getValuesSourceRegistry() {
                return valuesSourceRegistry;
            }

            @Override
            public IndexSettings getIndexSettings() {
                throw new UnsupportedOperationException();
            }

            @Override
            public ClusterSettings getClusterSettings() {
                throw new UnsupportedOperationException();
            }

            @Override
            public MappedFieldType getFieldType(String path) {
                return mapperService.fieldType(path);
            }

            @Override
            public Set<String> getMatchingFieldNames(String pattern) {
                throw new UnsupportedOperationException();
            }

            @Override
            @SuppressWarnings("unchecked")
            public <FactoryType> FactoryType compile(Script script, ScriptContext<FactoryType> context) {
                return compileScript(script, context);
            }

            @Override
            public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sortBuilders) throws IOException {
                throw new UnsupportedOperationException();
            }

            @Override
            public Query buildQuery(QueryBuilder builder) throws IOException {
                throw new UnsupportedOperationException();
            }

            @Override
            public Query filterQuery(Query query) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected IndexFieldData<?> buildFieldData(MappedFieldType ft) {
                return ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
                    .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
            }

            @Override
            public BigArrays bigArrays() {
                return new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());
            }

            @Override
            public NestedLookup nestedLookup() {
                throw new UnsupportedOperationException();
            }

            @Override
            public NestedScope nestedScope() {
                throw new UnsupportedOperationException();
            }

            @Override
            public SubSearchContext subSearchContext() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void addReleasable(Aggregator aggregator) {
                // TODO we'll have to handle this in the tests eventually
            }

            @Override
            public void removeReleasable(Aggregator aggregator) {
                // TODO we'll have to handle this in the tests eventually
            }

            @Override
            public int maxBuckets() {
                return Integer.MAX_VALUE;
            }

            @Override
            public BitsetFilterCache bitsetFilterCache() {
                throw new UnsupportedOperationException();
            }

            @Override
            public BucketedSort buildBucketedSort(SortBuilder<?> sort, int size, ExtraData values) throws IOException {
                throw new UnsupportedOperationException();
            }

            @Override
            public int shardRandomSeed() {
                throw new UnsupportedOperationException();
            }

            @Override
            public long getRelativeTimeInMillis() {
                return 0;
            }

            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public CircuitBreaker breaker() {
                return breaker;
            }

            @Override
            public void addCircuitBreakerMemory(long bytes, String label) {
                breaker.addEstimateBytesAndMaybeBreak(bytes, label);
            }

            @Override
            public Analyzer getIndexAnalyzer(Function<String, NamedAnalyzer> unindexedFieldAnalyzer) {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isCacheable() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean enableRewriteToFilterByFilter() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean isInSortOrderExecutionRequired() {
                return false;
            }

            @Override
            public Set<String> sourcePath(String fullName) {
                return Set.of(fullName);
            }

            @Override
            public void close() {
                throw new UnsupportedOperationException();
            }
        };
    }

    protected final void withAggregationContext(
        MapperService mapperService,
        List<SourceToParse> docs,
        CheckedConsumer<AggregationContext, IOException> test
    ) throws IOException {
        withAggregationContext(mapperService, docs, test, () -> { throw new UnsupportedOperationException(); });
    }

    protected final void withAggregationContext(
        MapperService mapperService,
        List<SourceToParse> docs,
        CheckedConsumer<AggregationContext, IOException> test,
        Supplier<SearchLookup> lookupSupplier
    ) throws IOException {
        withAggregationContext(null, mapperService, docs, null, test, lookupSupplier);
    }

    protected final void withAggregationContext(
        ValuesSourceRegistry valuesSourceRegistry,
        MapperService mapperService,
        List<SourceToParse> docs,
        Query query,
        CheckedConsumer<AggregationContext, IOException> test
    ) throws IOException {
        withAggregationContext(
            valuesSourceRegistry,
            mapperService,
            docs,
            query,
            test,
            () -> { throw new UnsupportedOperationException(); }
        );
    }

    protected final void withAggregationContext(
        ValuesSourceRegistry valuesSourceRegistry,
        MapperService mapperService,
        List<SourceToParse> docs,
        Query query,
        CheckedConsumer<AggregationContext, IOException> test,
        Supplier<SearchLookup> lookupSupplier
    ) throws IOException {
        withLuceneIndex(mapperService, writer -> {
            for (SourceToParse doc : docs) {
                writer.addDocuments(mapperService.documentMapper().parse(doc).docs());

            }
        }, reader -> test.accept(aggregationContext(valuesSourceRegistry, mapperService, newSearcher(reader), query, lookupSupplier)));
    }

    protected SearchExecutionContext createSearchExecutionContext(MapperService mapperService) {
        return createSearchExecutionContext(mapperService, null, Settings.EMPTY);
    }

    public final SearchExecutionContext createSearchExecutionContext(MapperService mapperService, IndexSearcher searcher) {
        return createSearchExecutionContext(mapperService, searcher, Settings.EMPTY);
    }

    /**
     * Whether {@link #createSearchExecutionContext} asserts that a searcher's doc values were written in the formats the mapping selects.
     * A test that writes with a Lucene test codec on purpose returns {@code false}.
     */
    protected boolean checksDocValuesFormats() {
        return true;
    }

    protected SearchExecutionContext createSearchExecutionContext(MapperService mapperService, IndexSearcher searcher, Settings settings) {
        if (searcher != null && checksDocValuesFormats()) {
            assertDocValuesWrittenAsMapped(mapperService, searcher.getIndexReader());
        }
        Settings mergedSettings = Settings.builder().put(mapperService.getIndexSettings().getSettings()).put(settings).build();
        IndexMetadata indexMetadata = IndexMetadata.builder(mapperService.getIndexSettings().getIndexMetadata())
            .settings(mergedSettings)
            .build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, Settings.EMPTY);
        final SimilarityService similarityService = new SimilarityService(indexSettings, null, Map.of());
        final long nowInMillis = randomNonNegativeLong();
        return new SearchExecutionContext(
            0,
            0,
            indexSettings,
            new BitsetFilterCache(indexSettings, BitsetFilterCache.Listener.NOOP),
            (ft, fdc) -> ft.fielddataBuilder(fdc).build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService()),
            mapperService,
            mapperService.mappingLookup(),
            similarityService,
            MapperServiceTestCase.this::compileScript,
            parserConfig(),
            writableRegistry(),
            null,
            searcher,
            () -> nowInMillis,
            null,
            null,
            () -> true,
            null,
            Collections.emptyMap(),
            null,
            MapperMetrics.NOOP,
            SearchExecutionContextHelper.SHARD_SEARCH_STATS
        );
    }

    protected TriFunction<MappedFieldType, Supplier<SearchLookup>, MappedFieldType.FielddataOperation, IndexFieldData<?>> fieldDataLookup(
        MapperService mapperService
    ) {
        return fieldDataLookup(mapperService.mappingLookup()::sourcePaths);
    }

    protected TriFunction<MappedFieldType, Supplier<SearchLookup>, MappedFieldType.FielddataOperation, IndexFieldData<?>> fieldDataLookup(
        Function<String, Set<String>> sourcePathsLookup
    ) {
        return (mft, lookupSource, fdo) -> mft.fielddataBuilder(
            new FieldDataContext("test", null, lookupSource, sourcePathsLookup, () -> false, fdo)
        ).build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
    }

    protected RandomIndexWriter indexWriterForSyntheticSource(MapperService mapperService, Directory directory) throws IOException {
        return TestIndexWriterBuilder.mapped(mapperService).build(directory);
    }

    /**
     * Asserts that every doc values field in {@code reader} was written with the format production picks for it from the
     * mapping of {@code mapperService}, and names the field and segment of every mismatch. A field that production leaves to
     * Lucene's default format is not checked, since a reader that a test wrote without {@link TestIndexWriterBuilder} may have
     * that format randomized by Lucene's test framework.
     */
    protected static void assertDocValuesWrittenAsMapped(MapperService mapperService, IndexReader reader) {
        final Codec codec = TestIndexWriterBuilder.productionCodec(mapperService);
        final Map<String, String> mismatches = new TreeMap<>();
        for (LeafReaderContext leaf : reader.leaves()) {
            for (FieldInfo info : leaf.reader().getFieldInfos()) {
                if (info.getDocValuesType() == DocValuesType.NONE) {
                    continue;
                }
                final DocValuesFormat expected = TestIndexWriterBuilder.docValuesFormatForField(codec, info.name);
                if (expected instanceof Lucene90DocValuesFormat) {
                    continue;
                }
                final String written = info.getAttribute(PerFieldDocValuesFormat.PER_FIELD_FORMAT_KEY);
                if (expected.getName().equals(written) == false) {
                    mismatches.put(
                        info.name + " in segment [" + segmentName(leaf) + "]",
                        "mapped to [" + expected.getName() + "] but written with [" + written + "]"
                    );
                }
            }
        }
        assertTrue("doc values written with a format other than the mapping picks: " + mismatches, mismatches.isEmpty());
    }

    private static String segmentName(LeafReaderContext leaf) {
        return Lucene.segmentReader(leaf.reader()).getSegmentName();
    }

    protected static DocValuesFormat productionDocValuesFormat(MapperService mapperService, String field) {
        return TestIndexWriterBuilder.docValuesFormatForField(TestIndexWriterBuilder.productionCodec(mapperService), field);
    }

    /**
     * Parses {@code source} the way {@code IndexShard} indexes it: a dynamic mapping update is merged into {@code mapperService}
     * and the document is parsed again, so its fields are written with the formats the updated mapping picks.
     */
    protected static ParsedDocument parseAsIndexed(MapperService mapperService, SourceToParse source) {
        final ParsedDocument doc = mapperService.documentMapper().parse(source);
        if (doc.dynamicMappingsUpdate() == null) {
            return doc;
        }
        mapperService.merge(MapperService.SINGLE_MAPPING_NAME, doc.dynamicMappingsUpdate(), MapperService.MergeReason.MAPPING_UPDATE);
        return mapperService.documentMapper().parse(source);
    }

    protected final String syntheticSource(MapperService mapperService, CheckedConsumer<XContentBuilder, IOException> build)
        throws IOException {
        return syntheticSource(mapperService, null, build);
    }

    protected final String syntheticSource(
        MapperService mapperService,
        @Nullable SourceFilter sourceFilter,
        CheckedConsumer<XContentBuilder, IOException> build
    ) throws IOException {
        ParsedDocument doc = parseAsIndexed(mapperService, source(build));
        DocumentMapper mapper = mapperService.documentMapper();
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(mapperService, directory);
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (DirectoryReader indexReader = wrapInMockESDirectoryReader(DirectoryReader.open(directory))) {
                assertDocValuesWrittenAsMapped(mapperService, indexReader);
                String syntheticSourceFiltered = syntheticSource(mapper, sourceFilter, indexReader, doc.docs().size() - 1);
                String syntheticSource = syntheticSource(mapper, null, indexReader, doc.docs().size() - 1);
                roundTripSyntheticSource(mapperService, syntheticSource, indexReader);
                return syntheticSourceFiltered;
            }
        }
    }

    /*
     * Use the synthetic source to build a *second* index and verify
     * that the synthetic source it produces is the same. And *then*
     * verify that the index's contents are exactly the same. Except
     * for _recovery_source - that won't be the same because it's a
     * precise copy of the bits in _source. And we *know* that frequently
     * the synthetic source won't be the same as the original source.
     * That's the point, really. It'll just be "close enough" for
     * round tripping.
     */
    private void roundTripSyntheticSource(MapperService mapperService, String syntheticSource, DirectoryReader reader) throws IOException {
        DocumentMapper mapper = mapperService.documentMapper();
        try (Directory roundTripDirectory = newDirectory()) {
            RandomIndexWriter roundTripIw = indexWriterForSyntheticSource(mapperService, roundTripDirectory);
            ParsedDocument doc = mapper.parse(new SourceToParse("1", new BytesArray(syntheticSource), XContentType.JSON));
            // Process root and nested documents in the same way as the normal indexing chain (assuming a single document)
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            roundTripIw.addDocuments(doc.docs());
            roundTripIw.close();
            try (DirectoryReader roundTripReader = wrapInMockESDirectoryReader(DirectoryReader.open(roundTripDirectory))) {
                String roundTripSyntheticSource = syntheticSource(mapper, roundTripReader, doc.docs().size() - 1);
                assertThat(roundTripSyntheticSource, equalTo(syntheticSource));
                validateRoundTripReader(syntheticSource, reader, roundTripReader);
            }
        }
    }

    protected static String syntheticSource(DocumentMapper mapper, IndexReader reader, int docId) throws IOException {
        return syntheticSource(mapper, null, reader, docId);
    }

    protected static String syntheticSource(DocumentMapper mapper, SourceFilter filter, IndexReader reader, int docId) throws IOException {
        LeafReader leafReader = getOnlyLeafReader(reader);

        final String synthetic1;
        final XContent xContent;
        {
            SourceProvider provider = SourceProvider.fromLookup(mapper.mappers(), filter, SourceFieldMetrics.NOOP, null);
            var source = provider.getSource(leafReader.getContext(), docId);
            synthetic1 = source.internalSourceRef().utf8ToString();
            xContent = source.sourceContentType().xContent();
        }

        final String synthetic2;
        {
            int[] docIds = new int[] { docId };
            SourceLoader sourceLoader = new SourceLoader.Synthetic(
                filter,
                () -> mapper.mapping().syntheticFieldLoader(filter),
                SourceFieldMetrics.NOOP,
                mapper.mapping().ignoredSourceFormat()
            );
            var sourceLeafLoader = sourceLoader.leaf(getOnlyLeafReader(reader).getContext(), docIds);
            var storedFieldLoader = StoredFieldLoader.create(false, sourceLoader.requiredStoredFields())
                .getLoader(leafReader.getContext(), docIds);
            storedFieldLoader.advanceTo(docId);
            try (XContentBuilder b = new XContentBuilder(xContent, new ByteArrayOutputStream())) {
                sourceLeafLoader.write(storedFieldLoader, docId, b);
                synthetic2 = BytesReference.bytes(b).utf8ToString();
            }
        }

        assertThat(synthetic2, equalTo(synthetic1));
        return synthetic1;
    }

    protected void validateRoundTripReader(String syntheticSource, DirectoryReader reader, DirectoryReader roundTripReader)
        throws IOException {
        assertReaderEquals(
            "round trip " + syntheticSource,
            new FieldMaskingReader(Set.of(SourceFieldMapper.RECOVERY_SOURCE_NAME, SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME), reader),
            new FieldMaskingReader(
                Set.of(SourceFieldMapper.RECOVERY_SOURCE_NAME, SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME),
                roundTripReader
            )
        );
    }

    protected static DirectoryReader wrapInMockESDirectoryReader(DirectoryReader directoryReader) throws IOException {
        return ElasticsearchDirectoryReader.wrap(directoryReader, new ShardId(new Index("index", "_na_"), 0));
    }
}
