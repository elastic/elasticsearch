/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.BitSetProducer;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.compress.CompressorFactory;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.AbstractIndexComponent;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.analysis.ReloadToken;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.similarity.SimilarityService;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class MapperService extends AbstractIndexComponent implements Closeable {

    /**
     * The reason why a mapping is being merged.
     */
    public enum MergeReason {
        /**
         * Pre-flight check before sending a dynamic mapping update to the master
         */
        MAPPING_AUTO_UPDATE_PREFLIGHT {
            @Override
            public boolean isAutoUpdate() {
                return true;
            }
        },
        /**
         * Dynamic mapping updates
         */
        MAPPING_AUTO_UPDATE {
            @Override
            public boolean isAutoUpdate() {
                return true;
            }
        },
        /**
         * Create or update a mapping.
         */
        MAPPING_UPDATE,
        /**
         * Merge mappings from a composable index template.
         */
        INDEX_TEMPLATE,
        /**
         * Recovery of an existing mapping, for instance because of a restart,
         * if a shard was moved to a different node or for administrative
         * purposes.
         */
        MAPPING_RECOVERY;

        public boolean isAutoUpdate() {
            return false;
        }
    }

    public static final String SINGLE_MAPPING_NAME = "_doc";
    public static final String TYPE_FIELD_NAME = "_type";

    private static final int LEGACY_NESTED_FIELDS_LIMIT = 50;
    private static final int DEFAULT_NESTED_FIELDS_LIMIT = 100;
    public static final Setting<Long> INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.nested_fields.limit",
        settings -> {
            final IndexVersion indexVersionCreated = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings);
            return Integer.toString(
                indexVersionCreated.onOrAfter(IndexVersions.NESTED_PATH_LIMIT) ? DEFAULT_NESTED_FIELDS_LIMIT : LEGACY_NESTED_FIELDS_LIMIT
            );
        },
        0,
        Property.Dynamic,
        Property.IndexScope
    );
    private static final int LEGACY_NESTED_PARENTS_LIMIT = Integer.MAX_VALUE;
    private static final int DEFAULT_NESTED_PARENTS_LIMIT = 50;
    public static final Setting<Long> INDEX_MAPPING_NESTED_PARENTS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.nested_parents.limit",
        settings -> {
            final IndexVersion indexVersionCreated = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings);
            return Integer.toString(
                indexVersionCreated.onOrAfter(IndexVersions.NESTED_PATH_LIMIT) ? DEFAULT_NESTED_PARENTS_LIMIT : LEGACY_NESTED_PARENTS_LIMIT
            );
        },
        0,
        Property.Dynamic,
        Property.IndexScope
    );
    // maximum allowed number of nested json objects across all fields in a single document
    public static final Setting<Long> INDEX_MAPPING_NESTED_DOCS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.nested_objects.limit",
        10000L,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    public static final Setting<Long> INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.array_objects.limit",
        50000L,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    public static final Setting<Long> INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.total_fields.limit",
        1000L,
        0,
        Property.Dynamic,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(MapperService.class);

    public static final Setting<Boolean> INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING = Setting.boolSetting(
        "index.mapping.total_fields.ignore_dynamic_beyond_limit",
        settings -> {
            IndexMode mode = IndexSettings.MODE.get(settings);
            final IndexVersion indexVersionCreated = IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings);
            if (isIgnoreDynamicBeyondLimitIgnored(mode, indexVersionCreated)) {
                return Boolean.FALSE.toString();
            }
            boolean isLogsDBLikeIndexMode = mode == IndexMode.LOGSDB || mode == IndexMode.LOGSDB_COLUMNAR;
            boolean isNewIndexVersion = indexVersionCreated.between(
                IndexVersions.LOGSDB_DEFAULT_IGNORE_DYNAMIC_BEYOND_LIMIT_BACKPORT,
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0
            ) || indexVersionCreated.onOrAfter(IndexVersions.LOGSDB_DEFAULT_IGNORE_DYNAMIC_BEYOND_LIMIT);
            return String.valueOf(isLogsDBLikeIndexMode && isNewIndexVersion);
        },
        new Setting.Validator<>() {
            @Override
            public void validate(Boolean value) {}

            @Override
            public void validate(Boolean value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (isPresent
                    && value
                    && isIgnoreDynamicBeyondLimitIgnored(
                        (IndexMode) settings.get(IndexSettings.MODE),
                        (IndexVersion) settings.get(IndexMetadata.SETTING_INDEX_VERSION_CREATED)
                    )) {
                    // Fixed key so the logger deduplicates repeated validations of the same setting.
                    deprecationLogger.warn(
                        DeprecationCategory.SETTINGS,
                        "ignore_dynamic_beyond_limit_ignored_in_columnar",
                        "[index.mapping.total_fields.ignore_dynamic_beyond_limit: true] is ignored in columnar index modes, because "
                            + "fields beyond the limit can't be kept in _source. Documents that exceed the limit are rejected instead."
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(IndexSettings.MODE, IndexMetadata.SETTING_INDEX_VERSION_CREATED).iterator();
            }
        },
        Property.Dynamic,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    /**
     * Whether {@code index.mapping.total_fields.ignore_dynamic_beyond_limit} must be ignored: strict columnar modes can't keep the
     * dropped fields in {@code _source}. Older indices keep honoring it.
     */
    public static boolean isIgnoreDynamicBeyondLimitIgnored(IndexMode mode, IndexVersion indexVersionCreated) {
        return mode.isStrictColumnar() && indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT);
    }

    /**
     * Whether a bulk request that needs several dynamic mapping updates sends the updates of consecutive documents together
     * instead of one update per document.
     */
    public static final Setting<Boolean> INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING = Setting.boolSetting(
        "index.mapping.combine_dynamic_updates",
        false,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<Long> INDEX_MAPPING_DEPTH_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.depth.limit",
        20L,
        1,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<Long> INDEX_MAPPING_FIELD_NAME_LENGTH_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.field_name_length.limit",
        Long.MAX_VALUE,
        1L,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<Boolean> INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LENGTH_SETTING = Setting.boolSetting(
        "index.mapping.field_name_length.ignore_dynamic_beyond_limit",
        false,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<Long> INDEX_MAPPING_DIMENSION_FIELDS_LIMIT_SETTING = Setting.longSetting(
        "index.mapping.dimension_fields.limit",
        32_768,
        0,
        Property.Dynamic,
        Property.IndexScope
    );
    /**
     * Legacy index setting, kept for 7.x BWC compatibility. This setting has no effect in 8.x. Do not use.
     */
    @Deprecated
    public static final Setting<Boolean> INDEX_MAPPER_DYNAMIC_SETTING = Setting.boolSetting(
        "index.mapper.dynamic",
        true,
        Property.Dynamic,
        Property.IndexScope,
        Property.IndexSettingDeprecatedInV7AndRemovedInV8
    );

    private final IndexAnalyzers indexAnalyzers;
    private final MappingParser mappingParser;
    private final DocumentParser documentParser;
    private final IndexVersion indexVersionCreated;
    private final IndexMode indexMode;
    private final MapperRegistry mapperRegistry;
    private final Function<MergeReason, MappingParserContext> mappingParserContextSupplier;
    private final Function<Query, BitSetProducer> bitSetProducer;
    private final MapperMetrics mapperMetrics;
    private final BooleanSupplier idFieldDataEnabled;
    private final Predicate<NodeFeature> clusterSupportsFeature;

    private volatile DocumentMapper mapper;
    private volatile long mappingVersion;

    public MapperService(
        ClusterService clusterService,
        FeatureService featureService,
        IndexSettings indexSettings,
        IndexAnalyzers indexAnalyzers,
        XContentParserConfiguration parserConfiguration,
        SimilarityService similarityService,
        MapperRegistry mapperRegistry,
        Supplier<SearchExecutionContext> searchExecutionContextSupplier,
        BooleanSupplier idFieldDataEnabled,
        ScriptCompiler scriptCompiler,
        Function<Query, BitSetProducer> bitSetProducer,
        MapperMetrics mapperMetrics,
        @Nullable DocumentMapper documentMapper,
        @Nullable Supplier<ProjectMetadata> projectMetadataSupplier
    ) {
        this(
            () -> clusterService.state().getMinTransportVersion(),
            clusterHasFeature(clusterService, featureService),
            indexSettings,
            indexAnalyzers,
            parserConfiguration,
            similarityService,
            mapperRegistry,
            searchExecutionContextSupplier,
            idFieldDataEnabled,
            scriptCompiler,
            bitSetProducer,
            mapperMetrics,
            documentMapper,
            projectMetadataSupplier
        );
    }

    @SuppressWarnings("this-escape")
    public MapperService(
        Supplier<TransportVersion> clusterTransportVersion,
        Predicate<NodeFeature> clusterSupportsFeature,
        IndexSettings indexSettings,
        IndexAnalyzers indexAnalyzers,
        XContentParserConfiguration parserConfiguration,
        SimilarityService similarityService,
        MapperRegistry mapperRegistry,
        Supplier<SearchExecutionContext> searchExecutionContextSupplier,
        BooleanSupplier idFieldDataEnabled,
        ScriptCompiler scriptCompiler,
        Function<Query, BitSetProducer> bitSetProducer,
        MapperMetrics mapperMetrics,
        @Nullable DocumentMapper documentMapper,
        @Nullable Supplier<ProjectMetadata> projectMetadataSupplier
    ) {
        super(indexSettings);
        this.clusterSupportsFeature = clusterSupportsFeature;
        this.indexVersionCreated = indexSettings.getIndexVersionCreated();
        // We parse the setting in this way to avoid any index settings validations which are not relevant here.
        this.indexMode = IndexMode.fromIndexSettingsWithoutValidation(indexSettings.getSettings());
        this.indexAnalyzers = indexAnalyzers;
        this.mapperRegistry = mapperRegistry;
        this.mappingParserContextSupplier = reason -> new MappingParserContext(
            similarityService::getSimilarity,
            type -> mapperRegistry.getMapperParser(type, indexVersionCreated),
            mapperRegistry.getRuntimeFieldParsers()::get,
            indexVersionCreated,
            clusterTransportVersion,
            clusterSupportsFeature(clusterSupportsFeature, reason),
            searchExecutionContextSupplier,
            scriptCompiler,
            indexAnalyzers,
            indexSettings,
            bitSetProducer,
            mapperRegistry.getVectorsFormatProviders(),
            mapperRegistry.getNamespaceValidator(),
            projectMetadataSupplier,
            ParseFieldLimits.parseFieldLimits(reason, indexSettings)
        );
        this.documentParser = new DocumentParser(
            parserConfiguration,
            this.mappingParserContextSupplier.apply(MergeReason.MAPPING_RECOVERY),
            this::parseStoredMappings
        );
        Map<String, MetadataFieldMapper.TypeParser> metadataMapperParsers = mapperRegistry.getMetadataMapperParsers(
            indexSettings.getIndexVersionCreated()
        );
        this.mappingParser = new MappingParser(
            mappingParserContextSupplier,
            metadataMapperParsers,
            this::getMetadataBuilders,
            this::resolveDocumentType
        );
        this.bitSetProducer = bitSetProducer;
        this.mapperMetrics = mapperMetrics;
        this.mapper = documentMapper;
        this.idFieldDataEnabled = idFieldDataEnabled;
    }

    public boolean hasNested() {
        return mappingLookup().nestedLookup() != NestedLookup.EMPTY;
    }

    public IndexAnalyzers getIndexAnalyzers() {
        return this.indexAnalyzers;
    }

    public MappingParserContext parserContext() {
        return mappingParserContextSupplier.apply(MergeReason.MAPPING_RECOVERY);
    }

    /**
     * @return a supplier that can be used to check whether loading field data from _id field's inverted index is allowed.
     */
    public BooleanSupplier getIdFieldDataEnabled() {
        return idFieldDataEnabled;
    }

    /**
     * Exposes a {@link DocumentParser}
     * @return a document parser to be used to parse incoming documents
     */
    public DocumentParser documentParser() {
        return this.documentParser;
    }

    Map<String, MetadataFieldMapper.Builder> getMetadataBuilders() {
        final MappingParserContext mappingParserContext = parserContext();
        final Map<String, MetadataFieldMapper.TypeParser> metadataMapperParsers = mapperRegistry.getMetadataMapperParsers(
            indexSettings.getIndexVersionCreated()
        );
        Map<String, MetadataFieldMapper.Builder> metadataBuilders = new LinkedHashMap<>();
        for (MetadataFieldMapper.TypeParser parser : metadataMapperParsers.values()) {
            // A MetadataFieldMapper may choose to not be added to the metadata mappers
            // of an index (eg TimeSeriesIdFieldMapper is only added to time series indices)
            // In this case its TypeParser will return null.
            MetadataFieldMapper.Builder builder = parser.getDefaultBuilder(mappingParserContext);
            if (builder != null) {
                metadataBuilders.put(builder.leafName(), builder);
            }
        }
        return metadataBuilders;
    }

    /**
     * Parses the mappings (formatted as JSON) into a map
     */
    public static Map<String, Object> parseMapping(NamedXContentRegistry xContentRegistry, String mappingSource) throws IOException {
        if ("{}".equals(mappingSource)) {
            // empty JSON is a common default value so it makes sense to optimize for it a little
            return Map.of();
        }
        try (XContentParser parser = XContentType.JSON.xContent().createParser(parserConfig(xContentRegistry), mappingSource)) {
            return parser.map();
        }
    }

    /**
     * Parses the mappings (formatted as JSON) into a map
     */
    public static Map<String, Object> parseMapping(NamedXContentRegistry xContentRegistry, CompressedXContent mappingSource)
        throws IOException {
        try (
            InputStream in = CompressorFactory.COMPRESSOR.threadLocalInputStream(mappingSource.compressedReference().streamInput());
            XContentParser parser = XContentType.JSON.xContent().createParser(parserConfig(xContentRegistry), in)
        ) {
            return parser.map();
        }
    }

    private static XContentParserConfiguration parserConfig(NamedXContentRegistry xContentRegistry) {
        return XContentParserConfiguration.EMPTY.withRegistry(xContentRegistry).withDeprecationHandler(LoggingDeprecationHandler.INSTANCE);
    }

    /**
     * Update local mapping by applying the incoming mapping that have already been merged with the current one on the master
     */
    public void updateMapping(final IndexMetadata currentIndexMetadata, final IndexMetadata newIndexMetadata) {
        assert newIndexMetadata.getIndex().equals(index())
            : "index mismatch: expected " + index() + " but was " + newIndexMetadata.getIndex();

        if (currentIndexMetadata != null && currentIndexMetadata.getMappingVersion() == newIndexMetadata.getMappingVersion()) {
            return;
        }

        MappingMetadata newMappingMetadata = newIndexMetadata.mapping();
        if (newMappingMetadata != null) {
            String type = newMappingMetadata.type();
            CompressedXContent incomingMappingSource = newMappingMetadata.source();
            /*
             * The master already validated this mapping before saving it in the cluster state, so we don't validate it again here.
             * Parsing it as a recovered mapping skips two checks that the master already ran:
             * - Field limits, such as the maximum field name length and the maximum number of nested fields.
             * - Cluster feature checks. These need to read the cluster state, which can't be done here because this runs on the
             *   cluster applier thread.
             */
            MappingBuilder incomingBuilder = mappingParser.parseToBuilder(type, MergeReason.MAPPING_RECOVERY, incomingMappingSource);
            DocumentMapper previousMapper;
            synchronized (this) {
                previousMapper = this.mapper;
                Mapping incomingMapping = buildMapping(incomingBuilder, MergeReason.MAPPING_RECOVERY).mapping();
                this.mapper = newDocumentMapper(incomingMapping, MergeReason.MAPPING_RECOVERY, incomingMappingSource);
                this.mappingVersion = newIndexMetadata.getMappingVersion();
            }
            String op = previousMapper != null ? "updated" : "added";
            if (logger.isDebugEnabled() && incomingMappingSource.compressed().length < 512) {
                logger.debug("[{}] {} mapping, source [{}]", index(), op, incomingMappingSource.string());
            } else if (logger.isTraceEnabled()) {
                logger.trace("[{}] {} mapping, source [{}]", index(), op, incomingMappingSource.string());
            } else {
                logger.debug("[{}] {} mapping (source suppressed due to length, use TRACE level if needed)", index(), op);
            }
        }
    }

    public void merge(IndexMetadata indexMetadata, MergeReason reason) {
        assert reason != MergeReason.MAPPING_AUTO_UPDATE_PREFLIGHT;
        MappingMetadata mappingMetadata = indexMetadata.mapping();
        if (mappingMetadata != null) {
            merge(mappingMetadata.type(), mappingMetadata.source(), reason);
        }
    }

    /**
     * Merging the provided mappings. Actual merging is done in the raw, non-parsed, form of the mappings. This allows to do a proper bulk
     * merge, where parsing is done only when all raw mapping settings are already merged.
     */
    public DocumentMapper merge(String type, List<CompressedXContent> mappingSources, MergeReason reason) {
        final DocumentMapper currentMapper = this.mapper;
        if (currentMapper != null && mappingSources.size() == 1 && currentMapper.mappingSource().equals(mappingSources.get(0))) {
            return currentMapper;
        }

        Map<String, Object> mergedRawMapping = null;
        for (CompressedXContent mappingSource : mappingSources) {
            Map<String, Object> rawMapping = MappingParser.convertToMap(mappingSource);

            // normalize mappings, making sure that all have the provided type as a single root
            if (rawMapping.containsKey(type)) {
                if (rawMapping.size() > 1) {
                    throw new MapperParsingException("cannot merge a map with multiple roots, one of which is [" + type + "]");
                }
            } else {
                rawMapping = Map.of(type, rawMapping);
            }

            if (mergedRawMapping == null) {
                mergedRawMapping = rawMapping;
            } else {
                XContentHelper.merge(type, mergedRawMapping, rawMapping, RawFieldMappingMerge.INSTANCE);
            }
        }
        if (mergedRawMapping != null && mergedRawMapping.size() > 1) {
            throw new MapperParsingException("cannot merge mapping sources with different roots");
        }
        return (mergedRawMapping != null) ? doMerge(type, reason, mergedRawMapping) : null;
    }

    /**
     * A {@link org.elasticsearch.common.xcontent.XContentHelper.CustomMerge} for raw map merges that are suitable for index/field mappings.
     * The default raw map merge algorithm doesn't override values - if there are multiple values for a key, then:
     * <ul>
     *     <li> if the values are of map type, the old and new values will be merged recursively
     *     <li> otherwise, the original value will be maintained
     * </ul>
     * When merging field mappings, we want something else. Specifically:
     * <ul>
     *     <li> within field mappings node (which is nested within a {@code properties} node):
     *     <ul>
     *         <li> if both the base mapping and the mapping to merge into it are of mergeable types (e.g {@code object -> object},
     *         {@code object -> nested}), then we only want to merge specific mapping entries:
     *         <ul>
     *             <li> {@code properties} node - merging fields from both mappings
     *             <li> {@code subobjects} entry - since this setting affects an entire subtree, we need to keep it when merging
     *         </ul>
     *         <li> otherwise, for any couple of non-mergeable types ((e.g {@code object -> long}, {@code long -> long}) - we just want
     *         to replace the entire mappings subtree, let the last one win
     *     </ul>
     *     <li> any other map values that are not encountered within a {@code properties} node (e.g. "_doc", "_meta" or "properties"
     *     itself) - apply recursive merge as the default algorithm would apply
     *     <li> any non-map values - override the value of the base map with the value of the merged map
     * </ul>
     */
    private static class RawFieldMappingMerge implements XContentHelper.CustomMerge {
        private static final XContentHelper.CustomMerge INSTANCE = new RawFieldMappingMerge();

        private static final Set<String> MERGEABLE_OBJECT_TYPES = Set.of(ObjectMapper.CONTENT_TYPE, NestedObjectMapper.CONTENT_TYPE);

        private RawFieldMappingMerge() {}

        @SuppressWarnings("unchecked")
        @Override
        public Object merge(String parent, String key, Object oldValue, Object newValue) {
            if (oldValue instanceof Map && newValue instanceof Map) {
                if ("properties".equals(parent)) {
                    // merging two mappings of the same field, where "key" is the field name
                    Map<String, Object> baseMap = (Map<String, Object>) oldValue;
                    Map<String, Object> mapToMerge = (Map<String, Object>) newValue;
                    if (shouldMergeFieldMappings(baseMap, mapToMerge)) {
                        // if two field mappings are to be merged, we only want to keep some specific entries from the base mapping and
                        // let all others be overridden by the second mapping
                        Map<String, Object> mergedMappings = new HashMap<>();
                        // we must keep the "properties" node, otherwise our merge has no point
                        if (baseMap.containsKey("properties")) {
                            mergedMappings.put("properties", new HashMap<>((Map<String, Object>) baseMap.get("properties")));
                        }
                        // the "subobjects" setting affects an entire subtree and not only locally where it is configured
                        if (baseMap.containsKey("subobjects")) {
                            mergedMappings.put("subobjects", baseMap.get("subobjects"));
                        }
                        // Recursively merge these two field mappings.
                        // Since "key" is an arbitrary field name, for which we only need plain mapping subtrees merge, no need to pass it
                        // to the recursion as it shouldn't affect the merge logic. Specifically, passing a parent may cause merge
                        // failures of fields named "properties". See https://github.com/elastic/elasticsearch/issues/108866
                        XContentHelper.merge(mergedMappings, mapToMerge, INSTANCE);
                        return mergedMappings;
                    } else {
                        // non-mergeable types - replace the entire mapping subtree for this field
                        return mapToMerge;
                    }
                }
                // anything else (e.g. "_doc", "_meta", "properties") - no custom merge, rely on caller merge logic
                // field mapping entries of Map type (like "fields" and "meta") are handled above and should never reach here
                return null;
            } else {
                if (key.equals("required")) {
                    // we look for explicit `_routing.required` settings because we use them to detect contradictions of this setting
                    // that comes from mappings with such that comes from the optional `data_stream` configuration of composable index
                    // templates
                    if ("_routing".equals(parent) && oldValue != newValue) {
                        throw new MapperParsingException("contradicting `_routing.required` settings");
                    }
                }
                return newValue;
            }
        }

        /**
         * Normally, we don't want to merge raw field mappings, however there are cases where we do, for example - two
         * "object" (or "nested") mappings.
         *
         * @param mappings1 first mapping of a field
         * @param mappings2 second mapping of a field
         * @return {@code true} if the second mapping should be merged into the first mapping
         */
        private boolean shouldMergeFieldMappings(Map<String, Object> mappings1, Map<String, Object> mappings2) {
            String type1 = (String) mappings1.get("type");
            if (type1 == null && mappings1.get("properties") != null) {
                type1 = ObjectMapper.CONTENT_TYPE;
            }
            String type2 = (String) mappings2.get("type");
            if (type2 == null && mappings2.get("properties") != null) {
                type2 = ObjectMapper.CONTENT_TYPE;
            }
            if (type1 == null || type2 == null) {
                return false;
            }
            return MERGEABLE_OBJECT_TYPES.contains(type1) && MERGEABLE_OBJECT_TYPES.contains(type2);
        }
    }

    public DocumentMapper merge(String type, CompressedXContent mappingSource, MergeReason reason) {
        final DocumentMapper currentMapper = this.mapper;
        if (currentMapper != null && currentMapper.mappingSource().equals(mappingSource)) {
            return currentMapper;
        }
        Map<String, Object> mappingSourceAsMap = MappingParser.convertToMap(mappingSource);
        return doMerge(type, reason, mappingSourceAsMap);
    }

    /**
     * Check to see if a mapping update would cause a change to the existing mappings if it were applied.
     *
     * @param update the update to check
     */
    public boolean isNoOpUpdate(CompressedXContent update) {
        DocumentMapper existing = documentMapper();
        if (existing == null) {
            return false;
        }
        MappingBuilder updateBuilder = mappingParser.parseToBuilder(
            SINGLE_MAPPING_NAME,
            MergeReason.MAPPING_AUTO_UPDATE_PREFLIGHT,
            MappingParser.convertToMap(update)
        );
        MergeReason reason = MergeReason.MAPPING_AUTO_UPDATE_PREFLIGHT;
        MergedMapping merged = mergeBuilders(
            mappingParser,
            indexSettings,
            List.of(updateBuilder),
            reason,
            existing,
            clusterSupportsFeature(clusterSupportsFeature, reason)
        );
        return merged.builder().toCompressedXContent().equals(existing.mappingSource());
    }

    /**
     * Returns the document mapper that applying a dynamic mapping update would give. The mappings are left unchanged.
     *
     * @throws RuntimeException if the update can't be applied
     */
    public DocumentMapper previewDynamicMappingUpdate(CompressedXContent update) {
        MergeReason reason = MergeReason.MAPPING_AUTO_UPDATE_PREFLIGHT;
        MappingBuilder updateBuilder = mappingParser.parseToBuilder(SINGLE_MAPPING_NAME, reason, MappingParser.convertToMap(update));
        MergedMapping merged = mergeBuilders(
            mappingParser,
            indexSettings,
            List.of(updateBuilder),
            reason,
            documentMapper(),
            clusterSupportsFeature(clusterSupportsFeature, reason)
        );
        return newDocumentMapper(merged.mapping(), reason, merged.builder().toCompressedXContent());
    }

    /**
     * Creates a merger that combines the dynamic mapping update of a document with the ones of the documents that follow it.
     */
    public DynamicMappingUpdateMerger dynamicMappingUpdateMerger(CompressedXContent update) {
        DocumentMapper existing = documentMapper();
        long totalFieldsLimit = indexSettings.getMappingTotalFieldsLimit();
        if (existing == null) {
            return new DynamicMappingUpdateMerger(
                mappingParser,
                path -> false,
                update,
                totalFieldsLimit,
                totalFieldsLimit,
                clusterSupportsFeature
            );
        }
        MappingLookup mappers = existing.mappers();
        return new DynamicMappingUpdateMerger(
            mappingParser,
            path -> mappers.getFieldType(path) != null,
            update,
            mappers.remainingFieldsUntilLimit(totalFieldsLimit),
            totalFieldsLimit,
            clusterSupportsFeature
        );
    }

    public MappingBuilder parseMappings(CompressedXContent mappingSource) {
        return parseMappings(mappingSource, MergeReason.MAPPING_UPDATE);
    }

    /**
     * Parses a mapping source into a builder under the given reason
     */
    public MappingBuilder parseMappings(CompressedXContent mappingSource, MergeReason reason) {
        return mappingParser.parseToBuilder(SINGLE_MAPPING_NAME, reason, MappingParser.convertToMap(mappingSource));
    }

    /**
     * Parses the decoded root object of a mapping that is already stored
     */
    MappingBuilder parseStoredMappings(Map<String, Object> decodedRoot) {
        return mappingParser.parseToBuilder(SINGLE_MAPPING_NAME, MergeReason.MAPPING_RECOVERY, Map.of(SINGLE_MAPPING_NAME, decodedRoot));
    }

    private DocumentMapper doMerge(String type, MergeReason reason, Map<String, Object> mappingSourceAsMap) {
        assert reason != MergeReason.MAPPING_AUTO_UPDATE_PREFLIGHT;
        MappingBuilder incomingBuilder;
        try {
            incomingBuilder = mappingParser.parseToBuilder(type, reason, mappingSourceAsMap);
        } catch (Exception e) {
            throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
        }
        // synchronized concurrent mapper updates are guaranteed to set merged mappers derived from the mapper value previously read
        // TODO: can we even have concurrent updates here?
        synchronized (this) {
            MergedMapping merged = mergeBuilders(List.of(incomingBuilder), reason);
            DocumentMapper newMapper = newDocumentMapper(merged.mapping(), reason, merged.builder().toCompressedXContent());
            this.mapper = newMapper;
            assert assertSerialization(newMapper, reason);
            return newMapper;
        }
    }

    /**
     * A mapping together with the builder it was built from, which is what writes its source.
     */
    record MergedMapping(MappingBuilder builder, Mapping mapping) {}

    private MergedMapping mergeBuilders(List<MappingBuilder> incomingBuilders, MergeReason reason) {
        return mergeBuilders(
            mappingParser,
            indexSettings,
            incomingBuilders,
            reason,
            this.mapper,
            clusterSupportsFeature(clusterSupportsFeature, reason)
        );
    }

    /**
     * Merges dynamic mapping updates in order and validates and publishes a single resulting mapper. Conflicting leaf field types
     * retain the existing type, as with a single {@link MergeReason#MAPPING_AUTO_UPDATE}. If parsing, merging or final validation fails,
     * the exception is propagated and this service is left unchanged. Intermediate mappings are not built or validated.
     *
     * @param mappingSources a non-empty list of dynamic mapping updates
     */
    public DocumentMapper mergeDynamicMappingUpdates(List<CompressedXContent> mappingSources) {
        assert mappingSources.isEmpty() == false;
        final MergeReason reason = MergeReason.MAPPING_AUTO_UPDATE;
        List<MappingBuilder> incomingBuilders = new ArrayList<>(mappingSources.size());
        for (CompressedXContent mappingSource : mappingSources) {
            try {
                incomingBuilders.add(mappingParser.parseToBuilder(SINGLE_MAPPING_NAME, reason, MappingParser.convertToMap(mappingSource)));
            } catch (Exception e) {
                throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
            }
        }
        synchronized (this) {
            MergedMapping merged = mergeBuilders(incomingBuilders, reason);
            DocumentMapper newMapper = newDocumentMapper(merged.mapping(), reason, merged.builder().toCompressedXContent());
            this.mapper = newMapper;
            assert assertSerialization(newMapper, reason);
            return newMapper;
        }
    }

    private static MergedMapping mergeBuilders(
        MappingParser mappingParser,
        IndexSettings indexSettings,
        List<MappingBuilder> incomingBuilders,
        MergeReason reason,
        DocumentMapper currentMapper,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        NewFieldsBudget budget = getBudget(currentMapper, indexSettings, reason);
        long nestedFieldsLimit = reason == MergeReason.MAPPING_RECOVERY ? Long.MAX_VALUE : indexSettings.getMappingNestedFieldsLimit();
        if (currentMapper == null) {
            try {
                MappingBuilder accumulated = incomingBuilders.get(0).withoutMappers();
                ParseFieldLimits fieldLimits = ParseFieldLimits.forMerge(nestedFieldsLimit, 0, budget);
                for (MappingBuilder incomingBuilder : incomingBuilders) {
                    accumulated.merge(incomingBuilder, reason, fieldLimits, clusterSupportsFeature);
                }
                return buildMapping(accumulated, reason);
            } catch (MapperParsingException e) {
                throw e;
            } catch (Exception e) {
                throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
            }
        }
        long existingNestedCount = currentMapper.mappers().nestedLookup().getNestedMappers().size();
        ParseFieldLimits fieldLimits = ParseFieldLimits.forMerge(nestedFieldsLimit, existingNestedCount, budget);
        MappingBuilder existingBuilder = mappingParser.parseToBuilder(currentMapper.type(), reason, currentMapper.mappingSource());
        for (MappingBuilder incomingBuilder : incomingBuilders) {
            existingBuilder.merge(incomingBuilder, reason, fieldLimits, clusterSupportsFeature);
        }
        return buildMapping(existingBuilder, reason);
    }

    private static MappingBuilder applyFieldsBudget(
        MappingBuilder builder,
        NewFieldsBudget budget,
        MergeReason reason,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        MappingBuilder shallowBuilder = builder.withoutMappers();
        shallowBuilder.merge(builder, reason, ParseFieldLimits.withBudget(budget), clusterSupportsFeature);
        return shallowBuilder;
    }

    private static MergedMapping buildMapping(MappingBuilder builder, MergeReason reason) {
        try {
            return new MergedMapping(builder, builder.build(reason));
        } catch (Exception e) {
            throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
        }
    }

    private static Predicate<NodeFeature> clusterSupportsFeature(Predicate<NodeFeature> clusterSupportsFeature, MergeReason reason) {
        // Cluster state isn't available in MAPPING_RECOVERY, so we can't check if the cluster actually supports a feature.
        // Assume all features are supported. If an unsupported feature is in use by a mapper, which would indicate an invalid mapping,
        // parsing will fail downstream. However, we should never reach this state because the cluster feature check should prevent
        // invalid mappings from being written to (and therefore recovered from) cluster state.
        return reason == MergeReason.MAPPING_RECOVERY ? f -> true : clusterSupportsFeature;
    }

    private static Predicate<NodeFeature> clusterHasFeature(ClusterService clusterService, FeatureService featureService) {
        return f -> {
            ClusterState state = clusterService.state();
            assert state.clusterRecovered() : "Cluster state should always be recovered when clusterHasFeature is called";
            return featureService.clusterHasFeature(state, f);
        };
    }

    private DocumentMapper newDocumentMapper(Mapping mapping, MergeReason reason, CompressedXContent mappingSource) {
        DocumentMapper newMapper = new DocumentMapper(
            documentParser,
            mapping,
            mappingSource,
            indexVersionCreated,
            mapperMetrics,
            index().getName(),
            indexMode
        );
        newMapper.validate(indexSettings, reason != MergeReason.MAPPING_RECOVERY);
        return newMapper;
    }

    public Mapping parseMapping(String mappingType, MergeReason reason, CompressedXContent mappingSource) {
        try {
            return mappingParser.parse(mappingType, reason, mappingSource);
        } catch (Exception e) {
            throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
        }
    }

    /**
     * A method to parse mapping from a source in a map form.
     *
     * @param mappingType   the mapping type
     * @param reason        the merge reason to use when merging mappers while building the mapper
     * @param mappingSource mapping source already converted to a map form, but not yet processed otherwise
     * @return a parsed mapping
     */
    public Mapping parseMapping(String mappingType, MergeReason reason, Map<String, Object> mappingSource) {
        try {
            return mappingParser.parse(mappingType, reason, mappingSource);
        } catch (Exception e) {
            throw new MapperParsingException("Failed to parse mapping: {}", e, e.getMessage());
        }
    }

    private static NewFieldsBudget getBudget(DocumentMapper currentMapper, IndexSettings indexSettings, MergeReason reason) {
        if (reason == MergeReason.MAPPING_RECOVERY) {
            // Recovery re-loads a mapping that was already validated when first written; no limit needed.
            return NewFieldsBudget.unlimited();
        }
        long totalFieldsLimit = indexSettings.getMappingTotalFieldsLimit();
        long remaining = Optional.ofNullable(currentMapper)
            .map(DocumentMapper::mappers)
            .map(ml -> ml.remainingFieldsUntilLimit(totalFieldsLimit))
            .orElse(totalFieldsLimit);
        if (reason.isAutoUpdate() && indexSettings.isIgnoreDynamicFieldsBeyondLimit()) {
            // Auto-updates with ignore_dynamic_beyond_limit silently drop fields once the limit is hit.
            // Concurrent updates from data nodes may race; the master trims to the actual remaining capacity.
            return NewFieldsBudget.dropping(remaining);
        }
        // Explicit mapping updates (MAPPING_UPDATE, INDEX_TEMPLATE) and auto-updates without
        // ignore_dynamic_beyond_limit must reject mappings that exceed the limit.
        return NewFieldsBudget.throwing(remaining, totalFieldsLimit);
    }

    // TODO - this is only used in tests, can we remove it?
    MergedMapping mergeMappings(CompressedXContent incomingMappingSource, MergeReason reason, long newFieldsBudget) {
        MappingBuilder incomingBuilder = mappingParser.parseToBuilder(SINGLE_MAPPING_NAME, reason, incomingMappingSource);
        NewFieldsBudget budget = NewFieldsBudget.dropping(newFieldsBudget);
        Predicate<NodeFeature> featurePredicate = clusterSupportsFeature(clusterSupportsFeature, reason);
        MappingBuilder merged;
        if (this.mapper == null) {
            merged = applyFieldsBudget(incomingBuilder, budget, reason, featurePredicate);
        } else {
            merged = mappingParser.parseToBuilder(this.mapper.type(), reason, this.mapper.mappingSource());
            merged.merge(incomingBuilder, reason, ParseFieldLimits.withBudget(budget), featurePredicate);
        }
        return new MergedMapping(merged, merged.build(reason));
    }

    private boolean assertSerialization(DocumentMapper mapper, MergeReason reason) {
        // capture the source now, it may change due to concurrent parsing
        final CompressedXContent mappingSource = mapper.mappingSource();
        CompressedXContent result = mappingParser.parseToBuilder(mapper.type(), reason, mappingSource).toCompressedXContent();
        if (result.equals(mappingSource) == false) {
            throw new AssertionError(
                "Mapping serialization result is different from source. \n--> Source [" + mappingSource + "]\n--> Result [" + result + "]"
            );
        }
        return true;
    }

    /**
     * Return the document mapper, or {@code null} if no mapping has been put yet
     * or no documents have been indexed in the current index yet (which triggers a dynamic mapping update)
     */
    public DocumentMapper documentMapper() {
        return mapper;
    }

    public long mappingVersion() {
        return mappingVersion;
    }

    /**
     * Returns {@code true} if the given {@code mappingSource} includes a type
     * as a top-level object.
     */
    public static boolean isMappingSourceTyped(String type, Map<String, Object> mapping) {
        return mapping.size() == 1 && mapping.keySet().iterator().next().equals(type);
    }

    /**
     * Resolves a type from a mapping-related request into the type that should be used when
     * merging and updating mappings.
     *
     * If the special `_doc` type is provided, then we replace it with the actual type that is
     * being used in the mappings. This allows typeless APIs such as 'index' or 'put mappings'
     * to work against indices with a custom type name.
     */
    private String resolveDocumentType(String type) {
        if (MapperService.SINGLE_MAPPING_NAME.equals(type)) {
            if (mapper != null) {
                return mapper.type();
            }
        }
        return type;
    }

    /**
     * Given the full name of a field, returns its {@link MappedFieldType}.
     */
    public MappedFieldType fieldType(String fullName) {
        return mappingLookup().fieldTypesLookup().get(fullName);
    }

    /**
     * Exposes a snapshot of the mappings for the current index.
     * If no mappings have been registered for the current index, an empty {@link MappingLookup} instance is returned.
     * An index does not have mappings only if it was created without providing mappings explicitly,
     * and no documents have yet been indexed in it.
     */
    public MappingLookup mappingLookup() {
        DocumentMapper mapper = this.mapper;
        return mapper == null ? MappingLookup.EMPTY : mapper.mappers();
    }

    /**
     * Returns field types that have eager global ordinals.
     */
    public Iterable<MappedFieldType> getEagerGlobalOrdinalsFields() {
        DocumentMapper mapper = this.mapper;
        if (mapper == null) {
            return Collections.emptySet();
        }
        MappingLookup mappingLookup = mapper.mappers();
        return mappingLookup.getMatchingFieldNames("*")
            .stream()
            .map(mappingLookup::getFieldType)
            .filter(MappedFieldType::eagerGlobalOrdinals)
            .toList();
    }

    /**
     * Return the index-time analyzer associated with a particular field
     * @param field                     the field name
     * @param unindexedFieldAnalyzer    a function to return an Analyzer for a field with no
     *                                  directly associated index-time analyzer
     */
    public NamedAnalyzer indexAnalyzer(String field, Function<String, NamedAnalyzer> unindexedFieldAnalyzer) {
        return mappingLookup().indexAnalyzer(field, unindexedFieldAnalyzer);
    }

    /**
     * Determines whether the columnar ID mode is enabled for the index.
     *
     * @return true if columnar ID mode is enabled, either explicitly via the provided ID field mapper
     *         or by default in the index settings; false otherwise.
     */
    public boolean isUseColumnarId() {
        if (this.mapper == null) {
            return indexSettings.isUseColumnarIdByDefault();
        }

        return mappingLookup().isColumnarId();
    }

    @Override
    public void close() throws IOException {
        indexAnalyzers.close();
    }

    /**
     * @return Whether a field is a metadata field
     * Deserialization of SearchHit objects sent from pre 7.8 nodes and GetResults objects sent from pre 7.3 nodes,
     * uses this method to divide fields into meta and document fields.
     * TODO: remove in v 9.0
     * @deprecated  Use an instance method isMetadataField instead
     */
    @Deprecated
    public static boolean isMetadataFieldStatic(String fieldName) {
        if (IndicesModule.getBuiltInMetadataFields().contains(fieldName)) {
            return true;
        }
        // if a node had Size Plugin installed, _size field should also be considered a meta-field
        return fieldName.equals("_size");
    }

    /**
     * @return Whether a field is a metadata field.
     * this method considers all mapper plugins
     */
    public boolean isMetadataField(String field) {
        var mapper = mappingLookup().getMapper(field);
        return mapper instanceof MetadataFieldMapper;
    }

    /**
     * @return If this field is defined as a multifield of another field
     */
    public boolean isMultiField(String field) {
        return mappingLookup().isMultiField(field);
    }

    /**
     * Reload any search analyzers that have reloadable components if resource is {@code null},
     * otherwise only the provided resource is reloaded.
     * @param registry the analysis registry
     * @param resource the name of the reloadable resource or {@code null} if all resources should be reloaded.
     * @param preview {@code false} applies analyzer reloading. {@code true} previews the reloading operation, so analyzers are not reloaded
     *               but the results retrieved. This is useful for understanding analyzers usage in the different indices.
     * @return The names of reloaded resources (or resources that would be reloaded if {@code preview} is true).
     * @throws IOException
     */
    public synchronized List<String> reloadSearchAnalyzers(
        AnalysisRegistry registry,
        @Nullable String resource,
        boolean preview,
        @Nullable ReloadToken reloadToken
    ) throws IOException {
        logger.debug("reloading search analyzers for index [{}]", indexSettings.getIndex().getName());
        // TODO this should bust the cache somehow. Tracked in https://github.com/elastic/elasticsearch/issues/66722
        return indexAnalyzers.reload(registry, indexSettings, resource, preview, reloadToken);
    }

    /**
     * @return Returns all dynamic templates defined in this mapping.
     */
    public DynamicTemplate[] getAllDynamicTemplates() {
        return documentMapper().mapping().getRoot().dynamicTemplates();
    }

    public MapperRegistry getMapperRegistry() {
        return mapperRegistry;
    }

    public Function<Query, BitSetProducer> getBitSetProducer() {
        return bitSetProducer;
    }

    public MapperMetrics getMapperMetrics() {
        return mapperMetrics;
    }

    public IndexMode getIndexMode() {
        return indexMode;
    }
}
