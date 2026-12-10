/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.fieldcaps;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.Numbers;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.ObjectMapper;
import org.elasticsearch.index.mapper.RuntimeField;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.FieldPredicate;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.tasks.CancellableTask;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

/**
 * Loads the mappings for an index and computes all {@link IndexFieldCapabilities}. This
 * helper class performs the core shard operation for the field capabilities action.
 */
class FieldCapabilitiesFetcher {
    private final IndicesService indicesService;
    private final boolean includeEmptyFields;
    private final boolean includeTimeSeriesStats;
    private final boolean keepNestedRuntimeFields;
    private final Map<String, Map<String, IndexFieldCapabilities>> indexMappingHashToResponses = new HashMap<>();
    private static final boolean enableFieldHasValue = Booleans.parseBoolean(
        System.getProperty("es.field_caps_empty_fields_filter", Boolean.TRUE.toString())
    );

    /**
     * @param keepNestedRuntimeFields whether the {@code -nested} filter keeps a runtime field named under a nested object, which
     *                                holds only when every node of the cluster reads such a field as a field of the parent
     *                                documents
     */
    FieldCapabilitiesFetcher(
        IndicesService indicesService,
        boolean includeEmptyFields,
        boolean includeTimeSeriesStats,
        boolean keepNestedRuntimeFields
    ) {
        this.indicesService = indicesService;
        this.includeEmptyFields = includeEmptyFields;
        this.includeTimeSeriesStats = includeTimeSeriesStats;
        this.keepNestedRuntimeFields = keepNestedRuntimeFields;
    }

    FieldCapabilitiesIndexResponse fetch(
        CancellableTask task,
        ShardId shardId,
        Predicate<String> fieldNameFilter,
        String[] filters,
        String[] fieldTypes,
        QueryBuilder indexFilter,
        long nowInMillis,
        Map<String, Object> runtimeFields
    ) throws IOException {
        final IndexService indexService = indicesService.indexServiceSafe(shardId.getIndex());
        final IndexShard indexShard = indexService.getShard(shardId.getId());
        final Engine.Searcher searcher;
        if (alwaysMatches(indexFilter) && includeTimeSeriesStats == false) {
            // no need to open a searcher if we aren't filtering, but make sure we are reading from an up-to-dated shard
            indexShard.readAllowed();
            searcher = null;
        } else {
            searcher = indexShard.acquireSearcher(Engine.CAN_MATCH_SEARCH_SOURCE);
        }
        try (searcher) {
            return doFetch(
                task,
                shardId,
                fieldNameFilter,
                filters,
                fieldTypes,
                indexFilter,
                nowInMillis,
                runtimeFields,
                indexService,
                searcher
            );
        }
    }

    private FieldCapabilitiesIndexResponse doFetch(
        CancellableTask task,
        ShardId shardId,
        Predicate<String> fieldNameFilter,
        String[] filters,
        String[] fieldTypes,
        QueryBuilder indexFilter,
        long nowInMillis,
        Map<String, Object> runtimeFields,
        IndexService indexService,
        @Nullable Engine.Searcher searcher
    ) throws IOException {
        final IndexMetadata indexMetadata = indexService.getMetadata();
        final long settingsVersion = indexMetadata.getSettingsVersion();
        final long mappingVersion = Math.min(indexMetadata.getMappingVersion(), indexService.mapperService().mappingVersion());
        final SearchExecutionContext searchExecutionContext = indexService.newSearchExecutionContext(
            shardId.id(),
            0,
            searcher,
            () -> nowInMillis,
            null,
            runtimeFields,
            null,
            null
        );
        var indexMode = searchExecutionContext.getIndexSettings().getMode();
        final int numberOfShards = searchExecutionContext.getIndexSettings().getNumberOfShards();
        final int createdVersion = searchExecutionContext.getIndexSettings().getIndexVersionCreated().id();
        if (searcher != null
            && alwaysMatches(indexFilter) == false
            && canMatchShard(shardId, indexFilter, nowInMillis, searchExecutionContext, requestBreaker()) == false) {
            return new FieldCapabilitiesIndexResponse(
                shardId.getIndexName(),
                null,
                Collections.emptyMap(),
                false,
                indexMode,
                numberOfShards,
                createdVersion,
                settingsVersion,
                mappingVersion,
                null
            );
        }

        final MappingMetadata mapping = indexMetadata.mapping();
        String indexMappingHash;
        if (includeEmptyFields || enableFieldHasValue == false) {
            indexMappingHash = mapping != null
                ? mappingDedupHash(mapping, indexMode, searchExecutionContext, keepNestedRuntimeFields)
                : null;
        } else {
            // even if the mapping is the same if we return only fields with values we need
            // to make sure that we consider all the shard-mappings pair, that is why we
            // calculate a different hash for this particular case.
            final String shardUuid = indexService.getShard(shardId.getId()).getShardUuid();
            indexMappingHash = mapping == null ? shardUuid : shardUuid + mapping.getSha256();
        }
        FieldPredicate fieldPredicate = indicesService.getFieldFilter().apply(shardId.getIndexName());
        if (indexMappingHash != null) {
            indexMappingHash = fieldPredicate.modifyHash(indexMappingHash);
            final Map<String, IndexFieldCapabilities> existing = indexMappingHashToResponses.get(indexMappingHash);
            if (existing != null) {
                return new FieldCapabilitiesIndexResponse(
                    shardId.getIndexName(),
                    indexMappingHash,
                    existing,
                    true,
                    indexMode,
                    numberOfShards,
                    createdVersion,
                    settingsVersion,
                    mappingVersion,
                    timeSeriesStats(searcher, searchExecutionContext, indexFilter, nowInMillis, numberOfShards)
                );
            }
        }
        task.ensureNotCancelled();
        final Map<String, IndexFieldCapabilities> responseMap = retrieveFieldCaps(
            searchExecutionContext,
            fieldNameFilter,
            filters,
            fieldTypes,
            fieldPredicate,
            indicesService.getShardOrNull(shardId),
            includeEmptyFields,
            keepNestedRuntimeFields
        );
        if (indexMappingHash != null) {
            indexMappingHashToResponses.put(indexMappingHash, responseMap);
        }
        return new FieldCapabilitiesIndexResponse(
            shardId.getIndexName(),
            indexMappingHash,
            responseMap,
            true,
            indexMode,
            numberOfShards,
            createdVersion,
            settingsVersion,
            mappingVersion,
            timeSeriesStats(searcher, searchExecutionContext, indexFilter, nowInMillis, numberOfShards)
        );
    }

    private TimeSeriesStats timeSeriesStats(
        Engine.Searcher searcher,
        SearchExecutionContext context,
        QueryBuilder indexFilter,
        long nowInMillis,
        int numberOfShards
    ) throws IOException {
        if (searcher == null || includeTimeSeriesStats == false) {
            return null;
        }
        if (context.getFieldType(DataStream.TIMESTAMP_FIELD_NAME) instanceof DateFieldMapper.DateFieldType timestamp) {
            final long[] bounds = TimeSeriesStats.timestampBounds(indexFilter, timestamp, nowInMillis);
            return TimeSeriesStats.ofShard(searcher.getIndexReader(), timestamp.resolution(), numberOfShards, bounds[0], bounds[1]);
        }
        return null;
    }

    static Map<String, IndexFieldCapabilities> retrieveFieldCaps(
        SearchExecutionContext context,
        Predicate<String> fieldNameFilter,
        String[] filters,
        String[] types,
        FieldPredicate fieldPredicate,
        IndexShard indexShard,
        boolean includeEmptyFields,
        boolean keepNestedRuntimeFields
    ) {
        boolean includeParentObjects = checkIncludeParents(filters);
        boolean includeDimensions = checkIncludeDimensions(filters);
        boolean excludeNested = Arrays.asList(filters).contains("-nested");

        Predicate<MappedFieldType> filter = buildFilter(filters, types, context, keepNestedRuntimeFields);
        boolean isTimeSeriesIndex = context.getIndexSettings().getTimestampBounds() != null;
        Set<String> inferenceFieldNames = context.getMappingLookup().inferenceFields().keySet();
        Set<String> configuredAnalyzerNames = configuredAnalyzerNames(context);
        var fieldInfos = indexShard.getFieldInfos();
        includeEmptyFields = includeEmptyFields || enableFieldHasValue == false;
        Map<String, IndexFieldCapabilities> responseMap = new HashMap<>();
        Map<String, ObjectMapper> objectMappers = context.getMappingLookup().objectMappers();
        for (Map.Entry<String, MappedFieldType> entry : context.getAllFields()) {
            final String field = entry.getKey();
            MappedFieldType ft = entry.getValue();
            if (fieldNameFilter.test(field) == false && ((includeDimensions && ft.isDimension()) == false)) {
                continue;
            }
            if ((includeEmptyFields || ft.fieldHasValue(fieldInfos))
                && (fieldPredicate.test(ft.name()) || context.isMetadataField(ft.name()))
                && (filter == null || filter.test(ft))) {
                NamedAnalyzer analyzer = TextFieldMapper.CONTENT_TYPE.equals(ft.familyTypeName())
                    ? context.getMappingLookup().indexAnalyzer(ft.name(), unused -> null)
                    : null;
                // The coordinator rebuilds analyzers by name, which fails for a name bound under index.analysis, even one
                // like english, and for an analyzer a mapper hard-codes under a registered name, as pattern_text does.
                // Compare the wrapped analyzers since a mapping position_increment_gap re-wraps the bound one.
                NamedAnalyzer bound = analyzer == null ? null : context.getIndexAnalyzers().get(analyzer.name());
                boolean boundByIndex = bound != null && bound.analyzer() == analyzer.analyzer();
                boolean indexLocalAnalyzer = boundByIndex && configuredAnalyzerNames.contains(analyzer.name());
                NamedAnalyzer reported = boundByIndex && indexLocalAnalyzer == false ? analyzer : null;
                IndexFieldCapabilities fieldCap = new IndexFieldCapabilities(
                    field,
                    ft.familyTypeName(),
                    context.isMetadataField(field),
                    ft.isSearchable(),
                    ft.isAggregatable(context.idFieldDataEnabled()),
                    inferenceFieldNames.contains(field),
                    isTimeSeriesIndex ? ft.isDimension() : false,
                    isTimeSeriesIndex ? ft.getMetricType() : null,
                    // Look up by the field caps key rather than ft.name(): a passthrough alias (e.g. host.name) shares the
                    // field type of its target and must not be flagged, and neither must an explicit alias field.
                    context.getMappingLookup().isPassthrough(field),
                    ft.meta(),
                    reported == null ? null : reported.name(),
                    reported == null ? TextFieldMapper.Defaults.POSITION_INCREMENT_GAP : reported.getPositionIncrementGap(ft.name()),
                    indexLocalAnalyzer,
                    ft.isStaticallySingleValued(),
                    context.isRuntimeField(field, ft)
                );
                responseMap.put(field, fieldCap);
            } else {
                continue;
            }

            // Check the ancestor of the field to find nested and object fields.
            // Runtime fields are excluded since they can override any path.
            // TODO find a way to do this that does not require an instanceof check
            if (ft instanceof RuntimeField == false && includeParentObjects) {
                int dotIndex = ft.name().lastIndexOf('.');
                while (dotIndex > -1) {
                    String parentField = ft.name().substring(0, dotIndex);
                    if (responseMap.containsKey(parentField)) {
                        // we added this path on another field already
                        break;
                    }
                    // checks if the parent field contains sub-fields
                    if (context.getFieldType(parentField) == null && isUnderSubobjectsFalseMapper(parentField, objectMappers) == false) {
                        // no field type and not under a subobjects:false context, it must be an object field
                        String type = context.nestedLookup().getNestedMappers().get(parentField) != null ? "nested" : "object";
                        if (excludeNested && ("nested".equals(type) || context.nestedLookup().getNestedParent(parentField) != null)) {
                            dotIndex = parentField.lastIndexOf('.');
                            continue;
                        }
                        // A synthesized object may have no backing ObjectMapper, e.g. for a dotted leaf under a root-level
                        // subobjects:false mapping. It is reported as a plain object nonetheless, so it must carry the
                        // same passthrough status as one, unless prefix properties identify it as an auto-flattened
                        // passthrough object in a strict columnar index.
                        Boolean isPassthrough = context.getMappingLookup().isPassthrough(parentField);
                        if (isPassthrough == null && "object".equals(type)) {
                            isPassthrough = false;
                        }
                        IndexFieldCapabilities fieldCap = new IndexFieldCapabilities(
                            parentField,
                            type,
                            false,
                            false,
                            false,
                            false,
                            false,
                            null,
                            isPassthrough,
                            Map.of(),
                            null,
                            TextFieldMapper.Defaults.POSITION_INCREMENT_GAP,
                            false,
                            false,
                            false
                        );
                        responseMap.put(parentField, fieldCap);
                    }
                    dotIndex = parentField.lastIndexOf('.');
                }
            }
        }
        return responseMap;
    }

    /** Names under {@code index.analysis.analyzer}. */
    private static Set<String> configuredAnalyzerNames(SearchExecutionContext context) {
        return context.getIndexSettings().getSettings().getGroups(AnalysisRegistry.INDEX_ANALYSIS_ANALYZER).keySet();
    }

    /**
     * Ends every dedup hash so that it never equals one from a node before {@link FieldCapabilities#FIELD_CAPS_RUNTIME_FIELD}: the
     * coordinator shares caps across equal hashes, and such a node never reports {@link IndexFieldCapabilities#isRuntimeField}.
     */
    private static final String RUNTIME_FIELD_FLAG_HASH_SUFFIX = "+runtime-field";

    /**
     * Ends the dedup hash of a response that keeps runtime fields named under nested objects, so the coordinator does not share it
     * with the response of a cluster that leaves them out, see {@link FieldCapabilities#nestedRuntimeFieldsVisible}.
     */
    static final String NESTED_RUNTIME_FIELDS_HASH_SUFFIX = "+nested-runtime-fields";

    /**
     * Whether the node that built the response with this {@link #mappingDedupHash} kept runtime fields named under nested objects,
     * which it decides from its own cluster state.
     */
    static boolean keepsNestedRuntimeFields(String indexMappingHash) {
        return indexMappingHash.endsWith(NESTED_RUNTIME_FIELDS_HASH_SUFFIX);
    }

    /**
     * Indices with the same key share one response. Besides the mapping, the key includes the settings that change the response
     * without changing the mapping: {@code index.analysis} and {@code index.mapping.doc_values.multi_value}.
     */
    static String mappingDedupHash(
        MappingMetadata mapping,
        IndexMode indexMode,
        SearchExecutionContext context,
        boolean keepNestedRuntimeFields
    ) {
        return mapping.getSha256() + indexMode + analyzerNamesDigest(configuredAnalyzerNames(context))
            + FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.get(context.getIndexSettings().getSettings()) + RUNTIME_FIELD_FLAG_HASH_SUFFIX
            + (keepNestedRuntimeFields ? NESTED_RUNTIME_FIELDS_HASH_SUFFIX : "");
    }

    /**
     * Fixed-size digest of the configured analyzer names for the dedup hash. Names are sorted and length-prefixed so
     * distinct sets never collide. The digest is non-empty even with no configured analyzers, so the hash never equals
     * one from a node before {@link FieldCapabilities#FIELD_CAPS_INDEX_ANALYZER}: the coordinator shares caps across
     * equal hashes, and an older node's index may withhold a name that this node reports.
     */
    static String analyzerNamesDigest(Set<String> names) {
        MessageDigest digest = MessageDigests.sha256();
        for (String name : new TreeSet<>(names)) {
            byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
            digest.update(Numbers.intToBytes(bytes.length));
            digest.update(bytes);
        }
        return MessageDigests.toHexString(digest.digest());
    }

    private static boolean checkIncludeParents(String[] filters) {
        for (String filter : filters) {
            if ("-parent".equals(filter)) {
                return false;
            }
        }
        return true;
    }

    private static boolean checkIncludeDimensions(String[] filters) {
        for (String filter : filters) {
            if ("+dimension".equals(filter)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true if the given field path falls under an object mapper with {@code subobjects: false}.
     * In that case, dot-separated segments in the field name are literal parts of the name (not object hierarchy),
     * so intermediate segments should not be synthesized as implicit object fields.
     */
    private static boolean isUnderSubobjectsFalseMapper(String fieldPath, Map<String, ObjectMapper> objectMappers) {
        int dotIndex = fieldPath.lastIndexOf('.');
        while (dotIndex > -1) {
            String ancestor = fieldPath.substring(0, dotIndex);
            ObjectMapper ancestorMapper = objectMappers.get(ancestor);
            if (ancestorMapper != null) {
                return ancestorMapper.subobjects() == ObjectMapper.Subobjects.DISABLED;
            }
            dotIndex = ancestor.lastIndexOf('.');
        }
        return false;
    }

    private CircuitBreaker requestBreaker() {
        return indicesService.getCircuitBreakerService().getBreaker(CircuitBreaker.REQUEST);
    }

    private static boolean canMatchShard(
        ShardId shardId,
        QueryBuilder indexFilter,
        long nowInMillis,
        SearchExecutionContext searchExecutionContext,
        CircuitBreaker breaker
    ) {
        assert alwaysMatches(indexFilter) == false : "should not be called for always matching [" + indexFilter + "]";
        assert nowInMillis != 0L;
        ShardSearchRequest searchRequest = new ShardSearchRequest(
            shardId,
            nowInMillis,
            AliasFilter.EMPTY,
            null,
            SplitShardCountSummary.IRRELEVANT
        );
        searchRequest.source(new SearchSourceBuilder().query(indexFilter));
        // With a breaker, the source of a wrapper query in the filter is checked against it while the rewrite parses it.
        SearchExecutionContext context = new SearchExecutionContext(searchExecutionContext, breaker);
        try {
            return SearchService.queryStillMatchesAfterRewrite(searchRequest, context);
        } catch (Exception e) {
            // treat as if shard is still a potential match
            return true;
        } finally {
            context.releaseQueryConstructionMemory();
        }
    }

    private static boolean alwaysMatches(QueryBuilder indexFilter) {
        return indexFilter == null || indexFilter instanceof MatchAllQueryBuilder;
    }

    private static Predicate<MappedFieldType> buildFilter(
        String[] filters,
        String[] fieldTypes,
        SearchExecutionContext context,
        boolean keepNestedRuntimeFields
    ) {
        // security filters don't exclude metadata fields
        Predicate<MappedFieldType> fcf = null;
        if (fieldTypes.length > 0) {
            Set<String> acceptedTypes = Set.of(fieldTypes);
            fcf = ft -> acceptedTypes.contains(ft.familyTypeName());
        }

        // Exclude internal ".inference" subfields of semantic_text fields from the field capabilities response
        Collection<InferenceFieldMetadata> inferenceFields = context.getMappingLookup().inferenceFields().values();
        for (InferenceFieldMetadata inferenceField : inferenceFields) {
            Predicate<MappedFieldType> next = ft -> ft.name().startsWith(inferenceField.getName() + ".inference") == false;
            fcf = fcf == null ? next : fcf.and(next);
        }

        for (String filter : filters) {
            // These "filters" are handled differently, in that they are not ANDed with the field name pattern
            if ("parent".equals(filter) || "-parent".equals(filter) || "+dimension".equals(filter)) {
                continue;
            }
            Predicate<MappedFieldType> next = switch (filter) {
                case "+metadata" -> ft -> context.isMetadataField(ft.name());
                case "-metadata" -> ft -> context.isMetadataField(ft.name()) == false;
                case "-nested" -> ft -> (keepNestedRuntimeFields && context.isRuntimeField(ft.name(), ft))
                    || context.nestedLookup().getNestedParent(ft.name()) == null;
                case "-multifield" -> ft -> context.isMultiField(ft.name()) == false;
                default -> throw new IllegalArgumentException("Unknown field caps filter [" + filter + "]");
            };
            fcf = fcf == null ? next : fcf.and(next);
        }
        return fcf;
    }

}
