/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.BitSetProducer;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.search.NestedDocuments;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.xcontent.XContentParserConfiguration;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A shard-free {@link SearchExecutionContext} for runtime ES|QL columns. It exposes each column as an indexed text
 * field and provides the analyzer callers need when indexing values for the resulting query.
 *
 * <p>Exact field names outside the exposed columns cause {@link #getMatchingFieldNames} to throw an
 * {@link IllegalArgumentException}. This lets callers reject queries that reference unavailable fields. When the context
 * is created with {@code lenientFields}, such names resolve to an empty set instead, so the referencing clause becomes a
 * match-none query rather than failing; implicit HIGHLIGHT queries borrowed from an upstream WHERE use this. Direct
 * {@link #getFieldType} lookups return {@code null} for unmapped names, as required by the base contract. A context made by
 * {@link #recordingFields} has no fixed fields: it records the names a query resolves instead.
 */
public final class RuntimeSearchExecutionContext extends SearchExecutionContext {

    // QueryStringQueryParser requires a default search analyzer.
    private static final String DEFAULT_ANALYZER_KEY = "default";

    // SearchExecutionContext requires non-null search stats.
    private static final ShardSearchStats SHARD_SEARCH_STATS = new ShardSearchStats(
        new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
    );

    // Reuse these settings because they do not vary between contexts and are expensive to build.
    private static final IndexSettings INDEX_SETTINGS = syntheticIndexSettings();

    private final Map<String, MappedFieldType> fields;
    private final IndexAnalyzers indexAnalyzers;
    private final boolean lenientFields;
    @Nullable
    private final Set<String> recordedFields;

    public static RuntimeSearchExecutionContext create(List<String> fieldNames) {
        return create(fieldNames, Lucene.STANDARD_ANALYZER);
    }

    public static RuntimeSearchExecutionContext create(List<String> fieldNames, NamedAnalyzer searchAnalyzer) {
        return create(fieldNames, searchAnalyzer, false);
    }

    /**
     * Creates a context whose fields are exactly {@code fieldNames}.
     *
     * @param lenientFields when {@code true}, {@link #getMatchingFieldNames} returns an empty set for an exact field
     *                      name outside {@code fieldNames} instead of throwing, so a query referencing such a field
     *                      translates to a match-none clause rather than failing translation. Used for implicit
     *                      HIGHLIGHT queries borrowed from an upstream WHERE, which may legitimately name fields
     *                      HIGHLIGHT does not target.
     */
    public static RuntimeSearchExecutionContext create(List<String> fieldNames, NamedAnalyzer searchAnalyzer, boolean lenientFields) {
        Map<String, NamedAnalyzer> fieldAnalyzers = new LinkedHashMap<>();
        for (String name : fieldNames) {
            fieldAnalyzers.put(name, searchAnalyzer);
        }
        return create(fieldAnalyzers, Map.of(), lenientFields);
    }

    /**
     * Each field's {@link TextSearchInfo} uses its own analyzer. {@code extraAnalyzers} are registered by name
     * ({@code quote_analyzer}, leaf analyzers on fields outside ON). A name already used by a field is ignored.
     *
     * @param lenientFields see {@link #create(List, NamedAnalyzer, boolean)}
     */
    public static RuntimeSearchExecutionContext create(
        Map<String, NamedAnalyzer> fieldAnalyzers,
        Map<String, NamedAnalyzer> extraAnalyzers,
        boolean lenientFields
    ) {
        Map<String, MappedFieldType> fields = new LinkedHashMap<>();
        Map<String, NamedAnalyzer> analyzers = new LinkedHashMap<>();
        fieldAnalyzers.forEach((name, analyzer) -> {
            fields.put(name, textField(name, analyzer));
            analyzers.putIfAbsent(analyzer.name(), analyzer);
        });
        extraAnalyzers.forEach(analyzers::putIfAbsent);
        // QueryStringQueryParser needs a "default" fallback; only add it when no real analyzer claims that name.
        // "default" is a prebuilt analyzer name, so an unconditional put would clobber MATCH(..., {"analyzer": "default"}).
        if (fieldAnalyzers.isEmpty() == false) {
            analyzers.putIfAbsent(DEFAULT_ANALYZER_KEY, fieldAnalyzers.values().iterator().next());
        }
        return new RuntimeSearchExecutionContext(fields, IndexAnalyzers.of(analyzers), lenientFields, null);
    }

    /**
     * Creates a context that has a keyword-analyzed text field of every exact name a query resolves, and adds each name a query
     * resolves to {@code recorded}, field patterns included. A pattern matches no fields, so a query can be read for the fields it
     * names without a mapping.
     */
    public static RuntimeSearchExecutionContext recordingFields(Set<String> recorded) {
        NamedAnalyzer keyword = Lucene.KEYWORD_ANALYZER;
        IndexAnalyzers analyzers = IndexAnalyzers.of(Map.of(keyword.name(), keyword, DEFAULT_ANALYZER_KEY, keyword));
        return new RuntimeSearchExecutionContext(new LinkedHashMap<>(), analyzers, false, recorded);
    }

    private static MappedFieldType textField(String name, NamedAnalyzer analyzer) {
        TextSearchInfo tsi = new TextSearchInfo(TextFieldMapper.Defaults.FIELD_TYPE, null, analyzer, analyzer);
        return new TextFieldMapper.TextFieldType(name, true, false, tsi, false, false, null, Map.of(), false, false);
    }

    private static IndexSettings syntheticIndexSettings() {
        IndexMetadata meta = IndexMetadata.builder("_esql_runtime_")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        return new IndexSettings(meta, Settings.EMPTY);
    }

    private RuntimeSearchExecutionContext(
        Map<String, MappedFieldType> fields,
        IndexAnalyzers indexAnalyzers,
        boolean lenientFields,
        @Nullable Set<String> recordedFields
    ) {
        super(
            0,                              // shardId
            0,                              // shardRequestIndex
            INDEX_SETTINGS,
            null,                           // bitsetFilterCache
            null,                           // indexFieldDataLookup
            null,                           // mapperService
            MappingLookup.EMPTY,            // mappingLookup (field lookup is overridden below)
            null,                           // similarityService
            null,                           // scriptService
            XContentParserConfiguration.EMPTY,
            null,                           // namedWriteableRegistry
            null,                           // client
            null,                           // searcher
            System::currentTimeMillis,      // nowInMillis (date-math only; unreachable for text fields)
            null,                           // clusterAlias
            null,                           // indexNameMatcher
            () -> true,                     // allowExpensiveQueries (asserted non-null)
            null,                           // valuesSourceRegistry
            Map.of(),                       // runtimeMappings
            null,                           // requestSize
            MapperMetrics.NOOP,
            SHARD_SEARCH_STATS
        );
        this.fields = fields;
        this.indexAnalyzers = indexAnalyzers;
        this.lenientFields = lenientFields;
        this.recordedFields = recordedFields;
    }

    @Override
    public MappedFieldType getFieldType(String name) {
        return fieldType(name);
    }

    @Override
    protected MappedFieldType fieldType(String name) {
        if (recordedFields != null && FieldNamesFieldMapper.NAME.equals(name)) {
            // A query string's _exists_ looks for this field before it resolves the field it names
            return FieldNamesFieldMapper.FieldNamesFieldType.get(true);
        }
        return fields.get(name);
    }

    @Override
    public Set<String> getMatchingFieldNames(String pattern) {
        if (recordedFields != null) {
            recordedFields.add(pattern);
            if (Regex.isSimpleMatchPattern(pattern)) {
                return Set.of();
            }
            fields.computeIfAbsent(pattern, name -> textField(name, Lucene.KEYWORD_ANALYZER));
            return Set.of(pattern);
        }
        if (Regex.isSimpleMatchPattern(pattern) == false) {
            if (fields.containsKey(pattern)) {
                return Set.of(pattern);
            }
            if (lenientFields) {
                // An implicit query may name a field HIGHLIGHT does not target. Resolving it to nothing makes the
                // referencing clause a match-none query (QueryStringQueryParser.getFieldQuery -> newUnmappedFieldQuery,
                // KqlAstBuilder -> MatchNoneQueryBuilder) instead of failing translation.
                return Set.of();
            }
            // Exact fields outside this context must fail instead of silently matching nothing.
            throw new IllegalArgumentException("field [" + pattern + "] is not one of the searchable fields " + fields.keySet());
        }
        return fields.keySet().stream().filter(f -> Regex.simpleMatch(pattern, f)).collect(Collectors.toSet());
    }

    /** Avoids the inherited searcher lookup because this context has no searcher. */
    @Override
    public boolean fieldExistsInIndex(String fieldname) {
        return fields.containsKey(fieldname);
    }

    @Override
    public IndexAnalyzers getIndexAnalyzers() {
        return indexAnalyzers;
    }

    // These inherited methods require a mapper service, which this context does not have.
    @Override
    public boolean isMetadataField(String field) {
        return false;
    }

    @Override
    public boolean isMultiField(String field) {
        return false;
    }

    // Make unsupported shard-dependent operations fail with a useful message.
    @Override
    public BitSetProducer bitsetFilter(Query filter) {
        throw shardStateUnavailable("bitsetFilter");
    }

    @Override
    public <IFD extends IndexFieldData<?>> IFD getForField(MappedFieldType fieldType, MappedFieldType.FielddataOperation operation) {
        throw shardStateUnavailable("getForField");
    }

    @Override
    public ParsedDocument parseDocument(SourceToParse source) {
        throw shardStateUnavailable("parseDocument");
    }

    @Override
    public SearchLookup lookup() {
        throw shardStateUnavailable("lookup");
    }

    @Override
    public NestedDocuments getNestedDocuments() {
        throw shardStateUnavailable("getNestedDocuments");
    }

    @Override
    public MappedFieldType buildAnonymousFieldType(String type) {
        throw shardStateUnavailable("buildAnonymousFieldType");
    }

    private static UnsupportedOperationException shardStateUnavailable(String method) {
        return new UnsupportedOperationException(
            "["
                + method
                + "] needs shard state that "
                + RuntimeSearchExecutionContext.class.getSimpleName()
                + " does not have, see its javadoc"
        );
    }
}
