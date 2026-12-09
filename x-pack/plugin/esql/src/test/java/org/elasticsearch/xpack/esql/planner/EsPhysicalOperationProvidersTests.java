/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterNumericDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.cache.bitset.BitsetFilterCache;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoaderStoredFieldsFromLeafLoader;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper.IgnoredSourceFormat;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.IntsBlockLoader;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.flattened.KeyedFlattenedDocValuesBlockLoader;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextHelper;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.search.vectors.ExactKnnQueryBuilder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.TemporalityAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.SemanticChunksRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsPattern;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.hamcrest.Matcher;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;

import static java.util.Collections.emptyMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class EsPhysicalOperationProvidersTests extends MapperServiceTestCase {

    public void testNullsFilteredFieldInfos() {
        record TestCase(QueryBuilder query, List<String> nullsFilteredFields) {

        }
        List<TestCase> testCases = List.of(
            new TestCase(new MatchAllQueryBuilder(), List.of()),
            new TestCase(null, List.of()),
            new TestCase(new ExistsQueryBuilder("f1"), List.of("f1")),
            new TestCase(new ExistsQueryBuilder("f2"), List.of("f2")),
            new TestCase(
                new BoolQueryBuilder().should(new ExistsQueryBuilder("f1")).should(new ExistsQueryBuilder("f2")).minimumShouldMatch(1),
                List.of()
            ),
            new TestCase(
                new BoolQueryBuilder().should(new ExistsQueryBuilder("f1")).should(new ExistsQueryBuilder("f2")).minimumShouldMatch(2),
                List.of()
            ),
            new TestCase(new BoolQueryBuilder().filter(new ExistsQueryBuilder("f1")), List.of("f1")),
            new TestCase(new BoolQueryBuilder().filter(new ExistsQueryBuilder("f1")), List.of("f1")),
            new TestCase(new BoolQueryBuilder().filter(new ExistsQueryBuilder("f1")).should(new RangeQueryBuilder("f2")), List.of("f1")),
            new TestCase(new BoolQueryBuilder().filter(new ExistsQueryBuilder("f2")).mustNot(new RangeQueryBuilder("f1")), List.of("f2")),
            new TestCase(new TermQueryBuilder("f3", "v3"), List.of("f3")),
            new TestCase(new BoolQueryBuilder().filter(new ExistsQueryBuilder("f1")).must(new TermQueryBuilder("f1", "v1")), List.of("f1"))
        );
        EsPhysicalOperationProviders provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(
                new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, createMockContext(), AliasFilter.EMPTY)
            ),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        for (TestCase testCase : testCases) {
            EsQueryExec queryExec = new EsQueryExec(
                Source.EMPTY,
                "test",
                IndexMode.STANDARD,
                List.of(),
                null,
                null,
                10,
                List.of(new EsQueryExec.QueryBuilderAndTags(testCase.query, List.of()))
            );
            FieldExtractExec fieldExtractExec = new FieldExtractExec(
                Source.EMPTY,
                queryExec,
                List.of(
                    new FieldAttribute(
                        Source.EMPTY,
                        "f1",
                        new EsField("f1", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    ),
                    new FieldAttribute(
                        Source.EMPTY,
                        "f2",
                        new EsField("f2", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    ),
                    new FieldAttribute(
                        Source.EMPTY,
                        "f3",
                        new EsField("f3", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    ),
                    new FieldAttribute(
                        Source.EMPTY,
                        "f4",
                        new EsField("f4", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    )
                ),
                MappedFieldType.FieldExtractPreference.NONE
            );
            var fieldInfos = provider.extractFields(fieldExtractExec);
            for (var field : fieldInfos) {
                assertThat(
                    "query: " + testCase.query + ", field: " + field.name(),
                    field.nullsFiltered(),
                    equalTo(testCase.nullsFilteredFields.contains(field.name()))
                );
            }
        }
    }

    /**
     * An {@link EsQueryExec} with several query slices (as produced by {@code ROUND_TO} pushdown) emits the documents of all of
     * them, so a field is only dense when it is dense in every slice.
     */
    public void testNullsFilteredFieldsAfterSourceQueriesIntersectsSlices() {
        QueryBuilder existsF1 = new ExistsQueryBuilder("f1");
        QueryBuilder existsF1AndF2 = new BoolQueryBuilder().filter(new ExistsQueryBuilder("f1")).filter(new ExistsQueryBuilder("f2"));
        QueryBuilder noF1 = new BoolQueryBuilder().mustNot(new ExistsQueryBuilder("f1"));

        // A single slice keeps its dense fields.
        assertThat(slices(existsF1), equalTo(Set.of("f1")));
        assertThat(slices(existsF1AndF2), equalTo(Set.of("f1", "f2")));
        // Slices that agree keep the field.
        assertThat(slices(existsF1, existsF1AndF2), equalTo(Set.of("f1")));
        // The shape of the single-point ROUND_TO pushdown: documents with a value, plus the documents without one.
        assertThat(slices(existsF1, noF1), equalTo(Set.of()));
        assertThat(slices(noF1, existsF1), equalTo(Set.of()));
        // Only the field that is dense in every slice survives.
        assertThat(slices(existsF1AndF2, new BoolQueryBuilder().filter(new ExistsQueryBuilder("f2"))), equalTo(Set.of("f2")));
        // A slice without a query matches every document.
        assertThat(slices(existsF1, null), equalTo(Set.of()));
        assertThat(slices((QueryBuilder) null), equalTo(Set.of()));
        assertThat(EsPhysicalOperationProviders.nullsFilteredFieldsAfterSourceQueries(List.of()), equalTo(Set.of()));
    }

    private static Set<String> slices(QueryBuilder... queries) {
        List<EsQueryExec.QueryBuilderAndTags> slices = new ArrayList<>();
        for (QueryBuilder query : queries) {
            slices.add(new EsQueryExec.QueryBuilderAndTags(query, List.of()));
        }
        return EsPhysicalOperationProviders.nullsFilteredFieldsAfterSourceQueries(slices);
    }

    /**
     * Regression test for the node crash {@code nullsFiltered is true, but doc [N] has no value}: {@code ROUND_TO} pushdown
     * splits the source query into {@code exists(f)} (tagged with the rounding point) and {@code must_not(exists(f))} (tagged
     * {@code null}). Loading {@code f} must not be told that nulls are filtered, because the second slice matches only documents
     * without a value for {@code f}.
     */
    public void testRoundToQuerySlicesDoNotFilterNulls() {
        EsPhysicalOperationProviders provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(
                new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, createMockContext(), AliasFilter.EMPTY)
            ),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        List<EsQueryExec.QueryBuilderAndTags> roundToSlices = List.of(
            new EsQueryExec.QueryBuilderAndTags(new ExistsQueryBuilder("f1"), List.of(0.5)),
            new EsQueryExec.QueryBuilderAndTags(
                new BoolQueryBuilder().mustNot(new ExistsQueryBuilder("f1")),
                Collections.singletonList(null)
            )
        );
        EsQueryExec queryExec = new EsQueryExec(Source.EMPTY, "test", IndexMode.STANDARD, List.of(), null, null, 10, roundToSlices);
        FieldExtractExec fieldExtractExec = new FieldExtractExec(
            Source.EMPTY,
            queryExec,
            List.of(
                new FieldAttribute(Source.EMPTY, "f1", new EsField("f1", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            ),
            MappedFieldType.FieldExtractPreference.NONE
        );
        var fieldInfos = provider.extractFields(fieldExtractExec);
        assertThat(fieldInfos.size(), equalTo(1));
        assertThat("f1 has documents without a value in the null slice", fieldInfos.get(0).nullsFiltered(), equalTo(false));
    }

    /**
     * When unmapped_fields="load" and the unmapped field is a keyed subfield of a flattened field,
     * the shard context should resolve it from the mapping and use the keyed flattened block loader
     * instead of falling back to source.
     */
    public void testUnmappedFlattenedSubfieldUsesKeyedBlockLoader() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("resource")
                        .startObject("properties")
                        .startObject("attributes")
                        .field("type", "flattened")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        // The plan reads resource.attributes.host.name as a field some shards may not map, and this shard resolves it
        var unmappedCtx = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            new EsqlSearchExecutionContext(searchExecutionContext, QueryWarnings.EMIT, Set.of("resource.attributes.host.name")),
            AliasFilter.EMPTY
        );

        MappedFieldType fieldType = unmappedCtx.fieldType("resource.attributes.host.name");
        assertThat(
            "Unmapped flattened subfield should resolve to KeyedFlattenedFieldType from shard mapping",
            fieldType,
            instanceOf(FlattenedFieldMapper.KeyedFlattenedFieldType.class)
        );

        BlockLoader blockLoader = unmappedCtx.blockLoader(
            "resource.attributes.host.name",
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            null,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
        assertThat(
            "Block loader for unmapped flattened subfield should be KeyedFlattenedDocValuesBlockLoader",
            blockLoader,
            instanceOf(KeyedFlattenedDocValuesBlockLoader.class)
        );
    }

    /**
     * {@code IndexResolver} applies {@code -nested} on the field-caps request, so the
     * coordinator never plans nested subfields. The shard must return constant nulls rather
     * than the nested field's
     * real doc-values loader, or a cross-index type skew crashes
     * {@code ValuesSourceReaderOperator.sanityCheckBlock} (see #154011).
     * If ES|QL later supports nested fields, these expectations will need updating.
     */
    public void testNestedSubfieldBlockLoaderReturnsNull() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("item")
                        .field("type", "nested")
                        .startObject("properties")
                        .startObject("value")
                        .field("type", "integer")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        BlockLoader blockLoader = blockLoader(searchExecutionContext, "item.value");
        assertThat(
            "Nested subfields must not be extracted; field caps hides them from the coordinator",
            blockLoader,
            equalTo(ConstantNull.INSTANCE)
        );
    }

    /**
     * {@code include_in_root} copies nested values onto the root Lucene document, but
     * {@code IndexResolver} still applies {@code -nested}. Extraction must stay null to match planning.
     */
    public void testNestedSubfieldWithIncludeInRootBlockLoaderReturnsNull() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("item")
                        .field("type", "nested")
                        .field("include_in_root", true)
                        .startObject("properties")
                        .startObject("value")
                        .field("type", "integer")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        assertThat(blockLoader(searchExecutionContext, "item.value"), equalTo(ConstantNull.INSTANCE));
    }

    /**
     * Intermediate object mappers under a nested parent must still be treated as nested
     * ({@code NestedLookup.getNestedParent} walks past them).
     */
    public void testDeepNestedSubfieldBlockLoaderReturnsNull() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("a")
                        .field("type", "nested")
                        .startObject("properties")
                        .startObject("b")
                        .startObject("properties")
                        .startObject("c")
                        .field("type", "integer")
                        .endObject()
                        .endObject()
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        assertThat(blockLoader(searchExecutionContext, "a.b.c"), equalTo(ConstantNull.INSTANCE));
    }

    public void testObjectSubfieldBlockLoaderIsNotNull() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("item")
                        .startObject("properties")
                        .startObject("value")
                        .field("type", "integer")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        BlockLoader blockLoader = blockLoader(searchExecutionContext, "item.value");
        assertThat(blockLoader, instanceOf(IntsBlockLoader.class));
    }

    /**
     * COUNT-only is rewritten to {@code EsStatsQueryExec} and uses {@code querySupplierForField}.
     * Nested subfields are mapped, so {@code isMappedField} alone would still run EXISTS; with
     * {@code include_in_root} that matches parent docs and inflates COUNT.
     */
    public void testQuerySupplierForFieldSkipsNestedSubfield() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("item")
                        .field("type", "nested")
                        .field("include_in_root", true)
                        .startObject("properties")
                        .startObject("value")
                        .field("type", "long")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            searchExecutionContext,
            AliasFilter.EMPTY
        );
        assertTrue("nested subfield is mapped; isMappedField alone would not skip the shard", shardContext.isMappedField("item.value"));
        var provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        org.elasticsearch.compute.lucene.ShardContext luceneShard = Mockito.mock(org.elasticsearch.compute.lucene.ShardContext.class);
        Mockito.when(luceneShard.index()).thenReturn(0);
        assertThat(
            "COUNT pushdown must not run EXISTS on nested subfields",
            provider.querySupplierForField(new ExistsQueryBuilder("item.value"), "item.value").apply(luceneShard),
            equalTo(List.of())
        );
    }

    public void testEvaluatorQueryMakesOnlyKnnExact() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("chunks")
                        .field("type", "nested")
                        .startObject("properties")
                        .startObject("embeddings")
                        .field("type", "dense_vector")
                        .field("dims", 3)
                        .endObject()
                        .startObject("text")
                        .field("type", "text")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            searchExecutionContext,
            AliasFilter.EMPTY
        );
        float[] vector = { 1f, 2f, 3f };
        QueryBuilder knn = new NestedQueryBuilder(
            "chunks",
            new KnnVectorQueryBuilder("chunks.embeddings", vector, null, null, null, null, null),
            ScoreMode.Max
        );
        QueryBuilder exactKnn = new NestedQueryBuilder(
            "chunks",
            new ExactKnnQueryBuilder(VectorData.fromFloats(vector), "chunks.embeddings", null),
            ScoreMode.Max
        );
        assertThat(shardContext.toEvaluatorQuery(knn), equalTo(shardContext.toQuery(exactKnn)));
        assertThat(shardContext.toEvaluatorQuery(knn), not(equalTo(shardContext.toQuery(knn))));

        QueryBuilder match = new NestedQueryBuilder("chunks", new MatchQueryBuilder("chunks.text", "violins"), ScoreMode.Max);
        assertThat(shardContext.toEvaluatorQuery(match), equalTo(shardContext.toQuery(match)));
    }

    /** A mapped nested subfield stays null under {@code unmapped_fields=load}. */
    public void testMappedNestedSubfieldStaysNullUnderUnmappedFieldContext() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                mapping(
                    b -> b.startObject("item")
                        .field("type", "nested")
                        .startObject("properties")
                        .startObject("value")
                        .field("type", "integer")
                        .endObject()
                        .endObject()
                        .endObject()
                )
            ),
            null
        );
        // The plan reads item.value as a field some shards may not map, and this shard resolves it
        var unmappedCtx = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            new EsqlSearchExecutionContext(searchExecutionContext, QueryWarnings.EMIT, Set.of("item.value")),
            AliasFilter.EMPTY
        );
        BlockLoader blockLoader = unmappedCtx.blockLoader(
            "item.value",
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            null,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
        assertThat(blockLoader, equalTo(ConstantNull.INSTANCE));
    }

    /**
     * A leaf that is not declared anywhere in the mapping behaves like any other unmapped field even when its parent is
     * a nested object: the shard loads it from {@code _source}.
     */
    public void testUnmappedLeafUnderNestedParentLoadsFromSource() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(mapping(b -> b.startObject("item").field("type", "nested").endObject())),
            null
        );
        // The plan reads item.extra as a field some shards may not map, and this shard resolves it
        var unmappedCtx = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            new EsqlSearchExecutionContext(searchExecutionContext, QueryWarnings.EMIT, Set.of("item.extra")),
            AliasFilter.EMPTY
        );
        BlockLoader blockLoader = unmappedCtx.blockLoader(
            "item.extra",
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            null,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
        assertThat(blockLoader, hasToString("UnmappedFields.Named[item.extra]"));
    }

    /**
     * A field genuinely unmapped on the shard under {@code unmapped_fields="load"} loads from {@code _source} via the loader
     * the mapping hands out for unmapped fields, whose stored-field spec must request only that field's own source paths.
     */
    public void testUnmappedKeywordBlockLoaderRequestsOnlyItsOwnSourcePath() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(mapping(b -> b.startObject("mapped_kw").field("type", "keyword").endObject())),
            null
        );
        // The plan reads unmapped_kw as a field some shards may not map, and this shard resolves it
        var unmappedCtx = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            new EsqlSearchExecutionContext(searchExecutionContext, QueryWarnings.EMIT, Set.of("unmapped_kw")),
            AliasFilter.EMPTY
        );

        BlockLoader blockLoader = unmappedCtx.blockLoader(
            "unmapped_kw",
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            null,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
        assertThat(blockLoader, hasToString("UnmappedFields.Named[unmapped_kw]"));
        assertThat(
            "unmapped keyword loader must filter _source to its own path rather than request the whole document",
            blockLoader.rowStrideStoredFieldSpec(),
            equalTo(StoredFieldsSpec.withSourcePaths(IgnoredSourceFormat.NO_IGNORED_SOURCE, Set.of("unmapped_kw")))
        );
    }

    /**
     * The fields that may be unmapped and the {@code _unmapped_fields} column of one extraction read a document once
     * between them, and each gets its own values.
     */
    public void testUnmappedFieldsOfOneExtractionShareOneWalk() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(mapping(b -> b.startObject("mapped_kw").field("type", "keyword").endObject())),
            null
        );
        // The plan reads first and second.leaf as fields some shards may not map, and this shard reads them from _source
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            new EsqlSearchExecutionContext(searchExecutionContext, QueryWarnings.EMIT, Set.of("first", "second.leaf")),
            AliasFilter.EMPTY
        );
        var provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            10,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        FieldExtractExec fieldExtractExec = new FieldExtractExec(
            Source.EMPTY,
            queryExec,
            List.of(
                maybeUnmapped("first"),
                new UnmappedFieldsAttribute(Source.EMPTY, UnmappedFieldsPattern.excludes(List.of("first", "second.leaf"))),
                maybeUnmapped("second.leaf")
            ),
            MappedFieldType.FieldExtractPreference.NONE
        );
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        int[] walks = new int[1];
        org.elasticsearch.search.lookup.Source source = org.elasticsearch.search.lookup.Source.fromBytes(new BytesArray("""
            { "mapped_kw": "m", "first": "a", "second": { "leaf": [ "b", "c" ] }, "third": 1 }"""), XContentType.JSON);
        SourceLoader.Leaf sourceLeaf = new SourceLoader.Leaf() {
            @Override
            public org.elasticsearch.search.lookup.Source source(LeafStoredFieldLoader storedFields, int docId) {
                return new org.elasticsearch.search.lookup.Source() {
                    @Override
                    public XContentType sourceContentType() {
                        return source.sourceContentType();
                    }

                    @Override
                    public Map<String, Object> source() {
                        throw new AssertionError("the walk reads the serialized source");
                    }

                    @Override
                    public BytesReference internalSourceRef() {
                        walks[0]++;
                        return source.internalSourceRef();
                    }

                    @Override
                    public org.elasticsearch.search.lookup.Source filter(SourceFilter sourceFilter) {
                        throw new UnsupportedOperationException();
                    }
                };
            }

            @Override
            public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) {
                throw new UnsupportedOperationException();
            }
        };
        BlockLoaderStoredFieldsFromLeafLoader storedFields = new BlockLoaderStoredFieldsFromLeafLoader(null, sourceLeaf);
        storedFields.advanceTo(0);
        List<Object> loaded = new ArrayList<>();
        for (ValuesSourceReaderOperator.FieldInfo field : provider.extractFields(fieldExtractExec)) {
            BlockLoader loader = field.buildLoader().build(driverContext, 0).loader();
            try (BlockLoader.RowStrideReader reader = loader.rowStrideReader(driverContext.breaker(), null)) {
                BlockLoader.Builder builder = loader.builder(TestBlock.factory(), 1);
                reader.read(0, storedFields, builder);
                loaded.add(((TestBlock) builder.build()).get(0));
            }
        }
        assertThat(walks[0], equalTo(1));
        assertThat(
            loaded,
            equalTo(List.of(new BytesRef("a"), new BytesRef("{\"third\":1}"), List.of(new BytesRef("b"), new BytesRef("c"))))
        );
    }

    public void testAscTimestampSortReadsOnlySegmentTail() throws IOException {
        // Also at least 2048 documents, where a dense match-all scorer can collect the whole segment in one call
        int numDocs = between(1000, 5000);
        int limit = between(1, 10);
        DataPartitioning partitioning = randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT, DataPartitioning.DOC);
        int docsRead = docsReadByAscTimestampSort(true, numDocs, limit, partitioning);
        assertThat(partitioning + " with " + numDocs + " docs", docsRead, lessThanOrEqualTo(limit + 1));
    }

    public void testAscTimestampSortWithoutDataStreamTimestampReadsEveryDocument() throws IOException {
        int numDocs = between(1000, 5000);
        int limit = between(1, 10);
        assertThat(docsReadByAscTimestampSort(false, numDocs, limit, DataPartitioning.SHARD), greaterThan(limit + 1));
    }

    /** Each document is smaller than the ones before, so without the tail each one is competitive. */
    private int docsReadByAscTimestampSort(boolean dataStreamTimestamp, int numDocs, int limit, DataPartitioning partitioning)
        throws IOException {
        MapperService mapperService = createMapperService(
            Settings.builder().put("index.sort.field", "@timestamp").put("index.sort.order", "desc").build(),
            timestampMapping(dataStreamTimestamp)
        );
        int[] docsRead = new int[1];
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < numDocs; i++) {
                long timestamp = 1_000_000_000L + i * 1000L;
                iw.addDocuments(mapperService.documentMapper().parse(source(b -> b.field("@timestamp", timestamp))).docs());
            }
            iw.forceMerge(1);
        }, reader -> {
            Set<Integer> read = new HashSet<>();
            IndexSearcher searcher = new IndexSearcher(new TimestampReadCountingReader(reader, read));
            assertThat(searcher.getIndexReader().leaves().size(), equalTo(1));
            TopNResult result = runAscTimestampTopN(mapperService, searcher, partitioning, 1, limit);
            assertThat(result.rows(), equalTo(limit));
            docsRead[0] = read.size();
        });
        return docsRead[0];
    }

    /** The mapping of a backing index of a data stream, or of a plain index. */
    private static XContentBuilder timestampMapping(boolean dataStreamTimestamp) throws IOException {
        return topMapping(b -> {
            if (dataStreamTimestamp) {
                b.startObject("_data_stream_timestamp").field("enabled", true).endObject();
            }
            b.startObject("properties").startObject("@timestamp").field("type", "date").endObject().endObject();
        });
    }

    public void testAscTimestampSortReadsOnlySegmentTailOfSplitSegment() throws IOException {
        MapperService mapperService = createMapperService(
            Settings.builder().put("index.sort.field", "@timestamp").put("index.sort.order", "desc").build(),
            timestampMapping(true)
        );
        // The slices have at least MIN_DOCS_PER_SLICE documents, and a segment of less than about 1.5 slices stays whole
        int taskConcurrency = 4;
        int numDocs = between(4 * LuceneSliceQueue.MIN_DOCS_PER_SLICE, 6 * LuceneSliceQueue.MIN_DOCS_PER_SLICE);
        int limit = between(1, 10);
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < numDocs; i++) {
                // The fields that a date field writes, without the cost of parsing each document
                long timestamp = 1_000_000_000L + i * 1000L;
                Document doc = new Document();
                doc.add(new LongPoint("@timestamp", timestamp));
                doc.add(new SortedNumericDocValuesField("@timestamp", timestamp));
                iw.addDocument(doc);
            }
            iw.forceMerge(1);
        }, reader -> {
            Set<Integer> docsRead = new HashSet<>();
            IndexSearcher searcher = new IndexSearcher(new TimestampReadCountingReader(reader, docsRead));
            assertThat(searcher.getIndexReader().leaves().size(), equalTo(1));
            TopNResult result = runAscTimestampTopN(mapperService, searcher, DataPartitioning.DOC, taskConcurrency, limit);
            assertThat("the segment is split", result.totalSlices(), greaterThan(1));
            // The index is sorted by descending timestamp, so the oldest documents are the last ones. One operator takes every
            // slice, with one collector. If an earlier range collected the tail too, the collector would hold the tail twice, so
            // the rows are compared without removing duplicates.
            List<Integer> oldest = IntStream.range(numDocs - limit, numDocs).boxed().toList();
            assertThat(result.rows(), equalTo(limit));
            assertThat(result.docs().stream().sorted().toList(), equalTo(oldest));
            assertThat(docsRead.size(), lessThanOrEqualTo(limit + 1));
        });
    }

    private record TopNResult(int rows, List<Integer> docs, int totalSlices) {}

    private TopNResult runAscTimestampTopN(
        MapperService mapperService,
        IndexSearcher searcher,
        DataPartitioning partitioning,
        int taskConcurrency,
        int limit
    ) throws IOException {
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            createSearchExecutionContext(mapperService, searcher),
            AliasFilter.EMPTY
        );
        var provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        var factory = new LuceneTopNSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shardContext),
            // The query ES|QL builds when there is no filter
            provider.querySupplier((QueryBuilder) null),
            partitioning,
            LuceneSourceOperator.Factory::autoStrategy,
            taskConcurrency,
            between(10, 100),
            limit,
            List.of(new FieldSortBuilder("@timestamp").order(SortOrder.ASC)),
            16,
            false,
            () -> 0L,
            QueryWarnings.EMIT
        );
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        int rows = 0;
        List<Integer> docs = new ArrayList<>();
        int totalSlices;
        try (SourceOperator operator = factory.get(driverContext)) {
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page != null) {
                    rows += page.getPositionCount();
                    DocVector docVector = ((DocBlock) page.getBlock(0)).asVector();
                    for (int i = 0; i < docVector.getPositionCount(); i++) {
                        docs.add(docVector.docs().getInt(i));
                    }
                    page.releaseBlocks();
                }
            }
            totalSlices = ((LuceneOperator.Status) operator.status()).totalSlices();
        }
        return new TopNResult(rows, docs, totalSlices);
    }

    /** Records each document whose {@code @timestamp} doc value is read. */
    private static class TimestampReadCountingReader extends FilterDirectoryReader {
        private final Set<Integer> docsRead;

        TimestampReadCountingReader(DirectoryReader in, Set<Integer> docsRead) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new FilterLeafReader(reader) {
                        @Override
                        public SortedNumericDocValues getSortedNumericDocValues(String field) throws IOException {
                            SortedNumericDocValues values = super.getSortedNumericDocValues(field);
                            NumericDocValues singleton = DocValues.unwrapSingleton(values);
                            if ("@timestamp".equals(field) == false || singleton == null) {
                                return values;
                            }
                            // Keep the singleton, because the tail needs single-valued doc values
                            return DocValues.singleton(new FilterNumericDocValues(singleton) {
                                @Override
                                public boolean advanceExact(int target) throws IOException {
                                    docsRead.add(target);
                                    return super.advanceExact(target);
                                }
                            });
                        }

                        @Override
                        public CacheHelper getCoreCacheHelper() {
                            return null;
                        }

                        @Override
                        public CacheHelper getReaderCacheHelper() {
                            return null;
                        }
                    };
                }
            });
            this.docsRead = docsRead;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new TimestampReadCountingReader(in, docsRead);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return null;
        }
    }

    /** A field unmapped in this shard loads as constant nulls, even with a chunks config. */
    public void testSemanticChunksOfUnmappedFieldLoadNulls() {
        var shardContext = chunksShardContext(null, new ChunksFieldType("body", true));
        assertThat(chunksBlockLoader(shardContext, "other"), equalTo(ConstantNull.INSTANCE));
    }

    public void testSemanticChunksOfNestedSubfieldLoadNulls() throws IOException {
        var context = createSearchExecutionContext(createMapperService("""
            { "_doc": { "properties": { "item": { "type": "nested", "properties": { "body": { "type": "integer" } } } } } }
            """));
        var shard = new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY);
        // Field caps excluded item.body on this shard; a different index supplied the coordinator's semantic_text mapping.
        assertThat(chunksBlockLoader(shard, "item.body"), equalTo(ConstantNull.INSTANCE));
    }

    public void testSemanticChunksDoNotLoadAnUnmappedKeywordFromSource() throws IOException {
        assertOnlyOrdinaryFieldUsesUnmappedLoader(
            createSearchExecutionContext(createMapperService("{\"_doc\":{\"dynamic\":false}}")),
            hasToString("UnmappedFields.Named[body]")
        );
    }

    public void testSemanticChunksDoNotLoadAnUnmappedSinkKey() throws IOException {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        var settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        assertOnlyOrdinaryFieldUsesUnmappedLoader(
            createSearchExecutionContext(createMapperService(settings, topMapping(b -> b.field("dynamic", "flattened")))),
            instanceOf(KeyedFlattenedDocValuesBlockLoader.class)
        );
    }

    private static void assertOnlyOrdinaryFieldUsesUnmappedLoader(
        SearchExecutionContext base,
        Matcher<? super BlockLoader> ordinaryLoader
    ) {
        var extract = chunksExtract(null, maybeUnmapped("body"), SemanticChunksRelation.create().chunks());
        var context = new EsqlSearchExecutionContext(base, QueryWarnings.EMIT, PlannerUtils.unmappedFieldNames(extract));
        var shard = new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY);
        var fields = chunksProvider(shard).extractFields(extract);
        var driver = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        assertThat(fields.get(0).buildLoader().build(driver, 0).loader(), ordinaryLoader);
        assertThat(fields.get(1).buildLoader().build(driver, 0).loader(), equalTo(ConstantNull.INSTANCE));
    }

    public void testSemanticChunksRespectAllowedFields() throws IOException {
        var context = new EsqlSearchExecutionContext(
            createSearchExecutionContext(createMapperService(mapping(b -> b.startObject("body").field("type", "integer").endObject()))),
            QueryWarnings.EMIT,
            Set.of("body")
        );
        var shard = new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY);
        assertCannotLoadChunks(shard);
        context.setAllowedFields(name -> name.equals("body") == false);
        assertThat(chunksBlockLoader(shard, "body"), equalTo(ConstantNull.INSTANCE));
    }

    public void testSemanticChunksRespectFieldVisibilityOfAliasTarget() throws IOException {
        var base = createSearchExecutionContext(createMapperService("""
            { "_doc": { "properties": { "target": { "type": "integer" }, "body": { "type": "alias", "path": "target" } } } }
            """));
        base.setFieldVisibilityPredicate(name -> name.equals("target") == false);
        var context = new EsqlSearchExecutionContext(base, QueryWarnings.EMIT);
        var shard = new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY);
        assertThat(chunksBlockLoader(shard, "body"), equalTo(ConstantNull.INSTANCE));
    }

    /** The analyzer only builds the column for a supporting field type, so another one means the mapping changed mid-query. */
    public void testSemanticChunksOfUnsupportedFieldTypeThrow() {
        assertCannotLoadChunks(chunksShardContext(null, new ChunksFieldType("body", false)));
    }

    public void testSemanticChunksOfDenseVectorWithoutDimsThrow() throws IOException {
        var context = createSearchExecutionContext(
            createMapperService(mapping(b -> b.startObject("body").field("type", "dense_vector").endObject()))
        );
        assertCannotLoadChunks(new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY));
    }

    private static void assertCannotLoadChunks(EsPhysicalOperationProviders.DefaultShardContext shardContext) {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> chunksBlockLoader(shardContext, "body"));
        assertThat(
            e.getMessage(),
            equalTo(
                "field [body] in index ["
                    + shardContext.indexSettings().getIndex().getName()
                    + "] cannot load stored chunks; its mapping changed while the query ran"
            )
        );
    }

    /** The coordinator embeds the query of only the chunk columns that are evaluated and marks the rest, which load nulls. */
    public void testSemanticChunksMarkedUnevaluatedLoadNulls() {
        ChunksFieldType fieldType = new ChunksFieldType("body", true);
        var config = withQueryBuilder(SemanticChunksRelation.create().config(), new MatchNoneQueryBuilder("unevaluated"));
        assertThat(chunksBlockLoader(chunksShardContext(null, fieldType), "body", config), equalTo(ConstantNull.INSTANCE));
        assertThat("the field's own loader is not built", fieldType.loadedWith.get(), nullValue());
    }

    /** A column that reaches the data node with neither its embedded query nor the marker was missed, and must not load nulls. */
    public void testSemanticChunksWithoutAQueryFail() {
        ChunksFieldType fieldType = new ChunksFieldType("body", true);
        var config = withQueryBuilder(SemanticChunksRelation.create().config(), null);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> chunksBlockLoader(chunksShardContext(null, fieldType), "body", config)
        );
        assertThat(e.getMessage(), equalTo("the coordinator did not embed the query of the semantic chunks of [body]"));
        assertThat(fieldType.loadedWith.get(), nullValue());
    }

    private static BlockLoaderFunctionConfig.SemanticChunks withQueryBuilder(
        BlockLoaderFunctionConfig.SemanticChunks config,
        QueryBuilder queryBuilder
    ) {
        return new BlockLoaderFunctionConfig.SemanticChunks(
            config.fieldName(),
            config.numChunks(),
            config.scoreOrder(),
            config.tags(),
            config.queryText(),
            queryBuilder,
            config.clusterAlias()
        );
    }

    /** The plan cannot know the shard's cluster alias, so it is set into the config the field type sees. */
    public void testSemanticChunksLoaderSeesTheShardsClusterAlias() {
        ChunksFieldType fieldType = new ChunksFieldType("body", true);
        var config = SemanticChunksRelation.create().config();
        assertThat(config.clusterAlias(), nullValue());

        chunksBlockLoader(chunksShardContext(null, fieldType), "body", config);
        assertThat(fieldType.loadedWith.get(), equalTo(config.withClusterAlias(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)));

        chunksBlockLoader(chunksShardContext("remote", fieldType), "body", config);
        assertThat(fieldType.loadedWith.get(), equalTo(config.withClusterAlias("remote")));
    }

    /** Same, through the path a driver takes: the config comes from the column's field. */
    public void testSemanticChunksColumnLoadsWithTheShardsClusterAlias() {
        ChunksFieldType fieldType = new ChunksFieldType("body", true);
        var provider = chunksProvider(chunksShardContext("remote", fieldType));
        var relation = SemanticChunksRelation.create();
        var fieldInfo = provider.extractFields(chunksExtract(null, relation.chunks())).getFirst();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        fieldInfo.buildLoader().build(driverContext, 0);
        assertThat(fieldType.loadedWith.get(), equalTo(relation.config().withClusterAlias("remote")));
    }

    public void testSemanticChunksWarningKeepsTheCallLocationAfterTheWire() {
        String call = "TOP_SNIPPETS(body, \"dragons\")";
        Configuration config = configuration("FROM test\n| EVAL c = " + call);
        var field = SemanticChunksRelation.create().chunks().field();
        SemanticChunksEsField chunksField = new SemanticChunksEsField(
            ((SemanticChunksEsField) field).getExactField(),
            3,
            true,
            null,
            "dragons",
            new MatchQueryBuilder("body", "dragons"),
            new Source(2, 11, call)
        );
        FieldAttribute column = new FieldAttribute(chunksField.source(), null, null, "$$body$chunks", chunksField, true);

        Attribute onDataNode = serializeDeserialize(
            column,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(Attribute.class),
            config
        );
        assertThat("FieldAttribute does not serialize its source", onDataNode.source(), sameInstance(Source.EMPTY));

        ChunksFieldType fieldType = new ChunksFieldType("body", true);
        fieldType.warning = "hidden";
        var provider = chunksProvider(chunksShardContext(null, fieldType));
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        provider.extractFields(chunksExtract(null, (FieldAttribute) onDataNode)).getFirst().buildLoader().build(driverContext, 0);
        driverContext.finish();
        assertThat(driverContext.warnings(), equalTo(List.of("Line 2:12 [" + call + "]: hidden")));
    }

    /** {@code WHERE body IS NOT NULL} says nothing about the chunk column; a pushed {@code LENGTH(message)} is still null-filtered. */
    public void testSemanticChunksColumnIsNotNullsFiltered() {
        var provider = chunksProvider(chunksShardContext(null, new ChunksFieldType("body", true)));
        var relation = SemanticChunksRelation.create();
        FieldAttribute length = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "$$message$length$1",
            new FunctionEsField(
                relation.message().field(),
                DataType.INTEGER,
                new BlockLoaderFunctionConfig.JustFunction(BlockLoaderFunctionConfig.Function.LENGTH)
            ),
            true
        );
        QueryBuilder query = new BoolQueryBuilder().filter(new ExistsQueryBuilder("body")).filter(new ExistsQueryBuilder("message"));
        var fieldInfos = provider.extractFields(chunksExtract(query, relation.body(), relation.message(), length, relation.chunks()));
        assertThat(
            fieldInfos.stream().map(ValuesSourceReaderOperator.FieldInfo::name).toList(),
            equalTo(List.of("body", "message", "message", "body"))
        );
        assertThat(
            fieldInfos.stream().map(ValuesSourceReaderOperator.FieldInfo::nullsFiltered).toList(),
            equalTo(List.of(true, true, true, false))
        );
    }

    /**
     * Stands in for {@code SemanticTextFieldType}, the only type supporting a chunks config. It lives in the inference plugin
     * and needs a model registry to build. Records the config that reaches it.
     */
    private static class ChunksFieldType extends NumberFieldMapper.NumberFieldType {
        private final boolean supportsChunks;
        final AtomicReference<BlockLoaderFunctionConfig> loadedWith = new AtomicReference<>();
        /** Registered when the loader is built, as the real loader does when security hides chunks. */
        String warning;

        ChunksFieldType(String name, boolean supportsChunks) {
            super(name, NumberFieldMapper.NumberType.LONG);
            this.supportsChunks = supportsChunks;
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            return supportsChunks && config instanceof BlockLoaderFunctionConfig.SemanticChunks;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            loadedWith.set(blContext.blockLoaderFunctionConfig());
            if (warning != null) {
                blContext.warnings().registerWarning(warning);
            }
            return ConstantNull.INSTANCE;
        }
    }

    private static EsPhysicalOperationProviders.DefaultShardContext chunksShardContext(String clusterAlias, ChunksFieldType fieldType) {
        SearchExecutionContext context = createMockContext(clusterAlias, name -> name.equals(fieldType.name()) ? fieldType : null);
        return new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, context, AliasFilter.EMPTY);
    }

    private static BlockLoader chunksBlockLoader(EsPhysicalOperationProviders.DefaultShardContext shardContext, String name) {
        return chunksBlockLoader(shardContext, name, SemanticChunksRelation.create().config());
    }

    private static BlockLoader chunksBlockLoader(
        EsPhysicalOperationProviders.DefaultShardContext shardContext,
        String name,
        BlockLoaderFunctionConfig.SemanticChunks config
    ) {
        return shardContext.blockLoader(
            name,
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            config,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
    }

    private static EsPhysicalOperationProviders chunksProvider(EsPhysicalOperationProviders.DefaultShardContext shardContext) {
        return new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
    }

    private static FieldExtractExec chunksExtract(QueryBuilder query, FieldAttribute... attributes) {
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            10,
            List.of(new EsQueryExec.QueryBuilderAndTags(query, List.of()))
        );
        return new FieldExtractExec(Source.EMPTY, queryExec, List.of(attributes), MappedFieldType.FieldExtractPreference.NONE);
    }

    private static FieldAttribute maybeUnmapped(String name) {
        return new FieldAttribute(Source.EMPTY, null, null, name, new PotentiallyUnmappedKeywordEsField(name));
    }

    public void testTemporalityForMissingSetting() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(mapping(b -> b.startObject("metric_temporality").field("type", "keyword").endObject())),
            null
        );
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            searchExecutionContext,
            AliasFilter.EMPTY
        );
        var provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        ValuesSourceReaderOperator.LoaderAndConverter loaderAndConverter = temporalityLoader(provider);
        assertThat(loaderAndConverter.loader(), equalTo(ConstantNull.INSTANCE));
    }

    public void testTemporalityHappyPath() throws IOException {
        SearchExecutionContext searchExecutionContext = createSearchExecutionContext(
            createMapperService(
                tsdbSettings("metric_temporality"),
                mapping(
                    b -> b.startObject("@timestamp")
                        .field("type", "date")
                        .endObject()
                        .startObject("metric_temporality")
                        .field("type", "keyword")
                        .field("time_series_dimension", true)
                        .endObject()
                )
            ),
            null
        );
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            searchExecutionContext,
            AliasFilter.EMPTY
        );
        var provider = new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromSingleton<>(shardContext),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
        ValuesSourceReaderOperator.LoaderAndConverter loaderAndConverter = temporalityLoader(provider);
        assertThat(loaderAndConverter.loader(), instanceOf(BytesRefsFromOrdsBlockLoader.class));
        ensureNoWarnings();
    }

    /**
     * Verifies that when {@code index.mapping.exclude_source_vectors} is enabled,
     * the source filter retains the original field includes from the ES|QL projection
     * instead of replacing them with an include-all filter.
     */
    public void testSourceFilterPreservesIncludesWhenVectorFieldsExcluded() throws IOException {
        var indexSettings = Settings.builder().put("index.mapping.exclude_source_vectors", true).build();
        var mapperService = createMapperService(indexSettings, mapping(b -> {
            b.startObject("text_field").field("type", "text").endObject();
            b.startObject("keyword_field").field("type", "keyword").endObject();
            b.startObject("other_field").field("type", "keyword").endObject();
            b.startObject("embedding").field("type", "dense_vector").field("dims", 3).endObject();
        }));
        var searchExecutionContext = createSearchExecutionContext(mapperService, null);

        SourceFilter filter = EsPhysicalOperationProviders.DefaultShardContext.buildSourceFilter(
            Set.of("text_field", "keyword_field"),
            searchExecutionContext.getMappingLookup(),
            searchExecutionContext.getIndexSettings()
        );

        assertNotNull("filter must not be null", filter);

        var docSource = org.elasticsearch.search.lookup.Source.fromMap(
            Map.of("text_field", "hello", "keyword_field", "world", "other_field", "extra", "embedding", List.of(1, 2, 3)),
            XContentType.JSON
        );
        var filtered = filter.filterMap(docSource);
        var result = filtered.source();

        assertThat("text_field must be present", result.containsKey("text_field"), equalTo(true));
        assertThat("keyword_field must be present", result.containsKey("keyword_field"), equalTo(true));
        assertThat("other_field must be excluded", result.containsKey("other_field"), equalTo(false));
        assertThat("embedding must be excluded", result.containsKey("embedding"), equalTo(false));
        assertThat("exactly 2 fields survive", result.size(), equalTo(2));
    }

    public void testBuildSourceFilterWithTooComplexPatternsThrowsIllegalArgument() throws IOException {
        var indexSettings = Settings.builder().put("index.mapping.exclude_source_vectors", true).build();
        var mapperService = createMapperService(indexSettings, mapping(b -> {
            b.startObject("text_field").field("type", "text").endObject();
            b.startObject("embedding").field("type", "dense_vector").field("dims", 3).endObject();
        }));
        var searchExecutionContext = createSearchExecutionContext(mapperService, null);

        Set<String> complexPaths = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            complexPaths.add("*" + randomAlphaOfLength(10) + "*");
        }

        var mappingLookup = searchExecutionContext.getMappingLookup();
        var idxSettings = searchExecutionContext.getIndexSettings();
        expectThrows(
            IllegalArgumentException.class,
            () -> EsPhysicalOperationProviders.DefaultShardContext.buildSourceFilter(complexPaths, mappingLookup, idxSettings)
        );
    }

    private static BlockLoader blockLoader(SearchExecutionContext searchExecutionContext, String fieldName) {
        var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
            0,
            new NoOpReleasable(),
            searchExecutionContext,
            AliasFilter.EMPTY
        );
        return shardContext.blockLoader(
            fieldName,
            false,
            MappedFieldType.FieldExtractPreference.NONE,
            null,
            null,
            ByteSizeValue.ofKb(100),
            ByteSizeValue.ofKb(300)
        );
    }

    private ValuesSourceReaderOperator.LoaderAndConverter temporalityLoader(EsPhysicalOperationProviders provider) {
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.TIME_SERIES,
            List.of(),
            null,
            null,
            10,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        FieldExtractExec fieldExtractExec = new FieldExtractExec(
            Source.EMPTY,
            queryExec,
            List.of(new TemporalityAttribute(Source.EMPTY)),
            MappedFieldType.FieldExtractPreference.NONE
        );
        var fieldInfo = provider.extractFields(fieldExtractExec).getFirst();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        return fieldInfo.buildLoader().build(driverContext, 0);
    }

    private static Settings tsdbSettings(String temporalityFieldName) {
        return Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "host")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2021-04-28T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2021-04-29T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_TEMPORALITY_FIELD.getKey(), temporalityFieldName)
            .build();
    }

    protected static SearchExecutionContext createMockContext() {
        return createMockContext(
            null,
            name -> randomFrom(
                new KeywordFieldMapper.KeywordFieldType(name),
                new NumberFieldMapper.NumberFieldType(name, randomFrom(NumberFieldMapper.NumberType.values()))
            )
        );
    }

    protected static SearchExecutionContext createMockContext(String clusterAlias, Function<String, MappedFieldType> fieldTypes) {
        Index index = new Index(randomAlphaOfLengthBetween(1, 10), "_na_");
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings(
            index,
            Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build()
        );
        BitsetFilterCache bitsetFilterCache = new BitsetFilterCache(idxSettings, Mockito.mock(BitsetFilterCache.Listener.class));
        BiFunction<MappedFieldType, FieldDataContext, IndexFieldData<?>> indexFieldDataLookup = (fieldType, fdc) -> {
            IndexFieldData.Builder builder = fieldType.fielddataBuilder(fdc);
            return builder.build(new IndexFieldDataCache.None(), null);
        };
        MappingLookup lookup = MappingLookup.fromMapping(Mapping.EMPTY, randomFrom(IndexMode.availableModes()));
        return new SearchExecutionContext(
            0,
            0,
            idxSettings,
            bitsetFilterCache,
            indexFieldDataLookup,
            null,
            lookup,
            null,
            null,
            null,
            null,
            null,
            null,
            () -> 0,
            clusterAlias,
            null,
            () -> true,
            null,
            emptyMap(),
            null,
            MapperMetrics.NOOP,
            SearchExecutionContextHelper.SHARD_SEARCH_STATS
        ) {
            @Override
            public MappedFieldType getFieldType(String name) {
                return fieldTypes.apply(name);
            }

            @Override
            public NestedLookup nestedLookup() {
                return NestedLookup.EMPTY;
            }
        };
    }
}
