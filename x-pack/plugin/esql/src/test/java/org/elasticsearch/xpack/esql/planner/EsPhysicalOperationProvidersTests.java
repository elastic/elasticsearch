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
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.search.Queries;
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
import org.elasticsearch.core.Releasables;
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
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.IntsBlockLoader;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.flattened.KeyedFlattenedDocValuesBlockLoader;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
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
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.TemporalityAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsPattern;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.IntStream;

import static java.util.Collections.emptyMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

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
            TopNResult result = runAscTimestampTopN(mapperService, searcher, partitioning, 1, 1, limit);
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
            TopNResult result = runAscTimestampTopN(mapperService, searcher, DataPartitioning.DOC, taskConcurrency, 1, limit);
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

    /**
     * The top N of an ascending sort on {@code @timestamp} over a match-all query on an index sorted by descending
     * {@code @timestamp}, with ties, deleted documents and several segments, is the top N of all live documents. With one driver
     * on the whole shard it is also the rows of Lucene's collector, which reads the tail of each segment too.
     */
    public void testAscTimestampSortTailEqualsLucene() throws IOException {
        MapperService mapperService = createMapperService(
            Settings.builder().put("index.sort.field", "@timestamp").put("index.sort.order", "desc").build(),
            timestampMapping(true)
        );
        int numDocs = between(1, 3000);
        int distinct = between(1, numDocs);
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < numDocs; i++) {
                long timestamp = 1_000_000_000L + between(0, distinct) * 1000L;
                Document doc = new Document();
                doc.add(new LongPoint("@timestamp", timestamp));
                doc.add(new SortedNumericDocValuesField("@timestamp", timestamp));
                iw.addDocument(doc);
                if (randomInt(300) == 0) {
                    iw.commit();
                }
            }
            for (int d = between(0, 20); d > 0; d--) {
                // Deletes every document with a timestamp among the smallest, which are at the end of a segment
                iw.deleteDocuments(LongPoint.newExactQuery("@timestamp", 1_000_000_000L + between(0, Math.min(distinct, 5)) * 1000L));
            }
            if (randomBoolean()) {
                iw.commit();
            }
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader);
            List<Long> live = new ArrayList<>();
            for (LeafReaderContext leaf : reader.leaves()) {
                SortedNumericDocValues values = DocValues.getSortedNumeric(leaf.reader(), "@timestamp");
                Bits liveDocs = leaf.reader().getLiveDocs();
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    if (liveDocs == null || liveDocs.get(doc)) {
                        assertTrue(values.advanceExact(doc));
                        live.add(values.nextValue());
                    }
                }
            }
            live.sort(null);
            int limit = randomBoolean() ? between(1, 10) : between(1, numDocs + 5);
            int drivers = between(1, 4);
            DataPartitioning partitioning = randomFrom(DataPartitioning.SHARD, DataPartitioning.SEGMENT, DataPartitioning.DOC);
            TopNResult result = runAscTimestampTopN(mapperService, searcher, partitioning, between(1, 4), drivers, limit);

            List<Long> timestamps = new ArrayList<>();
            for (int doc : result.docs()) {
                LeafReaderContext leaf = reader.leaves().get(ReaderUtil.subIndex(doc, reader.leaves()));
                SortedNumericDocValues values = DocValues.getSortedNumeric(leaf.reader(), "@timestamp");
                assertTrue(values.advanceExact(doc - leaf.docBase));
                timestamps.add(values.nextValue());
            }
            timestamps.sort(null);
            // Every driver emits its own top N
            assertThat(timestamps.subList(0, Math.min(limit, timestamps.size())), equalTo(live.subList(0, Math.min(limit, live.size()))));

            if (drivers == 1 && partitioning == DataPartitioning.SHARD) {
                var shardContext = new EsPhysicalOperationProviders.DefaultShardContext(
                    0,
                    new NoOpReleasable(),
                    createSearchExecutionContext(mapperService, searcher),
                    AliasFilter.EMPTY
                );
                var sort = shardContext.buildSort(List.of(new FieldSortBuilder("@timestamp").order(SortOrder.ASC)), true).orElseThrow();
                List<Integer> expected = new ArrayList<>();
                for (ScoreDoc doc : searcher.search(Queries.ALL_DOCS_INSTANCE, limit, sort.sort).scoreDocs) {
                    expected.add(doc.doc);
                }
                assertThat(result.docs(), equalTo(expected));
            }
        });
    }

    private record TopNResult(int rows, List<Integer> docs, int totalSlices) {}

    private TopNResult runAscTimestampTopN(
        MapperService mapperService,
        IndexSearcher searcher,
        DataPartitioning partitioning,
        int taskConcurrency,
        int drivers,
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
        int rows = 0;
        List<Integer> docs = new ArrayList<>();
        int totalSlices = 0;
        List<SourceOperator> operators = new ArrayList<>();
        try {
            for (int d = 0; d < drivers; d++) {
                operators.add(
                    factory.get(new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null))
                );
            }
            for (SourceOperator operator : operators) {
                while (operator.isFinished() == false) {
                    Page page = operator.getOutput();
                    if (page != null) {
                        rows += page.getPositionCount();
                        DocVector docVector = ((DocBlock) page.getBlock(0)).asVector();
                        for (int i = 0; i < docVector.getPositionCount(); i++) {
                            int docBase = searcher.getIndexReader().leaves().get(docVector.segments().getInt(i)).docBase;
                            docs.add(docBase + docVector.docs().getInt(i));
                        }
                        page.releaseBlocks();
                    }
                }
                totalSlices = ((LuceneOperator.Status) operator.status()).totalSlices();
            }
        } finally {
            Releasables.close(operators);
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
            null,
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
                return randomFrom(
                    new KeywordFieldMapper.KeywordFieldType(name),
                    new NumberFieldMapper.NumberFieldType(name, randomFrom(NumberFieldMapper.NumberType.values()))
                );
            }

            @Override
            public NestedLookup nestedLookup() {
                return NestedLookup.EMPTY;
            }
        };
    }
}
