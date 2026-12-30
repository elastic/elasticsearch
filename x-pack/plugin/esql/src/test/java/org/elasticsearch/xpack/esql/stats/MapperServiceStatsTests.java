/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.stats;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.KeywordScriptFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.Function;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link MapperServiceStats} plans the node-level reduction before any shard is open, and {@link SearchContextStats} plans each
 * batch of shards with the open ones. The reduction defers a field only if the data drivers do not read it, so the two have to
 * agree: these tests build the same mappings both ways and compare the answers.
 */
public class MapperServiceStatsTests extends MapperServiceTestCase {
    private static final List<BlockLoaderFunctionConfig> CONFIGS = List.of(
        new BlockLoaderFunctionConfig.JustFunction(Function.LENGTH),
        new BlockLoaderFunctionConfig.JustFunction(Function.BYTE_LENGTH),
        new BlockLoaderFunctionConfig.JustFunction(Function.MV_MAX)
    );
    private static final String MAPPING_A = """
        { "_doc": { "properties": {
            "kw": { "type": "keyword" },
            "kw_no_dv": { "type": "keyword", "doc_values": false },
            "kw_ignore_above": { "type": "keyword", "ignore_above": 4 },
            "txt": { "type": "text" },
            "ip": { "type": "ip" },
            "num": { "type": "long" },
            "only_in_a": { "type": "keyword" },
            "nested_obj": { "type": "nested", "properties": { "inner": { "type": "keyword" } } }
        }}}""";
    private static final String MAPPING_B = """
        { "_doc": { "properties": {
            "kw": { "type": "keyword" },
            "kw_no_dv": { "type": "keyword" },
            "kw_ignore_above": { "type": "keyword", "ignore_above": 4 },
            "txt": { "type": "keyword" },
            "ip": { "type": "keyword" },
            "num": { "type": "long" }
        }}}""";
    private static final List<String> FIELDS = List.of(
        "kw",
        "kw_no_dv",
        "kw_ignore_above",
        "txt",
        "ip",
        "num",
        "only_in_a",
        "nested_obj.inner",
        "missing_everywhere"
    );

    /** Every field and function answers as {@link SearchContextStats} does. */
    public void testAgreesWithSearchContextStatsOnOneIndex() throws IOException {
        assertAgreement(List.of(MAPPING_A));
        assertAgreement(List.of(MAPPING_B));
    }

    /** Multiple indices: one that cannot push, or does not map the field, means the node cannot defer. */
    public void testAgreesWithSearchContextStatsOnSeveralIndices() throws IOException {
        assertAgreement(List.of(MAPPING_A, MAPPING_B));
        assertAgreement(List.of(MAPPING_B, MAPPING_A));
        assertAgreement(List.of(MAPPING_B, MAPPING_B, MAPPING_A));
    }

    public void testExamples() throws IOException {
        MapperServiceStats keywordOnly = stats(MAPPING_B);
        assertThat(supports(keywordOnly, "kw", Function.LENGTH), is(true));
        assertThat(supports(keywordOnly, "missing_everywhere", Function.LENGTH), is(false));

        MapperServiceStats withText = stats(MAPPING_A);
        assertThat(supports(withText, "txt", Function.LENGTH), is(false));
        assertThat(supports(withText, "nested_obj.inner", Function.LENGTH), is(false));

        // txt is a keyword in B and a text in A: a node that searches both cannot push
        MapperServiceStats both = stats(MAPPING_A, MAPPING_B);
        assertThat(supports(both, "txt", Function.LENGTH), is(false));
        // only_in_a is not mapped in B
        assertThat(supports(both, "only_in_a", Function.LENGTH), is(false));
        assertThat(supports(both, "kw", Function.LENGTH), is(true));
    }

    /**
     * An index that is not on the node cannot be asked, so nothing is deferred. {@link IndicesService} is mocked because it is the
     * node's own service, which cannot be built in a unit test; only {@code indexService} is used.
     */
    public void testAnIndexNotOnTheNodeSaysNo() {
        IndicesService indicesService = mock(IndicesService.class);
        when(indicesService.indexService(any())).thenReturn(null);
        MapperServiceStats stats = MapperServiceStats.of(indicesService, List.of(new ShardId("gone", "uuid", 0)));
        assertThat(supports(stats, "kw", Function.LENGTH), is(false));
    }

    /**
     * An index that is on the node but has no {@link MapperService} cannot be asked either, so nothing is deferred. This holds even
     * when another index of the request could push: one index that cannot be asked makes the whole node answer no, because the
     * node-reduce plan is built once for every batch of shards, and a batch with that index would not push.
     * <p>
     * {@link IndicesService} and {@link IndexService} are mocked because they are the node's own services, which cannot be built in a
     * unit test. The first index is real as far as the stats read it: a real {@link MapperService} with a {@code keyword} that can
     * compute {@code LENGTH}, and its real index settings. A mock returns {@code null} for {@code mapperService()}, which no live
     * {@link IndexService} does, so this only checks that the stats do not throw and do not push in that case.
     */
    public void testAnIndexWithoutAMapperSaysNo() throws IOException {
        MapperService withMapper = createMapperService("""
            { "_doc": { "properties": { "kw": { "type": "keyword" } } } }""");
        Index good = new Index("good", "uuid-good");
        Index bad = new Index("bad", "uuid-bad");
        ShardId goodShard = new ShardId(good, 0);
        ShardId badShard = new ShardId(bad, 0);

        IndexService goodService = mock(IndexService.class);
        when(goodService.mapperService()).thenReturn(withMapper);
        when(goodService.getIndexSettings()).thenReturn(withMapper.getIndexSettings());
        IndexService badService = mock(IndexService.class);
        when(badService.mapperService()).thenReturn(null);
        IndicesService indicesService = mock(IndicesService.class);
        when(indicesService.indexService(good)).thenReturn(goodService);
        when(indicesService.indexService(bad)).thenReturn(badService);

        // The index that has a mapper can push; this is what the stats say without the other one.
        assertThat(supports(MapperServiceStats.of(indicesService, List.of(goodShard)), "kw", Function.LENGTH), is(true));
        // The index without a mapper alone, and after one that can push, in either order.
        assertThat(supports(MapperServiceStats.of(indicesService, List.of(badShard)), "kw", Function.LENGTH), is(false));
        assertThat(supports(MapperServiceStats.of(indicesService, List.of(goodShard, badShard)), "kw", Function.LENGTH), is(false));
        assertThat(supports(MapperServiceStats.of(indicesService, List.of(badShard, goodShard)), "kw", Function.LENGTH), is(false));
        // It says no for the target shards too, so the time-series gate does not see a half-built answer.
        assertThat(MapperServiceStats.of(indicesService, List.of(goodShard, badShard)).targetShards().isEmpty(), is(true));
    }

    /**
     * A mapping update replaces the lookup of a {@link MapperService} between two calls to {@code mappingLookup()}. The answer must come
     * from one lookup, not from the nested check of one and the field type of the other.
     * <p>
     * In the first lookup {@code obj.message} is a {@code text} field, which cannot compute {@code LENGTH}. In the second {@code obj}
     * is nested, which cannot either. A torn read takes "not nested" from the first and a keyword with doc values from the second,
     * and wrongly says the push is possible. The service is a mock because the lookup it hands out has to change between two calls,
     * which a real {@link MapperService} only does through a concurrent mapping update.
     * <p>
     * The first three assertions are the control: each lookup alone says no, and the combination a torn read would build (not nested,
     * a keyword) says yes. So the no at the end can only come from reading one lookup.
     */
    public void testTheNestedCheckAndTheFieldTypeComeFromTheSameLookup() throws IOException {
        MappingLookup textNotNested = createMapperService("""
            { "_doc": { "properties": { "obj": { "properties": { "message": { "type": "text" } } } } } }""").mappingLookup();
        MappingLookup keywordNested = createMapperService("""
            { "_doc": { "properties": { "obj": { "type": "nested", "properties": { "message": { "type": "keyword" } } } } } }""")
            .mappingLookup();
        MappingLookup keywordNotNested = createMapperService("""
            { "_doc": { "properties": { "obj": { "properties": { "message": { "type": "keyword" } } } } } }""").mappingLookup();
        assertThat("text cannot push", supportsOver(textNotNested), is(false));
        assertThat("nested cannot push", supportsOver(keywordNested), is(false));
        assertThat("a keyword that is not nested can push: the answer a torn read would give", supportsOver(keywordNotNested), is(true));

        MapperService racing = mock(MapperService.class);
        when(racing.mappingLookup()).thenReturn(textNotNested, keywordNested);
        when(racing.fieldType(any())).thenCallRealMethod();

        Index index = new Index("racing", "uuid");
        MapperServiceStats stats = MapperServiceStats.forMappers(Map.of(index, racing), Map.of());

        assertThat(supports(stats, "obj.message", Function.LENGTH), is(false));
    }

    /** A keyword without doc values cannot compute the function, even where the same keyword with doc values can. */
    public void testAKeywordWithoutDocValuesSaysNo() throws IOException {
        MapperServiceStats withoutDocValues = stats(MAPPING_A);
        assertThat(supports(withoutDocValues, "kw", Function.LENGTH), is(true));
        assertThat(supports(withoutDocValues, "kw_no_dv", Function.LENGTH), is(false));
        assertThat(supports(withoutDocValues, "kw_no_dv", Function.MV_MAX), is(false));
        // the same field with doc values, in B: the only difference is doc_values
        assertThat(supports(stats(MAPPING_B), "kw_no_dv", Function.LENGTH), is(true));
    }

    /** {@code BYTE_LENGTH} is pushed only from binary doc values, which a default keyword does not use. */
    public void testByteLengthOnADefaultKeywordSaysNo() throws IOException {
        MapperServiceStats stats = stats(MAPPING_B);
        assertThat(supports(stats, "kw", Function.LENGTH), is(true));
        assertThat(supports(stats, "kw", Function.MV_MAX), is(true));
        assertThat(supports(stats, "kw", Function.BYTE_LENGTH), is(false));
    }

    /** With stored source the loader cannot compute the function from doc values when it is asked to read the stored field. */
    public void testTheStoredPreferenceSaysNoWithoutSyntheticSource() throws IOException {
        MapperServiceStats stats = stats(MAPPING_B);
        assertThat(supports(stats, "kw", Function.LENGTH, FieldExtractPreference.NONE), is(true));
        assertThat(supports(stats, "kw", Function.LENGTH, FieldExtractPreference.DOC_VALUES), is(true));
        assertThat(supports(stats, "kw", Function.LENGTH, FieldExtractPreference.STORED), is(false));
    }

    /**
     * The class answers {@code supportsLoaderConfig} and {@code targetShards}. A question that {@code SearchStats} leaves abstract
     * throws {@link SearchStats.UnsupportedSearchStats}. It tests methods that are not modelled.
     */
    public void testWhatIsNotModelledThrows() throws IOException {
        MapperServiceStats stats = stats(MAPPING_B);
        FieldName kw = new FieldName("kw");
        expectThrows(UnsupportedOperationException.class, () -> stats.exists(kw));
        expectThrows(UnsupportedOperationException.class, () -> stats.isIndexed(kw));
        expectThrows(UnsupportedOperationException.class, () -> stats.hasDocValues(kw));
    }

    public void testTargetShardsAreTheRequestedOnes() throws IOException {
        MapperServiceStats stats = stats(MAPPING_A, MAPPING_B);
        assertThat(stats.targetShards().size(), equalTo(2));
    }

    private void assertAgreement(List<String> mappings) throws IOException {
        MapperServiceStats mapperStats = stats(mappings.toArray(String[]::new));
        List<SearchExecutionContext> contexts = new ArrayList<>();
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter writer = new RandomIndexWriter(random(), directory)) {
                writer.addDocument(List.of());
            }
            try (var reader = DirectoryReader.open(directory)) {
                for (String mapping : mappings) {
                    contexts.add(createSearchExecutionContext(createMapperService(mapping), newSearcher(reader)));
                }
                SearchStats contextStats = SearchContextStats.from(contexts);
                for (String field : FIELDS) {
                    for (BlockLoaderFunctionConfig config : CONFIGS) {
                        for (FieldExtractPreference preference : FieldExtractPreference.values()) {
                            FieldName name = new FieldName(field);
                            assertThat(
                                "field [" + field + "] config [" + config + "] preference [" + preference + "] over " + mappings.size(),
                                mapperStats.supportsLoaderConfig(name, config, preference),
                                equalTo(contextStats.supportsLoaderConfig(name, config, preference))
                            );
                        }
                    }
                }
            }
        }
    }

    /**
     * A runtime field added under the name of a mapped keyword is accepted and replaces it in the lookup, and a runtime field cannot
     * push the function. So the same stats object over the same {@link MapperService} says yes before the update and no after it.
     */
    public void testRuntimeFieldAddedUnderTheNameOfAMappedFieldMakesTheAnswerNo() throws IOException {
        MapperService mapper = createMapperService(MAPPING_B);
        MapperServiceStats stats = MapperServiceStats.forMappers(Map.of(new Index("index-0", "uuid-0"), mapper), Map.of());
        assertThat(supports(stats, "kw", Function.LENGTH), is(true));

        merge(mapper, """
            { "_doc": { "runtime": { "kw": { "type": "keyword" } } } }""");

        assertThat(mapper.mappingLookup().getFieldType("kw"), instanceOf(KeywordScriptFieldType.class));
        assertThat(supports(stats, "kw", Function.LENGTH), is(false));
    }

    private MapperServiceStats stats(String... mappings) throws IOException {
        Map<Index, MapperService> mappers = new LinkedHashMap<>();
        Map<ShardId, IndexMetadata> shards = new LinkedHashMap<>();
        for (int i = 0; i < mappings.length; i++) {
            Index index = new Index("index-" + i, "uuid-" + i);
            mappers.put(index, createMapperService(mappings[i]));
            shards.put(
                new ShardId(index, 0),
                IndexMetadata.builder(index.getName())
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build()
            );
        }
        return MapperServiceStats.forMappers(mappers, shards);
    }

    private static boolean supports(SearchStats stats, String field, Function function) {
        return supports(stats, field, function, FieldExtractPreference.NONE);
    }

    private static boolean supports(SearchStats stats, String field, Function function, FieldExtractPreference preference) {
        return stats.supportsLoaderConfig(new FieldName(field), new BlockLoaderFunctionConfig.JustFunction(function), preference);
    }

    /** The answer for {@code obj.message} over a {@link MapperService} that always hands out {@code lookup}. */
    private static boolean supportsOver(MappingLookup lookup) {
        MapperService fixed = mock(MapperService.class);
        when(fixed.mappingLookup()).thenReturn(lookup);
        MapperServiceStats stats = MapperServiceStats.forMappers(Map.of(new Index("fixed", "uuid"), fixed), Map.of());
        return supports(stats, "obj.message", Function.LENGTH);
    }
}
