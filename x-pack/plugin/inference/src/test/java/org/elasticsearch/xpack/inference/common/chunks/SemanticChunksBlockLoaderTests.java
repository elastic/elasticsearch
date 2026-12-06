/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoaderStoredFieldsFromLeafLoader;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldContent;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;
import org.elasticsearch.xpack.inference.queries.FullyQualifiedInferenceId;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceMatchQueryBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static java.util.stream.Collectors.joining;
import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

/** Checks that the {@code TOP_SEMANTIC_CHUNKS} block loader returns the chunks the DSL {@code semantic} highlighter picks. */
public class SemanticChunksBlockLoaderTests extends ChunkScoringTestCase {
    private static final String FIELD = "chunked";
    private static final String TEXT = "one two three four";
    private static final int NUM_DOCS = 2;

    public void testDenseFloat() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertMatchesDsl(mapperService, ownTextSampleDoc(SEMANTIC_FIELD_E5), SEMANTIC_FIELD_E5, denseFixtureResults(), 66);
    }

    public void testSparse() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertMatchesDsl(mapperService, ownTextSampleDoc(SEMANTIC_FIELD_ELSER), SEMANTIC_FIELD_ELSER, sparseFixtureResults(), 66);
    }

    public void testDenseByte() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("byte", null)));
        BytesReference doc = smallDoc("byte", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-3, 4, -1, 2] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 5, 5] }""");

        assertMatchesDsl(mapperService, doc, FIELD, denseResults(1, 1, 2, 3), 4);
    }

    public void testFlatDenseByte() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("byte", "flat")));
        BytesReference doc = smallDoc("byte", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-3, 4, -1, 2] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 5, 5] }""");

        assertMatchesDsl(mapperService, doc, FIELD, denseResults(1, 1, 2, 3), 4);
    }

    /**
     * The chunks are 0, 1, 3 and 13 bits from the query {@code [1, 3]}, for chunks 3, 1, 0 and 2. Lucene's default codec scores by
     * byte-wise Euclidean distance, not Hamming, so the chunks are chosen to give this order under both.
     */
    public void testFlatDenseBit() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("bit", "flat")));
        BytesReference doc = smallDoc("bit", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [1, 2] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-1, -1] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 3] }""");
        var results = denseResults(1, 3);

        assertMatchesDsl(mapperService, doc, FIELD, results, 4);
        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            var expected = List.of("four", "two", "one", "three");
            assertThat(load(mapperService, indexed, results, 4, true), equalTo(List.of(expected, expected)));
        });
    }

    /** Chunks with equal scores come back in the order they have in the text, whichever {@code order} asks for. */
    public void testChunksWithEqualScoresKeepTheirPosition() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 0, 0, 0] }""");
        var results = denseResults(1, 0.1, 0, 0);

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            assertThat(load(mapperService, indexed, results, 2, true), equalTo(List.of(List.of("one", "three"))));
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(List.of(List.of("one", "three", "four"))));
            assertThat(load(mapperService, indexed, results, 4, true), equalTo(List.of(List.of("one", "three", "four", "two"))));
            assertThat(load(mapperService, indexed, results, 4, false), equalTo(List.of(List.of("one", "two", "three", "four"))));
        });
        assertMatchesDsl(mapperService, doc, FIELD, results, 4);
    }

    public void testDocumentWithoutTheFieldIsNull() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference withChunks = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] }""");
        BytesReference without = new BytesArray("{ \"other\": \"nothing to score\" }");

        withSegments(mapperService, List.of(List.of(without, withChunks, without)), indexed -> {
            var rows = load(mapperService, indexed, denseResults(1, 0, 0, 0), 3, true);
            assertThat(rows.get(0), nullValue());
            assertThat(rows.get(1), equalTo(List.of("one", "two")));
            assertThat(rows.get(2), nullValue());
        });
    }

    /**
     * Where the DSL has no scoring query it returns no snippets, so the row is null instead of holding unscored chunks. Here pruning is
     * on and the shard has no sparse tokens.
     */
    public void testNoScoringQueryGivesNull() throws IOException {
        Map<String, Object> sparse = new LinkedHashMap<>(sparseField());
        sparse.put(
            "index_options",
            Map.of(
                "sparse_vector",
                Map.of("prune", true, "pruning_config", Map.of("tokens_freq_ratio_threshold", 1, "tokens_weight_threshold", 0.5))
            )
        );
        var mapperService = createMapperService(false, mapping(sparse));
        BytesReference doc = doc(FIELD, FIELD, ".elser-2-elasticsearch", "{ \"task_type\": \"sparse_embedding\" }", """
            { "start_offset": 0, "end_offset": 3, "embeddings": {} },
            { "start_offset": 4, "end_offset": 7, "embeddings": {} }""");
        var results = new TextExpansionResults(DEFAULT_RESULTS_FIELD, List.of(new WeightedToken("anchor", 1f)), false);

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(dslLeafQueries(indexed.context(), semanticFieldType(mapperService, FIELD), results), empty());
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(Collections.nCopies(NUM_DOCS, null)));
        });
    }

    /** Rows of several segments, read last to first with one reader per segment. */
    public void testSeveralSegmentsAndRowsReadOutOfOrder() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference first = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [0, 0, 1, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 0, 1] }""");
        BytesReference second = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [0, 0, 0, 1] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 0, 1, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 0, 0, 0] }""");
        var results = denseResults(1, 0.5, 0.25, 0);

        withSegments(mapperService, List.of(List.of(first, second), List.of(first), List.of(second, first)), indexed -> {
            List<List<String>> inOrder = load(mapperService, indexed, results, 2, true);
            List<ParentDoc> reversed = new ArrayList<>(indexed.parents());
            Collections.reverse(reversed);
            List<List<String>> outOfOrder = new ArrayList<>(load(mapperService, indexed, FIELD, results, 2, true, reversed));
            Collections.reverse(outOfOrder);

            assertThat(outOfOrder, equalTo(inOrder));
            assertThat(inOrder, equalTo(dslRows(mapperService, indexed, FIELD, results, 2, true)));
            assertThat(inOrder.get(0), equalTo(List.of("one", "two")));
            assertThat(inOrder.get(1), equalTo(List.of("four", "three")));
        });
    }

    /**
     * Ingest keys the chunks of a {@code semantic_text} multi-field by its parent's path in {@code _source}, not by the multi-field's own
     * name, and a multi-field has no {@code copy_to}. They are still its own chunks.
     */
    public void testMultiFieldKeepsItsOwnChunks() throws IOException {
        String multiField = "article.semantic";
        var mapperService = createMapperService(
            false,
            toJson(
                Map.of(
                    "_doc",
                    Map.of("properties", Map.of("article", Map.of("type", "text", "fields", Map.of("semantic", denseField("float", null)))))
                )
            )
        );
        BytesReference doc = doc("article", multiField, "float-endpoint", denseModelSettings("float"), chunksWithBest(0));
        var results = denseResults(1, 0.5, 0.25, 0);

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(
                load(mapperService, indexed, multiField, results, 2, true, indexed.parents()),
                equalTo(rows(NUM_DOCS, "one", "two"))
            );
        });
        assertMatchesDsl(mapperService, doc, multiField, results, 4);
    }

    /**
     * With the original values in binary doc values and nothing copied in, the loader asks for no stored fields and never touches
     * {@code _source}.
     */
    public void testOriginalValuesFromDocValuesNeedNoSource() throws IOException {
        Settings synthetic = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .build();
        var mapperService = createMapperService(
            synthetic,
            toJson(Map.of("_doc", Map.of("properties", Map.of(FIELD, denseField("float", null)))))
        );
        var results = denseResults(1, 0.5, 0.25, 0);

        withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), NUM_DOCS, indexed -> {
            assertThat(
                chunksLoader(mapperService, FIELD, results, 2, true).rowStrideStoredFieldSpec(),
                equalTo(StoredFieldsSpec.NO_REQUIREMENTS)
            );
            assertThat(
                load(mapperService, indexed, FIELD, results, 2, true, indexed.parents(), false),
                equalTo(rows(NUM_DOCS, "one", "two"))
            );
            assertThat(dslRows(mapperService, indexed, FIELD, results, 2, true), equalTo(rows(NUM_DOCS, "one", "two")));
        });
    }

    /**
     * Sparse token pruning compares a token with the whole shard. In the second segment's parent the two chunks differ only in a token
     * that the shard keeps and that segment alone would prune, so the top chunk shows which statistics the loader used.
     */
    public void testSparsePruningUsesTheStatisticsOfTheWholeShard() throws IOException {
        Map<String, Object> sparse = new LinkedHashMap<>();
        sparse.put("type", "semantic_text");
        sparse.put("inference_id", ".elser-2-elasticsearch");
        sparse.put("model_settings", Map.of("task_type", "sparse_embedding"));
        sparse.put(
            "index_options",
            Map.of(
                "sparse_vector",
                Map.of("prune", true, "pruning_config", Map.of("tokens_freq_ratio_threshold", 1, "tokens_weight_threshold", 0.5))
            )
        );
        var mapperService = createMapperService(false, mapping(sparse));
        String settings = """
            { "task_type": "sparse_embedding" }""";
        // In this segment "two" scores higher only through the token "target"
        BytesReference withTarget = doc(FIELD, FIELD, ".elser-2-elasticsearch", settings, """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0, "target": 0.2 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 0.9, "target": 1.0 } }""");
        BytesReference withoutTarget = doc(FIELD, FIELD, ".elser-2-elasticsearch", settings, """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 1.0 } }""");
        var results = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("anchor", 1f), new WeightedToken("target", 0.4f)),
            false
        );

        withSegments(mapperService, List.of(List.of(withTarget), List.of(withoutTarget)), indexed -> {
            List<List<String>> expected = List.of(List.of("two"), List.of("one"));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 1, true), equalTo(expected));
        });
    }

    /** A deleted parent, with its chunks, between two live ones: the live parents must not see its chunks. */
    public void testDeletedParentBetweenLiveParents() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference first = smallDoc("float", chunksWithBest(0));
        BytesReference deleted = smallDoc("float", chunksWithBest(3));
        BytesReference last = smallDoc("float", chunksWithBest(2));
        var results = denseResults(1, 0, 0, 0);

        withSegments(mapperService, List.of(List.of(first, deleted, last)), Set.of(1), indexed -> {
            assertThat(indexed.parents(), hasSize(2));
            List<List<String>> expected = List.of(List.of("one"), List.of("three"));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 100, false).get(1), equalTo(List.of("one", "two", "three", "four")));
        });
    }

    /** The chunks of a {@code copy_to} source are read from that source, and rank against the chunks of the field's own value. */
    public void testCopyToSourceChunks() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        var results = denseResults(1, 0, 0, 0);
        List<String> warnings = new ArrayList<>();

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            for (int numChunks : new int[] { 1, 3, 100 }) {
                for (boolean scoreOrder : new boolean[] { true, false }) {
                    BlockLoader loader = chunksLoader(mapperService, FIELD, results, numChunks, scoreOrder, 0, (t, m) -> warnings.add(m));
                    List<List<String>> actual = readRows(loader, mapperService, indexed.parents(), true);
                    assertThat(actual, equalTo(dslRows(mapperService, indexed, FIELD, results, numChunks, scoreOrder)));
                }
            }
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
            assertThat(
                load(mapperService, indexed, results, 100, false),
                equalTo(rows(NUM_DOCS, "one", "two three", "four", "alpha beta", "gamma", "delta"))
            );
        });
        assertThat(warnings, empty());
    }

    /**
     * The binary store of the original values never holds {@code copy_to} values, so with one the loader must still ask for
     * {@code _source}, read the copied chunks from it and the field's own chunks from the store.
     */
    public void testCopyToSourceWithOriginalValuesFromDocValues() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping("keyword"));
        var results = denseResults(1, 0, 0, 0);

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            var fieldInfos = indexed.parents().getFirst().leaf().reader().getFieldInfos();
            assertNotNull("the original values are in doc values", fieldInfos.fieldInfo(FIELD + ".input"));
            assertThat(
                chunksLoader(mapperService, FIELD, results, 3, true).rowStrideStoredFieldSpec(),
                equalTo(StoredFieldsSpec.NEEDS_SOURCE)
            );
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        });
    }

    /** Offsets count across all the values of a field, with one character between them, for the field and for its sources alike. */
    public void testMultivaluedFieldAndCopyToSource() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        var results = denseResults(1, 0, 0, 0);
        BytesReference doc = docWithSources(
            Map.of("title", List.of("alpha beta", "gamma delta"), FIELD, List.of("one two", "three four")),
            // No chunk spans two values, as ingest never makes one
            List.of(
                Map.entry(
                    FIELD,
                    String.join(
                        ",",
                        chunk(0, 3, "[0, 1, 0, 0]"),
                        chunk(4, 7, "[0.5, 0.5, 0, 0]"),
                        chunk(8, 13, "[0, 0, 1, 0]"),
                        chunk(14, 18, "[0, 0, 0, 1]")
                    )
                ),
                Map.entry(
                    "title",
                    String.join(
                        ",",
                        chunk(0, 5, "[1, 0, 0, 0]"),
                        chunk(6, 10, "[0.8, 0.2, 0, 0]"),
                        chunk(11, 16, "[0, 0, 1, 0]"),
                        chunk(17, 22, "[0, 0, 0, 1]")
                    )
                )
            )
        );

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(
                load(mapperService, indexed, results, 100, false),
                equalTo(rows(NUM_DOCS, "one", "two", "three", "four", "alpha", "beta", "gamma", "delta"))
            );
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha", "beta", "two")));
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(dslRows(mapperService, indexed, FIELD, results, 3, true)));
        });
    }

    /** Documents indexed before and after chunking settings changed have different chunks; each row has its own. */
    public void testDocumentsChunkedDifferently() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference coarse = smallDoc("float", """
            { "start_offset": 0, "end_offset": 7, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 8, "end_offset": 18, "embeddings": [0, 1, 0, 0] }""");
        BytesReference fine = smallDoc("float", chunksWithBest(2));
        var results = denseResults(1, 0, 0, 0);

        withSegments(mapperService, List.of(List.of(coarse), List.of(fine, coarse)), indexed -> {
            List<List<String>> expected = List.of(
                List.of("one two", "three four"),
                List.of("one", "two", "three", "four"),
                List.of("one two", "three four")
            );
            assertThat(load(mapperService, indexed, results, 100, false), equalTo(expected));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 100, false), equalTo(expected));
            assertThat(
                load(mapperService, indexed, results, 1, true),
                equalTo(List.of(List.of("one two"), List.of("three"), List.of("one two")))
            );
        });
    }

    /** {@code num_words} cuts every chunk of a row, and only those that are longer. */
    public void testNumWords() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 7, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 8, "end_offset": 18, "embeddings": [0, 1, 0, 0] }""");
        var results = denseResults(1, 0, 0, 0);

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            for (var expected : Map.of(0, List.of("one two", "three four"), 1, List.of("one", "three"), 2, List.of("one two", "three four"))
                .entrySet()) {
                BlockLoader loader = chunksLoader(mapperService, FIELD, results, 2, true, expected.getKey(), null);
                assertThat(
                    "num_words=" + expected.getKey(),
                    readRows(loader, mapperService, indexed.parents(), true).getFirst(),
                    equalTo(expected.getValue())
                );
            }
            BlockLoader longer = chunksLoader(mapperService, FIELD, results, 2, true, 100, null);
            assertThat(readRows(longer, mapperService, indexed.parents(), true), equalTo(rows(NUM_DOCS, "one two", "three four")));
        });
    }

    /** The original value, not just the chunk cut from it, is charged: a huge value trips the breaker although the chunk is tiny. */
    public void testBreakerTripsOnAHugeOriginalValueWithASmallChunk() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(Map.of(FIELD, huge), List.of(Map.entry(FIELD, chunk(0, 4, "[1, 0, 0, 0]"))));

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            expectThrows(
                CircuitBreakingException.class,
                () -> readFirstRow(chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true), mapperService, indexed, breaker)
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Values loaded before the one that trips the breaker are released too. */
    public void testBreakerTripsOnASecondSourceAndReleasesTheFirst() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(
            Map.of("title", huge, FIELD, TEXT),
            List.of(Map.entry(FIELD, chunk(0, 3, "[1, 0, 0, 0]")), Map.entry("title", chunk(0, 4, "[0, 1, 0, 0]")))
        );

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            expectThrows(
                CircuitBreakingException.class,
                () -> readFirstRow(chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 2, true), mapperService, indexed, breaker)
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Rows that fit leave nothing reserved. */
    public void testBreakerIsReleasedAfterRowsThatFit() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 3, true);
            assertThat(readFirstRow(loader, mapperService, indexed, breaker), equalTo(List.of("alpha beta", "gamma", "two three")));
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * A value that is one chunk of several megabytes trips the breaker, already when the value is loaded (the value is charged before
     * the chunk is appended), and the failure is not turned into another one.
     */
    public void testBreakerTripsOnAHugeChunkAndEverythingIsReleased() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(Map.of(FIELD, huge), List.of(Map.entry(FIELD, chunk(0, huge.length(), "[1, 0, 0, 0]"))));
        var results = denseResults(1, 0, 0, 0);

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, results, 1, true);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            LeafReaderContext leaf = indexed.parents().getFirst().leaf();
            try (
                var reader = loader.rowStrideReader(breaker, leaf);
                var builder = new ChargingBuilder(loader.builder(TestBlock.factory(), 1), breaker)
            ) {
                var fields = storedFields(mapperService, leaf, true);
                fields.advanceTo(indexed.parents().getFirst().localDocId());
                expectThrows(CircuitBreakingException.class, () -> reader.read(indexed.parents().getFirst().localDocId(), fields, builder));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Only the vectors' field is granted besides the field itself, so the chunks are hidden and so are the rows. */
    public void testHiddenChunksGiveNullAndOneWarning() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGranted(mapperService, copyToDoc(), 3, true, warnings, FIELD, "title");

        assertThat(rows, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));
    }

    /** The chunks of a source that is not granted are skipped, the next best fill the row, and the loss is reported once. */
    public void testChunksOfAHiddenCopyToSourceAreSkipped() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGranted(mapperService, copyToDoc(), 3, true, warnings, FIELD, FIELD + ".*");

        assertThat(rows, equalTo(rows(NUM_DOCS, "two three", "one", "four")));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));
    }

    /** With every source granted nothing is skipped and nothing is reported. */
    public void testGrantedFieldsAreLoadedWithoutAWarning() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGranted(mapperService, copyToDoc(), 3, true, warnings, FIELD, FIELD + ".*", "title");

        assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        assertThat(warnings, empty());
    }

    /** The binary store of the original values is a field of its own that security can hide while the chunks stay visible. */
    public void testHiddenOriginalValuesGiveNullAndOneWarning() throws IOException {
        var mapperService = createMapperService(
            syntheticSource(),
            toJson(Map.of("_doc", Map.of("properties", Map.of(FIELD, denseField("float", null)))))
        );
        BytesReference doc = smallDoc("float", chunksWithBest(0));
        List<String> warnings = new ArrayList<>();

        var hidden = loadGranted(mapperService, doc, 2, false, warnings, FIELD, FIELD + ".inference.*");

        assertThat(hidden, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));

        warnings.clear();
        var granted = loadGranted(mapperService, doc, 2, false, warnings, FIELD, FIELD + ".*");

        assertThat(granted, equalTo(rows(NUM_DOCS, "one", "two")));
        assertThat(warnings, empty());
    }

    /**
     * Reads {@code NUM_DOCS} copies of {@code doc} through a reader that security wraps to grant only the given fields, against
     * {@code [1, 0, 0, 0]}, collecting the loader's warnings.
     */
    private List<List<String>> loadGranted(
        MapperService mapperService,
        BytesReference doc,
        int numChunks,
        boolean sourceAllowed,
        List<String> warnings,
        String... granted
    ) throws IOException {
        List<List<String>> rows = new ArrayList<>();
        withSegments(mapperService, List.of(Collections.nCopies(NUM_DOCS, doc)), Set.of(), grant(mapperService, granted), indexed -> {
            BlockLoader loader = chunksLoader(
                mapperService,
                FIELD,
                denseResults(1, 0, 0, 0),
                numChunks,
                true,
                0,
                (t, m) -> warnings.add(m)
            );
            rows.addAll(readRows(loader, mapperService, indexed.parents(), sourceAllowed));
        });
        return rows;
    }

    public void testLegacyFormatIsNullWithAWarning() throws IOException {
        var mapperService = createMapperService(true, mapping(denseField("float", null)));
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD);
        assertTrue(fieldType.useLegacyFormat());
        List<String> warnings = new ArrayList<>();
        var config = chunksConfig(3, true, null);

        assertSame(
            ConstantNull.INSTANCE,
            fieldType.blockLoader(blockLoaderContext(mapperService, config, (type, message) -> warnings.add(message)))
        );
        assertThat(
            warnings,
            equalTo(
                List.of(
                    "TOP_SEMANTIC_CHUNKS returns null for index ["
                        + mapperService.index().getName()
                        + "]: it uses the legacy semantic_text format. Reindex it to get stored chunks."
                )
            )
        );
        assertSame(ConstantNull.INSTANCE, fieldType.blockLoader(blockLoaderContext(mapperService, config, null)));
    }

    public void testReaderIsNotReusedOnAnotherThread() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] }""");

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true);
            try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), indexed.parents().getFirst().leaf())) {
                assertTrue(reader.canReuse(0));
                AtomicBoolean reusableElsewhere = new AtomicBoolean(true);
                Thread other = new Thread(() -> reusableElsewhere.set(reader.canReuse(0)));
                other.start();
                safeJoin(other);
                assertFalse(reusableElsewhere.get());
            }
        });
    }

    public void testLoaderDescription() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        var results = denseResults(1, 0, 0, 0);

        BlockLoader byScore = chunksLoader(mapperService, FIELD, results, 3, true);
        assertThat(byScore.toString(), equalTo("SemanticChunksBlockLoader[" + FIELD + ", 3, score]"));
        assertThat(
            chunksLoader(mapperService, FIELD, results, 5, false).toString(),
            equalTo("SemanticChunksBlockLoader[" + FIELD + ", 5, none]")
        );
        assertNull(byScore.columnAtATimeReader(null));
        assertThat("original values come from _source", byScore.rowStrideStoredFieldSpec(), equalTo(StoredFieldsSpec.NEEDS_SOURCE));
    }

    public void testLoaderNeedsAResolvedQuery() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] }""");
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD);
        BlockLoader unresolved = fieldType.blockLoader(blockLoaderContext(mapperService, chunksConfig(3, true, null), null));

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            var e = expectThrows(
                IllegalStateException.class,
                () -> unresolved.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), indexed.parents().getFirst().leaf())
            );
            assertThat(e.getMessage(), containsString("no resolved query"));
        });
    }

    public void testOnlyTheChunksConfigIsSupported() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        var fieldType = mapperService.mappingLookup().getFieldType(FIELD);
        var preference = MappedFieldType.FieldExtractPreference.NONE;
        var otherConfig = new BlockLoaderFunctionConfig.JustFunction(BlockLoaderFunctionConfig.Function.LENGTH);

        assertTrue(fieldType.supportsBlockLoaderConfig(chunksConfig(3, true, null), preference));
        assertFalse(fieldType.supportsBlockLoaderConfig(otherConfig, preference));
    }

    /**
     * Opt-in ({@code -Dtests.bench=true}): times the loader against the DSL highlighter's per-hit path over the same documents and
     * logs the mean and median time per row, timing the two paths alternately.
     * The loader time includes its one-time reader setup, the DSL time its one-time leaf query build.
     */
    public void testSemanticChunksLoaderBenchmark() throws IOException {
        assumeTrue("loader benchmark", Booleans.parseBoolean(System.getProperty("tests.bench"), false));
        List<String> table = new ArrayList<>();
        table.add(
            Strings.format(
                "%-9s %10s %10s %12s %12s %6s %12s %12s %6s",
                "embedding",
                "chunks/doc",
                "num_chunks",
                "loader mean",
                "dsl mean",
                "ratio",
                "loader med",
                "dsl med",
                "ratio"
            )
        );
        for (boolean dense : new boolean[] { true, false }) {
            for (int chunksPerDoc : new int[] { 1, 10, 100 }) {
                var mapperService = createMapperService(false, mapping(dense ? denseField("float", null) : sparseField()));
                InferenceResults results = dense ? denseResults(1, 0.5, 0.25, 0.125) : sparseQuery();
                withIndexedDocs(mapperService, benchmarkDoc(dense, chunksPerDoc), BENCHMARK_DOCS, indexed -> {
                    for (int numChunks : new int[] { 1, 5 }) {
                        CheckedSupplier<List<List<String>>, IOException> loader = () -> load(
                            mapperService,
                            indexed,
                            FIELD,
                            results,
                            numChunks,
                            true,
                            indexed.parents()
                        );
                        CheckedSupplier<List<List<String>>, IOException> dsl = () -> dslRows(
                            mapperService,
                            indexed,
                            FIELD,
                            results,
                            numChunks,
                            true
                        );
                        List<List<String>> expected = dsl.get();
                        assertThat(expected.getFirst(), hasSize(Math.min(numChunks, chunksPerDoc)));
                        assertThat(loader.get(), equalTo(expected));
                        double[][] nanos = nanosPerRow(loader, dsl);
                        table.add(
                            Strings.format(
                                "%-9s %10d %10d %12.0f %12.0f %6.2f %12.0f %12.0f %6.2f",
                                dense ? "dense" : "sparse",
                                chunksPerDoc,
                                numChunks,
                                nanos[0][0],
                                nanos[1][0],
                                nanos[0][0] / nanos[1][0],
                                nanos[0][1],
                                nanos[1][1],
                                nanos[0][1] / nanos[1][1]
                            )
                        );
                    }
                });
            }
        }
        logger.info("TOP_SEMANTIC_CHUNKS loader benchmark, {} documents per cell:\n{}", BENCHMARK_DOCS, String.join("\n", table));
    }

    private static final int BENCHMARK_DOCS = 1_000;

    /**
     * Mean and median nanoseconds per row for each of the two paths, each reading all {@link #BENCHMARK_DOCS} rows per call. Both paths
     * are warmed up together and timed alternately, so neither always runs first after the index was built and absorbs its JIT and GC.
     */
    private static double[][] nanosPerRow(CheckedSupplier<?, IOException> first, CheckedSupplier<?, IOException> second)
        throws IOException {
        for (int i = 0; i < 5; i++) {
            first.get();
            second.get();
        }
        int iterations = 20;
        long[][] nanos = new long[2][iterations];
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            first.get();
            nanos[0][i] = System.nanoTime() - start;
            start = System.nanoTime();
            second.get();
            nanos[1][i] = System.nanoTime() - start;
        }
        double[][] perRow = new double[2][2];
        for (int path = 0; path < 2; path++) {
            Arrays.sort(nanos[path]);
            perRow[path][0] = (double) LongStream.of(nanos[path]).sum() / iterations / BENCHMARK_DOCS;
            perRow[path][1] = (nanos[path][iterations / 2 - 1] + nanos[path][iterations / 2]) / 2.0 / BENCHMARK_DOCS;
        }
        return perRow;
    }

    private static Map<String, Object> sparseField() {
        return Map.of(
            "type",
            "semantic_text",
            "inference_id",
            ".elser-2-elasticsearch",
            "model_settings",
            Map.of("task_type", "sparse_embedding")
        );
    }

    private static TextExpansionResults sparseQuery() {
        List<WeightedToken> tokens = IntStream.range(0, 10).mapToObj(i -> new WeightedToken("t" + i, 1f - i / 10f)).toList();
        return new TextExpansionResults(DEFAULT_RESULTS_FIELD, tokens, false);
    }

    /** A document of {@code chunks} one-word chunks with random embeddings: 4 dense dimensions, or 5 of 50 sparse tokens. */
    private BytesReference benchmarkDoc(boolean dense, int chunks) {
        StringBuilder text = new StringBuilder();
        List<String> chunkJson = new ArrayList<>();
        for (int i = 0; i < chunks; i++) {
            int start = text.length();
            text.append("word").append(i);
            String embeddings;
            if (dense) {
                embeddings = Strings.format("[%f, %f, %f, 1]", random().nextFloat(), random().nextFloat(), random().nextFloat());
            } else {
                Map<String, Float> tokens = new LinkedHashMap<>();
                for (int t = 0; t < 5; t++) {
                    tokens.put("t" + random().nextInt(50), 0.1f + random().nextFloat());
                }
                embeddings = tokens.entrySet().stream().map(e -> "\"" + e.getKey() + "\":" + e.getValue()).collect(joining(",", "{", "}"));
            }
            chunkJson.add(chunk(start, text.length(), embeddings));
            text.append(' ');
        }
        String settings = dense ? denseModelSettings("float") : "{ \"task_type\": \"sparse_embedding\" }";
        String inferenceId = dense ? "float-endpoint" : ".elser-2-elasticsearch";
        return doc(FIELD, FIELD, inferenceId, settings, String.join(",", chunkJson), text.toString().strip());
    }

    /** Compares the loader with the DSL for several {@code num_chunks} and both orders; {@code chunksPerDoc} guards against empty rows. */
    private void assertMatchesDsl(
        MapperService mapperService,
        BytesReference doc,
        String fieldName,
        InferenceResults results,
        int chunksPerDoc
    ) throws IOException {
        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            for (int numChunks : new int[] { 1, 3, 100 }) {
                for (boolean scoreOrder : new boolean[] { true, false }) {
                    List<List<String>> expected = dslRows(mapperService, indexed, fieldName, results, numChunks, scoreOrder);
                    List<List<String>> actual = load(mapperService, indexed, fieldName, results, numChunks, scoreOrder, indexed.parents());
                    String description = "[" + fieldName + "] num_chunks=" + numChunks + " score order=" + scoreOrder;
                    assertThat(description, expected.getFirst(), hasSize(Math.min(numChunks, chunksPerDoc)));
                    assertThat(description, actual, equalTo(expected));
                }
            }
        });
    }

    /** Reads the first parent's row, charging the chunks to {@code breaker} as ES|QL does. */
    private static List<String> readFirstRow(BlockLoader loader, MapperService mapperService, IndexedDocs indexed, CircuitBreaker breaker)
        throws IOException {
        ParentDoc parent = indexed.parents().getFirst();
        try (
            var reader = loader.rowStrideReader(breaker, parent.leaf());
            var builder = new ChargingBuilder(loader.builder(TestBlock.factory(), 1), breaker)
        ) {
            var fields = storedFields(mapperService, parent.leaf(), true);
            fields.advanceTo(parent.localDocId());
            reader.read(parent.localDocId(), fields, builder);
            return texts(((TestBlock) builder.build()).get(0));
        }
    }

    private List<List<String>> load(MapperService mapperService, IndexedDocs indexed, InferenceResults results, int k, boolean score)
        throws IOException {
        return load(mapperService, indexed, FIELD, results, k, score, indexed.parents());
    }

    private List<List<String>> load(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder,
        List<ParentDoc> parents
    ) throws IOException {
        return load(mapperService, indexed, fieldName, results, numChunks, scoreOrder, parents, true);
    }

    /**
     * Reads the parents in the given order, one reader per segment; each entry is a row's chunk texts or {@code null}. Without
     * {@code sourceAllowed} reading the {@code _source} fails the test.
     */
    private List<List<String>> load(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder,
        List<ParentDoc> parents,
        boolean sourceAllowed
    ) throws IOException {
        return readRows(chunksLoader(mapperService, fieldName, results, numChunks, scoreOrder), mapperService, parents, sourceAllowed);
    }

    private List<List<String>> readRows(BlockLoader loader, MapperService mapperService, List<ParentDoc> parents, boolean sourceAllowed)
        throws IOException {
        Map<LeafReaderContext, BlockLoader.RowStrideReader> readers = new IdentityHashMap<>();
        Map<LeafReaderContext, BlockLoaderStoredFieldsFromLeafLoader> storedFields = new IdentityHashMap<>();
        List<List<String>> rows = new ArrayList<>();
        try {
            for (ParentDoc parent : parents) {
                LeafReaderContext leaf = parent.leaf();
                if (readers.containsKey(leaf) == false) {
                    readers.put(leaf, loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(100)), leaf));
                    storedFields.put(leaf, storedFields(mapperService, leaf, sourceAllowed));
                }
                BlockLoaderStoredFieldsFromLeafLoader fields = storedFields.get(leaf);
                fields.advanceTo(parent.localDocId());
                BlockLoader.Builder builder = loader.builder(TestBlock.factory(), 1);
                readers.get(leaf).read(parent.localDocId(), fields, builder);
                rows.add(texts(((TestBlock) builder.build()).get(0)));
            }
        } finally {
            readers.values().forEach(BlockLoader.RowStrideReader::close);
        }
        return rows;
    }

    /** The highlighter's steps, as {@code SemanticTextHighlighter} runs them. */
    private List<List<String>> dslRows(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder
    ) throws IOException {
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        List<Query> queries = dslLeafQueries(indexed.context(), fieldType, results);
        // The fetch phase creates its leaf loaders once per leaf and advances them for each hit
        Map<LeafReaderContext, BlockLoaderStoredFieldsFromLeafLoader> storedFieldsByLeaf = new IdentityHashMap<>();
        List<List<String>> rows = new ArrayList<>();
        for (ParentDoc parent : indexed.parents()) {
            List<OffsetAndScore> chunks = queries.isEmpty()
                ? List.of()
                : SemanticTextChunkUtils.extractOffsetAndScores(
                    indexed.context(),
                    parent.leaf().reader(),
                    fieldType,
                    parent.localDocId(),
                    queries
                );
            if (chunks.isEmpty()) {
                rows.add(null);
                continue;
            }
            chunks.sort(Comparator.comparingDouble(OffsetAndScore::score).reversed());
            int size = Math.min(chunks.size(), numChunks);
            if (scoreOrder == false) {
                chunks = chunks.subList(0, size);
                chunks.sort(Comparator.comparingInt(OffsetAndScore::index));
            }
            BlockLoaderStoredFieldsFromLeafLoader fields = storedFieldsByLeaf.get(parent.leaf());
            if (fields == null) {
                fields = storedFields(mapperService, parent.leaf(), true);
                storedFieldsByLeaf.put(parent.leaf(), fields);
            }
            fields.advanceTo(parent.localDocId());
            Map<String, SemanticFieldContent> contents = new HashMap<>();
            List<String> texts = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                var offset = chunks.get(i).offset();
                if (contents.containsKey(offset.field()) == false) {
                    var sourceType = mapperService.mappingLookup().getFieldType(offset.field());
                    contents.put(
                        offset.field(),
                        SemanticFieldContent.load(sourceType, indexed.context(), parent.leaf(), fields.source(), parent.localDocId())
                    );
                }
                texts.add((String) contents.get(offset.field()).resolve(offset));
            }
            rows.add(texts);
        }
        return rows;
    }

    private static BlockLoaderStoredFieldsFromLeafLoader storedFields(
        MapperService mapperService,
        LeafReaderContext leaf,
        boolean sourceAllowed
    ) throws IOException {
        SourceLoader sourceLoader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
        StoredFieldsSpec spec = new StoredFieldsSpec(true, false, sourceLoader.requiredStoredFields());
        var storedFieldLoader = StoredFieldLoader.fromSpec(spec).getLoader(leaf, null);
        var leafSourceLoader = sourceLoader.leaf(leaf, null);
        if (sourceAllowed) {
            return new BlockLoaderStoredFieldsFromLeafLoader(storedFieldLoader, leafSourceLoader);
        }
        return new BlockLoaderStoredFieldsFromLeafLoader(storedFieldLoader, leafSourceLoader) {
            @Override
            public Source source() {
                throw new AssertionError("the loader must not read _source");
            }
        };
    }

    private static List<String> texts(Object block) {
        if (block == null) {
            return null;
        }
        if (block instanceof BytesRef single) {
            return List.of(single.utf8ToString());
        }
        return ((List<?>) block).stream().map(value -> ((BytesRef) value).utf8ToString()).toList();
    }

    private BlockLoader chunksLoader(
        MapperService mapperService,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean score
    ) {
        return chunksLoader(mapperService, fieldName, results, numChunks, score, 0, null);
    }

    private BlockLoader chunksLoader(
        MapperService mapperService,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean score,
        int numWords,
        Warnings warnings
    ) {
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(fieldName);
        QueryBuilder rewritten = new InterceptedInferenceMatchQueryBuilder(
            new MatchQueryBuilder(fieldName, "query"),
            Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, fieldType.getSearchInferenceId()), results)
        );
        return fieldType.blockLoader(blockLoaderContext(mapperService, chunksConfig(numChunks, score, numWords, rewritten), warnings));
    }

    private static SemanticChunks chunksConfig(int numChunks, boolean scoreOrder, QueryBuilder rewritten) {
        return chunksConfig(numChunks, scoreOrder, 0, rewritten);
    }

    private static SemanticChunks chunksConfig(int numChunks, boolean scoreOrder, int numWords, QueryBuilder rewritten) {
        return new SemanticChunks(FIELD, numChunks, scoreOrder, numWords, "query", rewritten, null);
    }

    private static BlockLoaderContext blockLoaderContext(MapperService mapperService, SemanticChunks config, Warnings warnings) {
        return new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {
            @Override
            public BlockLoaderFunctionConfig blockLoaderFunctionConfig() {
                return config;
            }

            @Override
            public Warnings warnings() {
                return warnings;
            }
        };
    }

    private static MlDenseEmbeddingResults denseResults(double... values) {
        return new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, values, false);
    }

    /** A {@code text_embedding} field of 4 dimensions whose endpoint is named after the element type. */
    private static Map<String, Object> denseField(String elementType, String indexOptionsType) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("type", "semantic_text");
        field.put("inference_id", elementType + "-endpoint");
        field.put(
            "model_settings",
            Map.of(
                "task_type",
                "text_embedding",
                "dimensions",
                dims(elementType),
                "similarity",
                similarity(elementType),
                "element_type",
                elementType
            )
        );
        if (indexOptionsType != null) {
            field.put("index_options", Map.of("dense_vector", Map.of("type", indexOptionsType)));
        }
        return field;
    }

    private static String mapping(Map<String, Object> field) throws IOException {
        return toJson(Map.of("_doc", Map.of("properties", Map.of("other", Map.of("type", "text"), FIELD, field))));
    }

    /** A document whose {@link #FIELD} holds {@link #TEXT}, split into the given chunks, a list of JSON objects. */
    private static BytesReference smallDoc(String elementType, String chunks) {
        return doc(FIELD, FIELD, elementType + "-endpoint", denseModelSettings(elementType), chunks);
    }

    private static String denseModelSettings(String elementType) {
        return Strings.format(
            """
                { "task_type": "text_embedding", "dimensions": %d, "similarity": "%s", "element_type": "%s" }""",
            dims(elementType),
            similarity(elementType),
            elementType
        );
    }

    /** Two bytes make 16 {@code bit} dimensions; the other element types have 4. */
    private static int dims(String elementType) {
        return elementType.equals("bit") ? 16 : 4;
    }

    /** A {@code bit} vector only supports {@code l2_norm}. */
    private static String similarity(String elementType) {
        return elementType.equals("bit") ? "l2_norm" : "cosine";
    }

    /** The four chunks of {@link #TEXT}, in which only the one at {@code best} points the way {@code [1, 0, 0, 0]} does. */
    private static String chunksWithBest(int best) {
        int[][] bounds = { { 0, 3 }, { 4, 7 }, { 8, 13 }, { 14, 18 } };
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < bounds.length; i++) {
            chunks.add(
                Strings.format(
                    """
                        { "start_offset": %d, "end_offset": %d, "embeddings": %s }""",
                    bounds[i][0],
                    bounds[i][1],
                    i == best ? "[1, 0, 0, 0]" : "[0, 1, 0, 0]"
                )
            );
        }
        return String.join(",\n", chunks);
    }

    private static List<List<String>> rows(int numRows, String... texts) {
        return Collections.nCopies(numRows, List.of(texts));
    }

    /**
     * A document whose {@code sourceField} holds {@link #TEXT}, with {@code chunks} (a list of JSON objects) for the semantic field
     * {@code fieldName} keyed by {@code sourceField}, as ingest keys them.
     */
    private static BytesReference doc(String sourceField, String fieldName, String inferenceId, String modelSettings, String chunks) {
        return doc(sourceField, fieldName, inferenceId, modelSettings, chunks, TEXT);
    }

    private static BytesReference doc(
        String sourceField,
        String fieldName,
        String inferenceId,
        String modelSettings,
        String chunks,
        String text
    ) {
        return new BytesArray(Strings.format("""
            {
              "%s": "%s",
              "_inference_fields": {
                "%s": {
                  "inference": {
                    "inference_id": "%s",
                    "model_settings": %s,
                    "chunks": { "%s": [ %s ] }
                  }
                }
              }
            }""", sourceField, text, fieldName, inferenceId, modelSettings, sourceField, chunks));
    }

    /**
     * The sample document with the article held by the semantic field itself, instead of by a {@code body} field copied into it, so
     * that the chunks' offsets refer to the field's own values.
     */
    @SuppressWarnings("unchecked")
    private static BytesReference ownTextSampleDoc(String fieldName) throws IOException {
        Map<String, Object> sample = XContentHelper.convertToMap(readSampleDoc(false), false, XContentType.JSON).v2();
        var inferenceFields = (Map<String, Map<String, Map<String, Object>>>) sample.get("_inference_fields");
        Map<String, Object> inference = new LinkedHashMap<>(inferenceFields.get(fieldName).get("inference"));
        var chunks = (Map<String, Object>) inference.get("chunks");
        inference.put("chunks", Map.of(fieldName, chunks.get("body")));
        return new BytesArray(
            toJson(Map.of(fieldName, sample.get("body"), "_inference_fields", Map.of(fieldName, Map.of("inference", inference))))
        );
    }

    private static final String HIDDEN_WARNING = "TOP_SEMANTIC_CHUNKS skipped chunks of ["
        + FIELD
        + "] that the user is not allowed to read";

    /** {@code title} is a {@code copy_to} source of the semantic field. */
    private static String copyToMapping(String titleType) throws IOException {
        return toJson(
            Map.of(
                "_doc",
                Map.of("properties", Map.of("title", Map.of("type", titleType, "copy_to", FIELD), FIELD, denseField("float", null)))
            )
        );
    }

    private static Settings syntheticSource() {
        return Settings.builder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC).build();
    }

    /**
     * Wraps the index's reader as security does for a role granting only the given fields. Metadata fields are always granted. A field
     * counts as mapped when the mapping has it.
     */
    private static CheckedFunction<DirectoryReader, DirectoryReader, IOException> grant(MapperService mapperService, String... granted) {
        var permissions = new FieldPermissions(new FieldPermissionsDefinition(granted, null));
        return reader -> permissions.filter(
            reader,
            mapperService.getIndexSettings(),
            name -> mapperService.mappingLookup().getFieldType(name) != null
        );
    }

    /**
     * The semantic field holds {@code "one two three four"} in three chunks and its {@code copy_to} source {@code title} holds
     * {@code "alpha beta gamma delta"} in three more. Against {@code [1, 0, 0, 0]} they rank: "alpha beta", "gamma", "two three", then
     * "one", "four" and "delta" tied.
     */
    private static BytesReference copyToDoc() {
        return docWithSources(
            Map.of("title", "alpha beta gamma delta", FIELD, TEXT),
            List.of(Map.entry(FIELD, copyToChunks()), Map.entry("title", titleChunks()))
        );
    }

    private static String copyToChunks() {
        return String.join(",", chunk(0, 3, "[0, 1, 0, 0]"), chunk(4, 13, "[0.5, 0.5, 0, 0]"), chunk(14, 18, "[0, 0, 1, 0]"));
    }

    private static String titleChunks() {
        return String.join(",", chunk(0, 10, "[1, 0, 0, 0]"), chunk(11, 16, "[0.8, 0.2, 0, 0]"), chunk(17, 22, "[0, 0, 0, 1]"));
    }

    private static String chunk(int start, int end, String embeddings) {
        return Strings.format("""
            { "start_offset": %d, "end_offset": %d, "embeddings": %s }""", start, end, embeddings);
    }

    /**
     * A document with the given values for its source fields and, for each, the JSON objects of the chunks of {@link #FIELD} that
     * ingest keyed by it.
     */
    private static BytesReference docWithSources(Map<String, Object> values, List<Map.Entry<String, String>> chunksBySource) {
        Map<String, Object> chunks = new LinkedHashMap<>();
        for (var entry : chunksBySource) {
            chunks.put(entry.getKey(), parseJson("{ \"chunks\": [" + entry.getValue() + "] }").get("chunks"));
        }
        Map<String, Object> inference = Map.of(
            "inference_id",
            "float-endpoint",
            "model_settings",
            parseJson(denseModelSettings("float")),
            "chunks",
            chunks
        );
        Map<String, Object> doc = new LinkedHashMap<>(values);
        doc.put("_inference_fields", Map.of(FIELD, Map.of("inference", inference)));
        try {
            return new BytesArray(toJson(doc));
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Map<String, Object> parseJson(String json) {
        return XContentHelper.convertToMap(XContentType.JSON.xContent(), json, false);
    }

    /** Charges what is appended to a breaker, as the block builders of ES|QL do, and gives it back when closed. */
    private static class ChargingBuilder implements BlockLoader.BytesRefBuilder {
        private final BlockLoader.BytesRefBuilder delegate;
        private final CircuitBreaker breaker;
        private long reserved;

        ChargingBuilder(BlockLoader.Builder delegate, CircuitBreaker breaker) {
            this.delegate = (BlockLoader.BytesRefBuilder) delegate;
            this.breaker = breaker;
        }

        @Override
        public BlockLoader.BytesRefBuilder appendBytesRef(BytesRef value) {
            breaker.addEstimateBytesAndMaybeBreak(value.length, "test");
            reserved += value.length;
            delegate.appendBytesRef(value);
            return this;
        }

        @Override
        public BlockLoader.BytesRefBuilder appendBytesReference(BytesReference value) {
            return appendBytesRef(value.toBytesRef());
        }

        @Override
        public BlockLoader.Block build() {
            return delegate.build();
        }

        @Override
        public BlockLoader.Builder appendNull() {
            delegate.appendNull();
            return this;
        }

        @Override
        public BlockLoader.Builder beginPositionEntry() {
            delegate.beginPositionEntry();
            return this;
        }

        @Override
        public BlockLoader.Builder endPositionEntry() {
            delegate.endPositionEntry();
            return this;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-reserved);
            reserved = 0;
            delegate.close();
        }
    }

    private static String toJson(Map<String, ?> map) throws IOException {
        return Strings.toString(XContentFactory.jsonBuilder().map(map));
    }
}
