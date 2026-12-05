/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.Query;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.OffsetSourceFieldMapper.OffsetSource;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;

/**
 * On the same index, the chunk scores from {@link ChunkScoringQueries#build} must equal the ones from the queries the DSL highlighter
 * extracts from a semantic {@code match}: both are scored by {@link SemanticTextChunkUtils#extractOffsetAndScores}.
 */
public class ChunkScoringQueriesTests extends ChunkScoringTestCase {
    private static final String SPARSE_NO_PRUNE = "body-elser-no-prune";
    private static final String SPARSE_PRUNE = "body-elser-prune";
    private static final String E5_INT8_FLAT = "body-e5-int8_flat";
    private static final String E5_INT4_FLAT = "body-e5-int4_flat";
    private static final String E5_BBQ_HNSW_NO_RESCORE = "body-e5-bbq_hnsw-no-rescore";
    private static final String BYTES = "bytes";
    private static final String BITS = "bits";
    private static final String EMBEDDING_TASK = "embedding-task";
    private static final String FLAT_FLOAT = "flat-float";
    private static final String FLAT_BYTES = "flat-bytes";
    private static final String FLAT_BITS = "flat-bits";
    private static final String DISK_BBQ_BYTES = "disk-bbq-bytes";
    private static final String PRUNED_SPARSE = "pruned-sparse";
    private static final String NO_SETTINGS = "no-settings";
    private static final String SMALL = "small";
    private static final String ANCHOR = "anchor";
    private static final String TARGET = "target";
    private static final int NUM_DOCS = 2;
    private static final String SPARSE_SETTINGS = """
        { "task_type": "sparse_embedding" }""";
    /** Keeps a token only if it is rarer than the average, or weighs more than half the best token. */
    private static final Map<String, Object> PRUNE_BELOW_AVERAGE = Map.of(
        "prune",
        true,
        "pruning_config",
        Map.of("tokens_freq_ratio_threshold", 1, "tokens_weight_threshold", 0.5)
    );

    public void testDenseFloat() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertScoresMatchDsl(mapperService, readSampleDoc(false), SEMANTIC_FIELD_E5, denseFixtureResults());
    }

    public void testDenseFloatWithDiskBBQ() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertScoresMatchDsl(mapperService, readSampleDoc(false), SEMANTIC_FIELD_E5_DISK_BBQ, denseFixtureResults());
    }

    public void testDenseByte() throws IOException {
        var mapperService = createMapperService(false, smallMapping(BYTES, denseField("byte", 4, null)));
        BytesReference doc = smallDoc(BYTES, "byte-endpoint", denseSettings("byte", 4), "one two three", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-3, 4, -1, 2] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 1, 2, 3 }, false);

        List<OffsetAndScore> scores = assertScoresMatchDsl(mapperService, doc, BYTES, results);
        assertThat(scores.size(), equalTo(3));
        assertThat("the chunks score differently", new HashSet<>(scores.stream().map(OffsetAndScore::score).toList()).size(), equalTo(3));
    }

    /**
     * The codec scores {@code bit} vectors by Hamming distance: of the 16 bits, the first chunk differs from the query in 1 and the
     * second in 4.
     */
    public void testDenseBit() throws IOException {
        for (String indexOptionsType : new String[] { null, "hnsw" }) {
            var mapperService = createMapperService(false, smallMapping(BITS, denseField("bit", 16, indexOptionsType)));
            BytesReference doc = smallDoc(BITS, "bit-endpoint", denseSettings("bit", 16), "one two", """
                { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2] },
                { "start_offset": 4, "end_offset": 7, "embeddings": [3, 4] }""");
            var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 3 }, false);

            List<OffsetAndScore> scores = assertScoresMatchDsl(mapperService, doc, BITS, results);
            assertThat(scores.stream().map(OffsetAndScore::score).toList(), equalTo(List.of((16 - 1) / 16f, (16 - 4) / 16f)));
        }
    }

    /**
     * Without rescoring, the DSL scores chunks with the quantized vectors, and so must the helper. The fixture field's default
     * {@code bbq_hnsw} options rescore, so its chunks are scored with the raw vectors. The variants must score differently from it, or
     * the test would not notice a helper that ignores quantization.
     */
    public void testDenseFloatQuantizedWithoutRescore() throws IOException {
        // In a fixed order, so that a failure names the same variant on every run
        Map<String, Map<String, Object>> variants = new LinkedHashMap<>();
        variants.put(E5_INT8_FLAT, e5Field(Map.of("type", "int8_flat")));
        variants.put(E5_INT4_FLAT, e5Field(Map.of("type", "int4_flat")));
        variants.put(E5_BBQ_HNSW_NO_RESCORE, e5Field(Map.of("type", "bbq_hnsw", "rescore_vector", Map.of("oversample", 0))));
        var mapperService = createMapperService(false, mappingsWithVariants(variants));
        BytesReference doc = sampleDocWithVariants(SEMANTIC_FIELD_E5, variants.keySet());
        var results = denseFixtureResults();

        List<OffsetAndScore> rescored = assertScoresMatchDsl(mapperService, doc, SEMANTIC_FIELD_E5, results);
        for (String variant : variants.keySet()) {
            List<OffsetAndScore> quantized = assertScoresMatchDsl(mapperService, doc, variant, results);
            assertThat("[" + variant + "] is scored with its quantized vectors", quantized, not(equalTo(rescored)));
        }
    }

    /** {@code embedding} endpoints, which can embed more than text, produce dense vectors that are scored like text embeddings. */
    public void testDenseFloatWithEmbeddingTaskType() throws IOException {
        for (String indexOptionsType : new String[] { null, "flat" }) {
            var mapperService = createMapperService(
                false,
                smallMapping(EMBEDDING_TASK, denseField("embedding", "float", 4, indexOptionsType))
            );
            assertThat(semanticFieldType(mapperService, EMBEDDING_TASK).getModelSettings().taskType(), equalTo(TaskType.EMBEDDING));
            String settings = denseSettings("embedding", "float", 4, indexOptionsType);
            BytesReference doc = smallDoc(EMBEDDING_TASK, "float-endpoint", settings, "one two", """
                { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
                { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] }""");
            var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 0.5, 0, 0 }, false);

            assertScoresMatchDsl(mapperService, doc, EMBEDDING_TASK, results);
        }
    }

    public void testFlatDenseFloat() throws IOException {
        var mapperService = createMapperService(false, smallMapping(FLAT_FLOAT, denseField("float", 4, "flat")));
        BytesReference doc = smallDoc(FLAT_FLOAT, "float-endpoint", denseSettings("float", 4), "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 0.5, 0, 0 }, false);

        assertScoresMatchDsl(mapperService, doc, FLAT_FLOAT, results);
    }

    public void testFlatDenseByte() throws IOException {
        var mapperService = createMapperService(false, smallMapping(FLAT_BYTES, denseField("byte", 4, "flat")));
        BytesReference doc = smallDoc(FLAT_BYTES, "byte-endpoint", denseSettings("byte", 4), "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 1, 2, 3 }, false);

        List<OffsetAndScore> scores = assertScoresMatchDsl(mapperService, doc, FLAT_BYTES, results);
        assertThat("the chunks score differently", new HashSet<>(scores.stream().map(OffsetAndScore::score).toList()).size(), equalTo(2));
    }

    /**
     * {@code bbq_disk} accepts {@code byte} vectors on indices created on or after {@code DISK_BBQ_ES970_FORMAT}; the DSL then runs an
     * IVF byte query.
     */
    public void testDiskBBQByte() throws IOException {
        var mapperService = createMapperService(false, smallMapping(DISK_BBQ_BYTES, denseField("byte", 4, "bbq_disk")));
        BytesReference doc = smallDoc(DISK_BBQ_BYTES, "byte-endpoint", denseSettings("byte", 4, "bbq_disk"), "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 1, 2, 3 }, false);

        List<OffsetAndScore> scores = assertScoresMatchDsl(mapperService, doc, DISK_BBQ_BYTES, results);
        assertThat("the chunks score differently", new HashSet<>(scores.stream().map(OffsetAndScore::score).toList()).size(), equalTo(2));
    }

    /** The first {@code bit} chunk is 1 bit away from the query and the second 4, so the first scores higher. */
    public void testFlatDenseBit() throws IOException {
        var mapperService = createMapperService(false, smallMapping(FLAT_BITS, denseField("bit", 16, "flat")));
        BytesReference doc = smallDoc(FLAT_BITS, "bit-endpoint", denseSettings("bit", 16), "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [3, 4] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 3 }, false);

        List<OffsetAndScore> scores = assertScoresMatchDsl(mapperService, doc, FLAT_BITS, results);
        assertThat(scores.get(0).score(), greaterThan(scores.get(1).score()));
    }

    /** A missing highlighter extractor must not hide byte bounds, integer-value, or cosine-magnitude validation. */
    public void testFlatDenseByteValidatesQueryValues() throws IOException {
        assertInvalidDenseQueryValues(
            FLAT_BYTES,
            "byte",
            4,
            "flat",
            List.of(new double[] { 128, 2, 3, 4 }, new double[] { 1.5, 2, 3, 4 }, new double[] { 0, 0, 0, 0 })
        );
    }

    /**
     * The same validation applies when the highlighter cannot extract the IVF byte query. Byte {@code bbq_disk} fields reject
     * {@code cosine}, so there is no magnitude to check.
     */
    public void testDiskBBQByteValidatesQueryValues() throws IOException {
        assertInvalidDenseQueryValues(
            DISK_BBQ_BYTES,
            "byte",
            4,
            "bbq_disk",
            List.of(new double[] { 128, 2, 3, 4 }, new double[] { 1.5, 2, 3, 4 })
        );
    }

    /** Bit embeddings are packed into bytes and must reject invalid byte values before returning no scoring query. */
    public void testFlatDenseBitValidatesQueryValues() throws IOException {
        assertInvalidDenseQueryValues(FLAT_BITS, "bit", 16, "flat", List.of(new double[] { 128, 2 }, new double[] { 1.5, 2 }));
    }

    private void assertInvalidDenseQueryValues(
        String fieldName,
        String elementType,
        int dimensions,
        String indexOptions,
        List<double[]> invalidVectors
    ) throws IOException {
        var mapperService = createMapperService(false, smallMapping(fieldName, denseField(elementType, dimensions, indexOptions)));
        String indexedVector = elementType.equals("bit") ? "[1, 2]" : "[1, 2, 3, 4]";
        BytesReference doc = smallDoc(
            fieldName,
            elementType + "-endpoint",
            denseSettings(elementType, dimensions, indexOptions),
            "one",
            "{ \"start_offset\": 0, \"end_offset\": 3, \"embeddings\": " + indexedVector + " }"
        );
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        withIndexedDocs(mapperService, doc, 1, indexed -> {
            for (double[] vector : invalidVectors) {
                var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, vector, false);
                QueryShardException dslFailure = expectThrows(
                    QueryShardException.class,
                    () -> dslLeafQueries(indexed.context(), fieldType, results)
                );
                IllegalArgumentException helperFailure = expectThrows(
                    IllegalArgumentException.class,
                    () -> ChunkScoringQueries.build(fieldType, results, indexed.searcher().getIndexReader())
                );
                assertThat(helperFailure.getMessage(), equalTo(dslFailure.getCause().getMessage()));
            }
        });
    }

    /** Pruning is on and the shard has chunk offsets but no sparse tokens at all, which the DSL turns into a query that matches nothing. */
    public void testSparseWithoutTokensHasNoScoringQuery() throws IOException {
        var mapperService = createMapperService(false, smallMapping(PRUNED_SPARSE, sparseField(PRUNE_BELOW_AVERAGE)));
        BytesReference doc = smallDoc(PRUNED_SPARSE, ".elser-2-elasticsearch", SPARSE_SETTINGS, "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": {} },
            { "start_offset": 4, "end_offset": 7, "embeddings": {} }""");

        assertNoScoringQuery(mapperService, doc, PRUNED_SPARSE, sparseResults(Map.of(ANCHOR, 1f, TARGET, 0.1f)));
    }

    /** With no model settings the field has no embeddings to score. */
    public void testNoModelSettingsHasNoScoringQuery() throws IOException {
        var mapperService = createMapperService(
            false,
            smallMapping(NO_SETTINGS, Map.of("type", "semantic_text", "inference_id", "unknown"))
        );
        SemanticFieldType fieldType = semanticFieldType(mapperService, NO_SETTINGS);
        assertNull("the registry knows no endpoint, so the field has no model settings", fieldType.getModelSettings());

        assertNull(ChunkScoringQueries.build(fieldType, denseFixtureResults(), null));
        assertNull(ChunkScoringQueries.build(fieldType, sparseFixtureResults(), null));
    }

    /**
     * Two parents share one segment, so the second one's chunks start after the first one's. The bit set of parents must find the
     * boundary between them.
     */
    public void testSecondParentOfASegment() throws IOException {
        var mapperService = createMapperService(false, smallMapping(SMALL, denseField("float", 4, null)));
        BytesReference first = smallDoc(SMALL, "float-endpoint", denseSettings("float", 4), "one two three", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [0, 0, 1, 0] }""");
        BytesReference second = smallDoc(SMALL, "float-endpoint", denseSettings("float", 4), "alpha beta", """
            { "start_offset": 0, "end_offset": 5, "embeddings": [0, 0, 0, 1] },
            { "start_offset": 6, "end_offset": 10, "embeddings": [1, 1, 0, 0] }""");
        var results = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 0, 0, 0, 1 }, false);

        withSegments(mapperService, List.of(List.of(first, second)), indexed -> {
            assertSame("both parents are in the same segment", indexed.parents().get(0).leaf(), indexed.parents().get(1).leaf());
            SemanticFieldType fieldType = semanticFieldType(mapperService, SMALL);
            Query built = ChunkScoringQueries.build(fieldType, results, indexed.searcher().getIndexReader());

            List<List<OffsetAndScore>> actual = new ArrayList<>();
            for (ParentDoc parent : indexed.parents()) {
                actual.add(loaderScores(indexed, fieldType, parent, built));
            }
            assertThat(actual.get(0).stream().map(OffsetAndScore::offset).toList(), equalTo(offsets(0, 3, 4, 7, 8, 13)));
            assertThat(actual.get(1).stream().map(OffsetAndScore::offset).toList(), equalTo(offsets(0, 5, 6, 10)));
            assertThat(actual.get(1).stream().map(OffsetAndScore::index).toList(), equalTo(List.of(0, 1)));
            assertThat(
                "the chunk closest to the query scores best",
                actual.get(1).get(0).score(),
                greaterThan(actual.get(1).get(1).score())
            );
            assertThat(actual, equalTo(dslScores(indexed, fieldType, results)));
        });
    }

    /**
     * A token that is common in one segment only: the shard has to prune with the statistics of all its segments, so the query must be
     * built from the top-level reader. Built from the first segment alone it would prune the token and score that segment's chunks
     * differently from the DSL.
     */
    public void testSparsePruningUsesTheStatisticsOfTheWholeShard() throws IOException {
        var mapperService = createMapperService(false, smallMapping(PRUNED_SPARSE, sparseField(PRUNE_BELOW_AVERAGE)));
        BytesReference withTarget = smallDoc(PRUNED_SPARSE, ".elser-2-elasticsearch", SPARSE_SETTINGS, "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0, "target": 1.0 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 1.0, "target": 1.0 } }""");
        BytesReference withoutTarget = smallDoc(PRUNED_SPARSE, ".elser-2-elasticsearch", SPARSE_SETTINGS, "one two", """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 1.0 } }""");
        var results = sparseResults(Map.of(ANCHOR, 1f, TARGET, 0.1f));

        withSegments(mapperService, List.of(List.of(withTarget), List.of(withoutTarget)), indexed -> {
            SemanticFieldType fieldType = semanticFieldType(mapperService, PRUNED_SPARSE);
            IndexReader topLevelReader = indexed.searcher().getIndexReader();
            Query built = ChunkScoringQueries.build(fieldType, results, topLevelReader);

            List<List<OffsetAndScore>> expected = dslScores(indexed, fieldType, results);
            List<List<OffsetAndScore>> actual = new ArrayList<>();
            for (ParentDoc parent : indexed.parents()) {
                actual.add(loaderScores(indexed, fieldType, parent, built));
            }
            assertThat(actual, equalTo(expected));

            ParentDoc inTargetSegment = indexed.parents().getFirst();
            Query builtFromSegment = ChunkScoringQueries.build(fieldType, results, inTargetSegment.leaf().reader());
            assertThat(
                "the segment alone prunes the token, so its chunks score lower",
                loaderScores(indexed, fieldType, inTargetSegment, builtFromSegment),
                not(equalTo(expected.getFirst()))
            );
        });
    }

    public void testSparseWithDefaultIndexOptions() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertScoresMatchDsl(mapperService, readSampleDoc(false), SEMANTIC_FIELD_ELSER, sparseFixtureResults());
    }

    public void testSparseWithAndWithoutPruning() throws IOException {
        Map<String, Map<String, Object>> variants = Map.of(
            SPARSE_NO_PRUNE,
            sparseField(Map.of("prune", false)),
            SPARSE_PRUNE,
            sparseField(PRUNE_BELOW_AVERAGE)
        );
        var mapperService = createMapperService(false, mappingsWithVariants(variants));
        BytesReference doc = sampleDocWithVariants(SEMANTIC_FIELD_ELSER, variants.keySet());
        var results = sparseFixtureResults();

        List<OffsetAndScore> noPrune = assertScoresMatchDsl(mapperService, doc, SPARSE_NO_PRUNE, results);
        List<OffsetAndScore> prune = assertScoresMatchDsl(mapperService, doc, SPARSE_PRUNE, results);

        assertThat("pruning changes the scores, so the test would notice a loader that ignores it", prune, not(equalTo(noPrune)));
    }

    public void testResultsOfTheWrongTypeAreRejected() throws IOException {
        var mapperService = createDefaultMapperService(false);

        var denseWithSparse = expectThrows(
            IllegalArgumentException.class,
            () -> ChunkScoringQueries.build(semanticFieldType(mapperService, SEMANTIC_FIELD_E5), sparseFixtureResults(), null)
        );
        assertThat(denseWithSparse.getMessage(), containsString("expected query inference results to be of type"));

        var sparseWithDense = expectThrows(
            IllegalArgumentException.class,
            () -> ChunkScoringQueries.build(semanticFieldType(mapperService, SEMANTIC_FIELD_ELSER), denseFixtureResults(), null)
        );
        assertThat(sparseWithDense.getMessage(), containsString("expected query inference results to be of type"));
    }

    public void testDenseResultsWithTheWrongDimensionsAreRejected() throws IOException {
        var mapperService = createDefaultMapperService(false);
        var tooShort = new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, new double[] { 1, 2, 3 }, false);

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> ChunkScoringQueries.build(semanticFieldType(mapperService, SEMANTIC_FIELD_E5), tooShort, null)
        );
        assertThat(e.getMessage(), containsString("384"));
    }

    /**
     * Scores the chunks of every indexed parent both ways and checks that the scores are equal.
     *
     * @return the scores of the first parent, so that callers can check that the test compared something
     */
    private List<OffsetAndScore> assertScoresMatchDsl(
        MapperService mapperService,
        BytesReference source,
        String fieldName,
        InferenceResults results
    ) throws IOException {
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        List<List<OffsetAndScore>> firstParentScores = new ArrayList<>();
        withIndexedDocs(mapperService, source, NUM_DOCS, indexed -> {
            Query built = ChunkScoringQueries.build(fieldType, results, indexed.searcher().getIndexReader());
            assertNotNull("a scoring query for [" + fieldName + "]", built);
            List<List<OffsetAndScore>> expected = dslScores(indexed, fieldType, results);
            for (int i = 0; i < expected.size(); i++) {
                List<OffsetAndScore> actual = loaderScores(indexed, fieldType, indexed.parents().get(i), built);
                assertThat("chunks of [" + fieldName + "] are scored", expected.get(i), not(empty()));
                assertThat(actual, equalTo(expected.get(i)));
                assertThat(actual.stream().mapToDouble(OffsetAndScore::score).max().orElseThrow(), greaterThan(0.0));
            }
            firstParentScores.add(expected.getFirst());
        });
        return firstParentScores.getFirst();
    }

    /** Checks that neither the DSL highlighter nor the helper has a query to score the field's chunks with. */
    private void assertNoScoringQuery(MapperService mapperService, BytesReference source, String fieldName, InferenceResults results)
        throws IOException {
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        withIndexedDocs(mapperService, source, NUM_DOCS, indexed -> {
            assertThat(dslLeafQueries(indexed.context(), fieldType, results), empty());
            assertNull(ChunkScoringQueries.build(fieldType, results, indexed.searcher().getIndexReader()));
        });
    }

    /** The chunk scores of every parent, from the queries the DSL highlighter extracts. */
    private static List<List<OffsetAndScore>> dslScores(IndexedDocs indexed, SemanticFieldType fieldType, InferenceResults results)
        throws IOException {
        List<Query> dslQueries = dslLeafQueries(indexed.context(), fieldType, results);
        List<List<OffsetAndScore>> scores = new ArrayList<>();
        for (ParentDoc parent : indexed.parents()) {
            scores.add(
                SemanticTextChunkUtils.extractOffsetAndScores(
                    indexed.context(),
                    parent.leaf().reader(),
                    fieldType,
                    parent.localDocId(),
                    dslQueries
                )
            );
        }
        return scores;
    }

    /** The chunk scores of one parent, the way a block loader computes them: from the parent bit set and the helper's query. */
    private static List<OffsetAndScore> loaderScores(IndexedDocs indexed, SemanticFieldType fieldType, ParentDoc parent, Query built)
        throws IOException {
        return SemanticTextChunkUtils.extractOffsetAndScores(
            indexed.context().bitsetFilter(fieldType.getChunksField().parentTypeFilter()).getBitSet(parent.leaf()),
            indexed.context().indexVersionCreated(),
            parent.leaf().reader(),
            fieldType,
            parent.localDocId(),
            List.of(built)
        );
    }

    private static List<OffsetSource> offsets(int... startsAndEnds) {
        List<OffsetSource> offsets = new ArrayList<>();
        for (int i = 0; i < startsAndEnds.length; i += 2) {
            offsets.add(new OffsetSource("body", startsAndEnds[i], startsAndEnds[i + 1]));
        }
        return offsets;
    }

    private static String denseSettings(String elementType, int dims) {
        return denseSettings(elementType, dims, null);
    }

    /** The {@code model_settings} of a document, which must match the ones {@link #denseField} maps for the same arguments. */
    private static String denseSettings(String elementType, int dims, String indexOptionsType) {
        return denseSettings("text_embedding", elementType, dims, indexOptionsType);
    }

    /** Same as {@link #denseSettings(String, int, String)}, for an endpoint of the given task type. */
    private static String denseSettings(String taskType, String elementType, int dims, String indexOptionsType) {
        return Strings.format(
            """
                { "task_type": "%s", "dimensions": %d, "similarity": "%s", "element_type": "%s" }""",
            taskType,
            dims,
            similarity(elementType, indexOptionsType),
            elementType
        );
    }

    /** {@code bit} fields only support {@code l2_norm}, and {@code byte} fields with a {@code bbq_disk} index reject {@code cosine}. */
    private static String similarity(String elementType, String indexOptionsType) {
        if (elementType.equals("bit")) {
            return "l2_norm";
        }
        if (elementType.equals("byte") && "bbq_disk".equals(indexOptionsType)) {
            return "dot_product";
        }
        return "cosine";
    }

    /** A {@code text_embedding} field whose endpoint is named after the element type, as the inference ID of {@link #smallDoc} is. */
    private static Map<String, Object> denseField(String elementType, int dims, String indexOptionsType) {
        return denseField("text_embedding", elementType, dims, indexOptionsType);
    }

    /** Same as {@link #denseField(String, int, String)}, for an endpoint of the given task type. */
    private static Map<String, Object> denseField(String taskType, String elementType, int dims, String indexOptionsType) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("type", "semantic_text");
        field.put("inference_id", elementType + "-endpoint");
        field.put(
            "model_settings",
            Map.of(
                "task_type",
                taskType,
                "dimensions",
                dims,
                "similarity",
                similarity(elementType, indexOptionsType),
                "element_type",
                elementType
            )
        );
        if (indexOptionsType != null) {
            field.put("index_options", Map.of("dense_vector", Map.of("type", indexOptionsType)));
        }
        return field;
    }

    private static String smallMapping(String fieldName, Map<String, Object> field) throws IOException {
        return toJson(Map.of("_doc", Map.of("properties", Map.of("body", Map.of("type", "text"), fieldName, field))));
    }

    /** A document with one {@code semantic_text} field whose chunks, a JSON list body, are all of the text in {@code body}. */
    private static BytesReference smallDoc(String fieldName, String inferenceId, String modelSettings, String body, String chunks) {
        return new BytesArray(Strings.format("""
            {
              "body": "%s",
              "_inference_fields": {
                "%s": {
                  "inference": {
                    "inference_id": "%s",
                    "model_settings": %s,
                    "chunks": { "body": [ %s ] }
                  }
                }
              }
            }""", body, fieldName, inferenceId, modelSettings, chunks));
    }

    private static TextExpansionResults sparseResults(Map<String, Float> tokens) {
        List<WeightedToken> weighted = new ArrayList<>();
        tokens.forEach((token, weight) -> weighted.add(new WeightedToken(token, weight)));
        return new TextExpansionResults(DEFAULT_RESULTS_FIELD, weighted, false);
    }

    /** The fixture mappings, with extra fields: variants of a fixture field, mapped with other index options. */
    @SuppressWarnings("unchecked")
    private String mappingsWithVariants(Map<String, Map<String, Object>> variants) throws IOException {
        Map<String, Object> mappings = XContentHelper.convertToMap(XContentType.JSON.xContent(), readMappings(), false);
        var properties = (Map<String, Object>) ((Map<String, Object>) mappings.get("_doc")).get("properties");
        properties.putAll(variants);
        return toJson(mappings);
    }

    private static Map<String, Object> sparseField(Map<String, Object> sparseVectorOptions) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("type", "semantic_text");
        field.put("inference_id", ".elser-2-elasticsearch");
        field.put("model_settings", Map.of("task_type", "sparse_embedding"));
        field.put("index_options", Map.of("sparse_vector", sparseVectorOptions));
        return field;
    }

    /** A field mapped like the fixture's E5 field, with the given {@code dense_vector} index options. */
    private static Map<String, Object> e5Field(Map<String, Object> denseVectorOptions) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("type", "semantic_text");
        field.put("inference_id", ".multilingual-e5-small-elasticsearch");
        field.put(
            "model_settings",
            Map.of("task_type", "text_embedding", "dimensions", 384, "similarity", "cosine", "element_type", "float")
        );
        field.put("index_options", Map.of("dense_vector", denseVectorOptions));
        return field;
    }

    /** The fixture document, with the embeddings of {@code fixtureField} also stored for each of its {@code variants}. */
    @SuppressWarnings("unchecked")
    private BytesReference sampleDocWithVariants(String fixtureField, Collection<String> variants) throws IOException {
        Map<String, Object> doc = XContentHelper.convertToMap(readSampleDoc(false), false, XContentType.JSON).v2();
        var inferenceFields = (Map<String, Object>) doc.get("_inference_fields");
        Object embeddings = inferenceFields.get(fixtureField);
        for (String variant : variants) {
            inferenceFields.put(variant, embeddings);
        }
        return new BytesArray(toJson(doc));
    }

    private static String toJson(Map<String, Object> map) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            return Strings.toString(builder.map(map));
        }
    }
}
