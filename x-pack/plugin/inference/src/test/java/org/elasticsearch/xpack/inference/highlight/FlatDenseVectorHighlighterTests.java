/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.highlight;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.elasticsearch.Build;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.index.codec.ElasticsearchStoredFieldsFormat;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.diskbbq.TrialLicenseStateDiskBBQPlugin;
import org.elasticsearch.xpack.inference.InferencePlugin;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.highlight.AbstractSemanticHighlighterTests.assertHighlightOneDoc;
import static org.elasticsearch.xpack.inference.highlight.AbstractSemanticHighlighterTests.createKnnQuery;
import static org.elasticsearch.xpack.inference.highlight.AbstractSemanticHighlighterTests.createShardSearchRequest;

/**
 * The {@code semantic} highlighter must return snippets for flat {@code byte} and {@code bit} dense {@code semantic_text} fields, which
 * the DSL scores with a {@code DenseVectorQuery.Bytes}. Flat {@code float} is the control. Each field holds {@code "one two three four"}
 * in four one-word chunks whose score order differs from their text order and whose scores are all different.
 */
public class FlatDenseVectorHighlighterTests extends MapperServiceTestCase {
    private static final String FIELD = "chunked";
    private static final String[] BY_POSITION = { "one", "two", "three", "four" };
    private static final String[] BY_SCORE = { "two", "four", "one", "three" };
    private static final String[] BY_HAMMING = { "two", "three", "four", "one" };

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new InferencePlugin(Settings.EMPTY), new TrialLicenseStateDiskBBQPlugin(Settings.EMPTY));
    }

    public void testFlatFloat() throws Exception {
        assertCosineOrder("float");
    }

    public void testFlatByte() throws Exception {
        assertCosineOrder("byte");
    }

    /** The cosine with [1, 0, 0, 0] is 0 (one), 1 (two), -0.6 (three) and 0.6 (four). */
    private void assertCosineOrder(String elementType) throws Exception {
        assertSnippetsInScoreOrder(
            elementType,
            4,
            "cosine",
            new float[] { 1, 0, 0, 0 },
            "[0, 5, 0, 0]",
            "[5, 0, 0, 0]",
            "[-3, 4, 0, 0]",
            "[3, 4, 0, 0]"
        );
    }

    /**
     * {@code bbq_disk} accepts {@code byte} vectors on snapshot builds only. The DSL searches them with an IVF byte query, which the
     * highlighter must extract like the HNSW and flat byte queries, so the snippets rank as in {@link #testFlatByte}.
     */
    public void testDiskBBQByte() throws Exception {
        assumeTrue("byte bbq_disk is accepted on snapshot builds only", Build.current().isSnapshot());
        assertSnippetsInScoreOrder(
            createMapperService(mapping("byte", 4, "cosine", "bbq_disk")),
            null,
            BY_SCORE,
            "byte",
            4,
            "cosine",
            new float[] { 1, 0, 0, 0 },
            "[0, 5, 0, 0]",
            "[5, 0, 0, 0]",
            "[-3, 4, 0, 0]",
            "[3, 4, 0, 0]"
        );
    }

    /**
     * Elasticsearch scores flat {@code bit} by Hamming distance, but this test indexes with Lucene's default codec (byte-wise Euclidean),
     * so the chunks are chosen to rank the same under both.
     */
    public void testFlatBit() throws Exception {
        // The query is 0x0F00. The chunks differ from it by 4 bits (one), 0 (two), 12 (three) and 1 (four).
        assertSnippetsInScoreOrder("bit", 16, "l2_norm", new float[] { 15, 0 }, "[0, 0]", "[15, 0]", "[-1, -1]", "[7, 0]");
    }

    /**
     * Indexes with Elasticsearch's codec, which scores flat {@code bit} by Hamming distance. The query is 0x0F00 and the chunks are 0x1000
     * (one), 0x0B00 (two), 0x0F03 (three) and 0xFF00 (four). Their Hamming distances are 5, 1, 2 and 4, but their byte-wise Euclidean
     * ranking is one, three, two, four, so a regression to the default codec's scoring changes the order.
     */
    public void testFlatBitScoresByHamming() throws Exception {
        MapperService mapperService = createMapperService(mapping("bit", 16, "l2_norm"));
        Codec codec = new PerFieldMapperCodec(
            Lucene104Codec.Mode.BEST_SPEED,
            ElasticsearchStoredFieldsFormat.Mode.LUCENE,
            ElasticsearchStoredFieldsFormat.Mode.LUCENE,
            mapperService,
            BigArrays.NON_RECYCLING_INSTANCE,
            null
        );
        assertSnippetsInScoreOrder(
            mapperService,
            codec,
            BY_HAMMING,
            "bit",
            16,
            "l2_norm",
            new float[] { 15, 0 },
            "[16, 0]",
            "[11, 0]",
            "[15, 3]",
            "[-1, 0]"
        );
    }

    private void assertSnippetsInScoreOrder(
        String elementType,
        int dims,
        String similarity,
        float[] queryVector,
        String... embeddingsByPosition
    ) throws Exception {
        assertSnippetsInScoreOrder(
            createMapperService(mapping(elementType, dims, similarity)),
            null,
            BY_SCORE,
            elementType,
            dims,
            similarity,
            queryVector,
            embeddingsByPosition
        );
    }

    private void assertSnippetsInScoreOrder(
        MapperService mapperService,
        Codec codec,
        String[] byScore,
        String elementType,
        int dims,
        String similarity,
        float[] queryVector,
        String... embeddingsByPosition
    ) throws Exception {
        SourceToParse source = new SourceToParse(
            "0",
            new BytesArray(document(elementType, dims, similarity, embeddingsByPosition)),
            XContentType.JSON
        );
        var fieldType = mapperService.mappingLookup().getFieldType(FIELD);
        var shardRequest = createShardSearchRequest(createKnnQuery(fieldType, queryVector, null));
        var context = createSearchExecutionContext(mapperService);

        for (int numFragments = 1; numFragments <= byScore.length; numFragments++) {
            assertHighlightOneDoc(
                mapperService,
                context,
                shardRequest,
                source,
                FIELD,
                numFragments,
                HighlightBuilder.Order.SCORE,
                Arrays.copyOf(byScore, numFragments),
                codec
            );
        }
        assertHighlightOneDoc(
            mapperService,
            context,
            shardRequest,
            source,
            FIELD,
            BY_POSITION.length,
            HighlightBuilder.Order.NONE,
            BY_POSITION,
            codec
        );
    }

    private static String mapping(String elementType, int dims, String similarity) throws IOException {
        return mapping(elementType, dims, similarity, "flat");
    }

    private static String mapping(String elementType, int dims, String similarity, String indexOptionsType) throws IOException {
        Map<String, Object> field = Map.of(
            "type",
            "semantic_text",
            "inference_id",
            elementType + "-endpoint",
            "model_settings",
            Map.of("task_type", "text_embedding", "dimensions", dims, "similarity", similarity, "element_type", elementType),
            "index_options",
            Map.of("dense_vector", Map.of("type", indexOptionsType))
        );
        return Strings.toString(XContentFactory.jsonBuilder().map(Map.of("_doc", Map.of("properties", Map.of(FIELD, field)))));
    }

    private static String document(String elementType, int dims, String similarity, String[] embeddingsByPosition) {
        int[][] bounds = { { 0, 3 }, { 4, 7 }, { 8, 13 }, { 14, 18 } };
        StringBuilder chunks = new StringBuilder();
        for (int i = 0; i < bounds.length; i++) {
            chunks.append(i == 0 ? "" : ",").append(Strings.format("""
                { "start_offset": %d, "end_offset": %d, "embeddings": %s }""", bounds[i][0], bounds[i][1], embeddingsByPosition[i]));
        }
        return Strings.format("""
            {
              "%s": "one two three four",
              "_inference_fields": {
                "%s": {
                  "inference": {
                    "inference_id": "%s-endpoint",
                    "model_settings": { "task_type": "text_embedding", "dimensions": %d, "similarity": "%s", "element_type": "%s" },
                    "chunks": { "%s": [ %s ] }
                  }
                }
              }
            }""", FIELD, FIELD, elementType, dims, similarity, elementType, FIELD, chunks);
    }
}
