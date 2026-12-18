/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.vector;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.expression.function.vector.Hamming;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

/**
 * End-to-end tests for vector similarity pushdown fallback:
 * <ul>
 *     <li>Mixed {@code float} and {@code byte} dense_vector indices colocated on a single data node fall back to the
 *         evaluator rather than failing with a mismatched loader config.</li>
 *     <li>{@code V_HAMMING} on an indexed {@code float} or {@code bfloat16} field falls back to the evaluator and
 *         computes Hamming distance for signed-byte integer values while rejecting out-of-range values.</li>
 * </ul>
 */
public class VectorSimilarityFallbackIT extends AbstractEsqlIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(InternalExchangePlugin.class);
        return plugins;
    }

    public void testMixedFloatAndByteIndicesOnSameDataNode() throws IOException {
        String targetNode = internalCluster().getRandomDataNodeName();
        createSingleShardVectorIndex("mixed_float", ElementType.FLOAT, 3, targetNode);
        createSingleShardVectorIndex("mixed_byte", ElementType.BYTE, 3, targetNode);

        indexRandom(
            true,
            prepareIndex("mixed_float").setId("f1").setSource("id", "f1", "vec", List.of(1.5f, 2.0f, 3.0f)),
            prepareIndex("mixed_float").setId("f2").setSource("id", "f2", "vec", List.of(10.0f, -5.0f, 2.5f)),
            prepareIndex("mixed_byte").setId("b1").setSource("id", "b1", "vec", List.of(1, 2, 3)),
            prepareIndex("mixed_byte").setId("b2").setSource("id", "b2", "vec", List.of(-10, 20, 30))
        );

        String function = randomFrom("v_dot_product", "v_cosine", "v_l1_norm", "v_l2_norm");
        // Test both an out-of-byte-range query vector and an in-range query vector: either way, float + byte shards on
        // the same node cannot share a single-representation VectorSimilarityFunctionConfig and must fall back cleanly.
        for (String queryVector : List.of("[256, 1, 2]", "[1, 2, 3]")) {
            String evalQuery = String.format(Locale.ROOT, """
                    FROM mixed_*
                    | EVAL s = %s(vec, %s)
                    | KEEP id, s
                """, function, queryVector);
            String sortedQuery = String.format(Locale.ROOT, """
                    FROM mixed_*
                    | EVAL s = %s(vec, %s)
                    | SORT s DESC, id ASC
                    | KEEP id, s
                """, function, queryVector);

            List<List<Object>> expectedRows = new ArrayList<>();
            for (String index : List.of("mixed_float", "mixed_byte")) {
                String singleIndexQuery = String.format(Locale.ROOT, """
                        FROM %s
                        | EVAL s = %s(vec, %s)
                        | KEEP id, s
                    """, index, function, queryVector);
                try (var resp = run(singleIndexQuery)) {
                    expectedRows.addAll(EsqlTestUtils.getValuesList(resp));
                }
            }
            expectedRows.sort((a, b) -> {
                int cmp = -Double.compare((Double) a.get(1), (Double) b.get(1));
                return cmp != 0 ? cmp : ((String) a.get(0)).compareTo((String) b.get(0));
            });

            List<List<Object>> evalRows;
            try (var resp = run(evalQuery)) {
                evalRows = new ArrayList<>(EsqlTestUtils.getValuesList(resp));
            }
            evalRows.sort((a, b) -> {
                int cmp = -Double.compare((Double) a.get(1), (Double) b.get(1));
                return cmp != 0 ? cmp : ((String) a.get(0)).compareTo((String) b.get(0));
            });

            List<List<Object>> sortedRows;
            try (var resp = run(sortedQuery)) {
                sortedRows = EsqlTestUtils.getValuesList(resp);
            }

            assertEquals(4, evalRows.size());
            assertEquals(4, sortedRows.size());
            for (int i = 0; i < expectedRows.size(); i++) {
                assertEquals(expectedRows.get(i).get(0), evalRows.get(i).get(0));
                assertEquals((Double) expectedRows.get(i).get(1), (Double) evalRows.get(i).get(1), 1e-4);
                assertEquals(expectedRows.get(i).get(0), sortedRows.get(i).get(0));
                assertEquals((Double) expectedRows.get(i).get(1), (Double) sortedRows.get(i).get(1), 1e-4);
            }
        }
    }

    public void testHammingOnFloatAndBFloat16FieldFallsBackToEvaluator() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        String targetNode = internalCluster().getRandomDataNodeName();
        createSingleShardVectorIndex("hamming_float", elementType, 3, targetNode);

        // Signed-byte integers are exact in both float and bfloat16.
        indexRandom(
            true,
            prepareIndex("hamming_float").setId("1").setSource("id", "1", "vec", List.of(-128, 0, 127)),
            prepareIndex("hamming_float").setId("2").setSource("id", "2", "vec", List.of(1, 2, 3)),
            prepareIndex("hamming_float").setId("3").setSource("id", "3", "vec", List.of(0, 100, 100))
        );

        String sortedQuery = """
                FROM hamming_float
                | EVAL s = v_hamming(vec, [0, 100, 100])
                | SORT s DESC, id ASC
                | KEEP id, s
            """;

        try (var resp = run(sortedQuery)) {
            List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
            assertEquals(3, rows.size());

            double d1 = Hamming.calculateSimilarity(new byte[] { -128, 0, 127 }, new byte[] { 0, 100, 100 });
            double d2 = Hamming.calculateSimilarity(new byte[] { 1, 2, 3 }, new byte[] { 0, 100, 100 });
            double d3 = Hamming.calculateSimilarity(new byte[] { 0, 100, 100 }, new byte[] { 0, 100, 100 });

            List<List<Object>> expected = new ArrayList<>(List.of(List.of("1", d1), List.of("2", d2), List.of("3", d3)));
            expected.sort((a, b) -> {
                int cmp = -Double.compare((Double) a.get(1), (Double) b.get(1));
                return cmp != 0 ? cmp : ((String) a.get(0)).compareTo((String) b.get(0));
            });

            for (int i = 0; i < expected.size(); i++) {
                assertEquals(expected.get(i).get(0), rows.get(i).get(0));
                assertEquals((Double) expected.get(i).get(1), (Double) rows.get(i).get(1), 0.0);
            }
        }

        // An out-of-range query vector still fails via the evaluator with the standard signed-byte bounds error.
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> run("FROM hamming_float | EVAL s = v_hamming(vec, [200, 0, 0]) | SORT s DESC | KEEP id, s")
        );
        assertThat(ex.getMessage(), containsString("[-128, 127]"));
    }

    private void createSingleShardVectorIndex(String indexName, ElementType elementType, int dims, String targetNode) throws IOException {
        XContentBuilder mapping = XContentFactory.jsonBuilder()
            .startObject()
            .startObject("properties")
            .startObject("id")
            .field("type", "keyword")
            .endObject()
            .startObject("vec")
            .field("type", "dense_vector")
            .field("dims", dims)
            .field("similarity", "l2_norm")
            .field("element_type", elementType.toString().toLowerCase(Locale.ROOT))
            .startObject("index_options")
            .field("type", "hnsw")
            .endObject()
            .endObject()
            .endObject()
            .endObject();
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.routing.allocation.include._name", targetNode)
            .build();
        assertAcked(client().admin().indices().prepareCreate(indexName).setMapping(mapping).setSettings(settings));
    }
}
