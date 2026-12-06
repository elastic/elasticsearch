/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.ProfileLogger;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks that {@code TOP_SEMANTIC_CHUNKS} returns the chunks the Query DSL {@code semantic} highlighter returns for the same
 * query text: the same chunks, in the same order, for every document.
 * <p>
 * Each case creates an index with explicit mappings, indexes documents, and compares the ES|QL column with the fragments of a
 * {@code _search} request that runs the {@code semantic} query and asks for the {@code semantic} highlighter with the same
 * {@code number_of_fragments} and {@code order}. Chunk text is compared exactly. Both sides cut a chunk out of the value at its
 * offsets, so most chunks start with the space before their first word, on both sides.
 * <p>
 * The inference endpoints are the test plugin's. Their embeddings depend on the text only, so the ranking is arbitrary but the
 * same for both sides, which is what a parity check needs. Every ES|QL call runs with no warnings allowed. The cluster has
 * security disabled, so that only shows the function raises no spurious warning; it does not exercise field-level security,
 * which needs a cluster with security enabled and is covered separately.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class SemanticTopChunksParityIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(spec -> spec.plugin("inference-service-test"));

    @Rule(order = Integer.MIN_VALUE)
    public ProfileLogger profileLogger = new ProfileLogger();

    private static final String SPARSE_ENDPOINT = "test_sparse_inference";
    private static final String DENSE_ENDPOINT = "test_dense_inference";
    private static final String DENSE_BYTE_ENDPOINT = "test_dense_byte_inference";
    private static final String DENSE_BIT_ENDPOINT = "test_dense_bit_inference";
    private static final String QUERY_TEXT = "how do dragons breathe fire";
    private static final int[] NUM_CHUNKS = { 1, 3, 5 };
    private static final String[] ORDERS = { "score", "none" };

    /** Punctuation and non-ASCII words are here so that chunk offsets are not only over plain ASCII words. */
    private static final List<String> VOCABULARY = List.of(
        "dragons",
        "fire,",
        "breathe",
        "mountain",
        "naïve",
        "über",
        "knights.",
        "castle",
        "river",
        "gold",
        "ancient",
        "wings",
        "storm;",
        "forest",
        "tale",
        "night",
        "smoke",
        "scale",
        "cave",
        "the",
        "of",
        "and"
    );

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void setUpEndpoints() throws IOException {
        assumeTrue(
            "TOP_SEMANTIC_CHUNKS engine and semantic_text field caps are not available",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of("fn_top_semantic_chunks_engine", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
            )
        );
        createInferenceEndpoint("sparse_embedding", SPARSE_ENDPOINT, """
            {"service": "test_service", "service_settings": {"model": "my_model", "api_key": "abc64"}, "task_settings": {}}
            """);
        createInferenceEndpoint("text_embedding", DENSE_ENDPOINT, """
            {
              "service": "text_embedding_test_service",
              "service_settings": {"model": "my_model", "api_key": "abc64", "dimensions": 128},
              "task_settings": {}
            }
            """);
        createInferenceEndpoint("text_embedding", DENSE_BYTE_ENDPOINT, """
            {
              "service": "text_embedding_test_service",
              "service_settings": {"model": "my_model", "api_key": "abc64", "dimensions": 128, "element_type": "byte"},
              "task_settings": {}
            }
            """);
        createInferenceEndpoint("text_embedding", DENSE_BIT_ENDPOINT, """
            {
              "service": "text_embedding_test_service",
              "service_settings": {
                "model": "my_model", "api_key": "abc64", "dimensions": 128, "element_type": "bit", "similarity": "l2_norm"
              },
              "task_settings": {}
            }
            """);
    }

    @After
    public void deleteIndicesAndEndpoints() throws IOException {
        adminClient().performRequest(new Request("DELETE", "*"));
        for (String endpoint : List.of(SPARSE_ENDPOINT, DENSE_ENDPOINT, DENSE_BYTE_ENDPOINT, DENSE_BIT_ENDPOINT)) {
            try {
                adminClient().performRequest(new Request("DELETE", "/_inference/" + endpoint));
            } catch (ResponseException e) {
                // 404 means the endpoint was never created, because setUpEndpoints was skipped
                if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                    throw e;
                }
            }
        }
    }

    public void testSparse() throws IOException {
        createIndex("sparse", mapping(SPARSE_ENDPOINT, ""));
        indexDocuments("sparse", 0, longAndShortTexts());
        assertParityForEveryOption("sparse");
    }

    public void testDense() throws IOException {
        createIndex("dense", mapping(DENSE_ENDPOINT, ""));
        indexDocuments("dense", 0, longAndShortTexts());
        assertParityForEveryOption("dense");
    }

    public void testFlatDenseByte() throws IOException {
        assertParityOnAFlatIndex("flat_byte", DENSE_BYTE_ENDPOINT);
    }

    public void testFlatDenseBit() throws IOException {
        assertParityOnAFlatIndex("flat_bit", DENSE_BIT_ENDPOINT);
    }

    private void assertParityOnAFlatIndex(String index, String endpoint) throws IOException {
        createIndex(index, mapping(endpoint, """
            , "index_options": {"dense_vector": {"type": "flat"}}""", ""));
        indexDocuments(index, 0, longAndShortTexts());
        assertParityForEveryOption(index);
    }

    public void testMultivaluedField() throws IOException {
        createIndex("multivalued", mapping(SPARSE_ENDPOINT, ""));
        List<Map<String, Object>> docs = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            docs.add(Map.of("body", List.of(randomText(45), randomText(8), randomText(70))));
        }
        indexDocuments("multivalued", 0, docs);
        assertParityForEveryOption("multivalued");
    }

    public void testCopyToSource() throws IOException {
        createIndex("copy-to", mapping(DENSE_ENDPOINT, """
            ,
            "title": {"type": "text", "copy_to": "body"}
            """));
        List<Map<String, Object>> docs = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            docs.add(Map.of("body", randomText(60), "title", randomText(30)));
        }
        docs.add(Map.of("title", randomText(50)));
        indexDocuments("copy-to", 0, docs);
        Map<String, List<String>> chunks = assertParityForEveryOption("copy-to");
        assertThat("the document with only a copy_to source has chunks", chunks.get("doc-4"), not(anyOf(nullValue(), equalTo(List.of()))));
    }

    public void testChunkingSettingsChangedBetweenBatches() throws IOException {
        createIndex("rechunked", mapping(SPARSE_ENDPOINT, ""));
        String sameText = randomText(60);
        indexDocuments("rechunked", 0, List.of(Map.of("body", sameText), Map.of("body", randomText(80))));

        Request update = new Request("PUT", "/rechunked/_mapping");
        update.setJsonEntity(Strings.format("""
            {"properties": {"body": {
              "type": "semantic_text",
              "inference_id": "%s",
              "chunking_settings": {"strategy": "word", "max_chunk_size": 12, "overlap": 3}
            }}}
            """, SPARSE_ENDPOINT));
        assertOK(adminClient().performRequest(update));
        indexDocuments("rechunked", 2, List.of(Map.of("body", sameText), Map.of("body", randomText(80))));

        Map<String, List<String>> chunks = assertParityForEveryOption("rechunked");
        assertThat("the same text is chunked differently by the two batches", chunks.get("doc-0"), not(equalTo(chunks.get("doc-2"))));
    }

    public void testFieldUnmappedInOneIndexOfAPattern() throws IOException {
        createIndex("mapped", mapping(SPARSE_ENDPOINT, ""));
        createIndex("unmapped", """
            "properties": {"title": {"type": "keyword"}}
            """);
        indexDocuments("mapped", 0, longAndShortTexts());
        index("unmapped", "unmapped-0", Map.of("title", "no body here"));
        index("unmapped", "unmapped-1", Map.of("title", "nor here"));

        for (int k : NUM_CHUNKS) {
            Map<String, List<String>> esql = esqlChunks("mapped,unmapped", k, "score");
            for (String id : List.of("unmapped-0", "unmapped-1")) {
                assertTrue("a row for " + id, esql.containsKey(id));
                assertThat("the column is null, not an empty list, for " + id, esql.get(id), nullValue());
            }
            esql.keySet().removeIf(id -> id.startsWith("unmapped-"));
            assertThat("num_chunks " + k, esql, equalTo(dslChunks("mapped", k, "score")));
        }
    }

    /**
     * Runs the ES|QL call and the DSL highlighter with every {@code num_chunks} and {@code order} and asserts they return the same
     * chunks for every document. Returns the chunks of the last comparison, which has the most chunks and {@code order: none}.
     */
    private Map<String, List<String>> assertParityForEveryOption(String index) throws IOException {
        Map<String, List<String>> last = null;
        for (String order : ORDERS) {
            for (int k : NUM_CHUNKS) {
                Map<String, List<String>> esql = esqlChunks(index, k, order);
                String options = "index [" + index + "], num_chunks [" + k + "], order [" + order + "]";
                assertThat(options, esql, equalTo(dslChunks(index, k, order)));
                assertThat(
                    "some document has as many chunks as were asked for, so the comparison is not empty: " + options,
                    esql.values().stream().map(chunks -> chunks == null ? 0 : chunks.size()).toList(),
                    hasItem(k)
                );
                last = esql;
            }
        }
        return last;
    }

    /** The chunks per document id from ES|QL, {@code null} for a document whose column is {@code null}. */
    private Map<String, List<String>> esqlChunks(String indexPattern, int numChunks, String order) throws IOException {
        String query = Strings.format("""
            FROM %s METADATA _id
            | EVAL chunks = TOP_SEMANTIC_CHUNKS(body, "%s", {"num_chunks": %d, "order": "%s"})
            | KEEP _id, chunks
            | LIMIT 1000
            """, indexPattern, QUERY_TEXT, numChunks, order);
        Map<String, Object> response = RestEsqlTestCase.runEsqlSync(
            RestEsqlTestCase.requestObjectBuilder().query(query),
            new AssertWarnings.NoWarnings(),
            profileLogger
        );
        Map<String, List<String>> chunksById = new LinkedHashMap<>();
        for (Object row : (List<?>) response.get("values")) {
            List<?> columns = (List<?>) row;
            Object chunks = columns.get(1);
            chunksById.put((String) columns.get(0), switch (chunks) {
                case null -> null;
                case String single -> List.of(single);
                case List<?> many -> many.stream().map(String.class::cast).toList();
                default -> throw new AssertionError("unexpected chunks value [" + chunks + "]");
            });
        }
        return chunksById;
    }

    /** The fragments the {@code semantic} highlighter returns per hit, {@code null} for a hit without highlight. */
    private Map<String, List<String>> dslChunks(String index, int numberOfFragments, String order) throws IOException {
        Request request = new Request("POST", "/" + index + "/_search");
        request.setJsonEntity(Strings.format("""
            {
              "size": 1000,
              "_source": false,
              "query": {"semantic": {"field": "body", "query": "%s"}},
              "highlight": {"fields": {"body": {"type": "semantic", "number_of_fragments": %d, "order": "%s"}}}
            }
            """, QUERY_TEXT, numberOfFragments, order));
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        Map<String, List<String>> chunksById = new LinkedHashMap<>();
        for (Object hit : (List<?>) ((Map<?, ?>) response.get("hits")).get("hits")) {
            Map<?, ?> hitMap = (Map<?, ?>) hit;
            Map<?, ?> highlight = (Map<?, ?>) hitMap.get("highlight");
            List<?> fragments = highlight == null ? null : (List<?>) highlight.get("body");
            chunksById.put((String) hitMap.get("_id"), fragments == null ? null : fragments.stream().map(String.class::cast).toList());
        }
        return chunksById;
    }

    /** Texts that chunk into about 1, 2, 6, 7 and 11 chunks, so some documents have fewer chunks than {@code num_chunks}. */
    private static List<Map<String, Object>> longAndShortTexts() {
        return IntStream.of(8, 30, 100, 130, 200).<Map<String, Object>>mapToObj(words -> Map.of("body", randomText(words))).toList();
    }

    private static String mapping(String endpoint, String extraProperties) {
        return mapping(endpoint, "", extraProperties);
    }

    private static String mapping(String endpoint, String bodyOptions, String extraProperties) {
        return Strings.format("""
            "properties": {
              "body": {
                "type": "semantic_text",
                "inference_id": "%s",
                "chunking_settings": {"strategy": "word", "max_chunk_size": 20, "overlap": 1}%s
              }%s
            }
            """, endpoint, bodyOptions, extraProperties);
    }

    private static void createIndex(String index, String mapping) throws IOException {
        createIndex(adminClient(), index, Settings.builder().put("index.number_of_shards", 2).build(), mapping);
    }

    /** Indexes the documents as {@code doc-<firstId + position>}. */
    private static void indexDocuments(String index, int firstId, List<Map<String, Object>> documents) throws IOException {
        for (int i = 0; i < documents.size(); i++) {
            index(index, "doc-" + (firstId + i), documents.get(i));
        }
    }

    private static void index(String index, String id, Map<String, Object> source) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.addParameter("refresh", "true");
        try (XContentBuilder body = JsonXContent.contentBuilder().map(source)) {
            request.setJsonEntity(Strings.toString(body));
        }
        assertThat(adminClient().performRequest(request).getStatusLine().getStatusCode(), anyOf(equalTo(200), equalTo(201)));
    }

    private static void createInferenceEndpoint(String taskType, String endpoint, String body) throws IOException {
        Request request = new Request("PUT", "/_inference/" + taskType + "/" + endpoint);
        request.setJsonEntity(body);
        try {
            adminClient().performRequest(request);
        } catch (ResponseException e) {
            // the endpoint is left over from an earlier run whose cleanup failed
            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        }
    }

    /** {@code words} space-separated words from {@link #VOCABULARY}, drawn from the test's seed so that a failure reproduces. */
    private static String randomText(int words) {
        assertThat(words, greaterThan(0));
        return String.join(" ", IntStream.range(0, words).mapToObj(i -> randomFrom(VOCABULARY)).toList());
    }
}
