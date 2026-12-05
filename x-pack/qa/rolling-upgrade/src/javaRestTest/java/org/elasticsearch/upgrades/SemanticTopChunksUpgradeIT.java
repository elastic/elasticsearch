/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.upgrades;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.http.HttpHost;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.http.MockRequest;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.matchesPattern;

/**
 * {@code TOP_SEMANTIC_CHUNKS} through a rolling upgrade, on a new-format {@code semantic_text} index and a legacy-format one. The
 * old cluster indexes through an {@code openai} endpoint that points at a {@link MockWebServer}; unlike {@code SemanticTextUpgradeIT}
 * it can't use precomputed embeddings, because the function embeds its query.
 * <p>
 * While an older node is in the cluster, an upgraded node rejects the call with the version error. Once every node is upgraded, the
 * new-format index returns each document's chunks and the legacy-format index returns {@code null} with the reindex warning, which a
 * data node raises and which must carry the location of the call.
 * <p>
 * {@code GET _capabilities} asks every node and answers for all of them, so a mixed cluster never reports the function. The mixed
 * phase queries node 0, always the first upgraded node, and checks it alone ({@code local_only}). A cluster upgraded from a
 * detached build of main may have old nodes that already have the function; there is no version error then, so the phase skips.
 */
public class SemanticTopChunksUpgradeIT extends AbstractXpackRollingUpgradeTestCase {
    private static final String CAPABILITY = "fn_top_semantic_chunks_engine";
    private static final String INDEX_BASE_NAME = "semantic_top_chunks_upgrade";
    private static final String VERSION_ERROR = "[TOP_SEMANTIC_CHUNKS] requires every node of every queried cluster to support it, "
        + "and at least one runs an older version.";
    private static final String QUERY_TEMPLATE = "FROM %s | EVAL chunks = TOP_SEMANTIC_CHUNKS(body, \"dragons\") "
        + "| KEEP id, chunks | SORT id | LIMIT 10";
    /** Each document is one chunk, its whole body. */
    private static final List<String> BODIES = List.of("dragons breathe fire", "knights sleep in castles");
    /** More than any request needs, so a retry doesn't fail for lack of a response. */
    private static final int QUEUED_RESPONSES = 10;

    private static MockWebServer embeddingServer;

    @ClassRule
    public static ElasticsearchCluster cluster = buildCluster();

    private final boolean useLegacyFormat;

    @BeforeClass
    public static void startEmbeddingServer() throws IOException {
        embeddingServer = new MockWebServer();
        embeddingServer.start();
    }

    @AfterClass
    public static void stopEmbeddingServer() {
        if (embeddingServer != null) {
            embeddingServer.close();
            embeddingServer = null;
        }
    }

    public SemanticTopChunksUpgradeIT(@Name("upgradedNodes") int upgradedNodes, @Name("useLegacyFormat") boolean useLegacyFormat) {
        super(upgradedNodes);
        this.useLegacyFormat = useLegacyFormat;
    }

    @ParametersFactory(shuffle = false)
    public static Iterable<Object[]> parameters() {
        return IntStream.rangeClosed(0, NODE_NUM)
            .boxed()
            .flatMap(n -> Stream.of(new Object[] { n, false }, new Object[] { n, true }))
            .toList();
    }

    @Override
    protected ElasticsearchCluster getUpgradeCluster() {
        return cluster;
    }

    public void testTopSemanticChunksThroughTheUpgrade() throws Exception {
        if (isOldCluster()) {
            assumeFalse(
                "Legacy format index creation is not supported on clusters with index version ["
                    + IndexVersions.SEMANTIC_TEXT_LEGACY_FORMAT_FORBIDDEN
                    + "] or later",
                useLegacyFormat && minimumIndexVersion().onOrAfter(IndexVersions.SEMANTIC_TEXT_LEGACY_FORMAT_FORBIDDEN)
            );
            createAndPopulateIndex();
        } else {
            assumeTrue("Skipping because index was not created in the old cluster phase", indexExists(getIndexName()));
            if (isMixedCluster()) {
                assertTheUpgradedNodeRejectsTheCall();
            } else {
                assertTheUpgradedClusterAnswers();
            }
        }
    }

    private void createAndPopulateIndex() throws IOException {
        final String indexName = getIndexName();
        enqueueEmbeddings();
        Request endpoint = new Request("PUT", "/_inference/text_embedding/" + getInferenceId());
        endpoint.setJsonEntity(Strings.format("""
            {
              "service": "openai",
              "service_settings": {
                "api_key": "test-key",
                "url": "http://%s",
                "model_id": "text-embedding-ada-002",
                "similarity": "cosine"
              }
            }
            """, embeddingServer.getHttpAddress()));
        assertOK(client().performRequest(endpoint));

        createIndex(
            indexName,
            Settings.builder().put(InferenceMetadataFieldsMapper.USE_LEGACY_SEMANTIC_TEXT_FORMAT.getKey(), useLegacyFormat).build(),
            Strings.format("""
                {
                  "properties": {
                    "id": { "type": "keyword" },
                    "body": { "type": "semantic_text", "inference_id": "%s" }
                  }
                }
                """, getInferenceId())
        );

        for (int i = 0; i < BODIES.size(); i++) {
            enqueueEmbeddings();
            Request doc = new Request("PUT", "/" + indexName + "/_doc/" + (i + 1));
            doc.addParameter("refresh", "true");
            doc.setJsonEntity(Strings.format("{\"id\": \"%s\", \"body\": \"%s\"}", i + 1, BODIES.get(i)));
            assertOK(client().performRequest(doc));
        }
    }

    /** An upgraded node rejects the call during analysis whatever the index format. */
    private void assertTheUpgradedNodeRejectsTheCall() throws IOException {
        assumeFalse("an older node already has TOP_SEMANTIC_CHUNKS", everyNodeHasTheFunction());
        // Node 0 is always the first node to be upgraded.
        HttpHost[] upgradedNode = { HttpHost.create("http://" + cluster.getHttpAddress(0)) };
        try (RestClient coordinator = buildClient(restClientSettings(), upgradedNode)) {
            assumeTrue("the upgraded node has TOP_SEMANTIC_CHUNKS", nodeHasTheFunction(coordinator));

            ResponseException e = expectThrows(ResponseException.class, () -> query(coordinator));

            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
            assertThat(e.getMessage(), containsString(VERSION_ERROR));
        }
    }

    /** The legacy format returns {@code null} and a warning that names the index and carries the location of the call. */
    private void assertTheUpgradedClusterAnswers() throws IOException {
        assumeTrue("every node has TOP_SEMANTIC_CHUNKS", everyNodeHasTheFunction());
        enqueueEmbeddings();

        Response response = query(client());

        List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
        if (useLegacyFormat) {
            assertThat(rows, equalTo(List.of(Arrays.asList("1", null), Arrays.asList("2", null))));
            assertThat(response.getWarnings(), hasItem(matchesPattern(legacyFormatWarning())));
        } else {
            assertThat(rows.size(), equalTo(BODIES.size()));
            for (int i = 0; i < BODIES.size(); i++) {
                assertThat(rows.get(i).get(0), equalTo(String.valueOf(i + 1)));
                assertThat(String.valueOf(rows.get(i).get(1)).strip(), equalTo(BODIES.get(i)));
            }
        }
    }

    private String legacyFormatWarning() {
        return "Line \\d+:\\d+ \\[TOP_SEMANTIC_CHUNKS\\(.*\\)\\]: TOP_SEMANTIC_CHUNKS returns null for index \\["
            + getIndexName()
            + "\\]: it uses the legacy semantic_text format\\. Reindex it to get stored chunks\\.";
    }

    private Response query(RestClient coordinator) throws IOException {
        Request request = new Request("POST", "/_query");
        String query = Strings.format(QUERY_TEMPLATE, getIndexName());
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        return coordinator.performRequest(request);
    }

    private boolean everyNodeHasTheFunction() throws IOException {
        return clusterHasCapability("POST", "/_query", List.of(), List.of(CAPABILITY)).orElse(false);
    }

    /** {@code local_only}: the pinned node's own answer, not the AND across all nodes. */
    private static boolean nodeHasTheFunction(RestClient node) throws IOException {
        Request request = new Request("GET", "_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query");
        request.addParameter("capabilities", CAPABILITY);
        request.addParameter("local_only", "true");
        return Boolean.TRUE.equals(entityAsMap(node.performRequest(request)).get("supported"));
    }

    private String getIndexName() {
        return INDEX_BASE_NAME + (useLegacyFormat ? "_legacy" : "_new");
    }

    private String getInferenceId() {
        return getIndexName() + "-embeddings";
    }

    private static void enqueueEmbeddings() {
        embeddingServer.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(
                i -> embeddingServer.enqueue(new MockResponse().setResponseCode(200).setBody(SemanticTopChunksUpgradeIT::embeddingsFor))
            );
    }

    /**
     * An OpenAI embeddings response with one embedding per input, in the JSON array shape old and new nodes both read: one vector
     * for a text about dragons, the orthogonal one otherwise.
     */
    private static String embeddingsFor(MockRequest request) {
        Map<String, Object> body = XContentHelper.convertToMap(JsonXContent.jsonXContent, request.getBody(), false);
        List<?> inputs = body.get("input") instanceof List<?> list ? list : List.of(body.get("input"));
        String data = String.join(
            ",",
            IntStream.range(0, inputs.size())
                .mapToObj(
                    i -> Strings.format(
                        "{\"object\": \"embedding\", \"index\": %d, \"embedding\": %s}",
                        i,
                        String.valueOf(inputs.get(i)).contains("dragon") ? "[1.0, 0.0]" : "[0.0, 1.0]"
                    )
                )
                .toList()
        );
        return Strings.format("""
            {"object": "list", "data": [%s], "model": "text-embedding-ada-002", "usage": {"prompt_tokens": 8, "total_tokens": 8}}
            """, data);
    }
}
