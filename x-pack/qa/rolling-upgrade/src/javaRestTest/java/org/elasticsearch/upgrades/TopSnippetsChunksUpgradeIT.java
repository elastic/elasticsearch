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
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFeatures;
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
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.not;

/**
 * {@code TOP_SNIPPETS} chunk mode through a rolling upgrade, on a new-format {@code semantic_text} index and a legacy-format one. The
 * old cluster indexes through an {@code openai} endpoint that points at a {@link MockWebServer}; unlike {@code SemanticTextUpgradeIT}
 * it can't use precomputed embeddings, because chunk mode embeds the query.
 * <p>
 * While an older node is in the cluster, an upgraded node answers {@code type: auto} (also the default) with lexical snippets and a
 * warning, and fails {@code type: semantic} with the version error, whatever the index format. Once every node is upgraded, the
 * new-format index returns each document's chunks and the legacy-format index returns {@code null} with the reindex warning, which a
 * data node raises and which must carry the location of the call.
 * <p>
 * {@code GET _capabilities} asks every node and answers for all of them, so a mixed cluster never reports chunk mode. The mixed
 * phase queries node 0, always the first upgraded node, and checks it alone ({@code local_only}). A cluster upgraded from a
 * detached build of main may have old nodes that already have chunk mode; there is no version fallback then, so the phase skips. It
 * also skips when an old node doesn't have {@code TOP_SNIPPETS} at all, which the lexical fallback needs.
 * <p>
 * Each index is a single shard pinned to the node that is upgraded last, so that during the mixed phases every document is read
 * from an old shard and, as the fallback is lexical, the cells prove it: the matching document returns its text and the other one
 * keeps its row with {@code null}. All-{@code null} cells would mean the old node did not read the {@code semantic_text} value.
 * <p>
 * The version diagnostic needs the upgraded node to see a {@code semantic_text} field on the old one. Its field-caps response only
 * says so from 9.5.0 on ({@code field_caps.inference_field}); 9.3 and 9.4 advertise the same ES|QL capabilities but report the field
 * as {@code text}, so a cluster that starts there gets the non-semantic expectations in the mixed phase instead, and the
 * fully-upgraded phase is the same for every starting version.
 */
public class TopSnippetsChunksUpgradeIT extends AbstractXpackRollingUpgradeTestCase {
    private static final String CHUNKS_CAPABILITY = "fn_top_snippets_semantic_chunks";
    private static final String TOP_SNIPPETS_CAPABILITY = "top_snippets_function";
    private static final String INDEX_BASE_NAME = "top_snippets_chunks_upgrade";
    private static final String VERSION_REASON = "at least one queried node or cluster runs a version that cannot return them";
    private static final String VERSION_ERROR = "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: "
        + VERSION_REASON
        + ".";
    private static final String FALLBACK_WARNING = "Line \\d+:\\d+: \\[TOP_SNIPPETS\\] returns lexical snippets instead of the stored "
        + "chunks of \\[body\\]: "
        + VERSION_REASON
        + "\\.";
    private static final String QUERY_TEMPLATE = "FROM %s | EVAL chunks = TOP_SNIPPETS(body, \"dragons\"%s) "
        + "| KEEP id, chunks | SORT id | LIMIT 10";
    private static final String SEMANTIC = ", {\"type\": \"semantic\"}";
    private static final String AUTO = ", {\"type\": \"auto\"}";
    private static final String LEXICAL = ", {\"type\": \"lexical\"}";
    private static final String NOT_SEMANTIC_ERROR =
        "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: " + "it is not a semantic_text field.";
    /** Marks {@code semantic_text} as an inference field in field-caps responses, which only 9.5.0 and later nodes do. */
    private static final String INFERENCE_FIELD_CAPS = FieldCapabilitiesFeatures.FIELD_CAPS_INFERENCE_FIELD.id();
    private static final String NO_OPTIONS = "";
    /** Each document is one chunk, its whole body. The first one matches the call and the second one doesn't. */
    private static final List<String> BODIES = List.of("dragons breathe fire", "knights sleep in castles");
    /** What a lexical call returns for each of them: the text of the match, and {@code null} for the other. */
    private static final List<List<Object>> LEXICAL_ROWS = List.of(Arrays.asList("1", BODIES.get(0)), Arrays.asList("2", null));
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

    public TopSnippetsChunksUpgradeIT(@Name("upgradedNodes") int upgradedNodes, @Name("useLegacyFormat") boolean useLegacyFormat) {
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

    public void testTopSnippetsChunksThroughTheUpgrade() throws Exception {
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
            ensureGreen(getIndexName());
            if (isMixedCluster()) {
                assertTheUpgradedNodeFallsBackOrRejects();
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
            Settings.builder()
                .put(InferenceMetadataFieldsMapper.USE_LEGACY_SEMANTIC_TEXT_FORMAT.getKey(), useLegacyFormat)
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.routing.allocation.include._name", cluster.getName(NODE_NUM - 1))
                .build(),
            Strings.format("""
                {
                  "properties": {
                    "id": { "type": "keyword" },
                    "body": { "type": "semantic_text", "inference_id": "%s" }
                  }
                }
                """, getInferenceId())
        );

        ensureGreen(indexName);
        for (int i = 0; i < BODIES.size(); i++) {
            enqueueEmbeddings();
            Request doc = new Request("PUT", "/" + indexName + "/_doc/" + (i + 1));
            doc.addParameter("refresh", "true");
            doc.setJsonEntity(Strings.format("{\"id\": \"%s\", \"body\": \"%s\"}", i + 1, BODIES.get(i)));
            assertOK(client().performRequest(doc));
        }
    }

    /** An upgraded node decides during analysis, whatever the index format, so no old node ever sees a chunk column. */
    private void assertTheUpgradedNodeFallsBackOrRejects() throws IOException {
        assumeFalse("an older node already has TOP_SNIPPETS chunk mode", everyNodeHasChunkMode());
        assumeTrue(
            "every node has TOP_SNIPPETS",
            clusterHasCapability("POST", "/_query", List.of(), List.of(TOP_SNIPPETS_CAPABILITY)).orElse(false)
        );
        // Node 0 is always the first node to be upgraded.
        HttpHost[] upgradedNode = { HttpHost.create("http://" + cluster.getHttpAddress(0)) };
        try (RestClient coordinator = buildClient(restClientSettings(), upgradedNode)) {
            assumeTrue("the upgraded node has TOP_SNIPPETS chunk mode", nodeHasChunkMode(coordinator));

            if (everyNodeMarksInferenceFields() == false) {
                assertTheOldNodeReportsSemanticTextAsText(coordinator);
                return;
            }
            for (String options : List.of(NO_OPTIONS, AUTO)) {
                Response response = query(coordinator, options);

                assertThat(options, rows(response), equalTo(LEXICAL_ROWS));
                assertThat(options, response.getWarnings(), hasItem(matchesPattern(FALLBACK_WARNING)));
            }

            Response lexical = query(coordinator, LEXICAL);
            assertThat(rows(lexical), equalTo(LEXICAL_ROWS));
            assertThat(lexical.getWarnings(), not(hasItem(containsString("returns lexical snippets"))));

            ResponseException e = expectThrows(ResponseException.class, () -> query(coordinator, SEMANTIC));

            assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
            assertThat(ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason"), containsString(VERSION_ERROR));
        }
    }

    /**
     * The index is on the old node alone, which before 9.5.0 reports {@code semantic_text} as plain {@code text}. The upgraded node
     * sees a text field and never gets to the version check: {@code auto} returns rows without a warning and {@code semantic} fails
     * because the field isn't {@code semantic_text}. Only the ids are asserted, as what such a node returns for the lexical call is
     * not known here.
     */
    private void assertTheOldNodeReportsSemanticTextAsText(RestClient coordinator) throws IOException {
        Response response = query(coordinator, AUTO);

        assertThat(ids(response), equalTo(List.of("1", "2")));
        assertThat(response.getWarnings(), not(hasItem(containsString("returns lexical snippets"))));

        ResponseException e = expectThrows(ResponseException.class, () -> query(coordinator, SEMANTIC));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason"), containsString(NOT_SEMANTIC_ERROR));
    }

    /**
     * {@code auto} and {@code semantic} agree: chunks for the new format, and for the legacy format {@code null} and a warning that
     * names the index and carries the location of the call.
     */
    private void assertTheUpgradedClusterAnswers() throws IOException {
        assumeTrue("every node has TOP_SNIPPETS chunk mode", everyNodeHasChunkMode());
        for (String options : List.of(SEMANTIC, AUTO, NO_OPTIONS)) {
            enqueueEmbeddings();

            Response response = query(client(), options);

            List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
            if (useLegacyFormat) {
                assertThat(options, rows, equalTo(List.of(Arrays.asList("1", null), Arrays.asList("2", null))));
                assertThat(options, response.getWarnings(), hasItem(matchesPattern(legacyFormatWarning())));
            } else {
                assertThat(options, rows.size(), equalTo(BODIES.size()));
                for (int i = 0; i < BODIES.size(); i++) {
                    assertThat(options, rows.get(i).get(0), equalTo(String.valueOf(i + 1)));
                    assertThat(options, String.valueOf(rows.get(i).get(1)).strip(), equalTo(BODIES.get(i)));
                }
                assertThat(options, response.getWarnings(), not(hasItem(containsString("returns lexical snippets"))));
            }
        }
    }

    private String legacyFormatWarning() {
        return "Line \\d+:\\d+ \\[TOP_SNIPPETS\\(.*\\)\\]: Chunk loading returns null for index \\["
            + getIndexName()
            + "\\]: it uses the legacy semantic_text format\\. Reindex it to get stored chunks\\.";
    }

    private static List<List<Object>> rows(Response response) throws IOException {
        List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
        return rows.stream().map(row -> row.stream().map(cell -> cell instanceof String text ? text.strip() : cell).toList()).toList();
    }

    private static boolean everyNodeMarksInferenceFields() throws IOException {
        Map<String, Set<String>> features = getClusterStateFeatures(client());
        return features.isEmpty() == false
            && features.values().stream().allMatch(nodeFeatures -> nodeFeatures.contains(INFERENCE_FIELD_CAPS));
    }

    private static List<Object> ids(Response response) throws IOException {
        List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
        return rows.stream().map(row -> row.get(0)).toList();
    }

    private Response query(RestClient coordinator, String callOptions) throws IOException {
        Request request = new Request("POST", "/_query");
        String query = Strings.format(QUERY_TEMPLATE, getIndexName(), callOptions);
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        return coordinator.performRequest(request);
    }

    private boolean everyNodeHasChunkMode() throws IOException {
        return clusterHasCapability("POST", "/_query", List.of(), List.of(CHUNKS_CAPABILITY)).orElse(false);
    }

    /** {@code local_only}: the pinned node's own answer, not the AND across all nodes. */
    private static boolean nodeHasChunkMode(RestClient node) throws IOException {
        Request request = new Request("GET", "_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query");
        request.addParameter("capabilities", CHUNKS_CAPABILITY);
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
                i -> embeddingServer.enqueue(new MockResponse().setResponseCode(200).setBody(TopSnippetsChunksUpgradeIT::embeddingsFor))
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
