/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.mixed;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.elasticsearch.Version;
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
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.http.MockRequest;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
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
 * {@code TOP_SNIPPETS} chunk mode sent to a current node of a cluster that still has older nodes, which can't read the chunk
 * column. {@code type: auto}, which is also the default, falls back to lexical snippets with a warning and {@code type: semantic}
 * fails during analysis, both before a data node runs anything. {@code lexical} is unaffected.
 * <p>
 * The indices are {@code semantic_text} with an {@code openai} endpoint that points at a {@link MockWebServer}, because this project
 * has no inference test plugin and the plugin can't be installed on older nodes. One index is pinned to the older nodes and the
 * other to the current ones, so the lexical fallback provably reads shards on both. Documents that match the call return their
 * text, as it is shorter than a snippet, and the ones that don't keep their row with {@code null}: all-{@code null} cells would
 * mean the older node didn't read the {@code semantic_text} value, so the tests assert every cell, not only the ids.
 * <p>
 * The version diagnostic needs the coordinator to see a {@code semantic_text} field on the older nodes. Their field-caps response
 * only says so from 9.5.0 on ({@code field_caps.inference_field}); 9.3 and 9.4 advertise the same ES|QL capabilities but report the
 * field as {@code text}. Those tests skip unless every node has the feature, and
 * {@link #testAnOlderNodeThatReportsSemanticTextAsTextIsNotSemantic} covers the other case, using only the index on the older
 * nodes, whose field caps come from an older node for certain.
 * <p>
 * Queries go to current nodes only, as {@code AbstractMixedClusterEsqlCurrCoordSpecIT} does. {@code GET _capabilities} asks every
 * node and answers for all of them, so a mixed cluster never reports the chunk mode; that check uses {@code local_only} on the
 * coordinating node instead. The tests skip without an older node, without the chunk mode on the coordinator (release builds) and
 * when an older node doesn't have {@code TOP_SNIPPETS} at all.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class TopSnippetsChunksMixedIT extends ESRestTestCase {
    private static final String OLD_INDEX = "top_snippets_chunks_mixed_old";
    private static final String CURRENT_INDEX = "top_snippets_chunks_mixed_current";
    private static final String BOTH_INDICES = CURRENT_INDEX + "," + OLD_INDEX;
    private static final String ENDPOINT = "top-snippets-chunks-mixed";
    private static final String CHUNKS_CAPABILITY = "fn_top_snippets_semantic_chunks";
    private static final String TOP_SNIPPETS_CAPABILITY = "top_snippets_function";
    private static final String VERSION_REASON = "at least one queried node or cluster runs a version that cannot return them";
    private static final String VERSION_ERROR = "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: "
        + VERSION_REASON
        + ".";
    private static final String NOT_SEMANTIC_ERROR =
        "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: " + "it is not a semantic_text field.";
    /** Marks {@code semantic_text} as an inference field in field-caps responses, which only 9.5.0 and later nodes do. */
    private static final String INFERENCE_FIELD_CAPS = FieldCapabilitiesFeatures.FIELD_CAPS_INFERENCE_FIELD.id();
    private static final String FALLBACK_WARNING = "Line \\d+:\\d+: \\[TOP_SNIPPETS\\] returns lexical snippets instead of the stored "
        + "chunks of \\[body\\]: "
        + VERSION_REASON
        + "\\.";
    /** More than any request needs, so a retry doesn't fail for lack of a response. */
    private static final int QUEUED_RESPONSES = 20;

    /** A document of each index, and what a lexical call for "dragons" returns for it: its text, or {@code null} if it doesn't match. */
    private record Doc(String suffix, String body, String lexicalSnippet) {}

    private static final List<Doc> DOCS = List.of(
        new Doc("1", "dragons breathe fire", "dragons breathe fire"),
        new Doc("2", "knights sleep in castles", null),
        new Doc("3", "dragons guard the gold", "dragons guard the gold"),
        new Doc("4", "knights ride at dawn", null)
    );

    private static MockWebServer embeddingServer;

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.mixedVersionCluster();

    private RestClient coordinator;
    private boolean everyNodeMarksInferenceFields;

    @BeforeClass
    public static void startEmbeddingServer() throws IOException {
        embeddingServer = new MockWebServer();
        embeddingServer.start();
    }

    @AfterClass
    public static void stopEmbeddingServer() {
        embeddingServer.close();
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void createIndicesAndPinTheCoordinator() throws IOException {
        List<String> currentAddresses = new ArrayList<>();
        List<String> currentNames = new ArrayList<>();
        List<String> olderNames = new ArrayList<>();
        ObjectPath nodes = ObjectPath.createFromResponse(client().performRequest(new Request("GET", "/_nodes")));
        Map<String, Object> all = nodes.evaluate("nodes");
        for (String id : all.keySet()) {
            String version = nodes.evaluate("nodes." + id + ".version");
            String name = nodes.evaluate("nodes." + id + ".name");
            if (Version.fromString(version.replace("-SNAPSHOT", "")).before(Version.CURRENT)) {
                olderNames.add(name);
            } else {
                currentNames.add(name);
                currentAddresses.add(nodes.evaluate("nodes." + id + ".http.publish_address"));
            }
        }
        assumeFalse("the cluster has a node of an older version", olderNames.isEmpty());
        assumeFalse("the cluster has a current node", currentNames.isEmpty());
        coordinator = buildClient(restClientSettings(), parseClusterHosts(String.join(",", currentAddresses)).toArray(HttpHost[]::new));
        assumeTrue("the coordinating node has TOP_SNIPPETS chunk mode", coordinatorHasChunkMode());
        assumeTrue("every node has TOP_SNIPPETS", hasCapability(false, TOP_SNIPPETS_CAPABILITY));
        Map<String, Set<String>> features = getClusterStateFeatures(client());
        everyNodeMarksInferenceFields = features.isEmpty() == false
            && features.values().stream().allMatch(nodeFeatures -> nodeFeatures.contains(INFERENCE_FIELD_CAPS));

        enqueueEmbeddings();
        Request endpoint = new Request("PUT", "/_inference/text_embedding/" + ENDPOINT);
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
        assertOK(coordinator.performRequest(endpoint));

        createPinnedIndex(OLD_INDEX, olderNames);
        createPinnedIndex(CURRENT_INDEX, currentNames);
        ensureGreen(OLD_INDEX + "," + CURRENT_INDEX);
        indexDocs(OLD_INDEX, "old-");
        indexDocs(CURRENT_INDEX, "current-");
    }

    private void createPinnedIndex(String index, List<String> nodeNames) throws IOException {
        createIndex(
            index,
            Settings.builder()
                .put("index.number_of_shards", 2)
                .put("index.number_of_replicas", 0)
                .put("index.routing.allocation.include._name", String.join(",", nodeNames))
                .build(),
            Strings.format("""
                "properties": {
                  "id": {"type": "keyword"},
                  "body": {"type": "semantic_text", "inference_id": "%s"}
                }
                """, ENDPOINT)
        );
    }

    private void indexDocs(String index, String idPrefix) throws IOException {
        enqueueEmbeddings();
        StringBuilder bulk = new StringBuilder();
        for (Doc doc : DOCS) {
            bulk.append(Strings.format("{\"index\":{\"_id\":\"%s%s\"}}\n", idPrefix, doc.suffix()));
            bulk.append(Strings.format("{\"id\": \"%s%s\", \"body\": \"%s\"}\n", idPrefix, doc.suffix(), doc.body()));
        }
        Request request = new Request("POST", "/" + index + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        assertThat(ObjectPath.createFromResponse(coordinator.performRequest(request)).evaluate("errors"), equalTo(false));
    }

    @After
    public void deleteTheIndicesAndTheEndpoint() throws IOException {
        if (coordinator != null) {
            for (String index : List.of(OLD_INDEX, CURRENT_INDEX)) {
                Request deleteIndex = new Request("DELETE", "/" + index);
                deleteIndex.addParameter("ignore", "404");
                coordinator.performRequest(deleteIndex);
            }
            Request deleteEndpoint = new Request("DELETE", "/_inference/text_embedding/" + ENDPOINT);
            deleteEndpoint.addParameter("ignore", "404");
            coordinator.performRequest(deleteEndpoint);
            coordinator.close();
        }
        embeddingServer.clearResponses();
    }

    /**
     * The fallback runs the lexical call on every data node, older ones included, says why it did not return chunks, and returns
     * the text of the documents that match and {@code null} for the others, on both indices.
     */
    public void testAutoFallsBackToLexicalWithAWarning() throws IOException {
        assumeTrue("every node marks semantic_text as an inference field (9.5.0 or later)", everyNodeMarksInferenceFields);
        for (String options : List.of("", ", {\"type\": \"auto\"}", ", {\"type\": \"auto\", \"num_snippets\": 1}")) {
            Response response = query(snippetsQuery(options));

            assertThat(options, rows(response), equalTo(lexicalRows()));
            assertThat(options, response.getWarnings(), hasItem(matchesPattern(FALLBACK_WARNING)));
        }
    }

    /**
     * The decision is made per call, not per column, so a call that is only used in a filter falls back too. Only the documents the
     * call matches pass the filter, from both indices.
     */
    public void testTheFallbackAlsoAppliesInAFilter() throws IOException {
        assumeTrue("every node marks semantic_text as an inference field (9.5.0 or later)", everyNodeMarksInferenceFields);
        Response response = query(
            "FROM " + BOTH_INDICES + " | WHERE MV_COUNT(TOP_SNIPPETS(body, \"dragons\")) > 0 | KEEP id | SORT id | LIMIT 10"
        );

        assertThat(rows(response), equalTo(List.of(List.of("current-1"), List.of("current-3"), List.of("old-1"), List.of("old-3"))));
        assertThat(response.getWarnings(), hasItem(matchesPattern(FALLBACK_WARNING)));
    }

    /** Analysis fails the query with the reason, so no older node ever sees a chunk column. */
    public void testSemanticFailsWithTheReason() throws IOException {
        assumeTrue("every node marks semantic_text as an inference field (9.5.0 or later)", everyNodeMarksInferenceFields);
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> query(snippetsQuery(", {\"type\": \"semantic\", \"num_snippets\": 1}"))
        );

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason"), containsString(VERSION_ERROR));
    }

    /** {@code lexical} is today's call: no warning, no error, and the {@code type} option is not sent to the older nodes. */
    public void testLexicalIsUnaffected() throws IOException {
        assumeTrue("every node marks semantic_text as an inference field (9.5.0 or later)", everyNodeMarksInferenceFields);
        Response response = query(snippetsQuery(", {\"type\": \"lexical\", \"num_snippets\": 1}"));

        assertThat(rows(response), equalTo(lexicalRows()));
        assertThat(response.getWarnings(), not(hasItem(containsString("returns lexical snippets"))));
    }

    /**
     * After {@code FORK} and {@code FUSE} the call reads the field of every branch, and the version check still covers all of them:
     * {@code auto} falls back to lexical snippets with the warning and {@code semantic} fails with the reason, as without them.
     * The branches overlap and together find every document of both indices, so {@code FUSE} keeps the lexical snippet of each.
     */
    public void testAfterFuseTheVersionFallbackStillApplies() throws IOException {
        assumeTrue("every node marks semantic_text as an inference field (9.5.0 or later)", everyNodeMarksInferenceFields);
        assumeTrue(
            "FORK and FUSE on every node, and TOP_SNIPPETS chunks after them on the coordinating node",
            hasCapability(false, EsqlCapabilities.Cap.FORK_V9.capabilityName())
                && hasCapability(false, EsqlCapabilities.Cap.FUSE_V6.capabilityName())
                && hasCapability(true, "fn_top_snippets_semantic_chunks_after_fork")
        );
        String query = "FROM "
            + BOTH_INDICES
            + " METADATA _id, _index, _score"
            + " | FORK (WHERE id LIKE \"*-1\" OR id LIKE \"*-2\" | SORT id | LIMIT 10)"
            + " (WHERE id LIKE \"*-2\" OR id LIKE \"*-3\" OR id LIKE \"*-4\" | SORT id | LIMIT 10)"
            + " | FUSE"
            + " | EVAL snippets = TOP_SNIPPETS(body, \"dragons\"%s) | KEEP id, snippets | SORT id | LIMIT 10";

        Response response = query(Strings.format(query, ""));
        assertThat(rows(response), equalTo(lexicalRows()));
        assertThat(response.getWarnings(), hasItem(matchesPattern(FALLBACK_WARNING)));

        ResponseException e = expectThrows(
            ResponseException.class,
            () -> query(Strings.format(query, ", {\"type\": \"semantic\", \"num_snippets\": 1}"))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason"), containsString(VERSION_ERROR));
    }

    public void testAQueryWithoutTheCallIsUnaffected() throws IOException {
        Response response = query("FROM " + BOTH_INDICES + " | KEEP id | SORT id | LIMIT 10");

        assertThat(ids(response), equalTo(sortedIds()));
        assertThat(response.getWarnings(), not(hasItem(containsString("TOP_SNIPPETS"))));
    }

    /**
     * An older node before 9.5.0 reports {@code semantic_text} as plain {@code text}, so a field of an index that lives only on older
     * nodes is a text field to the coordinator, which never gets to the version check: {@code auto} returns rows without a warning
     * and {@code semantic} fails because the field isn't {@code semantic_text}. Only the ids are asserted, as what such a node
     * returns for the lexical call is not known here.
     */
    public void testAnOlderNodeThatReportsSemanticTextAsTextIsNotSemantic() throws IOException {
        assumeFalse("every node marks semantic_text as an inference field (before 9.5.0 only)", everyNodeMarksInferenceFields);
        String query = "FROM "
            + OLD_INDEX
            + " | EVAL snippets = TOP_SNIPPETS(body, \"dragons\"%s) | KEEP id, snippets | SORT id | LIMIT 10";

        Response response = query(Strings.format(query, ", {\"type\": \"auto\"}"));
        assertThat(ids(response), equalTo(List.of("old-1", "old-2", "old-3", "old-4")));
        assertThat(response.getWarnings(), not(hasItem(containsString("returns lexical snippets"))));

        ResponseException e = expectThrows(ResponseException.class, () -> query(Strings.format(query, ", {\"type\": \"semantic\"}")));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason"), containsString(NOT_SEMANTIC_ERROR));
    }

    /** Every document of both indices, by id. */
    private static List<Object> sortedIds() {
        return DOCS.stream()
            .flatMap(doc -> Stream.of("current-" + doc.suffix(), "old-" + doc.suffix()))
            .sorted()
            .<Object>map(id -> id)
            .toList();
    }

    /** The id and the lexical snippet of every document of both indices, sorted by id. */
    private static List<List<Object>> lexicalRows() {
        return DOCS.stream()
            .flatMap(
                doc -> Stream.of(
                    Arrays.<Object>asList("current-" + doc.suffix(), doc.lexicalSnippet()),
                    Arrays.<Object>asList("old-" + doc.suffix(), doc.lexicalSnippet())
                )
            )
            .sorted(Comparator.comparing(row -> (String) row.get(0)))
            .toList();
    }

    private static List<List<Object>> rows(Response response) throws IOException {
        List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
        return rows.stream().map(row -> row.stream().map(cell -> cell instanceof String text ? text.strip() : cell).toList()).toList();
    }

    private static String snippetsQuery(String callOptions) {
        return "FROM "
            + BOTH_INDICES
            + " | EVAL snippets = TOP_SNIPPETS(body, \"dragons\""
            + callOptions
            + ") | KEEP id, snippets | SORT id | LIMIT 10";
    }

    private Response query(String query) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        return coordinator.performRequest(request);
    }

    private static List<Object> ids(Response response) throws IOException {
        List<List<Object>> rows = ObjectPath.createFromResponse(response).evaluate("values");
        return rows.stream().map(row -> row.get(0)).toList();
    }

    private boolean coordinatorHasChunkMode() throws IOException {
        return hasCapability(true, CHUNKS_CAPABILITY)
            && hasCapability(true, EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName());
    }

    /** {@code localOnly}: the pinned node's own answer, instead of the AND across all nodes. */
    private boolean hasCapability(boolean localOnly, String capability) throws IOException {
        Request request = new Request("GET", "_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query");
        request.addParameter("capabilities", capability);
        if (localOnly) {
            request.addParameter("local_only", "true");
        }
        return Boolean.TRUE.equals(entityAsMap(coordinator.performRequest(request)).get("supported"));
    }

    private static void enqueueEmbeddings() {
        embeddingServer.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(
                i -> embeddingServer.enqueue(new MockResponse().setResponseCode(200).setBody(TopSnippetsChunksMixedIT::embeddingsFor))
            );
    }

    /** An OpenAI embeddings response with one embedding per input: one vector for a text about dragons, the orthogonal one otherwise. */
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
