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
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.http.MockRequest;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.ProfileLogger;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Counts the inference requests a {@code TOP_SEMANTIC_CHUNKS} query sends: one per distinct query text and endpoint, shared with a
 * {@code MATCH} that uses the same text.
 * <p>
 * The endpoints are built-in {@code openai} {@code text_embedding} endpoints that point at {@link MockWebServer}s, as in
 * {@code RemoteSemanticTextIT}, so every request the nodes send is visible to the test and no test plugin changes the path under
 * test. The mock answers every request with one fixed embedding per input, so ranking is not what this class checks; the parity
 * test checks it. {@link MockWebServer} serves queued responses only, so each query is preceded by more responses than it should
 * need, and the assertion is on the requests received.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class SemanticTopChunksInferenceIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster();

    @Rule(order = Integer.MIN_VALUE)
    public ProfileLogger profileLogger = new ProfileLogger();

    private static final String ENDPOINT_A = "mock-embeddings-a";
    private static final String ENDPOINT_B = "mock-embeddings-b";
    private static final String TEXT = "how do dragons breathe fire";
    private static final String OTHER_TEXT = "where do knights sleep";
    /** More than any query here needs, so that an extra request is counted rather than failing for lack of a response. */
    private static final int QUEUED_RESPONSES = 10;

    private static MockWebServer serverA;
    private static MockWebServer serverB;

    @BeforeClass
    public static void startServers() throws IOException {
        serverA = new MockWebServer();
        serverA.start();
        serverB = new MockWebServer();
        serverB.start();
    }

    @AfterClass
    public static void stopServers() {
        serverA.close();
        serverB.close();
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void setUpIndices() throws IOException {
        assumeTrue(
            "TOP_SEMANTIC_CHUNKS engine and semantic_text field caps are not available",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of("fn_top_semantic_chunks_engine", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
            )
        );
        createEndpointAndIndex(serverA, ENDPOINT_A, "docs-a");
        createEndpointAndIndex(serverB, ENDPOINT_B, "docs-b");
    }

    @After
    public void deleteIndicesAndEndpoints() throws IOException {
        adminClient().performRequest(new Request("DELETE", "*"));
        for (String endpoint : List.of(ENDPOINT_A, ENDPOINT_B)) {
            try {
                adminClient().performRequest(new Request("DELETE", "/_inference/" + endpoint));
            } catch (ResponseException e) {
                // 404 means the endpoint was never created, because setUpIndices was skipped
                if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                    throw e;
                }
            }
        }
        serverA.clearResponses();
        serverB.clearResponses();
    }

    public void testMatchAndFunctionWithTheSameTextShareOneRequest() throws IOException {
        runAndAssertRequests(query("docs-a", TEXT, TEXT), 1, 0);
    }

    public void testDifferentTextsSendTwoRequests() throws IOException {
        runAndAssertRequests(query("docs-a", TEXT, OTHER_TEXT), 2, 0);
    }

    public void testFunctionWithoutMatchSendsOneRequest() throws IOException {
        runAndAssertRequests(query("docs-a", null, TEXT), 1, 0);
    }

    public void testIndexPatternWithTwoEndpointsSendsOneRequestPerEndpoint() throws IOException {
        runAndAssertRequests(query("docs-a,docs-b", TEXT, TEXT), 1, 1);
    }

    public void testIndexPatternWithTwoEndpointsAndNoMatchSendsOneRequestPerEndpoint() throws IOException {
        runAndAssertRequests(query("docs-a,docs-b", null, TEXT), 1, 1);
    }

    public void testInferenceFailureFailsTheQueryAndNamesTheEndpoint() throws IOException {
        serverA.clearRequests();
        serverA.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES).forEach(i -> serverA.enqueue(new MockResponse().setResponseCode(500).setBody("""
            {"error": {"message": "the mock failed on purpose", "type": "server_error"}}
            """)));

        ResponseException e = expectThrows(ResponseException.class, () -> runQuery(query("docs-a", null, TEXT)));

        assertThat(e.getMessage(), containsString("inference entity id [" + ENDPOINT_A + "]"));
        assertThat(e.getMessage(), containsString("500"));
        assertThat("the failing endpoint was called", serverA.requests().size(), not(equalTo(0)));
    }

    /** A query over {@code from} that ranks chunks for {@code chunkText}, after a {@code MATCH} on {@code matchText} unless it is null. */
    private static String query(String from, String matchText, String chunkText) {
        return Strings.format("""
            FROM %s
            %s
            | EVAL chunks = TOP_SEMANTIC_CHUNKS(body, "%s", {"num_chunks": 2})
            | KEEP title, chunks
            | LIMIT 10
            """, from, matchText == null ? "" : Strings.format("| WHERE MATCH(body, \"%s\")", matchText), chunkText);
    }

    /**
     * Runs the query with embeddings queued on both servers and asserts how many requests each received. Each document has one
     * chunk, its whole body, so a query that returned without chunks would not pass.
     */
    private void runAndAssertRequests(String query, int expectedRequestsToA, int expectedRequestsToB) throws IOException {
        serverA.clearRequests();
        serverB.clearRequests();
        enqueueEmbeddings(serverA);
        enqueueEmbeddings(serverB);

        List<?> rows = (List<?>) runQuery(query).get("values");

        assertThat("requests to " + ENDPOINT_A, serverA.requests(), hasSize(expectedRequestsToA));
        assertThat("requests to " + ENDPOINT_B, serverB.requests(), hasSize(expectedRequestsToB));
        assertThat(rows, hasSize(expectedRequestsToB == 0 ? 1 : 2));
        for (Object row : rows) {
            assertThat("a document's only chunk is its body", ((List<?>) row).get(1).toString().strip(), containsString("body of"));
        }
    }

    private Map<String, Object> runQuery(String query) throws IOException {
        return RestEsqlTestCase.runEsqlSync(
            RestEsqlTestCase.requestObjectBuilder().query(query),
            new AssertWarnings.NoWarnings(),
            profileLogger
        );
    }

    private static void createEndpointAndIndex(MockWebServer server, String endpoint, String index) throws IOException {
        // creating the endpoint and indexing the document each cost one request
        enqueueEmbeddings(server);
        Request create = new Request("PUT", "/_inference/text_embedding/" + endpoint);
        create.setJsonEntity(Strings.format("""
            {
              "service": "openai",
              "service_settings": {
                "api_key": "test-key",
                "url": "http://%s",
                "model_id": "text-embedding-ada-002",
                "similarity": "cosine"
              }
            }
            """, server.getHttpAddress()));
        assertOK(adminClient().performRequest(create));

        Request mapping = new Request("PUT", "/" + index);
        mapping.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": {"type": "keyword"},
                  "body": {"type": "semantic_text", "inference_id": "%s"}
                }
              }
            }
            """, endpoint));
        assertOK(adminClient().performRequest(mapping));

        Request doc = new Request("PUT", "/" + index + "/_doc/1");
        doc.addParameter("refresh", "true");
        doc.setJsonEntity(Strings.format("""
            {"title": "%s", "body": "body of %s"}
            """, index, index));
        assertOK(adminClient().performRequest(doc));
        server.clearRequests();
    }

    private static void enqueueEmbeddings(MockWebServer server) {
        server.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(i -> server.enqueue(new MockResponse().setResponseCode(200).setBody(SemanticTopChunksInferenceIT::embeddingsFor)));
    }

    /** An OpenAI embeddings response with one embedding for every input of the request. */
    private static String embeddingsFor(MockRequest request) {
        Map<String, Object> body = XContentHelper.convertToMap(JsonXContent.jsonXContent, request.getBody(), false);
        int inputs = body.get("input") instanceof List<?> list ? list.size() : 1;
        String data = String.join(
            ",",
            IntStream.range(0, inputs)
                .mapToObj(i -> Strings.format("{\"object\": \"embedding\", \"index\": %d, \"embedding\": [0.0123, -0.0123]}", i))
                .toList()
        );
        return Strings.format("""
            {"object": "list", "data": [%s], "model": "text-embedding-ada-002", "usage": {"prompt_tokens": 8, "total_tokens": 8}}
            """, data);
    }
}
