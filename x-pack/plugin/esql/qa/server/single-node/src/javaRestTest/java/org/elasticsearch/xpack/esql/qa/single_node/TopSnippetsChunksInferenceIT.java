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
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Counts the inference requests a {@code TOP_SNIPPETS} query sends in chunk mode: one per distinct query text and endpoint, shared
 * with a {@code MATCH} that uses the same text and endpoint on any field, and none for a column nothing evaluates or for lexical
 * snippets.
 * <p>
 * Chunk mode is snapshot-only, so every test here skips unless the cluster advertises {@code fn_top_snippets_semantic_chunks}.
 * <p>
 * The endpoints are built-in {@code openai} {@code text_embedding} endpoints that point at {@link MockWebServer}s, as in
 * {@code RemoteSemanticTextIT}, so every request the nodes send is visible to the test and no test plugin changes the path under
 * test. The mock answers every request with one fixed embedding per input, so ranking is not what this class checks; the parity
 * test checks it. {@link MockWebServer} serves queued responses only, so each query is preceded by more responses than it should
 * need, and the assertion is on the requests received.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class TopSnippetsChunksInferenceIT extends ESRestTestCase {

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
            "TOP_SNIPPETS semantic chunks and semantic_text field caps are not available",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of("fn_top_snippets_semantic_chunks", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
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

    /** Inference is shared by text and endpoint, not by field, so a {@code MATCH} on another field of the same endpoint shares it. */
    public void testMatchOnAnotherFieldWithTheSameEndpointSharesOneRequest() throws IOException {
        createTwoFieldIndex(ENDPOINT_A);
        List<?> rows = assertRequests(matchSummaryQuery(), 1, 0);
        assertThat(rows, equalTo(List.of(List.of("docs-two", "body of docs-two"))));
    }

    /** The control for the test above: with the other field on another endpoint, each endpoint embeds the text once. */
    public void testMatchOnAnotherFieldWithAnotherEndpointSendsOneRequestPerEndpoint() throws IOException {
        createTwoFieldIndex(ENDPOINT_B);
        List<?> rows = assertRequests(matchSummaryQuery(), 1, 1);
        assertThat(rows, equalTo(List.of(List.of("docs-two", "body of docs-two"))));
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

    public void testDefaultTypeSendsOneRequest() throws IOException {
        // the default type is auto, which returns chunks for a semantic_text field
        runAndAssertRequests(
            Strings.format(
                "FROM docs-a | EVAL chunks = TOP_SNIPPETS(body, \"%s\", {\"num_snippets\": 2}) | KEEP title, chunks | LIMIT 10",
                TEXT
            ),
            1,
            0
        );
    }

    public void testColumnThatIsDiscardedSendsNoRequest() throws IOException {
        List<?> rows = assertRequests("FROM docs-a | EVAL chunks = " + semantic(TEXT) + " | KEEP title | LIMIT 10", 0, 0);
        assertThat(rows, equalTo(List.of(List.of("docs-a"))));
    }

    public void testLexicalSnippetsSendNoRequest() throws IOException {
        List<?> rows = assertRequests("FROM docs-a | EVAL snippets = " + lexical("body") + " | KEEP snippets | LIMIT 10", 0, 0);
        assertThat(rows, equalTo(List.of(List.of("body of docs-a"))));
    }

    public void testLexicalAndSemanticCallsOnTheSameFieldSendOneRequest() throws IOException {
        List<?> rows = assertRequests(
            "FROM docs-a | EVAL lexical = " + lexical("body") + ", chunks = " + semantic(TEXT) + " | KEEP lexical, chunks | LIMIT 10",
            1,
            0
        );
        // one chunk covers the whole body, so both methods return it
        assertThat(rows, equalTo(List.of(List.of("body of docs-a", "body of docs-a"))));
    }

    /** A sort key that the query drops afterwards still orders the rows, so it is embedded. */
    public void testDroppedSortKeySendsOneRequestAndSorts() throws IOException {
        createMultiDocIndex();
        List<?> rows = assertRequests("FROM docs-multi | EVAL c = " + semantic(TEXT) + " | SORT c DESC | KEEP title | LIMIT 10", 1, 0);
        assertThat(rows, equalTo(List.of(List.of("c"), List.of("b"), List.of("a"))));
    }

    /** A grouping key that the query drops afterwards still groups the rows, so it is embedded and not null. */
    public void testDroppedGroupingKeySendsOneRequestAndGroups() throws IOException {
        createMultiDocIndex();
        List<?> rows = assertRequests("FROM docs-multi | EVAL c = " + semantic(TEXT) + " | STATS n = COUNT(*) BY c | KEEP n", 1, 0);
        assertThat("one group per distinct chunk", rows, equalTo(List.of(List.of(1), List.of(1), List.of(1))));
    }

    /** An alias that a later alias of the same name replaces is never evaluated. */
    public void testShadowedAliasSendsNoRequest() throws IOException {
        List<?> rows = assertRequests("FROM docs-a | EVAL c = " + semantic(TEXT) + " | EVAL c = title | KEEP c | LIMIT 10", 0, 0);
        assertThat(rows, equalTo(List.of(List.of("docs-a"))));
    }

    /** Of two aliases of one name in one {@code EVAL}, the last one counts: only its text is embedded. */
    public void testShadowedAliasInOneEvalEmbedsOnlyTheLastText() throws IOException {
        List<?> rows = assertRequests(
            "FROM docs-a | EVAL c = " + semantic(OTHER_TEXT) + ", c = " + semantic(TEXT) + " | KEEP c | LIMIT 10",
            1,
            0
        );
        assertThat(rows, equalTo(List.of(List.of("body of docs-a"))));
        // the mock returns one vector for any text, so only the recorded input tells the two aliases apart
        Map<String, Object> sent = XContentHelper.convertToMap(JsonXContent.jsonXContent, serverA.requests().get(0).getBody(), false);
        assertThat(sent.get("input"), equalTo(List.of(TEXT)));
    }

    /**
     * The hybrid search shape: one branch ranks with a {@code MATCH}, the other doesn't, {@code FUSE} merges them, and the call
     * returns the chunks of the winners. Without the fetch phase each branch has a chunk column of its own; with it one column is
     * fetched for the winners; unset, the planner chooses. Either way the columns share one request per text and endpoint: the
     * {@code MATCH}'s for its own text, one more for another text.
     */
    public void testFuseSendsOneRequestPerTextWhateverTheFetchPhase() throws IOException {
        assumeTrue(
            "TOP_SNIPPETS chunks after FORK and FUSE",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of(
                    "fn_top_snippets_semantic_chunks_after_fork",
                    EsqlCapabilities.Cap.FORK_V9.capabilityName(),
                    EsqlCapabilities.Cap.FUSE_V6.capabilityName()
                )
            )
        );
        createMultiDocIndex();
        for (Boolean fetchPhase : Arrays.asList(false, true, null)) {
            for (String chunkText : List.of(TEXT, OTHER_TEXT)) {
                String query = Strings.format("""
                    FROM docs-multi METADATA _id, _index, _score
                    | FORK (WHERE MATCH(body, "%s") | SORT _score DESC | LIMIT 3) (WHERE title != "a" | SORT title | LIMIT 3)
                    | FUSE
                    | SORT _score DESC
                    | LIMIT 3
                    | EVAL chunks = %s
                    | KEEP title, chunks
                    """, TEXT, semantic(chunkText));

                List<?> rows = assertRequests(query, fetchPhase, chunkText.equals(TEXT) ? 1 : 2, 0);

                List<List<String>> cells = rows.stream()
                    .map(row -> ((List<?>) row).stream().map(c -> String.valueOf(c).strip()).toList())
                    .toList();
                assertThat("fetch_phase [" + fetchPhase + "]", cells, containsInAnyOrder(row("a"), row("b"), row("c")));
            }
        }
    }

    /** A row of {@code title} and {@code chunks} for a document of {@code docs-multi}, whose only chunk is its body. */
    private static List<String> row(String title) {
        return List.of(title, "body of " + title);
    }

    private static String semantic(String text) {
        return Strings.format("TOP_SNIPPETS(body, \"%s\", {\"type\": \"semantic\", \"num_snippets\": 2})", text);
    }

    /** Lexical snippets of the field for the word {@code body}, which every document has. */
    private static String lexical(String field) {
        return Strings.format("TOP_SNIPPETS(%s, \"body\", {\"type\": \"lexical\"})", field);
    }

    /** A query over {@code from} that ranks chunks for {@code chunkText}, after a {@code MATCH} on {@code matchText} unless it is null. */
    private static String query(String from, String matchText, String chunkText) {
        return Strings.format("""
            FROM %s
            %s
            | EVAL chunks = %s
            | KEEP title, chunks
            | LIMIT 10
            """, from, matchText == null ? "" : Strings.format("| WHERE MATCH(body, \"%s\")", matchText), semantic(chunkText));
    }

    /** Ranks the chunks of {@code body} for {@link #TEXT} after a {@code MATCH} on {@code summary} for the same text. */
    private static String matchSummaryQuery() {
        return Strings.format("""
            FROM docs-two
            | WHERE MATCH(summary, "%s")
            | EVAL chunks = %s
            | KEEP title, chunks
            | LIMIT 10
            """, TEXT, semantic(TEXT));
    }

    /**
     * Runs the query with embeddings queued on both servers and asserts how many requests each received. Each document has one
     * chunk, its whole body, so a query that returned without chunks would not pass.
     */
    private void runAndAssertRequests(String query, int expectedRequestsToA, int expectedRequestsToB) throws IOException {
        List<?> rows = assertRequests(query, expectedRequestsToA, expectedRequestsToB);
        assertThat(rows, hasSize(expectedRequestsToB == 0 ? 1 : 2));
        for (Object row : rows) {
            assertThat("a document's only chunk is its body", ((List<?>) row).get(1).toString().strip(), containsString("body of"));
        }
    }

    /** Runs the query with embeddings queued on both servers, asserts how many requests each received, and returns the rows. */
    private List<?> assertRequests(String query, int expectedRequestsToA, int expectedRequestsToB) throws IOException {
        return assertRequests(query, null, expectedRequestsToA, expectedRequestsToB);
    }

    /**
     * Like {@link #assertRequests(String, int, int)}, with the {@code fetch_phase} pragma, or without it if {@code fetchPhase} is
     * {@code null}.
     */
    private List<?> assertRequests(String query, @Nullable Boolean fetchPhase, int expectedRequestsToA, int expectedRequestsToB)
        throws IOException {
        serverA.clearRequests();
        serverB.clearRequests();
        enqueueEmbeddings(serverA);
        enqueueEmbeddings(serverB);

        List<?> rows = (List<?>) runQuery(query, fetchPhase).get("values");

        String pragma = "fetch_phase [" + fetchPhase + "]: ";
        assertThat(pragma + "requests to " + ENDPOINT_A, serverA.requests(), hasSize(expectedRequestsToA));
        assertThat(pragma + "requests to " + ENDPOINT_B, serverB.requests(), hasSize(expectedRequestsToB));
        return rows;
    }

    private Map<String, Object> runQuery(String query) throws IOException {
        return runQuery(query, null);
    }

    private Map<String, Object> runQuery(String query, @Nullable Boolean fetchPhase) throws IOException {
        RestEsqlTestCase.RequestObjectBuilder request = RestEsqlTestCase.requestObjectBuilder().query(query);
        if (fetchPhase != null) {
            request.pragmasOk().pragmas(Settings.builder().put("fetch_phase", fetchPhase).build());
        }
        return RestEsqlTestCase.runEsqlSync(request, new AssertWarnings.NoWarnings(), profileLogger);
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

    /** Three documents on the first endpoint, whose bodies sort like their titles. */
    private static void createMultiDocIndex() throws IOException {
        enqueueEmbeddings(serverA);
        Request mapping = new Request("PUT", "/docs-multi");
        mapping.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": {"type": "keyword"},
                  "body": {"type": "semantic_text", "inference_id": "%s"}
                }
              }
            }
            """, ENDPOINT_A));
        assertOK(adminClient().performRequest(mapping));
        for (String id : List.of("a", "b", "c")) {
            Request doc = new Request("PUT", "/docs-multi/_doc/" + id);
            doc.addParameter("refresh", "true");
            doc.setJsonEntity(Strings.format("""
                {"title": "%s", "body": "body of %s"}
                """, id, id));
            assertOK(adminClient().performRequest(doc));
        }
        serverA.clearRequests();
    }

    /** One document with a {@code summary} on {@code summaryEndpoint} and a {@code body} on the first endpoint. */
    private static void createTwoFieldIndex(String summaryEndpoint) throws IOException {
        enqueueEmbeddings(serverA);
        enqueueEmbeddings(serverB);
        Request mapping = new Request("PUT", "/docs-two");
        mapping.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": {"type": "keyword"},
                  "summary": {"type": "semantic_text", "inference_id": "%s"},
                  "body": {"type": "semantic_text", "inference_id": "%s"}
                }
              }
            }
            """, summaryEndpoint, ENDPOINT_A));
        assertOK(adminClient().performRequest(mapping));
        Request doc = new Request("PUT", "/docs-two/_doc/1");
        doc.addParameter("refresh", "true");
        doc.setJsonEntity("""
            {"title": "docs-two", "summary": "summary of docs-two", "body": "body of docs-two"}
            """);
        assertOK(adminClient().performRequest(doc));
        serverA.clearRequests();
        serverB.clearRequests();
    }

    private static void enqueueEmbeddings(MockWebServer server) {
        server.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(i -> server.enqueue(new MockResponse().setResponseCode(200).setBody(TopSnippetsChunksInferenceIT::embeddingsFor)));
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
