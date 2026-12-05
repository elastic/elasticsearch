/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.elasticsearch.Version;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.http.MockRequest;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * {@code TOP_SEMANTIC_CHUNKS} over a remote cluster. Each cluster embeds the query with its own inference endpoint, so a remote
 * that is too old or lacks the endpoint fails the query.
 * <p>
 * Both clusters use built-in {@code openai} endpoints with the same id, each pointing at its own {@link MockWebServer}, so a
 * request that reaches the wrong server is visible. This runs on remotes of any version because it needs no test plugin. The mock
 * embeds a text containing "dragon" as one vector and any other text as the orthogonal one, so the best chunk is the one about
 * dragons.
 * <p>
 * The base {@code javaRestTest} task is disabled by the bwc-test plugin, so the current-to-current case runs under
 * {@code semanticTopChunksCurrentToCurrent} and the old-remote case under {@code #newToOld}. Every test skips when the coordinating
 * cluster is too old to have the function ({@code #oldToNew}). {@code skip_unavailable} is fixed when a cluster starts, so
 * {@link RemoteSemanticTopChunksSkipUnFalseIT} runs the same tests with it set to {@code false}.
 * <p>
 * No loader warning is asserted: field-level security needs security, which these clusters don't have, and a current index can't use
 * the legacy {@code semantic_text} format. {@code SemanticTopChunksUpgradeIT} asserts the warning's location instead.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class RemoteSemanticTopChunksIT extends ESRestTestCase {
    private static final String CAPABILITY = "fn_top_semantic_chunks_engine";
    private static final String ENDPOINT = "mock-embeddings";
    private static final String GONE_ENDPOINT = "mock-gone";
    private static final String LOCAL_INDEX = "docs-local";
    private static final String REMOTE_INDEX = "docs-remote";
    private static final String NO_ENDPOINT_INDEX = "docs-no-endpoint";
    private static final String PLAIN_INDEX = "docs-plain";
    private static final String REMOTE_PREFIX = Clusters.REMOTE_CLUSTER_NAME + ":";
    private static final String VERSION_ERROR = "[TOP_SEMANTIC_CHUNKS] requires every node of every queried cluster to support it, "
        + "and at least one runs an older version.";
    /** Two chunks of ten words, the first about dragons and the second about knights. */
    private static final String BODY = "dragons breathe fire in the old mountain caves tonight and knights sleep soundly inside "
        + "their castle walls until morning";
    private static final String CHUNKS_QUERY = "| EVAL chunks = TOP_SEMANTIC_CHUNKS(body, \"dragons\", {\"num_chunks\": 1}) "
        + "| KEEP title, chunks | SORT title | LIMIT 10";
    /** More than any query needs, so an extra request is counted rather than failing for lack of a response. */
    private static final int QUEUED_RESPONSES = 10;

    private static MockWebServer localServer;
    private static MockWebServer remoteServer;

    static ElasticsearchCluster remoteCluster = Clusters.remoteCluster();
    static ElasticsearchCluster localCluster = Clusters.localCluster(remoteCluster);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    @BeforeClass
    public static void startServers() throws IOException {
        localServer = new MockWebServer();
        localServer.start();
        remoteServer = new MockWebServer();
        remoteServer.start();
    }

    @AfterClass
    public static void stopServers() {
        localServer.close();
        remoteServer.close();
    }

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }

    @Before
    public void assumeTheCoordinatorHasTheFunction() {
        assumeTrue(
            "the coordinating cluster has TOP_SEMANTIC_CHUNKS",
            RestEsqlTestCase.hasCapabilities(adminClient(), List.of(CAPABILITY))
        );
    }

    @After
    public void deleteIndicesAndEndpoints() throws IOException {
        deleteIndices(adminClient(), LOCAL_INDEX);
        try (RestClient remote = remoteClusterClient()) {
            deleteIndices(remote, REMOTE_INDEX + "," + NO_ENDPOINT_INDEX + "," + PLAIN_INDEX);
            // an older cluster may not know how to delete an endpoint
            if (bothClustersAreCurrent()) {
                deleteEndpoint(adminClient(), ENDPOINT);
                deleteEndpoint(remote, ENDPOINT);
                deleteEndpoint(remote, GONE_ENDPOINT);
            }
        }
        localServer.clearResponses();
        remoteServer.clearResponses();
    }

    public void testEachClusterEmbedsTheQueryWithItsOwnEndpoint() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndex();
        clearRequests();
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);

        List<?> rows = (List<?>) runEsql("FROM " + LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX + CHUNKS_QUERY).get("values");

        assertThat(rows, hasSize(2));
        assertAboutDragons(rows.get(0), "local-doc");
        assertAboutDragons(rows.get(1), "remote-doc");
        assertThat("requests to the local endpoint", localServer.requests(), hasSize(1));
        assertThat("requests to the remote endpoint", remoteServer.requests(), hasSize(1));
        assertThat(localServer.requests().getFirst().getBody(), containsString("dragons"));
        assertThat(remoteServer.requests().getFirst().getBody(), containsString("dragons"));
    }

    public void testChunksOfAnIndexOnlyOnTheRemoteCluster() throws IOException {
        assumeBothClustersAreCurrent();
        createRemoteIndex();
        clearRequests();
        enqueueEmbeddings(remoteServer);

        List<?> rows = (List<?>) runEsql("FROM " + REMOTE_PREFIX + REMOTE_INDEX + CHUNKS_QUERY).get("values");

        assertThat(rows, hasSize(1));
        assertAboutDragons(rows.getFirst(), "remote-doc");
        assertThat("requests to the remote endpoint", remoteServer.requests(), hasSize(1));
        assertThat("the local cluster embeds nothing for an index it doesn't search", localServer.requests(), hasSize(0));
    }

    /**
     * The remote has the index but not the endpoint, so it can't embed the query. {@code skip_unavailable} only skips a remote that
     * can't be reached, so the query fails whatever the setting, which both variants of this class check.
     */
    public void testRemoteWithoutTheEndpointFailsTheQuery() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndexWithoutItsEndpoint();
        enqueueEmbeddings(localServer);

        ResponseException e = expectThrows(
            ResponseException.class,
            () -> runEsql("FROM " + LOCAL_INDEX + "," + REMOTE_PREFIX + NO_ENDPOINT_INDEX + CHUNKS_QUERY)
        );

        assertThat(e.getMessage(), containsString("Inference endpoint not found [" + GONE_ENDPOINT + "]"));
    }

    /**
     * The old remote can't read the chunk column, so the coordinator rejects the call during analysis, before any request, whatever
     * {@code skip_unavailable} says.
     */
    public void testOldRemoteGivesTheVersionError() throws IOException {
        assumeTrue("the remote cluster is older than the current version", Clusters.remoteClusterVersion().before(Version.CURRENT));
        try (RestClient remote = remoteClusterClient()) {
            Request create = new Request("PUT", "/" + PLAIN_INDEX);
            create.setJsonEntity("""
                {"mappings": {"properties": {"title": {"type": "keyword"}, "body": {"type": "text"}}}}
                """);
            assertOK(remote.performRequest(create));
            Request doc = new Request("PUT", "/" + PLAIN_INDEX + "/_doc/1");
            doc.addParameter("refresh", "true");
            doc.setJsonEntity(Strings.format("{\"title\": \"remote-doc\", \"body\": \"%s\"}", BODY));
            assertOK(remote.performRequest(doc));
        }

        ResponseException e = expectThrows(ResponseException.class, () -> runEsql("FROM " + REMOTE_PREFIX + PLAIN_INDEX + CHUNKS_QUERY));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString(VERSION_ERROR));
    }

    private static void assumeBothClustersAreCurrent() {
        assumeTrue("both clusters run the current version", bothClustersAreCurrent());
    }

    private static boolean bothClustersAreCurrent() {
        return Clusters.localClusterVersion().equals(Version.CURRENT) && Clusters.remoteClusterVersion().equals(Version.CURRENT);
    }

    private static void assertAboutDragons(Object row, String title) {
        List<?> cells = (List<?>) row;
        assertThat(cells.get(0), equalTo(title));
        assertThat("chunks of " + title, cells.get(1).toString(), containsString("dragons"));
        assertThat("chunks of " + title, cells.get(1).toString(), not(containsString("knights")));
    }

    private Map<String, Object> runEsql(String query) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        return entityAsMap(client().performRequest(request));
    }

    private void createRemoteIndex() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, remoteServer, ENDPOINT, REMOTE_INDEX, "remote-doc");
        }
    }

    private static void clearRequests() {
        localServer.clearRequests();
        remoteServer.clearRequests();
    }

    private void createLocalIndex() throws IOException {
        createIndex(adminClient(), localServer, ENDPOINT, LOCAL_INDEX, "local-doc");
    }

    /** Indexes a document through an endpoint, then deletes the endpoint. */
    private void createRemoteIndexWithoutItsEndpoint() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, remoteServer, GONE_ENDPOINT, NO_ENDPOINT_INDEX, "remote-doc");
            Request delete = new Request("DELETE", "/_inference/" + GONE_ENDPOINT);
            delete.addParameter("force", "true");
            assertOK(remote.performRequest(delete));
        }
    }

    private static void createIndex(RestClient client, MockWebServer server, String endpoint, String index, String title)
        throws IOException {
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
        assertOK(client.performRequest(create));

        Request mapping = new Request("PUT", "/" + index);
        mapping.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": {"type": "keyword"},
                  "body": {
                    "type": "semantic_text",
                    "inference_id": "%s",
                    "chunking_settings": {"strategy": "word", "max_chunk_size": 10, "overlap": 1}
                  }
                }
              }
            }
            """, endpoint));
        assertOK(client.performRequest(mapping));

        Request doc = new Request("PUT", "/" + index + "/_doc/1");
        doc.addParameter("refresh", "true");
        doc.setJsonEntity(Strings.format("{\"title\": \"%s\", \"body\": \"%s\"}", title, BODY));
        assertOK(client.performRequest(doc));
    }

    private static void deleteIndices(RestClient client, String indices) throws IOException {
        Request delete = new Request("DELETE", "/" + indices);
        delete.addParameter("ignore_unavailable", "true");
        client.performRequest(delete);
    }

    private static void deleteEndpoint(RestClient client, String endpoint) throws IOException {
        Request delete = new Request("DELETE", "/_inference/" + endpoint);
        delete.addParameter("ignore", "404");
        client.performRequest(delete);
    }

    private RestClient remoteClusterClient() throws IOException {
        HttpHost[] hosts = parseClusterHosts(remoteCluster.getHttpAddresses()).toArray(HttpHost[]::new);
        return buildClient(restAdminSettings(), hosts);
    }

    private static void enqueueEmbeddings(MockWebServer server) {
        server.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(i -> server.enqueue(new MockResponse().setResponseCode(200).setBody(RemoteSemanticTopChunksIT::embeddingsFor)));
    }

    /**
     * An OpenAI embeddings response with one embedding per input: one vector for a text about dragons, the orthogonal one otherwise.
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
