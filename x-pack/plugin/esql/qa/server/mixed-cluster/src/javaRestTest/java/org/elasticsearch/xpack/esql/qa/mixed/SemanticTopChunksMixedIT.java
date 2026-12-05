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
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code TOP_SEMANTIC_CHUNKS} sent to a current node of a cluster that still has older nodes, which can't read the chunk column.
 * Analysis rejects the call with the version error instead of failing on a data node.
 * <p>
 * This project has no inference test plugin, so {@code body} is a plain {@code text} field. The version check runs before the
 * check that the field is {@code semantic_text}, so the call still gets the version error.
 * <p>
 * Queries go to current nodes only, as {@code AbstractMixedClusterEsqlCurrCoordSpecIT} does. {@code GET _capabilities} asks every
 * node and answers for all of them, so a mixed cluster never reports the function; the capability check uses {@code local_only} on
 * the coordinating node instead. The tests skip without an older node, and without the function on the coordinator (release builds).
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class SemanticTopChunksMixedIT extends ESRestTestCase {
    private static final String INDEX = "semantic_top_chunks_mixed";
    private static final String CAPABILITY = "fn_top_semantic_chunks_engine";
    private static final String VERSION_ERROR = "[TOP_SEMANTIC_CHUNKS] requires every node of every queried cluster to support it, "
        + "and at least one runs an older version.";

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.mixedVersionCluster();

    private RestClient coordinator;

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void createIndexAndPinTheCoordinator() throws IOException {
        List<String> currentNodes = new ArrayList<>();
        boolean olderNodes = false;
        ObjectPath nodes = ObjectPath.createFromResponse(client().performRequest(new Request("GET", "/_nodes")));
        Map<String, Object> all = nodes.evaluate("nodes");
        for (String id : all.keySet()) {
            String version = nodes.evaluate("nodes." + id + ".version");
            if (Version.fromString(version.replace("-SNAPSHOT", "")).before(Version.CURRENT)) {
                olderNodes = true;
            } else {
                currentNodes.add(nodes.evaluate("nodes." + id + ".http.publish_address"));
            }
        }
        assumeTrue("the cluster has a node of an older version", olderNodes);
        assumeFalse("the cluster has a current node", currentNodes.isEmpty());
        coordinator = buildClient(restClientSettings(), parseClusterHosts(String.join(",", currentNodes)).toArray(HttpHost[]::new));
        assumeTrue("the coordinating node has TOP_SEMANTIC_CHUNKS", coordinatorHasTheFunction());

        Request create = new Request("PUT", "/" + INDEX);
        create.setJsonEntity("""
            {
              "mappings": {"properties": {"id": {"type": "keyword"}, "body": {"type": "text"}}}
            }""");
        client().performRequest(create);
        ensureGreen(INDEX);
        Request bulk = new Request("POST", "/" + INDEX + "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity("""
            {"index":{"_id":"1"}}
            {"id": "1", "body": "dragons breathe fire"}
            {"index":{"_id":"2"}}
            {"id": "2", "body": "knights sleep in castles"}
            """);
        assertThat(ObjectPath.createFromResponse(client().performRequest(bulk)).evaluate("errors"), equalTo(false));
    }

    @After
    public void closeTheCoordinator() throws IOException {
        if (coordinator != null) {
            coordinator.close();
        }
    }

    public void testTheCallFailsWithTheVersionError() throws IOException {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> query("FROM " + INDEX + " | EVAL chunks = TOP_SEMANTIC_CHUNKS(body, \"dragons\") | KEEP id, chunks | LIMIT 10")
        );

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString(VERSION_ERROR));
    }

    public void testTheCallInAFilterFailsWithTheVersionError() throws IOException {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> query("FROM " + INDEX + " | WHERE MV_COUNT(TOP_SEMANTIC_CHUNKS(body, \"dragons\")) > 0 | KEEP id | LIMIT 10")
        );

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString(VERSION_ERROR));
    }

    public void testAQueryWithoutTheCallIsUnaffected() throws IOException {
        Map<String, Object> response = query("FROM " + INDEX + " | KEEP id, body | SORT id | LIMIT 10");

        assertThat(
            response.get("values"),
            equalTo(List.of(List.of("1", "dragons breathe fire"), List.of("2", "knights sleep in castles")))
        );
    }

    private Map<String, Object> query(String query) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        return entityAsMap(coordinator.performRequest(request));
    }

    /** {@code local_only}: the pinned node's own answer, not the AND across all nodes. */
    private boolean coordinatorHasTheFunction() throws IOException {
        Request request = new Request("GET", "_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query");
        request.addParameter("capabilities", CAPABILITY);
        request.addParameter("local_only", "true");
        return Boolean.TRUE.equals(entityAsMap(coordinator.performRequest(request)).get("supported"));
    }
}
