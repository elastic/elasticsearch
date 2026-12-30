/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} across clusters. A query that reads a remote index runs only when every cluster it
 * touches can run the nested plan, and is otherwise rejected: it is never answered from the clusters that can run it alone, so a
 * remote that predates the feature, even one that {@code skip_unavailable} would let the query skip, cannot make the result silently
 * incomplete. Runs current-to-current on every build and in both BWC directions (see {@code build.gradle}); a coordinator that
 * predates the feature cannot parse the commands, so {@link #setUpIndices()} skips the {@code oldToNew} run.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class NestedCcsIT extends ESRestTestCase {
    static ElasticsearchCluster remoteCluster = Clusters.remoteCluster();
    static ElasticsearchCluster localCluster = Clusters.localCluster(remoteCluster);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    private static final String LOCAL_INDEX = "nested-ccs-local";
    private static final String REMOTE_INDEX = "nested-ccs-remote";
    private static final String REMOTE_OBJECT_INDEX = "nested-ccs-object";

    private static final String NESTED_MAPPING = """
        "properties": {
          "id": { "type": "keyword" },
          "items": { "type": "nested", "properties": { "sku": { "type": "keyword" }, "qty": { "type": "long" } } }
        }
        """;
    private static final String OBJECT_MAPPING = """
        "properties": {
          "id": { "type": "keyword" },
          "items": { "properties": { "sku": { "type": "keyword" }, "qty": { "type": "long" } } }
        }
        """;
    private static final Settings TWO_SHARDS = Settings.builder()
        .put("index.number_of_shards", 2)
        .put("index.number_of_replicas", 0)
        .build();

    private static final String EXPAND = "NESTED_EXPAND items | KEEP id, items.sku, items.qty | SORT id, items.sku";
    private static final String ANY = "WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id";

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }

    @Before
    public void setUpIndices() throws IOException {
        assumeTrue("the coordinating cluster must support NESTED_EXPAND", supportsNested(client()));
        createIndex(client(), LOCAL_INDEX, TWO_SHARDS, NESTED_MAPPING, null);
        indexDoc(client(), LOCAL_INDEX, "l1", """
            {"id": "l1", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]}""");
        indexDoc(client(), LOCAL_INDEX, "l2", """
            {"id": "l2"}""");
        refresh(client(), LOCAL_INDEX);

        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, REMOTE_INDEX, TWO_SHARDS, NESTED_MAPPING, null);
            indexDoc(remote, REMOTE_INDEX, "r1", """
                {"id": "r1", "items": [{"sku": "c", "qty": 5}]}""");
            indexDoc(remote, REMOTE_INDEX, "r2", """
                {"id": "r2", "items": [{"sku": "a", "qty": 7}, {"sku": "d", "qty": 1}]}""");
            indexDoc(remote, REMOTE_INDEX, "r3", """
                {"id": "r3"}""");
            refresh(remote, REMOTE_INDEX);
            createIndex(remote, REMOTE_OBJECT_INDEX, TWO_SHARDS, OBJECT_MAPPING, null);
            indexDoc(remote, REMOTE_OBJECT_INDEX, "o1", """
                {"id": "o1", "items": {"sku": "z", "qty": 9}}""");
            refresh(remote, REMOTE_OBJECT_INDEX);
        }
    }

    @After
    public void wipeIndices() throws IOException {
        if (indexExists(client(), LOCAL_INDEX)) {
            deleteIndex(client(), LOCAL_INDEX);
        }
        try (RestClient remote = remoteClusterClient()) {
            for (String index : List.of(REMOTE_INDEX, REMOTE_OBJECT_INDEX)) {
                if (indexExists(remote, index)) {
                    deleteIndex(remote, index);
                }
            }
        }
    }

    public void testExpandOverTheLocalIndexNeedsNoRemote() throws IOException {
        assertThat(
            values("FROM " + LOCAL_INDEX + " | " + EXPAND),
            equalTo(List.of(List.of("l1", "a", 1), List.of("l1", "b", 2), Arrays.asList("l2", null, null)))
        );
        assertThat(values("FROM " + LOCAL_INDEX + " | " + ANY), equalTo(List.of(List.of("l1"))));
    }

    public void testExpandOverARemoteIndexRunsWhenTheRemoteSupportsNested() throws IOException {
        assumeTrue("the remote cluster must support NESTED_EXPAND", remoteSupportsNested());
        assertThat(
            values("FROM *:" + REMOTE_INDEX + " | " + EXPAND),
            equalTo(List.of(List.of("r1", "c", 5), List.of("r2", "a", 7), List.of("r2", "d", 1), Arrays.asList("r3", null, null)))
        );
        assertThat(
            values("FROM " + LOCAL_INDEX + ",*:" + REMOTE_INDEX + " | " + EXPAND),
            equalTo(
                List.of(
                    List.of("l1", "a", 1),
                    List.of("l1", "b", 2),
                    Arrays.asList("l2", null, null),
                    List.of("r1", "c", 5),
                    List.of("r2", "a", 7),
                    List.of("r2", "d", 1),
                    Arrays.asList("r3", null, null)
                )
            )
        );
    }

    public void testAnyOverARemoteIndexRunsWhenTheRemoteSupportsNested() throws IOException {
        assumeTrue("the remote cluster must support NESTED_ANY", remoteSupportsNested());
        assertThat(values("FROM *:" + REMOTE_INDEX + " | " + ANY), equalTo(List.of(List.of("r1"), List.of("r2"))));
        assertThat(
            values("FROM " + LOCAL_INDEX + ",*:" + REMOTE_INDEX + " | " + ANY),
            equalTo(List.of(List.of("l1"), List.of("r1"), List.of("r2")))
        );
    }

    public void testExpandOverARemoteThatPredatesNestedIsRejected() throws IOException {
        assumeFalse("the remote cluster supports NESTED_EXPAND", remoteSupportsNested());
        for (String index : List.of("*:" + REMOTE_INDEX, LOCAL_INDEX + ",*:" + REMOTE_INDEX)) {
            assertRejected("FROM " + index + " | " + EXPAND, "NESTED_EXPAND requires all nodes to support the nested type");
        }
    }

    public void testAnyOverARemoteThatPredatesNestedIsRejected() throws IOException {
        assumeFalse("the remote cluster supports NESTED_ANY", remoteSupportsNested());
        for (String index : List.of("*:" + REMOTE_INDEX, LOCAL_INDEX + ",*:" + REMOTE_INDEX)) {
            assertRejected("FROM " + index + " | " + ANY, "NESTED_ANY requires all nodes to support the nested type");
        }
    }

    public void testARemoteThatMapsTheFieldAsAnObjectGivesItsParentsNoChildren() throws IOException {
        assumeTrue("the remote cluster must support NESTED_EXPAND", remoteSupportsNested());
        String index = LOCAL_INDEX + ",*:" + REMOTE_OBJECT_INDEX;
        assertThat(
            values("FROM " + index + " | " + EXPAND),
            equalTo(List.of(List.of("l1", "a", 1), List.of("l1", "b", 2), Arrays.asList("l2", null, null), Arrays.asList("o1", null, null)))
        );
        assertThat(values("FROM " + index + " | " + ANY), equalTo(List.of(List.of("l1"))));
    }

    private boolean remoteSupportsNested() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            return supportsNested(remote);
        }
    }

    private static boolean supportsNested(RestClient client) throws IOException {
        return hasCapabilities(client, List.of(EsqlCapabilities.Cap.NESTED_EXPAND.capabilityName(), "fn_nested_any"));
    }

    private List<?> values(String query) throws IOException {
        Map<String, Object> result = RestEsqlTestCase.runEsqlSync(
            new RestEsqlTestCase.RequestObjectBuilder().query(query).includeCCSMetadata(true),
            new AssertWarnings.NoWarnings(),
            null
        );
        assertThat(result.get("is_partial"), equalTo(false));
        if (query.contains("*:")) {
            Map<?, ?> clusters = (Map<?, ?>) result.get("_clusters");
            assertNotNull("a query that reads a remote reports its clusters", clusters);
            assertThat(clusters.get("successful"), equalTo(clusters.get("total")));
            assertThat(clusters.get("skipped"), equalTo(0));
            assertThat(clusters.get("partial"), equalTo(0));
            assertThat(clusters.get("failed"), equalTo(0));
        }
        return (List<?>) result.get("values");
    }

    private void assertRejected(String query, String message) throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> values(query));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString(message));
    }

    private static void indexDoc(RestClient client, String index, String id, String json) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.setJsonEntity(json);
        assertOK(client.performRequest(request));
    }

    private RestClient remoteClusterClient() throws IOException {
        var clusterHosts = parseClusterHosts(remoteCluster.getHttpAddresses());
        return buildClient(restClientSettings(), clusterHosts.toArray(new HttpHost[0]));
    }
}
