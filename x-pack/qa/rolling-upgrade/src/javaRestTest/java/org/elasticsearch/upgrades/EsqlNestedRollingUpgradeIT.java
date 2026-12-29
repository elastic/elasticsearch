/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.upgrades;

import com.carrotsearch.randomizedtesting.annotations.Name;

import org.apache.http.HttpHost;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} at every stage of a rolling upgrade, on an index with a {@code nested} field that the
 * old cluster created. While a node that cannot read the nested plans is in the cluster, a query that uses them is sent to every node
 * and each rejects it: an old coordinator does not know the syntax and an upgraded one sees the older nodes. It never runs on the
 * nodes that could and returns fewer rows. Once every node is upgraded the same queries run on the index the old cluster created. A
 * query that does not use them answers the same throughout. Only the upgraded nodes' error message is checked: an old node's comes
 * from the parser and analyzer of its own version.
 * <p>
 * A cluster upgraded from a detached build of main may already have nested support on its old nodes, so it is only checked to answer
 * correctly wherever every node reports the support, and the stages where some node does not are skipped.
 */
public class EsqlNestedRollingUpgradeIT extends AbstractXpackRollingUpgradeTestCase {
    private static final String INDEX = "esql_nested_upgrade";
    private static final int PARENTS = 20;

    private static final String PLAIN = "FROM " + INDEX + " | STATS c = COUNT(*)";
    private static final String EXPAND = "FROM " + INDEX + " | NESTED_EXPAND items | STATS c = COUNT(*)";
    private static final String ANY = "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > 1) | STATS c = COUNT(*)";
    private static final String ANY_PARTLY_PUSHED = "FROM "
        + INDEX
        + " | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > LENGTH(items.sku)) | STATS c = COUNT(*)";
    private static final String EXPAND_NEEDS_EVERY_NODE = "NESTED_EXPAND requires all nodes to support the nested type";
    private static final String ANY_NEEDS_EVERY_NODE = "NESTED_ANY requires all nodes to support the nested type";

    @ClassRule
    public static ElasticsearchCluster cluster = buildCluster(builder -> builder.feature(FeatureFlag.ESQL_NESTED));

    private final int upgradedNodes;

    public EsqlNestedRollingUpgradeIT(@Name("upgradedNodes") int upgradedNodes) {
        super(upgradedNodes);
        this.upgradedNodes = upgradedNodes;
    }

    @Override
    protected ElasticsearchCluster getUpgradeCluster() {
        return cluster;
    }

    public void testNestedQueriesAreRejectedUntilEveryNodeSupportsThemAndThenRunOnTheOldIndex() throws IOException {
        if (isOldCluster()) {
            createIndex();
        }
        assertThat(count(PLAIN), equalTo(PARENTS));

        if (everyNodeSupportsNested()) {
            assertThat(count(EXPAND), equalTo(2 * PARENTS));
            assertThat(count(ANY), equalTo(6));
            assertThat(count(ANY_PARTLY_PUSHED), equalTo(6));
        } else {
            assumeFalse("the old nodes of a detached build of main may already support nested", isOldClusterDetachedVersion());
            int upgradedCoordinators = 0;
            for (int node = 0; node < NODE_NUM; node++) {
                try (RestClient coordinator = nodeClient(node)) {
                    String expand = rejection(coordinator, EXPAND);
                    String any = rejection(coordinator, ANY);
                    String anyPartlyPushed = rejection(coordinator, ANY_PARTLY_PUSHED);
                    if (isUpgraded(coordinator)) {
                        upgradedCoordinators++;
                        assertThat(EXPAND, expand, containsString(EXPAND_NEEDS_EVERY_NODE));
                        assertThat(ANY, any, containsString(ANY_NEEDS_EVERY_NODE));
                        assertThat(ANY_PARTLY_PUSHED, anyPartlyPushed, containsString(ANY_NEEDS_EVERY_NODE));
                    }
                }
            }
            assertThat(upgradedCoordinators, equalTo(upgradedNodes));
        }
    }

    private RestClient nodeClient(int node) throws IOException {
        return buildClient(restClientSettings(), new HttpHost[] { HttpHost.create(cluster.getHttpAddress(node)) });
    }

    private static boolean isUpgraded(RestClient node) throws IOException {
        ObjectPath info = ObjectPath.createFromResponse(node.performRequest(new Request("GET", "/_nodes/_local")));
        Map<String, Object> nodes = info.evaluate("nodes");
        String id = nodes.keySet().iterator().next();
        return isOldClusterVersion(info.evaluate("nodes." + id + ".version"), info.evaluate("nodes." + id + ".build_hash")) == false;
    }

    private void createIndex() throws IOException {
        Request create = new Request("PUT", "/" + INDEX);
        create.setJsonEntity("""
            {
              "settings": {"number_of_shards": 3, "number_of_replicas": 1},
              "mappings": {"properties": {
                "id": {"type": "keyword"},
                "items": {"type": "nested", "properties": {"sku": {"type": "keyword"}, "qty": {"type": "long"}}}
              }}
            }""");
        client().performRequest(create);
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < PARENTS; i++) {
            bulk.append("{\"index\":{}}\n");
            bulk.append("{\"id\": \"").append(i).append("\", \"items\": [");
            bulk.append("{\"sku\": \"a\", \"qty\": ").append(i % 3).append("}, {\"sku\": \"b\", \"qty\": 1}]}\n");
        }
        Request request = new Request("POST", "/" + INDEX + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        assertThat(ObjectPath.createFromResponse(client().performRequest(request)).evaluate("errors"), equalTo(false));
    }

    private static boolean everyNodeSupportsNested() throws IOException {
        for (String capability : List.of("nested_expand", "fn_nested_any")) {
            Request request = new Request("GET", "_capabilities");
            request.addParameter("method", "POST");
            request.addParameter("path", "/_query");
            request.addParameter("capabilities", capability);
            if (Boolean.TRUE.equals(entityAsMap(client().performRequest(request)).get("supported")) == false) {
                return false;
            }
        }
        return true;
    }

    private static int count(String query) throws IOException {
        Map<String, Object> response = entityAsMap(client().performRequest(queryRequest(query)));
        assertThat(response.get("is_partial"), equalTo(false));
        List<?> values = (List<?>) response.get("values");
        return ((Number) ((List<?>) values.get(0)).get(0)).intValue();
    }

    private static String rejection(RestClient coordinator, String query) throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> coordinator.performRequest(queryRequest(query)));
        assertThat(query, e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        return EntityUtils.toString(e.getResponse().getEntity());
    }

    private static Request queryRequest(String query) {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity("{\"query\": \"" + query.replace("\"", "\\\"") + "\"}");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        return request;
    }
}
