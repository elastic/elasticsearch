/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Two nodes of the same version, one with the {@code esql_nested} feature flag on and one with it off. The flag decides what a
 * coordinator accepts, so a query sent to the node with the flag on runs even though one of its shards lives on the node with the
 * flag off, and the same query sent to the node with the flag off is rejected.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class NestedFeatureFlagMismatchIT extends ESRestTestCase {
    private static final String FLAG_PROPERTY = "es.esql_nested_feature_flag_enabled";
    private static final String INDEX = "ne_flag_mismatch";
    private static final int FLAG_ON = 0;
    private static final int FLAG_OFF = 1;
    private static final List<String> NESTED_CAPABILITIES = List.of(
        "nested_expand",
        "nested_runtime_fields",
        "fn_nested_any",
        "fn_nested_any_partial_pushdown",
        "fn_nested_any_three_valued"
    );

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .withNode(node -> node.name("flag-on").feature(FeatureFlag.ESQL_NESTED))
        .withNode(node -> node.name("flag-off").systemProperty(FLAG_PROPERTY, "false"))
        .setting("xpack.security.enabled", "false")
        .setting("xpack.license.self_generated.type", "trial")
        .build();

    private RestClient flagOn;
    private RestClient flagOff;

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void createClients() throws IOException {
        flagOn = nodeClient(FLAG_ON);
        flagOff = nodeClient(FLAG_OFF);
    }

    @After
    public void closeNodeClients() throws IOException {
        IOUtils.close(flagOn, flagOff);
    }

    public void testNestedRunsOnTheNodeWithTheFlagOnAndIsRejectedOnTheNodeWithTheFlagOff() throws IOException {
        createAndFillIndex();
        assertThat(nodesHoldingShards(), hasSize(2));

        assertThat(query(flagOn, "FROM " + INDEX + " | NESTED_EXPAND items | STATS c = COUNT(*)"), equalTo(List.of(List.of(40))));
        assertThat(
            query(flagOn, "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > 1) | STATS c = COUNT(*)"),
            equalTo(List.of(List.of(6)))
        );
        assertThat(
            query(
                flagOn,
                "FROM " + INDEX + " | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > LENGTH(items.sku)) | STATS c = COUNT(*)"
            ),
            equalTo(List.of(List.of(6)))
        );

        assertRejected(flagOff, "FROM " + INDEX + " | NESTED_EXPAND items", "mismatched input 'NESTED_EXPAND'");
        assertRejected(flagOff, "FROM " + INDEX + " | WHERE NESTED_ANY(true)", "Unknown function [NESTED_ANY]");
        assertRejected(flagOff, "FROM " + INDEX + " | WHERE NESTED_ANY(items.qty > 1)", "Unknown column [items.qty]");
    }

    public void testCapabilitiesNeedEveryNodeToHaveTheFlagOn() throws IOException {
        for (String capability : NESTED_CAPABILITIES) {
            assertThat(capability, capabilitySupported(flagOn, capability, true), equalTo(true));
            assertThat(capability, capabilitySupported(flagOff, capability, true), equalTo(false));
            assertThat(capability, capabilitySupported(flagOn, capability, false), equalTo(false));
        }
    }

    private static Object capabilitySupported(RestClient node, String capability, boolean localOnly) throws IOException {
        Request request = new Request("GET", "/_capabilities");
        request.addParameter("method", "POST");
        request.addParameter("path", "/_query");
        request.addParameter("capabilities", capability);
        if (localOnly) {
            request.addParameter("local_only", "true");
        }
        return entityAsMap(node.performRequest(request)).get("supported");
    }

    private RestClient nodeClient(int node) throws IOException {
        HttpHost host = HttpHost.create(cluster.getHttpAddress(node));
        return buildClient(restClientSettings(), new HttpHost[] { host });
    }

    private void createAndFillIndex() throws IOException {
        Request create = new Request("PUT", "/" + INDEX);
        create.setJsonEntity("""
            {
              "settings": {"number_of_shards": 2, "number_of_replicas": 0, "index.routing.allocation.total_shards_per_node": 1},
              "mappings": {"properties": {
                "id": {"type": "keyword"},
                "items": {"type": "nested", "properties": {"sku": {"type": "keyword"}, "qty": {"type": "long"}}}
              }}
            }""");
        client().performRequest(create);
        ensureGreen(INDEX);

        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < 20; i++) {
            bulk.append("{\"index\": {\"_index\": \"").append(INDEX).append("\", \"_id\": \"").append(i).append("\"}}\n");
            bulk.append("{\"id\": \"").append(i).append("\", \"items\": [");
            bulk.append("{\"sku\": \"a\", \"qty\": ").append(i % 3).append("}, {\"sku\": \"b\", \"qty\": 1}]}\n");
        }
        Request request = new Request("POST", "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        client().performRequest(request);
    }

    private Set<String> nodesHoldingShards() throws IOException {
        Request request = new Request("GET", "/_cat/shards/" + INDEX);
        request.addParameter("format", "json");
        request.addParameter("h", "node");
        Set<String> nodes = new TreeSet<>();
        for (Object shard : entityAsList(client().performRequest(request))) {
            nodes.add((String) ((Map<?, ?>) shard).get("node"));
        }
        return nodes;
    }

    private static List<?> query(RestClient node, String query) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity("{\"query\": \"" + query.replace("\"", "\\\"") + "\"}");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Map<String, Object> response = entityAsMap(node.performRequest(request));
        return new ArrayList<>((List<?>) response.get("values"));
    }

    private static void assertRejected(RestClient node, String query, String expectedMessage) throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> query(node, query));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(EntityUtils.toString(e.getResponse().getEntity()), containsString(expectedMessage));
    }
}
