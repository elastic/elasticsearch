/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.multi_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.core.util.TestUtils.isServerless;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code INLINE STATS} sends the result of its first phase to the data nodes inside the plan of its second phase. A plan read
 * from the wire can't hold blocks backed by big arrays, so a result over the primitive array limit must still be sendable.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class InlineStatsBigBlockIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(ignored -> {});

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    public void testFirstPhaseResultOverPrimitiveArrayLimit() throws IOException {
        assumeFalse("Shards can't be pinned to nodes on serverless", isServerless(adminClient()));
        // 8 bytes per key puts the column over the 512 KB primitive array limit
        int keys = 70_000;
        // A request to the local node is not serialized, so each node holds one shard.
        createIndex(
            "big",
            Settings.builder()
                .put("index.number_of_shards", 2)
                .put("index.number_of_replicas", 0)
                .put("index.routing.allocation.total_shards_per_node", 1)
                .build(),
            "{\"properties\": {\"k\": {\"type\": \"long\"}}}"
        );
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < keys; i++) {
            bulk.append("{\"index\":{}}\n{\"k\":").append(i).append("}\n");
        }
        // A null key keeps the column from being a vector.
        bulk.append("{\"index\":{}}\n{}\n");
        Request bulkRequest = new Request("POST", "/big/_bulk");
        bulkRequest.addParameter("refresh", "true");
        bulkRequest.setJsonEntity(bulk.toString());
        assertOK(client().performRequest(bulkRequest));

        Request query = new Request("POST", "/_query");
        query.setJsonEntity("{\"query\": \"FROM big | INLINE STATS c = COUNT(*) BY k | STATS rows = COUNT(*), docs = SUM(c)\"}");
        query.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Map<String, Object> response = entityAsMap(client().performRequest(query));
        assertThat(response.get("is_partial"), equalTo(false));
        assertThat(response.get("values"), equalTo(List.of(List.of(keys + 1, keys + 1))));
    }
}
