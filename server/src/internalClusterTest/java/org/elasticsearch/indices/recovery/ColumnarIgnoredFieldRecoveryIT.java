/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices.recovery;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2)
public class ColumnarIgnoredFieldRecoveryIT extends ESIntegTestCase {

    public void testIgnoredFieldSurvivesOperationsBasedRecovery() throws Exception {
        String index = "columnar-ignored-recovery";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        // the mapped fields use up the whole budget, so every dynamic field is beyond the limit
                        .put("index.mapping.total_fields.limit", 2)
                        .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
                )
                .setMapping("known", "type=keyword", "other", "type=keyword")
        );
        ensureGreen(index);
        // The documents are not flushed, so the new replica gets all of them as operations rebuilt from the primary's doc values.
        prepareIndex(index).setId("1")
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .setSource("known", "a", "other", "b", "beyond_limit", 42, "beyond_object", Map.of("nested", "c"))
            .get();
        prepareIndex(index).setId("2").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).setSource("known", "a", "other", "b").get();

        updateIndexSettings(Settings.builder().put("index.number_of_replicas", 1), index);
        ensureGreen(index);

        List<ShardRouting> copies = clusterService().state().routingTable().index(index).shard(0).assignedShards();
        assertThat(copies, hasSize(2));
        List<String> ignoredOfPrimary = null;
        for (ShardRouting copy : copies) {
            String preference = "_only_nodes:" + copy.currentNodeId();
            List<String> ignored = new ArrayList<>();
            assertResponse(
                prepareSearch(index).setPreference(preference).setQuery(QueryBuilders.existsQuery("_ignored")).addDocValueField("_ignored"),
                response -> {
                    assertThat("copy " + copy, response.getHits().getTotalHits().value(), equalTo(1L));
                    SearchHit hit = response.getHits().getHits()[0];
                    assertThat(hit.getId(), equalTo("1"));
                    ignored.addAll(hit.field("_ignored").getValues().stream().map(Object::toString).toList());
                }
            );
            assertThat(ignored, hasItem("beyond_limit"));
            if (copy.primary()) {
                ignoredOfPrimary = ignored;
            } else {
                assertThat(ignored, containsInAnyOrder(ignoredOfPrimary.toArray()));
            }
        }
    }
}
