/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.junit.Before;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * The data shared by the CCS tests of {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery.
 * <p>
 * Each cluster hosts an {@code events} index with 6 docs, ids 1 to 6, whose {@code color} alternates red (odd) and blue (even), and
 * whose {@code tag} is the cluster alias ("local", "cluster-a", "remote-b"). Each cluster also hosts a {@code colors} index with one
 * doc per color, red and blue, whose {@code label} names the cluster and the color, such as "cluster-a-red", and a
 * {@code color_lookup} lookup index with the labels of the local cluster, such as "local-red".
 */
public abstract class AbstractCrossClusterSubqueryJoinTestCase extends AbstractCrossClusterTestCase {

    @Before
    public void checkCapabilityAndSetup() throws IOException {
        assumeTrue("requires JOIN on a subquery with remote indices", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY_REMOTE.isEnabled());
        setupClusters(3);
        Settings oneShard = Settings.builder().put("index.number_of_shards", 1).build();
        for (String cluster : new String[] { LOCAL_CLUSTER, REMOTE_CLUSTER_1, REMOTE_CLUSTER_2 }) {
            String tag = cluster.isEmpty() ? "local" : cluster;
            assertAcked(
                client(cluster).admin()
                    .indices()
                    .prepareCreate("events")
                    .setSettings(oneShard)
                    .setMapping("id", "type=integer", "color", "type=keyword", "tag", "type=keyword")
            );
            assertAcked(
                client(cluster).admin()
                    .indices()
                    .prepareCreate("colors")
                    .setSettings(oneShard)
                    .setMapping("color", "type=keyword", "label", "type=keyword")
            );
            assertAcked(
                client(cluster).admin()
                    .indices()
                    .prepareCreate("color_lookup")
                    .setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOOKUP))
                    .setMapping("color", "type=keyword", "label", "type=keyword")
            );
            BulkRequestBuilder bulk = client(cluster).prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int id = 1; id <= 6; id++) {
                bulk.add(new IndexRequest("events").source("id", id, "color", id % 2 == 1 ? "red" : "blue", "tag", tag));
            }
            for (String color : List.of("red", "blue")) {
                bulk.add(new IndexRequest("colors").source("color", color, "label", tag + "-" + color));
                // The lookup index has the same docs on every cluster, so a LOOKUP JOIN finds the same label wherever it runs.
                bulk.add(new IndexRequest("color_lookup").source("color", color, "label", "local-" + color));
            }
            assertThat(bulk.get().hasFailures(), equalTo(false));
        }
    }
}
