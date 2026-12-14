/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.routing.OperationRouting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Adaptive replica selection ranks the copies of the shards that ES|QL reads by the statistics of ES|QL's own data-node
 * requests. It used to rank them by the statistics of {@code _search}. Those rank a node that no search reached first for every
 * shard it holds, so that node read most of the shards of every ES|QL query.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 3, numClientNodes = 0, supportsDedicatedMasters = false)
public class ReplicaSelectionIT extends AbstractEsqlIntegTestCase {
    private static final int SHARDS = 9;
    private static final int QUERIES = 30;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        // the test cluster turns adaptive replica selection off at random
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(OperationRouting.USE_ADAPTIVE_REPLICA_SELECTION_SETTING.getKey(), true)
            .build();
    }

    /**
     * {@code _search} requests reach two of the three nodes, like the searches of a small index with two copies. ES|QL queries
     * then still spread their shards over the three nodes, and they leave the statistics of {@code _search} as they were.
     */
    public void testSearchStatisticsDoNotSkewEsql() throws Exception {
        String[] nodes = internalCluster().getNodeNames();
        String coordinator = nodes[0];
        Set<String> nodeIds = Arrays.stream(nodes).map(ESIntegTestCase::getNodeId).collect(Collectors.toSet());

        assertAcked(prepareCreate("logs").setSettings(indexSettings(SHARDS, 1)).setMapping("ts", "type=long"));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < 900; i++) {
            bulk.add(prepareIndex("logs").setSource("ts", i));
        }
        assertNoFailures(bulk.get());
        ensureGreen("logs");

        assertAcked(
            prepareCreate("two-copies").setSettings(
                Settings.builder().put(indexSettings(1, 1).build()).put("index.routing.allocation.include._name", nodes[0] + "," + nodes[1])
            )
        );
        prepareIndex("two-copies").setSource("ts", 1).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        ensureGreen("two-copies");
        for (int i = 0; i < 20; i++) {
            client(coordinator).prepareSearch("two-copies").get().decRef();
        }
        ResponseCollectorService searchStats = internalCluster().getInstance(ResponseCollectorService.class, coordinator);
        Set<String> searchedNodeIds = Set.of(getNodeId(nodes[0]), getNodeId(nodes[1]));
        assertThat(searchStats.getAllNodeStatistics().keySet(), equalTo(searchedNodeIds));

        Map<String, Integer> readsPerNode = shardReadsPerNode(coordinator);
        assertThat(readsPerNode.toString(), readsPerNode.keySet(), equalTo(Set.of(nodes)));
        int reads = readsPerNode.values().stream().mapToInt(Integer::intValue).sum();
        assertThat(readsPerNode.toString(), reads, equalTo(SHARDS * QUERIES));
        for (int nodeReads : readsPerNode.values()) {
            // a node that reads every shard it holds reads two thirds of them
            assertThat(readsPerNode.toString(), nodeReads, lessThanOrEqualTo(reads / 2));
        }

        ReplicaSelectionStats esqlStats = internalCluster().getInstance(ReplicaSelectionStats.class, coordinator);
        assertThat(esqlStats.collector().getAllNodeStatistics().keySet(), equalTo(nodeIds));
        assertBusy(() -> assertThat(esqlStats.pendingRequests(), anEmptyMap()));
        assertThat(searchStats.getAllNodeStatistics().keySet(), equalTo(searchedNodeIds));
    }

    /**
     * The number of shards of {@code logs} that each node read over {@link #QUERIES} queries, from the profiles.
     */
    private Map<String, Integer> shardReadsPerNode(String coordinator) {
        Map<String, Integer> readsPerNode = new HashMap<>();
        for (int q = 0; q < QUERIES; q++) {
            try (
                EsqlQueryResponse response = client(coordinator).execute(
                    EsqlQueryAction.INSTANCE,
                    syncEsqlQueryRequest("FROM logs | SORT ts DESC | LIMIT 10").profile(true)
                ).actionGet()
            ) {
                Map<String, Set<String>> shardsPerNode = new HashMap<>();
                for (DriverProfile driver : response.profile().drivers()) {
                    for (OperatorStatus operator : driver.operators()) {
                        if (operator.status() instanceof LuceneOperator.Status status) {
                            shardsPerNode.computeIfAbsent(driver.nodeName(), n -> new HashSet<>()).addAll(status.processedShards());
                        }
                    }
                }
                shardsPerNode.forEach((node, shards) -> readsPerNode.merge(node, shards.size(), Integer::sum));
            }
        }
        return readsPerNode;
    }
}
