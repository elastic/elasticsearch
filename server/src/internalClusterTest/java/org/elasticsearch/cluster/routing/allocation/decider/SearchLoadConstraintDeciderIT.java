/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.decider;

import org.elasticsearch.action.admin.cluster.allocation.ClusterAllocationExplainRequest;
import org.elasticsearch.action.admin.cluster.allocation.TransportClusterAllocationExplainAction;
import org.elasticsearch.cluster.ClusterInfoService;
import org.elasticsearch.cluster.MockInternalClusterInfoService;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.SearchLoadMetrics;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingRoleIT;
import org.elasticsearch.cluster.routing.allocation.NodeAllocationResult;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.NodeRoles;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_ENABLED_SETTING;
import static org.hamcrest.Matchers.equalTo;

/**
 * A new search copy is placed on the search node whose projected CPU stays under the threshold, and allocation explain reports the
 * overloaded search node as not preferred.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class SearchLoadConstraintDeciderIT extends ESIntegTestCase {

    @Override
    protected boolean addMockInternalEngine() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.concatLists(
            List.of(MockInternalClusterInfoService.TestPlugin.class, ShardRoutingRoleIT.TestPlugin.class),
            super.nodePlugins()
        );
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(SEARCH_LOAD_ENABLED_SETTING.getKey(), true)
            .build();
    }

    /**
     * We expect the new search copy to be allocated to the node with capacity
     */
    public void testSearchCopyAllocatedToCorrectNode() {
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(NodeRoles.onlyRoles(Set.of(DiscoveryNodeRole.INDEX_ROLE)));
        final Settings searchNodeSettings = Settings.builder()
            .put(NodeRoles.onlyRoles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)))
            .put("node.attr.unpromotableonly", "true")
            .build();
        final String overloadedSearchNode = internalCluster().startNode(searchNodeSettings);
        final String healthySearchNode = internalCluster().startNode(searchNodeSettings);
        ensureStableCluster(4);

        final String indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 0).build());
        ensureGreen(indexName);

        final String overloadedSearchNodeId = nodeId(overloadedSearchNode);
        final String healthySearchNodeId = nodeId(healthySearchNode);
        final ShardId shardId = new ShardId(resolveIndex(indexName), 0);
        final double cpuDemandPerSearchCopy = randomDoubleBetween(0.5d, 4d, true);
        final double overloadedNodeCpuUtilization = randomDoubleBetween(0.95d, 1d, true);
        final double healthyNodeCpuUtilization = randomDoubleBetween(0.05d, 0.4d, true);
        final double threadBudget = randomDoubleBetween(4d, 16d, true);
        final double threadDemandPerSearchCopy = threadBudget * randomDoubleBetween(0.01d, 0.2d, true);

        final MockInternalClusterInfoService clusterInfoService = (MockInternalClusterInfoService) internalCluster()
            .getCurrentMasterNodeInstance(ClusterInfoService.class);
        clusterInfoService.setSearchLoadMetricsFunctionAndRefresh(
            ignored -> new SearchLoadMetrics(
                Map.of(),
                Map.of(
                    overloadedSearchNodeId,
                    new NodeSearchCapacity(cpuDemandPerSearchCopy / overloadedNodeCpuUtilization, threadBudget),
                    healthySearchNodeId,
                    new NodeSearchCapacity(cpuDemandPerSearchCopy / healthyNodeCpuUtilization, threadBudget)
                ),
                Map.of(shardId, new SearchCopyDemand(cpuDemandPerSearchCopy, threadDemandPerSearchCopy))
            )
        );

        setReplicaCount(1, indexName);
        ensureGreen(indexName);

        ShardRouting startedSearchCopy = null;
        for (ShardRouting shard : clusterService().state().routingTable().index(indexName).shard(0).replicaShards()) {
            if (shard.role() == ShardRouting.Role.SEARCH_ONLY && shard.started()) {
                startedSearchCopy = shard;
            }
        }
        assertNotNull(startedSearchCopy);
        assertThat(startedSearchCopy.currentNodeId(), equalTo(healthySearchNodeId));

        final var explainRequest = new ClusterAllocationExplainRequest(TEST_REQUEST_TIMEOUT);
        explainRequest.setIndex(indexName).setShard(0).setPrimary(false).setCurrentNode(healthySearchNodeId);
        explainRequest.includeYesDecisions(true);

        final var explainResponse = safeGet(client().execute(TransportClusterAllocationExplainAction.TYPE, explainRequest));
        final List<NodeAllocationResult> nodeDecisions = explainResponse.getExplanation()
            .getShardAllocationDecision()
            .getMoveDecision()
            .getNodeDecisions();
        assertNotNull(nodeDecisions);

        final NodeAllocationResult overloadedNodeAllocationResult = nodeDecisions.stream()
            .filter(result -> result.getNode().getId().equals(overloadedSearchNodeId))
            .findFirst()
            .orElseThrow();
        assertTrue(
            overloadedNodeAllocationResult.getCanAllocateDecision()
                .getDecisions()
                .stream()
                .anyMatch(
                    decision -> decision.type() == Decision.Type.NOT_PREFERRED
                        && decision.label().equals(SearchLoadConstraintDecider.NAME)
                        && decision.getExplanation().contains("not below")
                )
        );
    }

    private static String nodeId(String nodeName) {
        return internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
    }
}
