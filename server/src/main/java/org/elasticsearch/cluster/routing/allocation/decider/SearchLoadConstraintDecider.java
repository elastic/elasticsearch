/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.decider;

import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.NodeSearchLoadCalculator.NodeLoad;
import org.elasticsearch.cluster.NodeSearchLoadCalculator.PerReplicaDemand;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings;
import org.elasticsearch.common.settings.ClusterSettings;

/**
 * Decides whether a shard can be allocated to a node from that node's search CPU and thread load.
 * <p>
 * The candidate is not preferred when adding its charge would reach {@code T_cpu} or {@code T_threads}. The decider never
 * returns {@link Decision.Type#NO}.
 */
public class SearchLoadConstraintDecider extends AllocationDecider {

    public static final String NAME = "search_load";

    private final SearchLoadConstraintSettings searchLoadConstraintSettings;

    public SearchLoadConstraintDecider(ClusterSettings clusterSettings) {
        this.searchLoadConstraintSettings = new SearchLoadConstraintSettings(clusterSettings);
    }

    @Override
    public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
        if (searchLoadConstraintSettings.isEnabled() == false) {
            return allocation.decision(Decision.YES, NAME, "Decider is disabled");
        }

        final ClusterInfo clusterInfo = allocation.clusterInfo();
        final NodeLoad nodeLoad = clusterInfo.getNodeSearchLoads().nodeLoads().get(node.nodeId());
        if (nodeLoad == null) {
            return allocation.decision(Decision.YES, NAME, "The node [%s] has no search load. Decider takes no action.", node.nodeId());
        }
        final NodeSearchCapacity capacity = clusterInfo.getNodeSearchCapacities().get(node.nodeId());
        if (capacity == null) {
            return allocation.decision(
                Decision.YES,
                NAME,
                "The node [%s] has no search capacity. Decider takes no action.",
                node.nodeId()
            );
        }

        final double candidateCpu;
        final double candidateThreads;
        final SearchCopyDemand measured = clusterInfo.getSearchCopyDemands()
            .get(new ClusterInfo.NodeAndShard(node.nodeId(), shardRouting.shardId()));
        if (measured != null) {
            candidateCpu = measured.cpuDemand();
            candidateThreads = measured.threadDemand();
        } else {
            final PerReplicaDemand perReplicaDemand = clusterInfo.getNodeSearchLoads().perReplicaDemands().get(shardRouting.shardId());
            candidateCpu = perReplicaDemand == null ? 0d : perReplicaDemand.cpu();
            candidateThreads = perReplicaDemand == null ? 0d : perReplicaDemand.threads();
        }

        final double cpuUtilization = (nodeLoad.cpuCharge() + candidateCpu) / capacity.nodeCompute();
        final double threadUtilization = (nodeLoad.threadCharge() + candidateThreads) / capacity.threadBudget();
        final double cpuThreshold = searchLoadConstraintSettings.getCpuThreshold();
        final double threadThreshold = searchLoadConstraintSettings.getThreadThreshold();
        if (cpuUtilization < cpuThreshold && threadUtilization < threadThreshold) {
            return allocation.decision(
                Decision.YES,
                NAME,
                "Shard [%s] can be assigned to node [%s]. CPU utilization would become [%f] and thread utilization [%f]",
                shardRouting.shardId(),
                node.nodeId(),
                cpuUtilization,
                threadUtilization
            );
        }
        return allocation.decision(
            Decision.NOT_PREFERRED,
            NAME,
            "Assigning shard [%s] to node [%s] would use [%f] of CPU capacity (threshold [%f]) and [%f] of thread capacity "
                + "(threshold [%f])",
            shardRouting.shardId(),
            node.nodeId(),
            cpuUtilization,
            cpuThreshold,
            threadUtilization,
            threadThreshold
        );
    }
}
