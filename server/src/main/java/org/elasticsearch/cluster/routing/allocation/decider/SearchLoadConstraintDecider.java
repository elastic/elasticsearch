/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with,
 * at your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.decider;

import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.NodeSearchLoadCalculator;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.index.shard.ShardId;

import java.util.Locale;

/**
 * Prefers a search node that would stay under both the search load CPU and thread thresholds after it accepts a search copy.
 * A shard that is not a search copy, a node that is not a search node, or a search node that has not
 * reported its capacity is allowed.
 */
public class SearchLoadConstraintDecider extends AllocationDecider {

    public static final String NAME = "search_load";

    private static final Decision YES_DISABLED = Decision.single(Decision.Type.YES, NAME, "search load decider is disabled");
    private static final Decision YES_NOT_A_SEARCH_COPY = Decision.single(
        Decision.Type.YES,
        NAME,
        "search load decider applies only to search copies"
    );
    private static final Decision YES_NOT_A_SEARCH_NODE = Decision.single(
        Decision.Type.YES,
        NAME,
        "search load decider applies only to search nodes"
    );
    private static final Decision NOT_PREFERRED_WITHOUT_EXPLANATION = new Decision.Single(Decision.Type.NOT_PREFERRED, NAME, null);

    private final SearchLoadConstraintSettings settings;

    public SearchLoadConstraintDecider(ClusterSettings clusterSettings) {
        this.settings = new SearchLoadConstraintSettings(clusterSettings);
    }

    /**
     * Returns YES when the target search node would stay strictly below both allocation thresholds after this search copy is charged
     * to it. The node's current charge comes from the allocation's cached search load, which includes a copy once that copy has started.
     */
    @Override
    public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
        if (settings.enabled() == false) {
            return YES_DISABLED;
        }
        if (shardRouting.role() != ShardRouting.Role.SEARCH_ONLY) {
            return YES_NOT_A_SEARCH_COPY;
        }
        if (isSearchNode(node) == false) {
            return YES_NOT_A_SEARCH_NODE;
        }
        final NodeSearchCapacity capacity = allocation.clusterInfo().getNodeSearchCapacities().get(node.nodeId());
        if (capacity == null) {
            return allocation.decision(Decision.YES, NAME, "node [%s] has not reported search capacity", node.getShortNodeDescription());
        }

        final NodeSearchLoadCalculator.NodeLoad currentSearchNodeLoad = allocation.searchNodeLoad(node.nodeId());
        double cpuCharge = currentSearchNodeLoad == null ? 0d : currentSearchNodeLoad.cpuCharge();
        double threadCharge = currentSearchNodeLoad == null ? 0d : currentSearchNodeLoad.threadCharge();
        final SearchCopyDemand incoming = incomingCharge(allocation, node.nodeId(), shardRouting.shardId());
        // An active search copy of this shard is already in the base charge.
        if (alreadyActiveOnTarget(node, shardRouting.shardId()) == false) {
            cpuCharge += incoming.cpuDemand();
            threadCharge += incoming.threadDemand();
        }
        final double projectedCpu = cpuCharge / capacity.nodeCompute();
        final double projectedThreads = threadCharge / capacity.threadBudget();
        final double cpuThreshold = settings.getCpuThreshold();
        final double threadThreshold = settings.getThreadThreshold();
        if (projectedCpu < cpuThreshold && projectedThreads < threadThreshold) {
            return allocation.decision(
                Decision.YES,
                NAME,
                "node [%s] can take shard [%s]: projected CPU utilization [%f] is below [%f] "
                    + "and projected thread utilization [%f] is below [%f]",
                node.getShortNodeDescription(),
                shardRouting.shardId(),
                projectedCpu,
                cpuThreshold,
                projectedThreads,
                threadThreshold
            );
        }
        if (allocation.debugDecision() == false) {
            return NOT_PREFERRED_WITHOUT_EXPLANATION;
        }
        return allocation.decision(
            Decision.NOT_PREFERRED,
            NAME,
            notPreferredExplanation(
                node.getShortNodeDescription(),
                shardRouting.shardId(),
                projectedCpu,
                cpuThreshold,
                projectedThreads,
                threadThreshold,
                incoming
            )
        );
    }

    /**
     * The demand of the incoming copy. This is the measurement published for this node, or an equal share of the shard
     * when it has none.
     */
    private static SearchCopyDemand incomingCharge(RoutingAllocation allocation, String nodeId, ShardId shardId) {
        return allocation.searchCopyDemandResolver().resolve(nodeId, shardId);
    }

    /** A search copy of this shard that is already started on the target. */
    private static boolean alreadyActiveOnTarget(RoutingNode node, ShardId shardId) {
        for (ShardRouting shardRouting : node) {
            if (shardRouting.shardId().equals(shardId) && shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                return true;
            }
        }
        return false;
    }

    /** A node with the search role. A routing node whose discovery node is missing is not one. */
    private static boolean isSearchNode(RoutingNode node) {
        final DiscoveryNode discoveryNode = node.node();
        return discoveryNode != null && discoveryNode.getRoles().contains(DiscoveryNodeRole.SEARCH_ROLE);
    }

    /**
     * The explanation for a target that would not stay below both thresholds after this search copy is placed on it.
     */
    private static String notPreferredExplanation(
        String nodeDescription,
        ShardId shardId,
        double projectedCpu,
        double cpuThreshold,
        double projectedThreads,
        double threadThreshold,
        SearchCopyDemand incoming
    ) {
        final boolean overCpuThreshold = projectedCpu >= cpuThreshold;
        final boolean overThreadThreshold = projectedThreads >= threadThreshold;
        if (overCpuThreshold && overThreadThreshold) {
            return String.format(
                Locale.ROOT,
                "node [%s] projected CPU utilization [%f] is not below [%f] and projected thread utilization [%f] is not below [%f] "
                    + "if shard [%s] is placed on it",
                nodeDescription,
                projectedCpu,
                cpuThreshold,
                projectedThreads,
                threadThreshold,
                shardId
            );
        }
        if (overCpuThreshold) {
            return String.format(
                Locale.ROOT,
                "node [%s] projected CPU utilization [%f] is not below the CPU threshold [%f] if shard [%s] with CPU demand [%f] "
                    + "is placed on it",
                nodeDescription,
                projectedCpu,
                cpuThreshold,
                shardId,
                incoming.cpuDemand()
            );
        }
        return String.format(
            Locale.ROOT,
            "node [%s] projected thread utilization [%f] is not below the thread threshold [%f] if shard [%s] with thread demand [%f] "
                + "is placed on it",
            nodeDescription,
            projectedThreads,
            threadThreshold,
            shardId,
            incoming.threadDemand()
        );
    }
}
