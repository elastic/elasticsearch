/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Derives each search node's CPU and thread load from the routing table.
 * <p>
 * Only active search copies are summed, with relocating copies considered active on their source node.
 * An unmeasured copy is charged the per-replica share from {@link RoutingAllocation#perReplicaDemand}.
 */
public final class NodeSearchLoadCalculator {

    private final RoutingAllocation allocation;

    /**
     * @param allocation The {@link RoutingAllocation} class contains the routing table, measured search demand,
     *                   and the per-replica demand cache
     */
    public NodeSearchLoadCalculator(RoutingAllocation allocation) {
        this.allocation = allocation;
    }

    /**
     * This returns the search load of all active search copies
     * <p>
     * A node with no active search copy is absent. {@code utilCpu} and {@code utilThreads} are both absent when that node has no
     * {@link NodeSearchCapacity}
     */
    public Map<String, NodeLoad> calculate() {
        return new IncrementalRoutingNodeSearchLoadCalculation(allocation).calculation();
    }

    /**
     * Returns search load related metrics.
     * Counts:
     * <ol>
     *     <li>Search nodes that have not reported capacity</li>
     *     <li>Search copies charged from their own demand or, when this doesn't exist, an average share</li>
     *     <li>Shards that have not reported any demand</li>
     *     <li>For each search node with at least one copy that has reported its own demand, it also records how far that demand
     *     sits from an equal split</li>
     * </ol>
     * A relocating search copy is counted on the node it is leaving.
     */
    public InputCoverage inputCoverage() {
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = allocation.clusterInfo().getSearchCopyDemands();
        final Map<String, NodeSearchCapacity> nodeSearchCapacities = allocation.clusterInfo().getNodeSearchCapacities();
        final Map<ShardId, SearchCopyDemand> perShardDemands = allocation.clusterInfo().getPerShardDemands();
        int nodesMissingCapacity = 0;
        int copiesChargedMeasurement = 0;
        int copiesChargedEqualShare = 0;
        final Set<ShardId> shardsMissingDemand = new HashSet<>();
        final Map<String, ArsDeflectionSum> deflection = new HashMap<>();

        for (RoutingNode routingNode : allocation.routingNodes()) {
            if (isSearchNode(routingNode) == false) {
                continue;
            }
            if (nodeSearchCapacities.containsKey(routingNode.nodeId()) == false) {
                nodesMissingCapacity++;
            }
            for (ShardRouting shardRouting : routingNode) {
                if (shardRouting.active() == false || shardRouting.role() != ShardRouting.Role.SEARCH_ONLY) {
                    continue;
                }
                final ShardId shardId = shardRouting.shardId();
                // A shard that has not reported demand is counted once, however many search copies it has.
                if (perShardDemands.containsKey(shardId) == false) {
                    shardsMissingDemand.add(shardId);
                }
                final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(routingNode.nodeId(), shardId));
                if (measured == null) {
                    copiesChargedEqualShare++;
                    continue;
                }
                copiesChargedMeasurement++;
                deflection.computeIfAbsent(routingNode.nodeId(), ignored -> new ArsDeflectionSum())
                    .add(allocation.perReplicaDemand(shardId), measured);
            }
        }

        final Map<String, ArsDeflection> arsDeflection = Maps.newHashMapWithExpectedSize(deflection.size());
        for (var entry : deflection.entrySet()) {
            arsDeflection.put(entry.getKey(), entry.getValue().toDeflection());
        }
        return new InputCoverage(
            nodesMissingCapacity,
            copiesChargedMeasurement,
            copiesChargedEqualShare,
            shardsMissingDemand.size(),
            arsDeflection
        );
    }

    /**
     * An incremental calculator used to store the running search demands of all search copies.
     * It is seeded once from the routing table, and then every time a shard start is simulated,
     * the calculator is updated and the search demands incremented.
     * The cost of reading the result is proportional to the number of nodes rather than over the shards.
     */
    static final class IncrementalRoutingNodeSearchLoadCalculation {

        private final RoutingAllocation allocation;
        private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands;
        private final Map<String, NodeSearchCapacity> nodeSearchCapacities;
        private final Map<String, NodeState> nodes;
        // We cache the node loads for optimisation purposes. Whenever a shard moves or is started, then we clear this
        // cache and force the caller to recompute the new node loads
        private Map<String, NodeLoad> calculation;

        IncrementalRoutingNodeSearchLoadCalculation(RoutingAllocation allocation) {
            this.allocation = allocation;
            this.searchCopyDemands = allocation.clusterInfo().getSearchCopyDemands();
            this.nodeSearchCapacities = allocation.clusterInfo().getNodeSearchCapacities();
            final RoutingNodes routingNodes = allocation.routingNodes();
            this.nodes = Maps.newHashMapWithExpectedSize(routingNodes.size());

            for (RoutingNode routingNode : routingNodes) {
                // Search load is not present on index nodes
                if (isSearchNode(routingNode) == false) {
                    continue;
                }
                NodeState nodeState = null;
                for (ShardRouting shardRouting : routingNode) {
                    // A search node can still host a searchable copy that is not a search copy, such as Role.DEFAULT.
                    if (shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                        if (nodeState == null) {
                            nodeState = new NodeState();
                            nodes.put(routingNode.nodeId(), nodeState);
                        }
                        final ShardId shardId = shardRouting.shardId();
                        // Get the measured search demand for this search copy on this node. If that measurement does not exist,
                        // then we compute the average demand from the other search copies.
                        final SearchCopyDemand searchCopyDemand = searchCopyDemand(routingNode.nodeId(), shardId);
                        final boolean added = nodeState.add(shardId, searchCopyDemand.cpuDemand(), searchCopyDemand.threadDemand());
                        assert added : "search copy of " + shardId + " is already placed on [" + routingNode.nodeId() + "]";
                    }
                }
            }
        }

        /**
         * A shard start is being simulated. The routing table may not yet reflect it.
         * <p>
         * Copies that are not search copies are ignored. A relocation removes the copy from the source and places it on the target.
         */
        void onShardStarted(ShardRouting initializingShard) {
            if (initializingShard.role() != ShardRouting.Role.SEARCH_ONLY) {
                return;
            }
            // If a shard is moving then we want to subtract the search load from the source node
            if (initializingShard.relocatingNodeId() != null) {
                final String sourceNodeId = initializingShard.relocatingNodeId();
                final NodeState source = nodes.get(sourceNodeId);
                assert source != null : "The source node should not be null";
                final SearchCopyDemand searchCopyDemand = searchCopyDemand(sourceNodeId, initializingShard.shardId());
                source.remove(initializingShard.shardId(), searchCopyDemand.cpuDemand(), searchCopyDemand.threadDemand());
            }

            // Add the search load of the new shard
            final String targetNodeId = initializingShard.currentNodeId();
            final NodeState target = nodes.computeIfAbsent(targetNodeId, ignored -> new NodeState());
            final SearchCopyDemand searchCopyDemand = searchCopyDemand(targetNodeId, initializingShard.shardId());
            final boolean added = target.add(initializingShard.shardId(), searchCopyDemand.cpuDemand(), searchCopyDemand.threadDemand());
            assert added : "search copy of " + initializingShard.shardId() + " is already placed on [" + targetNodeId + "]";

            // The search loads have changed so clear the cached copy
            calculation = null;
        }

        Map<String, NodeLoad> calculation() {
            if (calculation == null) {
                final Map<String, NodeLoad> nodeLoads = Maps.newHashMapWithExpectedSize(nodes.size());
                for (var entry : nodes.entrySet()) {
                    final NodeState nodeState = entry.getValue();
                    if (nodeState.isEmpty()) {
                        continue;
                    }
                    nodeLoads.put(entry.getKey(), nodeLoad(entry.getKey(), nodeState.cpuCharge(), nodeState.threadCharge()));
                }
                calculation = Collections.unmodifiableMap(nodeLoads);
            }

            // If we've cached a previous calculation, just return that
            return calculation;
        }

        /** Measured demand published for this node and shard, otherwise the per-replica share. */
        private SearchCopyDemand searchCopyDemand(String nodeId, ShardId shardId) {
            // Return the measured search load if it exists
            final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(nodeId, shardId));
            if (measured != null) {
                return measured;
            }

            // The copy has no measurement, so charge the per-replica share
            return allocation.perReplicaDemand(shardId);
        }

        private NodeLoad nodeLoad(String nodeId, double cpuCharge, double threadCharge) {
            final NodeSearchCapacity capacity = nodeSearchCapacities.get(nodeId);
            if (capacity == null) {
                return new NodeLoad(cpuCharge, threadCharge, null, null);
            }
            return new NodeLoad(cpuCharge, threadCharge, cpuCharge / capacity.nodeCompute(), threadCharge / capacity.threadBudget());
        }
    }

    /** Search copies placed on one node, and the total charged from those copies. */
    private static final class NodeState {
        private final Set<ShardId> shardIds = new LinkedHashSet<>();
        private double cpuCharge;
        private double threadCharge;

        /** @return {@code true} when {@code shardId} was not already placed on this node */
        private boolean add(ShardId shardId, double cpu, double threads) {
            if (shardIds.add(shardId) == false) {
                return false;
            }
            cpuCharge += cpu;
            threadCharge += threads;
            return true;
        }

        /**
         * Removes search load for the given shard ID
         */
        private void remove(ShardId shardId, double cpu, double threads) {
            if (shardIds.remove(shardId) == false) {
                return;
            }
            cpuCharge = Math.max(0d, cpuCharge - cpu);
            threadCharge = Math.max(0d, threadCharge - threads);
        }

        private boolean isEmpty() {
            return shardIds.isEmpty();
        }

        private double cpuCharge() {
            return cpuCharge;
        }

        private double threadCharge() {
            return threadCharge;
        }
    }

    private static boolean isSearchNode(RoutingNode routingNode) {
        final DiscoveryNode discoveryNode = routingNode.node();
        return discoveryNode != null && discoveryNode.getRoles().contains(DiscoveryNodeRole.SEARCH_ROLE);
    }

    /** How far the copies that have reported demand on one node currently sit from an equal split. */
    private static final class ArsDeflectionSum {
        private double cpu;
        private double threads;

        private void add(SearchCopyDemand share, SearchCopyDemand measured) {
            cpu += share.cpuDemand() - measured.cpuDemand();
            threads += share.threadDemand() - measured.threadDemand();
        }

        private ArsDeflection toDeflection() {
            return new ArsDeflection(cpu, threads);
        }
    }

    /**
     * How completely search demand and capacity were reported, and how far each search node that has reported demand sits from an
     * equal split.
     *
     * @param nodesMissingCapacity     search nodes that have not reported their capacity
     * @param copiesChargedMeasurement active search copies that have reported their own demand, so each is charged that measurement
     * @param copiesChargedEqualShare  active search copies that have not reported their own demand, so each is charged an equal share
     *                                 of its shard
     * @param shardsMissingDemand      shards that have a started search copy and have not reported any demand, so those copies are
     *                                 charged zero
     * @param arsDeflection            deflection by node, for nodes with at least one measured copy
     */
    public record InputCoverage(
        int nodesMissingCapacity,
        int copiesChargedMeasurement,
        int copiesChargedEqualShare,
        int shardsMissingDemand,
        Map<String, ArsDeflection> arsDeflection
    ) {
        public InputCoverage {
            assert nodesMissingCapacity >= 0 : "nodesMissingCapacity must be non-negative: " + nodesMissingCapacity;
            assert copiesChargedMeasurement >= 0 : "copiesChargedMeasurement must be non-negative: " + copiesChargedMeasurement;
            assert copiesChargedEqualShare >= 0 : "copiesChargedEqualShare must be non-negative: " + copiesChargedEqualShare;
            assert shardsMissingDemand >= 0 : "shardsMissingDemand must be non-negative: " + shardsMissingDemand;
            arsDeflection = Map.copyOf(arsDeflection);
        }
    }

    /**
     * How far one search node's measured demand is from an equal split of each shard. A positive value means adaptive replica
     * selection is sending this node less than an equal share. Copies that have not reported their own demand are left out.
     *
     * @param cpu     how far this search node's measured CPU demand is from an equal split of each shard. Positive means adaptive
     *                replica selection is sending this node less CPU than an equal share
     * @param threads how far this search node's measured thread demand is from an equal split of each shard. Positive means
     *                adaptive replica selection is sending this node fewer threads than an equal share
     */
    public record ArsDeflection(double cpu, double threads) {
        public ArsDeflection {
            assert Double.isFinite(cpu) : "cpu deflection must be finite: " + cpu;
            assert Double.isFinite(threads) : "thread deflection must be finite: " + threads;
        }
    }

    /**
     * Summed charge of the active search copies attributed to one node.
     * {@code utilCpu} and {@code utilThreads} are both null when the node has no capacity entry
     */
    public record NodeLoad(double cpuCharge, double threadCharge, @Nullable Double utilCpu, @Nullable Double utilThreads) {

        public NodeLoad {
            assert Double.isFinite(cpuCharge) && cpuCharge >= 0d : "cpuCharge must be finite and non-negative: " + cpuCharge;
            assert Double.isFinite(threadCharge) && threadCharge >= 0d : "threadCharge must be finite and non-negative: " + threadCharge;
            assert (utilCpu == null) == (utilThreads == null) : "utilization is present for both resources or for neither";
            assert utilCpu == null || (Double.isFinite(utilCpu) && utilCpu >= 0d) : "utilCpu must be finite and non-negative: " + utilCpu;
            assert utilThreads == null || (Double.isFinite(utilThreads) && utilThreads >= 0d)
                : "utilThreads must be finite and non-negative: " + utilThreads;
        }
    }

}
