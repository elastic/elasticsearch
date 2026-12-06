/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Derives each search node's CPU and thread load from the routing table.
 * <p>
 * Only active search copies are summed. A relocating source is still considered active on its source node
 * whereas an initializing target is not. {@link IncrementalRoutingNodeSearchLoadCalculation} keeps that result
 * up to date as simulated shard starts are reported, instead of walking every shard again.
 */
public final class NodeSearchLoadCalculator {

    private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands;
    private final Map<String, NodeSearchCapacity> nodeSearchCapacities;
    private final Metadata metadata;

    /**
     * @param searchCopyDemands measured demand keyed by the node the copy was measured on
     * @param nodeSearchCapacities per-node {@code node_compute} and {@code thread_budget}. A missing node has unknown capacity
     * @param metadata index metadata supplying {@code index.number_of_replicas}
     */
    public NodeSearchLoadCalculator(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Metadata metadata
    ) {
        this.searchCopyDemands = searchCopyDemands;
        this.nodeSearchCapacities = nodeSearchCapacities;
        this.metadata = metadata;
    }

    /**
     * Search load of the copies that are active on {@code routingNodes}.
     * <p>
     * A node with no active search copy is absent. {@code utilCpu} and {@code utilThreads} are both absent when that node has no
     * {@link NodeSearchCapacity}
     */
    public NodeSearchLoads calculate(RoutingNodes routingNodes) {
        return new IncrementalRoutingNodeSearchLoadCalculation(routingNodes, searchCopyDemands, nodeSearchCapacities, metadata)
            .calculation();
    }

    /**
     * The result of {@link #calculate(RoutingNodes)}, kept up to date as simulated shard starts are reported instead of being
     * recomputed from every shard each time it is read.
     * <p>
     * For optimisation purposes, it is seeded from the routing table once. After that the caller reports each simulated start.
     * The cost of reading the result is proportional to the number of nodes rather than over the shards.
     */
    static final class IncrementalRoutingNodeSearchLoadCalculation {

        private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands;
        private final Map<String, NodeSearchCapacity> nodeSearchCapacities;
        private final Metadata metadata;
        private final Map<ShardId, SearchCopyDemand> shardDemands;
        /** Immutable per-shard demands. Replaced only when a shard id is first recorded. */
        private Map<ShardId, PerReplicaDemand> perReplicaDemands = Map.of();
        private final Map<String, NodeState> nodes;
        private NodeSearchLoads calculation;

        IncrementalRoutingNodeSearchLoadCalculation(
            RoutingNodes routingNodes,
            Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
            Map<String, NodeSearchCapacity> nodeSearchCapacities,
            Metadata metadata
        ) {
            this.searchCopyDemands = searchCopyDemands;
            this.nodeSearchCapacities = nodeSearchCapacities;
            this.metadata = metadata;
            this.shardDemands = shardDemands(searchCopyDemands);
            this.nodes = Maps.newHashMapWithExpectedSize(routingNodes.size());
            for (RoutingNode routingNode : routingNodes) {
                NodeState nodeState = null;
                for (ShardRouting shardRouting : routingNode) {
                    if (shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                        if (nodeState == null) {
                            nodeState = new NodeState();
                            nodes.put(routingNode.nodeId(), nodeState);
                        }
                        final boolean added = nodeState.add(shardRouting.shardId());
                        assert added : "search copy of " + shardRouting.shardId() + " is already placed on [" + routingNode.nodeId() + "]";
                        recordShard(shardRouting.shardId());
                    }
                }
                if (nodeState != null) {
                    recompute(routingNode.nodeId());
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
            if (initializingShard.relocatingNodeId() != null) {
                final NodeState source = nodes.get(initializingShard.relocatingNodeId());
                assert source != null : "The source node should not be null";
                if (source.remove(initializingShard.shardId())) {
                    recompute(initializingShard.relocatingNodeId());
                }
            }
            final String targetNodeId = initializingShard.currentNodeId();
            final NodeState target = nodes.computeIfAbsent(targetNodeId, ignored -> new NodeState());
            final boolean added = target.add(initializingShard.shardId());
            assert added : "search copy of " + initializingShard.shardId() + " is already placed on [" + targetNodeId + "]";
            recordShard(initializingShard.shardId());
            recompute(targetNodeId);
        }

        NodeSearchLoads calculation() {
            if (calculation == null) {
                final Map<String, NodeLoad> nodeLoads = Maps.newHashMapWithExpectedSize(nodes.size());
                for (var entry : nodes.entrySet()) {
                    final NodeState nodeState = entry.getValue();
                    if (nodeState.isEmpty()) {
                        continue;
                    }
                    nodeLoads.put(entry.getKey(), nodeLoad(entry.getKey(), nodeState.cpuCharge(), nodeState.threadCharge()));
                }
                calculation = new NodeSearchLoads(nodeLoads, perReplicaDemands);
            }
            return calculation;
        }

        /** Totals {@code nodeId} from the demand each copy it holds is charged now. */
        private void recompute(String nodeId) {
            final NodeState nodeState = nodes.get(nodeId);
            assert nodeState != null : "no search-load state for [" + nodeId + "]";
            double cpuCharge = 0d;
            double threadCharge = 0d;
            for (ShardId shardId : nodeState.shardIds()) {
                final SearchCopyDemand charge = chargeFor(nodeId, shardId);
                cpuCharge += charge.cpuDemand();
                threadCharge += charge.threadDemand();
            }
            nodeState.setCharges(cpuCharge, threadCharge);
            calculation = null;
        }

        /** Measured demand published for this node and shard, otherwise the per-replica share. */
        private SearchCopyDemand chargeFor(String nodeId, ShardId shardId) {
            final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(nodeId, shardId));
            if (measured != null) {
                return measured;
            }
            return perReplicaShare(shardId);
        }

        private SearchCopyDemand perReplicaShare(ShardId shardId) {
            final PerReplicaDemand perReplicaDemand = perReplicaDemands.get(shardId);
            assert perReplicaDemand != null : "per-replica demand was not recorded for [" + shardId + "]";
            return new SearchCopyDemand(perReplicaDemand.cpu(), perReplicaDemand.threads());
        }

        /** Records the per-replica share the first time {@code shardId} is placed. Later placements reuse the map. */
        private void recordShard(ShardId shardId) {
            if (perReplicaDemands.containsKey(shardId)) {
                return;
            }
            final Map<ShardId, PerReplicaDemand> extended = Maps.newHashMapWithExpectedSize(perReplicaDemands.size() + 1);
            extended.putAll(perReplicaDemands);
            extended.put(shardId, perReplicaDemand(shardId));
            perReplicaDemands = Map.copyOf(extended);
        }

        private static Map<ShardId, SearchCopyDemand> shardDemands(Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands) {
            final Map<ShardId, SearchCopyDemand> shardDemands = new HashMap<>();
            for (Map.Entry<ClusterInfo.NodeAndShard, SearchCopyDemand> entry : searchCopyDemands.entrySet()) {
                final ShardId shardId = entry.getKey().shardId();
                final SearchCopyDemand demand = entry.getValue();
                shardDemands.compute(shardId, (ignored, existing) -> existing == null ? demand : existing.addTo(demand));
            }
            return Map.copyOf(shardDemands);
        }

        private NodeLoad nodeLoad(String nodeId, double cpuCharge, double threadCharge) {
            final NodeSearchCapacity capacity = nodeSearchCapacities.get(nodeId);
            if (capacity == null) {
                return new NodeLoad(cpuCharge, threadCharge, null, null);
            }
            return new NodeLoad(cpuCharge, threadCharge, cpuCharge / capacity.nodeCompute(), threadCharge / capacity.threadBudget());
        }

        /**
         * {@code index.number_of_replicas} is the configured search-replica count
         */
        private PerReplicaDemand perReplicaDemand(ShardId shardId) {
            final SearchCopyDemand demand = shardDemands.get(shardId);
            final double cpu = demand == null ? 0d : demand.cpuDemand();
            final double threads = demand == null ? 0d : demand.threadDemand();
            final int replicas = replicaCount(shardId.getIndex());
            assert replicas >= 1 : "number_of_replicas [" + replicas + "] for [" + shardId + "] must be at least 1";
            return new PerReplicaDemand(cpu / (double) replicas, threads / (double) replicas);
        }

        private int replicaCount(Index index) {
            return metadata.findIndex(index).map(IndexMetadata::getNumberOfReplicas).orElse(0);
        }
    }

    /** Search copies placed on one node, and the total charged from those copies. */
    private static final class NodeState {
        private final Set<ShardId> shardIds = new LinkedHashSet<>();
        private double cpuCharge;
        private double threadCharge;

        private boolean add(ShardId shardId) {
            return shardIds.add(shardId);
        }

        private boolean remove(ShardId shardId) {
            return shardIds.remove(shardId);
        }

        private boolean isEmpty() {
            return shardIds.isEmpty();
        }

        private Set<ShardId> shardIds() {
            return shardIds;
        }

        private double cpuCharge() {
            return cpuCharge;
        }

        private double threadCharge() {
            return threadCharge;
        }

        private void setCharges(double cpuCharge, double threadCharge) {
            assert cpuCharge >= 0d : "cpuCharge must be non-negative: " + cpuCharge;
            assert threadCharge >= 0d : "threadCharge must be non-negative: " + threadCharge;
            this.cpuCharge = cpuCharge;
            this.threadCharge = threadCharge;
        }
    }

    /**
     * Summed charge of the active search copies attributed to one node, and the search demand for each shard normalised by the
     * number of replicas
     */
    public record NodeSearchLoads(Map<String, NodeLoad> nodeLoads, Map<ShardId, PerReplicaDemand> perReplicaDemands) {

        public static final NodeSearchLoads EMPTY = new NodeSearchLoads(Map.of(), Map.of());

        public NodeSearchLoads {
            nodeLoads = Map.copyOf(nodeLoads);
            perReplicaDemands = Map.copyOf(perReplicaDemands);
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

    /**
     * The {@code cpu_demand} and {@code thread_demand} of a shard divided by the number of replicas of that shard
     */
    public record PerReplicaDemand(double cpu, double threads) {

        public PerReplicaDemand {
            assert Double.isFinite(cpu) && cpu >= 0d : "cpu must be finite and non-negative: " + cpu;
            assert Double.isFinite(threads) && threads >= 0d : "threads must be finite and non-negative: " + threads;
        }
    }
}
