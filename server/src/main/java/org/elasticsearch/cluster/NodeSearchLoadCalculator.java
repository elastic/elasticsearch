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

    /** Sums measured copy demand onto each shard. */
    static Map<ShardId, SearchCopyDemand> shardDemands(Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands) {
        if (searchCopyDemands.isEmpty()) {
            return Map.of();
        }
        final Map<ShardId, SearchCopyDemand> shardDemands = new HashMap<>();
        for (Map.Entry<ClusterInfo.NodeAndShard, SearchCopyDemand> entry : searchCopyDemands.entrySet()) {
            final ShardId shardId = entry.getKey().shardId();
            final SearchCopyDemand demand = entry.getValue();
            shardDemands.compute(shardId, (ignored, existing) -> existing == null ? demand : existing.addTo(demand));
        }
        return Map.copyOf(shardDemands);
    }

    /**
     * Divides each shard's measured demand by {@code index.number_of_replicas}. Shards whose index has fewer than one replica are
     * omitted; placing one of those copies still fails the calculator's assertion.
     */
    static Map<ShardId, SearchCopyDemand> perReplicaDemands(Map<ShardId, SearchCopyDemand> shardDemands, Metadata metadata) {
        if (shardDemands.isEmpty()) {
            return Map.of();
        }
        final Map<ShardId, SearchCopyDemand> perReplicaDemands = Maps.newHashMapWithExpectedSize(shardDemands.size());
        for (Map.Entry<ShardId, SearchCopyDemand> entry : shardDemands.entrySet()) {
            final int replicas = metadata.findIndex(entry.getKey().getIndex()).map(IndexMetadata::getNumberOfReplicas).orElse(0);
            if (replicas < 1) {
                continue;
            }
            final SearchCopyDemand demand = entry.getValue();
            perReplicaDemands.put(entry.getKey(), new SearchCopyDemand(demand.cpuDemand() / replicas, demand.threadDemand() / replicas));
        }
        return Map.copyOf(perReplicaDemands);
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
        // Replaced when a shard id is first recorded or when the number of replicas of a shard changes
        private Map<ShardId, SearchCopyDemand> perReplicaDemands = Map.of();
        private final Map<String, NodeState> nodes;
        // We cache the node loads for optimisation purposes. Whenever a shard moves or is started, then we clear this
        // cache and force the caller to recompute the new node loads
        private NodeSearchLoads calculation;

        IncrementalRoutingNodeSearchLoadCalculation(
            RoutingNodes routingNodes,
            Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
            Map<String, NodeSearchCapacity> nodeSearchCapacities,
            Metadata metadata
        ) {
            this(routingNodes, searchCopyDemands, nodeSearchCapacities, metadata, null, null);
        }

        IncrementalRoutingNodeSearchLoadCalculation(
            RoutingNodes routingNodes,
            Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
            Map<String, NodeSearchCapacity> nodeSearchCapacities,
            Metadata metadata,
            Map<ShardId, SearchCopyDemand> shardDemands,
            Map<ShardId, SearchCopyDemand> perReplicaDemands
        ) {
            this.searchCopyDemands = searchCopyDemands;
            this.nodeSearchCapacities = nodeSearchCapacities;
            this.metadata = metadata;
            if (shardDemands == null || (shardDemands.isEmpty() && perReplicaDemands.isEmpty() && searchCopyDemands.isEmpty() == false)) {
                this.shardDemands = shardDemands(searchCopyDemands);
                this.perReplicaDemands = perReplicaDemands(this.shardDemands, metadata);
            } else {
                this.shardDemands = shardDemands;
                this.perReplicaDemands = perReplicaDemands;
            }
            // A reroute can change number_of_replicas without refreshing ClusterInfo, so a precomputed share may use the old divisor.
            reconcilePerReplicaDemands();
            this.nodes = Maps.newHashMapWithExpectedSize(routingNodes.size());

            // A search copy may belong to a shard that is not in the precomputed map, either because there were no measurements
            // or the index was omitted
            Map<ShardId, SearchCopyDemand> missingShards = null;
            for (RoutingNode routingNode : routingNodes) {
                NodeState nodeState = null;
                for (ShardRouting shardRouting : routingNode) {
                    if (shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                        if (nodeState == null) {
                            nodeState = new NodeState();
                            nodes.put(routingNode.nodeId(), nodeState);
                        }
                        final ShardId shardId = shardRouting.shardId();
                        if (this.perReplicaDemands.containsKey(shardId) == false
                            && (missingShards == null || missingShards.containsKey(shardId) == false)) {
                            if (missingShards == null) {
                                missingShards = new HashMap<>();
                            }
                            missingShards.put(shardId, perReplicaDemand(shardId));
                        }
                        final SearchCopyDemand searchCopyDemand = searchCopyDemand(
                            routingNode.nodeId(),
                            shardId,
                            missingShards == null ? Map.of() : missingShards
                        );
                        final boolean added = nodeState.add(shardId, searchCopyDemand.cpuDemand(), searchCopyDemand.threadDemand());
                        assert added : "search copy of " + shardId + " is already placed on [" + routingNode.nodeId() + "]";
                    }
                }
            }

            // Any missing shards are collected and merged once, instead of copying the whole perReplicaDemands map on every shard
            if (missingShards != null) {
                final Map<ShardId, SearchCopyDemand> extended = Maps.newHashMapWithExpectedSize(
                    this.perReplicaDemands.size() + missingShards.size()
                );
                extended.putAll(this.perReplicaDemands);
                extended.putAll(missingShards);
                this.perReplicaDemands = Map.copyOf(extended);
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
            recordShard(initializingShard.shardId());
            final SearchCopyDemand searchCopyDemand = searchCopyDemand(targetNodeId, initializingShard.shardId());
            final boolean added = target.add(initializingShard.shardId(), searchCopyDemand.cpuDemand(), searchCopyDemand.threadDemand());
            assert added : "search copy of " + initializingShard.shardId() + " is already placed on [" + targetNodeId + "]";

            // The search loads have changed so clear the cached copy
            calculation = null;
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

            // If we've cached a previous calculation, just return that
            return calculation;
        }

        /** Measured demand published for this node and shard, otherwise the per-replica share. */
        private SearchCopyDemand searchCopyDemand(String nodeId, ShardId shardId) {
            return searchCopyDemand(nodeId, shardId, Map.of());
        }

        private SearchCopyDemand searchCopyDemand(String nodeId, ShardId shardId, Map<ShardId, SearchCopyDemand> pendingShards) {
            // Return the measured search load if it exists
            final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(nodeId, shardId));
            if (measured != null) {
                return measured;
            }

            // It's possible that the shard hasn't been measured yet, so we return it from the pendingShards map
            final SearchCopyDemand pending = pendingShards.get(shardId);
            if (pending != null) {
                return pending;
            }

            // The shard hasn't been measured nor seen, so we return the average search load for this shard
            return perReplicaShare(shardId);
        }

        private SearchCopyDemand perReplicaShare(ShardId shardId) {
            final SearchCopyDemand stored = perReplicaDemands.get(shardId);
            assert stored != null : "per-replica demand was not recorded for [" + shardId + "]";
            final SearchCopyDemand current = perReplicaDemand(shardId);
            if (current.equals(stored)) {
                return stored;
            }
            replacePerReplicaDemand(shardId, current);
            return current;
        }

        /** Records the per-replica share the first time {@code shardId} is placed. */
        private void recordShard(ShardId shardId) {
            if (perReplicaDemands.containsKey(shardId)) {
                return;
            }
            replacePerReplicaDemand(shardId, perReplicaDemand(shardId));
        }

        /**
         * A stored share is {@code shardDemand / number_of_replicas} from the metadata that produced it. Replace it when the
         * current metadata would divide by a different count.
         */
        private void reconcilePerReplicaDemands() {
            if (perReplicaDemands == null || perReplicaDemands.isEmpty()) {
                return;
            }
            Map<ShardId, SearchCopyDemand> updated = null;
            for (Map.Entry<ShardId, SearchCopyDemand> entry : perReplicaDemands.entrySet()) {
                final SearchCopyDemand current = perReplicaDemand(entry.getKey());
                if (current.equals(entry.getValue()) == false) {
                    if (updated == null) {
                        updated = Maps.newHashMapWithExpectedSize(perReplicaDemands.size());
                        updated.putAll(perReplicaDemands);
                    }
                    updated.put(entry.getKey(), current);
                }
            }
            if (updated != null) {
                perReplicaDemands = Map.copyOf(updated);
                calculation = null;
            }
        }

        private void replacePerReplicaDemand(ShardId shardId, SearchCopyDemand demand) {
            final Map<ShardId, SearchCopyDemand> extended = Maps.newHashMapWithExpectedSize(perReplicaDemands.size() + 1);
            extended.putAll(perReplicaDemands);
            extended.put(shardId, demand);
            perReplicaDemands = Map.copyOf(extended);
            calculation = null;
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
        private SearchCopyDemand perReplicaDemand(ShardId shardId) {
            final SearchCopyDemand demand = shardDemands.get(shardId);
            final double cpu = demand == null ? 0d : demand.cpuDemand();
            final double threads = demand == null ? 0d : demand.threadDemand();
            final int replicas = replicaCount(shardId.getIndex());
            assert replicas >= 1 : "number_of_replicas [" + replicas + "] for [" + shardId + "] must be at least 1";
            return new SearchCopyDemand(cpu / (double) replicas, threads / (double) replicas);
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

    /**
     * Summed charge of the active search copies attributed to one node, and the search demand for each shard normalised by the
     * number of replicas
     */
    public record NodeSearchLoads(Map<String, NodeLoad> nodeLoads, Map<ShardId, SearchCopyDemand> perReplicaDemands) {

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

}
