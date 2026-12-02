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
import java.util.Map;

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
     * @param nodeSearchCapacities per-node {@code node_compute} and {@code thread_budget}; a missing node has unknown capacity
     * @param metadata index metadata supplying {@code index.number_of_replicas}
     */
    public NodeSearchLoadCalculator(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Metadata metadata
    ) {
        this.searchCopyDemands = Map.copyOf(searchCopyDemands);
        this.nodeSearchCapacities = Map.copyOf(nodeSearchCapacities);
        this.metadata = metadata;
    }

    /**
     * Search load of the copies that are active on {@code routingNodes}.
     * <p>
     * A node with no active search copy is absent. {@code utilCpu} and {@code utilThreads} are both absent when that node has no
     * {@link NodeSearchCapacity}. This is the seed a simulator keeps; later simulated starts are applied to that object and are not
     * visible to a new {@code calculate} call.
     */
    public NodeSearchLoads calculate(RoutingNodes routingNodes) {
        return new IncrementalRoutingNodeSearchLoadCalculation(routingNodes, searchCopyDemands, nodeSearchCapacities, metadata)
            .calculation();
    }

    /**
     * The result of {@link #calculate(RoutingNodes)}, kept up to date as simulated shard starts are reported instead of being
     * recomputed from every shard each time it is read.
     * <p>
     * It is seeded from the routing table once. After that the caller reports each simulated start, and reading the result costs a
     * pass over the nodes rather than over the shards. A relocation drops the charge attributed to the source and charges the target
     * the per-replica share. The demand measured on the source is left on that node id.
     */
    static final class IncrementalRoutingNodeSearchLoadCalculation {

        private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands;
        private final Map<String, NodeSearchCapacity> nodeSearchCapacities;
        private final Metadata metadata;
        private final Map<ShardId, SearchCopyDemand> shardDemands;
        private Map<ShardId, PerReplicaDemand> perReplicaDemands;
        private final Map<String, NodeState> nodes = new HashMap<>();
        /** Charge actually applied for each active search copy, so a later drop subtracts the same amount. */
        private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> attributedCharges = new HashMap<>();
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
            for (RoutingNode routingNode : routingNodes) {
                for (ShardRouting shardRouting : routingNode) {
                    if (shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                        addCharge(
                            routingNode.nodeId(),
                            shardRouting.shardId(),
                            attributedCharge(routingNode.nodeId(), shardRouting.shardId())
                        );
                    }
                }
            }
        }

        /**
         * A shard start is being simulated. The routing table may not yet reflect it.
         * <p>
         * Copies that are not search copies are ignored. A relocation drops the source charge and charges the target the per-replica
         * share. A new copy is charged the demand measured on the target when there is one, and the per-replica share otherwise.
         */
        void onShardStarted(ShardRouting initializingShard) {
            if (initializingShard.role() != ShardRouting.Role.SEARCH_ONLY) {
                return;
            }
            if (initializingShard.relocatingNodeId() != null) {
                dropCharge(initializingShard.relocatingNodeId(), initializingShard.shardId());
                addCharge(initializingShard.currentNodeId(), initializingShard.shardId(), perReplicaShare(initializingShard.shardId()));
            } else {
                addCharge(
                    initializingShard.currentNodeId(),
                    initializingShard.shardId(),
                    attributedCharge(initializingShard.currentNodeId(), initializingShard.shardId())
                );
            }
        }

        NodeSearchLoads calculation() {
            if (calculation == null) {
                for (ClusterInfo.NodeAndShard charged : attributedCharges.keySet()) {
                    ensurePerReplicaDemand(charged.shardId());
                }
                final Map<String, NodeLoad> nodeLoads = Maps.newHashMapWithExpectedSize(nodes.size());
                for (var entry : nodes.entrySet()) {
                    final NodeState nodeState = entry.getValue();
                    if (nodeState.activeSearchCopies == 0) {
                        continue;
                    }
                    nodeLoads.put(entry.getKey(), nodeLoad(entry.getKey(), nodeState.cpuCharge, nodeState.threadCharge));
                }
                calculation = new NodeSearchLoads(nodeLoads, perReplicaDemands == null ? Map.of() : perReplicaDemands);
            }
            return calculation;
        }

        private void addCharge(String nodeId, ShardId shardId, SearchCopyDemand charge) {
            final ClusterInfo.NodeAndShard key = new ClusterInfo.NodeAndShard(nodeId, shardId);
            final SearchCopyDemand previous = attributedCharges.put(key, charge);
            assert previous == null : "search copy of " + shardId + " is already charged on [" + nodeId + "]";
            nodes.computeIfAbsent(nodeId, ignored -> new NodeState()).add(charge.cpuDemand(), charge.threadDemand());
            calculation = null;
        }

        private void dropCharge(String nodeId, ShardId shardId) {
            final SearchCopyDemand charge = attributedCharges.remove(new ClusterInfo.NodeAndShard(nodeId, shardId));
            if (charge == null) {
                return;
            }
            final NodeState nodeState = nodes.get(nodeId);
            assert nodeState != null : "no search-load state for [" + nodeId + "]";
            nodeState.remove(charge.cpuDemand(), charge.threadDemand());
            calculation = null;
        }

        /**
         * Measured demand for this copy when the node it is on reported one, otherwise the per-replica share.
         */
        private SearchCopyDemand attributedCharge(String nodeId, ShardId shardId) {
            final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(nodeId, shardId));
            if (measured != null) {
                return measured;
            }
            return perReplicaShare(shardId);
        }

        private SearchCopyDemand perReplicaShare(ShardId shardId) {
            ensurePerReplicaDemand(shardId);
            final PerReplicaDemand perReplicaDemand = perReplicaDemands.get(shardId);
            return new SearchCopyDemand(perReplicaDemand.cpu(), perReplicaDemand.threads());
        }

        /** The per-replica share is recorded when a charged search copy needs it */
        private void ensurePerReplicaDemand(ShardId shardId) {
            if (perReplicaDemands == null) {
                perReplicaDemands = new HashMap<>();
            }
            perReplicaDemands.computeIfAbsent(shardId, this::perReplicaDemand);
        }

        private static Map<ShardId, SearchCopyDemand> shardDemands(Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands) {
            final Map<ShardId, SearchCopyDemand> shardDemands = new HashMap<>();
            for (Map.Entry<ClusterInfo.NodeAndShard, SearchCopyDemand> entry : searchCopyDemands.entrySet()) {
                final ShardId shardId = entry.getKey().shardId();
                final SearchCopyDemand demand = entry.getValue();
                shardDemands.compute(shardId, (ignored, existing) -> {
                    if (existing == null) {
                        return demand;
                    }
                    return new SearchCopyDemand(existing.cpuDemand() + demand.cpuDemand(), existing.threadDemand() + demand.threadDemand());
                });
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

    /** Running total of the search copies currently attributed to one node. */
    private static final class NodeState {
        private double cpuCharge;
        private double threadCharge;
        private int activeSearchCopies;

        private void add(double cpu, double threads) {
            cpuCharge += cpu;
            threadCharge += threads;
            activeSearchCopies++;
        }

        private void remove(double cpu, double threads) {
            cpuCharge -= cpu;
            threadCharge -= threads;
            activeSearchCopies--;
            assert activeSearchCopies >= 0 : "removed a search copy that was not charged";
            assert cpuCharge >= 0d : "cpuCharge must be non-negative: " + cpuCharge;
            assert threadCharge >= 0d : "threadCharge must be non-negative: " + threadCharge;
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
