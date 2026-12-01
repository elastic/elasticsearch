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
 * whereas an initializing target is not.
 */
public final class NodeSearchLoadCalculator {

    private final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands;
    private final Map<String, NodeSearchCapacity> nodeSearchCapacities;
    private final Metadata metadata;
    private final Map<ShardId, SearchCopyDemand> shardDemands;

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
        this.searchCopyDemands = new HashMap<>(searchCopyDemands);
        this.nodeSearchCapacities = Map.copyOf(nodeSearchCapacities);
        this.metadata = metadata;
        this.shardDemands = shardDemands(this.searchCopyDemands);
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

    /**
     * Sums the per-copy charges on {@code routingNodes}.
     * <p>
     * A node with no active search copy is absent. {@code utilCpu} and {@code utilThreads} are both absent when that node has no
     * {@link NodeSearchCapacity}.
     */
    public NodeSearchLoads calculate(RoutingNodes routingNodes) {
        final Map<ShardId, PerReplicaDemand> shardDemands = Maps.newHashMapWithExpectedSize(this.shardDemands.size());
        for (ShardId shardId : this.shardDemands.keySet()) {
            shardDemands.put(shardId, perReplicaDemand(shardId));
        }
        final Map<String, NodeLoad> nodeLoads = Maps.newHashMapWithExpectedSize(routingNodes.size());
        for (RoutingNode routingNode : routingNodes) {
            double cpuCharge = 0d;
            double threadCharge = 0d;
            boolean sawSearchCopy = false;
            for (ShardRouting shardRouting : routingNode) {
                if (shardRouting.active() == false || shardRouting.role() != ShardRouting.Role.SEARCH_ONLY) {
                    continue;
                }
                sawSearchCopy = true;
                final PerReplicaDemand perReplicaDemand = shardDemands.computeIfAbsent(shardRouting.shardId(), this::perReplicaDemand);
                final SearchCopyDemand measured = searchCopyDemands.get(
                    new ClusterInfo.NodeAndShard(shardRouting.currentNodeId(), shardRouting.shardId())
                );
                if (measured != null) {
                    cpuCharge += measured.cpuDemand();
                    threadCharge += measured.threadDemand();
                } else {
                    cpuCharge += perReplicaDemand.cpu();
                    threadCharge += perReplicaDemand.threads();
                }
            }
            if (sawSearchCopy == false) {
                continue;
            }
            nodeLoads.put(routingNode.nodeId(), nodeLoad(routingNode.nodeId(), cpuCharge, threadCharge));
        }
        return new NodeSearchLoads(nodeLoads, shardDemands);
    }

    /**
     * Moves the measurement recorded for {@code shardId} from {@code sourceNodeId} to {@code targetNodeId}.
     * The shard's summed demand is unchanged.
     */
    void transferSearchCopyDemand(ShardId shardId, String sourceNodeId, String targetNodeId) {
        final SearchCopyDemand demand = searchCopyDemands.remove(new ClusterInfo.NodeAndShard(sourceNodeId, shardId));
        if (demand != null) {
            searchCopyDemands.put(new ClusterInfo.NodeAndShard(targetNodeId, shardId), demand);
        }
    }

    private NodeLoad nodeLoad(String nodeId, double cpuCharge, double threadCharge) {
        final NodeSearchCapacity capacity = nodeSearchCapacities.get(nodeId);
        if (capacity == null) {
            return new NodeLoad(cpuCharge, threadCharge, null, null);
        }
        return new NodeLoad(cpuCharge, threadCharge, cpuCharge / capacity.nodeCompute(), threadCharge / capacity.threadBudget());
    }

    /**
     * {@code index.number_of_replicas} is the configured search-replica count. A count below one has no share to assign, so the
     * projection is zero rather than dividing by zero.
     */
    private PerReplicaDemand perReplicaDemand(ShardId shardId) {
        final SearchCopyDemand demand = shardDemands.get(shardId);
        final double cpu = demand == null ? 0d : demand.cpuDemand();
        final double threads = demand == null ? 0d : demand.threadDemand();
        final int replicas = replicaCount(shardId.getIndex());
        if (replicas < 1) {
            return new PerReplicaDemand(0d, 0d);
        }
        return new PerReplicaDemand(cpu / (double) replicas, threads / (double) replicas);
    }

    private int replicaCount(Index index) {
        return metadata.findIndex(index).map(IndexMetadata::getNumberOfReplicas).orElse(0);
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
