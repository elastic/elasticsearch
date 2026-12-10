/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Estimates how much heap each node is using from the shards currently placed on it,
 * plus a fixed overhead that stays on the node when those shards move.
 */
public final class NodeHeapUsageCalculator {

    private NodeHeapUsageCalculator() {}

    /**
     * Derives each node's heap estimate from the routing table on {@code clusterState}.
     *
     * @see #calculateForRoutingNodes(RoutingNodes, long, ShardHeapUsageEstimates)
     */
    public static RoutingNodeHeapCalculation calculateForRoutingNodes(
        ClusterState clusterState,
        long nonShardHeapUsage,
        ShardHeapUsageEstimates shardHeapUsageEstimates
    ) {
        return calculateForRoutingNodes(clusterState.getRoutingNodes(), nonShardHeapUsage, shardHeapUsageEstimates);
    }

    /**
     * Derives each node's heap estimate from the routing table.
     * <p>
     * A node's heap usage is the sum of the heap used by the shards the routing table currently places on that node, plus a fixed
     * per-node overhead that stays put when shards move.
     * <p>
     * For every indexing and search node, the active shards on that node are summed. Index overhead is counted once per index on the node,
     * because every shard of an index shares the same mapping infrastructure.
     * {@code nonShardHeapUsage} is the overhead that does not follow shard moves, and it is added only on indexing nodes.
     * <p>
     * Indexing node heap totals all use the largest postings sum found on any indexing node, so each of those nodes is charged at least as
     * much as the heaviest one. Search node postings are left out of that maximum since search nodes hold replicas of the same shards
     * and would otherwise raise every indexing node's total. Search nodes themselves publish hosted-shards heap only, with their total
     * and non-shard values intentionally left unmodelled as {@code 0}. Shards that are still initializing are skipped. Callers that
     * simulate a recovery completing, such as desired-balance computation, start the shard on {@code routingNodes} before reading the
     * result.
     *
     * @param routingNodes             routing table that says which shards sit on which nodes
     * @param nonShardHeapUsage        per-node overhead that does not move with shard placement, applicable to indexing nodes only
     * @param shardHeapUsageEstimates  shard and index heap for each shard, plus the default for a shard with no metrics yet
     * @return node estimates keyed by node id
     */
    public static RoutingNodeHeapCalculation calculateForRoutingNodes(
        RoutingNodes routingNodes,
        long nonShardHeapUsage,
        ShardHeapUsageEstimates shardHeapUsageEstimates
    ) {
        assert nonShardHeapUsage >= 0;
        final IndexHeapUsages indexHeapUsages = IndexHeapUsages.of(shardHeapUsageEstimates);
        final Map<String, NodeUsage> nodeUsages = Maps.newHashMapWithExpectedSize(routingNodes.size());
        for (RoutingNode routingNode : routingNodes) {
            final DiscoveryNode discoveryNode = routingNode.node();
            if (isIndexingNode(discoveryNode) || isSearchNode(discoveryNode)) {
                // the NodeState is discarded as soon as it has been summed, so only one node's index set is live at a time
                nodeUsages.put(
                    discoveryNode.getId(),
                    new NodeUsage(
                        discoveryNode,
                        nodeStateForActiveShards(routingNode, shardHeapUsageEstimates, indexHeapUsages).components()
                    )
                );
            }
        }
        return calculationFor(nodeUsages, nonShardHeapUsage);
    }

    /** The state of one node, from the active shards the routing table places on it. */
    private static NodeState nodeStateForActiveShards(
        RoutingNode routingNode,
        ShardHeapUsageEstimates shardHeapUsageEstimates,
        IndexHeapUsages indexHeapUsages
    ) {
        final NodeState nodeState = new NodeState();
        for (var shardRouting : routingNode) {
            // Only active shards contribute. A relocating shard is still active on its source until the caller starts it on the target.
            if (shardRouting.active()) {
                nodeState.add(
                    shardRouting.shardId(),
                    shardHeapUsageEstimates.getOrDefault(shardRouting.shardId()),
                    indexHeapUsages.get(shardRouting.shardId().getIndex())
                );
            }
        }
        return nodeState;
    }

    /** Turns each node's summed heap into estimates, applying the cluster-wide maximum indexing node postings to the totals. */
    private static RoutingNodeHeapCalculation calculationFor(Map<String, NodeUsage> nodeUsages, long nonShardHeapUsage) {
        long maxIndexingNodePostingsHeapUsage = 0L;
        for (NodeUsage nodeUsage : nodeUsages.values()) {
            if (isIndexingNode(nodeUsage.discoveryNode)) {
                maxIndexingNodePostingsHeapUsage = Math.max(maxIndexingNodePostingsHeapUsage, nodeUsage.components.postingsHeapUsage);
            }
        }
        final Map<String, NodeHeapEstimates> nodeHeapEstimates = Maps.newHashMapWithExpectedSize(nodeUsages.size());
        for (var entry : nodeUsages.entrySet()) {
            final NodeUsage nodeUsage = entry.getValue();
            nodeHeapEstimates.put(
                entry.getKey(),
                nodeHeapEstimate(nodeUsage.discoveryNode, nodeUsage.components, nonShardHeapUsage, maxIndexingNodePostingsHeapUsage)
            );
        }
        return new RoutingNodeHeapCalculation(Collections.unmodifiableMap(nodeHeapEstimates), maxIndexingNodePostingsHeapUsage);
    }

    /**
     * Calculates heap usage for one indexing node
     * <p>
     * Used by local callers, such as the recovery gate, whose source of truth is the shard metrics collected on the node. Every shard in
     * that snapshot is included, regardless of routing state, and the total uses this node's own postings because there is no cluster-wide
     * maximum for a one-node calculation.
     */
    public static NodeHeapEstimates calculateForShardEstimates(long nonShardHeapUsage, ShardHeapUsageEstimates shardHeapUsageEstimates) {
        assert nonShardHeapUsage >= 0;
        final IndexHeapUsages indexHeapUsages = IndexHeapUsages.of(shardHeapUsageEstimates);
        final NodeState nodeState = new NodeState();
        shardHeapUsageEstimates.perShard()
            .keySet()
            .forEach(
                shardId -> nodeState.add(shardId, shardHeapUsageEstimates.getOrDefault(shardId), indexHeapUsages.get(shardId.getIndex()))
            );
        final NodeHeapUsageComponents nodeHeapUsageComponents = nodeState.components();
        final long hostedShardsHeapUsage = Math.addExact(
            nodeHeapUsageComponents.shardAndIndexHeapUsage,
            nodeHeapUsageComponents.postingsHeapUsage
        );
        return new NodeHeapEstimates(Math.addExact(nonShardHeapUsage, hostedShardsHeapUsage), hostedShardsHeapUsage, nonShardHeapUsage);
    }

    private static boolean isIndexingNode(DiscoveryNode discoveryNode) {
        return discoveryNode.getRoles().contains(DiscoveryNodeRole.INDEX_ROLE);
    }

    private static boolean isSearchNode(DiscoveryNode discoveryNode) {
        return discoveryNode.getRoles().contains(DiscoveryNodeRole.SEARCH_ROLE);
    }

    /**
     * Produces a {@link NodeHeapEstimates} object for a given node.
     * If this is an indexing node, shard and index heap, non-shard heap, and {@code postingsHeapUsageForTotal} are included.
     * If this is a search node, only shard heap is returned
     */
    private static NodeHeapEstimates nodeHeapEstimate(
        DiscoveryNode discoveryNode,
        NodeHeapUsageComponents nodeHeapUsageComponents,
        long nonShardHeapUsage,
        long postingsHeapUsageForTotal
    ) {
        final boolean indexingNode = isIndexingNode(discoveryNode);
        final long hostedShardsHeapUsage = Math.addExact(
            nodeHeapUsageComponents.shardAndIndexHeapUsage,
            nodeHeapUsageComponents.postingsHeapUsage
        );
        if (indexingNode == false) {
            return new NodeHeapEstimates(0L, hostedShardsHeapUsage, 0L);
        }
        final long totalHeapUsage = Math.addExact(
            Math.addExact(nonShardHeapUsage, nodeHeapUsageComponents.shardAndIndexHeapUsage),
            postingsHeapUsageForTotal
        );
        return new NodeHeapEstimates(totalHeapUsage, hostedShardsHeapUsage, nonShardHeapUsage);
    }

    private record NodeHeapUsageComponents(long shardAndIndexHeapUsage, long postingsHeapUsage) {}

    private record NodeUsage(DiscoveryNode discoveryNode, NodeHeapUsageComponents components) {}

    /**
     * Estimated node heap usages, plus the max index-node postings heap included in those nodes' totals.
     */
    public record RoutingNodeHeapCalculation(Map<String, NodeHeapEstimates> nodeHeapEstimates, long maxPostingsHeapUsage) {
        public RoutingNodeHeapCalculation {
            assert maxPostingsHeapUsage >= 0;
        }
    }

    /**
     * The result of {@link #calculateForRoutingNodes(RoutingNodes, long, ShardHeapUsageEstimates)}, kept up to date as active shards are
     * added to and removed from nodes instead of being recomputed from every shard each time it is read.
     * <p>
     * It is seeded from the routing table once. After that the caller reports each change to the set of active shards on a node, and
     * reading the result costs a pass over the nodes rather than over the shards. The result is the same as recomputing from the routing
     * table, provided every change is reported.
     */
    static final class IncrementalRoutingNodeHeapCalculation implements RoutingDerivedMetric {

        private final ShardHeapUsageEstimates shardHeapUsageEstimates;
        private final IndexHeapUsages indexHeapUsages;
        private final long nonShardHeapUsage;
        private final Map<String, DiscoveryNode> discoveryNodes = new HashMap<>();
        private final Map<String, NodeState> nodes = new HashMap<>();
        private RoutingNodeHeapCalculation calculation;

        IncrementalRoutingNodeHeapCalculation(
            RoutingNodes routingNodes,
            long nonShardHeapUsage,
            ShardHeapUsageEstimates shardHeapUsageEstimates
        ) {
            assert nonShardHeapUsage >= 0;
            this.shardHeapUsageEstimates = shardHeapUsageEstimates;
            this.indexHeapUsages = IndexHeapUsages.of(shardHeapUsageEstimates);
            this.nonShardHeapUsage = nonShardHeapUsage;
            for (RoutingNode routingNode : routingNodes) {
                final DiscoveryNode discoveryNode = routingNode.node();
                if (isIndexingNode(discoveryNode) == false && isSearchNode(discoveryNode) == false) {
                    continue;
                }
                discoveryNodes.put(discoveryNode.getId(), discoveryNode);
                nodes.put(discoveryNode.getId(), nodeStateForActiveShards(routingNode, shardHeapUsageEstimates, indexHeapUsages));
            }
        }

        @Override
        public void onShardStarted(ShardRouting initializingShard) {
            if (initializingShard.relocatingNodeId() != null) {
                shardDeactivated(initializingShard.relocatingNodeId(), initializingShard.shardId());
            }
            shardActivated(initializingShard.currentNodeId(), initializingShard.shardId());
        }

        /** A shard became active on the node. Nodes that are neither indexing nor search nodes are ignored. */
        void shardActivated(String nodeId, ShardId shardId) {
            final NodeState nodeState = nodes.get(nodeId);
            if (nodeState != null) {
                nodeState.add(shardId, shardHeapUsageEstimates.getOrDefault(shardId), indexHeapUsages.get(shardId.getIndex()));
                calculation = null;
            }
        }

        /** An active shard left the node. Nodes that are neither indexing nor search nodes are ignored. */
        void shardDeactivated(String nodeId, ShardId shardId) {
            final NodeState nodeState = nodes.get(nodeId);
            if (nodeState != null) {
                nodeState.remove(shardId, shardHeapUsageEstimates.getOrDefault(shardId));
                calculation = null;
            }
        }

        RoutingNodeHeapCalculation calculation() {
            if (calculation == null) {
                final Map<String, NodeUsage> nodeUsages = Maps.newHashMapWithExpectedSize(nodes.size());
                nodes.forEach(
                    (nodeId, nodeState) -> nodeUsages.put(nodeId, new NodeUsage(discoveryNodes.get(nodeId), nodeState.components()))
                );
                calculation = calculationFor(nodeUsages, nonShardHeapUsage);
            }
            return calculation;
        }
    }

    /**
     * The heap each index contributes to a node hosting it. Mapping updates can reach shards at different times, so use the largest
     * reported estimate to avoid underestimating the index overhead when a shard's metrics are missing or stale. An index with no
     * reported shard metrics uses the default index overhead.
     */
    record IndexHeapUsages(Map<Index, Long> perIndex, long defaultIndexHeapUsage) {

        static IndexHeapUsages of(ShardHeapUsageEstimates shardHeapUsageEstimates) {
            return of(shardHeapUsageEstimates.perShard(), shardHeapUsageEstimates.defaultForShardsWithoutMetrics());
        }

        static IndexHeapUsages of(Map<ShardId, ShardAndIndexHeapUsage> perShard, ShardAndIndexHeapUsage defaultForShardsWithoutMetrics) {
            final Map<Index, Long> perIndex = new HashMap<>();
            perShard.forEach((shardId, usage) -> perIndex.merge(shardId.getIndex(), usage.indexHeapUsageBytes(), Math::max));
            return new IndexHeapUsages(perIndex, defaultForShardsWithoutMetrics.indexHeapUsageBytes());
        }

        long get(Index index) {
            return perIndex.getOrDefault(index, defaultIndexHeapUsage);
        }
    }

    /** The heap contributed by an index to a node, and how many of its active shards are keeping it there. */
    private static final class IndexOnNode {
        private final long indexHeapUsage;
        private int activeShards;

        private IndexOnNode(long indexHeapUsage) {
            this.indexHeapUsage = indexHeapUsage;
        }
    }

    private static final class NodeState {
        private final Map<Index, IndexOnNode> indices = new HashMap<>();
        private long shardHeapUsageExcludingPostings;
        private long indexHeapUsage;
        private long postingsHeapUsage;

        private void add(ShardId shardId, ShardAndIndexHeapUsage usage, long indexHeapUsageForIndex) {
            shardHeapUsageExcludingPostings = Math.addExact(shardHeapUsageExcludingPostings, usage.shardHeapUsageBytesExcludingPostings());
            postingsHeapUsage = Math.addExact(postingsHeapUsage, usage.postingsHeapUsageBytes());
            final IndexOnNode indexOnNode = indices.computeIfAbsent(shardId.getIndex(), ignored -> {
                indexHeapUsage = Math.addExact(indexHeapUsage, indexHeapUsageForIndex);
                return new IndexOnNode(indexHeapUsageForIndex);
            });
            indexOnNode.activeShards++;
        }

        private void remove(ShardId shardId, ShardAndIndexHeapUsage usage) {
            final IndexOnNode indexOnNode = indices.get(shardId.getIndex());
            if (indexOnNode == null) {
                assert false : "no active shard of " + shardId.getIndex() + " on the node";
                // the shard was never added, so there is nothing to subtract
                return;
            }
            shardHeapUsageExcludingPostings = Math.subtractExact(
                shardHeapUsageExcludingPostings,
                usage.shardHeapUsageBytesExcludingPostings()
            );
            postingsHeapUsage = Math.subtractExact(postingsHeapUsage, usage.postingsHeapUsageBytes());
            if (--indexOnNode.activeShards == 0) {
                indices.remove(shardId.getIndex());
                indexHeapUsage = Math.subtractExact(indexHeapUsage, indexOnNode.indexHeapUsage);
            }
        }

        private NodeHeapUsageComponents components() {
            return new NodeHeapUsageComponents(Math.addExact(shardHeapUsageExcludingPostings, indexHeapUsage), postingsHeapUsage);
        }
    }
}
