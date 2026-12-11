/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.ShardMovementWriteLoadSimulator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.common.util.LayeredMap;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.cluster.ClusterInfo.shardIdentifierFromRouting;
import static org.elasticsearch.cluster.routing.ExpectedShardSizeEstimator.getExpectedShardSize;
import static org.elasticsearch.cluster.routing.ExpectedShardSizeEstimator.shouldReserveSpaceForInitializingShard;
import static org.elasticsearch.cluster.routing.ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE;
import static org.elasticsearch.cluster.routing.UnassignedInfo.Reason.REINITIALIZED;

public class ClusterInfoSimulator {

    private static final Logger logger = LogManager.getLogger(ClusterInfoSimulator.class);

    private final RoutingAllocation allocation;

    private final Map<String, DiskUsage> leastAvailableSpaceUsage;
    private final Map<String, DiskUsage> mostAvailableSpaceUsage;
    /** Immutable, with each version sharing its entries with the last, so reading the cluster info does not copy the sizes. */
    private LayeredMap<String, Long> shardSizes;
    private final Map<String, NodeHeapMetrics> initialNodeHeapMetrics;
    private final Map<ShardId, ShardAndIndexHeapUsage> estimatedShardHeapUsages;
    private final ShardAndIndexHeapUsage defaultShardHeapUsageForShardsWithoutMetrics;
    private final List<RoutingDerivedMetric> derivedMetrics;
    @Nullable
    private final NodeHeapUsageCalculator.IncrementalRoutingNodeHeapCalculation nodeHeapCalculation;
    private final ShardMovementWriteLoadSimulator shardMovementWriteLoadSimulator;
    private final ShardMoveNodeCacheCommitmentSimulator shardMoveNodeCacheCommitmentSimulator;

    public ClusterInfoSimulator(RoutingAllocation allocation) {
        this.allocation = allocation;
        this.leastAvailableSpaceUsage = getAdjustedDiskSpace(allocation, allocation.clusterInfo().getNodeLeastAvailableDiskUsages());
        this.mostAvailableSpaceUsage = getAdjustedDiskSpace(allocation, allocation.clusterInfo().getNodeMostAvailableDiskUsages());
        this.shardSizes = LayeredMap.of(allocation.clusterInfo().shardSizes);
        this.initialNodeHeapMetrics = allocation.clusterInfo().getNodeHeapMetrics();
        this.estimatedShardHeapUsages = allocation.clusterInfo().getEstimatedShardHeapUsages();
        this.defaultShardHeapUsageForShardsWithoutMetrics = allocation.clusterInfo().getDefaultShardHeapUsageForShardsWithoutMetrics();
        // routing-derived metrics are seeded from allocation.routingNodes() here, before any shard start is simulated.
        this.nodeHeapCalculation = initialNodeHeapMetrics.isEmpty()
            ? null
            : new NodeHeapUsageCalculator.IncrementalRoutingNodeHeapCalculation(
                allocation.routingNodes(),
                nonShardHeapUsage(),
                new ShardHeapUsageEstimates(estimatedShardHeapUsages, defaultShardHeapUsageForShardsWithoutMetrics)
            );
        this.derivedMetrics = nodeHeapCalculation == null ? List.of() : List.of(nodeHeapCalculation);
        this.shardMovementWriteLoadSimulator = new ShardMovementWriteLoadSimulator(allocation);
        this.shardMoveNodeCacheCommitmentSimulator = new ShardMoveNodeCacheCommitmentSimulator(allocation.clusterInfo());
    }

    /**
     * Cluster info contains a reserved space that is necessary to finish initializing shards (that are currently in progress).
     * for all initializing shards sum(expected size) = reserved space + already used space
     * This deducts already used space from disk usage as when shard start is simulated it is going to add entire expected shard size.
     */
    private static Map<String, DiskUsage> getAdjustedDiskSpace(RoutingAllocation allocation, Map<String, DiskUsage> diskUsage) {
        var diskUsageCopy = new HashMap<>(diskUsage);
        for (var entry : diskUsageCopy.entrySet()) {
            var nodeId = entry.getKey();
            var usage = entry.getValue();

            var reserved = allocation.clusterInfo().getReservedSpace(nodeId, usage.path());
            if (reserved.total() == 0) {
                continue;
            }
            var node = allocation.routingNodes().node(nodeId);
            if (node == null) {
                continue;
            }

            long adjustment = 0;
            for (ShardId shardId : reserved.shardIds()) {
                var shard = node.getByShardId(shardId);
                if (shard != null) {
                    var expectedSize = getExpectedShardSize(shard, 0, allocation);
                    adjustment += expectedSize;
                }
            }
            adjustment -= reserved.total();

            entry.setValue(updateWithFreeBytes(usage, adjustment));
        }
        return diskUsageCopy;
    }

    /**
     * This method updates disk usage to reflect shard relocations and new replica initialization.
     * In case of a single data path both mostAvailableSpaceUsage and leastAvailableSpaceUsage are update to reflect the change.
     * In case of multiple data path only mostAvailableSpaceUsage as it is used in calculation in
     * {@link org.elasticsearch.cluster.routing.allocation.decider.DiskThresholdDecider} for allocating new shards.
     * This assumes the worst case (all shards are placed on a single most used disk) and prevents node overflow.
     * Balance is later recalculated with a refreshed cluster info containing actual shards placement.
     *
     * A relocating shard will have the current node ID set for the new node, and the relocating ID set for the previous node.
     * A new shard will have the current ID set for the new node, and relocating ID will be null.
     */
    public void simulateShardStarted(ShardRouting shard) {
        assert shard.initializing() : "expected an initializing shard, but got: " + shard;
        simulateShardStartedDeltas(shard);
        for (RoutingDerivedMetric derivedMetric : derivedMetrics) {
            derivedMetric.onShardStarted(shard);
        }
    }

    /**
     * Simulates a shard start for the metrics that can only be moved by deltas. The {@link RoutingDerivedMetric}s are not updated, so
     * this is for shard starts that the routing table already reflected when this simulator was created.
     */
    void simulateShardStartedDeltas(ShardRouting shard) {
        var project = allocation.metadata().projectFor(shard.index());
        var size = getExpectedShardSize(
            shard,
            shard.getExpectedShardSize(),
            (shardId, primary) -> shardSizes.get(shardIdentifierFromRouting(shardId, primary)),
            allocation.snapshotShardSizeInfo(),
            project,
            allocation.routingTable(project.id())
        );
        if (size != UNAVAILABLE_EXPECTED_SHARD_SIZE) {
            if (shard.relocatingNodeId() != null) {
                // relocation
                modifyDiskUsage(shard.relocatingNodeId(), size);
                modifyDiskUsage(shard.currentNodeId(), -size);
            } else {
                // new shard
                if (shouldReserveSpaceForInitializingShard(shard, allocation.metadata())) {
                    modifyDiskUsage(shard.currentNodeId(), -size);
                }
                shardSizes = shardSizes.with(
                    shardIdentifierFromRouting(shard),
                    project.getIndexSafe(shard.index()).ignoreDiskWatermarks() ? 0 : size
                );
            }
        }

        shardMoveNodeCacheCommitmentSimulator.simulateShardStarted(shard);
        shardMovementWriteLoadSimulator.simulateShardStarted(shard);
    }

    /**
     * Node heap for the shards the routing table placed on each node when this simulator was created, updated as shard starts are
     * simulated.
     */
    private Map<String, NodeHeapMetrics> computeNodeHeapMetrics() {
        if (nodeHeapCalculation == null) {
            return initialNodeHeapMetrics;
        }
        assert nodeHeapCalculation.calculation()
            .equals(
                NodeHeapUsageCalculator.calculateForRoutingNodes(
                    allocation.routingNodes(),
                    nonShardHeapUsage(),
                    new ShardHeapUsageEstimates(estimatedShardHeapUsages, defaultShardHeapUsageForShardsWithoutMetrics)
                )
            ) : "incremental node heap calculation has drifted from the routing table, a shard start was not reported to the simulator";
        final Map<String, NodeHeapEstimates> calculated = nodeHeapCalculation.calculation().nodeHeapEstimates();
        final Map<String, NodeHeapMetrics> updatedMetrics = Maps.newHashMapWithExpectedSize(initialNodeHeapMetrics.size());
        for (var entry : initialNodeHeapMetrics.entrySet()) {
            final NodeHeapEstimates recalculated = calculated.get(entry.getKey());
            if (recalculated == null) {
                updatedMetrics.put(entry.getKey(), entry.getValue());
            } else {
                final NodeHeapMetrics initial = entry.getValue();
                updatedMetrics.put(entry.getKey(), new NodeHeapMetrics(initial.nodeId(), initial.totalBytes(), recalculated));
            }
        }
        return Collections.unmodifiableMap(updatedMetrics);
    }

    /**
     * Returns the nonShardHeapUsage (a fixed overhead that does not move with shard placements). This value is 0 on all search nodes,
     * and the same on any indexing node.
     */
    private long nonShardHeapUsage() {
        long nonShardHeapUsage = 0L;
        for (NodeHeapMetrics metrics : initialNodeHeapMetrics.values()) {
            final var routingNode = allocation.routingNodes().node(metrics.nodeId());
            if (routingNode == null || routingNode.node() == null) {
                continue;
            }
            if (routingNode.node().getRoles().contains(DiscoveryNodeRole.INDEX_ROLE)) {
                nonShardHeapUsage = metrics.nodeHeapEstimates().nonShardHeapUsage();
                break;
            }
        }

        // Assertions only run in tests
        assert indexingNodesHaveIdenticalNonShardHeapUsage(nonShardHeapUsage);
        assert searchNodesHaveZeroNonShardHeapUsage();

        return nonShardHeapUsage;
    }

    /**
     * {@link #nonShardHeapUsage()} assumes every indexing node reports the same {@code nonShardHeapUsage},
     * and takes the first indexing node's value, so if that stops being true we need to decide which value to use.
     */
    private boolean indexingNodesHaveIdenticalNonShardHeapUsage(long nonShardHeapUsage) {
        for (NodeHeapMetrics metrics : initialNodeHeapMetrics.values()) {
            final var routingNode = allocation.routingNodes().node(metrics.nodeId());
            if (routingNode == null || routingNode.node() == null) {
                continue;
            }
            if (routingNode.node().getRoles().contains(DiscoveryNodeRole.INDEX_ROLE) == false) {
                continue;
            }
            final long nodeNonShardHeapUsage = metrics.nodeHeapEstimates().nonShardHeapUsage();
            assert nodeNonShardHeapUsage == nonShardHeapUsage
                : "indexing node ["
                    + metrics.nodeId()
                    + "] has nonShardHeapUsage ["
                    + nodeNonShardHeapUsage
                    + "] but another indexing node has ["
                    + nonShardHeapUsage
                    + "]";
        }
        return true;
    }

    /**
     * Search nodes should all return zero heap usage
     */
    private boolean searchNodesHaveZeroNonShardHeapUsage() {
        for (NodeHeapMetrics metrics : initialNodeHeapMetrics.values()) {
            final var routingNode = allocation.routingNodes().node(metrics.nodeId());
            if (routingNode == null || routingNode.node() == null) {
                continue;
            }
            if (routingNode.node().getRoles().contains(DiscoveryNodeRole.SEARCH_ROLE) == false) {
                continue;
            }
            final long nodeNonShardHeapUsage = metrics.nodeHeapEstimates().nonShardHeapUsage();
            assert nodeNonShardHeapUsage == 0L
                : "search node [" + metrics.nodeId() + "] has nonShardHeapUsage [" + nodeNonShardHeapUsage + "]";
        }
        return true;
    }

    /**
     * This method simulates starting an already started shard with an optional {@code sourceNodeId} in case of a relocation.
     * @param startedShard The shard to simulate. Must be started already.
     * @param sourceNodeId The source node ID if the shard started as a result of relocation. {@code null} otherwise.
     */
    public void simulateAlreadyStartedShard(ShardRouting startedShard, @Nullable String sourceNodeId) {
        assert startedShard.started() || startedShard.relocating() : "expected an already started shard, but got: " + startedShard;
        if (logger.isDebugEnabled()) {
            logger.debug(
                "simulated started shard {} on node [{}] as a {}",
                startedShard.shardId(),
                startedShard.currentNodeId(),
                sourceNodeId != null ? "relocating shard from node [" + sourceNodeId + "]" : "new shard"
            );
        }
        final long expectedShardSize = startedShard.getExpectedShardSize();
        // Use the unknown recovery priority here: it does not make any difference to the calculation, and this routing will not be added to
        // the cluster state:
        RecoveryPriority recoveryPriority = RecoveryPriority.UNKNOWN;
        if (sourceNodeId != null) {
            final var relocatingShard = startedShard.moveToUnassigned(new UnassignedInfo(REINITIALIZED, "simulation"), recoveryPriority)
                .initialize(sourceNodeId, null, expectedShardSize)
                .moveToStarted(expectedShardSize)
                .relocate(startedShard.currentNodeId(), expectedShardSize, recoveryPriority)
                .getTargetRelocatingShard();
            // the shard is already active in the routing table, so the routing-derived metrics already account for it
            simulateShardStartedDeltas(relocatingShard);
        } else {
            final var initializingShard = startedShard.moveToUnassigned(new UnassignedInfo(REINITIALIZED, "simulation"), recoveryPriority)
                .initialize(startedShard.currentNodeId(), null, expectedShardSize);
            simulateShardStartedDeltas(initializingShard);
        }
    }

    private void modifyDiskUsage(String nodeId, long freeDelta) {
        if (freeDelta == 0) {
            return;
        }
        var diskUsage = mostAvailableSpaceUsage.get(nodeId);
        if (diskUsage == null) {
            return;
        }
        var path = diskUsage.path();
        updateDiskUsage(leastAvailableSpaceUsage, nodeId, path, freeDelta);
        updateDiskUsage(mostAvailableSpaceUsage, nodeId, path, freeDelta);
    }

    private void updateDiskUsage(Map<String, DiskUsage> availableSpaceUsage, String nodeId, String path, long freeDelta) {
        var usage = availableSpaceUsage.get(nodeId);
        if (usage != null && Objects.equals(usage.path(), path)) {
            // ensure new value is within bounds
            availableSpaceUsage.put(nodeId, updateWithFreeBytes(usage, freeDelta));
        }
    }

    private static DiskUsage updateWithFreeBytes(DiskUsage usage, long delta) {
        // free bytes might go out of range in case when multiple data path are used
        // we might not know exact disk used to allocate a shard and conservatively update
        // most used disk on a target node and least used disk on a source node
        var freeBytes = withinRange(0, usage.totalBytes(), usage.freeBytes() + delta);
        return usage.copyWithFreeBytes(freeBytes);
    }

    private static long withinRange(long min, long max, long value) {
        return Math.max(min, Math.min(max, value));
    }

    public ClusterInfo getClusterInfo() {
        return allocation.clusterInfo()
            .toBuilder()
            .leastAvailableSpaceUsage(leastAvailableSpaceUsage)
            .mostAvailableSpaceUsage(mostAvailableSpaceUsage)
            .shardSizes(shardSizes)
            // reserved space is already deducted from the simulated disk usage, see getAdjustedDiskSpace
            .reservedSpace(Map.of())
            .nodeHeapMetrics(computeNodeHeapMetrics())
            .nodeUsageStatsForThreadPools(shardMovementWriteLoadSimulator.simulatedNodeUsageStatsForThreadPools())
            .shardCacheRequirements(shardMoveNodeCacheCommitmentSimulator.getShardCacheRequirements())
            .nodeCacheSizeAndCommitments(shardMoveNodeCacheCommitmentSimulator.getSimulatedNodeCacheSizeAndCommitments())
            .build();
    }

}
