/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.HdrHistogram.DoubleHistogram;
import org.HdrHistogram.IntCountsHistogram;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.NodeSearchLoadCalculator;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.telemetry.metric.DoubleAsyncMeasurement;
import org.elasticsearch.telemetry.metric.DoubleWithAttributes;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Publishes each search node's reported CPU and thread budget, and how large a share of that
 * capacity each search copy on the node is using.
 * <p>
 * A search node with either no search copies or that has not reported its capacity is left out.
 */
public class SearchLoadUtilizationMetrics {

    private static final Logger logger = LogManager.getLogger(SearchLoadUtilizationMetrics.class);

    public static final String CPU_UTILIZATION_METRIC_NAME = "es.allocator.search_load.utilization.cpu.current";
    public static final String THREAD_UTILIZATION_METRIC_NAME = "es.allocator.search_load.utilization.threads.current";
    public static final String COPY_SHARE_DISTRIBUTION_METRIC_NAME = "es.allocator.search_load.copy_share.distribution.p%s.current";

    /**
     * A share this small is noise in the histogram, so it is recorded as zero.
     */
    private static final double NEGLIGIBLE_SHARE = 0.01;

    private final ClusterService clusterService;
    private final DoubleHistogram copyShareHistogram;
    private final int[] trackedPercentiles;
    private final AtomicReference<ClusterInfo> latestClusterInfo = new AtomicReference<>();
    private final AtomicReference<List<DoubleWithAttributes>> pendingCpuUtilization = new AtomicReference<>();
    private final AtomicReference<List<DoubleWithAttributes>> pendingThreadUtilization = new AtomicReference<>();
    private final AtomicReferenceArray<List<DoubleWithAttributes>> pendingCopyShareDistribution;

    public SearchLoadUtilizationMetrics(MeterRegistry meterRegistry, ClusterService clusterService) {
        this.clusterService = clusterService;
        this.trackedPercentiles = new int[] { 50, 90, 95, 99, 100 };
        // 2 significant digits means error < 1% of any value in the range
        this.copyShareHistogram = new DoubleHistogram(2, IntCountsHistogram.class);
        this.pendingCopyShareDistribution = new AtomicReferenceArray<>(trackedPercentiles.length);
        for (int i = 0; i < trackedPercentiles.length; i++) {
            final int percentileIndex = i;
            meterRegistry.registerDoubleAsyncGauge(
                Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, trackedPercentiles[i]),
                "The "
                    + trackedPercentiles[i]
                    + "th percentile of how large a share of this search node's reported capacity each search copy is using."
                    + " The share is the larger of that copy's CPU use and its thread use.",
                "1",
                measurement -> recordCopyShare(percentileIndex, measurement)
            );
        }
        meterRegistry.registerDoubleAsyncGauge(
            CPU_UTILIZATION_METRIC_NAME,
            "How much of this search node's reported CPU is in use by the search copies placed on it.",
            "1",
            this::recordCpuUtilization
        );
        meterRegistry.registerDoubleAsyncGauge(
            THREAD_UTILIZATION_METRIC_NAME,
            "How much of this search node's reported thread budget is in use by the search copies placed on it.",
            "1",
            this::recordThreadUtilization
        );
    }

    /**
     * Keeps the latest update once the node has started. An update that arrives before then is ignored.
     */
    public void onNewInfo(ClusterInfo clusterInfo) {
        if (clusterService.lifecycleState() != Lifecycle.State.STARTED) {
            return;
        }
        latestClusterInfo.set(clusterInfo);
    }

    /**
     * Gives every gauge the latest update once none of them still holds the previous one.
     */
    private void assignReading() {
        if (pendingCpuUtilization.get() != null || pendingThreadUtilization.get() != null) {
            return;
        }
        for (int i = 0; i < trackedPercentiles.length; i++) {
            if (pendingCopyShareDistribution.get(i) != null) {
                return;
            }
        }
        final ClusterInfo clusterInfo = latestClusterInfo.getAndSet(null);
        if (clusterInfo == null) {
            return;
        }

        final RoutingAllocation allocation = new ImmutableRoutingAllocation(
            AllocationDeciders.EMPTY,
            clusterService.state(),
            clusterInfo,
            SnapshotShardSizeInfo.EMPTY,
            0L,
            false
        );
        final Map<String, NodeSearchLoadCalculator.NodeLoad> nodeLoads = new NodeSearchLoadCalculator(
            allocation.routingNodes(),
            allocation.clusterInfo().getNodeSearchCapacities(),
            allocation.searchCopyDemandResolver()
        ).calculate();
        final List<DoubleWithAttributes> cpuUtilization = new ArrayList<>();
        final List<DoubleWithAttributes> threadUtilization = new ArrayList<>();
        @SuppressWarnings("unchecked")
        final List<DoubleWithAttributes>[] copyShare = (List<DoubleWithAttributes>[]) new List<?>[trackedPercentiles.length];
        for (int i = 0; i < trackedPercentiles.length; i++) {
            copyShare[i] = new ArrayList<>();
        }

        for (Map.Entry<String, NodeSearchLoadCalculator.NodeLoad> entry : nodeLoads.entrySet()) {
            final NodeSearchLoadCalculator.NodeLoad load = entry.getValue();
            // No capacity was reported, so this node has no utilization to compare with its copies.
            if (load.utilCpu() == null) {
                continue;
            }
            final RoutingNode routingNode = allocation.routingNodes().node(entry.getKey());
            if (routingNode == null || routingNode.node() == null) {
                continue;
            }
            recordNode(allocation, routingNode, load, cpuUtilization, threadUtilization, copyShare);
        }
        pendingCpuUtilization.set(cpuUtilization);
        pendingThreadUtilization.set(threadUtilization);
        for (int i = 0; i < trackedPercentiles.length; i++) {
            pendingCopyShareDistribution.set(i, copyShare[i]);
        }
    }

    private void recordNode(
        RoutingAllocation allocation,
        RoutingNode routingNode,
        NodeSearchLoadCalculator.NodeLoad load,
        List<DoubleWithAttributes> cpuUtilization,
        List<DoubleWithAttributes> threadUtilization,
        List<DoubleWithAttributes>[] copyShare
    ) {
        final DiscoveryNode node = routingNode.node();
        final NodeSearchCapacity capacity = allocation.clusterInfo().getNodeSearchCapacities().get(node.getId());
        if (capacity == null) {
            return;
        }
        copyShareHistogram.reset();
        try {
            for (ShardRouting shardRouting : routingNode) {
                if (shardRouting.active() && shardRouting.role() == ShardRouting.Role.SEARCH_ONLY) {
                    final SearchCopyDemand demand = chargedDemand(allocation, node.getId(), shardRouting.shardId());
                    // The allocation thresholds are not applied. This is the copy's share of the capacity the node reported.
                    final double share = Math.max(
                        demand.cpuDemand() / capacity.nodeCompute(),
                        demand.threadDemand() / capacity.threadBudget()
                    );
                    copyShareHistogram.recordValue(share < NEGLIGIBLE_SHARE ? 0.0 : share);
                }
            }
        } catch (ArrayIndexOutOfBoundsException e) {
            final String message = "Failed to record search copy shares for node " + node.getName() + " (" + e.getMessage() + ")";
            assert false : message;
            logger.error(message, e);
            return;
        }

        final Map<String, Object> attributes = Map.of("es_node_id", node.getId(), "es_node_name", node.getName());
        cpuUtilization.add(new DoubleWithAttributes(load.utilCpu(), attributes));
        threadUtilization.add(new DoubleWithAttributes(load.utilThreads(), attributes));
        for (int i = 0; i < trackedPercentiles.length; i++) {
            copyShare[i].add(new DoubleWithAttributes(copyShareHistogram.getValueAtPercentile(trackedPercentiles[i]), attributes));
        }
    }

    /** The demand this copy reported on this node, or an equal share of the shard when it has not reported one. */
    private static SearchCopyDemand chargedDemand(RoutingAllocation allocation, String nodeId, ShardId shardId) {
        final SearchCopyDemand measured = allocation.clusterInfo()
            .getSearchCopyDemands()
            .get(new ClusterInfo.NodeAndShard(nodeId, shardId));
        if (measured != null) {
            return measured;
        }
        return allocation.searchCopyDemandResolver().perReplicaDemand(shardId);
    }

    private void recordCpuUtilization(DoubleAsyncMeasurement measurement) {
        assignReading();
        record(pendingCpuUtilization.getAndSet(null), measurement);
    }

    private void recordThreadUtilization(DoubleAsyncMeasurement measurement) {
        assignReading();
        record(pendingThreadUtilization.getAndSet(null), measurement);
    }

    private void recordCopyShare(int percentileIndex, DoubleAsyncMeasurement measurement) {
        assignReading();
        record(pendingCopyShareDistribution.getAndSet(percentileIndex, null), measurement);
    }

    private static void record(List<DoubleWithAttributes> observations, DoubleAsyncMeasurement measurement) {
        if (observations == null) {
            return;
        }
        for (DoubleWithAttributes observation : observations) {
            measurement.record(observation.value(), observation.attributes());
        }
    }
}
