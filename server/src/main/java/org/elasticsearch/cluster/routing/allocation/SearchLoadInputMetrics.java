/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.metric.DoubleAsyncMeasurement;
import org.elasticsearch.telemetry.metric.LongAsyncMeasurement;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToDoubleFunction;
import java.util.function.ToIntFunction;

/**
 * Publishes which search nodes and copies have not reported demand or capacity, and how far each search node's demand sits from an
 * equal split.
 */
public class SearchLoadInputMetrics {

    public static final String NODES_MISSING_CAPACITY_METRIC_NAME =
        "es.allocator.search_load.input_coverage.nodes_missing_capacity.current";
    public static final String COPIES_WITH_MEASURED_DEMAND_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_with_measured_demand.current";
    public static final String COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_without_measured_demand.current";
    public static final String SHARDS_MISSING_DEMAND_METRIC_NAME = "es.allocator.search_load.input_coverage.shards_missing_demand.current";
    // The deflection metrics are twofold, one for the net sum (where positive and negative deflection of each search copy cancels out
    // for a node), and the absolute sum, an indication of how skewed the current allocation is based on search load
    public static final String ARS_DEFLECTION_CPU_NET_METRIC_NAME = "es.allocator.search_load.ars_deflection.cpu.net.current";
    public static final String ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME = "es.allocator.search_load.ars_deflection.cpu.absolute.current";
    public static final String ARS_DEFLECTION_THREADS_NET_METRIC_NAME = "es.allocator.search_load.ars_deflection.threads.net.current";
    public static final String ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME =
        "es.allocator.search_load.ars_deflection.threads.absolute.current";

    private final ClusterService clusterService;
    private final AtomicReference<ClusterInfo> latestClusterInfo = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingNodesMissingCapacity = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesWithMeasuredDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesWithoutMeasuredDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingShardsMissingDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCpuNetDeflection = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCpuAbsoluteDeflection = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingThreadsNetDeflection = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingThreadsAbsoluteDeflection = new AtomicReference<>();

    public SearchLoadInputMetrics(MeterRegistry meterRegistry, ClusterService clusterService) {
        this.clusterService = clusterService;
        meterRegistry.registerLongAsyncGauge(
            NODES_MISSING_CAPACITY_METRIC_NAME,
            "Search nodes that have not reported their capacity",
            "1",
            this::recordNodesMissingCapacity
        );
        meterRegistry.registerLongAsyncGauge(
            COPIES_WITH_MEASURED_DEMAND_METRIC_NAME,
            "Active search copies that have reported their own demand",
            "1",
            this::recordCopiesWithMeasuredDemand
        );
        meterRegistry.registerLongAsyncGauge(
            COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME,
            "Active search copies that have not reported their own demand. A copy whose shard has reported a total is charged an "
                + "equal share of that total. A copy whose shard has not reported a total is charged zero.",
            "1",
            this::recordCopiesWithoutMeasuredDemand
        );
        meterRegistry.registerLongAsyncGauge(
            SHARDS_MISSING_DEMAND_METRIC_NAME,
            "Shards that have a started search copy and have not reported any demand. These copies are charged zero.",
            "1",
            this::recordShardsMissingDemand
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_CPU_NET_METRIC_NAME,
            "The net difference in CPU this search node is handling than if each shard's search work were split evenly across its "
                + "replicas. That difference is divided by the even split of every active search copy on the node. "
                + "Positive means the node is handling more CPU than an even distribution.",
            "1",
            this::recordCpuNetDeflection
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME,
            "The absolute difference in CPU this search node is handling than if each shard's search work were split evenly across its "
                + "replicas. That difference is divided by the even split of every active search copy on the node. "
                + "A larger number means the copies are further from an even distribution.",
            "1",
            this::recordCpuAbsoluteDeflection
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_THREADS_NET_METRIC_NAME,
            "The net difference in threads this search node is using than if each shard's search work were split evenly "
                + "across its replicas. That difference is divided by the even split of every active search copy on the node. "
                + "Positive means the node is using more threads than an even distribution.",
            "1",
            this::recordThreadsNetDeflection
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME,
            "The absolute difference in threads this search node is using than if each shard's search work were split evenly "
                + "across its replicas. That difference is divided by the even split of every active search copy on the node. "
                + "A larger number means the copies are further from an even split.",
            "1",
            this::recordThreadsAbsoluteDeflection
        );
    }

    /**
     * Keeps the latest update once the node has started. An update that arrives before then is ignored, so a poll records nothing.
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
    private void assignCoverage() {
        if (pendingNodesMissingCapacity.get() != null
            || pendingCopiesWithMeasuredDemand.get() != null
            || pendingCopiesWithoutMeasuredDemand.get() != null
            || pendingShardsMissingDemand.get() != null
            || pendingCpuNetDeflection.get() != null
            || pendingCpuAbsoluteDeflection.get() != null
            || pendingThreadsNetDeflection.get() != null
            || pendingThreadsAbsoluteDeflection.get() != null) {
            return;
        }
        final ClusterInfo clusterInfo = latestClusterInfo.getAndSet(null);
        if (clusterInfo == null) {
            return;
        }
        final InputCoverage coverage = inputCoverage(clusterService.state(), clusterInfo);
        pendingNodesMissingCapacity.set(coverage);
        pendingCopiesWithMeasuredDemand.set(coverage);
        pendingCopiesWithoutMeasuredDemand.set(coverage);
        pendingShardsMissingDemand.set(coverage);
        pendingCpuNetDeflection.set(coverage);
        pendingCpuAbsoluteDeflection.set(coverage);
        pendingThreadsNetDeflection.set(coverage);
        pendingThreadsAbsoluteDeflection.set(coverage);
    }

    /**
     * Returns search load related metrics.
     * Counts:
     * <ol>
     *     <li>Search nodes that have not reported capacity</li>
     *     <li>Active search copies that have reported their own demand, and active search copies that have not</li>
     *     <li>Shards that have not reported any demand</li>
     *     <li>For each search node with at least one active search copy, how far its measured demand sits from an equal split, as a
     *     fraction of the share allocated to that node</li>
     * </ol>
     * A relocating search copy is counted on the node it is leaving.
     */
    static InputCoverage inputCoverage(ClusterState clusterState, ClusterInfo clusterInfo) {
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands = clusterInfo.getSearchCopyDemands();
        final Map<String, NodeSearchCapacity> nodeSearchCapacities = clusterInfo.getNodeSearchCapacities();
        final Map<ShardId, SearchCopyDemand> perShardDemands = clusterInfo.getPerShardDemands();
        final Metadata metadata = clusterState.metadata();
        int nodesMissingCapacity = 0;
        int copiesWithMeasuredDemand = 0;
        int copiesWithoutMeasuredDemand = 0;
        final Set<ShardId> shardsMissingDemand = new HashSet<>();
        final Map<String, ArsDeflectionSum> deflection = new HashMap<>();

        for (RoutingNode routingNode : clusterState.getRoutingNodes()) {
            if (isSearchNode(routingNode) == false) {
                continue;
            }
            if (nodeSearchCapacities.containsKey(routingNode.nodeId()) == false) {
                nodesMissingCapacity++;
            }
            ArsDeflectionSum nodeDeflection = null;
            for (ShardRouting shardRouting : routingNode) {
                if (shardRouting.active() == false || shardRouting.role() != ShardRouting.Role.SEARCH_ONLY) {
                    continue;
                }
                if (nodeDeflection == null) {
                    nodeDeflection = new ArsDeflectionSum();
                    deflection.put(routingNode.nodeId(), nodeDeflection);
                }
                final ShardId shardId = shardRouting.shardId();
                // A shard that has not reported demand is counted once, however many search copies it has.
                if (perShardDemands.containsKey(shardId) == false) {
                    shardsMissingDemand.add(shardId);
                }
                final SearchCopyDemand share = SearchCopyDemand.perReplicaDemand(metadata, perShardDemands, shardId);
                nodeDeflection.addAllocatedShare(share);
                final SearchCopyDemand measured = searchCopyDemands.get(new ClusterInfo.NodeAndShard(routingNode.nodeId(), shardId));
                if (measured == null) {
                    copiesWithoutMeasuredDemand++;
                    continue;
                }
                copiesWithMeasuredDemand++;
                nodeDeflection.addMeasuredGap(share, measured);
            }
        }

        final Map<String, ArsDeflection> arsDeflection = Maps.newHashMapWithExpectedSize(deflection.size());
        for (var entry : deflection.entrySet()) {
            arsDeflection.put(entry.getKey(), entry.getValue().toDeflection());
        }
        return new InputCoverage(
            nodesMissingCapacity,
            copiesWithMeasuredDemand,
            copiesWithoutMeasuredDemand,
            shardsMissingDemand.size(),
            arsDeflection
        );
    }

    private static boolean isSearchNode(RoutingNode routingNode) {
        final DiscoveryNode discoveryNode = routingNode.node();
        return discoveryNode != null && discoveryNode.getRoles().contains(DiscoveryNodeRole.SEARCH_ROLE);
    }

    /** How far the copies that have reported demand on one node currently sit from an equal split. */
    private static final class ArsDeflectionSum {
        private double netCpu;
        private double netThreads;
        private double absoluteCpu;
        private double absoluteThreads;
        private double allocatedCpu;
        private double allocatedThreads;

        private void addAllocatedShare(SearchCopyDemand share) {
            allocatedCpu += share.cpuDemand();
            allocatedThreads += share.threadDemand();
        }

        private void addMeasuredGap(SearchCopyDemand share, SearchCopyDemand measured) {
            final double cpuGap = measured.cpuDemand() - share.cpuDemand();
            final double threadGap = measured.threadDemand() - share.threadDemand();
            netCpu += cpuGap;
            netThreads += threadGap;
            absoluteCpu += Math.abs(cpuGap);
            absoluteThreads += Math.abs(threadGap);
        }

        private ArsDeflection toDeflection() {
            return new ArsDeflection(
                fraction(netCpu, allocatedCpu),
                fraction(netThreads, allocatedThreads),
                fraction(absoluteCpu, allocatedCpu),
                fraction(absoluteThreads, allocatedThreads)
            );
        }

        /** A node whose allocated share is zero publishes zero for both the net and the absolute. */
        private static double fraction(double numerator, double allocatedShare) {
            return allocatedShare == 0d ? 0d : numerator / allocatedShare;
        }
    }

    // visible for testing
    final void recordNodesMissingCapacity(LongAsyncMeasurement measurement) {
        recordCount(pendingNodesMissingCapacity, measurement, InputCoverage::nodesMissingCapacity);
    }

    // visible for testing
    final void recordCopiesWithMeasuredDemand(LongAsyncMeasurement measurement) {
        recordCount(pendingCopiesWithMeasuredDemand, measurement, InputCoverage::copiesWithMeasuredDemand);
    }

    // visible for testing
    final void recordCopiesWithoutMeasuredDemand(LongAsyncMeasurement measurement) {
        recordCount(pendingCopiesWithoutMeasuredDemand, measurement, InputCoverage::copiesWithoutMeasuredDemand);
    }

    // visible for testing
    final void recordShardsMissingDemand(LongAsyncMeasurement measurement) {
        recordCount(pendingShardsMissingDemand, measurement, InputCoverage::shardsMissingDemand);
    }

    // visible for testing
    final void recordCpuNetDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingCpuNetDeflection, measurement, ArsDeflection::netCpuRatio);
    }

    // visible for testing
    final void recordCpuAbsoluteDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingCpuAbsoluteDeflection, measurement, ArsDeflection::absoluteCpuRatio);
    }

    // visible for testing
    final void recordThreadsNetDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingThreadsNetDeflection, measurement, ArsDeflection::netThreadsRatio);
    }

    // visible for testing
    final void recordThreadsAbsoluteDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingThreadsAbsoluteDeflection, measurement, ArsDeflection::absoluteThreadsRatio);
    }

    private void recordCount(AtomicReference<InputCoverage> pending, LongAsyncMeasurement measurement, ToIntFunction<InputCoverage> value) {
        assignCoverage();
        final InputCoverage coverage = pending.getAndSet(null);
        if (coverage != null) {
            measurement.record(value.applyAsInt(coverage));
        }
    }

    private void recordDeflectionForEachNode(
        AtomicReference<InputCoverage> pending,
        DoubleAsyncMeasurement measurement,
        ToDoubleFunction<ArsDeflection> value
    ) {
        assignCoverage();
        final InputCoverage coverage = pending.getAndSet(null);
        if (coverage == null) {
            return;
        }
        final var nodes = clusterService.state().nodes();
        for (var entry : coverage.arsDeflection().entrySet()) {
            final DiscoveryNode node = nodes.get(entry.getKey());
            // The node left the cluster after this reading was taken. Skip it rather than emit a sample with no name.
            if (node == null) {
                continue;
            }
            measurement.record(value.applyAsDouble(entry.getValue()), nodeAttributes(node));
        }
    }

    private static Map<String, Object> nodeAttributes(DiscoveryNode node) {
        return Map.of("es_node_id", node.getId(), "es_node_name", node.getName());
    }

    /**
     * How completely search demand and capacity were reported, and how far each search node that has an active search copy sits
     * from an equal split.
     *
     * @param nodesMissingCapacity        search nodes that have not reported their capacity
     * @param copiesWithMeasuredDemand    active search copies that have reported their own demand
     * @param copiesWithoutMeasuredDemand active search copies that have not reported their own demand
     * @param shardsMissingDemand         shards that have a started search copy and have not reported any demand, so those copies are
     *                                    charged zero
     * @param arsDeflection               deflection by node, for each search node that has at least one active search copy
     */
    public record InputCoverage(
        int nodesMissingCapacity,
        int copiesWithMeasuredDemand,
        int copiesWithoutMeasuredDemand,
        int shardsMissingDemand,
        Map<String, ArsDeflection> arsDeflection
    ) {
        public InputCoverage {
            assert nodesMissingCapacity >= 0 : "nodesMissingCapacity must be non-negative: " + nodesMissingCapacity;
            assert copiesWithMeasuredDemand >= 0 : "copiesWithMeasuredDemand must be non-negative: " + copiesWithMeasuredDemand;
            assert copiesWithoutMeasuredDemand >= 0 : "copiesWithoutMeasuredDemand must be non-negative: " + copiesWithoutMeasuredDemand;
            assert shardsMissingDemand >= 0 : "shardsMissingDemand must be non-negative: " + shardsMissingDemand;
            arsDeflection = Map.copyOf(arsDeflection);
        }
    }

    /**
     * How far one search node's demand sits from an equal split.
     * Net is the sum of each measured search copy's deflection.
     * Absolute is the absolute sum of each measured search copy's deflection.
     * Both of these values are normalised by the sum of every active search copy on the node, including copies that have not reported
     * their own demand.
     *
     * @param netCpuRatio          how far this node's CPU demand sits from an equal split, as a fraction of the CPU share allocated
     *                             to it. Positive means the node is above an equal share
     * @param netThreadsRatio      how far this node's thread demand sits from an equal split, as a fraction of the thread share
     *                             allocated to it. Positive means the node is above an equal share
     * @param absoluteCpuRatio     how large this node's CPU gaps are in total, as a fraction of the CPU share allocated to it
     * @param absoluteThreadsRatio how large this node's thread gaps are in total, as a fraction of the thread share allocated to it
     */
    public record ArsDeflection(double netCpuRatio, double netThreadsRatio, double absoluteCpuRatio, double absoluteThreadsRatio) {
        public ArsDeflection {
            assert Double.isFinite(netCpuRatio) : "net cpu deflection must be finite: " + netCpuRatio;
            assert Double.isFinite(netThreadsRatio) : "net thread deflection must be finite: " + netThreadsRatio;
            assert Double.isFinite(absoluteCpuRatio) : "absolute cpu deflection must be finite: " + absoluteCpuRatio;
            assert Double.isFinite(absoluteThreadsRatio) : "absolute thread deflection must be finite: " + absoluteThreadsRatio;
        }
    }
}
