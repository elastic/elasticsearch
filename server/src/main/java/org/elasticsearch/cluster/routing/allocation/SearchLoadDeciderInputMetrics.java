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
 * Publishes which search nodes and copies have not reported demand or capacity, and how far measured demand sits from an equal split.
 * <p>
 * One update is given to every gauge and recorded once. A newer update waits until every gauge has recorded, so they describe the
 * same moment. Coverage is counted for the whole cluster. Deflection is reported for each search node that has at least one copy
 * with its own demand.
 */
public class SearchLoadDeciderInputMetrics {

    public static final String NODES_MISSING_CAPACITY_METRIC_NAME =
        "es.allocator.search_load.input_coverage.nodes_missing_capacity.current";
    public static final String COPIES_WITH_MEASURED_DEMAND_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_with_measured_demand.current";
    public static final String COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_without_measured_demand.current";
    public static final String SHARDS_MISSING_DEMAND_METRIC_NAME = "es.allocator.search_load.input_coverage.shards_missing_demand.current";
    public static final String ARS_DEFLECTION_CPU_METRIC_NAME = "es.allocator.search_load.ars_deflection.cpu.current";
    public static final String ARS_DEFLECTION_THREADS_METRIC_NAME = "es.allocator.search_load.ars_deflection.threads.current";

    private final ClusterService clusterService;
    private final AtomicReference<ClusterInfo> latestClusterInfo = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingNodesMissingCapacity = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesWithMeasuredDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesWithoutMeasuredDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingShardsMissingDemand = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCpuDeflection = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingThreadsDeflection = new AtomicReference<>();

    public SearchLoadDeciderInputMetrics(MeterRegistry meterRegistry, ClusterService clusterService) {
        this.clusterService = clusterService;
        meterRegistry.registerLongAsyncGauge(
            NODES_MISSING_CAPACITY_METRIC_NAME,
            "Search nodes that have not reported their capacity",
            "1",
            this::recordNodesMissingCapacity
        );
        meterRegistry.registerLongAsyncGauge(
            COPIES_WITH_MEASURED_DEMAND_METRIC_NAME,
            "Active search copies that have reported their own demand, each charged that measurement.",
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
            "Shards that have a started search copy and have not reported any demand, so those copies are charged zero.",
            "1",
            this::recordShardsMissingDemand
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_CPU_METRIC_NAME,
            "How far this search node's measured CPU demand is from an equal split of each shard. Positive means adaptive "
                + "replica selection is sending this node less CPU than an equal share.",
            "vCPU",
            this::recordCpuDeflection
        );
        meterRegistry.registerDoubleAsyncGauge(
            ARS_DEFLECTION_THREADS_METRIC_NAME,
            "How far this search node's measured thread demand is from an equal split of each shard. Positive means adaptive "
                + "replica selection is sending this node fewer threads than an equal share.",
            "threads",
            this::recordThreadsDeflection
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
            || pendingCpuDeflection.get() != null
            || pendingThreadsDeflection.get() != null) {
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
        pendingCpuDeflection.set(coverage);
        pendingThreadsDeflection.set(coverage);
    }

    /**
     * Returns search load related metrics.
     * Counts:
     * <ol>
     *     <li>Search nodes that have not reported capacity</li>
     *     <li>Active search copies that have reported their own demand, and active search copies that have not</li>
     *     <li>Shards that have not reported any demand</li>
     *     <li>For each search node with at least one copy that has reported its own demand, it also records how far that demand
     *     sits from an equal split</li>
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
                    copiesWithoutMeasuredDemand++;
                    continue;
                }
                copiesWithMeasuredDemand++;
                deflection.computeIfAbsent(routingNode.nodeId(), ignored -> new ArsDeflectionSum())
                    .add(RoutingAllocation.perReplicaDemand(metadata, perShardDemands, shardId), measured);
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
    final void recordCpuDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingCpuDeflection, measurement, ArsDeflection::cpu);
    }

    // visible for testing
    final void recordThreadsDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingThreadsDeflection, measurement, ArsDeflection::threads);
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
     * How completely search demand and capacity were reported, and how far each search node that has reported demand sits from an
     * equal split.
     *
     * @param nodesMissingCapacity        search nodes that have not reported their capacity
     * @param copiesWithMeasuredDemand    active search copies that have reported their own demand
     * @param copiesWithoutMeasuredDemand active search copies that have not reported their own demand
     * @param shardsMissingDemand         shards that have a started search copy and have not reported any demand, so those copies are
     *                                    charged zero
     * @param arsDeflection               deflection by node, for nodes with at least one measured copy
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
}
