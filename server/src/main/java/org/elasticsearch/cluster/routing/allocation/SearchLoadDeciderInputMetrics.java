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
import org.elasticsearch.cluster.NodeSearchLoadCalculator;
import org.elasticsearch.cluster.NodeSearchLoadCalculator.InputCoverage;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.telemetry.metric.DoubleAsyncMeasurement;
import org.elasticsearch.telemetry.metric.LongAsyncMeasurement;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.Map;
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
    public static final String COPIES_CHARGED_MEASUREMENT_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_charged_measurement.current";
    public static final String COPIES_CHARGED_EQUAL_SHARE_METRIC_NAME =
        "es.allocator.search_load.input_coverage.copies_charged_equal_share.current";
    public static final String SHARDS_MISSING_DEMAND_METRIC_NAME = "es.allocator.search_load.input_coverage.shards_missing_demand.current";
    public static final String ARS_DEFLECTION_CPU_METRIC_NAME = "es.allocator.search_load.ars_deflection.cpu.current";
    public static final String ARS_DEFLECTION_THREADS_METRIC_NAME = "es.allocator.search_load.ars_deflection.threads.current";

    private final ClusterService clusterService;
    private final AtomicReference<ClusterInfo> latestClusterInfo = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingNodesMissingCapacity = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesChargedMeasurement = new AtomicReference<>();
    private final AtomicReference<InputCoverage> pendingCopiesChargedEqualShare = new AtomicReference<>();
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
            COPIES_CHARGED_MEASUREMENT_METRIC_NAME,
            "Active search copies that have reported their own demand, so each is charged that measurement.",
            "1",
            this::recordCopiesChargedMeasurement
        );
        meterRegistry.registerLongAsyncGauge(
            COPIES_CHARGED_EQUAL_SHARE_METRIC_NAME,
            "Active search copies that have not reported their own demand, so each is charged an equal share of its shard.",
            "1",
            this::recordCopiesChargedEqualShare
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
    private synchronized void assignCoverage() {
        if (pendingNodesMissingCapacity.get() != null
            || pendingCopiesChargedMeasurement.get() != null
            || pendingCopiesChargedEqualShare.get() != null
            || pendingShardsMissingDemand.get() != null
            || pendingCpuDeflection.get() != null
            || pendingThreadsDeflection.get() != null) {
            return;
        }
        final ClusterInfo clusterInfo = latestClusterInfo.getAndSet(null);
        if (clusterInfo == null) {
            return;
        }
        final InputCoverage coverage = coverage(clusterInfo);
        pendingNodesMissingCapacity.set(coverage);
        pendingCopiesChargedMeasurement.set(coverage);
        pendingCopiesChargedEqualShare.set(coverage);
        pendingShardsMissingDemand.set(coverage);
        pendingCpuDeflection.set(coverage);
        pendingThreadsDeflection.set(coverage);
    }

    private InputCoverage coverage(ClusterInfo clusterInfo) {
        // This reading does not ask for an allocation decision, so decision labels are not kept.
        final RoutingAllocation allocation = new ImmutableRoutingAllocation(
            AllocationDeciders.EMPTY,
            clusterService.state(),
            clusterInfo,
            SnapshotShardSizeInfo.EMPTY,
            0L,
            false
        );
        return new NodeSearchLoadCalculator(allocation).inputCoverage();
    }

    // visible for testing
    final void recordNodesMissingCapacity(LongAsyncMeasurement measurement) {
        recordCount(pendingNodesMissingCapacity, measurement, InputCoverage::nodesMissingCapacity);
    }

    // visible for testing
    final void recordCopiesChargedMeasurement(LongAsyncMeasurement measurement) {
        recordCount(pendingCopiesChargedMeasurement, measurement, InputCoverage::copiesChargedMeasurement);
    }

    // visible for testing
    final void recordCopiesChargedEqualShare(LongAsyncMeasurement measurement) {
        recordCount(pendingCopiesChargedEqualShare, measurement, InputCoverage::copiesChargedEqualShare);
    }

    // visible for testing
    final void recordShardsMissingDemand(LongAsyncMeasurement measurement) {
        recordCount(pendingShardsMissingDemand, measurement, InputCoverage::shardsMissingDemand);
    }

    // visible for testing
    final void recordCpuDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingCpuDeflection, measurement, NodeSearchLoadCalculator.ArsDeflection::cpu);
    }

    // visible for testing
    final void recordThreadsDeflection(DoubleAsyncMeasurement measurement) {
        recordDeflectionForEachNode(pendingThreadsDeflection, measurement, NodeSearchLoadCalculator.ArsDeflection::threads);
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
        ToDoubleFunction<NodeSearchLoadCalculator.ArsDeflection> value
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
}
