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
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadUtilizationMetrics.COPY_SHARE_DISTRIBUTION_METRIC_NAME;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SearchLoadUtilizationMetricsTests extends ESTestCase {

    private static final int[] PERCENTILES = new int[] { 50, 90, 95, 99, 100 };

    private final RecordingMeterRegistry registry = new RecordingMeterRegistry();
    private final Set<String> takenIds = new HashSet<>();

    /**
     * Two search nodes have reported their demand and capacity. One holds a single search copy and the other holds two.
     * The metrics should be how much of each node's CPU and thread budget those copies are using and how that use is
     * spread across the copies. A search node with no copies, and the index node, should be left out.
     */
    public void testMetricsWhenNodesReportDemandAndCapacity() {
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = indexMetadata(3, replicas);
        final Node oneCopyNode = node();
        final Node twoCopyNode = node();
        final Node idleNode = node();
        final Node indexNode = node();
        final NodeSearchCapacity oneCapacity = randomNodeCapacity();
        final NodeSearchCapacity twoCapacity = randomNodeCapacity();
        final ChargedCopy oneCopy = chargedCopy(oneCapacity);
        final ChargedCopy firstCopy = chargedCopy(twoCapacity);
        final ChargedCopy secondCopy = chargedCopy(twoCapacity);
        final ShardId shard0 = new ShardId(index.getIndex(), 0);
        final ShardId shard1 = new ShardId(index.getIndex(), 1);
        final ShardId shard2 = new ShardId(index.getIndex(), 2);

        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = new HashMap<>();
        demands.put(new ClusterInfo.NodeAndShard(oneCopyNode.id, shard0), oneCopy.demand);
        demands.put(new ClusterInfo.NodeAndShard(twoCopyNode.id, shard1), firstCopy.demand);
        demands.put(new ClusterInfo.NodeAndShard(twoCopyNode.id, shard2), secondCopy.demand);
        demands.put(new ClusterInfo.NodeAndShard(indexNode.id, shard0), chargedCopy(randomNodeCapacity()).demand);

        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(demands)
            .nodeSearchCapacities(Map.of(oneCopyNode.id, oneCapacity, twoCopyNode.id, twoCapacity, idleNode.id, randomNodeCapacity()))
            .perShardDemands(
                Map.of(
                    shard0,
                    demandDifferentFrom(oneCopy.demand),
                    shard1,
                    demandDifferentFrom(firstCopy.demand),
                    shard2,
                    demandDifferentFrom(secondCopy.demand)
                )
            )
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(oneCopyNode, twoCopyNode, idleNode),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            buildPrimary(index, 1, indexNode.id),
            buildPrimary(index, 2, indexNode.id),
            buildSearchCopy(index, 0, oneCopyNode.id, STARTED),
            buildSearchCopy(index, 1, twoCopyNode.id, STARTED),
            buildSearchCopy(index, 2, twoCopyNode.id, STARTED)
        );

        publish(state, info);

        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(2));
        assertUtilization(
            oneCopyNode,
            oneCopy.demand.cpuDemand() / oneCapacity.nodeCompute(),
            oneCopy.demand.threadDemand() / oneCapacity.threadBudget()
        );
        assertUtilization(
            twoCopyNode,
            (firstCopy.demand.cpuDemand() + secondCopy.demand.cpuDemand()) / twoCapacity.nodeCompute(),
            (firstCopy.demand.threadDemand() + secondCopy.demand.threadDemand()) / twoCapacity.threadBudget()
        );
        assertAbsent(idleNode.id);
        assertAbsent(indexNode.id);

        for (int percentile : PERCENTILES) {
            final Measurement share = measurementForNode(
                measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)),
                oneCopyNode.id
            );
            assertThat(share.attributes().get("es_node_name"), equalTo(oneCopyNode.name));
            assertClose(share.getDouble(), oneCopy.share);
        }
        final double smallerShare = Math.min(firstCopy.share, secondCopy.share);
        final double largerShare = Math.max(firstCopy.share, secondCopy.share);
        double previous = measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, 50)), twoCopyNode.id)
            .getDouble();
        assertThat(previous, greaterThanOrEqualTo(smallerShare * 0.5));
        assertThat(previous, lessThanOrEqualTo(largerShare * 1.02 + 1e-9));
        for (int percentile : new int[] { 90, 95, 99, 100 }) {
            final double value = measurementForNode(
                measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)),
                twoCopyNode.id
            ).getDouble();
            assertThat(value, greaterThanOrEqualTo(previous));
            previous = value;
        }
        assertClose(previous, largerShare);
    }

    /**
     * A started search copy has not reported its own demand. The node should be charged an equal share of the search demand
     */
    public void testCopyHasNotReportedItsOwnDemand() {
        final int replicas = randomIntBetween(1, 5);
        final IndexMetadata index = indexMetadata(1, replicas);
        final Node searchNode = node();
        final Node indexNode = node();
        final NodeSearchCapacity nodeCapacity = randomNodeCapacity();
        final ChargedCopy perCopy = chargedCopy(nodeCapacity);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand shardTotal = new SearchCopyDemand(
            perCopy.demand.cpuDemand() * replicas,
            perCopy.demand.threadDemand() * replicas
        );
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = new HashMap<>();
        demands.put(new ClusterInfo.NodeAndShard(indexNode.id, shardId), chargedCopy(randomNodeCapacity()).demand);

        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(demands)
            .nodeSearchCapacities(Map.of(searchNode.id, nodeCapacity))
            .perShardDemands(Map.of(shardId, shardTotal))
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(searchNode),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            buildSearchCopy(index, 0, searchNode.id, STARTED)
        );

        publish(state, info);

        final double chargedCpuUtilization = shardTotal.cpuDemand() / replicas / nodeCapacity.nodeCompute();
        final double chargedThreadUtilization = shardTotal.threadDemand() / replicas / nodeCapacity.threadBudget();
        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(1));
        assertUtilization(searchNode, chargedCpuUtilization, chargedThreadUtilization);
        final double chargedShare = Math.max(chargedCpuUtilization, chargedThreadUtilization);
        for (int percentile : PERCENTILES) {
            assertClose(
                measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), searchNode.id)
                    .getDouble(),
                chargedShare
            );
        }
    }

    /**
     * A search node that has not reported its capacity should be left out
     */
    public void testSearchNodeHasNotReportedItsCapacity() {
        final IndexMetadata index = indexMetadata(2, randomIntBetween(1, 4));
        final Node missingCapacity = node();
        final Node reportedCapacity = node();
        final Node indexNode = node();
        final NodeSearchCapacity nodeCapacity = randomNodeCapacity();
        final ChargedCopy reported = chargedCopy(nodeCapacity);
        final ShardId missingShard = new ShardId(index.getIndex(), 0);
        final ShardId reportedShard = new ShardId(index.getIndex(), 1);

        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(
                Map.of(
                    new ClusterInfo.NodeAndShard(missingCapacity.id, missingShard),
                    chargedCopy(randomNodeCapacity()).demand,
                    new ClusterInfo.NodeAndShard(reportedCapacity.id, reportedShard),
                    reported.demand
                )
            )
            .nodeSearchCapacities(Map.of(reportedCapacity.id, nodeCapacity))
            .perShardDemands(Map.of(missingShard, demandDifferentFrom(reported.demand)))
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(missingCapacity, reportedCapacity),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            buildPrimary(index, 1, indexNode.id),
            buildSearchCopy(index, 0, missingCapacity.id, STARTED),
            buildSearchCopy(index, 1, reportedCapacity.id, STARTED)
        );

        publish(state, info);

        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(1));
        assertUtilization(
            reportedCapacity,
            reported.demand.cpuDemand() / nodeCapacity.nodeCompute(),
            reported.demand.threadDemand() / nodeCapacity.threadBudget()
        );
        assertAbsent(missingCapacity.id);
        for (int percentile : PERCENTILES) {
            assertClose(
                measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), reportedCapacity.id)
                    .getDouble(),
                reported.share
            );
        }
    }

    /**
     * A search copy whose share of the node's capacity is negligible should be recorded as zero. The node's utilization
     * should still count that copy's demand.
     */
    public void testNegligibleMetricRecordedAsZero() {
        final double negligibleShare = 0.01d;
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = indexMetadata(1, replicas);
        final Node searchNode = node();
        final Node indexNode = node();
        final NodeSearchCapacity capacity = new NodeSearchCapacity(randomDoubleBetween(1d, 16d, true), randomDoubleBetween(1d, 16d, true));
        final double cpuShare = negligibleShare * randomDoubleBetween(0.05d, 0.5d, true);
        final double threadShare = negligibleShare * randomDoubleBetween(0.05d, 0.5d, true);
        final double cpuDemand = capacity.nodeCompute() * cpuShare;
        final double threadDemand = capacity.threadBudget() * threadShare;
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(searchNode.id, shardId), new SearchCopyDemand(cpuDemand, threadDemand)))
            .nodeSearchCapacities(Map.of(searchNode.id, capacity))
            .perShardDemands(Map.of(shardId, new SearchCopyDemand(cpuDemand * replicas, threadDemand * replicas)))
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(searchNode),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            buildSearchCopy(index, 0, searchNode.id, STARTED)
        );

        publish(state, info);

        assertUtilization(searchNode, cpuDemand / capacity.nodeCompute(), threadDemand / capacity.threadBudget());
        for (int percentile : PERCENTILES) {
            assertThat(
                measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), searchNode.id)
                    .getDouble(),
                equalTo(0d)
            );
        }
    }

    public void testSecondCollectionWithoutNewClusterInfoRecordsNothing() {
        final Reading reading = oneMeasuredCopy();
        publish(reading.state(), reading.info());
        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(1));

        registry.getRecorder().resetCalls();
        registry.getRecorder().collect();

        assertNothingRecorded();
    }

    /** An update that arrives before the node has started should be ignored */
    public void testUpdateArrivesBeforeTheNodeHasStarted() {
        final Reading reading = oneMeasuredCopy();
        publish(reading.state(), reading.info(), randomFrom(Lifecycle.State.INITIALIZED, Lifecycle.State.STOPPED));
        assertNothingRecorded();
    }

    /**
     * This test creates a search copy that is leaving this node and has not yet started on the node it is moving to.
     * The node it is leaving should keep the demand that copy reported. The destination should not report anything.
     */
    public void testCopyIsLeavingThisNode() {
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = indexMetadata(1, replicas);
        final Node source = node();
        final Node destination = node();
        final Node indexNode = node();
        final NodeSearchCapacity sourceCapacity = randomNodeCapacity();
        final ChargedCopy sourceDemand = chargedCopy(sourceCapacity);
        final ChargedCopy destinationDemand = chargedCopy(randomNodeCapacity());
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final ShardRouting leaving = buildSearchCopy(index, 0, source.id, STARTED).relocate(
            destination.id,
            randomLongBetween(0, 1_000),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );

        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(
                Map.of(
                    new ClusterInfo.NodeAndShard(source.id, shardId),
                    sourceDemand.demand,
                    new ClusterInfo.NodeAndShard(destination.id, shardId),
                    destinationDemand.demand
                )
            )
            .nodeSearchCapacities(Map.of(source.id, sourceCapacity, destination.id, randomNodeCapacity()))
            .perShardDemands(Map.of(shardId, demandDifferentFrom(sourceDemand.demand)))
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(source, destination),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            leaving
        );

        publish(state, info);

        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(1));
        assertUtilization(
            source,
            sourceDemand.demand.cpuDemand() / sourceCapacity.nodeCompute(),
            sourceDemand.demand.threadDemand() / sourceCapacity.threadBudget()
        );
        assertAbsent(destination.id);
        for (int percentile : PERCENTILES) {
            assertClose(
                measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), source.id).getDouble(),
                sourceDemand.share
            );
        }
    }

    /**
     * A newer update that arrives before any metric is read replaces the one that was waiting.
     */
    public void testNewerUpdateArrivesBeforeTheFirstReadingIsRecorded() {
        final Reading first = oneMeasuredCopy();
        final Reading second = oneMeasuredCopy();
        final AtomicReference<ClusterState> state = new AtomicReference<>(first.state());
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        when(clusterService.state()).thenAnswer(invocation -> state.get());
        final SearchLoadUtilizationMetrics metrics = new SearchLoadUtilizationMetrics(registry, clusterService);

        metrics.onNewInfo(first.info());
        state.set(second.state());
        metrics.onNewInfo(second.info());
        registry.getRecorder().collect();

        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), hasSize(1));
        assertUtilization(second.node(), second.cpuUtilization(), second.threadUtilization());
        assertAbsent(first.node().id);
    }

    /**
     * One gauge reads the current snapshot. A newer update that arrives before the other gauges have read still leaves
     * them with that snapshot. A node that has left is absent from the next snapshot, once every gauge has read.
     */
    public void testReadingStaysUntilEveryGaugeHasRead() {
        final Reading first = oneMeasuredCopy();
        final Reading second = oneMeasuredCopy();
        final AtomicReference<ClusterState> state = new AtomicReference<>(first.state());
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        when(clusterService.state()).thenAnswer(invocation -> state.get());
        final SearchLoadUtilizationMetrics metrics = new SearchLoadUtilizationMetrics(registry, clusterService);

        metrics.onNewInfo(first.info());
        runGauge(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME);
        assertThat(
            measurementForNode(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), first.node().id).getDouble(),
            equalTo(first.cpuUtilization())
        );

        registry.getRecorder().resetCalls();
        state.set(second.state());
        metrics.onNewInfo(second.info());
        runGauge(SearchLoadUtilizationMetrics.THREAD_UTILIZATION_METRIC_NAME);
        for (int percentile : PERCENTILES) {
            runGauge(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile));
        }

        final Measurement threads = measurementForNode(
            measurements(SearchLoadUtilizationMetrics.THREAD_UTILIZATION_METRIC_NAME),
            first.node().id
        );
        assertThat(threads.getDouble(), equalTo(first.threadUtilization()));
        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), empty());
        final double firstShare = Math.max(first.cpuUtilization(), first.threadUtilization());
        for (int percentile : PERCENTILES) {
            assertClose(
                measurementForNode(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), first.node().id)
                    .getDouble(),
                firstShare
            );
        }
        assertAbsent(second.node().id);

        registry.getRecorder().resetCalls();
        registry.getRecorder().collect();
        assertUtilization(second.node(), second.cpuUtilization(), second.threadUtilization());
        assertAbsent(first.node().id);
    }

    private void runGauge(String name) {
        ((Runnable) registry.getDoubleGauge(name)).run();
    }

    private void publish(ClusterState state, ClusterInfo info) {
        publish(state, info, Lifecycle.State.STARTED);
    }

    private void publish(ClusterState state, ClusterInfo info, Lifecycle.State lifecycle) {
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(lifecycle);
        when(clusterService.state()).thenReturn(state);
        final SearchLoadUtilizationMetrics metrics = new SearchLoadUtilizationMetrics(registry, clusterService);
        metrics.onNewInfo(info);
        registry.getRecorder().collect();
    }

    private Reading oneMeasuredCopy() {
        final IndexMetadata index = indexMetadata(1, randomIntBetween(1, 4));
        final Node searchNode = node();
        final Node indexNode = node();
        final NodeSearchCapacity nodeCapacity = randomNodeCapacity();
        final ChargedCopy copy = chargedCopy(nodeCapacity);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final ClusterInfo info = ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(searchNode.id, shardId), copy.demand))
            .nodeSearchCapacities(Map.of(searchNode.id, nodeCapacity))
            .perShardDemands(Map.of(shardId, demandDifferentFrom(copy.demand)))
            .build();
        final ClusterState state = clusterState(
            index,
            List.of(searchNode),
            indexNode,
            buildPrimary(index, 0, indexNode.id),
            buildSearchCopy(index, 0, searchNode.id, STARTED)
        );
        return new Reading(
            state,
            info,
            searchNode,
            copy.demand.cpuDemand() / nodeCapacity.nodeCompute(),
            copy.demand.threadDemand() / nodeCapacity.threadBudget()
        );
    }

    private void assertUtilization(Node node, double cpu, double threads) {
        final Measurement cpuMeasurement = measurementForNode(
            measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME),
            node.id
        );
        final Measurement threadMeasurement = measurementForNode(
            measurements(SearchLoadUtilizationMetrics.THREAD_UTILIZATION_METRIC_NAME),
            node.id
        );
        assertThat(cpuMeasurement.getDouble(), equalTo(cpu));
        assertThat(threadMeasurement.getDouble(), equalTo(threads));
        assertThat(cpuMeasurement.attributes().get("es_node_name"), equalTo(node.name));
        assertThat(threadMeasurement.attributes().get("es_node_name"), equalTo(node.name));
    }

    private void assertAbsent(String nodeId) {
        assertThat(nodeIds(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME)), not(hasItem(nodeId)));
        assertThat(nodeIds(measurements(SearchLoadUtilizationMetrics.THREAD_UTILIZATION_METRIC_NAME)), not(hasItem(nodeId)));
        for (int percentile : PERCENTILES) {
            assertThat(nodeIds(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile))), not(hasItem(nodeId)));
        }
    }

    private void assertNothingRecorded() {
        assertThat(measurements(SearchLoadUtilizationMetrics.CPU_UTILIZATION_METRIC_NAME), empty());
        assertThat(measurements(SearchLoadUtilizationMetrics.THREAD_UTILIZATION_METRIC_NAME), empty());
        for (int percentile : PERCENTILES) {
            assertThat(measurements(Strings.format(COPY_SHARE_DISTRIBUTION_METRIC_NAME, percentile)), empty());
        }
    }

    private static void assertClose(double actual, double expected) {
        assertThat(actual, closeTo(expected, Math.max(1e-6, expected * 0.02)));
    }

    private List<Measurement> measurements(String name) {
        return registry.getRecorder().getMeasurements(InstrumentType.DOUBLE_ASYNC_GAUGE, name);
    }

    private static Measurement measurementForNode(List<Measurement> measurements, String nodeId) {
        return measurements.stream()
            .filter(measurement -> nodeId.equals(measurement.attributes().get("es_node_id")))
            .findFirst()
            .orElseThrow();
    }

    private static List<String> nodeIds(List<Measurement> measurements) {
        return measurements.stream().map(measurement -> (String) measurement.attributes().get("es_node_id")).toList();
    }

    private Node node() {
        final String id = randomValueOtherThanMany(takenIds::contains, ESTestCase::randomIdentifier);
        takenIds.add(id);
        final String name = randomValueOtherThanMany(takenIds::contains, ESTestCase::randomIdentifier);
        takenIds.add(name);
        return new Node(id, name);
    }

    /** A capacity large enough that a copy charged from {@link #chargedCopy} stays a clear share of it. */
    private static NodeSearchCapacity randomNodeCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(4d, 16d, true), randomDoubleBetween(4d, 16d, true));
    }

    /**
     * A demand whose larger resource is well above the other, and above the histogram's noise floor, for this capacity.
     */
    private static ChargedCopy chargedCopy(NodeSearchCapacity nodeCapacity) {
        final boolean cpuDominates = randomBoolean();
        final double dominant = randomDoubleBetween(2d, 8d, true);
        final double other = randomDoubleBetween(0.05d, 0.4d, true);
        final double cpu = cpuDominates ? dominant : other;
        final double threads = cpuDominates ? other : dominant;
        final double share = Math.max(cpu / nodeCapacity.nodeCompute(), threads / nodeCapacity.threadBudget());
        return new ChargedCopy(new SearchCopyDemand(cpu, threads), share);
    }

    /** A shard total that is not this copy's own demand, so an equal-share charge would not match it. */
    private static SearchCopyDemand demandDifferentFrom(SearchCopyDemand demand) {
        return new SearchCopyDemand(
            demand.cpuDemand() + randomDoubleBetween(1d, 20d, true),
            demand.threadDemand() + randomDoubleBetween(1d, 20d, true)
        );
    }

    private static ClusterState clusterState(IndexMetadata index, List<Node> searchNodes, Node indexNode, ShardRouting... shards) {
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (Node searchNode : searchNodes) {
            nodes.add(DiscoveryNodeUtils.builder(searchNode.id).name(searchNode.name).roles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)).build());
        }
        nodes.add(DiscoveryNodeUtils.builder(indexNode.id).name(indexNode.name).roles(Set.of(DiscoveryNodeRole.INDEX_ROLE)).build());
        final IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
        for (ShardRouting shard : shards) {
            indexRouting.addShard(shard);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting.build()))
            .build();
    }

    private static IndexMetadata indexMetadata(int shards, int replicas) {
        return IndexMetadata.builder(randomIdentifier()).settings(indexSettings(IndexVersion.current(), shards, replicas)).build();
    }

    private static ShardRouting buildPrimary(IndexMetadata index, int shard, String nodeId) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY)
            .build();
    }

    private static ShardRouting buildSearchCopy(IndexMetadata index, int shard, String nodeId, ShardRoutingState state) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, false, state).withRole(ShardRouting.Role.SEARCH_ONLY)
            .build();
    }

    private record Node(String id, String name) {}

    private record ChargedCopy(SearchCopyDemand demand, double share) {}

    private record Reading(ClusterState state, ClusterInfo info, Node node, double cpuUtilization, double threadUtilization) {}
}
