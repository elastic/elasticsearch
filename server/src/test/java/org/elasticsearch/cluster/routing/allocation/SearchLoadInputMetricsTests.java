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
import org.elasticsearch.cluster.DiskUsage;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SearchLoadInputMetricsTests extends ESTestCase {

    /**
     * Two search nodes have reported their own demand and their capacity. Both copies should be charged that measurement.
     */
    public void testSearchNodesReportingDemand() {
        final Fixture fixture = measuredSearchNodes(2);

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        fixture.registry.getRecorder().collect();

        assertThat(
            onlyCount(measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME)),
            equalTo(0L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME)
            ),
            equalTo(2L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME)
            ),
            equalTo(0L)
        );
        assertThat(
            onlyCount(measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME)),
            equalTo(0L)
        );

        final List<Measurement> cpuNet = deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME);
        final List<Measurement> cpuAbsolute = deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME);
        final List<Measurement> threadsNet = deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_NET_METRIC_NAME);
        final List<Measurement> threadsAbsolute = deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME);
        assertThat(cpuNet, hasSize(2));
        assertThat(cpuAbsolute, hasSize(2));
        assertThat(threadsNet, hasSize(2));
        assertThat(threadsAbsolute, hasSize(2));
        for (MeasuredNode searchNode : fixture.searchNodes) {
            assertDeflection(cpuNet, searchNode.node, cpuNet(fixture.shardTotal, fixture.replicas, searchNode.measured));
            assertDeflection(cpuAbsolute, searchNode.node, cpuAbsolute(fixture.shardTotal, fixture.replicas, searchNode.measured));
            assertDeflection(threadsNet, searchNode.node, threadNet(fixture.shardTotal, fixture.replicas, searchNode.measured));
            assertDeflection(threadsAbsolute, searchNode.node, threadAbsolute(fixture.shardTotal, fixture.replicas, searchNode.measured));
        }
        assertThat(nodeIds(cpuNet), not(hasItem(fixture.indexNode.getId())));
        assertThat(nodeIds(threadsNet), not(hasItem(fixture.indexNode.getId())));
    }

    /**
     * This test has a search node with no reported capacity. After an update with no demand and no capacity, we expect the metrics
     * to remain the same, with the search copy charged an average search demand and the missing shard demand metric to be 1
     */
    public void testSearchNodeWithNoCapacity() {
        final Fixture fixture = searchNodeWithoutCapacity();

        fixture.metrics.onNewInfo(ClusterInfo.EMPTY);
        fixture.registry.getRecorder().collect();

        assertThat(
            onlyCount(measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME)),
            equalTo(1L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME)
            ),
            equalTo(1L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME)
            ),
            equalTo(0L)
        );
        assertThat(
            onlyCount(measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME)),
            equalTo(1L)
        );
        final DiscoveryNode searchNode = fixture.searchNodes.getFirst().node();
        for (String name : List.of(
            SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME,
            SearchLoadInputMetrics.ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME,
            SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_NET_METRIC_NAME,
            SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME
        )) {
            final List<Measurement> samples = deflection(fixture, name);
            assertThat(samples, hasSize(1));
            assertDeflection(samples, searchNode, 0d);
        }
    }

    /** A second look of the same update records nothing */
    public void testMetricsShouldNotChangeWithinSameClusterInfo() {
        final Fixture fixture = randomBoolean() ? measuredSearchNodes(0) : measuredSearchNodes(1);

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        fixture.registry.getRecorder().collect();
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            hasSize(1)
        );

        fixture.registry.getRecorder().resetCalls();
        fixture.registry.getRecorder().collect();

        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_NET_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME), empty());
    }

    /**
     * Between metric calls, a search node leaves. We expect the new metrics to only list the nodes that remain
     * */
    public void testSearchNodeLeaves() {
        final Fixture first = measuredSearchNodes(2);
        final MeasuredNode kept = first.searchNodes.get(0);
        final MeasuredNode removed = first.searchNodes.get(1);

        first.metrics.onNewInfo(first.clusterInfo);
        first.registry.getRecorder().collect();
        assertThat(nodeIds(deflection(first, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME)), hasItem(removed.node.getId()));

        first.registry.getRecorder().resetCalls();
        final Fixture second = measuredSearchNode(first.clusterService, first.registry, first.metrics, kept.node);
        when(first.clusterService.state()).thenReturn(second.state);
        first.metrics.onNewInfo(second.clusterInfo);
        first.registry.getRecorder().collect();

        final List<Measurement> cpu = deflection(first, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME);
        assertThat(nodeIds(cpu), not(hasItem(removed.node.getId())));
        assertThat(cpu, hasSize(1));
        assertDeflection(cpu, kept.node, cpuNet(second.shardTotal, second.replicas, second.searchNodes.getFirst().measured));
        assertThat(
            onlyCount(measurements(first, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME)),
            equalTo(1L)
        );
    }

    /** An update that arrives before the node has started, or after it has stopped, is ignored, so nothing is recorded. */
    public void testUpdateArrivesBeforeTheNodeHasStartedOrAfterItHasStopped() {
        final Fixture fixture = measuredSearchNodes(1);
        when(fixture.clusterService.lifecycleState()).thenReturn(randomFrom(Lifecycle.State.INITIALIZED, Lifecycle.State.STOPPED));

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        fixture.registry.getRecorder().collect();

        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_NET_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_CPU_ABSOLUTE_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_NET_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadInputMetrics.ARS_DEFLECTION_THREADS_ABSOLUTE_METRIC_NAME), empty());
    }

    /**
     * A newer update that arrives while the first reading is still being written down waits.
     */
    public void testNewerUpdateArrivesWhileRecordingTheFirstReading() {
        final Fixture fixture = measuredSearchNodes(1);
        final MeasuredNode searchNode = fixture.searchNodes.getFirst();
        final SearchCopyDemand shardTotal = new SearchCopyDemand(
            randomDoubleBetween(0.1d, 1_000d, true),
            randomDoubleBetween(0.1d, 1_000d, true)
        );
        final SearchCopyDemand replacement = new SearchCopyDemand(
            randomValueOtherThan(searchNode.measured.cpuDemand(), () -> randomDoubleBetween(0d, 1_000d, true)),
            randomDoubleBetween(0d, 1_000d, true)
        );
        final ClusterInfo firstInfo = ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(searchNode.node.getId(), fixture.shardId), searchNode.measured))
            .nodeSearchCapacities(fixture.capacities)
            .perShardDemands(Map.of(fixture.shardId, shardTotal))
            .build();
        final ClusterInfo later = ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(searchNode.node.getId(), fixture.shardId), replacement))
            .nodeSearchCapacities(fixture.capacities)
            .perShardDemands(Map.of(fixture.shardId, shardTotal))
            .build();
        final double firstCpu = cpuNet(shardTotal, fixture.replicas, searchNode.measured);
        final double laterCpu = cpuNet(shardTotal, fixture.replicas, replacement);
        assertThat(firstCpu, not(equalTo(laterCpu)));

        fixture.metrics.onNewInfo(firstInfo);
        final List<Recorded> cpu = new ArrayList<>();
        fixture.metrics.recordCpuNetDeflection((value, attributes) -> cpu.add(new Recorded(value, attributes)));

        fixture.metrics.onNewInfo(later);
        final List<Recorded> threads = new ArrayList<>();
        fixture.metrics.recordThreadsNetDeflection((value, attributes) -> threads.add(new Recorded(value, attributes)));

        assertThat(cpu, hasSize(1));
        assertThat(cpu.getFirst().value, equalTo(firstCpu));
        assertThat(threads, hasSize(1));
        assertThat(threads.getFirst().value, equalTo(threadNet(shardTotal, fixture.replicas, searchNode.measured)));
    }

    private Fixture measuredSearchNodes(int startedCopies) {
        final RecordingMeterRegistry registry = new RecordingMeterRegistry();
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        final SearchLoadInputMetrics metrics = new SearchLoadInputMetrics(registry, clusterService);
        return measuredSearchNode(clusterService, registry, metrics, startedCopies, null);
    }

    /** One search copy that has reported demand, on a node kept from an earlier reading, using the same publisher. */
    private Fixture measuredSearchNode(
        ClusterService clusterService,
        RecordingMeterRegistry registry,
        SearchLoadInputMetrics metrics,
        DiscoveryNode kept
    ) {
        return measuredSearchNode(clusterService, registry, metrics, 1, kept);
    }

    private Fixture measuredSearchNode(
        ClusterService clusterService,
        RecordingMeterRegistry registry,
        SearchLoadInputMetrics metrics,
        int startedCopies,
        DiscoveryNode firstSearchNode
    ) {
        final int replicas = randomIntBetween(startedCopies, startedCopies + 3);
        final IndexMetadata index = IndexMetadata.builder(randomIdentifier())
            .settings(indexSettings(IndexVersion.current(), 1, replicas))
            .build();
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final DiscoveryNode indexNode = discoveryNode(DiscoveryNodeRole.INDEX_ROLE);
        final List<MeasuredNode> searchNodes = new ArrayList<>();
        final Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands = new HashMap<>();
        final Map<String, NodeSearchCapacity> capacities = new HashMap<>();
        final IndexRoutingTable.Builder routing = IndexRoutingTable.builder(index.getIndex());
        routing.addShard(shardRoutingBuilder(shardId, indexNode.getId(), true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY).build());
        for (int copy = 0; copy < startedCopies; copy++) {
            final DiscoveryNode searchNode = copy == 0 && firstSearchNode != null
                ? firstSearchNode
                : discoveryNode(DiscoveryNodeRole.SEARCH_ROLE);
            final SearchCopyDemand measured = randomSearchCopyDemand();
            searchNodes.add(new MeasuredNode(searchNode, measured));
            demands.put(new ClusterInfo.NodeAndShard(searchNode.getId(), shardId), measured);
            capacities.put(searchNode.getId(), randomCapacity());
            routing.addShard(
                shardRoutingBuilder(shardId, searchNode.getId(), false, STARTED).withRole(ShardRouting.Role.SEARCH_ONLY).build()
            );
        }
        for (int copy = startedCopies; copy < replicas; copy++) {
            routing.addShard(shardRoutingBuilder(shardId, null, false, UNASSIGNED).withRole(ShardRouting.Role.SEARCH_ONLY).build());
        }
        final SearchCopyDemand shardTotal = randomSearchCopyDemand();
        final ClusterState state = clusterState(index, indexNode, searchNodes, routing.build());
        when(clusterService.state()).thenReturn(state);
        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .searchCopyDemands(demands)
            .nodeSearchCapacities(capacities)
            .perShardDemands(Map.of(shardId, shardTotal))
            .build();
        return new Fixture(
            clusterService,
            registry,
            metrics,
            state,
            clusterInfo,
            indexNode,
            searchNodes,
            shardId,
            shardTotal,
            replicas,
            capacities
        );
    }

    /** One started search copy on a node that has not reported capacity. The update used by the test carries no demand or capacity. */
    private Fixture searchNodeWithoutCapacity() {
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = IndexMetadata.builder(randomIdentifier())
            .settings(indexSettings(IndexVersion.current(), 1, replicas))
            .build();
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final DiscoveryNode indexNode = discoveryNode(DiscoveryNodeRole.INDEX_ROLE);
        final DiscoveryNode searchNode = discoveryNode(DiscoveryNodeRole.SEARCH_ROLE);
        final IndexRoutingTable.Builder routing = IndexRoutingTable.builder(index.getIndex());
        routing.addShard(shardRoutingBuilder(shardId, indexNode.getId(), true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY).build());
        routing.addShard(shardRoutingBuilder(shardId, searchNode.getId(), false, STARTED).withRole(ShardRouting.Role.SEARCH_ONLY).build());
        for (int copy = 1; copy < replicas; copy++) {
            routing.addShard(shardRoutingBuilder(shardId, null, false, UNASSIGNED).withRole(ShardRouting.Role.SEARCH_ONLY).build());
        }
        final ClusterState state = clusterState(index, indexNode, List.of(new MeasuredNode(searchNode, null)), routing.build());
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        when(clusterService.state()).thenReturn(state);
        final RecordingMeterRegistry registry = new RecordingMeterRegistry();
        final SearchLoadInputMetrics metrics = new SearchLoadInputMetrics(registry, clusterService);
        return new Fixture(
            clusterService,
            registry,
            metrics,
            state,
            ClusterInfo.EMPTY,
            indexNode,
            List.of(new MeasuredNode(searchNode, null)),
            shardId,
            null,
            replicas,
            Map.of()
        );
    }

    private static ClusterState clusterState(
        IndexMetadata index,
        DiscoveryNode indexNode,
        List<MeasuredNode> searchNodes,
        IndexRoutingTable indexRouting
    ) {
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(indexNode);
        for (MeasuredNode searchNode : searchNodes) {
            nodes.add(searchNode.node);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting))
            .build();
    }

    private static DiscoveryNode discoveryNode(DiscoveryNodeRole role) {
        final String id = randomIdentifier();
        final String name = randomValueOtherThan(id, ESTestCase::randomIdentifier);
        return DiscoveryNodeUtils.builder(id).name(name).roles(Set.of(role)).build();
    }

    private static SearchCopyDemand randomSearchCopyDemand() {
        return new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true));
    }

    private static NodeSearchCapacity randomCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }

    /** The net CPU deflection of a search copy */
    private static double cpuNet(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        final double share = total.cpuDemand() / replicas;
        return share == 0d ? 0d : (measured.cpuDemand() - share) / share;
    }

    /** The absolute CPU deflection of a search copy */
    private static double cpuAbsolute(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        final double share = total.cpuDemand() / replicas;
        return share == 0d ? 0d : Math.abs(measured.cpuDemand() - share) / share;
    }

    /** The net thread deflection of a search copy */
    private static double threadNet(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        final double share = total.threadDemand() / replicas;
        return share == 0d ? 0d : (measured.threadDemand() - share) / share;
    }

    /** The absolute thread deflection of a search copy */
    private static double threadAbsolute(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        final double share = total.threadDemand() / replicas;
        return share == 0d ? 0d : Math.abs(measured.threadDemand() - share) / share;
    }

    private static List<Measurement> measurements(Fixture fixture, InstrumentType type, String name) {
        return fixture.registry.getRecorder().getMeasurements(type, name);
    }

    private static List<Measurement> deflection(Fixture fixture, String name) {
        return measurements(fixture, InstrumentType.DOUBLE_ASYNC_GAUGE, name);
    }

    private static long onlyCount(List<Measurement> measurements) {
        assertThat(measurements, hasSize(1));
        assertThat(measurements.getFirst().attributes(), anEmptyMap());
        return measurements.getFirst().getLong();
    }

    private static void assertDeflection(List<Measurement> measurements, DiscoveryNode node, double expected) {
        final Measurement measurement = measurements.stream()
            .filter(candidate -> node.getId().equals(candidate.attributes().get("es_node_id")))
            .findFirst()
            .orElseThrow();
        assertThat(measurement.getDouble(), equalTo(expected));
        assertThat(measurement.attributes().get("es_node_name"), equalTo(node.getName()));
    }

    private static List<String> nodeIds(List<Measurement> measurements) {
        return measurements.stream().map(measurement -> (String) measurement.attributes().get("es_node_id")).toList();
    }

    private record MeasuredNode(DiscoveryNode node, SearchCopyDemand measured) {}

    private record Recorded(double value, Map<String, Object> attributes) {}

    private record Fixture(
        ClusterService clusterService,
        RecordingMeterRegistry registry,
        SearchLoadInputMetrics metrics,
        ClusterState state,
        ClusterInfo clusterInfo,
        DiscoveryNode indexNode,
        List<MeasuredNode> searchNodes,
        ShardId shardId,
        SearchCopyDemand shardTotal,
        int replicas,
        Map<String, NodeSearchCapacity> capacities
    ) {}

    /**
     * A search copy that has reported its own demand should be charged that measurement
     */
    public void testInputCoverageWithMeasuredSearchCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String hostingNodeName = randomIdentifier();
        final String otherSearchNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(hostingNodeName, otherSearchNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchCopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(hostingNodeName, shardId), measured),
            Map.of(hostingNodeName, randomNodeSearchCapacity(), otherSearchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            Map.of(otherSearchNodeName, Set.of(DiscoveryNodeRole.SEARCH_ROLE), primaryNodeName, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.nodesMissingCapacity(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(hostingNodeName), equalTo(deflection(equalShare(shardTotal, numberOfReplicas), measured)));
        assertThat(coverage.arsDeflection(), not(hasKey(otherSearchNodeName)));
        assertThat(coverage.arsDeflection(), not(hasKey(primaryNodeName)));
    }

    /**
     * A search copy that has not reported its own demand should be charged an equal share when the shard has reported demand.
     */
    public void testInputCoverageWithUnmeasuredSearchCopy() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String hostingNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(hostingNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(hostingNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, randomSearchCopyDemand()),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, hostingNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(hostingNodeName), equalTo(noDeflection()));
    }

    /**
     * One search copy has a positive deflection and one has a negative, so we expect the net metric to cancel out
     * and the absolute metric to be correct.
     */
    public void testNetAndAbsoluteDeflection() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(3, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId aboveShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId belowShardId = new ShardId(indexMetadata.getIndex(), 1);
        final ShardId unmeasuredShardId = new ShardId(indexMetadata.getIndex(), 2);
        final double aboveCpu = randomIntBetween(2, 1_000);
        final double aboveThreads = randomIntBetween(2, 1_000);
        final double belowCpu = randomIntBetween(2, 1_000);
        final double belowThreads = randomIntBetween(2, 1_000);
        final double unmeasuredCpu = randomIntBetween(1, 1_000);
        final double unmeasuredThreads = randomIntBetween(1, 1_000);
        final double deltaCpu = randomIntBetween(1, (int) Math.min(aboveCpu, belowCpu));
        final double deltaThreads = randomIntBetween(1, (int) Math.min(aboveThreads, belowThreads));
        final SearchCopyDemand aboveTotal = new SearchCopyDemand(aboveCpu * numberOfReplicas, aboveThreads * numberOfReplicas);
        final SearchCopyDemand belowTotal = new SearchCopyDemand(belowCpu * numberOfReplicas, belowThreads * numberOfReplicas);
        final SearchCopyDemand unmeasuredTotal = new SearchCopyDemand(
            unmeasuredCpu * numberOfReplicas,
            unmeasuredThreads * numberOfReplicas
        );
        final SearchCopyDemand aboveMeasured = new SearchCopyDemand(aboveCpu + deltaCpu, aboveThreads + deltaThreads);
        final SearchCopyDemand belowMeasured = new SearchCopyDemand(belowCpu - deltaCpu, belowThreads - deltaThreads);
        final SearchCopyDemand aboveShare = equalShare(aboveTotal, numberOfReplicas);
        final SearchCopyDemand belowShare = equalShare(belowTotal, numberOfReplicas);
        final SearchCopyDemand unmeasuredShare = equalShare(unmeasuredTotal, numberOfReplicas);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(
                new ClusterInfo.NodeAndShard(searchNodeName, aboveShardId),
                aboveMeasured,
                new ClusterInfo.NodeAndShard(searchNodeName, belowShardId),
                belowMeasured
            ),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(aboveShardId, aboveTotal, belowShardId, belowTotal, unmeasuredShardId, unmeasuredTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildPrimary(indexMetadata, 2, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED),
            buildSearchCopy(indexMetadata, 1, searchNodeName, STARTED),
            buildSearchCopy(indexMetadata, 2, searchNodeName, STARTED)
        );

        final double allocatedCpu = aboveShare.cpuDemand() + belowShare.cpuDemand() + unmeasuredShare.cpuDemand();
        final double allocatedThreads = aboveShare.threadDemand() + belowShare.threadDemand() + unmeasuredShare.threadDemand();
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(2));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(
            coverage.arsDeflection().get(searchNodeName),
            equalTo(
                new SearchLoadInputMetrics.ArsDeflection(
                    0d,
                    0d,
                    (deltaCpu + deltaCpu) / allocatedCpu,
                    (deltaThreads + deltaThreads) / allocatedThreads
                )
            )
        );
    }

    /**
     * When a search copy's reported demand matches an equal share of its shard, both the net and the absolute should be zero.
     */
    public void testInputCoverageDeflectionWhenMeasurementMatchesEqualShare() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand shardTotal = randomSearchCopyDemand();
        final SearchCopyDemand measured = equalShare(shardTotal, numberOfReplicas);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(searchNodeName, shardId), measured),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED)
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.arsDeflection().get(searchNodeName), equalTo(noDeflection()));
    }

    /**
     * Replicas that are still unassigned should stay in the configured replica count. Deflection should use that count, not the number
     * of copies that have actually started.
     */
    public void testInputCoverageDeflectionWithUnassignedReplicas() {
        final int numberOfReplicas = randomIntBetween(2, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchCopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final ShardRouting[] shards = new ShardRouting[numberOfReplicas + 1];
        shards[0] = buildPrimary(indexMetadata, 0, primaryNodeName);
        shards[1] = buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED);
        for (int replica = 1; replica < numberOfReplicas; replica++) {
            shards[replica + 1] = buildUnassignedSearchCopy(indexMetadata, 0);
        }

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(searchNodeName, shardId), measured),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            shards
        );

        final SearchCopyDemand configuredShare = equalShare(shardTotal, numberOfReplicas);
        assertThat(configuredShare, not(equalTo(equalShare(shardTotal, 1))));
        assertThat(coverage.arsDeflection().get(searchNodeName), equalTo(deflection(configuredShare, measured)));
    }

    /**
     * A relocating search copy should be counted once, on the node it is leaving, when that node has reported the copy's demand.
     * Demand reported for the copy that is still starting should be ignored.
     */
    public void testInputCoverageWithRelocatingSource() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String sourceNodeName = randomIdentifier();
        final String targetNodeName = randomValueOtherThan(sourceNodeName, ESTestCase::randomIdentifier);
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(sourceNodeName, targetNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        final SearchCopyDemand measured = randomSearchCopyDemand();
        final SearchCopyDemand shardTotal = retainedShardTotal(measured);
        final ShardRouting relocating = buildSearchCopy(indexMetadata, 0, sourceNodeName, STARTED).relocate(
            targetNodeName,
            randomLongBetween(0, 1_000),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(
                new ClusterInfo.NodeAndShard(sourceNodeName, shardId),
                measured,
                new ClusterInfo.NodeAndShard(targetNodeName, shardId),
                randomSearchCopyDemand()
            ),
            Map.of(sourceNodeName, randomNodeSearchCapacity(), targetNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, shardTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            relocating
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(sourceNodeName), equalTo(deflection(equalShare(shardTotal, numberOfReplicas), measured)));
        assertThat(coverage.arsDeflection(), not(hasKey(targetNodeName)));
    }

    /**
     * A search copy that is still starting, and is not the target of a relocation, should not be counted. Non search copies should
     * also be ignored. Demand reported for them should not change the metrics.
     */
    public void testInputCoverageIgnoresInitializingAndNonSearchCopies() {
        final IndexMetadata indexMetadata = buildIndexMetadata(2, 1);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId initializingShardId = new ShardId(indexMetadata.getIndex(), 0);
        final ShardId defaultShardId = new ShardId(indexMetadata.getIndex(), 1);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(
                new ClusterInfo.NodeAndShard(searchNodeName, initializingShardId),
                randomSearchCopyDemand(),
                new ClusterInfo.NodeAndShard(searchNodeName, defaultShardId),
                randomSearchCopyDemand()
            ),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, INITIALIZING),
            shardRoutingBuilder(defaultShardId, searchNodeName, false, STARTED).withRole(ShardRouting.Role.DEFAULT).build()
        );

        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * A search node with no shards that has not reported capacity should be counted as missing.
     * A search node that has reported capacity should not be considered missing, nor should an index node that has not reported capacity.
     */
    public void testInputCoverageWithMissingNodes() {
        final String missingNodeName = randomIdentifier();
        final String capacitatedNodeName = randomValueOtherThan(missingNodeName, ESTestCase::randomIdentifier);
        final String indexNodeName = randomValueOtherThanMany(
            Set.of(missingNodeName, capacitatedNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final IndexMetadata indexMetadata = buildIndexMetadata(1, 0);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(capacitatedNodeName, randomNodeSearchCapacity()),
            Map.of(),
            indexMetadata,
            Map.of(
                missingNodeName,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                capacitatedNodeName,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                indexNodeName,
                Set.of(DiscoveryNodeRole.INDEX_ROLE)
            ),
            buildPrimary(indexMetadata, 0, indexNodeName)
        );

        assertThat(coverage.nodesMissingCapacity(), equalTo(1));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    /**
     * A shard that has not reported any demand should be counted once.
     */
    public void testInputCoverageWithMissingShards() {
        final int numberOfReplicas = randomIntBetween(2, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(3, numberOfReplicas);
        final String unmeasuredNodeName = randomIdentifier();
        final String otherUnmeasuredNodeName = randomValueOtherThan(unmeasuredNodeName, ESTestCase::randomIdentifier);
        final String measuredNodeName = randomValueOtherThanMany(
            Set.of(unmeasuredNodeName, otherUnmeasuredNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final String primaryNodeName = randomValueOtherThanMany(
            Set.of(unmeasuredNodeName, otherUnmeasuredNodeName, measuredNodeName)::contains,
            ESTestCase::randomIdentifier
        );
        final ShardId measuredShardId = new ShardId(indexMetadata.getIndex(), 1);
        final ShardId divisorShardId = new ShardId(indexMetadata.getIndex(), 2);
        final SearchCopyDemand measured = positiveDemand();
        final SearchCopyDemand divisorTotal = positiveDemand();
        final SearchCopyDemand divisorShare = equalShare(divisorTotal, numberOfReplicas);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(measuredNodeName, measuredShardId), measured),
            Map.of(
                unmeasuredNodeName,
                randomNodeSearchCapacity(),
                otherUnmeasuredNodeName,
                randomNodeSearchCapacity(),
                measuredNodeName,
                randomNodeSearchCapacity()
            ),
            Map.of(divisorShardId, divisorTotal),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildPrimary(indexMetadata, 1, primaryNodeName),
            buildPrimary(indexMetadata, 2, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, unmeasuredNodeName, STARTED),
            buildSearchCopy(indexMetadata, 0, otherUnmeasuredNodeName, STARTED),
            buildSearchCopy(indexMetadata, 1, measuredNodeName, STARTED),
            buildSearchCopy(indexMetadata, 2, measuredNodeName, STARTED)
        );

        assertThat(coverage.shardsMissingDemand(), equalTo(2));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(3));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(1));
        assertThat(coverage.arsDeflection(), aMapWithSize(3));
        assertThat(
            coverage.arsDeflection().get(measuredNodeName),
            equalTo(
                new SearchLoadInputMetrics.ArsDeflection(
                    measured.cpuDemand() / divisorShare.cpuDemand(),
                    measured.threadDemand() / divisorShare.threadDemand(),
                    measured.cpuDemand() / divisorShare.cpuDemand(),
                    measured.threadDemand() / divisorShare.threadDemand()
                )
            )
        );
        assertThat(coverage.arsDeflection().get(unmeasuredNodeName), equalTo(noDeflection()));
        assertThat(coverage.arsDeflection().get(otherUnmeasuredNodeName), equalTo(noDeflection()));
    }

    /**
     * A shard that reported zero demand should not be considered missing.
     * A copy that has not reported its own demand should be charged an equal share
     */
    public void testInputCoverageWithZeroDemand() {
        final int numberOfReplicas = randomIntBetween(1, 6);
        final IndexMetadata indexMetadata = buildIndexMetadata(1, numberOfReplicas);
        final String searchNodeName = randomIdentifier();
        final String primaryNodeName = randomValueOtherThan(searchNodeName, ESTestCase::randomIdentifier);
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(),
            Map.of(searchNodeName, randomNodeSearchCapacity()),
            Map.of(shardId, new SearchCopyDemand(0d, 0d)),
            indexMetadata,
            indexRole(primaryNodeName),
            buildPrimary(indexMetadata, 0, primaryNodeName),
            buildSearchCopy(indexMetadata, 0, searchNodeName, STARTED)
        );

        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(1));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(1));
        assertThat(coverage.arsDeflection().get(searchNodeName), equalTo(noDeflection()));
    }

    /**
     * An index node, even one with a published search demand, is not a search node. Every coverage count should stay zero.
     * I don't think this can ever happen in practice, but a sanity check nonetheless
     */
    public void testInputCoverageWithNoSearchNodes() {
        final IndexMetadata indexMetadata = buildIndexMetadata(1, 0);
        final String indexNodeName = randomIdentifier();
        final ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);

        final SearchLoadInputMetrics.InputCoverage coverage = coverageOf(
            Map.of(new ClusterInfo.NodeAndShard(indexNodeName, shardId), randomSearchCopyDemand()),
            Map.of(),
            Map.of(shardId, randomSearchCopyDemand()),
            indexMetadata,
            indexRole(indexNodeName),
            buildPrimary(indexMetadata, 0, indexNodeName)
        );

        assertThat(coverage.nodesMissingCapacity(), equalTo(0));
        assertThat(coverage.copiesWithMeasuredDemand(), equalTo(0));
        assertThat(coverage.copiesWithoutMeasuredDemand(), equalTo(0));
        assertThat(coverage.shardsMissingDemand(), equalTo(0));
        assertThat(coverage.arsDeflection(), aMapWithSize(0));
    }

    public void testInputCoverageValidation() {
        final int nodesMissingCapacity = randomIntBetween(0, 1_000);
        final int copiesWithMeasuredDemand = randomIntBetween(0, 1_000);
        final int copiesWithoutMeasuredDemand = randomIntBetween(0, 1_000);
        final int shardsMissingDemand = randomIntBetween(0, 1_000);
        final Map<String, SearchLoadInputMetrics.ArsDeflection> deflection = new HashMap<>();
        deflection.put(
            randomIdentifier(),
            new SearchLoadInputMetrics.ArsDeflection(
                randomDoubleBetween(-1_000d, 1_000d, true),
                randomDoubleBetween(-1_000d, 1_000d, true),
                randomDoubleBetween(0d, 1_000d, true),
                randomDoubleBetween(0d, 1_000d, true)
            )
        );

        final SearchLoadInputMetrics.InputCoverage legal = new SearchLoadInputMetrics.InputCoverage(
            nodesMissingCapacity,
            copiesWithMeasuredDemand,
            copiesWithoutMeasuredDemand,
            shardsMissingDemand,
            deflection
        );
        assertThat(legal.nodesMissingCapacity(), equalTo(nodesMissingCapacity));
        assertThat(legal.copiesWithMeasuredDemand(), equalTo(copiesWithMeasuredDemand));
        assertThat(legal.copiesWithoutMeasuredDemand(), equalTo(copiesWithoutMeasuredDemand));
        assertThat(legal.shardsMissingDemand(), equalTo(shardsMissingDemand));
        assertThat(legal.arsDeflection(), equalTo(deflection));

        final int negativeNodes = randomIntBetween(-1_000, -1);
        final AssertionError nodesError = expectThrows(
            AssertionError.class,
            () -> new SearchLoadInputMetrics.InputCoverage(
                negativeNodes,
                copiesWithMeasuredDemand,
                copiesWithoutMeasuredDemand,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(nodesError.getMessage(), containsString("nodesMissingCapacity must be non-negative"));

        final int negativeMeasured = randomIntBetween(-1_000, -1);
        final AssertionError measuredError = expectThrows(
            AssertionError.class,
            () -> new SearchLoadInputMetrics.InputCoverage(
                nodesMissingCapacity,
                negativeMeasured,
                copiesWithoutMeasuredDemand,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(measuredError.getMessage(), containsString("copiesWithMeasuredDemand must be non-negative"));

        final int negativeEqualShare = randomIntBetween(-1_000, -1);
        final AssertionError equalShareError = expectThrows(
            AssertionError.class,
            () -> new SearchLoadInputMetrics.InputCoverage(
                nodesMissingCapacity,
                copiesWithMeasuredDemand,
                negativeEqualShare,
                shardsMissingDemand,
                deflection
            )
        );
        assertThat(equalShareError.getMessage(), containsString("copiesWithoutMeasuredDemand must be non-negative"));

        final int negativeMissingShards = randomIntBetween(-1_000, -1);
        final AssertionError missingShardsError = expectThrows(
            AssertionError.class,
            () -> new SearchLoadInputMetrics.InputCoverage(
                nodesMissingCapacity,
                copiesWithMeasuredDemand,
                copiesWithoutMeasuredDemand,
                negativeMissingShards,
                deflection
            )
        );
        assertThat(missingShardsError.getMessage(), containsString("shardsMissingDemand must be non-negative"));
    }

    public void testArsDeflectionValidation() {
        final double netCpuRatio = randomNegativeDouble();
        final double netThreadsRatio = randomDoubleBetween(-1_000d, 1_000d, true);
        final double absoluteCpuRatio = randomDoubleBetween(0d, 1_000d, true);
        final double absoluteThreadsRatio = randomDoubleBetween(0d, 1_000d, true);
        final SearchLoadInputMetrics.ArsDeflection legal = new SearchLoadInputMetrics.ArsDeflection(
            netCpuRatio,
            netThreadsRatio,
            absoluteCpuRatio,
            absoluteThreadsRatio
        );
        assertThat(legal.netCpuRatio(), equalTo(netCpuRatio));
        assertThat(legal.netThreadsRatio(), equalTo(netThreadsRatio));
        assertThat(legal.absoluteCpuRatio(), equalTo(absoluteCpuRatio));
        assertThat(legal.absoluteThreadsRatio(), equalTo(absoluteThreadsRatio));

        for (double invalid : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }) {
            final AssertionError netCpuError = expectThrows(
                AssertionError.class,
                () -> new SearchLoadInputMetrics.ArsDeflection(invalid, netThreadsRatio, absoluteCpuRatio, absoluteThreadsRatio)
            );
            assertThat(netCpuError.getMessage(), containsString("net cpu deflection must be finite"));

            final AssertionError netThreadError = expectThrows(
                AssertionError.class,
                () -> new SearchLoadInputMetrics.ArsDeflection(netCpuRatio, invalid, absoluteCpuRatio, absoluteThreadsRatio)
            );
            assertThat(netThreadError.getMessage(), containsString("net thread deflection must be finite"));

            final AssertionError absoluteCpuError = expectThrows(
                AssertionError.class,
                () -> new SearchLoadInputMetrics.ArsDeflection(netCpuRatio, netThreadsRatio, invalid, absoluteThreadsRatio)
            );
            assertThat(absoluteCpuError.getMessage(), containsString("absolute cpu deflection must be finite"));

            final AssertionError absoluteThreadError = expectThrows(
                AssertionError.class,
                () -> new SearchLoadInputMetrics.ArsDeflection(netCpuRatio, netThreadsRatio, absoluteCpuRatio, invalid)
            );
            assertThat(absoluteThreadError.getMessage(), containsString("absolute thread deflection must be finite"));
        }
    }

    private static SearchLoadInputMetrics.InputCoverage coverageOf(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        Map<String, Set<DiscoveryNodeRole>> nodeRoles,
        ShardRouting... shards
    ) {
        return SearchLoadInputMetrics.inputCoverage(
            clusterState(index, nodeRoles, shards),
            searchClusterInfo(demands, capacities, perShardDemands)
        );
    }

    /** The equal share of a shard's reported demand, using the configured number of replicas. */
    private static SearchCopyDemand equalShare(SearchCopyDemand total, int replicas) {
        return new SearchCopyDemand(total.cpuDemand() / replicas, total.threadDemand() / replicas);
    }

    /** Net and absolute gaps of one measured copy, each divided by that copy's equal share.  */
    private static SearchLoadInputMetrics.ArsDeflection deflection(SearchCopyDemand share, SearchCopyDemand measured) {
        return new SearchLoadInputMetrics.ArsDeflection(
            fraction(measured.cpuDemand() - share.cpuDemand(), share.cpuDemand()),
            fraction(measured.threadDemand() - share.threadDemand(), share.threadDemand()),
            fraction(Math.abs(measured.cpuDemand() - share.cpuDemand()), share.cpuDemand()),
            fraction(Math.abs(measured.threadDemand() - share.threadDemand()), share.threadDemand())
        );
    }

    private static SearchLoadInputMetrics.ArsDeflection noDeflection() {
        return new SearchLoadInputMetrics.ArsDeflection(0d, 0d, 0d, 0d);
    }

    private static double fraction(double numerator, double allocatedShare) {
        return allocatedShare == 0d ? 0d : numerator / allocatedShare;
    }

    private static SearchCopyDemand positiveDemand() {
        return new SearchCopyDemand(randomDoubleBetween(1d, 1_000d, true), randomDoubleBetween(1d, 1_000d, true));
    }

    private static Map<String, Set<DiscoveryNodeRole>> indexRole(String nodeId) {
        return Map.of(nodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE));
    }

    private static ShardRouting buildUnassignedSearchCopy(IndexMetadata index, int shard) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), null, false, UNASSIGNED).withRole(ShardRouting.Role.SEARCH_ONLY)
            .build();
    }

    /** Search demand plus disk totals, free bytes, and shard sizes that the assertions do not read. */
    private static ClusterInfo searchClusterInfo(
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> demands,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands
    ) {
        final String nodeId = randomIdentifier();
        final long totalBytes = randomLongBetween(1L, 1_000_000_000L);
        final long freeBytes = randomLongBetween(0L, totalBytes);
        final DiskUsage diskUsage = new DiskUsage(nodeId, randomIdentifier(), randomIdentifier(), totalBytes, freeBytes);
        return ClusterInfo.builder()
            .leastAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .mostAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .shardSizes(Map.of(randomIdentifier(), randomLongBetween(0L, totalBytes)))
            .searchCopyDemands(demands)
            .nodeSearchCapacities(capacities)
            .perShardDemands(perShardDemands)
            .build();
    }

    /** A shard total that is not the sum of the published copy demands. */
    private static SearchCopyDemand retainedShardTotal(SearchCopyDemand... copies) {
        double cpu = 1d;
        double threads = 1d;
        for (SearchCopyDemand copy : copies) {
            cpu += copy.cpuDemand();
            threads += copy.threadDemand();
        }
        return new SearchCopyDemand(cpu, threads);
    }

    private static ClusterState clusterState(IndexMetadata index, ShardRouting... shards) {
        return clusterState(index, Map.of(), shards);
    }

    private static ClusterState clusterState(IndexMetadata index, Map<String, Set<DiscoveryNodeRole>> nodeRoles, ShardRouting... shards) {
        final Set<String> nodeIds = new HashSet<>(nodeRoles.keySet());
        for (ShardRouting shard : shards) {
            if (shard.currentNodeId() != null) {
                nodeIds.add(shard.currentNodeId());
            }
            if (shard.relocatingNodeId() != null) {
                nodeIds.add(shard.relocatingNodeId());
            }
        }
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (String nodeId : nodeIds) {
            final Set<DiscoveryNodeRole> roles = nodeRoles.getOrDefault(nodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE));
            nodes.add(DiscoveryNodeUtils.builder(nodeId).name(nodeId).roles(roles).build());
        }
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

    private static IndexMetadata buildIndexMetadata(int shards, int replicas) {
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

    /** A finite value strictly below zero. */
    private static double randomNegativeDouble() {
        return randomDoubleBetween(-1_000d, 0d, true);
    }

    private static NodeSearchCapacity randomNodeSearchCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }
}
