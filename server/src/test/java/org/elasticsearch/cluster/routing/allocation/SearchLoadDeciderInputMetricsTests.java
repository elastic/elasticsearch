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
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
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
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SearchLoadDeciderInputMetricsTests extends ESTestCase {

    /**
     * Two search nodes have reported their own demand and their capacity. Both copies should be charged that measurement.
     */
    public void testSearchNodesReportingDemand() {
        final Fixture fixture = measuredSearchNodes(2);

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        fixture.registry.getRecorder().collect();

        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME)
            ),
            equalTo(0L)
        );
        assertThat(
            onlyCount(
                measurements(
                    fixture,
                    InstrumentType.LONG_ASYNC_GAUGE,
                    SearchLoadDeciderInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME
                )
            ),
            equalTo(2L)
        );
        assertThat(
            onlyCount(
                measurements(
                    fixture,
                    InstrumentType.LONG_ASYNC_GAUGE,
                    SearchLoadDeciderInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME
                )
            ),
            equalTo(0L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME)
            ),
            equalTo(0L)
        );

        final List<Measurement> cpu = deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME);
        final List<Measurement> threads = deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_THREADS_METRIC_NAME);
        assertThat(cpu, hasSize(2));
        assertThat(threads, hasSize(2));
        for (MeasuredNode searchNode : fixture.searchNodes) {
            assertDeflection(cpu, searchNode.node, cpuDeflection(fixture.shardTotal, fixture.replicas, searchNode.measured));
            assertDeflection(threads, searchNode.node, threadDeflection(fixture.shardTotal, fixture.replicas, searchNode.measured));
        }
        assertThat(nodeIds(cpu), not(hasItem(fixture.indexNode.getId())));
        assertThat(nodeIds(threads), not(hasItem(fixture.indexNode.getId())));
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
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME)
            ),
            equalTo(1L)
        );
        assertThat(
            onlyCount(
                measurements(
                    fixture,
                    InstrumentType.LONG_ASYNC_GAUGE,
                    SearchLoadDeciderInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME
                )
            ),
            equalTo(1L)
        );
        assertThat(
            onlyCount(
                measurements(
                    fixture,
                    InstrumentType.LONG_ASYNC_GAUGE,
                    SearchLoadDeciderInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME
                )
            ),
            equalTo(0L)
        );
        assertThat(
            onlyCount(
                measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME)
            ),
            equalTo(1L)
        );
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_THREADS_METRIC_NAME), empty());
    }

    /** A second look of the same update records nothing */
    public void testMetricsShouldNotChangeWithinSameClusterInfo() {
        final Fixture fixture = randomBoolean() ? measuredSearchNodes(0) : measuredSearchNodes(1);

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        fixture.registry.getRecorder().collect();
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            hasSize(1)
        );

        fixture.registry.getRecorder().resetCalls();
        fixture.registry.getRecorder().collect();

        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(
                fixture,
                InstrumentType.LONG_ASYNC_GAUGE,
                SearchLoadDeciderInputMetrics.COPIES_WITHOUT_MEASURED_DEMAND_METRIC_NAME
            ),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.SHARDS_MISSING_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_THREADS_METRIC_NAME), empty());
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
        assertThat(nodeIds(deflection(first, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME)), hasItem(removed.node.getId()));

        first.registry.getRecorder().resetCalls();
        final Fixture second = measuredSearchNode(first.clusterService, first.registry, first.metrics, kept.node);
        when(first.clusterService.state()).thenReturn(second.state);
        first.metrics.onNewInfo(second.clusterInfo);
        first.registry.getRecorder().collect();

        final List<Measurement> cpu = deflection(first, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME);
        assertThat(nodeIds(cpu), not(hasItem(removed.node.getId())));
        assertThat(cpu, hasSize(1));
        assertDeflection(cpu, kept.node, cpuDeflection(second.shardTotal, second.replicas, second.searchNodes.getFirst().measured));
        assertThat(
            onlyCount(
                measurements(first, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME)
            ),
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
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.NODES_MISSING_CAPACITY_METRIC_NAME),
            empty()
        );
        assertThat(
            measurements(fixture, InstrumentType.LONG_ASYNC_GAUGE, SearchLoadDeciderInputMetrics.COPIES_WITH_MEASURED_DEMAND_METRIC_NAME),
            empty()
        );
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_CPU_METRIC_NAME), empty());
        assertThat(deflection(fixture, SearchLoadDeciderInputMetrics.ARS_DEFLECTION_THREADS_METRIC_NAME), empty());
    }

    /**
     * A newer update that arrives while the first reading is still being written down waits.
     */
    public void testNewerUpdateArrivesWhileRecordingTheFirstReading() {
        final Fixture fixture = measuredSearchNodes(1);
        final MeasuredNode searchNode = fixture.searchNodes.getFirst();
        final SearchCopyDemand replacement = new SearchCopyDemand(
            randomValueOtherThan(searchNode.measured.cpuDemand(), () -> randomDoubleBetween(0d, 1_000d, true)),
            randomDoubleBetween(0d, 1_000d, true)
        );
        final ClusterInfo later = ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(searchNode.node.getId(), fixture.shardId), replacement))
            .nodeSearchCapacities(fixture.capacities)
            .perShardDemands(Map.of(fixture.shardId, fixture.shardTotal))
            .build();
        final double firstCpu = cpuDeflection(fixture.shardTotal, fixture.replicas, searchNode.measured);
        final double laterCpu = cpuDeflection(fixture.shardTotal, fixture.replicas, replacement);
        assertThat(firstCpu, not(equalTo(laterCpu)));

        fixture.metrics.onNewInfo(fixture.clusterInfo);
        final List<Recorded> cpu = new ArrayList<>();
        fixture.metrics.recordCpuDeflection((value, attributes) -> cpu.add(new Recorded(value, attributes)));

        fixture.metrics.onNewInfo(later);
        final List<Recorded> threads = new ArrayList<>();
        fixture.metrics.recordThreadsDeflection((value, attributes) -> threads.add(new Recorded(value, attributes)));

        assertThat(cpu, hasSize(1));
        assertThat(cpu.getFirst().value, equalTo(firstCpu));
        assertThat(threads, hasSize(1));
        assertThat(threads.getFirst().value, equalTo(threadDeflection(fixture.shardTotal, fixture.replicas, searchNode.measured)));
    }

    private Fixture measuredSearchNodes(int startedCopies) {
        final RecordingMeterRegistry registry = new RecordingMeterRegistry();
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.lifecycleState()).thenReturn(Lifecycle.State.STARTED);
        final SearchLoadDeciderInputMetrics metrics = new SearchLoadDeciderInputMetrics(registry, clusterService);
        return measuredSearchNode(clusterService, registry, metrics, startedCopies, null);
    }

    /** One search copy that has reported demand, on a node kept from an earlier reading, using the same publisher. */
    private Fixture measuredSearchNode(
        ClusterService clusterService,
        RecordingMeterRegistry registry,
        SearchLoadDeciderInputMetrics metrics,
        DiscoveryNode kept
    ) {
        return measuredSearchNode(clusterService, registry, metrics, 1, kept);
    }

    private Fixture measuredSearchNode(
        ClusterService clusterService,
        RecordingMeterRegistry registry,
        SearchLoadDeciderInputMetrics metrics,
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
            final SearchCopyDemand measured = randomDemand();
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
        final SearchCopyDemand shardTotal = randomDemand();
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
        final SearchLoadDeciderInputMetrics metrics = new SearchLoadDeciderInputMetrics(registry, clusterService);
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

    private static SearchCopyDemand randomDemand() {
        return new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true));
    }

    private static NodeSearchCapacity randomCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }

    private static double cpuDeflection(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        return total.cpuDemand() / replicas - measured.cpuDemand();
    }

    private static double threadDeflection(SearchCopyDemand total, int replicas, SearchCopyDemand measured) {
        return total.threadDemand() / replicas - measured.threadDemand();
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
        SearchLoadDeciderInputMetrics metrics,
        ClusterState state,
        ClusterInfo clusterInfo,
        DiscoveryNode indexNode,
        List<MeasuredNode> searchNodes,
        ShardId shardId,
        SearchCopyDemand shardTotal,
        int replicas,
        Map<String, NodeSearchCapacity> capacities
    ) {}
}
