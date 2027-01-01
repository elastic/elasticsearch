/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.DiskUsage;
import org.elasticsearch.cluster.NodeSearchCapacity;
import org.elasticsearch.cluster.NodeSearchLoadCalculator;
import org.elasticsearch.cluster.SearchCopyDemand;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.MoveReason;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.hamcrest.CoreMatchers.equalTo;

public class RoutingAllocationTests extends ESTestCase {

    public void testMaxShardWriteLoadProportionForNode_SingleShard() {
        final var indexName = randomIdentifier();
        final var clusterState = ClusterStateCreationUtils.state(indexName, 1, 1);
        final var shard0 = clusterState.routingTable(ProjectId.DEFAULT).index(indexName).shard(0).shardId();

        // only shard means 1.0
        expectMaxShardWriteLoadProportion(clusterState, Map.of(shard0, randomDoubleBetween(0.001, 20.0, false)), 1.0);

        // inexplicably not in map means 0.0
        expectMaxShardWriteLoadProportion(clusterState, Map.of(), 0.0);

        // only shard in map, with zero load
        expectMaxShardWriteLoadProportion(clusterState, Map.of(shard0, 0.0), 0.0);

        // not-only shard in map, with 0 load
        expectMaxShardWriteLoadProportion(
            clusterState,
            Map.of(shard0, 0.0, new ShardId(randomIdentifier(), randomUUID(), 0), randomDoubleBetween(0.0001, 20.0, true)),
            0.0
        );
    }

    public void testMaxShardWriteLoadProportionForNode_MultipleShards() {
        final var indexName = randomIdentifier();
        final var clusterState = ClusterStateCreationUtils.state(indexName, 1, 2);
        final var shard0 = clusterState.routingTable(ProjectId.DEFAULT).index(indexName).shard(0).shardId();
        final var shard1 = clusterState.routingTable(ProjectId.DEFAULT).index(indexName).shard(1).shardId();

        double shard0Load = randomDoubleBetween(0.0001, 10.0, true);
        double shard1Load = randomDoubleBetween(shard0Load, 20.0, false);

        // picks the biggest one
        expectMaxShardWriteLoadProportion(
            clusterState,
            Map.of(shard0, shard0Load, shard1, shard1Load),
            shard1Load / (shard0Load + shard1Load)
        );

        // both zero
        expectMaxShardWriteLoadProportion(clusterState, Map.of(shard0, 0.0, shard1, 0.0), 0.0);

        // not in map
        expectMaxShardWriteLoadProportion(clusterState, Map.of(), 0.0);

        // one in map
        expectMaxShardWriteLoadProportion(clusterState, Map.of(shard0, 0.0), 0.0);

        // one shard has 100% of the load
        expectMaxShardWriteLoadProportion(
            clusterState,
            randomBoolean()
                ? Map.of(shard0, randomDoubleBetween(0.0001, 10.0, true), shard1, 0.0)
                : Map.of(shard0, randomDoubleBetween(0.0001, 10.0, true)),
            1.0
        );

        // totally random map entry
        expectMaxShardWriteLoadProportion(
            clusterState,
            Map.of(new ShardId(randomIndexName(), randomUUID(), 0), randomDoubleBetween(0.0001, 20.0, true)),
            0.0
        );
    }

    /** The resolver is bound to the original ClusterInfo, so a replacement must not change either demand source. */
    public void testSimulatedClusterInfoMustNotChangeSourceMetrics() {
        final IndexMetadata index = indexWithReplicas(randomIntBetween(1, 3), 2);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final var nodeAndShard = new ClusterInfo.NodeAndShard(randomIdentifier(), shardId);
        final SearchCopyDemand perShardDemand = new SearchCopyDemand(10d, 4d);
        final SearchCopyDemand copyDemand = new SearchCopyDemand(3d, 1d);
        final RoutingAllocation allocation = TestRoutingAllocationFactory.forClusterState(clusterState(index))
            .clusterInfo(clusterInfo(Map.of(shardId, perShardDemand), Map.of(nodeAndShard, copyDemand)))
            .build()
            .mutableCloneForSimulation();

        // identical source metrics are accepted
        allocation.setSimulatedClusterInfo(clusterInfo(Map.of(shardId, perShardDemand), Map.of(nodeAndShard, copyDemand)));

        final SearchCopyDemand different = randomValueOtherThanMany(
            demand -> demand.equals(perShardDemand) || demand.equals(copyDemand),
            () -> new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true))
        );
        expectThrows(
            AssertionError.class,
            () -> allocation.setSimulatedClusterInfo(clusterInfo(Map.of(shardId, different), Map.of(nodeAndShard, copyDemand)))
        );
        expectThrows(
            AssertionError.class,
            () -> allocation.setSimulatedClusterInfo(clusterInfo(Map.of(shardId, perShardDemand), Map.of(nodeAndShard, different)))
        );
    }

    public void testDecisionPopulatesLabelForInterestingDecisionsWhenNotDebugging() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).build();
        final var label = randomIdentifier();
        for (Decision decision : new Decision[] { Decision.NO, Decision.NOT_PREFERRED }) {
            final var result = (Decision.Single) routingAllocation.decision(decision, label, "reason [%s]", "param");
            assertThat(result.type(), equalTo(decision.type()));
            assertThat(result.label(), equalTo(label));
            assertNull(result.getExplanation());
            assertSame(result, routingAllocation.decision(decision, label, "reason [%s]", "param"));
        }
    }

    public void testDecisionIsNotLabelledWhenPreservationDisabled() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).preserveDecisionLabels(false).build();
        for (Decision decision : new Decision[] { Decision.NO, Decision.NOT_PREFERRED }) {
            assertSame(decision, routingAllocation.decision(decision, randomIdentifier(), "reason"));
        }
    }

    public void testDecisionDoesNotLabelUninterestingDecisionsWhenNotDebugging() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).build();
        assertSame(Decision.YES, routingAllocation.decision(Decision.YES, randomIdentifier(), "reason"));
        assertSame(Decision.THROTTLE, routingAllocation.decision(Decision.THROTTLE, randomIdentifier(), "reason"));
    }

    public void testDecisionBypassesCacheWhenDebugging() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).build();
        routingAllocation.debugDecision(true);
        final var label = randomIdentifier();
        final var result = (Decision.Single) routingAllocation.decision(Decision.NO, label, "reason [%s]", "param");
        assertThat(result.label(), equalTo(label));
        assertThat(result.getExplanation(), equalTo("reason [param]"));
        assertNotSame(result, routingAllocation.decision(Decision.NO, label, "reason [%s]", "param"));
    }

    public void testInlineShardStarterCanBeSetWhenSimulating() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).build().mutableCloneForSimulation();
        final UnaryOperator<ShardRouting> starter = UnaryOperator.identity();
        routingAllocation.setInlineShardStarter(starter);
        assertSame(starter, routingAllocation.inlineShardStarter());
    }

    public void testInlineShardStarterCannotBeSetWhenNotSimulating() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).build();
        assertFalse(routingAllocation.isSimulating());
        expectThrows(AssertionError.class, () -> routingAllocation.setInlineShardStarter(UnaryOperator.identity()));
    }

    /**
     * Replacing the simulated cluster info with a new capacity drops the cached search load. The charge stays the measured demand,
     * and utilization is that demand divided by the new capacity.
     */
    public void testSimulatedClusterInfoReplacesSearchLoad() {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final IndexMetadata index = indexWithReplicas(1, 1);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final double cpuDemand = randomDoubleBetween(0.2d, 2d, true);
        final double threadDemand = randomDoubleBetween(0.05d, 0.5d, true);
        final SearchCopyDemand searchCopyDemand = new SearchCopyDemand(cpuDemand, threadDemand);
        final NodeSearchCapacity capacityBefore = randomCapacity();
        final double cpuCapacityAfter = randomValueOtherThan(capacityBefore.nodeCompute(), () -> randomDoubleBetween(1d, 8d, true));
        final NodeSearchCapacity capacityAfter = new NodeSearchCapacity(cpuCapacityAfter, capacityBefore.threadBudget());
        final RoutingAllocation allocation = searchAllocation(
            searchNodeId,
            indexNodeId,
            index,
            clusterInfoWithMeasurement(searchNodeId, shardId, searchCopyDemand, capacityBefore),
            searchCopy(index, searchNodeId, STARTED)
        ).mutableCloneForSimulation();

        final NodeSearchLoadCalculator.NodeLoad searchLoadBeforeClusterInfoChange = allocation.searchNodeLoad(searchNodeId);
        assertThat(searchLoadBeforeClusterInfoChange.cpuCharge(), equalTo(cpuDemand));
        assertThat(searchLoadBeforeClusterInfoChange.utilCpu(), equalTo(cpuDemand / capacityBefore.nodeCompute()));
        assertNotNull(allocation.searchLoadCalculation);

        allocation.setSimulatedClusterInfo(clusterInfoWithMeasurement(searchNodeId, shardId, searchCopyDemand, capacityAfter));

        assertNull(allocation.searchLoadCalculation);
        final NodeSearchLoadCalculator.NodeLoad searchLoadAfterClusterInfoChange = allocation.searchNodeLoad(searchNodeId);
        assertThat(searchLoadAfterClusterInfoChange.cpuCharge(), equalTo(cpuDemand));
        assertThat(searchLoadAfterClusterInfoChange.threadCharge(), equalTo(threadDemand));
        assertThat(searchLoadAfterClusterInfoChange.utilCpu(), equalTo(cpuDemand / cpuCapacityAfter));
    }

    /**
     * A simulated cluster info with the same search capacities keeps the cached calculation. Starting a relocating search copy still
     * updates that calculation.
     */
    public void testSetSimulatedClusterInfoDoesNotReplaceSearchCapacitiesWhenIdentical() {
        final String sourceSearchNodeId = randomIdentifier();
        final String targetSearchNodeId = randomValueOtherThan(sourceSearchNodeId, ESTestCase::randomIdentifier);
        final String indexNodeId = randomValueOtherThanMany(
            Set.of(sourceSearchNodeId, targetSearchNodeId)::contains,
            ESTestCase::randomIdentifier
        );
        final IndexMetadata index = indexWithReplicas(1, randomIntBetween(1, 3));
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand measuredSearchCopyDemand = new SearchCopyDemand(
            randomDoubleBetween(0.2d, 2d, true),
            randomDoubleBetween(0.05d, 0.5d, true)
        );
        final SearchCopyDemand perShardDemand = new SearchCopyDemand(
            randomDoubleBetween(0.2d, 4d, true),
            randomDoubleBetween(0.05d, 1d, true)
        );
        final NodeSearchCapacity sourceCapacity = randomCapacity();
        final NodeSearchCapacity targetCapacity = randomCapacity();
        final ClusterInfo original = clusterInfoWithCapacities(
            shardId,
            perShardDemand,
            Map.of(new ClusterInfo.NodeAndShard(sourceSearchNodeId, shardId), measuredSearchCopyDemand),
            Map.of(sourceSearchNodeId, sourceCapacity, targetSearchNodeId, targetCapacity)
        );
        final RoutingAllocation allocation = searchAllocation(
            sourceSearchNodeId,
            indexNodeId,
            index,
            original,
            searchCopy(index, sourceSearchNodeId, STARTED),
            targetSearchNodeId
        ).mutableCloneForSimulation();

        assertNotNull(allocation.searchNodeLoad(sourceSearchNodeId));
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation calculation = allocation.searchLoadCalculation;

        final ClusterInfo sameCapacities = clusterInfoWithCapacities(
            shardId,
            perShardDemand,
            Map.of(new ClusterInfo.NodeAndShard(sourceSearchNodeId, shardId), measuredSearchCopyDemand),
            Map.of(sourceSearchNodeId, sourceCapacity, targetSearchNodeId, targetCapacity)
        );
        assertNotSame(original.getNodeSearchCapacities(), sameCapacities.getNodeSearchCapacities());
        allocation.setSimulatedClusterInfo(sameCapacities);

        assertSame(calculation, allocation.searchLoadCalculation);

        allocation.routingNodes()
            .relocateShard(
                allocation.routingNodes().node(sourceSearchNodeId).getByShardId(shardId),
                targetSearchNodeId,
                0L,
                MoveReason.CANNOT_REMAIN,
                allocation.changes(),
                RecoveryPriority.RELOCATION_CAN_REMAIN_NO
            );
        allocation.routingNodes()
            .startShard(allocation.routingNodes().node(targetSearchNodeId).getByShardId(shardId), allocation.changes(), 0L);

        assertSame(calculation, allocation.searchLoadCalculation);
        assertThat(
            allocation.searchNodeLoad(targetSearchNodeId).cpuCharge(),
            equalTo(perShardDemand.cpuDemand() / index.getNumberOfReplicas())
        );
        assertSearchLoadMatchesFreshCalculation(allocation);
    }

    /**
     * Starting a search copy should update the cached calculation in place.
     * Starting a relocation should keep the cache, and the source node should stay charged.
     * Starting the relocation target keeps that calculation, clears the source, and charges the target once.
     */
    public void testSearchLoadOnStartAndRelocation() {
        final String sourceSearchNodeId = randomIdentifier();
        final String targetSearchNodeId = randomValueOtherThan(sourceSearchNodeId, ESTestCase::randomIdentifier);
        final String indexNodeId = randomValueOtherThanMany(
            Set.of(sourceSearchNodeId, targetSearchNodeId)::contains,
            ESTestCase::randomIdentifier
        );
        final IndexMetadata index = indexWithReplicas(1, 1);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final double measuredCpuDemand = randomDoubleBetween(0.2d, 2d, true);
        final double measuredThreadDemand = randomDoubleBetween(0.05d, 0.5d, true);
        final SearchCopyDemand measuredSearchCopyDemand = new SearchCopyDemand(measuredCpuDemand, measuredThreadDemand);
        final MutableRoutingAllocation allocation = (MutableRoutingAllocation) searchAllocation(
            sourceSearchNodeId,
            indexNodeId,
            index,
            clusterInfoWithMeasurement(sourceSearchNodeId, shardId, measuredSearchCopyDemand, randomCapacity()),
            searchCopy(index, sourceSearchNodeId, INITIALIZING),
            targetSearchNodeId
        );

        assertNull(allocation.searchNodeLoad(sourceSearchNodeId));
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation searchLoadCalculationBeforeShardStart =
            allocation.searchLoadCalculation;
        assertNotNull(searchLoadCalculationBeforeShardStart);

        final RoutingNode sourceRoutingNode = allocation.routingNodes().node(sourceSearchNodeId);
        allocation.routingNodes().startShard(sourceRoutingNode.getByShardId(shardId), allocation.changes(), 0L);

        assertSame(searchLoadCalculationBeforeShardStart, allocation.searchLoadCalculation);
        assertThat(allocation.searchNodeLoad(sourceSearchNodeId).cpuCharge(), equalTo(measuredCpuDemand));
        assertThat(allocation.searchNodeLoad(sourceSearchNodeId).threadCharge(), equalTo(measuredThreadDemand));

        allocation.routingNodes()
            .relocateShard(
                allocation.routingNodes().node(sourceSearchNodeId).getByShardId(shardId),
                targetSearchNodeId,
                0L,
                MoveReason.CANNOT_REMAIN,
                allocation.changes(),
                RecoveryPriority.RELOCATION_CAN_REMAIN_NO
            );

        assertSame(searchLoadCalculationBeforeShardStart, allocation.searchLoadCalculation);
        assertThat(allocation.searchNodeLoad(sourceSearchNodeId).cpuCharge(), equalTo(measuredCpuDemand));
        assertThat(allocation.searchNodeLoad(sourceSearchNodeId).threadCharge(), equalTo(measuredThreadDemand));
        assertNull(allocation.searchNodeLoad(targetSearchNodeId));

        allocation.routingNodes()
            .startShard(allocation.routingNodes().node(targetSearchNodeId).getByShardId(shardId), allocation.changes(), 0L);

        assertSame(searchLoadCalculationBeforeShardStart, allocation.searchLoadCalculation);
        assertNull(allocation.searchNodeLoad(sourceSearchNodeId));
        assertThat(allocation.searchNodeLoad(targetSearchNodeId).cpuCharge(), equalTo(measuredCpuDemand));
        assertThat(allocation.searchNodeLoad(targetSearchNodeId).threadCharge(), equalTo(measuredThreadDemand));
    }

    public void testInlineShardStarterCannotBeSetOnImmutableAllocation() {
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(
            ClusterStateCreationUtils.state(randomIdentifier(), 1, 1)
        ).immutable();
        expectThrows(AssertionError.class, () -> routingAllocation.setInlineShardStarter(UnaryOperator.identity()));
    }

    private void expectMaxShardWriteLoadProportion(ClusterState clusterState, Map<ShardId, Double> clusterInfoWriteLoads, double expected) {
        final var node0 = clusterState.getRoutingNodes().node("node_0");
        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .clusterInfo(ClusterInfo.builder().shardWriteLoads(clusterInfoWriteLoads).build())
            .build();
        assertThat(routingAllocation.maxShardWriteLoadProportionForNode(node0), equalTo(expected));
    }

    private static RoutingAllocation searchAllocation(
        String searchNodeId,
        String indexNodeId,
        IndexMetadata index,
        ClusterInfo clusterInfo,
        ShardRouting searchCopy,
        String... extraSearchNodeIds
    ) {
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder(searchNodeId).name(searchNodeId).roles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)).build())
            .add(DiscoveryNodeUtils.builder(indexNodeId).name(indexNodeId).roles(Set.of(DiscoveryNodeRole.INDEX_ROLE)).build());
        for (String extraSearchNodeId : extraSearchNodeIds) {
            nodes.add(
                DiscoveryNodeUtils.builder(extraSearchNodeId).name(extraSearchNodeId).roles(Set.of(DiscoveryNodeRole.SEARCH_ROLE)).build()
            );
        }
        final IndexRoutingTable indexRouting = IndexRoutingTable.builder(index.getIndex())
            .addShard(
                shardRoutingBuilder(new ShardId(index.getIndex(), 0), indexNodeId, true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY)
                    .build()
            )
            .addShard(searchCopy)
            .build();
        final ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes.build())
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting))
            .build();
        return TestRoutingAllocationFactory.forClusterState(state).clusterInfo(clusterInfo).mutable();
    }

    private static ShardRouting searchCopy(IndexMetadata index, String nodeId, org.elasticsearch.cluster.routing.ShardRoutingState state) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), 0), nodeId, false, state).withRole(ShardRouting.Role.SEARCH_ONLY).build();
    }

    private static void assertSearchLoadMatchesFreshCalculation(RoutingAllocation allocation) {
        final NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation fresh =
            new NodeSearchLoadCalculator.IncrementalRoutingNodeSearchLoadCalculation(
                allocation.routingNodes(),
                allocation.clusterInfo().getNodeSearchCapacities(),
                allocation.searchCopyDemandResolver()
            );
        for (RoutingNode node : allocation.routingNodes()) {
            final NodeSearchLoadCalculator.NodeLoad expected = fresh.nodeLoad(node.nodeId());
            if (expected == null) {
                assertNull(allocation.searchNodeLoad(node.nodeId()));
            } else {
                assertThat(allocation.searchNodeLoad(node.nodeId()), equalTo(expected));
            }
        }
    }

    private static ClusterInfo clusterInfoWithCapacities(
        ShardId shardId,
        SearchCopyDemand perShardDemand,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeSearchCapacity> capacities
    ) {
        return ClusterInfo.builder()
            .searchCopyDemands(searchCopyDemands)
            .nodeSearchCapacities(capacities)
            .perShardDemands(Map.of(shardId, perShardDemand))
            .build();
    }

    private static ClusterInfo clusterInfoWithMeasurement(
        String nodeId,
        ShardId shardId,
        SearchCopyDemand measuredSearchCopyDemand,
        NodeSearchCapacity capacity
    ) {
        return ClusterInfo.builder()
            .searchCopyDemands(Map.of(new ClusterInfo.NodeAndShard(nodeId, shardId), measuredSearchCopyDemand))
            .nodeSearchCapacities(Map.of(nodeId, capacity))
            .perShardDemands(Map.of(shardId, measuredSearchCopyDemand))
            .build();
    }

    private static NodeSearchCapacity randomCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(1d, 8d, true), randomDoubleBetween(1d, 8d, true));
    }

    private static IndexMetadata indexWithReplicas(int shards, int replicas) {
        return IndexMetadata.builder(randomIdentifier()).settings(indexSettings(IndexVersion.current(), shards, replicas)).build();
    }

    private static ClusterState clusterState(IndexMetadata index) {
        return ClusterState.builder(ClusterName.DEFAULT).metadata(Metadata.builder().put(index, false)).build();
    }

    /** Disk totals, free bytes, and a shard size are present and unused by the assertions. */
    private static ClusterInfo clusterInfo(
        Map<ShardId, SearchCopyDemand> perShardDemands,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands
    ) {
        final String nodeId = randomIdentifier();
        final long totalBytes = randomLongBetween(1L, 1_000_000_000L);
        final long freeBytes = randomLongBetween(0L, totalBytes);
        final DiskUsage diskUsage = new DiskUsage(nodeId, randomIdentifier(), randomIdentifier(), totalBytes, freeBytes);
        return ClusterInfo.builder()
            .leastAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .mostAvailableSpaceUsage(Map.of(nodeId, diskUsage))
            .shardSizes(Map.of(randomIdentifier(), randomLongBetween(0L, totalBytes)))
            .perShardDemands(perShardDemands)
            .searchCopyDemands(searchCopyDemands)
            .build();
    }
}
