/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import org.elasticsearch.cluster.NodeSearchLoadCalculator.NodeLoad;
import org.elasticsearch.cluster.NodeSearchLoadCalculator.NodeSearchLoads;
import org.elasticsearch.cluster.NodeSearchLoadCalculator.PerReplicaDemand;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings;
import org.elasticsearch.cluster.routing.allocation.TestRoutingAllocationFactory;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.cluster.routing.allocation.decider.SearchLoadConstraintDecider;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;

import java.util.Map;

import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_CPU_THRESHOLD_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_ENABLED_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_THREAD_THRESHOLD_SETTING;
import static org.hamcrest.Matchers.equalTo;

/**
 * The search load decider allows a shard onto a node only when the node's search CPU and thread load, plus that shard's
 * charge, stay under both thresholds. Otherwise the node is not preferred. It does not forbid the allocation.
 */
public class SearchLoadConstraintDeciderTests extends ESAllocationTestCase {

    /**
     * Tests that a disabled decider allows the shard even when the node's search load is already at the CPU threshold.
     */
    public void testDisabledDeciderAllowsAllocationAtTheCpuThreshold() {
        final Fixture fixture = newFixture();
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId), new SearchCopyDemand(0.9, 0d)),
            Map.of(fixture.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of()
        );

        assertThat(canAllocate(Settings.EMPTY, fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that a node with no search-load entry is allowed, including when it has capacity and the shard's demand is large.
     */
    public void testCanAllocateWhenTheTargetHasNoSearchLoad() {
        final Fixture fixture = newFixture();
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, randomNodeSearchCapacity()),
            Map.of(
                new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId),
                new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true))
            ),
            Map.of(),
            Map.of()
        );

        assertThat(canAllocate(enabledSettings(cpuThreshold, threadThreshold), fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that a node with search load but no search capacity is allowed.
     */
    public void testCanAllocateWhenTheTargetHasNoSearchCapacity() {
        final Fixture fixture = newFixture();
        final double cpuCharge = randomDoubleBetween(0d, 1_000d, true);
        final double threadCharge = randomDoubleBetween(0d, 1_000d, true);
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(),
            Map.of(
                new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId),
                new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true))
            ),
            Map.of(fixture.targetNodeName, new NodeLoad(cpuCharge, threadCharge, null, null)),
            Map.of()
        );

        assertThat(canAllocate(enabledSettings(), fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that the node is allowed when the measured demand on that node keeps both CPU and threads under their thresholds.
     */
    public void testCanAllocateWhenMeasuredDemandStaysUnderBothThresholds() {
        final Fixture fixture = newFixture();
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final NodeSearchCapacity capacity = randomNodeSearchCapacity();
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, capacity),
            Map.of(
                new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId),
                new SearchCopyDemand(
                    chargeUnder(capacity.nodeCompute(), cpuThreshold),
                    chargeUnder(capacity.threadBudget(), threadThreshold)
                )
            ),
            Map.of(
                fixture.targetNodeName,
                nodeLoad(
                    chargeUnder(capacity.nodeCompute(), cpuThreshold),
                    chargeUnder(capacity.threadBudget(), threadThreshold),
                    capacity.nodeCompute(),
                    capacity.threadBudget()
                )
            ),
            Map.of()
        );

        assertThat(canAllocate(enabledSettings(cpuThreshold, threadThreshold), fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that a measurement for this shard on the target node is the charge that is added, even when the shard's
     * per-replica demand would decide the other way.
     */
    public void testCanAllocateUsesTheMeasuredDemandInsteadOfThePerReplicaDemand() {
        final Fixture fixture = newFixture();
        final NodeSearchCapacity capacity = new NodeSearchCapacity(1d, 1d);
        final ClusterInfo measuredUnder = clusterInfo(
            Map.of(fixture.targetNodeName, capacity),
            Map.of(new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId), new SearchCopyDemand(0.1, 0.1)),
            Map.of(fixture.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of(fixture.shardId, new PerReplicaDemand(randomDoubleBetween(0.9, 1_000d, true), randomDoubleBetween(1d, 1_000d, true)))
        );

        // The measurement stays under both thresholds. The per-replica demand does not.
        assertThat(canAllocate(enabledSettings(), fixture, measuredUnder).type(), equalTo(Decision.Type.YES));

        final ClusterInfo measuredOver = clusterInfo(
            Map.of(fixture.targetNodeName, capacity),
            Map.of(
                new ClusterInfo.NodeAndShard(fixture.targetNodeName, fixture.shardId),
                new SearchCopyDemand(randomDoubleBetween(0.9, 1_000d, true), 0d)
            ),
            Map.of(fixture.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of(fixture.shardId, new PerReplicaDemand(0.1, 0.1))
        );

        // The measurement reaches the CPU threshold. The per-replica demand would not.
        assertThat(canAllocate(enabledSettings(), fixture, measuredOver).type(), equalTo(Decision.Type.NOT_PREFERRED));
    }

    /**
     * Tests that a shard with no measurement on the target is charged the per-replica demand, and that this allows the
     * node when that demand stays under both thresholds.
     */
    public void testCanAllocateUsesPerReplicaDemandWhenItStaysUnderBothThresholds() {
        final Fixture fixture = newFixture();
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final NodeSearchCapacity capacity = randomNodeSearchCapacity();
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, capacity),
            Map.of(),
            Map.of(
                fixture.targetNodeName,
                nodeLoad(
                    chargeUnder(capacity.nodeCompute(), cpuThreshold),
                    chargeUnder(capacity.threadBudget(), threadThreshold),
                    capacity.nodeCompute(),
                    capacity.threadBudget()
                )
            ),
            Map.of(
                fixture.shardId,
                new PerReplicaDemand(
                    chargeUnder(capacity.nodeCompute(), cpuThreshold),
                    chargeUnder(capacity.threadBudget(), threadThreshold)
                )
            )
        );

        assertThat(canAllocate(enabledSettings(cpuThreshold, threadThreshold), fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that a shard with no measurement and no per-replica demand adds nothing, so a node already under both
     * thresholds is still allowed. Demand recorded for a different shard is not used.
     */
    public void testCanAllocateAddsNothingWhenTheShardHasNoDemand() {
        final Fixture fixture = newFixture();
        final NodeSearchCapacity capacity = randomNodeSearchCapacity();
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final ShardId otherShardId = new ShardId(fixture.indexMetadata.getIndex(), 1);
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, capacity),
            Map.of(
                new ClusterInfo.NodeAndShard(fixture.targetNodeName, otherShardId),
                new SearchCopyDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true))
            ),
            Map.of(
                fixture.targetNodeName,
                nodeLoad(
                    chargeUnder(capacity.nodeCompute(), cpuThreshold),
                    chargeUnder(capacity.threadBudget(), threadThreshold),
                    capacity.nodeCompute(),
                    capacity.threadBudget()
                )
            ),
            Map.of(otherShardId, new PerReplicaDemand(randomDoubleBetween(0d, 1_000d, true), randomDoubleBetween(0d, 1_000d, true)))
        );

        assertThat(canAllocate(enabledSettings(cpuThreshold, threadThreshold), fixture, clusterInfo).type(), equalTo(Decision.Type.YES));
    }

    /**
     * Tests that the node is not preferred when the measured CPU charge reaches the CPU threshold, or passes it, while
     * threads stay under.
     */
    public void testCanAllocateWhenAddedCpuDoesNotStayUnderTheThreshold() {
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final Settings settings = enabledSettings(cpuThreshold, threadThreshold);

        final Fixture atThreshold = newFixture();
        final ClusterInfo cpuAtThreshold = clusterInfo(
            Map.of(atThreshold.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(new ClusterInfo.NodeAndShard(atThreshold.targetNodeName, atThreshold.shardId), new SearchCopyDemand(cpuThreshold, 0d)),
            Map.of(atThreshold.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of(atThreshold.shardId, new PerReplicaDemand(0d, 0d))
        );

        // Adding the measurement lands exactly on T_cpu.
        assertThat(canAllocate(settings, atThreshold, cpuAtThreshold).type(), equalTo(Decision.Type.NOT_PREFERRED));

        final Fixture aboveThreshold = newFixture();
        final ClusterInfo cpuAboveThreshold = clusterInfo(
            Map.of(aboveThreshold.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(
                new ClusterInfo.NodeAndShard(aboveThreshold.targetNodeName, aboveThreshold.shardId),
                new SearchCopyDemand(cpuThreshold + randomDoubleBetween(Math.nextUp(0d), 1d, true), 0d)
            ),
            Map.of(aboveThreshold.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of()
        );

        // Adding the measurement passes T_cpu.
        assertThat(canAllocate(settings, aboveThreshold, cpuAboveThreshold).type(), equalTo(Decision.Type.NOT_PREFERRED));
    }

    /**
     * Tests that the node is not preferred when the measured thread charge reaches the thread threshold, or passes it,
     * while CPU stays under.
     */
    public void testCanAllocateWhenAddedThreadsDoNotStayUnderTheThreshold() {
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final double threadThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final Settings settings = enabledSettings(cpuThreshold, threadThreshold);

        final Fixture atThreshold = newFixture();
        final ClusterInfo threadsAtThreshold = clusterInfo(
            Map.of(atThreshold.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(
                new ClusterInfo.NodeAndShard(atThreshold.targetNodeName, atThreshold.shardId),
                new SearchCopyDemand(0d, threadThreshold)
            ),
            Map.of(atThreshold.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of(atThreshold.shardId, new PerReplicaDemand(0d, 0d))
        );

        // Adding the measurement lands exactly on T_threads.
        assertThat(canAllocate(settings, atThreshold, threadsAtThreshold).type(), equalTo(Decision.Type.NOT_PREFERRED));

        final Fixture aboveThreshold = newFixture();
        final ClusterInfo threadsAboveThreshold = clusterInfo(
            Map.of(aboveThreshold.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(
                new ClusterInfo.NodeAndShard(aboveThreshold.targetNodeName, aboveThreshold.shardId),
                new SearchCopyDemand(0d, threadThreshold + randomDoubleBetween(Math.nextUp(0d), 1d, true))
            ),
            Map.of(aboveThreshold.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of()
        );

        // Adding the measurement passes T_threads.
        assertThat(canAllocate(settings, aboveThreshold, threadsAboveThreshold).type(), equalTo(Decision.Type.NOT_PREFERRED));
    }

    /**
     * Tests that an unmeasured shard whose per-replica demand reaches the CPU threshold is not preferred.
     */
    public void testCanAllocateWhenPerReplicaDemandReachesTheCpuThreshold() {
        final Fixture fixture = newFixture();
        final double cpuThreshold = randomDoubleBetween(Math.nextUp(0d), 1d, true);
        final ClusterInfo clusterInfo = clusterInfo(
            Map.of(fixture.targetNodeName, new NodeSearchCapacity(1d, 1d)),
            Map.of(),
            Map.of(fixture.targetNodeName, nodeLoad(0d, 0d, 1d, 1d)),
            Map.of(fixture.shardId, new PerReplicaDemand(cpuThreshold, 0d))
        );

        assertThat(
            canAllocate(enabledSettings(cpuThreshold, randomDoubleBetween(Math.nextUp(0d), 1d, true)), fixture, clusterInfo).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    private Decision canAllocate(Settings settings, Fixture fixture, ClusterInfo clusterInfo) {
        final ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode(fixture.targetNodeName)))
            .metadata(Metadata.builder().put(fixture.indexMetadata, false))
            .routingTable(RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY).addAsNew(fixture.indexMetadata))
            .build();
        final RoutingAllocation allocation = TestRoutingAllocationFactory.forClusterState(state).clusterInfo(clusterInfo).immutable();
        final ShardRouting candidate = allocation.routingNodes().unassigned().iterator().next();
        assertThat(candidate.shardId(), equalTo(fixture.shardId));
        final RoutingNode targetNode = allocation.routingNodes().node(fixture.targetNodeName);
        final SearchLoadConstraintDecider decider = new SearchLoadConstraintDecider(ClusterSettings.createBuiltInClusterSettings(settings));
        return decider.canAllocate(candidate, targetNode, allocation);
    }

    private static ClusterInfo clusterInfo(
        Map<String, NodeSearchCapacity> nodeSearchCapacities,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        Map<String, NodeLoad> nodeLoads,
        Map<ShardId, PerReplicaDemand> perReplicaDemands
    ) {
        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .nodeSearchCapacities(nodeSearchCapacities)
            .searchCopyDemands(searchCopyDemands)
            .build();
        return clusterInfo.updateWith(
            clusterInfo.getNodeLeastAvailableDiskUsages(),
            clusterInfo.getNodeMostAvailableDiskUsages(),
            clusterInfo.shardSizes,
            clusterInfo.reservedSpace,
            clusterInfo.getNodeHeapMetrics(),
            clusterInfo.getEstimatedShardHeapUsages(),
            clusterInfo.getNodeUsageStatsForThreadPools(),
            clusterInfo.getShardCacheRequirements(),
            clusterInfo.getNodeCacheSizeAndCommitments(),
            new NodeSearchLoads(nodeLoads, perReplicaDemands)
        );
    }

    private static Fixture newFixture() {
        final IndexMetadata indexMetadata = IndexMetadata.builder(randomIdentifier())
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .build();
        return new Fixture(randomIdentifier(), indexMetadata, new ShardId(indexMetadata.getIndex(), 0));
    }

    private static Settings enabledSettings() {
        return Settings.builder().put(SEARCH_LOAD_ENABLED_SETTING.getKey(), true).build();
    }

    private static Settings enabledSettings(double cpuThreshold, double threadThreshold) {
        return Settings.builder()
            .put(SEARCH_LOAD_ENABLED_SETTING.getKey(), true)
            .put(SEARCH_LOAD_CPU_THRESHOLD_SETTING.getKey(), cpuThreshold)
            .put(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.getKey(), threadThreshold)
            .build();
    }

    private static NodeSearchCapacity randomNodeSearchCapacity() {
        return new NodeSearchCapacity(randomDoubleBetween(0.1, 64.0, true), randomDoubleBetween(0.1, 64.0, true));
    }

    /**
     * A charge of at most 40% of {@code capacity * threshold}, so two such charges stay under the threshold.
     */
    private static double chargeUnder(double capacity, double threshold) {
        return capacity * threshold * randomDoubleBetween(0d, 0.4, true);
    }

    private static NodeLoad nodeLoad(double cpuCharge, double threadCharge, double nodeCompute, double threadBudget) {
        return new NodeLoad(cpuCharge, threadCharge, cpuCharge / nodeCompute, threadCharge / threadBudget);
    }

    private record Fixture(String targetNodeName, IndexMetadata indexMetadata, ShardId shardId) {}
}
