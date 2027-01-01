/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with,
 * at your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.decider;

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
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.TestRoutingAllocationFactory;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_CPU_THRESHOLD_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_ENABLED_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_THREAD_THRESHOLD_SETTING;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class SearchLoadConstraintDeciderTests extends ESTestCase {

    /**
     * A decider that has been turned off allows a search copy onto a search node that is already over both thresholds.
     */
    public void testDisabledDecider() {
        final SearchCopyOnOneSearchNode overloadedSearchCopy = searchCopyOnOneSearchNode(true);
        final Settings searchLoadDeciderTurnedOff = Settings.builder().put(SEARCH_LOAD_ENABLED_SETTING.getKey(), false).build();
        final Decision decision = decide(
            searchLoadDeciderTurnedOff,
            overloadedSearchCopy.allocation,
            overloadedSearchCopy.searchCopyBeingPlaced,
            overloadedSearchCopy.searchNodeId
        );
        assertThat(decision.type(), equalTo(Decision.Type.YES));
        assertThat(decision.getExplanation(), containsString("disabled"));
    }

    /**
     * An index copy on a search node is allowed. A search copy on that same overloaded node is not preferred.
     */
    public void testSearchCopyOnOverloadedNodeReturnsNotPreferred() {
        final SearchCopyOnOneSearchNode overloadedSearchCopy = searchCopyOnOneSearchNode(true);
        final Decision searchCopy = decide(
            enabled(),
            overloadedSearchCopy.allocation,
            overloadedSearchCopy.searchCopyBeingPlaced,
            overloadedSearchCopy.searchNodeId
        );
        assertThat(searchCopy.type(), equalTo(Decision.Type.NOT_PREFERRED));
    }

    /**
     * A search node that has not reported capacity is allowed, including when the copy's demand is large.
     */
    public void testMissingSearchCapacityIsAllowed() {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = index(1, replicas);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand demand = new SearchCopyDemand(randomDoubleBetween(10d, 100d, true), randomDoubleBetween(10d, 100d, true));
        final ShardRouting searchCopyBeingPlaced = searchCopy(index, 0, searchNodeId, INITIALIZING);
        final RoutingAllocation allocation = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(),
            Map.of(shardId, demand),
            index,
            primary(index, 0, indexNodeId),
            searchCopyBeingPlaced
        );
        allocation.debugDecision(true);
        final Decision decision = decide(enabled(), allocation, searchCopyBeingPlaced, searchNodeId);
        assertThat(decision.type(), equalTo(Decision.Type.YES));
        assertThat(decision.getExplanation(), containsString("has not reported search capacity"));
    }

    /**
     * A copy with no measurement and no shard total adds nothing. An empty node should accept it while a node already at the CPU
     * threshold should not.
     */
    public void testSearchCopyWithNoDemand() {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final int replicas = randomIntBetween(1, 4);
        final IndexMetadata index = index(2, replicas);
        final double cpuCapacity = randomDoubleBetween(1d, 16d, true);
        final double threadBudget = randomDoubleBetween(1d, 16d, true);
        final NodeSearchCapacity capacity = new NodeSearchCapacity(cpuCapacity, threadBudget);
        final ShardId startedShardId = new ShardId(index.getIndex(), 0);
        // cpuCapacity / cpuCapacity is exactly 1, so this copy sits on the CPU threshold rather than just under it.
        final SearchCopyDemand demandOfTheStartedSearchCopy = new SearchCopyDemand(
            cpuCapacity,
            threadBudget * randomDoubleBetween(0.01d, 0.2d, true)
        );
        final ShardRouting startedSearchCopy = searchCopy(index, 0, searchNodeId, STARTED);
        final ShardRouting searchCopyBeingPlaced = searchCopy(index, 1, searchNodeId, INITIALIZING);
        final RoutingAllocation allocationWithNoStartedSearchCopies = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, capacity),
            Map.of(),
            index,
            primary(index, 0, indexNodeId),
            primary(index, 1, indexNodeId)
        );
        assertThat(
            decide(enabled(), allocationWithNoStartedSearchCopies, searchCopyBeingPlaced, searchNodeId).type(),
            equalTo(Decision.Type.YES)
        );

        final RoutingAllocation allocationWithTheNodeAtTheCpuThreshold = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, capacity),
            Map.of(startedShardId, demandOfTheStartedSearchCopy),
            Map.of(new ClusterInfo.NodeAndShard(searchNodeId, startedShardId), demandOfTheStartedSearchCopy),
            index,
            primary(index, 0, indexNodeId),
            primary(index, 1, indexNodeId),
            startedSearchCopy
        );
        assertThat(
            decide(enabled(1.0d, 1.0d), allocationWithTheNodeAtTheCpuThreshold, searchCopyBeingPlaced, searchNodeId).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    /**
     * A target that has published its own measurement should be charged that measurement. This test constructs a search demand that expects
     * the decider to return YES to the allocation
     */
    public void testPublishedMeasurement() {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final double cpuDemandPublishedForThisCopy = randomDoubleBetween(0.2d, 1d, true);
        final double cpuCapacity = cpuDemandPublishedForThisCopy / 0.3d;
        final double threadBudget = randomDoubleBetween(8d, 32d, true);
        final SearchCopyDemand demandPublishedForThisCopy = new SearchCopyDemand(
            cpuDemandPublishedForThisCopy,
            randomDoubleBetween(0.01d, 0.2d, true)
        );
        final SearchCopyDemand shardTotal = new SearchCopyDemand(
            cpuDemandPublishedForThisCopy * randomIntBetween(4, 8),
            demandPublishedForThisCopy.threadDemand()
        );
        final IndexMetadata index = index(1, 1);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final ShardRouting searchCopyBeingPlaced = searchCopy(index, 0, searchNodeId, INITIALIZING);
        final RoutingAllocation allocation = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, new NodeSearchCapacity(cpuCapacity, threadBudget)),
            Map.of(shardId, shardTotal),
            Map.of(new ClusterInfo.NodeAndShard(searchNodeId, shardId), demandPublishedForThisCopy),
            index,
            primary(index, 0, indexNodeId)
        );
        final Settings settings = enabled(0.5d, 1.0d);
        assertThat(decide(settings, allocation, searchCopyBeingPlaced, searchNodeId).type(), equalTo(Decision.Type.YES));
        assertThat(shardTotal.cpuDemand() / cpuCapacity, greaterThanOrEqualTo(0.5d));
    }

    /**
     * An unmeasured copy should be charged the shard total divided by the replica count. The test allocation meeting both thresholds
     * should return YES. The test allocation exceeding either threshold should return NOT_PREFERRED.
     */
    public void testUnmeasuredCopy() {
        final int replicas = randomIntBetween(1, 5);
        final double cpuDemandPerSearchCopy = randomDoubleBetween(0.2d, 2d, true);
        final double threadDemandPerSearchCopy = randomDoubleBetween(0.2d, 2d, true);
        final SearchCopyDemand shardTotal = new SearchCopyDemand(cpuDemandPerSearchCopy * replicas, threadDemandPerSearchCopy * replicas);
        final double cpuCapacityWhenEachCopyUsesFortyPercent = cpuDemandPerSearchCopy / 0.4d;
        final double threadBudgetWhenEachCopyUsesFortyPercent = threadDemandPerSearchCopy / 0.4d;
        Placement placementUnderBothThresholds = unmeasuredPlacement(
            replicas,
            shardTotal,
            cpuCapacityWhenEachCopyUsesFortyPercent,
            threadBudgetWhenEachCopyUsesFortyPercent
        );
        assertThat(
            decide(
                enabled(),
                placementUnderBothThresholds.allocation,
                placementUnderBothThresholds.searchCopyBeingPlaced,
                placementUnderBothThresholds.searchNodeId
            ).type(),
            equalTo(Decision.Type.YES)
        );

        Placement placementAtTheCpuThreshold = unmeasuredPlacement(
            replicas,
            shardTotal,
            cpuDemandPerSearchCopy / 1.1d,
            threadBudgetWhenEachCopyUsesFortyPercent
        );
        assertThat(
            decide(
                enabled(),
                placementAtTheCpuThreshold.allocation,
                placementAtTheCpuThreshold.searchCopyBeingPlaced,
                placementAtTheCpuThreshold.searchNodeId
            ).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );

        Placement placementAtTheThreadThreshold = unmeasuredPlacement(
            replicas,
            shardTotal,
            cpuCapacityWhenEachCopyUsesFortyPercent,
            threadDemandPerSearchCopy / 1.2d
        );
        assertThat(
            decide(
                enabled(),
                placementAtTheThreadThreshold.allocation,
                placementAtTheThreadThreshold.searchCopyBeingPlaced,
                placementAtTheThreadThreshold.searchNodeId
            ).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    /**
     * A projected search demand equal to either threshold should return not preferred
     */
    public void testCopyEqualToEitherThreshold() {
        final double cpuDemand = randomDoubleBetween(0.2d, 2d, true);
        final double threadDemand = randomDoubleBetween(0.2d, 2d, true);
        final double cpuCapacity = cpuDemand / randomDoubleBetween(0.2d, 0.8d, true);
        final double threadBudget = threadDemand / randomDoubleBetween(0.2d, 0.8d, true);
        final double projectedCpuUtilization = cpuDemand / cpuCapacity;
        final double projectedThreadUtilization = threadDemand / threadBudget;
        final Placement placement = unmeasuredPlacement(1, new SearchCopyDemand(cpuDemand, threadDemand), cpuCapacity, threadBudget);
        final double cpuThresholdAboveTheProjectedUtilization = (projectedCpuUtilization + 1d) / 2d;
        final double threadThresholdAboveTheProjectedUtilization = (projectedThreadUtilization + 1d) / 2d;

        assertThat(
            decide(
                enabled(projectedCpuUtilization, threadThresholdAboveTheProjectedUtilization),
                placement.allocation,
                placement.searchCopyBeingPlaced,
                placement.searchNodeId
            ).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
        assertThat(
            decide(
                enabled(cpuThresholdAboveTheProjectedUtilization, projectedThreadUtilization),
                placement.allocation,
                placement.searchCopyBeingPlaced,
                placement.searchNodeId
            ).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    /**
     * A relocating search copy stays charged to its source. The third node is charged the per-replica share, not the source measurement.
     */
    public void testRelocatingCopyStaysOnTheSource() {
        final int replicas = randomIntBetween(5, 8);
        final double cpuDemandMeasuredOnTheSource = randomDoubleBetween(20d, 40d, true);
        final double threadDemandMeasuredOnTheSource = randomDoubleBetween(1d, 5d, true);
        final SearchCopyDemand demandPublishedByTheSource = new SearchCopyDemand(
            cpuDemandMeasuredOnTheSource,
            threadDemandMeasuredOnTheSource
        );
        final SearchCopyDemand shardTotal = new SearchCopyDemand(cpuDemandMeasuredOnTheSource, threadDemandMeasuredOnTheSource);
        final double cpuDemandPerSearchCopy = shardTotal.cpuDemand() / replicas;
        final double cpuCapacityOfTheThirdSearchNode = cpuDemandPerSearchCopy / 0.2d;
        final double threadBudgetOfTheThirdSearchNode = randomDoubleBetween(32d, 64d, true);
        final String sourceSearchNodeId = randomIdentifier();
        final String thirdSearchNodeId = randomValueOtherThan(sourceSearchNodeId, ESTestCase::randomIdentifier);
        final String indexNodeId = randomValueOtherThanMany(
            Set.of(sourceSearchNodeId, thirdSearchNodeId)::contains,
            ESTestCase::randomIdentifier
        );
        final IndexMetadata index = index(1, replicas);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final ShardRouting relocatingSearchCopy = searchCopy(index, 0, sourceSearchNodeId, STARTED).relocate(
            thirdSearchNodeId,
            randomLongBetween(0L, 1_000L),
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );
        final RoutingAllocation allocation = allocation(
            Map.of(
                sourceSearchNodeId,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                thirdSearchNodeId,
                Set.of(DiscoveryNodeRole.SEARCH_ROLE),
                indexNodeId,
                Set.of(DiscoveryNodeRole.INDEX_ROLE)
            ),
            Map.of(
                sourceSearchNodeId,
                new NodeSearchCapacity(randomDoubleBetween(4d, 16d, true), randomDoubleBetween(4d, 16d, true)),
                thirdSearchNodeId,
                new NodeSearchCapacity(cpuCapacityOfTheThirdSearchNode, threadBudgetOfTheThirdSearchNode)
            ),
            Map.of(shardId, shardTotal),
            Map.of(new ClusterInfo.NodeAndShard(sourceSearchNodeId, shardId), demandPublishedByTheSource),
            index,
            primary(index, 0, indexNodeId),
            relocatingSearchCopy
        );
        final Decision decision = decide(enabled(), allocation, relocatingSearchCopy, thirdSearchNodeId);
        assertThat(decision.type(), equalTo(Decision.Type.YES));
        assertThat(demandPublishedByTheSource.cpuDemand() / cpuCapacityOfTheThirdSearchNode, greaterThanOrEqualTo(0.9d));
    }

    /**
     * A search copy already started on the target has already been charged, so canAllocate should not add its demand again.
     */
    public void testAlreadyActiveSearchCopyIsNotChargedTwice() {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final int replicas = randomIntBetween(1, 4);
        final double cpuDemand = randomDoubleBetween(0.2d, 2d, true);
        final double threadDemand = randomDoubleBetween(0.05d, 0.3d, true);
        final double cpuCapacity = cpuDemand / randomDoubleBetween(0.3d, 0.45d, true);
        final double threadBudget = threadDemand / randomDoubleBetween(0.05d, 0.2d, true);
        final IndexMetadata index = index(2, replicas);
        final ShardId startedShardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand demand = new SearchCopyDemand(cpuDemand, threadDemand);
        final SearchCopyDemand shardTotal = new SearchCopyDemand(cpuDemand * replicas, threadDemand * replicas);
        final ShardRouting startedSearchCopy = searchCopy(index, 0, searchNodeId, STARTED);
        final RoutingAllocation allocation = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, new NodeSearchCapacity(cpuCapacity, threadBudget)),
            Map.of(startedShardId, shardTotal, new ShardId(index.getIndex(), 1), shardTotal),
            Map.of(new ClusterInfo.NodeAndShard(searchNodeId, startedShardId), demand),
            index,
            primary(index, 0, indexNodeId),
            primary(index, 1, indexNodeId),
            startedSearchCopy
        );
        final Settings settings = enabled(0.5d, 1.0d);
        assertThat(decide(settings, allocation, startedSearchCopy, searchNodeId).type(), equalTo(Decision.Type.YES));
        assertThat(
            decide(settings, allocation, searchCopy(index, 1, searchNodeId, INITIALIZING), searchNodeId).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    /**
     * Two initializing search copies in one pass each see an empty node. Starting both updates the cached load, so a third copy sees
     * both charges.
     */
    public void testSearchLoadAfterCopiesStart() {
        final int replicas = randomIntBetween(1, 4);
        final double cpuDemandPerSearchCopy = randomDoubleBetween(0.2d, 2d, true);
        final double threadDemandPerSearchCopy = randomDoubleBetween(0.05d, 0.4d, true);
        final SearchCopyDemand shardTotal = new SearchCopyDemand(cpuDemandPerSearchCopy * replicas, threadDemandPerSearchCopy * replicas);
        final double cpuCapacity = cpuDemandPerSearchCopy / 0.3d;
        final double threadBudget = threadDemandPerSearchCopy / 0.05d;
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final IndexMetadata index = index(3, replicas);
        final NodeSearchCapacity capacity = new NodeSearchCapacity(cpuCapacity, threadBudget);
        final Map<ShardId, SearchCopyDemand> demandRecordedForEachShard = new HashMap<>();
        for (int shard = 0; shard < 3; shard++) {
            demandRecordedForEachShard.put(new ShardId(index.getIndex(), shard), shardTotal);
        }
        final Settings settings = enabled(0.45d, 1.0d);
        final boolean mutableSoShardsCanStart = true;
        final RoutingAllocation allocationBeforeTheCopiesHaveStarted = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, capacity),
            demandRecordedForEachShard,
            Map.of(),
            index,
            mutableSoShardsCanStart,
            primary(index, 0, indexNodeId),
            primary(index, 1, indexNodeId),
            primary(index, 2, indexNodeId),
            searchCopy(index, 0, searchNodeId, INITIALIZING),
            searchCopy(index, 1, searchNodeId, INITIALIZING)
        );
        assertThat(
            decide(settings, allocationBeforeTheCopiesHaveStarted, searchCopy(index, 0, searchNodeId, INITIALIZING), searchNodeId).type(),
            equalTo(Decision.Type.YES)
        );
        assertThat(
            decide(settings, allocationBeforeTheCopiesHaveStarted, searchCopy(index, 1, searchNodeId, INITIALIZING), searchNodeId).type(),
            equalTo(Decision.Type.YES)
        );

        final RoutingNode searchNode = allocationBeforeTheCopiesHaveStarted.routingNodes().node(searchNodeId);
        allocationBeforeTheCopiesHaveStarted.routingNodes()
            .startShard(searchNode.getByShardId(new ShardId(index.getIndex(), 0)), allocationBeforeTheCopiesHaveStarted.changes(), 0L);
        allocationBeforeTheCopiesHaveStarted.routingNodes()
            .startShard(searchNode.getByShardId(new ShardId(index.getIndex(), 1)), allocationBeforeTheCopiesHaveStarted.changes(), 0L);
        assertThat(
            decide(settings, allocationBeforeTheCopiesHaveStarted, searchCopy(index, 2, searchNodeId, INITIALIZING), searchNodeId).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );
    }

    /**
     * A cluster settings update is visible on the next canAllocate without building a new decider.
     */
    public void testDeciderUpdatesWithClusterSettingUpdates() {
        final boolean overTheCpuThreshold = false;
        final SearchCopyOnOneSearchNode searchCopyUnderTheCpuThreshold = searchCopyOnOneSearchNode(overTheCpuThreshold);
        final ClusterSettings clusterSettings = ClusterSettings.createBuiltInClusterSettings(enabled(1.0d, 1.0d));
        final SearchLoadConstraintDecider decider = new SearchLoadConstraintDecider(clusterSettings);
        assertThat(
            decide(
                decider,
                searchCopyUnderTheCpuThreshold.allocation,
                searchCopyUnderTheCpuThreshold.searchCopyBeingPlaced,
                searchCopyUnderTheCpuThreshold.searchNodeId
            ).type(),
            equalTo(Decision.Type.YES)
        );

        clusterSettings.applySettings(enabled(searchCopyUnderTheCpuThreshold.projectedCpuUtilization / 2d, 1.0d));
        assertThat(
            decide(
                decider,
                searchCopyUnderTheCpuThreshold.allocation,
                searchCopyUnderTheCpuThreshold.searchCopyBeingPlaced,
                searchCopyUnderTheCpuThreshold.searchNodeId
            ).type(),
            equalTo(Decision.Type.NOT_PREFERRED)
        );

        clusterSettings.applySettings(Settings.builder().put(SEARCH_LOAD_ENABLED_SETTING.getKey(), false).build());
        assertThat(
            decide(
                decider,
                searchCopyUnderTheCpuThreshold.allocation,
                searchCopyUnderTheCpuThreshold.searchCopyBeingPlaced,
                searchCopyUnderTheCpuThreshold.searchNodeId
            ).type(),
            equalTo(Decision.Type.YES)
        );
    }

    /**
     * Allocation explain includes the reason. A not-preferred decision made without explain should carry no explanation.
     */
    public void testExplanationIsPresentOnlyWhenDebugIsOn() {
        final SearchCopyOnOneSearchNode overloadedSearchCopy = searchCopyOnOneSearchNode(true);
        overloadedSearchCopy.allocation.debugDecision(true);
        final Decision explained = decide(
            enabled(),
            overloadedSearchCopy.allocation,
            overloadedSearchCopy.searchCopyBeingPlaced,
            overloadedSearchCopy.searchNodeId
        );
        assertThat(explained.type(), equalTo(Decision.Type.NOT_PREFERRED));
        assertThat(explained.getExplanation(), containsString("not below"));
        assertThat(explained.getExplanation(), containsString(overloadedSearchCopy.searchNodeId));

        overloadedSearchCopy.allocation.debugDecision(false);
        final Decision decisionWithoutADebugExplanation = decide(
            enabled(),
            overloadedSearchCopy.allocation,
            overloadedSearchCopy.searchCopyBeingPlaced,
            overloadedSearchCopy.searchNodeId
        );
        assertThat(decisionWithoutADebugExplanation.type(), equalTo(Decision.Type.NOT_PREFERRED));
        assertThat(decisionWithoutADebugExplanation.getExplanation(), nullValue());
        assertThat(decisionWithoutADebugExplanation, notNullValue());
    }

    private static Decision decide(Settings settings, RoutingAllocation allocation, ShardRouting shard, String nodeId) {
        return decide(decider(settings), allocation, shard, nodeId);
    }

    private static Decision decide(SearchLoadConstraintDecider decider, RoutingAllocation allocation, ShardRouting shard, String nodeId) {
        final RoutingNode node = allocation.routingNodes().node(nodeId);
        assertThat(node, notNullValue());
        return decider.canAllocate(shard, node, allocation);
    }

    private static SearchLoadConstraintDecider decider(Settings settings) {
        return new SearchLoadConstraintDecider(ClusterSettings.createBuiltInClusterSettings(settings));
    }

    private static Settings enabled() {
        return Settings.builder().put(SEARCH_LOAD_ENABLED_SETTING.getKey(), true).build();
    }

    private static Settings enabled(double cpuThreshold, double threadThreshold) {
        return Settings.builder()
            .put(SEARCH_LOAD_ENABLED_SETTING.getKey(), true)
            .put(SEARCH_LOAD_CPU_THRESHOLD_SETTING.getKey(), cpuThreshold)
            .put(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.getKey(), threadThreshold)
            .build();
    }

    /**
     * One started search copy whose projected utilization is either under both default thresholds or over the CPU threshold.
     */
    private static SearchCopyOnOneSearchNode searchCopyOnOneSearchNode(boolean overTheCpuThreshold) {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final int replicas = randomIntBetween(1, 4);
        final double cpuDemand = randomDoubleBetween(0.4d, 2d, true);
        final double threadDemand = randomDoubleBetween(0.05d, 0.3d, true);
        final double projectedCpuUtilization = overTheCpuThreshold
            ? randomDoubleBetween(0.95d, 1.5d, true)
            : randomDoubleBetween(0.1d, 0.5d, true);
        final double cpuCapacity = cpuDemand / projectedCpuUtilization;
        final double threadBudget = threadDemand / randomDoubleBetween(0.05d, 0.2d, true);
        final IndexMetadata index = index(1, replicas);
        final ShardId shardId = new ShardId(index.getIndex(), 0);
        final SearchCopyDemand searchCopyDemand = new SearchCopyDemand(cpuDemand, threadDemand);
        final ShardRouting searchCopyBeingPlaced = searchCopy(index, 0, searchNodeId, INITIALIZING);
        final RoutingAllocation allocation = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, new NodeSearchCapacity(cpuCapacity, threadBudget)),
            Map.of(shardId, new SearchCopyDemand(cpuDemand * replicas, threadDemand * replicas)),
            Map.of(new ClusterInfo.NodeAndShard(searchNodeId, shardId), searchCopyDemand),
            index,
            primary(index, 0, indexNodeId)
        );
        return new SearchCopyOnOneSearchNode(allocation, searchCopyBeingPlaced, searchNodeId, projectedCpuUtilization);
    }

    private static Placement unmeasuredPlacement(int replicas, SearchCopyDemand shardTotal, double cpuCapacity, double threadBudget) {
        final String searchNodeId = randomIdentifier();
        final String indexNodeId = randomValueOtherThan(searchNodeId, ESTestCase::randomIdentifier);
        final IndexMetadata index = index(1, replicas);
        final ShardRouting searchCopyBeingPlaced = searchCopy(index, 0, searchNodeId, INITIALIZING);
        final RoutingAllocation allocation = allocation(
            Map.of(searchNodeId, Set.of(DiscoveryNodeRole.SEARCH_ROLE), indexNodeId, Set.of(DiscoveryNodeRole.INDEX_ROLE)),
            Map.of(searchNodeId, new NodeSearchCapacity(cpuCapacity, threadBudget)),
            Map.of(new ShardId(index.getIndex(), 0), shardTotal),
            index,
            primary(index, 0, indexNodeId)
        );
        return new Placement(allocation, searchCopyBeingPlaced, searchNodeId);
    }

    private static RoutingAllocation allocation(
        Map<String, Set<DiscoveryNodeRole>> roles,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        return allocation(roles, capacities, perShardDemands, Map.of(), index, false, shards);
    }

    private static RoutingAllocation allocation(
        Map<String, Set<DiscoveryNodeRole>> roles,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        IndexMetadata index,
        ShardRouting... shards
    ) {
        return allocation(roles, capacities, perShardDemands, searchCopyDemands, index, false, shards);
    }

    private static RoutingAllocation allocation(
        Map<String, Set<DiscoveryNodeRole>> roles,
        Map<String, NodeSearchCapacity> capacities,
        Map<ShardId, SearchCopyDemand> perShardDemands,
        Map<ClusterInfo.NodeAndShard, SearchCopyDemand> searchCopyDemands,
        IndexMetadata index,
        boolean mutable,
        ShardRouting... shards
    ) {
        final DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (Map.Entry<String, Set<DiscoveryNodeRole>> entry : roles.entrySet()) {
            nodes.add(DiscoveryNodeUtils.builder(entry.getKey()).name(entry.getKey()).roles(entry.getValue()).build());
        }
        final IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
        for (ShardRouting shard : shards) {
            indexRouting.addShard(shard);
        }
        final ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(index, false))
            .routingTable(RoutingTable.builder().add(indexRouting.build()))
            .build();
        final String diskNodeId = randomIdentifier();
        final long totalBytes = randomLongBetween(1L, 1_000_000L);
        final org.elasticsearch.cluster.DiskUsage diskUsage = new org.elasticsearch.cluster.DiskUsage(
            diskNodeId,
            randomIdentifier(),
            randomIdentifier(),
            totalBytes,
            randomLongBetween(0L, totalBytes)
        );
        final ClusterInfo info = ClusterInfo.builder()
            .leastAvailableSpaceUsage(Map.of(diskNodeId, diskUsage))
            .mostAvailableSpaceUsage(Map.of(diskNodeId, diskUsage))
            .shardSizes(Map.of(randomIdentifier(), randomLongBetween(0L, totalBytes)))
            .searchCopyDemands(searchCopyDemands)
            .nodeSearchCapacities(capacities)
            .perShardDemands(perShardDemands)
            .build();
        final TestRoutingAllocationFactory.Builder factory = TestRoutingAllocationFactory.forClusterState(state).clusterInfo(info);
        return mutable ? factory.mutable() : factory.build();
    }

    private static IndexMetadata index(int shards, int replicas) {
        return IndexMetadata.builder("search-load-" + shards + "-" + replicas)
            .settings(indexSettings(IndexVersion.current(), shards, replicas))
            .build();
    }

    private static ShardRouting primary(IndexMetadata index, int shard, String nodeId) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, true, STARTED).withRole(ShardRouting.Role.INDEX_ONLY)
            .build();
    }

    private static ShardRouting searchCopy(IndexMetadata index, int shard, String nodeId, ShardRoutingState state) {
        return shardRoutingBuilder(new ShardId(index.getIndex(), shard), nodeId, false, state).withRole(ShardRouting.Role.SEARCH_ONLY)
            .build();
    }

    private record Placement(RoutingAllocation allocation, ShardRouting searchCopyBeingPlaced, String searchNodeId) {}

    private record SearchCopyOnOneSearchNode(
        RoutingAllocation allocation,
        ShardRouting searchCopyBeingPlaced,
        String searchNodeId,
        double projectedCpuUtilization
    ) {}
}
