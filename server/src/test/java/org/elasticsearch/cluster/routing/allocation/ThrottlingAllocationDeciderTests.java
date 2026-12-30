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
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource.SnapshotRecoverySource;
import org.elasticsearch.cluster.routing.RoutingChangesObserver;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

import static org.elasticsearch.cluster.routing.allocation.AllocationDecisionMatcher.isNoDecision;
import static org.hamcrest.Matchers.equalTo;

public class ThrottlingAllocationDeciderTests extends ESAllocationTestCase {

    private record TestHarness(
        ClusterState clusterState,
        RoutingNodes mutableRoutingNodes,
        RoutingNode mutableRoutingNode1,
        RoutingNode mutableRoutingNode2,
        ShardRouting unassignedShardRouting1Primary,
        ShardRouting unassignedShardRouting1Replica,
        ShardRouting unassignedShardRouting2Primary,
        ShardRouting unassignedShardRouting2Replica
    ) {}

    private TestHarness setUpTwoNodesAndIndexWithTwoUnassignedPrimariesAndReplicas() {
        int numberOfShards = 2;
        ClusterState clusterState = ClusterStateCreationUtils.stateWithUnassignedPrimariesAndReplicas(
            new String[] { "test-index" },
            numberOfShards,
            1
        );
        // The number of data nodes the util method above creates is numberOfReplicas+1.
        assertEquals(2, clusterState.nodes().size());
        assertEquals(1, clusterState.metadata().getTotalNumberOfIndices());

        var indexIterator = clusterState.metadata().indicesAllProjects().iterator();
        assertTrue(indexIterator.hasNext());
        IndexMetadata testIndexMetadata = indexIterator.next();
        assertFalse(indexIterator.hasNext());
        Index testIndex = testIndexMetadata.getIndex();
        assertEquals(numberOfShards, testIndexMetadata.getNumberOfShards());
        ShardId testShardId1 = new ShardId(testIndex, 0);
        ShardId testShardId2 = new ShardId(testIndex, 1);

        var mutableRoutingNodes = clusterState.mutableRoutingNodes();

        // The RoutingNode references must be to the RoutingAllocation's RoutingNodes, so that changes to one is reflected in the other.
        var routingNodesIterator = mutableRoutingNodes.iterator();
        assertTrue(routingNodesIterator.hasNext());
        var mutableRoutingNode1 = routingNodesIterator.next();
        assertTrue(routingNodesIterator.hasNext());
        var mutableRoutingNode2 = routingNodesIterator.next();
        assertFalse(routingNodesIterator.hasNext());

        RoutingTable routingTable = clusterState.routingTable(ProjectId.DEFAULT);

        assertThat(routingTable.shardRoutingTable(testShardId1).replicaShards().size(), equalTo(1));
        assertThat(routingTable.shardRoutingTable(testShardId2).replicaShards().size(), equalTo(1));

        ShardRouting unassignedShardRouting1Primary = routingTable.shardRoutingTable(testShardId1).primaryShard();
        ShardRouting unassignedShardRouting1Replica = routingTable.shardRoutingTable(testShardId1).replicaShards().get(0);
        ShardRouting unassignedShardRouting2Primary = routingTable.shardRoutingTable(testShardId2).primaryShard();
        ShardRouting unassignedShardRouting2Replica = routingTable.shardRoutingTable(testShardId2).replicaShards().get(0);

        assertFalse(unassignedShardRouting1Primary.assignedToNode());
        assertFalse(unassignedShardRouting1Replica.assignedToNode());
        assertFalse(unassignedShardRouting2Primary.assignedToNode());
        assertFalse(unassignedShardRouting2Replica.assignedToNode());

        return new TestHarness(
            clusterState,
            mutableRoutingNodes,
            mutableRoutingNode1,
            mutableRoutingNode2,
            unassignedShardRouting1Primary,
            unassignedShardRouting1Replica,
            unassignedShardRouting2Primary,
            unassignedShardRouting2Replica
        );
    }

    public void testPrimaryAndReplicaThrottlingNotSimulation() {
        /* Create cluster state for multiple nodes and an index with _unassigned_ shards. */
        TestHarness harness = setUpTwoNodesAndIndexWithTwoUnassignedPrimariesAndReplicas();

        /* Decider Testing */

        // Set up RoutingAllocation in non-simulation mode.
        var routingAllocation = TestRoutingAllocationFactory.forClusterState(harness.clusterState)
            .routingNodes(harness.mutableRoutingNodes)
            .mutable();

        Settings settings = Settings.builder()
            .put("cluster.routing.allocation.unthrottle_replica_assignment_in_simulation", randomBoolean() ? true : false)
            .put("cluster.routing.allocation.node_concurrent_recoveries", 1)
            .put("cluster.routing.allocation.node_initial_primaries_recoveries", 1)
            .build();
        assertFalse(routingAllocation.isSimulating());
        ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(ClusterSettings.createBuiltInClusterSettings(settings));

        // A single primary can be allocated.
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting1Primary, harness.mutableRoutingNode1, routingAllocation),
            equalTo(Decision.YES)
        );
        var shardRouting1PrimaryInitializing = harness.mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting1Primary,
            harness.mutableRoutingNode1.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );

        // Leaving the first shard's primary in an INITIALIZING state should THROTTLE further allocation.
        // Only 1 concurrent allocation is allowed.
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting2Primary, harness.mutableRoutingNode1, routingAllocation),
            equalTo(Decision.THROTTLE)
        );

        // The first shard's replica should receive a simple NO because the corresponding primary is not active yet.
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting1Replica, harness.mutableRoutingNode2, routingAllocation),
            isNoDecision()
        );

        // Start the first shard's primary, and initialize the second shard's primary to again reach the 1 concurrency limit.
        harness.mutableRoutingNodes.startShard(shardRouting1PrimaryInitializing, RoutingChangesObserver.NOOP, 0);
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting2Primary, harness.mutableRoutingNode2, routingAllocation),
            equalTo(Decision.YES)
        );
        harness.mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting2Primary,
            harness.mutableRoutingNode2.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );

        // The first shard's replica should receive THROTTLE now, since the primary is active.
        // There is still already 1 allocation in progress, which is the limit.
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting1Replica, harness.mutableRoutingNode2, routingAllocation),
            equalTo(Decision.THROTTLE)
        );
    }

    public void testPrimaryAndReplicaThrottlingInSimulation() {
        /* Create cluster state for multiple nodes and an index with _unassigned_ shards. */
        TestHarness harness = setUpTwoNodesAndIndexWithTwoUnassignedPrimariesAndReplicas();
        var mutableRoutingNodes = harness.clusterState.mutableRoutingNodes();

        /* Decider Testing */

        // Set up RoutingAllocation in simulation mode.
        var routingAllocation = TestRoutingAllocationFactory.forClusterState(harness.clusterState)
            .routingNodes(mutableRoutingNodes)
            .mutable()
            .mutableCloneForSimulation();

        Settings settings = Settings.builder()
            .put("cluster.routing.allocation.unthrottle_replica_assignment_in_simulation", true)
            .put("cluster.routing.allocation.node_concurrent_recoveries", 1)
            .put("cluster.routing.allocation.node_initial_primaries_recoveries", 1)
            .build();
        assertTrue(routingAllocation.isSimulating());
        ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(ClusterSettings.createBuiltInClusterSettings(settings));

        // Primary path is unthrottled during simulation, regardless of the `node_initial_primaries_recoveries` setting
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting1Primary, harness.mutableRoutingNode1, routingAllocation),
            equalTo(Decision.YES)
        );
        var initializingPrimary1 = mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting1Primary,
            harness.mutableRoutingNode1.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting2Primary, harness.mutableRoutingNode1, routingAllocation),
            equalTo(Decision.YES)
        );
        var initializingPrimary2 = mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting2Primary,
            harness.mutableRoutingNode1.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );
        mutableRoutingNodes.startShard(initializingPrimary1, RoutingChangesObserver.NOOP, 0);
        mutableRoutingNodes.startShard(initializingPrimary2, RoutingChangesObserver.NOOP, 0);

        // Replica path is unthrottled during simulation AND `unthrottle_replica_assignment_in_simulation` is set to true.
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting1Replica, harness.mutableRoutingNode2, routingAllocation),
            equalTo(Decision.YES)
        );
        mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting1Replica,
            harness.mutableRoutingNode2.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );
        assertThat(
            decider.canAllocate(harness.unassignedShardRouting2Replica, harness.mutableRoutingNode2, routingAllocation),
            equalTo(Decision.YES)
        );
        mutableRoutingNodes.initializeShard(
            harness.unassignedShardRouting2Replica,
            harness.mutableRoutingNode2.nodeId(),
            null,
            0,
            RoutingChangesObserver.NOOP
        );
    }

    /**
     * Restoring primaries are not critical, so they may only take their share of the initial primary recoveries on a node. The rest
     * of the limit stays free for primaries whose recovery is critical, such as those of a new index.
     */
    public void testNonCriticalPrimariesAreLimitedToTheirShareOfInitialPrimariesRecoveries() {
        final int limit = between(2, 16);
        final String proportion = randomFrom("25%", "50%", "75%");
        final int nonCriticalLimit = (int) Math.ceil(limit * RatioValue.parseRatioValue(proportion).getAsRatio());
        final ClusterState clusterState = stateWithUnassignedRestoringAndNewPrimaries(limit + 1);
        final RoutingNodes routingNodes = clusterState.mutableRoutingNodes();
        final RoutingNode node = routingNodes.iterator().next();
        final RoutingAllocation routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .routingNodes(routingNodes)
            .mutable();
        final ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder()
                    .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), limit)
                    .put(
                        ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING
                            .getKey(),
                        proportion
                    )
                    .build()
            )
        );
        final List<ShardRouting> restoringPrimaries = unassignedPrimaries(clusterState, RESTORED_INDEX);
        final List<ShardRouting> newPrimaries = unassignedPrimaries(clusterState, NEW_INDEX);

        // Restoring primaries are assigned up to their share of the limit, and no further
        for (int i = 0; i < nonCriticalLimit; i++) {
            assertThat(decider.canAllocate(restoringPrimaries.get(i), node, routingAllocation), equalTo(Decision.YES));
            routingNodes.initializeShard(restoringPrimaries.get(i), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);
        }
        assertThat(decider.canAllocate(restoringPrimaries.get(nonCriticalLimit), node, routingAllocation), equalTo(Decision.THROTTLE));

        // New primaries take what is left of the limit
        for (int i = 0; i < limit - nonCriticalLimit; i++) {
            assertThat(decider.canAllocate(newPrimaries.get(i), node, routingAllocation), equalTo(Decision.YES));
            routingNodes.initializeShard(newPrimaries.get(i), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);
        }
        assertThat(decider.canAllocate(newPrimaries.get(limit - nonCriticalLimit), node, routingAllocation), equalTo(Decision.THROTTLE));
        assertThat(decider.canAllocate(restoringPrimaries.get(nonCriticalLimit), node, routingAllocation), equalTo(Decision.THROTTLE));
    }

    /**
     * Primaries whose recovery is critical may take the whole limit, whatever share of it non-critical ones are allowed. Once they
     * have, a restoring primary is throttled even though no restore is running.
     */
    public void testCriticalPrimariesMayUseAllInitialPrimariesRecoveries() {
        final int limit = between(2, 16);
        final ClusterState clusterState = stateWithUnassignedRestoringAndNewPrimaries(limit + 1);
        final RoutingNodes routingNodes = clusterState.mutableRoutingNodes();
        final RoutingNode node = routingNodes.iterator().next();
        final RoutingAllocation routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .routingNodes(routingNodes)
            .mutable();
        final ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder()
                    .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), limit)
                    .put(
                        ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING
                            .getKey(),
                        randomFrom("25%", "50%", "75%")
                    )
                    .build()
            )
        );
        final List<ShardRouting> newPrimaries = unassignedPrimaries(clusterState, NEW_INDEX);

        for (int i = 0; i < limit; i++) {
            assertThat(decider.canAllocate(newPrimaries.get(i), node, routingAllocation), equalTo(Decision.YES));
            routingNodes.initializeShard(newPrimaries.get(i), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);
        }
        assertThat(decider.canAllocate(newPrimaries.get(limit), node, routingAllocation), equalTo(Decision.THROTTLE));
        assertThat(
            decider.canAllocate(unassignedPrimaries(clusterState, RESTORED_INDEX).get(0), node, routingAllocation),
            equalTo(Decision.THROTTLE)
        );
    }

    /**
     * By default non-critical primaries have no limit of their own, so restoring primaries can take every initial primary recovery
     * on a node and a new primary is then throttled.
     */
    public void testNonCriticalPrimariesMayUseAllInitialPrimariesRecoveriesByDefault() {
        final int limit = between(2, 16);
        final ClusterState clusterState = stateWithUnassignedRestoringAndNewPrimaries(limit + 1);
        final RoutingNodes routingNodes = clusterState.mutableRoutingNodes();
        final RoutingNode node = routingNodes.iterator().next();
        final RoutingAllocation routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .routingNodes(routingNodes)
            .mutable();
        final ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder()
                    .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), limit)
                    .build()
            )
        );
        final List<ShardRouting> restoringPrimaries = unassignedPrimaries(clusterState, RESTORED_INDEX);

        for (int i = 0; i < limit; i++) {
            assertThat(decider.canAllocate(restoringPrimaries.get(i), node, routingAllocation), equalTo(Decision.YES));
            routingNodes.initializeShard(restoringPrimaries.get(i), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);
        }
        assertThat(decider.canAllocate(restoringPrimaries.get(limit), node, routingAllocation), equalTo(Decision.THROTTLE));
        assertThat(
            decider.canAllocate(unassignedPrimaries(clusterState, NEW_INDEX).get(0), node, routingAllocation),
            equalTo(Decision.THROTTLE)
        );
    }

    public void testNonCriticalLimitExplanation() {
        final ClusterState clusterState = stateWithUnassignedRestoringAndNewPrimaries(3);
        final RoutingNodes routingNodes = clusterState.mutableRoutingNodes();
        final RoutingNode node = routingNodes.iterator().next();
        final RoutingAllocation routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .routingNodes(routingNodes)
            .mutable();
        routingAllocation.debugDecision(true);
        final ThrottlingAllocationDecider decider = new ThrottlingAllocationDecider(
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder()
                    .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(), 4)
                    .put(
                        ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING
                            .getKey(),
                        "50%"
                    )
                    .build()
            )
        );
        final List<ShardRouting> restoringPrimaries = unassignedPrimaries(clusterState, RESTORED_INDEX);
        routingNodes.initializeShard(restoringPrimaries.get(0), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);
        routingNodes.initializeShard(restoringPrimaries.get(1), node.nodeId(), null, 0, RoutingChangesObserver.NOOP);

        final Decision decision = decider.canAllocate(restoringPrimaries.get(2), node, routingAllocation);
        assertThat(decision.type(), equalTo(Decision.Type.THROTTLE));
        assertThat(
            decision.getExplanation(),
            equalTo(
                "reached the limit of ongoing non-critical initial primary recoveries [2], which is [2] with cluster settings "
                    + "[cluster.routing.allocation.node_initial_primaries_recoveries=4] and "
                    + "[cluster.routing.allocation.node_initial_primaries_recoveries_max_non_critical_proportion=50%]; "
                    + "this primary has recovery priority [UNASSIGNED_RESTORING]"
            )
        );
    }

    private static final String RESTORED_INDEX = "restored-index";
    private static final String NEW_INDEX = "new-index";

    /**
     * A cluster of one node with two indices whose primaries are all unassigned: {@link #RESTORED_INDEX}, which is being restored
     * from a snapshot, and {@link #NEW_INDEX}, which was just created.
     */
    private ClusterState stateWithUnassignedRestoringAndNewPrimaries(int shardsPerIndex) {
        final IndexMetadata restoredIndex = IndexMetadata.builder(RESTORED_INDEX)
            .settings(settings(IndexVersion.current()))
            .numberOfShards(shardsPerIndex)
            .numberOfReplicas(0)
            .build();
        final IndexMetadata newIndex = IndexMetadata.builder(NEW_INDEX)
            .settings(settings(IndexVersion.current()))
            .numberOfShards(shardsPerIndex)
            .numberOfReplicas(0)
            .build();
        final RoutingTable routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
            .addAsNewRestore(
                restoredIndex,
                new SnapshotRecoverySource(
                    UUIDs.randomBase64UUID(random()),
                    new Snapshot("repo", new SnapshotId("snap", UUIDs.randomBase64UUID(random()))),
                    IndexVersion.current(),
                    new IndexId(RESTORED_INDEX, UUIDs.randomBase64UUID(random()))
                ),
                new HashSet<>()
            )
            .addAsNew(newIndex)
            .build();
        final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node1")))
            .metadata(Metadata.builder().put(restoredIndex, false).put(newIndex, false))
            .routingTable(routingTable)
            .build();
        for (ShardRouting primary : unassignedPrimaries(clusterState, RESTORED_INDEX)) {
            assertThat(primary.recoveryPriority(), equalTo(RecoveryPriority.UNASSIGNED_RESTORING));
        }
        for (ShardRouting primary : unassignedPrimaries(clusterState, NEW_INDEX)) {
            assertThat(primary.recoveryPriority(), equalTo(RecoveryPriority.UNASSIGNED_NEW_PRIMARY));
        }
        return clusterState;
    }

    private static List<ShardRouting> unassignedPrimaries(ClusterState clusterState, String index) {
        final IndexRoutingTable indexRoutingTable = clusterState.routingTable(ProjectId.DEFAULT).index(index);
        final List<ShardRouting> primaries = new ArrayList<>();
        for (int shard = 0; shard < indexRoutingTable.size(); shard++) {
            final ShardRouting primary = indexRoutingTable.shard(shard).primaryShard();
            assertTrue(primary.toString(), primary.unassigned());
            primaries.add(primary);
        }
        return primaries;
    }
}
