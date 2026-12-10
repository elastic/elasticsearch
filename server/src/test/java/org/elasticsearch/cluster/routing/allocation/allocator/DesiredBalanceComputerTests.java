/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.allocator;

import org.apache.logging.log4j.Level;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterInfo.NodeAndPath;
import org.elasticsearch.cluster.ClusterInfo.NodeAndShard;
import org.elasticsearch.cluster.ClusterInfo.ReservedSpace;
import org.elasticsearch.cluster.ClusterInfoSimulator;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.DiskUsage;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.NodeUsageStatsForThreadPools;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.MoveReason;
import org.elasticsearch.cluster.routing.MoveType;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingChangesObserver;
import org.elasticsearch.cluster.routing.RoutingNode;
import org.elasticsearch.cluster.routing.RoutingNodes;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings;
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation;
import org.elasticsearch.cluster.routing.allocation.ShardAllocationDecision;
import org.elasticsearch.cluster.routing.allocation.TestRoutingAllocationFactory;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.Decision;
import org.elasticsearch.cluster.routing.allocation.decider.ReplicaAfterPrimaryActiveAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.SameShardAllocationDecider;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.TimeProvider;
import org.elasticsearch.common.time.TimeProviderUtils;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.snapshots.InternalSnapshotsInfoService;
import org.elasticsearch.snapshots.InternalSnapshotsInfoService.SnapshotShard;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ThreadPool;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.toMap;
import static org.elasticsearch.cluster.ClusterInfo.shardIdentifierFromRouting;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.RELOCATING;
import static org.elasticsearch.cluster.routing.ShardRoutingState.STARTED;
import static org.elasticsearch.cluster.routing.ShardRoutingState.UNASSIGNED;
import static org.elasticsearch.cluster.routing.TestShardRouting.newShardRouting;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.cluster.routing.allocation.WriteLoadConstraintSettings.WRITE_LOAD_DECIDER_ENABLED_SETTING;
import static org.elasticsearch.cluster.routing.allocation.WriteLoadConstraintSettings.WRITE_LOAD_DECIDER_HOTSPOT_MIN_SHARD_WRITE_LOAD_THRESHOLD_SETTING;
import static org.elasticsearch.common.settings.ClusterSettings.createBuiltInClusterSettings;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public class DesiredBalanceComputerTests extends ESAllocationTestCase {

    static final String TEST_INDEX = "test-index";

    public void testComputeBalance() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testStopsComputingWhenStale() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        // if the isFresh flag is false then we only do one iteration, allocating the primaries but not the replicas
        var desiredBalance0 = DesiredBalance.BECOME_MASTER_INITIAL;
        var desiredBalance1 = desiredBalanceComputer.compute(desiredBalance0, createInput(clusterState), queue(), input -> false);
        assertDesiredAssignments(
            desiredBalance1,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-0"), 2, 1, 1),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0"), 2, 1, 1)
            )
        );

        // the next iteration allocates the replicas whether stale or fresh
        var desiredBalance2 = desiredBalanceComputer.compute(desiredBalance1, createInput(clusterState), queue(), input -> randomBoolean());
        assertDesiredAssignments(
            desiredBalance2,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testNoInfiniteLoopBetweenHotspotMitigationAndBalancing() {
        // This test demonstrates that the computer does not get stuck in an infinite loop when moveShards and balancer moving against
        // each other. This is done by configuring two shards each on its own node.
        // - Shard 0 with no write load on node-0 with node load 0.92 and queue latency 15s
        // - Shard 1 with some write load on node-1 with no node load nor queue latency
        // 1. MoveShard will want to move shard 0 off node-0 to node-1 for hot-spot mitigation.
        // 2. Balance will want to move shard 0 back to node-0 to spread the index. Balancer always picks shard 0 because it has
        // no write load thus write load decider says YES
        // The computation should stop after one round of moveShards + balance because hot-spot is considered mitigated after
        // a single shard movement and breaks the loop.
        final var initialState = createInitialClusterState(2, 2, 0);
        final var index = initialState.metadata().getProject(ProjectId.DEFAULT).index(TEST_INDEX).getIndex();
        final RoutingNodes routingNodes = initialState.getRoutingNodes().mutableCopy();
        final var changes = mock(RoutingChangesObserver.class);
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            routingNodes.startShard(
                iterator.initialize(shardRouting.shardId().id() == 0 ? "node-0" : "node-1", null, 0L, changes),
                changes,
                0L
            );
        }
        final var clusterState = rebuildRoutingTable(initialState, routingNodes);

        final var clusterInfo = ClusterInfo.builder()
            .shardWriteLoads(Map.of(new ShardId(index, 1), 0.004379))
            .nodeUsageStatsForThreadPools(
                Map.of(
                    "node-0",
                    new NodeUsageStatsForThreadPools(
                        "node-0",
                        Map.of("write", new NodeUsageStatsForThreadPools.ThreadPoolUsageStats(4, 0.92f, 15732))

                    ),
                    "node-1",
                    new NodeUsageStatsForThreadPools(
                        "node-1",
                        Map.of("write", new NodeUsageStatsForThreadPools.ThreadPoolUsageStats(4, 0.0f, 0))
                    )
                )
            )
            .build();

        final var settings = Settings.builder()
            .put(WRITE_LOAD_DECIDER_ENABLED_SETTING.getKey(), "enabled")
            .put(WRITE_LOAD_DECIDER_HOTSPOT_MIN_SHARD_WRITE_LOAD_THRESHOLD_SETTING.getKey(), -1.0)
            .build();
        final var routingAllocation = routingAllocationWithDecidersOf(clusterState, clusterInfo, settings);
        final var input = new DesiredBalanceInput(42, routingAllocation, List.of());
        final var computer = createDesiredBalanceComputer(new BalancedShardsAllocator(settings));
        var balance = computer.compute(DesiredBalance.BECOME_MASTER_INITIAL, input, queue(), ignored -> true);
        // This is an unusual edge case that will result in both shards being moved to the non-hot-spotting node
        assertThat(balance.getAssignment(new ShardId(index, 0)).nodeIds(), equalTo(Set.of("node-1")));
        assertThat(balance.getAssignment(new ShardId(index, 1)).nodeIds(), equalTo(Set.of("node-1")));
    }

    public void testIgnoresOutOfScopePrimaries() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = mutateAllocationStatuses(createInitialClusterState(3));
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();
        var primaryShard = mutateAllocationStatus(clusterState.routingTable().index(TEST_INDEX).shard(0).primaryShard());

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState, primaryShard),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(
                    Set.of(),
                    2,
                    2,
                    clusterState.routingTable()
                        .index(TEST_INDEX)
                        .shard(0)
                        .replicaShards()
                        .get(0)
                        .unassignedInfo()
                        .lastAllocationStatus() == UnassignedInfo.AllocationStatus.DECIDERS_NO ? 1 : 2
                ),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testIgnoresOutOfScopeReplicas() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = mutateAllocationStatuses(createInitialClusterState(3));

        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();
        var originalReplicaShard = clusterState.routingTable().index(TEST_INDEX).shard(0).replicaShards().get(0);
        var replicaShard = mutateAllocationStatus(originalReplicaShard);

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState, replicaShard),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(
                    Set.of("node-0"),
                    2,
                    1,
                    originalReplicaShard.unassignedInfo().lastAllocationStatus() == UnassignedInfo.AllocationStatus.DECIDERS_NO ? 0 : 1
                ),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testAssignShardsToTheirPreviousLocationIfAvailable() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var routingNodes = clusterState.mutableRoutingNodes();
        for (final var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            final var shardRouting = iterator.next();
            if (shardRouting.shardId().id() == 0 && shardRouting.primary()) {
                iterator.updateUnassigned(
                    new UnassignedInfo(
                        UnassignedInfo.Reason.NODE_LEFT,
                        null,
                        null,
                        0,
                        0,
                        0,
                        false,
                        UnassignedInfo.AllocationStatus.NO_ATTEMPT,
                        Set.of(),
                        "node-2"
                    ),
                    RecoverySource.EmptyStoreRecoverySource.INSTANCE,
                    changes
                );
            }
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        var ignored = randomBoolean()
            ? new ShardRouting[0]
            : new ShardRouting[] { clusterState.routingTable().index(TEST_INDEX).shard(0).primaryShard() };

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState, ignored),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-2", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testRespectsAssignmentOfUnknownPrimaries() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var routingNodes = clusterState.mutableRoutingNodes();
        for (final var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            final var shardRouting = iterator.next();
            if (shardRouting.shardId().id() == 0 && shardRouting.primary()) {
                switch (between(1, 3)) {
                    case 1 -> iterator.initialize("node-2", null, 0L, changes);
                    case 2 -> routingNodes.startShard(iterator.initialize("node-2", null, 0L, changes), changes, 0L);
                    case 3 -> routingNodes.relocateShard(
                        routingNodes.startShard(iterator.initialize("node-1", null, 0L, changes), changes, 0L),
                        "node-2",
                        0L,
                        MoveReason.CANNOT_REMAIN,
                        changes,
                        RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                    );
                }
                break;
            }
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-2", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testRespectsAssignmentOfUnknownReplicas() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var routingNodes = clusterState.mutableRoutingNodes();
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            if (shardRouting.shardId().id() == 0 && shardRouting.primary()) {
                routingNodes.startShard(iterator.initialize("node-2", null, 0L, changes), changes, 0L);
                break;
            }
        }
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            if (shardRouting.shardId().id() == 0) {
                assert shardRouting.primary() == false;
                switch (between(1, 3)) {
                    case 1 -> iterator.initialize("node-0", null, 0L, changes);
                    case 2 -> routingNodes.startShard(iterator.initialize("node-0", null, 0L, changes), changes, 0L);
                    case 3 -> routingNodes.relocateShard(
                        routingNodes.startShard(iterator.initialize("node-1", null, 0L, changes), changes, 0L),
                        "node-0",
                        0L,
                        MoveReason.CANNOT_REMAIN,
                        changes,
                        RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                    );
                }
                break;
            }
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-2", "node-0"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
    }

    public void testRespectsAssignmentByGatewayAllocators() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        final var routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState).mutable();
        for (var iterator = routingAllocation.routingNodes().unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            if (shardRouting.shardId().id() == 0 && shardRouting.primary()) {
                routingAllocation.routingNodes()
                    .startShard(iterator.initialize("node-2", null, 0L, routingAllocation.changes()), routingAllocation.changes(), 0L);
                break;
            }
        }

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            DesiredBalanceInput.create(randomNonNegativeLong(), routingAllocation),
            queue(),
            input -> true
        );

        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-2", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );

    }

    public void testSimulatesAchievingDesiredBalanceBeforeDelegating() {

        var allocateCalled = new AtomicBoolean();
        var desiredBalanceComputer = createDesiredBalanceComputer(new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                assertTrue(allocateCalled.compareAndSet(false, true));
                // whatever the allocation in the current cluster state, the desired balance service should start by moving all the
                // known shards to their desired locations before delegating to the inner allocator
                for (var routingNode : allocation.routingNodes()) {
                    assertThat(
                        allocation.routingNodes().toString(),
                        routingNode.numberOfOwningShards(),
                        equalTo(routingNode.nodeId().equals("node-2") ? 0 : 2)
                    );
                    for (var shardRouting : routingNode) {
                        assertTrue(shardRouting.toString(), shardRouting.started());
                    }
                }
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        });
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        // first, manually assign the shards to their expected locations to pre-populate the desired balance
        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var desiredRoutingNodes = clusterState.mutableRoutingNodes();
        for (var iterator = desiredRoutingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            desiredRoutingNodes.startShard(
                iterator.initialize(shardRouting.primary() ? "node-0" : "node-1", null, 0L, changes),
                changes,
                0L
            );
        }
        clusterState = rebuildRoutingTable(clusterState, desiredRoutingNodes);

        var desiredBalance1 = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState),
            queue(),
            input -> true
        );
        assertDesiredAssignments(
            desiredBalance1,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );

        // now create a cluster state with the routing table in a random state
        var randomRoutingNodes = clusterState.mutableRoutingNodes();
        for (int shard = 0; shard < 2; shard++) {
            var primaryRoutingState = randomFrom(ShardRoutingState.values());
            var replicaRoutingState = switch (primaryRoutingState) {
                case UNASSIGNED, INITIALIZING -> UNASSIGNED;
                case STARTED -> randomFrom(ShardRoutingState.values());
                case RELOCATING -> randomValueOtherThan(RELOCATING, () -> randomFrom(ShardRoutingState.values()));
            };
            var nodes = new ArrayList<>(List.of("node-0", "node-1", "node-2"));
            Randomness.shuffle(nodes);

            if (primaryRoutingState == UNASSIGNED) {
                continue;
            }
            for (var iterator = randomRoutingNodes.unassigned().iterator(); iterator.hasNext();) {
                var shardRouting = iterator.next();
                if (shardRouting.shardId().getId() == shard && shardRouting.primary()) {
                    switch (primaryRoutingState) {
                        case INITIALIZING -> iterator.initialize(nodes.remove(0), null, 0L, changes);
                        case STARTED -> randomRoutingNodes.startShard(iterator.initialize(nodes.remove(0), null, 0L, changes), changes, 0L);
                        case RELOCATING -> randomRoutingNodes.relocateShard(
                            randomRoutingNodes.startShard(iterator.initialize(nodes.remove(0), null, 0L, changes), changes, 0L),
                            nodes.remove(0),
                            0L,
                            MoveReason.CANNOT_REMAIN,
                            changes,
                            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                        );
                    }
                    break;
                }
            }

            if (replicaRoutingState == UNASSIGNED) {
                continue;
            }
            for (var iterator = randomRoutingNodes.unassigned().iterator(); iterator.hasNext();) {
                var shardRouting = iterator.next();
                if (shardRouting.shardId().getId() == shard && shardRouting.primary() == false) {
                    switch (replicaRoutingState) {
                        case INITIALIZING -> iterator.initialize(nodes.remove(0), null, 0L, changes);
                        case STARTED -> randomRoutingNodes.startShard(iterator.initialize(nodes.remove(0), null, 0L, changes), changes, 0L);
                        case RELOCATING -> randomRoutingNodes.relocateShard(
                            randomRoutingNodes.startShard(iterator.initialize(nodes.remove(0), null, 0L, changes), changes, 0L),
                            nodes.remove(0),
                            0L,
                            MoveReason.CANNOT_REMAIN,
                            changes,
                            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                        );
                    }
                    break;
                }
            }
        }
        clusterState = rebuildRoutingTable(clusterState, randomRoutingNodes);

        allocateCalled.set(false);

        var desiredBalance2 = desiredBalanceComputer.compute(desiredBalance1, createInput(clusterState), queue(), input -> true);
        assertDesiredAssignments(
            desiredBalance2,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)
            )
        );
        assertTrue(allocateCalled.get());
    }

    public void testNoDataNodes() {
        var desiredBalanceComputer = createDesiredBalanceComputer();
        var clusterState = createInitialClusterState(0);

        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            createInput(clusterState),
            queue(),
            input -> true
        );

        assertDesiredAssignments(desiredBalance, Map.of());
    }

    /**
     * The simulation starts every shard as soon as the allocator initializes it, so the allocator makes many moves in a call. However many
     * it makes before it is stopped, a drain must end with the drained node empty, every shard assigned, and the rest evenly balanced.
     */
    public void testDrainWithShardsStartedInline() {
        final int dataNodes = between(3, 6);
        final int shards = between(20, 100);
        final var input = drainInput(dataNodes, shards);

        final var allocateCalls = new AtomicInteger();
        final int callsWithOneChangeEach;
        {
            assertDrained(computeWithShardsStartedInline(input, false, allocateCalls), shards, dataNodes);
            callsWithOneChangeEach = allocateCalls.getAndSet(0);
        }
        assertDrained(computeWithShardsStartedInline(input, true, allocateCalls), shards, dataNodes);
        // the shards on node-0 are drained in batches
        assertThat(allocateCalls.get(), lessThan(callsWithOneChangeEach));
    }

    /**
     * New shards are assigned and the computer gets control back at once, so that it can publish them, instead of waiting for the
     * allocator to finish draining a node.
     */
    public void testNewShardsAreReturnedWithoutWaitingForADrain() {
        final int dataNodes = between(3, 6);
        final int shards = between(60, 100);
        final int startedShards = shards / 2;
        final var input = drainInput(dataNodes, shards, startedShards, Decision.NO, state -> ClusterInfo.EMPTY, true);
        final var settings = Settings.builder()
            // do not allow any grace period to finish the computation
            .put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "0s")
            .put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), true)
            .build();

        final var desiredBalance = computeDrain(input, settings, TimeProviderUtils.create(() -> 0L), new AtomicInteger());

        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        // the new shards were assigned and the computer got control back before a single shard was moved off the drained node
        assertThat(shardsOnNode0(desiredBalance), equalTo(startedShards));
    }

    /**
     * The time allowed for assigning new shards is checked while the allocator makes moves, not only between its calls, so a call, which
     * is unlimited by default, does not make every move of a drain before the computer checks it.
     */
    public void testNewShardsAreReturnedWhenTheTimeAllowedEndsDuringACall() {
        final int dataNodes = between(3, 6);
        final int shards = between(60, 100);
        final int startedShards = shards / 2;
        // all on the drained node, so that a few moves cannot drain it
        final var input = drainInput(dataNodes, shards, startedShards, Decision.NO, state -> ClusterInfo.EMPTY, true);
        // every reading of the clock advances it by a millisecond
        final var clock = new AtomicLong();
        final var settings = Settings.builder()
            .put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "5ms")
            .put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), true)
            .build();

        final var allocateCalls = new AtomicInteger();

        final var desiredBalance = computeDrain(input, settings, TimeProviderUtils.create(clock::incrementAndGet), allocateCalls);

        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        // the call that assigned the new shards went on to make some moves and was stopped by the time allowed, so there was only one
        assertThat(allocateCalls.get(), equalTo(1));
        // the clock allows only a few moves, and node-0 started with many more shards than that
        assertThat(shardsOnNode0(desiredBalance), allOf(greaterThan(0), lessThan(startedShards)));
    }

    /**
     * Newer input is yielded to while the allocator makes moves, not only between its calls, so a call, which is unlimited by default,
     * does not make every move of a drain before the computer checks for it.
     */
    public void testYieldsToNewInputDuringACall() {
        final int dataNodes = between(3, 6);
        final int shards = between(60, 100);
        final var input = drainInput(dataNodes, shards, shards, Decision.NO, state -> ClusterInfo.EMPTY, true);
        final var freshnessChecks = new AtomicInteger();
        final int checksBeforeNewInput = between(2, 5);

        final var desiredBalance = computeDrain(
            input,
            Settings.builder().put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), true).build(),
            TimeProviderUtils.create(() -> 0L),
            new AtomicInteger(),
            ignored -> {},
            ignored -> freshnessChecks.incrementAndGet() <= checksBeforeNewInput
        );

        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.YIELD_TO_NEW_INPUT));
        // some shards were moved before the newer input was seen, but not all of them
        assertThat(shardsOnNode0(desiredBalance), greaterThan(0));
        assertThat(shardsOnNode0(desiredBalance), lessThan(shards));
    }

    /**
     * The time allowed for assigning new shards also ends a later call of the allocator, not only the call that assigned them. The first
     * call assigns the new shards and has nothing else to do, as nothing can yet be moved off node-0, so it returns within the time
     * allowed. By the second call every shard on node-0 has to move, which is far more than fits in the time that is left.
     */
    public void testNewShardsDeadlineEndsALaterCallOfTheAllocator() {
        final int dataNodes = between(3, 6);
        final int shards = between(200, 260);
        final int startedShards = shards / 2;
        final var clusterState = drainClusterState(dataNodes, shards, startedShards, true);
        final var allocateCalls = new AtomicInteger();
        final var input = DesiredBalanceInput.create(
            randomInt(),
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
                @Override
                public Decision canRemain(
                    IndexMetadata indexMetadata,
                    ShardRouting shardRouting,
                    RoutingNode node,
                    RoutingAllocation allocation
                ) {
                    // the first call of the allocator is the one that has already started when this is asked, so it keeps every shard
                    return node.nodeId().equals("node-0") && allocateCalls.get() > 1 ? Decision.NO : Decision.YES;
                }

                @Override
                public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                    return node.nodeId().equals("node-0") ? Decision.NO : Decision.YES;
                }

                @Override
                public Decision canRebalance(RoutingAllocation allocation) {
                    // so that the first call has nothing to move
                    return Decision.NO;
                }
            }).build()
        );
        // every reading of the clock advances it by a millisecond
        final var clock = new AtomicLong();
        final var settings = Settings.builder()
            .put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "40ms")
            .put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), true)
            .build();

        final var desiredBalance = computeDrain(input, settings, TimeProviderUtils.create(clock::incrementAndGet), allocateCalls);

        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        // the first call returned within the time allowed, and the time ran out in the second
        assertThat(allocateCalls.get(), equalTo(2));
        // the clock allows only a few moves, and node-0 started with many more shards than that
        assertThat(shardsOnNode0(desiredBalance), greaterThan(0));
    }

    private static int shardsOnNode0(DesiredBalance desiredBalance) {
        return (int) desiredBalance.assignments().values().stream().filter(assignment -> assignment.nodeIds().contains("node-0")).count();
    }

    /**
     * Not-preferred shards are moved one per node in a pass, each decided again after the previous move, and the drain still ends with
     * the node empty and every shard assigned.
     */
    public void testNotPreferredDrainWithShardsStartedInline() {
        final int dataNodes = between(3, 6);
        final int shards = between(20, 100);
        final var input = drainInput(dataNodes, shards, Decision.NOT_PREFERRED);

        for (boolean startShardsInline : new boolean[] { false, true }) {
            final var desiredBalance = computeWithShardsStartedInline(input, startShardsInline, new AtomicInteger());
            assertThat(desiredBalance.assignments().size(), equalTo(shards));
            for (var assignment : desiredBalance.assignments().values()) {
                assertThat(assignment.unassigned(), equalTo(0));
                assertThat(assignment.nodeIds().contains("node-0"), equalTo(false));
            }
        }
    }

    /**
     * However many moves the allocator makes per call, the simulated disk space and write load of every node at the end of a drain are
     * those of the final placement: the polled values, with each shard's size and write load taken off the node it left and added to the
     * node it reached, so that nothing drifts over the many simulated moves.
     */
    public void testSimulatedClusterInfoMatchesThePlacementAfterADrain() {
        final int dataNodes = between(3, 6);
        final int shards = between(20, 100);
        final int writeThreads = 8;
        final long diskSize = 1_000_000L;
        final var sizes = new HashMap<ShardId, Long>();
        final var writeLoads = new HashMap<ShardId, Double>();
        final Function<ClusterState, ClusterInfo> clusterInfo = state -> {
            final var usedBytes = new HashMap<String, Long>();
            final var writeLoad = new HashMap<String, Double>();
            final var shardSizes = new HashMap<String, Long>();
            final var dataPath = new HashMap<NodeAndShard, String>();
            for (RoutingNode routingNode : state.getRoutingNodes()) {
                for (ShardRouting shard : routingNode) {
                    final long size = sizes.computeIfAbsent(shard.shardId(), ignored -> randomLongBetween(1, 1_000));
                    final double load = writeLoads.computeIfAbsent(shard.shardId(), ignored -> randomIntBetween(0, 8) * 0.25);
                    usedBytes.merge(routingNode.nodeId(), size, Long::sum);
                    writeLoad.merge(routingNode.nodeId(), load, Double::sum);
                    shardSizes.put(shardIdentifierFromRouting(shard), size);
                    dataPath.put(NodeAndShard.from(shard), "/data");
                }
            }
            final var disk = new HashMap<String, DiskUsage>();
            final var threadPools = new HashMap<String, NodeUsageStatsForThreadPools>();
            for (RoutingNode routingNode : state.getRoutingNodes()) {
                final String nodeId = routingNode.nodeId();
                disk.put(nodeId, new DiskUsage(nodeId, nodeId, "/data", diskSize, diskSize - usedBytes.getOrDefault(nodeId, 0L)));
                threadPools.put(
                    nodeId,
                    new NodeUsageStatsForThreadPools(
                        nodeId,
                        Map.of(
                            ThreadPool.Names.WRITE,
                            new NodeUsageStatsForThreadPools.ThreadPoolUsageStats(
                                writeThreads,
                                (float) (writeLoad.getOrDefault(nodeId, 0.0) / writeThreads),
                                0L
                            )
                        )
                    )
                );
            }
            return ClusterInfo.builder()
                .leastAvailableSpaceUsage(disk)
                .mostAvailableSpaceUsage(disk)
                .shardSizes(shardSizes)
                .dataPath(dataPath)
                .shardWriteLoads(writeLoads)
                .nodeUsageStatsForThreadPools(threadPools)
                .build();
        };
        final var clusterState = drainClusterState(dataNodes, shards, shards, false);
        // Once the shards are started inline, the simulated cluster info a decider sees after a move, and before the next one in the same
        // call of the allocator, matches the placement of the shards then.
        final var checkAfterEachMove = new AtomicBoolean();
        final var input = DesiredBalanceInput.create(
            randomInt(),
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
                @Override
                public Decision canRemain(
                    IndexMetadata indexMetadata,
                    ShardRouting shardRouting,
                    RoutingNode node,
                    RoutingAllocation allocation
                ) {
                    assertSimulatedClusterInfoMatchesPlacement(allocation);
                    return node.nodeId().equals("node-0") ? Decision.NO : Decision.YES;
                }

                @Override
                public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                    assertSimulatedClusterInfoMatchesPlacement(allocation);
                    return node.nodeId().equals("node-0") ? Decision.NO : Decision.YES;
                }

                private void assertSimulatedClusterInfoMatchesPlacement(RoutingAllocation allocation) {
                    if (checkAfterEachMove.get()) {
                        final var usedBytes = new HashMap<String, Long>();
                        final var writeLoad = new HashMap<String, Double>();
                        for (RoutingNode routingNode : allocation.routingNodes()) {
                            for (ShardRouting shard : routingNode) {
                                usedBytes.merge(routingNode.nodeId(), sizes.get(shard.shardId()), Long::sum);
                                writeLoad.merge(routingNode.nodeId(), writeLoads.get(shard.shardId()), Double::sum);
                            }
                        }
                        assertSimulatedClusterInfo(allocation.clusterInfo(), dataNodes, diskSize, writeThreads, usedBytes, writeLoad);
                    }
                }
            }).clusterInfo(clusterInfo.apply(clusterState)).build()
        );

        for (boolean startShardsInline : new boolean[] { false, true }) {
            checkAfterEachMove.set(startShardsInline);
            final var simulated = new AtomicReference<ClusterInfo>();
            final var desiredBalance = computeDrain(
                input,
                Settings.builder().put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), startShardsInline).build(),
                TimeProviderUtils.create(() -> 0L),
                new AtomicInteger(),
                allocation -> simulated.set(allocation.clusterInfo())
            );
            assertDrained(desiredBalance, shards, dataNodes);

            final var expectedUsedBytes = new HashMap<String, Long>();
            final var expectedWriteLoad = new HashMap<String, Double>();
            for (var entry : desiredBalance.assignments().entrySet()) {
                for (String nodeId : entry.getValue().nodeIds()) {
                    expectedUsedBytes.merge(nodeId, sizes.get(entry.getKey()), Long::sum);
                    expectedWriteLoad.merge(nodeId, writeLoads.get(entry.getKey()), Double::sum);
                }
            }
            assertSimulatedClusterInfo(simulated.get(), dataNodes, diskSize, writeThreads, expectedUsedBytes, expectedWriteLoad);
        }
    }

    private static void assertSimulatedClusterInfo(
        ClusterInfo clusterInfo,
        int dataNodes,
        long diskSize,
        int writeThreads,
        Map<String, Long> expectedUsedBytes,
        Map<String, Double> expectedWriteLoad
    ) {
        for (int node = 0; node < dataNodes; node++) {
            final String nodeId = "node-" + node;
            assertThat(
                "free disk on " + nodeId,
                clusterInfo.getNodeMostAvailableDiskUsages().get(nodeId).freeBytes(),
                equalTo(diskSize - expectedUsedBytes.getOrDefault(nodeId, 0L))
            );
            assertThat(
                "write utilization on " + nodeId,
                (double) clusterInfo.getNodeUsageStatsForThreadPools()
                    .get(nodeId)
                    .threadPoolUsageStatsMap()
                    .get(ThreadPool.Names.WRITE)
                    .averageThreadPoolUtilization(),
                closeTo(expectedWriteLoad.getOrDefault(nodeId, 0.0) / writeThreads, 1e-6)
            );
        }
    }

    /** Everything starts on node-0 or node-1, and node-0 is then drained. */
    private static DesiredBalanceInput drainInput(int dataNodes, int shards) {
        return drainInput(dataNodes, shards, Decision.NO);
    }

    private static DesiredBalanceInput drainInput(int dataNodes, int shards, Decision canRemainOnDrainedNode) {
        return drainInput(dataNodes, shards, shards, canRemainOnDrainedNode);
    }

    /** As {@link #drainInput(int, int)}, but only the first {@code startedShards} shards are started, the rest are new and unassigned. */
    private static DesiredBalanceInput drainInput(int dataNodes, int shards, int startedShards, Decision canRemainOnDrainedNode) {
        return drainInput(dataNodes, shards, startedShards, canRemainOnDrainedNode, state -> ClusterInfo.EMPTY);
    }

    private static DesiredBalanceInput drainInput(
        int dataNodes,
        int shards,
        int startedShards,
        Decision canRemainOnDrainedNode,
        Function<ClusterState, ClusterInfo> clusterInfo
    ) {
        return drainInput(dataNodes, shards, startedShards, canRemainOnDrainedNode, clusterInfo, false);
    }

    /** @param allOnDrainedNode whether every started shard starts on node-0, which is then drained, and not on node-0 or node-1 */
    private static DesiredBalanceInput drainInput(
        int dataNodes,
        int shards,
        int startedShards,
        Decision canRemainOnDrainedNode,
        Function<ClusterState, ClusterInfo> clusterInfo,
        boolean allOnDrainedNode
    ) {
        final var clusterState = drainClusterState(dataNodes, shards, startedShards, allOnDrainedNode);

        return DesiredBalanceInput.create(
            randomInt(),
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
                @Override
                public Decision canRemain(
                    IndexMetadata indexMetadata,
                    ShardRouting shardRouting,
                    RoutingNode node,
                    RoutingAllocation allocation
                ) {
                    return node.nodeId().equals("node-0") ? canRemainOnDrainedNode : Decision.YES;
                }

                @Override
                public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                    return node.nodeId().equals("node-0") ? Decision.NO : Decision.YES;
                }
            }).clusterInfo(clusterInfo.apply(clusterState)).build()
        );
    }

    /**
     * @param allOnDrainedNode whether every started shard starts on node-0, which is then drained, and not on node-0 or node-1; the shards
     *                         that are not started are unassigned
     */
    private static ClusterState drainClusterState(int dataNodes, int shards, int startedShards, boolean allOnDrainedNode) {
        var clusterState = createInitialClusterState(dataNodes, shards, 0);

        final var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        final var routingNodes = clusterState.mutableRoutingNodes();
        int started = 0;
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext() && started < startedShards;) {
            iterator.next();
            final String node = allOnDrainedNode ? "node-0" : randomFrom("node-0", "node-1");
            routingNodes.startShard(iterator.initialize(node, null, 0L, changes), changes, 0L);
            started++;
        }
        return rebuildRoutingTable(clusterState, routingNodes);
    }

    private static void assertDrained(DesiredBalance desiredBalance, int shards, int dataNodes) {
        assertThat(desiredBalance.assignments().size(), equalTo(shards));
        final var shardsPerNode = new HashMap<String, Integer>();
        for (var assignment : desiredBalance.assignments().values()) {
            assertThat(assignment.unassigned(), equalTo(0));
            for (var nodeId : assignment.nodeIds()) {
                shardsPerNode.merge(nodeId, 1, Integer::sum);
            }
        }
        assertThat(shardsPerNode.containsKey("node-0"), equalTo(false));
        assertThat(shardsPerNode.size(), equalTo(dataNodes - 1));
        final var counts = shardsPerNode.values();
        assertThat(Collections.max(counts) - Collections.min(counts), lessThanOrEqualTo(1));
    }

    /**
     * A shard that cannot be allocated, and becomes allocatable because of a move made part-way through a batch, is allocated once the
     * batch ends rather than between the moves. The desired balance is then not necessarily the one a single move per iteration gives,
     * but it is complete and still has nothing left on the drained node.
     */
    public void testShardsMadeAllocatableDuringABatchAreAllocatedAfterIt() {
        final int shards = between(20, 60);
        var clusterState = createInitialClusterState(between(3, 6), shards, 1);

        final var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        final var routingNodes = clusterState.mutableRoutingNodes();
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            final var shardRouting = iterator.next();
            if (shardRouting.primary()) {
                routingNodes.startShard(iterator.initialize(randomFrom("node-0", "node-1"), null, 0L, changes), changes, 0L);
            }
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        final var input = DesiredBalanceInput.create(
            randomInt(),
            TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(new SameShardAllocationDecider(createBuiltInClusterSettings()), new AllocationDecider() {
                    @Override
                    public Decision canRemain(
                        IndexMetadata indexMetadata,
                        ShardRouting shardRouting,
                        RoutingNode node,
                        RoutingAllocation allocation
                    ) {
                        return node.nodeId().equals("node-0") ? Decision.NO : Decision.YES;
                    }

                    @Override
                    public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                        if (node.nodeId().equals("node-0")) {
                            return Decision.NO;
                        }
                        // replicas have to wait until node-0 is half drained
                        return shardRouting.primary() || allocation.routingNodes().node("node-0").size() <= shards / 4
                            ? Decision.YES
                            : Decision.NO;
                    }
                })
                .build()
        );

        for (boolean startShardsInline : new boolean[] { false, true }) {
            final var desiredBalance = computeWithShardsStartedInline(input, startShardsInline, new AtomicInteger());
            assertThat(desiredBalance.assignments().size(), equalTo(shards));
            for (var assignment : desiredBalance.assignments().values()) {
                assertThat(assignment.nodeIds().contains("node-0"), equalTo(false));
                assertThat(assignment.unassigned(), equalTo(0));
                assertThat(assignment.nodeIds().size(), equalTo(2));
            }
        }
    }

    private static DesiredBalance computeWithShardsStartedInline(
        DesiredBalanceInput input,
        boolean startShardsInline,
        AtomicInteger allocateCalls
    ) {
        return computeDrain(
            input,
            Settings.builder().put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), startShardsInline).build(),
            TimeProviderUtils.create(() -> 0L),
            allocateCalls
        );
    }

    private static DesiredBalance computeDrain(
        DesiredBalanceInput input,
        Settings settings,
        TimeProvider timeProvider,
        AtomicInteger allocateCalls
    ) {
        return computeDrain(input, settings, timeProvider, allocateCalls, ignored -> {});
    }

    /** @param afterAllocate sees the allocation, with the simulated cluster info, each time the allocator returns */
    private static DesiredBalance computeDrain(
        DesiredBalanceInput input,
        Settings settings,
        TimeProvider timeProvider,
        AtomicInteger allocateCalls,
        Consumer<RoutingAllocation> afterAllocate
    ) {
        return computeDrain(input, settings, timeProvider, allocateCalls, afterAllocate, ignored -> true);
    }

    private static DesiredBalance computeDrain(
        DesiredBalanceInput input,
        Settings settings,
        TimeProvider timeProvider,
        AtomicInteger allocateCalls,
        Consumer<RoutingAllocation> afterAllocate,
        Predicate<DesiredBalanceInput> isFresh
    ) {
        final var allocator = new BalancedShardsAllocator(settings);
        return new DesiredBalanceComputer(createBuiltInClusterSettings(settings), timeProvider, new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                allocateCalls.incrementAndGet();
                allocator.allocate(allocation);
                afterAllocate.accept(allocation);
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        }, TEST_ONLY_EXPLAINER).compute(DesiredBalance.BECOME_MASTER_INITIAL, input, new LinkedList<>(), isFresh);
    }

    public void testAppliesMoveCommands() {
        var desiredBalanceComputer = createDesiredBalanceComputer(new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                // This runs after the move commands have been applied, we assert that the relocating shards caused by the move
                // commands are all started by the simulation.
                assertThat(
                    "unexpected relocating shards: " + allocation.routingNodes(),
                    allocation.routingNodes().getRelocatingShardCount(),
                    equalTo(0)
                );
                assertThat(Iterators.toList(allocation.routingNodes().node("node-2").started().iterator()), hasSize(2));
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        });
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var routingNodes = clusterState.mutableRoutingNodes();
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            routingNodes.startShard(iterator.initialize(shardRouting.primary() ? "node-0" : "node-1", null, 0L, changes), changes, 0L);
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        final var dataNodeIds = clusterState.nodes().getDataNodes().keySet();
        for (var nodeId : List.of("node-0", "node-1")) {
            final var desiredBalanceInput = DesiredBalanceInput.create(
                randomInt(),
                TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
                    @Override
                    public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                        // Move command works every decision except NO
                        return randomFrom(Decision.YES, Decision.THROTTLE, Decision.NOT_PREFERRED);
                    }
                }).build()
            );
            var desiredBalance = desiredBalanceComputer.compute(
                DesiredBalance.BECOME_MASTER_INITIAL,
                desiredBalanceInput,
                queue(
                    new MoveAllocationCommand(index.getName(), 0, nodeId, "node-2"),
                    new MoveAllocationCommand(index.getName(), 1, nodeId, "node-2")
                ),
                input -> true
            );

            final Set<String> expectedNodeIds = Sets.difference(dataNodeIds, Set.of(nodeId));
            assertDesiredAssignments(
                desiredBalance,
                Map.of(
                    new ShardId(index, 0),
                    new ShardAssignment(expectedNodeIds, 2, 0, 0),
                    new ShardId(index, 1),
                    new ShardAssignment(expectedNodeIds, 2, 0, 0)
                )
            );
        }
    }

    public void testCannotApplyMoveCommand() {
        var desiredBalanceComputer = createDesiredBalanceComputer(new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                // This runs after the move commands have been executed and failed, we assert that no movement should be seen
                // in the routing nodes.
                assertThat(
                    "unexpected relocating shards: " + allocation.routingNodes(),
                    allocation.routingNodes().getRelocatingShardCount(),
                    equalTo(0)
                );
                assertThat(allocation.routingNodes().node("node-2").isEmpty(), equalTo(true));
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        });
        var clusterState = createInitialClusterState(3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var changes = new RoutingChangesObserver.DelegatingRoutingChangesObserver();
        var routingNodes = clusterState.mutableRoutingNodes();
        for (var iterator = routingNodes.unassigned().iterator(); iterator.hasNext();) {
            var shardRouting = iterator.next();
            routingNodes.startShard(iterator.initialize(shardRouting.primary() ? "node-0" : "node-1", null, 0L, changes), changes, 0L);
        }
        clusterState = rebuildRoutingTable(clusterState, routingNodes);

        final var desiredBalanceInput = DesiredBalanceInput.create(
            randomInt(),
            TestRoutingAllocationFactory.forClusterState(clusterState).allocationDeciders(new AllocationDecider() {
                @Override
                public Decision canAllocate(ShardRouting shardRouting, RoutingNode node, RoutingAllocation allocation) {
                    // Always return NO so that AllocationCommands will silently fail.
                    return Decision.NO;
                }
            }).build()
        );
        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            desiredBalanceInput,
            queue(
                new MoveAllocationCommand(index.getName(), 0, randomFrom("node-0", "node-1"), "node-2"),
                new MoveAllocationCommand(index.getName(), 1, randomFrom("node-0", "node-1"), "node-2")
            ),
            input -> true
        );

        final Set<String> expectedNodeIds = Set.of("node-0", "node-1");
        assertDesiredAssignments(
            desiredBalance,
            Map.of(
                new ShardId(index, 0),
                new ShardAssignment(expectedNodeIds, 2, 0, 0),
                new ShardId(index, 1),
                new ShardAssignment(expectedNodeIds, 2, 0, 0)
            )
        );
    }

    public void testDesiredBalanceShouldConvergeInABigCluster() {
        var nodes = randomIntBetween(3, 7);
        var nodeIds = new ArrayList<String>(nodes);
        var discoveryNodesBuilder = DiscoveryNodes.builder();
        var usedDiskSpace = Maps.<String, Long>newMapWithExpectedSize(nodes);
        for (int node = 0; node < nodes; node++) {
            var nodeId = "node-" + node;
            nodeIds.add(nodeId);
            discoveryNodesBuilder.add(newNode(nodeId));
            usedDiskSpace.put(nodeId, 0L);
        }

        var indices = scaledRandomIntBetween(1, 500);
        var totalShards = 0;
        var totalShardsSize = 0L;

        var shardSizes = new HashMap<String, Long>();
        var dataPath = new HashMap<NodeAndShard, String>();

        var metadataBuilder = Metadata.builder();
        var routingTableBuilder = RoutingTable.builder();
        for (int i = 0; i < indices; i++) {
            var indexName = "index-" + i;
            var shards = randomIntBetween(1, 10);
            var replicas = scaledRandomIntBetween(1, nodes - 1);
            totalShards += shards * (replicas + 1);
            var inSyncIds = randomList(shards * (replicas + 1), shards * (replicas + 1), () -> UUIDs.randomBase64UUID(random()));
            var shardSize = randomLongBetween(10_000_000L, 10_000_000_000L);

            var indexMetadataBuilder = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), shards, replicas));
            if (randomBoolean()) {
                indexMetadataBuilder.shardSizeInBytesForecast(smallShardSizeDeviation(shardSize));
            }

            for (int shard = 0; shard < shards; shard++) {
                indexMetadataBuilder.putInSyncAllocationIds(
                    shard,
                    Set.copyOf(inSyncIds.subList(shard * (replicas + 1), (shard + 1) * (replicas + 1)))
                );
            }
            metadataBuilder.put(indexMetadataBuilder);

            var indexId = metadataBuilder.get(indexName).getIndex();
            var indexRoutingTableBuilder = IndexRoutingTable.builder(indexId);

            for (int shard = 0; shard < shards; shard++) {
                var remainingNodeIds = new ArrayList<>(nodeIds);
                var shardId = new ShardId(indexId, shard);
                var thisShardSize = smallShardSizeDeviation(shardSize);

                var primaryNodeId = pickAndRemoveRandomValueFrom(remainingNodeIds);
                shardSizes.put(shardIdentifierFromRouting(shardId, true), thisShardSize);
                totalShardsSize += thisShardSize;
                dataPath.put(new NodeAndShard(primaryNodeId, shardId), "/data");
                usedDiskSpace.compute(primaryNodeId, (k, v) -> v + thisShardSize);
                var primaryState = randomIntBetween(0, 9) == 0 ? INITIALIZING : STARTED;
                indexRoutingTableBuilder.addShard(
                    shardRoutingBuilder(shardId, primaryNodeId, true, primaryState).withAllocationId(
                        AllocationId.newInitializing(inSyncIds.get(shard * (replicas + 1)))
                    ).build()
                );

                remainingNodeIds.add(null);// to simulate unassigned shard
                for (int replica = 0; replica < replicas; replica++) {
                    var replicaNodeId = pickAndRemoveRandomValueFrom(remainingNodeIds);
                    shardSizes.put(shardIdentifierFromRouting(shardId, false), thisShardSize);
                    totalShardsSize += thisShardSize;
                    if (replicaNodeId != null) {
                        dataPath.put(new NodeAndShard(replicaNodeId, shardId), "/data");
                        usedDiskSpace.compute(replicaNodeId, (k, v) -> v + thisShardSize);
                    }
                    var replicaState = randomIntBetween(0, 9) == 0 ? INITIALIZING : STARTED;
                    if (primaryState == INITIALIZING || replicaNodeId == null) {
                        replicaState = UNASSIGNED;
                        replicaNodeId = null;
                    }
                    indexRoutingTableBuilder.addShard(
                        shardRoutingBuilder(shardId, replicaNodeId, false, replicaState).withAllocationId(
                            AllocationId.newInitializing(inSyncIds.get(shard * (replicas + 1) + 1 + replica))
                        ).build()
                    );
                }

            }
            routingTableBuilder.add(indexRoutingTableBuilder);
        }

        logger.info("Simulating cluster with [{}] nodes and [{}] shards", nodes, totalShards);

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .metadata(metadataBuilder)
            .routingTable(routingTableBuilder)
            .build();

        var iteration = new AtomicInteger(0);

        long diskSize = Math.max(totalShardsSize / nodes, usedDiskSpace.values().stream().max(Long::compare).get()) * 120 / 100;
        assertTrue("Should have enough space for all shards", diskSize * nodes > totalShardsSize);

        var diskUsage = usedDiskSpace.entrySet()
            .stream()
            .collect(toMap(Map.Entry::getKey, it -> new DiskUsage(it.getKey(), it.getKey(), "/data", diskSize, diskSize - it.getValue())));

        var clusterInfo = ClusterInfo.builder()
            .leastAvailableSpaceUsage(diskUsage)
            .mostAvailableSpaceUsage(diskUsage)
            .shardSizes(shardSizes)
            .dataPath(dataPath)
            .build();

        var settings = Settings.EMPTY;

        var input = new DesiredBalanceInput(randomInt(), routingAllocationWithDecidersOf(clusterState, clusterInfo, settings), List.of());
        var desiredBalance = createDesiredBalanceComputer(new BalancedShardsAllocator(settings)).compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            input,
            queue(),
            ignored -> iteration.incrementAndGet() < 2000
        );

        var desiredDiskUsage = Maps.<String, Long>newMapWithExpectedSize(nodes);
        for (var assignment : desiredBalance.assignments().entrySet()) {
            var shardSize = Math.min(
                clusterInfo.getShardSize(assignment.getKey(), true),
                clusterInfo.getShardSize(assignment.getKey(), false)
            );
            for (String nodeId : assignment.getValue().nodeIds()) {
                desiredDiskUsage.compute(nodeId, (key, value) -> (value != null ? value : 0) + shardSize);
            }
        }

        assertThat(
            "Balance should converge, but exited by the iteration limit",
            desiredBalance.lastConvergedIndex(),
            equalTo(input.index())
        );
        logger.info("Balance converged after [{}] iterations", iteration.get());

        assertThat(
            "All desired disk usages " + desiredDiskUsage + " should be smaller then actual disk sizes: " + diskSize,
            desiredDiskUsage.values(),
            everyItem(lessThanOrEqualTo(diskSize))
        );
    }

    private static long smallShardSizeDeviation(long originalSize) {
        var deviation = randomIntBetween(-5, 5);
        return originalSize * (100 + deviation) / 100;
    }

    private String pickAndRemoveRandomValueFrom(List<String> values) {
        var value = randomFrom(values);
        values.remove(value);
        return value;
    }

    public void testRecordsAndCarriesComputedMoveReasons() {
        final var settings = Settings.builder().put(AllocationService.PRESERVE_DECISION_LABELS_SETTING.getKey(), true).build();
        final var indexMetadata = IndexMetadata.builder("index")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put("index.routing.allocation.exclude._id", "node-1"))
            .build();
        final var shardId = new ShardId(indexMetadata.getIndex(), 0);
        final var key = new DesiredBalance.ShardCopy(shardId, "node-1");
        final var cannotRemain = new MoveReason(MoveType.CANNOT_REMAIN, "filter");
        final var computer = createDesiredBalanceComputer(new BalancedShardsAllocator(settings));

        // the shard cannot remain on node-1, so the computation moves it and records why
        final var onNode1 = twoNodeClusterState(indexMetadata, newShardRouting(shardId, "node-1", null, true, STARTED));
        final var balance1 = computer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            new DesiredBalanceInput(1, routingAllocationWithDecidersOf(onNode1, ClusterInfo.EMPTY, settings), List.of()),
            queue(),
            ignored -> true
        );
        assertThat(balance1.getAssignment(shardId).nodeIds(), equalTo(Set.of("node-0")));
        assertThat(balance1.computedMoveReasons(), equalTo(Map.of(key, cannotRemain)));

        // the move is still pending: the next computation inherits the target and carries the reason forward
        final var balance2 = computer.compute(
            balance1,
            new DesiredBalanceInput(2, routingAllocationWithDecidersOf(onNode1, ClusterInfo.EMPTY, settings), List.of()),
            queue(),
            ignored -> true
        );
        assertThat(balance2.computedMoveReasons(), equalTo(Map.of(key, cannotRemain)));

        // once the shard has moved there is nothing to carry
        final var onNode0 = twoNodeClusterState(indexMetadata, newShardRouting(shardId, "node-0", null, true, STARTED));
        final var balance3 = computer.compute(
            balance2,
            new DesiredBalanceInput(3, routingAllocationWithDecidersOf(onNode0, ClusterInfo.EMPTY, settings), List.of()),
            queue(),
            ignored -> true
        );
        assertThat(balance3.computedMoveReasons(), anEmptyMap());
    }

    private static ClusterState twoNodeClusterState(IndexMetadata indexMetadata, ShardRouting shard) {
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-0")).add(newNode("node-1")))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(indexMetadata.getIndex()).addShard(shard)))
            .build();
    }

    /** A cluster state with a single primary initializing on node-0, as the allocator leaves it when it assigns a shard. */
    private static ClusterState clusterStateWithInitializingShard() {
        final var indexMetadata = IndexMetadata.builder("index").settings(indexSettings(IndexVersion.current(), 1, 0)).build();
        final var shardId = new ShardId(indexMetadata.getIndex(), 0);
        return twoNodeClusterState(indexMetadata, newShardRouting(shardId, "node-0", null, true, INITIALIZING));
    }

    public void testStopsAfterFirstChangeReportsEachChangeOnceWhenCollecting() {
        final var allocation = routingAllocationOf(clusterStateWithInitializingShard()).mutableCloneForSimulation();
        final var strategy = new DesiredBalanceComputer.StopsAfterFirstChange(allocation, new ClusterInfoSimulator(allocation));

        // the shard is left initializing by the allocator, and collecting starts it
        assertTrue(strategy.collectChanges());
        assertFalse(allocation.routingNodes().node("node-0").iterator().next().initializing());

        // nothing is initializing now, so there is nothing more to report
        assertFalse(strategy.collectChanges());
    }

    public void testStartsShardsInlineReportsEachChangeOnceWhenCollecting() {
        final var clusterState = clusterStateWithInitializingShard();
        final var allocation = routingAllocationOf(clusterState).mutableCloneForSimulation();
        final var strategy = new DesiredBalanceComputer.StartsShardsInline(
            allocation,
            new ClusterInfoSimulator(allocation),
            new DesiredBalanceComputer.EarlyTermination(ignored -> true, createInput(clusterState), 0L, Long.MAX_VALUE),
            TimeProviderUtils.create(() -> 0L)
        );

        // nothing has been started yet
        assertFalse(strategy.collectChanges());

        // the shard is started when the allocator reports it, so it is a change although nothing is left initializing
        final var initializing = allocation.routingNodes().node("node-0").iterator().next();
        assertTrue(strategy.shardInitialized(initializing).started());
        assertTrue(strategy.collectChanges());

        // the change has been reported, so it is not reported again
        assertFalse(strategy.collectChanges());
    }

    public void testComputeConsideringShardSizes() {

        var discoveryNodesBuilder = DiscoveryNodes.builder().add(newNode("node-0")).add(newNode("node-1")).add(newNode("node-2"));

        var metadataBuilder = Metadata.builder();
        var routingTableBuilder = RoutingTable.builder();

        ShardRouting index0PrimaryShard;
        ShardRouting index0ReplicaShard;
        {
            var indexName = "index-0";

            metadataBuilder.put(
                IndexMetadata.builder(indexName)
                    .settings(indexSettings(IndexVersion.current(), 1, 1).put("index.routing.allocation.exclude._id", "node-2"))
            );

            var indexId = metadataBuilder.get(indexName).getIndex();
            var shardId = new ShardId(indexId, 0);

            index0PrimaryShard = newShardRouting(shardId, "node-1", null, true, STARTED);
            index0ReplicaShard = switch (randomIntBetween(0, 6)) {
                // shard is started on the desired node
                case 0 -> newShardRouting(shardId, "node-0", null, false, STARTED);
                // shard is initializing on the desired node
                case 1 -> newShardRouting(shardId, "node-0", null, false, INITIALIZING);
                // shard is initializing on the undesired node
                case 2 -> newShardRouting(shardId, "node-2", null, false, INITIALIZING);
                // shard started on undesired node, assumed to be relocated to the desired node in the future
                case 3 -> newShardRouting(shardId, "node-2", null, false, STARTED);
                // shard is already relocating to the desired node
                case 4 -> newShardRouting(shardId, "node-2", "node-0", false, RELOCATING);
                // shard is relocating to the undesired node
                case 5 -> newShardRouting(shardId, "node-0", "node-2", false, RELOCATING);
                // shard is unassigned
                case 6 -> newShardRouting(shardId, null, null, false, UNASSIGNED);
                default -> throw new IllegalStateException();
            };

            routingTableBuilder.add(IndexRoutingTable.builder(indexId).addShard(index0PrimaryShard).addShard(index0ReplicaShard));
        }

        for (int i = 1; i < 10; i++) {
            var indexName = "index-" + i;

            metadataBuilder.put(
                IndexMetadata.builder(indexName)
                    .settings(indexSettings(IndexVersion.current(), 1, 0).put("index.routing.allocation.exclude._id", "node-2"))
            );

            var indexId = metadataBuilder.get(indexName).getIndex();
            var shardId = new ShardId(indexId, 0);

            routingTableBuilder.add(
                IndexRoutingTable.builder(indexId).addShard(newShardRouting(shardId, i == 1 ? "node-0" : "node-1", null, true, STARTED))
            );
        }

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodesBuilder)
            .metadata(metadataBuilder)
            .routingTable(routingTableBuilder)
            .build();

        var node0RemainingBytes = (index0ReplicaShard.started() || index0ReplicaShard.relocating())
            && Objects.equals(index0ReplicaShard.currentNodeId(), "node-0") ? 100 : 600;

        var clusterInfo = new ClusterInfoTestBuilder().withNode("node-0", 1000, node0RemainingBytes)
            .withNode("node-1", 1000, 100)
            .withNode("node-2", 1000, 1000)
            // node-0 & node-1
            .withShard(findShard(clusterState, "index-0", true), 500)
            .withShard(findShard(clusterState, "index-0", false), 500)
            // node-0
            .withShard(findShard(clusterState, "index-1", true), 400)
            // node-1
            .withShard(findShard(clusterState, "index-2", true), 50)
            .withShard(findShard(clusterState, "index-3", true), 50)
            .withShard(findShard(clusterState, "index-4", true), 50)
            .withShard(findShard(clusterState, "index-5", true), 50)
            .withShard(findShard(clusterState, "index-6", true), 50)
            .withShard(findShard(clusterState, "index-7", true), 50)
            .withShard(findShard(clusterState, "index-8", true), 50)
            .withShard(findShard(clusterState, "index-9", true), 50)
            .build();

        var settings = Settings.builder()
            // force as many iterations as possible to accumulate the diff
            .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey(), "1")
            // have a small gap to keep allocating the shards
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey(), "97%")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey(), "98%")
            .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING.getKey(), "99%")
            .build();

        var initial = new DesiredBalance(
            1,
            Map.ofEntries(
                Map.entry(findShardId(clusterState, "index-0"), new ShardAssignment(Set.of("node-0", "node-1"), 2, 0, 0)),
                Map.entry(findShardId(clusterState, "index-1"), new ShardAssignment(Set.of("node-0"), 1, 0, 0))
            )
        );

        var desiredBalance = createDesiredBalanceComputer(new BalancedShardsAllocator(settings)).compute(
            initial,
            new DesiredBalanceInput(randomInt(), routingAllocationWithDecidersOf(clusterState, clusterInfo, settings), List.of()),
            queue(),
            input -> true
        );

        var resultDiskUsage = new HashMap<String, Long>();
        for (var assignment : desiredBalance.assignments().entrySet()) {
            for (String nodeId : assignment.getValue().nodeIds()) {
                var size = Objects.requireNonNull(clusterInfo.getShardSize(assignment.getKey(), true));
                resultDiskUsage.compute(nodeId, (k, v) -> v == null ? size : v + size);
            }
        }

        assertThat(resultDiskUsage, allOf(aMapWithSize(2), hasEntry("node-0", 950L), hasEntry("node-1", 850L)));
    }

    public void testAccountForSizeOfMisplacedShardsDuringNewComputation() {

        var snapshot = new Snapshot("repository", new SnapshotId("snapshot", randomUUID()));

        var clusterInfoBuilder = new ClusterInfoTestBuilder().withNode(
            "node-1",
            ByteSizeValue.ofGb(10).getBytes(),
            ByteSizeValue.ofGb(2).getBytes()
        ).withNode("node-2", ByteSizeValue.ofGb(10).getBytes(), ByteSizeValue.ofGb(2).getBytes());
        var snapshotShardSizes = Maps.<InternalSnapshotsInfoService.SnapshotShard, Long>newHashMapWithExpectedSize(5);

        var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        // index-1 is allocated according to the desired balance
        var indexMetadata1 = IndexMetadata.builder("index-1").settings(indexSettings(IndexVersion.current(), 2, 0)).build();
        routingTableBuilder.add(
            IndexRoutingTable.builder(indexMetadata1.getIndex())
                .addShard(newShardRouting(shardIdFrom(indexMetadata1, 0), "node-1", true, STARTED))
                .addShard(newShardRouting(shardIdFrom(indexMetadata1, 1), "node-2", true, STARTED))
        );
        clusterInfoBuilder.withShard(shardIdFrom(indexMetadata1, 0), true, ByteSizeValue.ofGb(8).getBytes())
            .withShard(shardIdFrom(indexMetadata1, 1), true, ByteSizeValue.ofGb(8).getBytes());

        // index-2 is restored earlier but is not started on the desired node yet
        var indexMetadata2 = IndexMetadata.builder("index-2").settings(indexSettings(IndexVersion.current(), 1, 0)).build();
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata2), shardIdFrom(indexMetadata2, 0)),
            ByteSizeValue.ofGb(1).getBytes()
        );
        var index2SnapshotRecoverySource = new RecoverySource.SnapshotRecoverySource(
            "restore",
            snapshot,
            IndexVersion.current(),
            indexIdFrom(indexMetadata2)
        );
        switch (randomInt(3)) {
            // index is still unassigned
            case 0 -> routingTableBuilder.addAsNewRestore(indexMetadata2, index2SnapshotRecoverySource, Set.of());
            // index is initializing on desired node
            case 1 -> {
                ShardId index2ShardId = shardIdFrom(indexMetadata2, 0);
                routingTableBuilder.add(
                    IndexRoutingTable.builder(indexMetadata2.getIndex())
                        .addShard(
                            shardRoutingBuilder(index2ShardId, "node-1", true, INITIALIZING).withRecoverySource(
                                index2SnapshotRecoverySource
                            ).build()
                        )
                );
                if (randomBoolean()) {
                    // Shard is 75% downloaded
                    clusterInfoBuilder //
                        .withNodeUsedSpace("node-1", ByteSizeValue.ofMb(768).getBytes())
                        .withReservedSpace("node-1", ByteSizeValue.ofMb(256).getBytes(), index2ShardId);
                }
            }
            // index is initializing on undesired node
            case 2 -> {
                ShardId index2ShardId = shardIdFrom(indexMetadata2, 0);
                routingTableBuilder.add(
                    IndexRoutingTable.builder(indexMetadata2.getIndex())
                        .addShard(
                            shardRoutingBuilder(index2ShardId, "node-2", true, INITIALIZING).withRecoverySource(
                                index2SnapshotRecoverySource
                            ).build()
                        )
                );
                if (randomBoolean()) {
                    // Shard is 75% downloaded
                    clusterInfoBuilder //
                        .withNodeUsedSpace("node-2", ByteSizeValue.ofMb(768).getBytes())
                        .withReservedSpace("node-2", ByteSizeValue.ofMb(256).getBytes(), index2ShardId);
                }
            }
            // index is started on undesired node
            case 3 -> {
                routingTableBuilder.add(
                    IndexRoutingTable.builder(indexMetadata2.getIndex())
                        .addShard(newShardRouting(shardIdFrom(indexMetadata2, 0), "node-2", true, STARTED))
                );
                clusterInfoBuilder.withNodeUsedSpace("node-2", ByteSizeValue.ofGb(1).getBytes())
                    .withShard(shardIdFrom(indexMetadata2, 0), true, ByteSizeValue.ofGb(1).getBytes());
            }
            default -> throw new AssertionError("unexpected randomization");
        }

        // index-3 is restored as new from snapshot
        var indexMetadata3 = IndexMetadata.builder("index-3").settings(indexSettings(IndexVersion.current(), 2, 0)).build();
        routingTableBuilder.addAsNewRestore(
            indexMetadata3,
            new RecoverySource.SnapshotRecoverySource("restore", snapshot, IndexVersion.current(), indexIdFrom(indexMetadata3)),
            Set.of()
        );
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata3), shardIdFrom(indexMetadata3, 0)),
            ByteSizeValue.ofMb(512).getBytes()
        );
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata3), shardIdFrom(indexMetadata3, 1)),
            ByteSizeValue.ofMb(512).getBytes()
        );

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")).add(newNode("node-2")))
            .metadata(Metadata.builder().put(indexMetadata1, false).put(indexMetadata2, false).put(indexMetadata3, false).build())
            .routingTable(routingTableBuilder)
            .customs(
                Map.of(
                    RestoreInProgress.TYPE,
                    new RestoreInProgress.Builder().add(
                        new RestoreInProgress.Entry(
                            "restore",
                            snapshot,
                            RestoreInProgress.State.STARTED,
                            randomBoolean(),
                            List.of(indexMetadata2.getIndex().getName(), indexMetadata3.getIndex().getName()),
                            Map.ofEntries(
                                Map.entry(shardIdFrom(indexMetadata2, 0), new RestoreInProgress.ShardRestoreStatus(randomUUID())),
                                Map.entry(shardIdFrom(indexMetadata3, 0), new RestoreInProgress.ShardRestoreStatus(randomUUID())),
                                Map.entry(shardIdFrom(indexMetadata3, 1), new RestoreInProgress.ShardRestoreStatus(randomUUID()))
                            )
                        )
                    ).build()
                )
            )
            .build();

        var settings = Settings.EMPTY;
        var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(randomAllocationDeciders(settings, createBuiltInClusterSettings(settings)))
            .clusterInfo(clusterInfoBuilder.build())
            .shardSizeInfo(new SnapshotShardSizeInfo(snapshotShardSizes))
            .build();
        var initialDesiredBalance = new DesiredBalance(
            1,
            Map.ofEntries(
                Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                Map.entry(shardIdFrom(indexMetadata2, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0))
            )
        );
        var nextDesiredBalance = createDesiredBalanceComputer(new BalancedShardsAllocator()).compute(
            initialDesiredBalance,
            new DesiredBalanceInput(2, allocation, List.of()),
            queue(),
            input -> true
        );

        // both node-1 and node-2 has enough space to allocate either only [index-2] shard or both [index-3] shards
        assertThat(
            nextDesiredBalance.assignments(),
            anyOf(
                equalTo(
                    Map.ofEntries(
                        Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata2, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 0), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0))
                    )
                ),
                equalTo(
                    Map.ofEntries(
                        Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata2, 0), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 1), new ShardAssignment(Set.of("node-1"), 1, 0, 0))
                    )
                )
            )
        );
    }

    public void testAccountForSizeOfAllInitializingShardsDuringAllocation() {

        var snapshot = new Snapshot("repository", new SnapshotId("snapshot", randomUUID()));

        var clusterInfoBuilder = new ClusterInfoTestBuilder().withNode(
            "node-1",
            ByteSizeValue.ofGb(10).getBytes(),
            ByteSizeValue.ofGb(2).getBytes()
        ).withNode("node-2", ByteSizeValue.ofGb(10).getBytes(), ByteSizeValue.ofGb(2).getBytes());
        var snapshotShardSizes = Maps.<SnapshotShard, Long>newHashMapWithExpectedSize(5);

        var routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        // index-1 is allocated according to the desired balance
        var indexMetadata1 = IndexMetadata.builder("index-1").settings(indexSettings(IndexVersion.current(), 2, 0)).build();
        routingTableBuilder.add(
            IndexRoutingTable.builder(indexMetadata1.getIndex())
                .addShard(newShardRouting(shardIdFrom(indexMetadata1, 0), "node-1", true, STARTED))
                .addShard(newShardRouting(shardIdFrom(indexMetadata1, 1), "node-2", true, STARTED))
        );
        clusterInfoBuilder.withShard(shardIdFrom(indexMetadata1, 0), true, ByteSizeValue.ofGb(8).getBytes())
            .withShard(shardIdFrom(indexMetadata1, 1), true, ByteSizeValue.ofGb(8).getBytes());

        // index-2 & index-3 are restored as new from snapshot
        var indexMetadata2 = IndexMetadata.builder("index-2")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_PRIORITY_SETTING.getKey(), 2))
            .build();
        routingTableBuilder.addAsNewRestore(
            indexMetadata2,
            new RecoverySource.SnapshotRecoverySource("restore", snapshot, IndexVersion.current(), indexIdFrom(indexMetadata2)),
            Set.of()
        );
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata2), shardIdFrom(indexMetadata2, 0)),
            ByteSizeValue.ofGb(1).getBytes()
        );

        var indexMetadata3 = IndexMetadata.builder("index-3")
            .settings(indexSettings(IndexVersion.current(), 2, 0).put(IndexMetadata.INDEX_PRIORITY_SETTING.getKey(), 1))
            .build();
        routingTableBuilder.addAsNewRestore(
            indexMetadata3,
            new RecoverySource.SnapshotRecoverySource("restore", snapshot, IndexVersion.current(), indexIdFrom(indexMetadata3)),
            Set.of()
        );
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata3), shardIdFrom(indexMetadata3, 0)),
            ByteSizeValue.ofMb(512).getBytes()
        );
        snapshotShardSizes.put(
            new SnapshotShard(snapshot, indexIdFrom(indexMetadata3), shardIdFrom(indexMetadata3, 1)),
            ByteSizeValue.ofMb(512).getBytes()
        );

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")).add(newNode("node-2")))
            .metadata(Metadata.builder().put(indexMetadata1, false).put(indexMetadata2, false).put(indexMetadata3, false).build())
            .routingTable(routingTableBuilder)
            .customs(
                Map.of(
                    RestoreInProgress.TYPE,
                    new RestoreInProgress.Builder().add(
                        new RestoreInProgress.Entry(
                            "restore",
                            snapshot,
                            RestoreInProgress.State.STARTED,
                            randomBoolean(),
                            List.of(indexMetadata2.getIndex().getName(), indexMetadata3.getIndex().getName()),
                            Map.ofEntries(
                                Map.entry(shardIdFrom(indexMetadata2, 0), new RestoreInProgress.ShardRestoreStatus(randomUUID())),
                                Map.entry(shardIdFrom(indexMetadata3, 0), new RestoreInProgress.ShardRestoreStatus(randomUUID())),
                                Map.entry(shardIdFrom(indexMetadata3, 1), new RestoreInProgress.ShardRestoreStatus(randomUUID()))
                            )
                        )
                    ).build()
                )
            )
            .build();

        var settings = Settings.EMPTY;
        var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(randomAllocationDeciders(settings, createBuiltInClusterSettings(settings)))
            .clusterInfo(clusterInfoBuilder.build())
            .shardSizeInfo(new SnapshotShardSizeInfo(snapshotShardSizes))
            .build();
        var initialDesiredBalance = new DesiredBalance(
            1,
            Map.ofEntries(
                Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0))
            )
        );
        var nextDesiredBalance = createDesiredBalanceComputer(new BalancedShardsAllocator()).compute(
            initialDesiredBalance,
            new DesiredBalanceInput(2, allocation, List.of()),
            queue(),
            input -> true
        );

        // both node-1 and node-2 has enough space to allocate either only [index-2] shard or both [index-3] shards
        assertThat(
            nextDesiredBalance.assignments(),
            anyOf(
                equalTo(
                    Map.ofEntries(
                        Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata2, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 0), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0))
                    )
                ),
                equalTo(
                    Map.ofEntries(
                        Map.entry(shardIdFrom(indexMetadata1, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata1, 1), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata2, 0), new ShardAssignment(Set.of("node-2"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 0), new ShardAssignment(Set.of("node-1"), 1, 0, 0)),
                        Map.entry(shardIdFrom(indexMetadata3, 1), new ShardAssignment(Set.of("node-1"), 1, 0, 0))
                    )
                )
            )
        );
    }

    private static ClusterState rebuildRoutingTable(ClusterState clusterState, RoutingNodes routingNodes) {
        GlobalRoutingTable routingTable = clusterState.globalRoutingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable.rebuild(routingNodes, clusterState.metadata())).build();
        return clusterState;
    }

    private static class ClusterInfoTestBuilder {

        private final Map<String, DiskUsage> diskUsage = new HashMap<>();
        private final Map<String, Long> shardSizes = new HashMap<>();
        private final Map<NodeAndPath, ReservedSpace> reservedSpace = new HashMap<>();
        private final Map<NodeAndShard, String> dataPath = new HashMap<>();

        public ClusterInfoTestBuilder withNode(String nodeId, long totalBytes, long freeBytes) {
            diskUsage.put(nodeId, new DiskUsage(nodeId, nodeId, "/path", totalBytes, freeBytes));
            return this;
        }

        public ClusterInfoTestBuilder withNodeUsedSpace(String nodeId, long usedBytes) {
            diskUsage.compute(nodeId, (key, usage) -> {
                assertThat(usage, notNullValue());
                return new DiskUsage(usage.nodeId(), usage.nodeName(), usage.path(), usage.totalBytes(), usage.freeBytes() - usedBytes);
            });
            return this;
        }

        public ClusterInfoTestBuilder withShard(ShardId shardId, boolean primary, long size) {
            shardSizes.put(shardIdentifierFromRouting(shardId, primary), size);
            return this;
        }

        public ClusterInfoTestBuilder withShard(ShardRouting shard, long size) {
            shardSizes.put(shardIdentifierFromRouting(shard), size);
            if (shard.unassigned() == false) {
                dataPath.put(NodeAndShard.from(shard), "/data/path");
            }
            return this;
        }

        public ClusterInfoTestBuilder withReservedSpace(String nodeId, long size, ShardId... shardIds) {
            reservedSpace.put(new NodeAndPath(nodeId, "/path"), new ReservedSpace(size, Set.of(shardIds)));
            return this;
        }

        public ClusterInfo build() {
            return ClusterInfo.builder()
                .leastAvailableSpaceUsage(diskUsage)
                .mostAvailableSpaceUsage(diskUsage)
                .shardSizes(shardSizes)
                .reservedSpace(reservedSpace)
                .dataPath(dataPath)
                .build();
        }
    }

    private static IndexId indexIdFrom(IndexMetadata indexMetadata) {
        return new IndexId(indexMetadata.getIndex().getName(), indexMetadata.getIndex().getUUID());
    }

    private static ShardId shardIdFrom(IndexMetadata indexMetadata, int shardId) {
        return new ShardId(indexMetadata.getIndex(), shardId);
    }

    public void testShouldNotLogLongBalanceComputation() {
        final var clusterSettings = new ClusterSettings(
            Settings.builder().put(DesiredBalanceComputer.PROGRESS_LOG_INTERVAL_SETTING.getKey(), TimeValue.timeValueMillis(5L)).build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        final var timeInMillis = new AtomicLong(-1L);
        final var desiredBalance = new AtomicReference<DesiredBalance>(DesiredBalance.BECOME_MASTER_INITIAL);

        final var computer = new DesiredBalanceComputer(
            clusterSettings,
            TimeProviderUtils.create(timeInMillis::incrementAndGet),
            new BalancedShardsAllocator(Settings.EMPTY),
            TEST_ONLY_EXPLAINER
        );

        final var allocation = TestRoutingAllocationFactory.forClusterState(createInitialClusterState(1, 1, 0))
            .allocationDeciders(randomAllocationDeciders(Settings.EMPTY, clusterSettings))
            .build();

        computer.compute(desiredBalance.get(), DesiredBalanceInput.create(1, allocation), queue(), ignore -> true);

        timeInMillis.set(60 * 60 * 1000L);

        assertLoggerExpectationsFor(() -> {
            computer.compute(desiredBalance.get(), DesiredBalanceInput.create(2, allocation), queue(), ignore -> true);
        },
            new MockLog.UnseenEventExpectation(
                "should NOT log long balance computation",
                DesiredBalanceComputer.class.getCanonicalName(),
                Level.INFO,
                "* still not converged after *"
            )
        );
    }

    public void testShouldLogComputationIteration() {
        checkIterationLogging(
            999,
            10L,
            new MockLog.UnseenEventExpectation(
                "Should not report long computation too early",
                DesiredBalanceComputer.class.getCanonicalName(),
                Level.INFO,
                "* still not converged after *"
            )
        );

        checkIterationLogging(
            1001,
            10L,
            new MockLog.SeenEventExpectation(
                "Should report long computation based on iteration count",
                DesiredBalanceComputer.class.getCanonicalName(),
                Level.INFO,
                """
                    Desired balance computation for [*] is still not converged after [10s] and [1000] iterations in a single round, \
                    last convergence was [1.1m] ago"""
            )
        );

        checkIterationLogging(
            61,
            1000L,
            new MockLog.SeenEventExpectation(
                "Should report long computation based on time",
                DesiredBalanceComputer.class.getCanonicalName(),
                Level.INFO,
                """
                    Desired balance computation for [*] is still not converged after [1m] and [60] iterations in a single round, \
                    last convergence was [2m] ago"""
            )
        );
    }

    private void checkIterationLogging(int iterations, long eachIterationDuration, MockLog.AbstractEventExpectation expectation) {
        var currentTime = new AtomicLong(0L);
        TimeProvider timeProvider = TimeProviderUtils.create(() -> currentTime.addAndGet(eachIterationDuration));

        // Some runs of this test try to simulate a long desired balance computation. Setting a high value on the following setting
        // prevents interrupting a long computation.
        var clusterSettings = createBuiltInClusterSettings(
            Settings.builder().put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "2m").build()
        );
        var desiredBalanceComputer = new DesiredBalanceComputer(clusterSettings, timeProvider, new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                final var unassignedIterator = allocation.routingNodes().unassigned().iterator();
                while (unassignedIterator.hasNext()) {
                    final var shardRouting = unassignedIterator.next();
                    if (shardRouting.primary()) {
                        unassignedIterator.initialize("node-0", null, 0L, allocation.changes());
                    } else {
                        unassignedIterator.removeAndIgnore(UnassignedInfo.AllocationStatus.NO_ATTEMPT, allocation.changes());
                    }
                }

                // move shard on each iteration
                for (var shard : allocation.routingNodes().node("node-0").shardsWithState(STARTED).toList()) {
                    allocation.routingNodes()
                        .relocateShard(
                            shard,
                            "node-1",
                            0L,
                            MoveReason.CANNOT_REMAIN,
                            allocation.changes(),
                            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                        );
                }
                for (var shard : allocation.routingNodes().node("node-1").shardsWithState(STARTED).toList()) {
                    allocation.routingNodes()
                        .relocateShard(
                            shard,
                            "node-0",
                            0L,
                            MoveReason.CANNOT_REMAIN,
                            allocation.changes(),
                            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
                        );
                }
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        }, TEST_ONLY_EXPLAINER);

        // simulate time lag between last convergence and computation start
        currentTime.addAndGet(60 * 1000);

        assertLoggerExpectationsFor(() -> {
            var iteration = new AtomicInteger(0);
            desiredBalanceComputer.compute(
                DesiredBalance.BECOME_MASTER_INITIAL,
                createInput(createInitialClusterState(3)),
                queue(),
                input -> iteration.incrementAndGet() < iterations
            );
        }, expectation);
    }

    private void assertLoggerExpectationsFor(Runnable action, MockLog.LoggingExpectation... expectations) {
        assertThatLogger(action, DesiredBalanceComputer.class, expectations);
    }

    public void testLoggingOfComputeCallsAndIterationsSinceConvergence() {
        final var clusterSettings = new ClusterSettings(
            Settings.builder().put(DesiredBalanceComputer.PROGRESS_LOG_INTERVAL_SETTING.getKey(), TimeValue.timeValueMillis(5L)).build(),
            ClusterSettings.BUILT_IN_CLUSTER_SETTINGS
        );
        final var timeInMillis = new AtomicLong(-1L);
        final var iterationCounter = new AtomicInteger(0);
        final var requiredIterations = new AtomicInteger(2);
        final var desiredBalance = new AtomicReference<DesiredBalance>(DesiredBalance.BECOME_MASTER_INITIAL);
        final var indexSequence = new AtomicLong(0);
        final var clusterState = createInitialClusterState(1, 1, 0);

        final var computer = new DesiredBalanceComputer(
            clusterSettings,
            TimeProviderUtils.create(timeInMillis::incrementAndGet),
            new BalancedShardsAllocator(Settings.EMPTY),
            TEST_ONLY_EXPLAINER
        ) {
            @Override
            boolean hasEnoughIterations(int currentIteration) {
                iterationCounter.incrementAndGet();
                return currentIteration >= requiredIterations.get();
            }
        };
        computer.setConvergenceLogMsgLevel(Level.INFO);

        record ExpectedLastConvergenceInfo(int numComputeCalls, int numTotalIterations, long timestampMillis) {}

        Consumer<ExpectedLastConvergenceInfo> assertLastConvergenceInfo = data -> {
            assertEquals(data.numComputeCalls(), computer.getNumComputeCallsSinceLastConverged());
            assertEquals(data.numTotalIterations(), computer.getNumIterationsSinceLastConverged());
            assertEquals(data.timestampMillis(), computer.getLastConvergedTimeMillis());
        };

        final Function<Predicate<DesiredBalanceInput>, Runnable> getComputeRunnableForIsFreshPredicate = isFreshFunc -> {
            final var input = new DesiredBalanceInput(indexSequence.incrementAndGet(), routingAllocationOf(clusterState), List.of());
            return () -> desiredBalance.set(computer.compute(desiredBalance.get(), input, queue(), isFreshFunc));
        };

        record LogExpectationData(
            boolean isConverged,
            String currentDuration,
            int currentIterations,
            String timeSinceRecompute,
            int totalIterations,
            int totalComputeCalls,
            String timeSinceConverged
        ) {
            LogExpectationData(boolean isConverged, String currentDuration, int currentIterations, String timeSinceConverged) {
                this(isConverged, currentDuration, currentIterations, "", 0, 0, timeSinceConverged);
            }
        }

        Function<LogExpectationData, MockLog.SeenEventExpectation> getLogExpectation = data -> {
            final var message = "Desired balance computation for [%d] "
                + (data.isConverged ? "" : "is still not ")
                + "converged after [%s] and [%d] iterations ";
            return new MockLog.SeenEventExpectation(
                "expected a " + (data.isConverged ? "converged" : "not converged") + " log message",
                DesiredBalanceComputer.class.getCanonicalName(),
                Level.INFO,
                (data.totalComputeCalls > 1
                    ? Strings.format(
                        message + "in [%d] rounds, [%d] iterations this past round since [%s], last convergence was [%s] ago",
                        indexSequence.get(),
                        data.timeSinceRecompute,
                        data.totalIterations,
                        data.totalComputeCalls,
                        data.currentIterations,
                        data.currentDuration,
                        data.timeSinceConverged
                    )
                    : Strings.format(
                        message + "in a single round, last convergence was [%s] ago",
                        indexSequence.get(),
                        data.currentDuration,
                        data.currentIterations,
                        data.timeSinceConverged
                    ))
            );
        };

        final Consumer<DesiredBalance.ComputationFinishReason> assertFinishReason = reason -> {
            assertEquals(reason, desiredBalance.get().finishReason());
            if (DesiredBalance.ComputationFinishReason.CONVERGED == reason) {
                // Verify the number of compute() calls and total iterations have been reset after converging.
                assertLastConvergenceInfo.accept(new ExpectedLastConvergenceInfo(0, 0, timeInMillis.get()));
            }
        };

        // No compute() calls yet, last convergence timestamp is the startup time.
        assertLastConvergenceInfo.accept(new ExpectedLastConvergenceInfo(0, 0, timeInMillis.get()));

        // Converges right away, verify the debug level convergence message.
        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> true),
            getLogExpectation.apply(new LogExpectationData(true, "2ms", 2, "3ms"))
        );
        assertFinishReason.accept(DesiredBalance.ComputationFinishReason.CONVERGED);
        final var lastConvergenceTimestampMillis = computer.getLastConvergedTimeMillis();

        // Test a series of compute() calls that don't converge.
        iterationCounter.set(0);
        requiredIterations.set(12);
        // This INFO is triggered from the interval since last convergence timestamp.
        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> iterationCounter.get() < 6),
            getLogExpectation.apply(new LogExpectationData(false, "5ms", 5, "6ms"))
        );
        assertFinishReason.accept(DesiredBalance.ComputationFinishReason.YIELD_TO_NEW_INPUT);
        assertLastConvergenceInfo.accept(new ExpectedLastConvergenceInfo(1, 6, lastConvergenceTimestampMillis));

        iterationCounter.set(0);
        // The next INFO is triggered from the interval since last INFO message logged, and then another after the interval period.
        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> iterationCounter.get() < 9),
            getLogExpectation.apply(new LogExpectationData(false, "3ms", 3, "10ms", 9, 2, "11ms")),
            getLogExpectation.apply(new LogExpectationData(false, "8ms", 8, "15ms", 14, 2, "16ms"))
        );
        assertFinishReason.accept(DesiredBalance.ComputationFinishReason.YIELD_TO_NEW_INPUT);
        assertLastConvergenceInfo.accept(new ExpectedLastConvergenceInfo(2, 15, lastConvergenceTimestampMillis));

        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> true),
            getLogExpectation.apply(new LogExpectationData(false, "3ms", 3, "20ms", 18, 3, "21ms")),
            getLogExpectation.apply(new LogExpectationData(false, "8ms", 8, "25ms", 23, 3, "26ms")),
            getLogExpectation.apply(new LogExpectationData(true, "12ms", 12, "29ms", 27, 3, "30ms"))
        );
        assertFinishReason.accept(DesiredBalance.ComputationFinishReason.CONVERGED);

        // First INFO is triggered from interval since last converged, second is triggered from the inverval since the last INFO log.
        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> true),
            getLogExpectation.apply(new LogExpectationData(false, "5ms", 5, "6ms")),
            getLogExpectation.apply(new LogExpectationData(false, "10ms", 10, "11ms")),
            getLogExpectation.apply(new LogExpectationData(true, "12ms", 12, "13ms"))
        );
        assertFinishReason.accept(DesiredBalance.ComputationFinishReason.CONVERGED);

        // Verify the final assignment mappings after converging.
        final var index = clusterState.metadata().getProject(Metadata.DEFAULT_PROJECT_ID).index(TEST_INDEX).getIndex();
        final var expectedAssignmentsMap = Map.of(new ShardId(index, 0), new ShardAssignment(Set.of("node-0"), 1, 0, 0));
        assertDesiredAssignments(desiredBalance.get(), expectedAssignmentsMap);

        // Verify that if some time elapses and then another computation starts then we do not count the idle time
        timeInMillis.addAndGet(100L);
        iterationCounter.set(0);
        requiredIterations.set(2);
        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> iterationCounter.get() < 2),
            getLogExpectation.apply(new LogExpectationData(true, "2ms", 2, "103ms"))
        );

        // test a non-convergence and convergence message with a significant time delta,
        // to check the time-since-convergence and time-since-last-compute order
        iterationCounter.set(0);
        timeInMillis.addAndGet(100L);
        getComputeRunnableForIsFreshPredicate.apply(ignored -> false).run();
        timeInMillis.addAndGet(100L);

        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> true),
            getLogExpectation.apply(new LogExpectationData(false, "1ms", 1, "103ms", 2, 2, "204ms")),
            getLogExpectation.apply(new LogExpectationData(true, "2ms", 2, "104ms", 3, 2, "205ms"))
        );

        // similarly, test the time-since-convergence and time-since-compute for logging
        // caused by intervals instead of iterations
        iterationCounter.set(0);
        requiredIterations.set(6);
        timeInMillis.addAndGet(100L);

        assertLoggerExpectationsFor(
            getComputeRunnableForIsFreshPredicate.apply(ignored -> true),
            getLogExpectation.apply(new LogExpectationData(false, "5ms", 5, "106ms")),
            getLogExpectation.apply(new LogExpectationData(true, "6ms", 6, "107ms"))
        );
    }

    @TestLogging(
        value = "org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceComputer.allocation_explain:DEBUG",
        reason = "test logging for allocation explain"
    )
    public void testLogAllocationExplainForUnassigned() {
        final ClusterSettings clusterSettings = createBuiltInClusterSettings();
        final var computer = new DesiredBalanceComputer(
            clusterSettings,
            TimeProviderUtils.create(() -> 0L),
            new BalancedShardsAllocator(Settings.EMPTY),
            createAllocationService()::explainShardAllocation
        );
        final String loggerName = DesiredBalanceComputer.class.getCanonicalName() + ".allocation_explain";

        // No logging since no unassigned shard
        {
            final var allocation = TestRoutingAllocationFactory.forClusterState(createInitialClusterState(1, 1, 0))
                .allocationDeciders(randomAllocationDeciders(Settings.EMPTY, clusterSettings))
                .build();
            try (var mockLog = MockLog.capture(loggerName)) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "Should NOT log allocation explain since all shards are assigned",
                        loggerName,
                        Level.DEBUG,
                        "*"
                    )
                );
                computer.compute(DesiredBalance.BECOME_MASTER_INITIAL, DesiredBalanceInput.create(1, allocation), queue(), ignore -> true);
                mockLog.assertAllExpectationsMatched();
            }
        }

        var initialState = createInitialClusterState(1, 1, 1);
        // Logging for unassigned primary shard (preferred over unassigned replica)
        {
            final DiscoveryNode dataNode = initialState.nodes().getDataNodes().values().iterator().next();
            final var clusterState = initialState.copyAndUpdateMetadata(
                b -> b.putCustom(
                    NodesShutdownMetadata.TYPE,
                    new NodesShutdownMetadata(
                        Map.of(
                            dataNode.getId(),
                            SingleNodeShutdownMetadata.builder()
                                .setNodeId(dataNode.getId())
                                .setType(SingleNodeShutdownMetadata.Type.REMOVE)
                                .setReason("test")
                                .setStartedAtMillis(0L)
                                .build()
                        )
                    )
                )
            );
            final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(randomAllocationDeciders(Settings.EMPTY, clusterSettings))
                .build();
            final DesiredBalance newDesiredBalance;
            try (var mockLog = MockLog.capture(loggerName)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "Should log allocation explain for unassigned primary shard",
                        loggerName,
                        Level.DEBUG,
                        "*unassigned shard [[test-index][0], node[null], [P], * due to allocation decision *"
                            + "\"decider\":\"node_shutdown\",\"decision\":\"NO\"*"
                    )
                );
                newDesiredBalance = computer.compute(
                    DesiredBalance.BECOME_MASTER_INITIAL,
                    DesiredBalanceInput.create(1, allocation),
                    queue(),
                    ignore -> true
                );
                mockLog.assertAllExpectationsMatched();
            }

            // No logging since the same tracked primary is still unassigned
            try (var mockLog = MockLog.capture(loggerName)) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "Should NOT log allocation explain again for existing tracked unassigned shard",
                        loggerName,
                        Level.DEBUG,
                        "*"
                    )
                );
                computer.compute(newDesiredBalance, DesiredBalanceInput.create(2, allocation), queue(), ignore -> true);
                mockLog.assertAllExpectationsMatched();
            }
        }

        // Logging for unassigned replica shard (since primary is now assigned)
        {
            final var allocation = TestRoutingAllocationFactory.forClusterState(initialState)
                .allocationDeciders(randomAllocationDeciders(Settings.EMPTY, clusterSettings))
                .build();
            try (var mockLog = MockLog.capture(loggerName)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "Should log for previously unassigned shard becomes assigned",
                        loggerName,
                        Level.DEBUG,
                        "*assigned previously tracked unassigned shard [[test-index][0], node[null], [P],*"
                    )
                );
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "Should log allocation explain for unassigned replica shard",
                        loggerName,
                        Level.DEBUG,
                        "*unassigned shard [[test-index][0], node[null], [R], * due to allocation decision *"
                            + "\"decider\":\"same_shard\",\"decision\":\"NO\"*"
                    )
                );
                computer.compute(DesiredBalance.BECOME_MASTER_INITIAL, DesiredBalanceInput.create(1, allocation), queue(), ignore -> true);
                mockLog.assertAllExpectationsMatched();
            }
        }

        // No logging if master is shutting down
        {
            var clusterState = createInitialClusterState(1, 1, 1).copyAndUpdateMetadata(
                b -> b.putCustom(
                    NodesShutdownMetadata.TYPE,
                    new NodesShutdownMetadata(
                        Map.of(
                            "master",
                            SingleNodeShutdownMetadata.builder()
                                .setNodeId("master")
                                .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
                                .setReason("test")
                                .setStartedAtMillis(0L)
                                .setGracePeriod(TimeValue.THIRTY_SECONDS)
                                .build()
                        )
                    )
                )
            );
            final var allocation = TestRoutingAllocationFactory.forClusterState(clusterState)
                .allocationDeciders(randomAllocationDeciders(Settings.EMPTY, clusterSettings))
                .build();
            try (var mockLog = MockLog.capture(loggerName)) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "Should NOT log allocation explain since all shards are assigned",
                        loggerName,
                        Level.DEBUG,
                        "*"
                    )
                );
                computer.compute(DesiredBalance.BECOME_MASTER_INITIAL, DesiredBalanceInput.create(1, allocation), queue(), ignore -> true);
                mockLog.assertAllExpectationsMatched();
            }
        }
    }

    public void testMaybeSimulateAlreadyStartedShards() {
        final var clusterInfoSimulator = mock(ClusterInfoSimulator.class);
        final var routingChangesObserver = mock(RoutingChangesObserver.class);

        final ClusterState initialState = createInitialClusterState(3, 3, 1);
        final RoutingNodes routingNodes = initialState.mutableRoutingNodes();

        final IndexRoutingTable indexRoutingTable = initialState.routingTable(ProjectId.DEFAULT).index(TEST_INDEX);

        final List<ShardRouting> existingStartedShards = new ArrayList<>();

        // Shard 0 - start a primary, and randomly choose to start a replica thereof.
        final String shard0PrimaryNodeId = randomFrom(initialState.nodes().getDataNodes().values()).getId();
        existingStartedShards.add(
            routingNodes.startShard(
                routingNodes.initializeShard(
                    indexRoutingTable.shard(0).primaryShard(),
                    shard0PrimaryNodeId,
                    null,
                    randomLongBetween(100, 999),
                    routingChangesObserver
                ),
                routingChangesObserver,
                randomLongBetween(100, 999)
            )
        );
        if (randomBoolean()) {
            existingStartedShards.add(
                routingNodes.startShard(
                    routingNodes.initializeShard(
                        indexRoutingTable.shard(0).replicaShards().getFirst(),
                        randomValueOtherThan(shard0PrimaryNodeId, () -> randomFrom(initialState.nodes().getDataNodes().values()).getId()),
                        null,
                        randomLongBetween(100, 999),
                        routingChangesObserver
                    ),
                    routingChangesObserver,
                    randomLongBetween(100, 999)
                )
            );
        }

        // Shard 1 - initializing a primary, and randomly choose to initialize a replica thereof.
        final String shard1PrimaryNodeId = randomFrom(initialState.nodes().getDataNodes().values()).getId();
        ShardRouting initializingShard = routingNodes.initializeShard(
            indexRoutingTable.shard(1).primaryShard(),
            shard1PrimaryNodeId,
            null,
            randomLongBetween(100, 999),
            routingChangesObserver
        );
        if (randomBoolean()) {
            existingStartedShards.add(routingNodes.startShard(initializingShard, routingChangesObserver, randomLongBetween(100, 999)));
            initializingShard = routingNodes.initializeShard(
                indexRoutingTable.shard(1).replicaShards().getFirst(),
                randomValueOtherThan(shard1PrimaryNodeId, () -> randomFrom(initialState.nodes().getDataNodes().values()).getId()),
                null,
                randomLongBetween(100, 999),
                routingChangesObserver
            );
        }

        // Shard 2 - Start a primary and then immediately set to relocating
        final String shard2PrimaryNodeId = randomFrom(initialState.nodes().getDataNodes().values()).getId();
        final Tuple<ShardRouting, ShardRouting> relocationTuple = routingNodes.relocateShard(
            routingNodes.startShard(
                routingNodes.initializeShard(
                    indexRoutingTable.shard(2).primaryShard(),
                    shard2PrimaryNodeId,
                    null,
                    randomLongBetween(100, 999),
                    routingChangesObserver
                ),
                routingChangesObserver,
                randomLongBetween(100, 999)
            ),
            randomValueOtherThan(shard2PrimaryNodeId, () -> randomFrom(initialState.nodes().getDataNodes().values()).getId()),
            randomLongBetween(100, 999),
            MoveReason.CANNOT_REMAIN,
            routingChangesObserver,
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );
        // Add the shard as started on the source node.
        existingStartedShards.add(relocationTuple.v1());

        // Now build the ClusterInfo to expect the RoutingTable/RoutingNodes set up above.
        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .dataPath(
                existingStartedShards.stream()
                    .collect(Collectors.toUnmodifiableMap(NodeAndShard::from, ignore -> "/data/" + randomIdentifier()))
            )
            .build();

        // The first call should do nothing because the ClusterInfo still matches the RoutingNodes.
        {
            DesiredBalanceComputer.maybeSimulateAlreadyStartedShards(clusterInfo, routingNodes, clusterInfoSimulator);
            verifyNoInteractions(clusterInfoSimulator);
        }

        // Start the initializing shard (that was never added to the ClusterInfo) and it should be identified as new and simulated.
        final var startedShard = routingNodes.startShard(initializingShard, routingChangesObserver, randomLongBetween(100, 999));
        {
            DesiredBalanceComputer.maybeSimulateAlreadyStartedShards(clusterInfo, routingNodes, clusterInfoSimulator);
            verify(clusterInfoSimulator).simulateAlreadyStartedShard(startedShard, null);
            verifyNoMoreInteractions(clusterInfoSimulator);
        }

        // Start the relocating shard, and now both (the previous change and this one) should be identified as new and simulated.
        {
            Mockito.clearInvocations(clusterInfoSimulator);
            final var startedRelocatingShard = routingNodes.startShard(
                relocationTuple.v2(), // ShardRouting for the target node
                routingChangesObserver,
                randomLongBetween(100, 999)
            );
            DesiredBalanceComputer.maybeSimulateAlreadyStartedShards(clusterInfo, routingNodes, clusterInfoSimulator);
            // Simulation should be called for the two new shards
            verify(clusterInfoSimulator).simulateAlreadyStartedShard(startedShard, null);
            verify(clusterInfoSimulator).simulateAlreadyStartedShard(startedRelocatingShard, relocationTuple.v1().currentNodeId());
            verifyNoMoreInteractions(clusterInfoSimulator);
        }
    }

    ///
    /// [DesiredBalanceComputer#maybeSimulateAlreadyStartedShards] accounts for shard movements that have occurred since the
    /// [ClusterInfo] was generated.
    /// Previously we used [ShardRouting#started()] to determine which shards to simulate, which omitted RELOCATING shards.
    /// Relocating shards are effectively started and should be treated as such for the purpose of this simulation.
    /// This test ensures that relocating shards are included in the simulation.
    ///
    public void testMaybeSimulateAlreadyStartedShardsIncludesRelocating() {
        final var clusterInfoSimulator = mock(ClusterInfoSimulator.class);

        // 6 data nodes, 3 shards, no replicas. Pinned node assignments (node-0..node-5) keep
        // the verifications deterministic and avoid conditional handling for node overlap.
        //
        // node-0: shard 0 started (in ClusterInfo)
        // node-1: shard 1 relocating away (not in ClusterInfo)
        // node-2: shard 1 relocation target (initializing)
        // node-3: shard 2 original location (in ClusterInfo, shard has since moved away)
        // node-4: shard 2 current location (relocating a second time, not in ClusterInfo for node-4)
        // node-5: shard 2 second-relocation target (initializing)
        final ClusterState initialState = createInitialClusterState(6, 3, 0);
        final RoutingNodes routingNodes = initialState.mutableRoutingNodes();
        final IndexRoutingTable indexRoutingTable = initialState.routingTable(ProjectId.DEFAULT).index(TEST_INDEX);

        // Shard 0: start on node-0 and record in ClusterInfo.
        final ShardRouting startedShard0 = routingNodes.startShard(
            routingNodes.initializeShard(
                indexRoutingTable.shard(0).primaryShard(),
                "node-0",
                null,
                randomLongBetween(100, 999),
                RoutingChangesObserver.NOOP
            ),
            RoutingChangesObserver.NOOP,
            randomLongBetween(100, 999)
        );

        // Shard 2: start on node-3 and record in ClusterInfo (its original position).
        final ShardRouting startedShard2OnNode3 = routingNodes.startShard(
            routingNodes.initializeShard(
                indexRoutingTable.shard(2).primaryShard(),
                "node-3",
                null,
                randomLongBetween(100, 999),
                RoutingChangesObserver.NOOP
            ),
            RoutingChangesObserver.NOOP,
            randomLongBetween(100, 999)
        );

        final ClusterInfo clusterInfo = ClusterInfo.builder()
            .dataPath(
                Map.of(
                    NodeAndShard.from(startedShard0),
                    "/data/" + randomIdentifier(),
                    NodeAndShard.from(startedShard2OnNode3),
                    "/data/" + randomIdentifier()
                )
            )
            .build();

        // Shard 1: start on node-1 and immediately relocate to node-2 — ClusterInfo has no entry for it.
        final Tuple<ShardRouting, ShardRouting> shard1RelocationTuple = routingNodes.relocateShard(
            routingNodes.startShard(
                routingNodes.initializeShard(
                    indexRoutingTable.shard(1).primaryShard(),
                    "node-1",
                    null,
                    randomLongBetween(100, 999),
                    RoutingChangesObserver.NOOP
                ),
                RoutingChangesObserver.NOOP,
                randomLongBetween(100, 999)
            ),
            "node-2",
            randomLongBetween(100, 999),
            MoveReason.CANNOT_REMAIN,
            RoutingChangesObserver.NOOP,
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );

        // Shard 2: complete a first relocation (node-3 → node-4), then begin a second relocation
        // (node-4 → node-5). ClusterInfo still shows shard 2 on node-3.
        final Tuple<ShardRouting, ShardRouting> shard2FirstRelocationTuple = routingNodes.relocateShard(
            startedShard2OnNode3,
            "node-4",
            randomLongBetween(100, 999),
            MoveReason.CANNOT_REMAIN,
            RoutingChangesObserver.NOOP,
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );
        final ShardRouting startedShard2OnNode4 = routingNodes.startShard(
            shard2FirstRelocationTuple.v2(),
            RoutingChangesObserver.NOOP,
            randomLongBetween(100, 999)
        );
        final Tuple<ShardRouting, ShardRouting> shard2SecondRelocationTuple = routingNodes.relocateShard(
            startedShard2OnNode4,
            "node-5",
            randomLongBetween(100, 999),
            MoveReason.CANNOT_REMAIN,
            RoutingChangesObserver.NOOP,
            RecoveryPriority.RELOCATION_CAN_REMAIN_NO
        );

        DesiredBalanceComputer.maybeSimulateAlreadyStartedShards(clusterInfo, routingNodes, clusterInfoSimulator);

        // Shard 1: RELOCATING from node-1 with no ClusterInfo entry → sourceNodeId is null.
        verify(clusterInfoSimulator).simulateAlreadyStartedShard(shard1RelocationTuple.v1(), null);
        // Shard 2: RELOCATING from node-4, but ClusterInfo has it on node-3 (stale) → sourceNodeId is node-3.
        verify(clusterInfoSimulator).simulateAlreadyStartedShard(shard2SecondRelocationTuple.v1(), "node-3");
        verifyNoMoreInteractions(clusterInfoSimulator);
    }

    private static ShardRouting findShard(ClusterState clusterState, String name, boolean primary) {
        final var indexShardRoutingTable = clusterState.getRoutingTable().index(name).shard(0);
        return primary ? indexShardRoutingTable.primaryShard() : indexShardRoutingTable.replicaShards().getFirst();
    }

    private static ShardId findShardId(ClusterState clusterState, String name) {
        return clusterState.getRoutingTable().index(name).shard(0).shardId();
    }

    static ClusterState createInitialClusterState(int dataNodesCount) {
        return createInitialClusterState(dataNodesCount, 2, 1);
    }

    static ClusterState createInitialClusterState(int dataNodesCount, int numShards, int numReplicas) {
        var discoveryNodes = DiscoveryNodes.builder().add(newNode("master", Set.of(DiscoveryNodeRole.MASTER_ROLE)));
        for (int i = 0; i < dataNodesCount; i++) {
            discoveryNodes.add(newNode("node-" + i, Set.of(DiscoveryNodeRole.DATA_ROLE)));
        }

        var indexMetadata = IndexMetadata.builder(TEST_INDEX)
            .settings(indexSettings(IndexVersion.current(), numShards, numReplicas))
            .build();

        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(discoveryNodes.masterNodeId("master").localNodeId("master"))
            .metadata(Metadata.builder().put(indexMetadata, true))
            .routingTable(RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY).addAsNew(indexMetadata))
            .build();
    }

    static ClusterState mutateAllocationStatuses(ClusterState clusterState) {
        final var routingTableBuilder = RoutingTable.builder();
        for (final var indexRoutingTable : clusterState.routingTable()) {
            final var indexRoutingTableBuilder = IndexRoutingTable.builder(indexRoutingTable.getIndex());
            for (int shardId = 0; shardId < indexRoutingTable.size(); shardId++) {
                final var shardRoutingTable = indexRoutingTable.shard(shardId);
                final var shardRoutingTableBuilder = new IndexShardRoutingTable.Builder(shardRoutingTable.shardId());
                for (int shardCopy = 0; shardCopy < shardRoutingTable.size(); shardCopy++) {
                    shardRoutingTableBuilder.addShard(mutateAllocationStatus(shardRoutingTable.shard(shardCopy)));
                }
                indexRoutingTableBuilder.addIndexShard(shardRoutingTableBuilder);
            }
            routingTableBuilder.add(indexRoutingTableBuilder);
        }
        return ClusterState.builder(clusterState).routingTable(routingTableBuilder).build();
    }

    private static ShardRouting mutateAllocationStatus(ShardRouting shardRouting) {
        if (shardRouting.unassigned()) {
            var unassignedInfo = shardRouting.unassignedInfo();
            return shardRouting.updateUnassigned(
                new UnassignedInfo(
                    unassignedInfo.reason(),
                    unassignedInfo.message(),
                    unassignedInfo.failure(),
                    unassignedInfo.failedAllocations(),
                    unassignedInfo.unassignedTimeNanos(),
                    unassignedInfo.unassignedTimeMillis(),
                    unassignedInfo.delayed(),
                    randomFrom(
                        UnassignedInfo.AllocationStatus.DECIDERS_NO,
                        UnassignedInfo.AllocationStatus.NO_ATTEMPT,
                        UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED
                    ),
                    unassignedInfo.failedNodeIds(),
                    unassignedInfo.lastAllocatedNodeId()
                ),
                shardRouting.recoverySource()
            );
        } else {
            return shardRouting;
        }
    }

    /**
     * @return a {@link DesiredBalanceComputer} which allocates unassigned primaries to node-0 and unassigned replicas to node-1
     */
    private static DesiredBalanceComputer createDesiredBalanceComputer() {
        return createDesiredBalanceComputer(new ShardsAllocator() {
            @Override
            public void allocate(RoutingAllocation allocation) {
                final var unassignedIterator = allocation.routingNodes().unassigned().iterator();
                while (unassignedIterator.hasNext()) {
                    final var shardRouting = unassignedIterator.next();
                    if (shardRouting.primary()) {
                        unassignedIterator.initialize("node-0", null, 0L, allocation.changes());
                    } else if (isCorrespondingPrimaryStarted(shardRouting, allocation)) {
                        unassignedIterator.initialize("node-1", null, 0L, allocation.changes());
                    } else {
                        unassignedIterator.removeAndIgnore(UnassignedInfo.AllocationStatus.NO_ATTEMPT, allocation.changes());
                    }
                }
            }

            private static boolean isCorrespondingPrimaryStarted(ShardRouting shardRouting, RoutingAllocation allocation) {
                return allocation.routingNodes().assignedShards(shardRouting.shardId()).stream().anyMatch(r -> r.primary() && r.started());
            }

            @Override
            public ShardAllocationDecision explainShardAllocation(ShardRouting shard, RoutingAllocation allocation) {
                throw new AssertionError("only used for allocation explain");
            }
        });
    }

    /**
     * Checks that the DesiredBalanceComputer.compute method returns early (gives a reason of STOP_EARLY) after assignment of newly created
     * primary shards and replica shards.
     */
    public void testComputationEarlyReturnForNewPrimaryAndReplicaAssignments() {
        var desiredBalanceComputer = createDesiredBalanceComputer(
            new BalancedShardsAllocator(),
            // Force the DesiredBalanceComputer#compute() method to return early after any newly created shard assignment, removing the
            // small grace period to try to finish computation.
            Settings.builder().put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "0s").build()
        );
        var clusterState = createInitialClusterState(4, 4, 3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(
                new ReplicaAfterPrimaryActiveAllocationDecider(),
                new SameShardAllocationDecider(createBuiltInClusterSettings())
            )
            .build();

        var finalExpectedAssignments = Map.of(
            new ShardId(index, 0),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 1),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 2),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 3),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0)
        );

        /* The first computation round should have returned early after assigning the primary shards only, leaving replicas unassigned. */
        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            new DesiredBalanceInput(randomInt(), routingAllocation, List.of()),
            queue(),
            input -> true
        );
        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        // The target nodes for primary assignments are not known, so shall only assert that the primaries were assigned.
        assertThat(desiredBalance.assignments().get(new ShardId(index, 0)).assigned(), equalTo(1));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 0)).unassigned(), equalTo(3));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 1)).assigned(), equalTo(1));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 1)).unassigned(), equalTo(3));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 2)).assigned(), equalTo(1));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 2)).unassigned(), equalTo(3));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 3)).assigned(), equalTo(1));
        assertThat(desiredBalance.assignments().get(new ShardId(index, 3)).unassigned(), equalTo(3));

        /* The second computation round should also have returned early after assigning the replica shards. */
        desiredBalance = desiredBalanceComputer.compute(
            desiredBalance,
            new DesiredBalanceInput(randomInt(), routingAllocation, List.of()),
            queue(),
            input -> true
        );
        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        assertDesiredAssignments(desiredBalance, finalExpectedAssignments);

        /* The third computation round should do nothing, since there are no more shards, but should report finished (converged). */
        desiredBalance = desiredBalanceComputer.compute(
            desiredBalance,
            new DesiredBalanceInput(randomInt(), routingAllocation, List.of()),
            queue(),
            input -> true
        );
        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.CONVERGED));
        assertDesiredAssignments(desiredBalance, finalExpectedAssignments);
    }

    /**
     * As {@link #testComputationEarlyReturnForNewPrimaryAndReplicaAssignments} with the shards started inline, where the primaries are
     * started as soon as they are assigned, so that the replicas are assigned in the same round.
     */
    public void testComputationEarlyReturnForNewPrimaryAndReplicaAssignmentsWithShardsStartedInline() {
        var desiredBalanceComputer = createDesiredBalanceComputer(
            new BalancedShardsAllocator(),
            // Force the DesiredBalanceComputer#compute() method to return early after any newly created shard assignment, removing the
            // small grace period to try to finish computation.
            Settings.builder()
                .put(DesiredBalanceComputer.MAX_BALANCE_COMPUTATION_TIME_DURING_INDEX_CREATION_SETTING.getKey(), "0s")
                .put(DesiredBalanceComputer.START_SHARDS_INLINE_SETTING.getKey(), true)
                .build()
        );
        var clusterState = createInitialClusterState(4, 4, 3);
        var index = clusterState.metadata().getProject().index(TEST_INDEX).getIndex();

        var routingAllocation = TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(
                new ReplicaAfterPrimaryActiveAllocationDecider(),
                new SameShardAllocationDecider(createBuiltInClusterSettings())
            )
            .build();

        var finalExpectedAssignments = Map.of(
            new ShardId(index, 0),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 1),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 2),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0),
            new ShardId(index, 3),
            new ShardAssignment(Set.of("node-0", "node-1", "node-2", "node-3"), 4, 0, 0)
        );

        /*
         * The first computation round should have returned early after the new shards were assigned. The primaries are started as soon as
         * they are assigned, so their replicas are assigned in the same round.
         */
        var desiredBalance = desiredBalanceComputer.compute(
            DesiredBalance.BECOME_MASTER_INITIAL,
            new DesiredBalanceInput(randomInt(), routingAllocation, List.of()),
            queue(),
            input -> true
        );
        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.STOP_EARLY));
        assertDesiredAssignments(desiredBalance, finalExpectedAssignments);

        /* The second computation round should do nothing, since there are no more shards, but should report finished (converged). */
        desiredBalance = desiredBalanceComputer.compute(
            desiredBalance,
            new DesiredBalanceInput(randomInt(), routingAllocation, List.of()),
            queue(),
            input -> true
        );
        assertThat(desiredBalance.finishReason(), equalTo(DesiredBalance.ComputationFinishReason.CONVERGED));
        assertDesiredAssignments(desiredBalance, finalExpectedAssignments);
    }

    private static DesiredBalanceComputer createDesiredBalanceComputer(ShardsAllocator allocator) {
        return createDesiredBalanceComputer(allocator, Settings.EMPTY);
    }

    private static DesiredBalanceComputer createDesiredBalanceComputer(ShardsAllocator allocator, Settings settings) {
        return new DesiredBalanceComputer(
            createBuiltInClusterSettings(settings),
            TimeProviderUtils.create(() -> 0L),
            allocator,
            TEST_ONLY_EXPLAINER
        );
    }

    private static void assertDesiredAssignments(DesiredBalance desiredBalance, Map<ShardId, ShardAssignment> expected) {
        assertThat(desiredBalance.assignments(), equalTo(expected));
    }

    private static DesiredBalanceInput createInput(ClusterState clusterState, ShardRouting... ignored) {
        return new DesiredBalanceInput(randomInt(), routingAllocationOf(clusterState), List.of(ignored));
    }

    private static RoutingAllocation routingAllocationOf(ClusterState clusterState) {
        return TestRoutingAllocationFactory.forClusterState(clusterState).build();
    }

    private static RoutingAllocation routingAllocationWithDecidersOf(
        ClusterState clusterState,
        ClusterInfo clusterInfo,
        Settings settings
    ) {
        return TestRoutingAllocationFactory.forClusterState(clusterState)
            .allocationDeciders(randomAllocationDeciders(settings, createBuiltInClusterSettings(settings)))
            .clusterInfo(clusterInfo)
            .build();
    }

    private static Queue<List<MoveAllocationCommand>> queue(MoveAllocationCommand... commands) {
        return new LinkedList<>(List.of(List.of(commands)));
    }
}
