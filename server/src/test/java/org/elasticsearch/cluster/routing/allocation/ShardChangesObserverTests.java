/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.MoveReason;
import org.elasticsearch.cluster.routing.MoveType;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.command.AllocationCommands;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;

import java.util.List;
import java.util.Set;

import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;

@TestLogging(value = "org.elasticsearch.cluster.routing.allocation.ShardChangesObserver:TRACE", reason = "verifies debug level logging")
public class ShardChangesObserverTests extends ESAllocationTestCase {

    public void testLogShardStarting() {
        var indexName = randomIdentifier();
        var indexMetadata = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 0)).build();

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY).addAsNew(indexMetadata))
            .build();

        assertThatLogger(
            () -> applyStartedShardsUntilNoChange(clusterState, createAllocationService()),
            ShardChangesObserver.class,
            new MockLog.SeenEventExpectation(
                "Should log shard initializing",
                ShardChangesObserver.class.getCanonicalName(),
                Level.TRACE,
                "[" + indexName + "][0][P] initializing from " + RecoverySource.Type.EMPTY_STORE + " on node [node-1]"
            ),
            new MockLog.SeenEventExpectation(
                "Should log shard starting",
                ShardChangesObserver.class.getCanonicalName(),
                Level.DEBUG,
                "[" + indexName + "][0][P] started from " + RecoverySource.Type.EMPTY_STORE + " on node [node-1]"
            )
        );
    }

    public void testLogShardMovement() {
        var allocationId = randomUUID();
        var indexName = randomIdentifier();
        var indexMetadata = IndexMetadata.builder(indexName)
            .settings(indexSettings(IndexVersion.current(), 1, 0).put("index.routing.allocation.exclude._id", "node-1"))
            .putInSyncAllocationIds(0, Set.of(allocationId))
            .build();

        ShardRouting shard = shardRoutingBuilder(new ShardId(indexMetadata.getIndex(), 0), "node-1", true, ShardRoutingState.STARTED)
            .withAllocationId(AllocationId.newInitializing(allocationId))
            .build();

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")).add(newNode("node-2")))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(indexMetadata.getIndex()).addShard(shard)))
            .build();

        final var listener = new ShardMovementListenerTests.RecordingListener();
        final var preserveLabels = randomBoolean();
        final var settings = Settings.builder().put(AllocationService.PRESERVE_DECISION_LABELS_SETTING.getKey(), preserveLabels).build();
        assertThatLogger(
            () -> applyStartedShardsUntilNoChange(clusterState, createAllocationService(settings, listener)),
            ShardChangesObserver.class,
            new MockLog.SeenEventExpectation(
                "Should log shard moving",
                ShardChangesObserver.class.getCanonicalName(),
                Level.DEBUG,
                "[" + indexName + "][0][P] is relocating (" + MoveType.CANNOT_REMAIN.reason() + ") from [node-1] to [node-2]"
            ),
            new MockLog.SeenEventExpectation(
                "Should log shard starting",
                ShardChangesObserver.class.getCanonicalName(),
                Level.DEBUG,
                "[" + indexName + "][0][P] started from " + RecoverySource.Type.PEER + " on node [node-2]"
            )
        );

        // the event carries the same reason
        final var relocation = listener.events.stream().filter(e -> e.getFirst().equals("relocationStarted")).findFirst().orElseThrow();
        assertThat(((ShardRouting) relocation.get(1)).currentNodeId(), equalTo("node-1"));
        assertThat(((ShardRouting) relocation.get(2)).currentNodeId(), equalTo("node-2"));
        assertThat(relocation.get(3), equalTo(new MoveReason(MoveType.CANNOT_REMAIN, preserveLabels ? "filter" : null)));
        assertThat(listener.events.getLast().getFirst(), equalTo("relocationCompleted"));
    }

    public void testLogShardFailureAndPromotion() {

        var allocationId1 = randomUUID();
        var allocationId2 = randomUUID();
        var indexName = randomIdentifier();
        var indexMetadata = IndexMetadata.builder(indexName)
            .settings(indexSettings(IndexVersion.current(), 1, 1))
            .putInSyncAllocationIds(0, Set.of(allocationId1, allocationId2))
            .build();

        ShardRouting shard1 = shardRoutingBuilder(new ShardId(indexMetadata.getIndex(), 0), "node-1", true, ShardRoutingState.STARTED)
            .withAllocationId(AllocationId.newInitializing(allocationId1))
            .build();

        ShardRouting shard2 = shardRoutingBuilder(new ShardId(indexMetadata.getIndex(), 0), "node-2", false, ShardRoutingState.STARTED)
            .withAllocationId(AllocationId.newInitializing(allocationId1))
            .build();

        var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-2"))) // node-1 left the cluster
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(indexMetadata.getIndex()).addShard(shard1).addShard(shard2)))
            .build();

        assertThatLogger(
            () -> createAllocationService().disassociateDeadNodes(clusterState, true, "node-1 left cluster"),
            ShardChangesObserver.class,
            new MockLog.SeenEventExpectation(
                "Should log shard moving",
                ShardChangesObserver.class.getCanonicalName(),
                Level.DEBUG,
                "[" + indexName + "][0][R] is promoted to primary on [node-2]"
            ),
            new MockLog.SeenEventExpectation(
                "Should log shard starting",
                ShardChangesObserver.class.getCanonicalName(),
                Level.DEBUG,
                "[" + indexName + "][0][P] has failed on [node-1]: NODE_LEFT"
            )
        );
    }

    public void testEventsForwardedToListener() {
        final var listener = new ShardMovementListenerTests.RecordingListener();
        final var observer = new ShardChangesObserver(listener);

        final var shardId = new ShardId("test-index", "_na_", 0);
        final var primary = randomBoolean();
        final var unassignedShard = shardRoutingBuilder(shardId, null, primary, ShardRoutingState.UNASSIGNED).build();
        final var initializingShard = shardRoutingBuilder(shardId, "node-1", primary, ShardRoutingState.INITIALIZING).build();
        final var startedShard = shardRoutingBuilder(shardId, "node-1", primary, ShardRoutingState.STARTED).build();
        final var relocatingShard = shardRoutingBuilder(shardId, "node-1", primary, ShardRoutingState.RELOCATING).withRelocatingNodeId(
            "node-2"
        ).build();
        final var targetShard = shardRoutingBuilder(shardId, "node-2", primary, ShardRoutingState.INITIALIZING).build();
        final var reason = randomBoolean()
            ? MoveReason.of(randomFrom(MoveType.values()))
            : new MoveReason(randomFrom(MoveType.CANNOT_REMAIN, MoveType.NOT_PREFERRED), randomIdentifier());
        final var unassignedInfo = new UnassignedInfo(UnassignedInfo.Reason.ALLOCATION_FAILED, "boom");

        observer.shardInitialized(unassignedShard, initializingShard);
        observer.shardStarted(initializingShard, startedShard);
        observer.relocationStarted(startedShard, targetShard, reason);
        observer.relocationCompleted(relocatingShard);
        observer.shardFailed(startedShard, unassignedInfo);

        assertThat(
            listener.events,
            contains(
                List.of("shardInitialized", unassignedShard, initializingShard),
                List.of("shardStarted", initializingShard, startedShard),
                List.of("relocationStarted", startedShard, targetShard, reason),
                List.of("relocationCompleted", relocatingShard),
                List.of("shardFailed", startedShard, unassignedInfo)
            )
        );
    }

    public void testFailingPrimaryWithOnlyUnpromotableReplicasEmitsShardFailedForPrimaryOnly() {
        final var allocationId = randomUUID();
        final var indexMetadata = IndexMetadata.builder(randomIdentifier())
            .settings(indexSettings(IndexVersion.current(), 1, 1))
            .putInSyncAllocationIds(0, Set.of(allocationId))
            .build();
        final var shardId = new ShardId(indexMetadata.getIndex(), 0);
        final var primary = shardRoutingBuilder(shardId, "node-1", true, ShardRoutingState.STARTED).withRole(ShardRouting.Role.INDEX_ONLY)
            .withAllocationId(AllocationId.newInitializing(allocationId))
            .build();
        final var unpromotableReplica = shardRoutingBuilder(shardId, "node-2", false, ShardRoutingState.STARTED).withRole(
            ShardRouting.Role.SEARCH_ONLY
        ).build();
        final var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")).add(newNode("node-2")))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(indexMetadata.getIndex()).addShard(primary).addShard(unpromotableReplica))
            )
            .build();
        final var listener = new ShardMovementListenerTests.RecordingListener();

        createAllocationService(Settings.EMPTY, listener).applyFailedShards(
            clusterState,
            List.of(new FailedShard(primary, "primary failed", new RuntimeException("boom"), false)),
            List.of()
        );

        // the replica is unassigned with reason UNPROMOTABLE_REPLICA, but is not reported as failed
        final var failures = listener.events.stream().filter(e -> e.getFirst().equals("shardFailed")).toList();
        assertThat(failures, hasSize(1));
        assertThat(failures.getFirst().get(1), equalTo(primary));
    }

    public void testDryRunRerouteCommandsDoNotPublishMovements() {
        final var allocationId = randomUUID();
        final var indexMetadata = IndexMetadata.builder(randomIdentifier())
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .putInSyncAllocationIds(0, Set.of(allocationId))
            .build();
        final var shard = shardRoutingBuilder(new ShardId(indexMetadata.getIndex(), 0), "node-1", true, ShardRoutingState.STARTED)
            .withAllocationId(AllocationId.newInitializing(allocationId))
            .build();
        final var clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(newNode("node-1")).add(newNode("node-2")))
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(indexMetadata.getIndex()).addShard(shard)))
            .build();
        final var commands = new AllocationCommands(new MoveAllocationCommand(indexMetadata.getIndex().getName(), 0, "node-1", "node-2"));
        final var listener = new ShardMovementListenerTests.RecordingListener();
        final var allocationService = createAllocationService(Settings.EMPTY, listener);

        allocationService.reroute(clusterState, commands, false, false, true, ActionListener.noop());
        assertThat(listener.events, empty());

        allocationService.reroute(clusterState, commands, false, false, false, ActionListener.noop());
        assertThat(listener.events.stream().map(List::getFirst).toList(), hasItem("relocationStarted"));
    }
}
