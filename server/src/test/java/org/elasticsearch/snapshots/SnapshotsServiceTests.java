/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.snapshots;

import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.SnapshotDeletionsInProgress;
import org.elasticsearch.cluster.SnapshotsInProgress;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.repositories.FinalizeSnapshotContext;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.RepositoryShardId;
import org.elasticsearch.repositories.ShardGeneration;
import org.elasticsearch.repositories.ShardGenerations;
import org.elasticsearch.repositories.ShardSnapshotResult;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Collections.singleton;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

public class SnapshotsServiceTests extends ESTestCase {

    public void testNoopShardStateUpdates() throws Exception {
        final String repoName = "test-repo";
        final Snapshot snapshot = snapshot(repoName, "snapshot-1");
        final SnapshotsInProgress.Entry snapshotNoShards = snapshotEntry(snapshot, Collections.emptyMap(), Collections.emptyMap());

        final String indexName1 = "index-1";
        final ShardId shardId1 = new ShardId(index(indexName1), 0);
        {
            final ClusterState state = stateWithSnapshots(repoName, snapshotNoShards);
            final SnapshotsService.ShardSnapshotUpdate shardCompletion = successUpdate(snapshot, shardId1, uuid());
            assertIsNoop(state, shardCompletion);
        }
        {
            final IndexId indexId = indexId(indexName1);
            final ClusterState state = stateWithSnapshots(
                repoName,
                snapshotEntry(snapshot, Map.of(indexId.getName(), indexId), Map.of(shardId1, initShardStatus(uuid())))
            );
            final SnapshotsService.ShardSnapshotUpdate shardCompletion = successUpdate(
                snapshot("other-repo", snapshot.getSnapshotId().getName()),
                shardId1,
                uuid()
            );
            assertIsNoop(state, shardCompletion);
        }
    }

    public void testUpdateSnapshotToSuccess() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sn1 = snapshot(repoName, "snapshot-1");
        final String indexName1 = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName1);
        final ShardId shardId1 = new ShardId(index(indexName1), 0);
        final SnapshotsInProgress.Entry snapshotSingleShard = snapshotEntry(
            sn1,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(shardId1, initShardStatus(dataNodeId))
        );

        assertThat(snapshotSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(sn1, shardId1, dataNodeId);
        final ClusterState updatedClusterState = applyUpdates(stateWithSnapshots(repoName, snapshotSingleShard), completeShard);
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry updatedSnapshot1 = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(updatedSnapshot1.state(), is(SnapshotsInProgress.State.SUCCESS));
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testUpdateSnapshotMultipleShards() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sn1 = snapshot(repoName, "snapshot-1");
        final String indexName1 = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName1);
        final Index routingIndex1 = index(indexName1);
        final ShardId shardId1 = new ShardId(routingIndex1, 0);
        final ShardId shardId2 = new ShardId(routingIndex1, 1);
        final SnapshotsInProgress.ShardSnapshotStatus shardInitStatus = initShardStatus(dataNodeId);
        final SnapshotsInProgress.Entry snapshotSingleShard = snapshotEntry(
            sn1,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(shardId1, shardInitStatus, shardId2, shardInitStatus)
        );

        assertThat(snapshotSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(sn1, shardId1, dataNodeId);
        final ClusterState updatedClusterState = applyUpdates(stateWithSnapshots(repoName, snapshotSingleShard), completeShard);
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry updatedSnapshot1 = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(updatedSnapshot1.state(), is(SnapshotsInProgress.State.STARTED));
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testUpdateCloneToSuccess() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName1 = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName1);
        final RepositoryShardId shardId1 = new RepositoryShardId(indexId1, 0);
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(shardId1, initShardStatus(dataNodeId))
        );

        assertThat(cloneSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(targetSnapshot, shardId1, dataNodeId);
        final ClusterState updatedClusterState = applyUpdates(stateWithSnapshots(repoName, cloneSingleShard), completeShard);
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry updatedSnapshot1 = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(updatedSnapshot1.state(), is(SnapshotsInProgress.State.SUCCESS));
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testUpdateCloneMultipleShards() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName1 = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName1);
        final RepositoryShardId shardId1 = new RepositoryShardId(indexId1, 0);
        final RepositoryShardId shardId2 = new RepositoryShardId(indexId1, 1);
        final SnapshotsInProgress.ShardSnapshotStatus shardInitStatus = initShardStatus(dataNodeId);
        final SnapshotsInProgress.Entry cloneMultipleShards = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(shardId1, shardInitStatus, shardId2, shardInitStatus)
        );

        assertThat(cloneMultipleShards.state(), is(SnapshotsInProgress.State.STARTED));

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(targetSnapshot, shardId1, dataNodeId);
        final ClusterState updatedClusterState = applyUpdates(stateWithSnapshots(repoName, cloneMultipleShards), completeShard);
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry updatedSnapshot1 = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(updatedSnapshot1.state(), is(SnapshotsInProgress.State.STARTED));
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testCompletedCloneStartsSnapshot() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName1 = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName1);
        final RepositoryShardId shardId1 = new RepositoryShardId(indexId1, 0);
        final SnapshotsInProgress.ShardSnapshotStatus shardInitStatus = initShardStatus(dataNodeId);
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(shardId1, shardInitStatus)
        );

        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName1);
        final Snapshot plainSnapshot = snapshot(repoName, "test-snapshot");
        final ShardId routingShardId1 = new ShardId(stateWithIndex.metadata().getProject().index(indexName1).getIndex(), 0);
        final SnapshotsInProgress.Entry snapshotSingleShard = snapshotEntry(
            plainSnapshot,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(routingShardId1, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        assertThat(cloneSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        // 1. case: shard that just finished cloning is unassigned -> shard snapshot should go to MISSING state
        final ClusterState stateWithUnassignedRoutingShard = stateWithSnapshots(
            stateWithIndex,
            repoName,
            cloneSingleShard,
            snapshotSingleShard
        );
        final SnapshotsService.ShardSnapshotUpdate completeShardClone = successUpdate(targetSnapshot, shardId1, uuid());
        {
            final ClusterState updatedClusterState = applyUpdates(stateWithUnassignedRoutingShard, completeShardClone);
            final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
            final SnapshotsInProgress.Entry completedClone = snapshotsInProgress.forRepo(repoName).get(0);
            assertThat(completedClone.state(), is(SnapshotsInProgress.State.SUCCESS));
            final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
            assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.SUCCESS));
            assertThat(startedSnapshot.shards().get(routingShardId1).state(), is(SnapshotsInProgress.ShardState.MISSING));
            assertIsNoop(updatedClusterState, completeShardClone);
        }

        // 2. case: shard that just finished cloning is assigned correctly -> shard snapshot should go to INIT state
        final ClusterState stateWithAssignedRoutingShard = ClusterState.builder(stateWithUnassignedRoutingShard)
            .routingTable(
                RoutingTable.builder(stateWithUnassignedRoutingShard.routingTable())
                    .add(
                        IndexRoutingTable.builder(routingShardId1.getIndex())
                            .addIndexShard(
                                IndexShardRoutingTable.builder(routingShardId1)
                                    .addShard(
                                        TestShardRouting.newShardRouting(routingShardId1, dataNodeId, true, ShardRoutingState.STARTED)
                                    )
                            )
                    )
                    .build()
            )
            .build();
        {
            final ClusterState updatedClusterState = applyUpdates(stateWithAssignedRoutingShard, completeShardClone);
            final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
            final SnapshotsInProgress.Entry completedClone = snapshotsInProgress.forRepo(repoName).get(0);
            assertThat(completedClone.state(), is(SnapshotsInProgress.State.SUCCESS));
            final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
            assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.STARTED));
            final SnapshotsInProgress.ShardSnapshotStatus shardSnapshotStatus = startedSnapshot.shards().get(routingShardId1);
            assertThat(shardSnapshotStatus.state(), is(SnapshotsInProgress.ShardState.INIT));
            assertThat(shardSnapshotStatus.nodeId(), is(dataNodeId));
            assertIsNoop(updatedClusterState, completeShardClone);
        }

        // 3. case: shard that just finished cloning is currently initializing -> shard snapshot should go to WAITING state
        final ClusterState stateWithInitializingRoutingShard = ClusterState.builder(stateWithUnassignedRoutingShard)
            .routingTable(
                RoutingTable.builder(stateWithUnassignedRoutingShard.routingTable())
                    .add(
                        IndexRoutingTable.builder(routingShardId1.getIndex())
                            .addIndexShard(
                                IndexShardRoutingTable.builder(routingShardId1)
                                    .addShard(
                                        TestShardRouting.newShardRouting(routingShardId1, dataNodeId, true, ShardRoutingState.INITIALIZING)
                                    )
                            )
                    )
                    .build()
            )
            .build();
        {
            final ClusterState updatedClusterState = applyUpdates(stateWithInitializingRoutingShard, completeShardClone);
            final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
            final SnapshotsInProgress.Entry completedClone = snapshotsInProgress.forRepo(repoName).get(0);
            assertThat(completedClone.state(), is(SnapshotsInProgress.State.SUCCESS));
            final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
            assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.STARTED));
            assertThat(startedSnapshot.shards().get(routingShardId1).state(), is(SnapshotsInProgress.ShardState.WAITING));
            assertIsNoop(updatedClusterState, completeShardClone);
        }
    }

    public void testCompletedSnapshotStartsClone() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName);
        final RepositoryShardId repositoryShardId = new RepositoryShardId(indexId1, 0);
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(repositoryShardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName);
        final Snapshot plainSnapshot = snapshot(repoName, "test-snapshot");
        final ShardId routingShardId = new ShardId(stateWithIndex.metadata().getProject().index(indexName).getIndex(), 0);
        final SnapshotsInProgress.Entry snapshotSingleShard = snapshotEntry(
            plainSnapshot,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(routingShardId, initShardStatus(dataNodeId))
        );

        assertThat(cloneSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(plainSnapshot, routingShardId, dataNodeId);

        final ClusterState updatedClusterState = applyUpdates(
            stateWithSnapshots(repoName, snapshotSingleShard, cloneSingleShard),
            completeShard
        );
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry completedClone = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(completedClone.state(), is(SnapshotsInProgress.State.SUCCESS));
        final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
        assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.STARTED));
        final SnapshotsInProgress.ShardSnapshotStatus shardCloneStatus = startedSnapshot.shardSnapshotStatusByRepoShardId()
            .get(repositoryShardId);
        assertThat(shardCloneStatus.state(), is(SnapshotsInProgress.ShardState.INIT));
        assertThat(shardCloneStatus.nodeId(), is(updatedClusterState.nodes().getLocalNodeId()));
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testCompletedSnapshotStartsNextSnapshot() throws Exception {
        final String repoName = "test-repo";
        final String indexName = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId1 = indexId(indexName);

        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName);
        final Snapshot plainSnapshot = snapshot(repoName, "test-snapshot-1");
        final ShardId routingShardId = new ShardId(stateWithIndex.metadata().getProject().index(indexName).getIndex(), 0);
        final SnapshotsInProgress.Entry snapshotSingleShard = snapshotEntry(
            plainSnapshot,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(routingShardId, initShardStatus(dataNodeId))
        );

        final Snapshot queuedSnapshot = snapshot(repoName, "test-snapshot-2");
        final SnapshotsInProgress.Entry queuedSnapshotSingleShard = snapshotEntry(
            queuedSnapshot,
            Collections.singletonMap(indexId1.getName(), indexId1),
            Map.of(routingShardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final SnapshotsService.ShardSnapshotUpdate completeShard = successUpdate(plainSnapshot, routingShardId, dataNodeId);

        final ClusterState updatedClusterState = applyUpdates(
            stateWithSnapshots(repoName, snapshotSingleShard, queuedSnapshotSingleShard),
            completeShard
        );
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry completedSnapshot = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(completedSnapshot.state(), is(SnapshotsInProgress.State.SUCCESS));
        final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
        assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.SUCCESS));
        final SnapshotsInProgress.ShardSnapshotStatus shardSnapshotStatus = startedSnapshot.shards().get(routingShardId);
        assertThat(shardSnapshotStatus.state(), is(SnapshotsInProgress.ShardState.MISSING));
        assertNull(shardSnapshotStatus.nodeId());
        assertIsNoop(updatedClusterState, completeShard);
    }

    public void testCompletedCloneStartsNextClone() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName1 = "index-1";
        final IndexId indexId1 = indexId(indexName1);
        final RepositoryShardId shardId1 = new RepositoryShardId(indexId1, 0);
        final String masterNodeId = uuid();
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(shardId1, initShardStatus(masterNodeId))
        );

        final Snapshot queuedTargetSnapshot = snapshot(repoName, "test-snapshot");
        final SnapshotsInProgress.Entry queuedClone = cloneEntry(
            queuedTargetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(shardId1, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        assertThat(cloneSingleShard.state(), is(SnapshotsInProgress.State.STARTED));

        final ClusterState stateWithUnassignedRoutingShard = stateWithSnapshots(
            ClusterState.builder(ClusterState.EMPTY_STATE).nodes(discoveryNodes(masterNodeId)).build(),
            repoName,
            cloneSingleShard,
            queuedClone
        );
        final SnapshotsService.ShardSnapshotUpdate completeShardClone = successUpdate(targetSnapshot, shardId1, masterNodeId);

        final ClusterState updatedClusterState = applyUpdates(stateWithUnassignedRoutingShard, completeShardClone);
        final SnapshotsInProgress snapshotsInProgress = updatedClusterState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry completedClone = snapshotsInProgress.forRepo(repoName).get(0);
        assertThat(completedClone.state(), is(SnapshotsInProgress.State.SUCCESS));
        final SnapshotsInProgress.Entry startedSnapshot = snapshotsInProgress.forRepo(repoName).get(1);
        assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.STARTED));
        assertThat(startedSnapshot.shardSnapshotStatusByRepoShardId().get(shardId1).state(), is(SnapshotsInProgress.ShardState.INIT));
        assertIsNoop(updatedClusterState, completeShardClone);
    }

    public void testPauseForNodeRemovalWithQueuedShards() throws Exception {
        final var repoName = "test-repo";
        final var snapshot1 = snapshot(repoName, "snap-1");
        final var snapshot2 = snapshot(repoName, "snap-2");
        final var indexName = "index-1";
        final var shardId = new ShardId(index(indexName), 0);
        final var repositoryShardId = new RepositoryShardId(indexId(indexName), 0);
        final var nodeId = uuid();

        final var runningEntry = snapshotEntry(
            snapshot1,
            Collections.singletonMap(indexName, repositoryShardId.index()),
            Map.of(shardId, initShardStatus(nodeId))
        );

        final var queuedEntry = snapshotEntry(
            snapshot2,
            Collections.singletonMap(indexName, repositoryShardId.index()),
            Map.of(shardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final var initialState = stateWithSnapshots(
            ClusterState.builder(ClusterState.EMPTY_STATE)
                .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create(nodeId)).localNodeId(nodeId).masterNodeId(nodeId).build())
                .routingTable(
                    RoutingTable.builder()
                        .add(
                            IndexRoutingTable.builder(shardId.getIndex())
                                .addShard(TestShardRouting.newShardRouting(shardId, nodeId, true, ShardRoutingState.STARTED))
                        )
                        .build()
                )
                .build(),
            repoName,
            runningEntry,
            queuedEntry
        );

        final var updatedState = applyUpdates(
            initialState,
            new SnapshotsService.ShardSnapshotUpdate(
                snapshot1,
                shardId,
                null,
                new SnapshotsInProgress.ShardSnapshotStatus(
                    nodeId,
                    SnapshotsInProgress.ShardState.PAUSED_FOR_NODE_REMOVAL,
                    runningEntry.shards().get(shardId).generation()
                ),
                ActionTestUtils.assertNoFailureListener(t -> {})
            )
        );

        assertEquals(
            SnapshotsInProgress.ShardState.PAUSED_FOR_NODE_REMOVAL,
            SnapshotsInProgress.get(updatedState).snapshot(snapshot1).shards().get(shardId).state()
        );

        assertEquals(
            SnapshotsInProgress.ShardState.QUEUED,
            SnapshotsInProgress.get(updatedState).snapshot(snapshot2).shards().get(shardId).state()
        );
    }

    private SnapshotsInProgress.ShardSnapshotStatus successShardSnapshotStatus(
        String nodeId,
        ShardId shardId,
        SnapshotsInProgress.Entry entry
    ) {
        return SnapshotsInProgress.ShardSnapshotStatus.success(
            nodeId,
            new ShardSnapshotResult(entry.shards().get(shardId).generation(), ByteSizeValue.ofBytes(1L), 1)
        );
    }

    private SnapshotsInProgress.ShardSnapshotStatus failedShardSnapshotStatus(
        String nodeId,
        ShardId shardId,
        SnapshotsInProgress.Entry entry
    ) {
        return new SnapshotsInProgress.ShardSnapshotStatus(
            nodeId,
            SnapshotsInProgress.ShardState.FAILED,
            entry.shards().get(shardId).generation(),
            "test injected failure"
        );
    }

    private SnapshotsInProgress.ShardSnapshotStatus pausedShardSnapshotStatus(
        String nodeId,
        ShardId shardId,
        SnapshotsInProgress.Entry entry
    ) {
        return new SnapshotsInProgress.ShardSnapshotStatus(
            nodeId,
            SnapshotsInProgress.ShardState.PAUSED_FOR_NODE_REMOVAL,
            entry.shards().get(shardId).generation()
        );
    }

    /**
     * Tests that, within the same cluster state batched update execution, a shard snapshot status update of PAUSED_FOR_NODE_REMOVAL will be
     * ignored after the same shard snapshot has already been updated to a completed state. On the other hand, a PAUSED_FOR_NODE_REMOVAL
     * update follow by a SUCCESS, or other completed state, update should be applied and result in SUCCESS.
     */
    public void testBatchedShardSnapshotUpdatesCannotApplyPausedAfterCompleted() throws Exception {
        final var repoName = "test-repo-name";
        final var snapshot1 = snapshot(repoName, "test-snap-1");
        final var snapshot2 = snapshot(repoName, "test-snap-2");
        final var indexName = "test-index-name";
        final var shardId = new ShardId(index(indexName), 0);
        final var repositoryShardId = new RepositoryShardId(indexId(indexName), 0);
        final var originalNodeId = uuid();
        final var otherNodeId = uuid();

        final SnapshotsInProgress.Entry runningSnapshotEntry = snapshotEntry(
            snapshot1,
            Collections.singletonMap(indexName, repositoryShardId.index()),
            Map.of(shardId, initShardStatus(originalNodeId))
        );

        final SnapshotsInProgress.Entry queuedSnapshotEntry = snapshotEntry(
            snapshot2,
            Collections.singletonMap(indexName, repositoryShardId.index()),
            Map.of(shardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final ClusterState initialState = stateWithSnapshots(
            ClusterState.builder(ClusterState.EMPTY_STATE)
                .nodes(
                    DiscoveryNodes.builder()
                        .add(DiscoveryNodeUtils.create(originalNodeId))
                        .localNodeId(originalNodeId)
                        .masterNodeId(originalNodeId)
                        .build()
                )
                .routingTable(
                    RoutingTable.builder()
                        .add(
                            IndexRoutingTable.builder(shardId.getIndex())
                                .addShard(TestShardRouting.newShardRouting(shardId, originalNodeId, true, ShardRoutingState.STARTED))
                        )
                        .build()
                )
                .build(),
            repoName,
            runningSnapshotEntry,
            queuedSnapshotEntry
        );

        assertEquals(
            SnapshotsInProgress.ShardState.QUEUED,
            SnapshotsInProgress.get(initialState).snapshot(snapshot2).shards().get(shardId).state()
        );

        /**
         * In this scenario, {@link originalNodeId} is the original shard owner that resends PAUSED, and {@link otherNodeId} is the new
         * shard owner that completes the shard snapshot. The production code doesn't verify node ownership, but it's helpful for the test.
         */

        // Ultimately ignored statuses.
        var pausedOnOriginalNodeStatus = pausedShardSnapshotStatus(originalNodeId, shardId, runningSnapshotEntry);
        var successfulOnOriginalNodeStatus = successShardSnapshotStatus(originalNodeId, shardId, runningSnapshotEntry);

        // Ultimately applied statuses.
        var successfulOnOtherNodeStatus = successShardSnapshotStatus(otherNodeId, shardId, runningSnapshotEntry);
        var failedOnOtherNodeStatus = failedShardSnapshotStatus(otherNodeId, shardId, runningSnapshotEntry);

        var completedUpdateOnOtherNode = new SnapshotsService.ShardSnapshotUpdate(
            snapshot1,
            shardId,
            null,
            // Success and failure are both completed shard snapshot states, so paused should be ignored when either is set.
            randomBoolean() ? successfulOnOtherNodeStatus : failedOnOtherNodeStatus,
            ActionTestUtils.assertNoFailureListener(t -> {})
        );
        var pausedUpdateOnOriginalNode = new SnapshotsService.ShardSnapshotUpdate(
            snapshot1,
            shardId,
            null,
            pausedOnOriginalNodeStatus,
            ActionTestUtils.assertNoFailureListener(t -> {})
        );
        var completedUpdateOnOriginalNode = new SnapshotsService.ShardSnapshotUpdate(
            snapshot1,
            shardId,
            null,
            successfulOnOriginalNodeStatus,
            ActionTestUtils.assertNoFailureListener(t -> {})
        );

        boolean random = randomBoolean();
        ClusterState updatedState;
        if (randomBoolean()) {
            updatedState = applyUpdates(
                initialState,
                // Randomize the order of completed and paused updates but make sure that there's one of each. If the paused update comes
                // after the completed update, paused should be ignored and the shard snapshot remains in a completed state.
                random ? completedUpdateOnOtherNode : pausedUpdateOnOriginalNode,
                random ? pausedUpdateOnOriginalNode : completedUpdateOnOtherNode
            );
        } else {
            updatedState = applyUpdates(
                initialState,
                random ? completedUpdateOnOtherNode : pausedUpdateOnOriginalNode,
                random ? pausedUpdateOnOriginalNode : completedUpdateOnOtherNode,
                // Randomly add another update that will be ignored because the shard snapshot is complete.
                // Note: the originalNodeId is used for this update, so we can verify afterward that the update is not applied.
                randomBoolean() ? completedUpdateOnOriginalNode : pausedUpdateOnOriginalNode
            );
        }

        assertTrue(SnapshotsInProgress.get(updatedState).snapshot(snapshot1).shards().get(shardId).state().completed());
        assertEquals(otherNodeId, SnapshotsInProgress.get(updatedState).snapshot(snapshot1).shards().get(shardId).nodeId());

        // Since the first snapshot completed, the second snapshot should be set to proceed with snapshotting the same shard.
        assertEquals(
            SnapshotsInProgress.ShardState.INIT,
            SnapshotsInProgress.get(updatedState).snapshot(snapshot2).shards().get(shardId).state()
        );
    }

    public void testSnapshottingIndicesExcludesClones() {
        final String repoName = "test-repo";
        final String indexName = "index";
        final ClusterState clusterState = stateWithSnapshots(
            stateWithUnassignedIndices(indexName),
            repoName,
            cloneEntry(
                snapshot(repoName, "target-snapshot"),
                snapshot(repoName, "source-snapshot").getSnapshotId(),
                Map.of(new RepositoryShardId(indexId(indexName), 0), initShardStatus(uuid()))
            )
        );

        assertThat(
            SnapshotsServiceUtils.snapshottingIndicesBySnapshot(
                clusterState.projectState(),
                singleton(clusterState.metadata().getProject().index(indexName).getIndex())
            ),
            anEmptyMap()
        );
    }

    public void testSnapshottingIndicesBySnapshotGroupsAndSorts() {
        // snap-a (repo-a) covers idx-1 and idx-2; snap-b (repo-b) covers only idx-2 — exercises the many-to-many relationship
        final var idx1Name = "idx-1";
        final var idx2Name = "idx-2";
        final var baseState = stateWithUnassignedIndices(idx1Name, idx2Name);
        final var idx1 = baseState.metadata().getProject().index(idx1Name).getIndex();
        final var idx2 = baseState.metadata().getProject().index(idx2Name).getIndex();

        final var snapA = snapshot("repo-a", "snap-a");
        final var snapB = snapshot("repo-b", "snap-b");
        final var bothIndices = Map.of(idx1Name, indexId(idx1Name), idx2Name, indexId(idx2Name));
        final var idx2Only = Map.of(idx2Name, indexId(idx2Name));
        // STARTED entries with INIT-state shards — the real production state of an in-flight snapshot
        final var bothShards = Map.of(new ShardId(idx1, 0), initShardStatus(uuid()), new ShardId(idx2, 0), initShardStatus(uuid()));
        final var idx2Shards = Map.of(new ShardId(idx2, 0), initShardStatus(uuid()));
        final var snaps = SnapshotsInProgress.EMPTY.withAddedEntry(
            SnapshotsInProgress.Entry.snapshot(
                snapA,
                false,
                false,
                SnapshotsInProgress.State.STARTED,
                bothIndices,
                List.of(),
                List.of(),
                1L,
                1L,
                bothShards,
                null,
                Map.of(),
                IndexVersion.current()
            )
        )
            .withAddedEntry(
                SnapshotsInProgress.Entry.snapshot(
                    snapB,
                    false,
                    false,
                    SnapshotsInProgress.State.STARTED,
                    idx2Only,
                    List.of(),
                    List.of(),
                    1L,
                    1L,
                    idx2Shards,
                    null,
                    Map.of(),
                    IndexVersion.current()
                )
            );
        final var clusterState = ClusterState.builder(baseState).putCustom(SnapshotsInProgress.TYPE, snaps).build();

        final var result = SnapshotsServiceUtils.snapshottingIndicesBySnapshot(clusterState.projectState(), Set.of(idx1, idx2));
        assertThat(result.size(), is(2));
        assertThat(result.get(snapA), equalTo(Set.of(idx1, idx2)));
        assertThat(result.get(snapB), equalTo(Set.of(idx2)));

        // each snapshot is rendered as [repo/snap]: [index-names]; iteration order is not guaranteed
        final var description = SnapshotsServiceUtils.describeSnapshottingIndices(result);
        assertThat(
            description,
            allOf(
                containsString("[repo-a/snap-a] indices:"),
                containsString(idx1.getName()),
                containsString(idx2.getName()),
                containsString("[repo-b/snap-b] indices:")
            )
        );
    }

    private static DiscoveryNodes discoveryNodes(String localNodeId) {
        return DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.builder(localNodeId).roles(new HashSet<>(DiscoveryNodeRole.roles())).build())
            .localNodeId(localNodeId)
            .build();
    }

    private static SnapshotsService.ShardSnapshotUpdate successUpdate(Snapshot snapshot, ShardId shardId, String nodeId) {
        return new SnapshotsService.ShardSnapshotUpdate(
            snapshot,
            shardId,
            null,
            successfulShardStatus(nodeId),
            ActionTestUtils.assertNoFailureListener(t -> {})
        );
    }

    private static SnapshotsService.ShardSnapshotUpdate successUpdate(Snapshot snapshot, RepositoryShardId shardId, String nodeId) {
        return new SnapshotsService.ShardSnapshotUpdate(
            snapshot,
            null,
            shardId,
            successfulShardStatus(nodeId),
            ActionTestUtils.assertNoFailureListener(t -> {})
        );
    }

    private static ClusterState stateWithUnassignedIndices(String... indexNames) {
        final Metadata.Builder metaBuilder = Metadata.builder(Metadata.EMPTY_METADATA);
        for (String index : indexNames) {
            metaBuilder.put(
                IndexMetadata.builder(index)
                    .settings(Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .build(),
                false
            );
        }
        final RoutingTable.Builder routingTable = RoutingTable.builder();
        for (String index : indexNames) {
            final Index idx = metaBuilder.get(index).getIndex();
            final ShardId shardId = new ShardId(idx, 0);
            routingTable.add(
                IndexRoutingTable.builder(idx)
                    .addIndexShard(
                        IndexShardRoutingTable.builder(shardId)
                            .addShard(
                                ShardRouting.newUnassigned(
                                    shardId,
                                    true,
                                    RecoverySource.EmptyStoreRecoverySource.INSTANCE,
                                    new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"),
                                    ShardRouting.Role.DEFAULT,
                                    RecoveryPriority.UNASSIGNED_NEW_PRIMARY
                                )
                            )
                    )
            );
        }
        return ClusterState.builder(ClusterState.EMPTY_STATE).metadata(metaBuilder).routingTable(routingTable.build()).build();
    }

    private static ClusterState stateWithSnapshots(ClusterState state, String repository, SnapshotsInProgress.Entry... entries) {
        return ClusterState.builder(state)
            .version(state.version() + 1L)
            .putCustom(
                SnapshotsInProgress.TYPE,
                SnapshotsInProgress.EMPTY.createCopyWithUpdatedEntriesForRepo(repository, Arrays.asList(entries))
            )
            .build();
    }

    private static ClusterState stateWithSnapshots(String repository, SnapshotsInProgress.Entry... entries) {
        return stateWithSnapshots(
            ClusterState.builder(ClusterState.EMPTY_STATE).nodes(discoveryNodes(uuid())).build(),
            repository,
            entries
        );
    }

    private static void assertIsNoop(ClusterState state, SnapshotsService.SnapshotTask shardCompletion) throws Exception {
        assertSame(applyUpdates(state, shardCompletion), state);
    }

    /**
     * Runs the shard snapshot updates through a ClusterStateTaskExecutor that executes the
     * {@link SnapshotsService.SnapshotShardsUpdateContext}.
     *
     * @param state Original cluster state
     * @param updates List of SnapshotTask tasks to apply to the cluster state
     * @return An updated cluster state, or, if no change were made, the original given cluster state.
     */
    private static ClusterState applyUpdates(ClusterState state, SnapshotsService.SnapshotTask... updates) throws Exception {
        return ClusterStateTaskExecutorUtils.executeAndAssertSuccessful(state, batchExecutionContext -> {
            final SnapshotsInProgress existing = SnapshotsInProgress.get(batchExecutionContext.initialState());
            final var context = new SnapshotsService.SnapshotShardsUpdateContext(
                batchExecutionContext,
                /* on completion handler */ (snapshotsInProgress, repositoriesWithNewlyCompletedEntries, updatedRepositories) -> {}
            );
            final SnapshotsInProgress updated = context.computeUpdatedState();
            context.setupSuccessfulPublicationCallbacks(updated);
            if (existing == updated) {
                return batchExecutionContext.initialState();
            }
            return ClusterState.builder(batchExecutionContext.initialState()).putCustom(SnapshotsInProgress.TYPE, updated).build();
        }, Arrays.asList(updates));
    }

    private static SnapshotsInProgress.Entry snapshotEntry(
        Snapshot snapshot,
        Map<String, IndexId> indexIds,
        Map<ShardId, SnapshotsInProgress.ShardSnapshotStatus> shards
    ) {
        return snapshotEntry(snapshot, randomBoolean(), indexIds, shards);
    }

    private static SnapshotsInProgress.Entry snapshotEntry(
        Snapshot snapshot,
        boolean partial,
        Map<String, IndexId> indexIds,
        Map<ShardId, SnapshotsInProgress.ShardSnapshotStatus> shards
    ) {
        return SnapshotsInProgress.startedEntry(
            snapshot,
            randomBoolean(),
            partial,
            indexIds,
            Collections.emptyList(),
            1L,
            randomNonNegativeLong(),
            shards,
            Collections.emptyMap(),
            IndexVersion.current(),
            Collections.emptyList()
        );
    }

    private static SnapshotsInProgress.Entry cloneEntry(
        Snapshot snapshot,
        SnapshotId source,
        Map<RepositoryShardId, SnapshotsInProgress.ShardSnapshotStatus> clones
    ) {
        final Map<String, IndexId> indexIds = clones.keySet()
            .stream()
            .map(RepositoryShardId::index)
            .distinct()
            .collect(Collectors.toMap(IndexId::getName, Function.identity()));
        return SnapshotsInProgress.startClone(snapshot, source, indexIds, 1L, randomNonNegativeLong(), IndexVersion.current())
            .withClones(clones);
    }

    /**
     * Helper method to create a shard snapshot status with state {@link SnapshotsInProgress.ShardState#INIT}.
     */
    private static SnapshotsInProgress.ShardSnapshotStatus initShardStatus(String nodeId) {
        return new SnapshotsInProgress.ShardSnapshotStatus(nodeId, ShardGeneration.newGeneration(random()));
    }

    private static SnapshotsInProgress.ShardSnapshotStatus successfulShardStatus(String nodeId) {
        return SnapshotsInProgress.ShardSnapshotStatus.success(
            nodeId,
            new ShardSnapshotResult(ShardGeneration.newGeneration(random()), ByteSizeValue.ofBytes(1L), 1)
        );
    }

    private static Snapshot snapshot(String repoName, String name) {
        return new Snapshot(repoName, new SnapshotId(name, uuid()));
    }

    private static Index index(String name) {
        return new Index(name, uuid());
    }

    private static IndexId indexId(String name) {
        return new IndexId(name, uuid());
    }

    private static String uuid() {
        return UUIDs.randomBase64UUID(random());
    }

    // ---- initShardSnapshotStatus restore-aware tests ----------------------------------------

    /**
     * Builds an INITIALIZING primary with a {@link RecoverySource.SnapshotRecoverySource} tied to the given restore.
     */
    private static ShardRouting restoringInitializingPrimary(ShardId shardId, String nodeId, String restoreUUID, Snapshot snapshot) {
        return TestShardRouting.shardRoutingBuilder(shardId, nodeId, true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(
                new RecoverySource.SnapshotRecoverySource(
                    restoreUUID,
                    snapshot,
                    IndexVersion.current(),
                    new IndexId(shardId.getIndexName(), uuid())
                )
            )
            .build();
    }

    /**
     * Builds a {@link RestoreInProgress} with a single STARTED entry covering the given shard.
     */
    private static RestoreInProgress activeRestoreInProgress(String restoreUUID, Snapshot snapshot, ShardId shardId, String nodeId) {
        return new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                restoreUUID,
                snapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(nodeId))
            )
        ).build();
    }

    /**
     * partial=true with a correlated actively-restoring INITIALIZING primary produces {@link SnapshotsInProgress.ShardState#MISSING}
     * with {@link SnapshotsService#SHARD_BEING_RESTORED_REASON} and the primary's node ID.
     */
    public void testInitShardSnapshotStatus_restoringPrimary_partial_producesMissing() {
        final String nodeId = uuid();
        final String restoreUUID = uuid();
        final ShardId shardId = new ShardId(index("test-index"), 0);
        final Snapshot snapshot = snapshot("repo", "snap");

        final ShardRouting primary = restoringInitializingPrimary(shardId, nodeId, restoreUUID, snapshot);
        final RestoreInProgress restoreInProgress = activeRestoreInProgress(restoreUUID, snapshot, shardId, nodeId);

        final SnapshotsInProgress.ShardSnapshotStatus status = SnapshotsServiceUtils.initShardSnapshotStatus(
            null,           // shardRepoGeneration
            primary,
            null,           // indexMetadata
            n -> false,     // nodeIdRemovalPredicate
            true,           // partial
            restoreInProgress
        );

        assertThat(status.state(), is(SnapshotsInProgress.ShardState.MISSING));
        assertThat(status.reason(), equalTo(SnapshotsService.SHARD_BEING_RESTORED_REASON));
        assertThat(status.nodeId(), equalTo(nodeId));
    }

    /**
     * partial=false with an actively-restoring INITIALIZING primary produces {@link SnapshotsInProgress.ShardState#WAITING}
     * — the snapshot must wait rather than skip the shard.
     */
    public void testInitShardSnapshotStatus_restoringPrimary_nonPartial_producesWaiting() {
        final String nodeId = uuid();
        final String restoreUUID = uuid();
        final ShardId shardId = new ShardId(index("test-index"), 0);
        final Snapshot snapshot = snapshot("repo", "snap");

        final ShardRouting primary = restoringInitializingPrimary(shardId, nodeId, restoreUUID, snapshot);
        final RestoreInProgress restoreInProgress = activeRestoreInProgress(restoreUUID, snapshot, shardId, nodeId);

        final SnapshotsInProgress.ShardSnapshotStatus status = SnapshotsServiceUtils.initShardSnapshotStatus(
            null,           // shardRepoGeneration
            primary,
            null,           // indexMetadata
            n -> false,     // nodeIdRemovalPredicate
            false,          // partial
            restoreInProgress
        );

        assertThat(status.state(), is(SnapshotsInProgress.ShardState.WAITING));
    }

    /**
     * partial=true with a RELOCATING primary produces {@link SnapshotsInProgress.ShardState#WAITING} — the relocation
     * branch is evaluated before the initializing branch and is unaffected by the new logic.
     */
    public void testInitShardSnapshotStatus_relocatingPrimary_partial_producesWaiting() {
        final String nodeId = uuid();
        final ShardId shardId = new ShardId(index("test-index"), 0);

        final ShardRouting primary = TestShardRouting.shardRoutingBuilder(shardId, nodeId, true, ShardRoutingState.RELOCATING)
            .withRelocatingNodeId(uuid())
            .build();

        final SnapshotsInProgress.ShardSnapshotStatus status = SnapshotsServiceUtils.initShardSnapshotStatus(
            null,              // shardRepoGeneration
            primary,
            null,              // indexMetadata
            n -> false,        // nodeIdRemovalPredicate
            true,              // partial
            RestoreInProgress.EMPTY
        );

        assertThat(status.state(), is(SnapshotsInProgress.ShardState.WAITING));
    }

    /**
     * partial=true with an INITIALIZING primary using peer recovery (not a snapshot restore) produces
     * {@link SnapshotsInProgress.ShardState#WAITING} — only snapshot-recovery primaries can fire the predicate.
     */
    public void testInitShardSnapshotStatus_initializingPeerRecovery_partial_producesWaiting() {
        final String nodeId = uuid();
        final ShardId shardId = new ShardId(index("test-index"), 0);

        final ShardRouting primary = TestShardRouting.shardRoutingBuilder(shardId, nodeId, true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(RecoverySource.PeerRecoverySource.INSTANCE)
            .build();

        final SnapshotsInProgress.ShardSnapshotStatus status = SnapshotsServiceUtils.initShardSnapshotStatus(
            null,              // shardRepoGeneration
            primary,
            null,              // indexMetadata
            n -> false,        // nodeIdRemovalPredicate
            true,              // partial
            RestoreInProgress.EMPTY
        );

        assertThat(status.state(), is(SnapshotsInProgress.ShardState.WAITING));
    }

    /**
     * partial=true with an INITIALIZING primary whose restore has already completed (no live entry) produces
     * {@link SnapshotsInProgress.ShardState#WAITING} — the stale routing should not block the snapshot.
     */
    public void testInitShardSnapshotStatus_completedRestore_partial_producesWaiting() {
        final String nodeId = uuid();
        final String restoreUUID = uuid();
        final ShardId shardId = new ShardId(index("test-index"), 0);
        final Snapshot snapshot = snapshot("repo", "snap");

        final ShardRouting primary = restoringInitializingPrimary(shardId, nodeId, restoreUUID, snapshot);

        final SnapshotsInProgress.ShardSnapshotStatus status = SnapshotsServiceUtils.initShardSnapshotStatus(
            null,              // shardRepoGeneration
            primary,
            null,              // indexMetadata
            n -> false,        // nodeIdRemovalPredicate
            true,              // partial
            RestoreInProgress.EMPTY
        );

        assertThat(status.state(), is(SnapshotsInProgress.ShardState.WAITING));
    }

    /**
     * When a prior clone completes and unblocks a queued partial snapshot whose shard primary is actively restoring,
     * the shard status transitions to {@link SnapshotsInProgress.ShardState#MISSING} rather than
     * {@link SnapshotsInProgress.ShardState#WAITING}.
     */
    public void testQueuedPartialSnapshotRestoringShardBecomesMissing() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId = indexId(indexName);
        final RepositoryShardId repoShardId = new RepositoryShardId(indexId, 0);

        // Setup: a clone holds the repo shard, so the partial snapshot's shard is UNASSIGNED_QUEUED —
        // initShardSnapshotStatus has not yet been called for it. The shard primary is simultaneously
        // INITIALIZING due to an active snapshot restore, so the predicate should fire once the shard is
        // promoted.
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(repoShardId, initShardStatus(dataNodeId))
        );

        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName);
        final Snapshot plainSnapshot = snapshot(repoName, "plain-snapshot");
        final ShardId routingShardId = new ShardId(stateWithIndex.metadata().getProject().index(indexName).getIndex(), 0);

        final SnapshotsInProgress.Entry partialSnapshotEntry = snapshotEntry(
            plainSnapshot,
            true,        // partial
            Collections.singletonMap(indexId.getName(), indexId),
            Map.of(routingShardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final String restoreUUID = uuid();
        final Snapshot restoredFrom = snapshot(repoName, "restored-snapshot");
        final RestoreInProgress restoreInProgress = activeRestoreInProgress(restoreUUID, restoredFrom, routingShardId, dataNodeId);

        final ClusterState state = stateWithSnapshots(
            ClusterState.builder(stateWithIndex)
                .routingTable(
                    RoutingTable.builder(stateWithIndex.routingTable())
                        .add(
                            IndexRoutingTable.builder(routingShardId.getIndex())
                                .addIndexShard(
                                    IndexShardRoutingTable.builder(routingShardId)
                                        .addShard(restoringInitializingPrimary(routingShardId, dataNodeId, restoreUUID, restoredFrom))
                                )
                        )
                        .build()
                )
                .putCustom(RestoreInProgress.TYPE, restoreInProgress)
                .build(),
            repoName,
            cloneSingleShard,
            partialSnapshotEntry
        );

        // Action: the clone shard reports success. applyUpdates drives this through SnapshotShardsUpdateContext,
        // which marks the clone shard done and then calls startShardSnapshot for the now-unblocked queued partial
        // snapshot shard, invoking initShardSnapshotStatus for the first time for that shard.
        final SnapshotsService.ShardSnapshotUpdate completeShardClone = successUpdate(targetSnapshot, repoShardId, uuid());
        final ClusterState updatedState = applyUpdates(state, completeShardClone);

        final SnapshotsInProgress updatedSnapshotsInProgress = updatedState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry startedSnapshot = updatedSnapshotsInProgress.forRepo(repoName)
            .stream()
            .filter(e -> e.snapshot().equals(plainSnapshot))
            .findFirst()
            .orElseThrow();

        // Assert: shard is MISSING because partial=true and the primary is mid-restore.
        assertThat(startedSnapshot.shards().get(routingShardId).state(), is(SnapshotsInProgress.ShardState.MISSING));
        assertThat(startedSnapshot.shards().get(routingShardId).reason(), equalTo(SnapshotsService.SHARD_BEING_RESTORED_REASON));
        assertIsNoop(updatedState, completeShardClone);
    }

    /**
     * When a prior clone completes and unblocks a queued non-partial snapshot whose shard primary is actively restoring,
     * the shard status transitions to {@link SnapshotsInProgress.ShardState#WAITING} — partial=false must not skip.
     */
    public void testQueuedNonPartialSnapshotRestoringShardStaysWaiting() throws Exception {
        final String repoName = "test-repo";
        final Snapshot sourceSnapshot = snapshot(repoName, "source-snapshot");
        final Snapshot targetSnapshot = snapshot(repoName, "target-snapshot");
        final String indexName = "index-1";
        final String dataNodeId = uuid();
        final IndexId indexId = indexId(indexName);
        final RepositoryShardId repoShardId = new RepositoryShardId(indexId, 0);

        // Setup: same as testQueuedPartialSnapshotRestoringShardBecomesMissing, but the snapshot is
        // partial=false — the predicate must not fire and the shard must wait for the restore to finish.
        final SnapshotsInProgress.Entry cloneSingleShard = cloneEntry(
            targetSnapshot,
            sourceSnapshot.getSnapshotId(),
            Map.of(repoShardId, initShardStatus(dataNodeId))
        );

        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName);
        final Snapshot plainSnapshot = snapshot(repoName, "plain-snapshot");
        final ShardId routingShardId = new ShardId(stateWithIndex.metadata().getProject().index(indexName).getIndex(), 0);

        final SnapshotsInProgress.Entry nonPartialSnapshotEntry = snapshotEntry(
            plainSnapshot,
            false,
            Collections.singletonMap(indexId.getName(), indexId),
            Map.of(routingShardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );

        final String restoreUUID = uuid();
        final Snapshot restoredFrom = snapshot(repoName, "restored-snapshot");
        final RestoreInProgress restoreInProgress = activeRestoreInProgress(restoreUUID, restoredFrom, routingShardId, dataNodeId);

        final ClusterState state = stateWithSnapshots(
            ClusterState.builder(stateWithIndex)
                .routingTable(
                    RoutingTable.builder(stateWithIndex.routingTable())
                        .add(
                            IndexRoutingTable.builder(routingShardId.getIndex())
                                .addIndexShard(
                                    IndexShardRoutingTable.builder(routingShardId)
                                        .addShard(restoringInitializingPrimary(routingShardId, dataNodeId, restoreUUID, restoredFrom))
                                )
                        )
                        .build()
                )
                .putCustom(RestoreInProgress.TYPE, restoreInProgress)
                .build(),
            repoName,
            cloneSingleShard,
            nonPartialSnapshotEntry
        );

        // Action: the clone shard reports success. applyUpdates drives this through SnapshotShardsUpdateContext,
        // which promotes the queued non-partial snapshot shard by calling initShardSnapshotStatus.
        final SnapshotsService.ShardSnapshotUpdate completeShardClone = successUpdate(targetSnapshot, repoShardId, uuid());
        final ClusterState updatedState = applyUpdates(state, completeShardClone);

        final SnapshotsInProgress updatedSnapshotsInProgress = updatedState.custom(SnapshotsInProgress.TYPE);
        final SnapshotsInProgress.Entry startedSnapshot = updatedSnapshotsInProgress.forRepo(repoName)
            .stream()
            .filter(e -> e.snapshot().equals(plainSnapshot))
            .findFirst()
            .orElseThrow();

        // Assert: shard is WAITING because partial=false — the snapshot must capture the shard after restore completes.
        assertThat(startedSnapshot.shards().get(routingShardId).state(), is(SnapshotsInProgress.ShardState.WAITING));
    }

    /**
     * Shards of an index that is being resharded are failed by the master when the snapshot is created rather than
     * waiting for split targets to start only to be failed by the data node. Shards with an unassigned primary keep the
     * {@link SnapshotsInProgress.ShardState#MISSING} state and shards of other indices are unaffected, whether the snapshot is
     * partial or not.
     */
    public void testShardsOfReshardingIndexFailOnSnapshotCreation() {
        final var nodeId = uuid();
        final var reshardingIndexName = randomIndexName();
        final var otherIndexName = randomValueOtherThan(reshardingIndexName, ESTestCase::randomIndexName);
        final var settings = Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current());
        final var reshardingIndexMetadata = IndexMetadata.builder(reshardingIndexName)
            .settings(settings)
            .numberOfShards(4)
            .numberOfReplicas(0)
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(2, 2))
            .build();
        final var otherIndexMetadata = IndexMetadata.builder(otherIndexName)
            .settings(settings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        final var reshardingIndex = reshardingIndexMetadata.getIndex();
        final var otherIndex = otherIndexMetadata.getIndex();

        final var reshardingIndexRouting = IndexRoutingTable.builder(reshardingIndex);
        for (int shard = 0; shard < 2; shard++) {
            final var sourceShardId = new ShardId(reshardingIndex, shard);
            reshardingIndexRouting.addShard(TestShardRouting.newShardRouting(sourceShardId, nodeId, true, ShardRoutingState.STARTED));
        }
        // A split target that is still recovering from its source.
        final var initializingTargetShardId = new ShardId(reshardingIndex, 2);
        reshardingIndexRouting.addShard(
            TestShardRouting.shardRoutingBuilder(initializingTargetShardId, nodeId, true, ShardRoutingState.INITIALIZING)
                .withRecoverySource(new RecoverySource.ReshardSplitRecoverySource(new ShardId(reshardingIndex, 0)))
                .build()
        );
        // A split target that is not assigned yet.
        final var unassignedTargetShardId = new ShardId(reshardingIndex, 3);
        reshardingIndexRouting.addShard(
            TestShardRouting.shardRoutingBuilder(unassignedTargetShardId, null, true, ShardRoutingState.UNASSIGNED)
                .withRecoverySource(new RecoverySource.ReshardSplitRecoverySource(new ShardId(reshardingIndex, 1)))
                .build()
        );
        final var otherShardId = new ShardId(otherIndex, 0);

        final var state = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(reshardingIndexMetadata, false).put(otherIndexMetadata, false))
            .routingTable(
                RoutingTable.builder()
                    .add(reshardingIndexRouting)
                    .add(
                        IndexRoutingTable.builder(otherIndex)
                            .addShard(TestShardRouting.newShardRouting(otherShardId, nodeId, true, ShardRoutingState.STARTED))
                    )
                    .build()
            )
            .build();

        final var shards = SnapshotsServiceUtils.shards(
            SnapshotsInProgress.EMPTY,
            SnapshotDeletionsInProgress.EMPTY,
            state.projectState(),
            List.of(indexId(reshardingIndexName), indexId(otherIndexName)),
            true,
            RepositoryData.EMPTY,
            randomRepoName(),
            randomBoolean()
        );

        for (int shard = 0; shard < 3; shard++) {
            final var status = shards.get(new ShardId(reshardingIndex, shard));
            assertThat(status.state(), is(SnapshotsInProgress.ShardState.FAILED));
            assertThat(status.reason(), equalTo(SnapshotsService.SHARD_BEING_RESHARDED_REASON));
            assertThat(status.nodeId(), equalTo(nodeId));
            assertThat(status.generation(), equalTo(ShardGenerations.NEW_SHARD_GEN));
        }
        assertThat(shards.get(unassignedTargetShardId).state(), is(SnapshotsInProgress.ShardState.MISSING));
        assertThat(shards.get(otherShardId).state(), is(SnapshotsInProgress.ShardState.INIT));
    }

    /**
     * Queued shard snapshots that are unblocked by the completion of an earlier shard snapshot after resharding started
     * are failed by the master instead of being sent to the data node, which would fail them anyway. The failure propagates
     * along the whole queue.
     */
    public void testQueuedShardSnapshotOfReshardingIndexFailsWhenStarted() throws Exception {
        final var repoName = randomRepoName();
        final var indexName = randomIndexName();
        final var dataNodeId = uuid();
        final var indexId = indexId(indexName);

        // Both snapshots were created before the split 1 -> 2 started, so they only contain shard 0.
        final var indexMetadata = IndexMetadata.builder(indexName)
            .settings(Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(2)
            .numberOfReplicas(0)
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(1, 2))
            .build();
        final var sourceShardId = new ShardId(indexMetadata.getIndex(), 0);
        final var targetShardId = new ShardId(indexMetadata.getIndex(), 1);
        final var stateWithIndex = ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        IndexRoutingTable.builder(indexMetadata.getIndex())
                            .addShard(TestShardRouting.newShardRouting(sourceShardId, dataNodeId, true, ShardRoutingState.STARTED))
                            .addShard(
                                TestShardRouting.shardRoutingBuilder(targetShardId, dataNodeId, true, ShardRoutingState.INITIALIZING)
                                    .withRecoverySource(new RecoverySource.ReshardSplitRecoverySource(sourceShardId))
                                    .build()
                            )
                    )
                    .build()
            )
            .build();

        final var runningSnapshot = snapshot(repoName, randomSnapshotName());
        final List<SnapshotsInProgress.Entry> entries = new ArrayList<>();
        entries.add(snapshotEntry(runningSnapshot, Map.of(indexName, indexId), Map.of(sourceShardId, initShardStatus(dataNodeId))));
        final int queuedSnapshotCount = between(1, 3);
        for (int i = 0; i < queuedSnapshotCount; i++) {
            entries.add(
                snapshotEntry(
                    snapshot(repoName, randomSnapshotName()),
                    Map.of(indexName, indexId),
                    Map.of(sourceShardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
                )
            );
        }
        final var state = stateWithSnapshots(stateWithIndex, repoName, entries.toArray(SnapshotsInProgress.Entry[]::new));

        // The running shard snapshot acquired its commit before the split started, so it completes successfully.
        final var updatedState = applyUpdates(state, successUpdate(runningSnapshot, sourceShardId, dataNodeId));

        final SnapshotsInProgress snapshotsInProgress = updatedState.custom(SnapshotsInProgress.TYPE);
        final var updatedEntries = snapshotsInProgress.forRepo(repoName);
        assertThat(updatedEntries, hasSize(queuedSnapshotCount + 1));
        for (int i = 1; i <= queuedSnapshotCount; i++) {
            final var startedSnapshot = updatedEntries.get(i);
            assertThat(startedSnapshot.snapshot(), equalTo(entries.get(i).snapshot()));
            final var shardSnapshotStatus = startedSnapshot.shards().get(sourceShardId);
            assertThat(shardSnapshotStatus.state(), is(SnapshotsInProgress.ShardState.FAILED));
            assertThat(shardSnapshotStatus.reason(), equalTo(SnapshotsService.SHARD_BEING_RESHARDED_REASON));
            assertThat(startedSnapshot.state(), is(SnapshotsInProgress.State.SUCCESS));
        }
    }

    /**
     * A shard snapshot that would wait for a relocating primary, or pause because its primary is on a node shutting down,
     * is failed instead when its index is being resharded.
     */
    public void testRelocatingOrPausedShardSnapshotOfReshardingIndexFails() {
        final var nodeId = uuid();
        final var indexMetadata = splitIndexMetadata(randomIndexName(), uuid(), true);
        final var shardId = new ShardId(indexMetadata.getIndex(), 0);
        final var relocating = randomBoolean();
        final var primary = relocating
            ? TestShardRouting.newShardRouting(shardId, nodeId, uuid(), true, ShardRoutingState.RELOCATING)
            : TestShardRouting.newShardRouting(shardId, nodeId, true, ShardRoutingState.STARTED);
        final Predicate<String> nodeIdRemovalPredicate = n -> relocating == false;
        final var partial = randomBoolean();
        final var generation = ShardGeneration.newGeneration(random());

        final var statusWithoutResharding = SnapshotsServiceUtils.initShardSnapshotStatus(
            generation,
            primary,
            null,
            nodeIdRemovalPredicate,
            partial,
            RestoreInProgress.EMPTY
        );
        assertThat(
            statusWithoutResharding.state(),
            is(relocating ? SnapshotsInProgress.ShardState.WAITING : SnapshotsInProgress.ShardState.PAUSED_FOR_NODE_REMOVAL)
        );

        final var status = SnapshotsServiceUtils.initShardSnapshotStatus(
            generation,
            primary,
            indexMetadata,
            nodeIdRemovalPredicate,
            partial,
            RestoreInProgress.EMPTY
        );
        assertThat(status.state(), is(SnapshotsInProgress.ShardState.FAILED));
        assertThat(status.reason(), equalTo(SnapshotsService.SHARD_BEING_RESHARDED_REASON));
        assertThat(status.nodeId(), equalTo(nodeId));
        assertThat(status.generation(), equalTo(generation));
    }

    /**
     * A shard snapshot that was already waiting for its primary when its index started resharding is failed by the master
     * when the split shows up in the cluster state, rather than once its primary starts. The failure is recorded as a
     * known failure so that queued shard snapshots of the same shard fail too.
     */
    public void testWaitingShardSnapshotFailsWhenIndexStartsResharding() {
        final var repoName = randomRepoName();
        final var indexName = randomIndexName();
        final var indexUuid = uuid();
        final var nodeId = uuid();
        final var indexId = indexId(indexName);
        final var stateBeforeSplit = splitIndexState(splitIndexMetadata(indexName, indexUuid, false), nodeId);
        final var stateDuringSplit = splitIndexState(splitIndexMetadata(indexName, indexUuid, true), nodeId);
        final var shardId = new ShardId(indexName, indexUuid, 0);
        final var generation = ShardGeneration.newGeneration(random());
        final var entry = snapshotEntry(
            snapshot(repoName, randomSnapshotName()),
            Map.of(indexName, indexId),
            Map.of(
                shardId,
                new SnapshotsInProgress.ShardSnapshotStatus(
                    nodeId,
                    randomFrom(SnapshotsInProgress.ShardState.WAITING, SnapshotsInProgress.ShardState.PAUSED_FOR_NODE_REMOVAL),
                    generation
                )
            )
        );
        // A later snapshot of the same shard that is queued behind the waiting one.
        final var queuedEntry = snapshotEntry(
            snapshot(repoName, randomSnapshotName()),
            Map.of(indexName, indexId),
            Map.of(shardId, SnapshotsInProgress.ShardSnapshotStatus.UNASSIGNED_QUEUED)
        );
        final var snapshotsInProgress = SnapshotsInProgress.EMPTY.createCopyWithUpdatedEntriesForRepo(
            repoName,
            List.of(entry, queuedEntry)
        );

        // The primary is still relocating so without resharding the shard snapshot keeps waiting.
        assertFalse(
            SnapshotsServiceUtils.waitingShardsNeedUpdate(
                snapshotsInProgress,
                new ClusterChangedEvent("test", splitIndexState(splitIndexMetadata(indexName, indexUuid, false), nodeId), stateBeforeSplit)
            )
        );
        final Map<RepositoryShardId, SnapshotsInProgress.ShardSnapshotStatus> knownFailures = new HashMap<>();
        assertNull(
            SnapshotsServiceUtils.processWaitingShardsAndRemovedNodes(
                entry,
                stateBeforeSplit.routingTable(),
                stateBeforeSplit.metadata().getProject(),
                stateBeforeSplit.nodes(),
                n -> false,
                knownFailures
            )
        );
        assertNull(
            SnapshotsServiceUtils.processWaitingShardsAndRemovedNodes(
                queuedEntry,
                stateBeforeSplit.routingTable(),
                stateBeforeSplit.metadata().getProject(),
                stateBeforeSplit.nodes(),
                n -> false,
                knownFailures
            )
        );
        assertThat(knownFailures, anEmptyMap());

        assertTrue(
            SnapshotsServiceUtils.waitingShardsNeedUpdate(
                snapshotsInProgress,
                new ClusterChangedEvent("test", stateDuringSplit, stateBeforeSplit)
            )
        );
        final var shards = SnapshotsServiceUtils.processWaitingShardsAndRemovedNodes(
            entry,
            stateDuringSplit.routingTable(),
            stateDuringSplit.metadata().getProject(),
            stateDuringSplit.nodes(),
            n -> false,
            knownFailures
        );
        assertNotNull(shards);
        final var status = shards.get(shardId);
        assertThat(status.state(), is(SnapshotsInProgress.ShardState.FAILED));
        assertThat(status.reason(), equalTo(SnapshotsService.SHARD_BEING_RESHARDED_REASON));
        assertThat(status.nodeId(), equalTo(nodeId));
        assertThat(status.generation(), equalTo(generation));
        assertThat(knownFailures, equalTo(Map.of(new RepositoryShardId(indexId, 0), status)));
        assertThat(entry.withShardStates(shards).state(), is(SnapshotsInProgress.State.SUCCESS));

        // The queued snapshot is processed next with the same known failures, like SnapshotExternalChangesBatcher does for
        // the entries of a repository, and fails with the same reason.
        final var queuedShards = SnapshotsServiceUtils.processWaitingShardsAndRemovedNodes(
            queuedEntry,
            stateDuringSplit.routingTable(),
            stateDuringSplit.metadata().getProject(),
            stateDuringSplit.nodes(),
            n -> false,
            knownFailures
        );
        assertNotNull(queuedShards);
        assertThat(queuedShards.get(shardId), equalTo(status));
        assertThat(queuedEntry.withShardStates(queuedShards).state(), is(SnapshotsInProgress.State.SUCCESS));
    }

    public void testSelectSnapshotToFinalizePrioritizesAlreadyFinalizedEntry() {
        final String repoName = "test-repo";
        final String indexName = "index-1";
        final IndexId indexId = indexId(indexName);
        final ClusterState stateWithIndex = stateWithUnassignedIndices(indexName);
        final ShardId shardId = new ShardId(stateWithIndex.metadata().getProject().index(indexName).getIndex(), 0);
        final SnapshotsInProgress.ShardSnapshotStatus completedShard = SnapshotsInProgress.ShardSnapshotStatus.success(
            uuid(),
            new ShardSnapshotResult(ShardGeneration.newGeneration(random()), ByteSizeValue.ofBytes(10), 1)
        );

        final Snapshot snap1 = snapshot(repoName, "snap-1");
        final Snapshot snap2 = snapshot(repoName, "snap-2");
        final SnapshotsInProgress.Entry entry1 = snapshotEntry(snap1, Map.of(indexName, indexId), Map.of(shardId, completedShard));
        final SnapshotsInProgress.Entry entry2 = snapshotEntry(snap2, Map.of(indexName, indexId), Map.of(shardId, completedShard));
        assertTrue(entry1.state().completed());
        assertTrue(entry2.state().completed());

        // When neither snapshot is in RepositoryData, select the first completed entry (entry1)
        assertSame(entry1, SnapshotsService.selectSnapshotToFinalize(List.of(entry1, entry2), RepositoryData.EMPTY));

        // When entry2 is already present in RepositoryData (e.g. out-of-order finalization before master failover),
        // entry2 must be selected ahead of entry1 so its cluster-state update runs and updates entry1's shard generations first.
        final RepositoryData repoDataWithSnap2 = RepositoryData.EMPTY.addSnapshot(
            snap2.getSnapshotId(),
            new RepositoryData.SnapshotDetails(SnapshotState.SUCCESS, IndexVersion.current(), 1L, 2L, ""),
            FinalizeSnapshotContext.UpdatedShardGenerations.EMPTY,
            Collections.emptyMap(),
            Collections.emptyMap()
        );
        assertSame(entry2, SnapshotsService.selectSnapshotToFinalize(List.of(entry1, entry2), repoDataWithSnap2));

        // Also works when entry1 is still in progress (not completed) and entry2 is completed and already in RepositoryData
        final SnapshotsInProgress.Entry inProgressEntry1 = snapshotEntry(
            snap1,
            Map.of(indexName, indexId),
            Map.of(shardId, initShardStatus(uuid()))
        );
        assertFalse(inProgressEntry1.state().completed());
        assertSame(entry2, SnapshotsService.selectSnapshotToFinalize(List.of(inProgressEntry1, entry2), repoDataWithSnap2));
        assertNull(SnapshotsService.selectSnapshotToFinalize(List.of(inProgressEntry1), repoDataWithSnap2));
    }

    private static IndexMetadata splitIndexMetadata(String indexName, String indexUuid, boolean resharding) {
        return IndexMetadata.builder(indexName)
            .settings(
                Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, indexUuid)
            )
            .numberOfShards(resharding ? 2 : 1)
            .numberOfReplicas(0)
            .reshardingMetadata(resharding ? IndexReshardingMetadata.newSplitByMultiple(1, 2) : null)
            .build();
    }

    private static ClusterState splitIndexState(IndexMetadata indexMetadata, String nodeId) {
        final var index = indexMetadata.getIndex();
        final var sourceShardId = new ShardId(index, 0);
        final var indexRouting = IndexRoutingTable.builder(index)
            .addShard(TestShardRouting.newShardRouting(sourceShardId, nodeId, uuid(), true, ShardRoutingState.RELOCATING));
        if (indexMetadata.getReshardingMetadata() != null) {
            indexRouting.addShard(
                TestShardRouting.shardRoutingBuilder(new ShardId(index, 1), nodeId, true, ShardRoutingState.INITIALIZING)
                    .withRecoverySource(new RecoverySource.ReshardSplitRecoverySource(sourceShardId))
                    .build()
            );
        }
        return ClusterState.builder(ClusterState.EMPTY_STATE)
            .metadata(Metadata.builder().put(indexMetadata, false))
            .routingTable(RoutingTable.builder().add(indexRouting).build())
            .build();
    }
}
