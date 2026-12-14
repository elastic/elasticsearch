/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.allocation;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.InternalClusterInfoService;
import org.elasticsearch.cluster.NodeHeapEstimates;
import org.elasticsearch.cluster.NodeHeapMetrics;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.SnapshotRestoreAllocationSettings;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.routing.allocation.decider.RestoreInProgressAllocationDecider;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.snapshots.InternalSnapshotsInfoService;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.snapshots.SnapshotShardSizeInfo;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.xpack.stateless.EstimatedHeapSettings;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.equalTo;

/**
 * Temporary heap {@code DECIDERS_NO} must not permanently fail an API restore on serverless: once pressure clears, allocation proceeds.
 */
public class StatelessRestoreSurvivesDecidersNoTests extends ESAllocationTestCase {

    private static final String NODE = "index-node";
    private static final long HEAP_TOTAL = ByteSizeValue.ofGb(2).getBytes();

    public void testRestoreContinuesAfterTemporaryHeapDecidersNo() {
        var restore = apiRestoreClusterState();
        var info = new AtomicReference<>(heapInfo(96)); // above default 95% low watermark
        var sizes = new AtomicReference<>(sizes(restore));
        var service = service(info, sizes, StatelessRestoreInProgressUpdater::new);

        var state = service.reroute(restore, "heap pressure", ActionListener.noop());
        var primary = primary(state);
        assertTrue("heap pressure keeps the restore primary unassigned", primary.unassigned());
        assertThat(primary.unassignedInfo().lastAllocationStatus(), equalTo(UnassignedInfo.AllocationStatus.DECIDERS_NO));
        assertFalse(
            "restore must not be permanently failed despite DECIDERS_NO",
            RestoreInProgress.get(state).get(restoreUuid(state)).shards().get(primary.shardId()).state().completed()
        );

        info.set(heapInfo(50));
        state = service.reroute(state, "heap recovered", ActionListener.noop());
        assertTrue("restore primary must place once heap pressure clears", primary(state).initializing());
    }

    public void testDefaultUpdaterPermanentlyFailsRestoreOnHeapDecidersNo() {
        var restore = apiRestoreClusterState();
        var info = new AtomicReference<>(heapInfo(96));
        var sizes = new AtomicReference<>(sizes(restore));
        var service = service(info, sizes, RestoreService.RestoreInProgressUpdater::new);

        var state = service.reroute(restore, "heap pressure", ActionListener.noop());
        var primary = primary(state);
        assertTrue(primary.unassigned());
        assertThat(primary.unassignedInfo().lastAllocationStatus(), equalTo(UnassignedInfo.AllocationStatus.DECIDERS_NO));
        assertThat(
            RestoreInProgress.get(state).get(restoreUuid(state)).shards().get(primary.shardId()).state(),
            equalTo(RestoreInProgress.State.FAILURE)
        );

        info.set(heapInfo(50));
        state = service.reroute(state, "heap recovered", ActionListener.noop());
        assertTrue(
            "stateful updater left RestoreInProgress FAILED so RestoreInProgressAllocationDecider still blocks",
            primary(state).unassigned()
        );
    }

    private AllocationService service(
        AtomicReference<ClusterInfo> info,
        AtomicReference<SnapshotShardSizeInfo> sizes,
        Supplier<RestoreService.RestoreInProgressUpdater> restoreInProgressUpdaterFactory
    ) {
        final Settings settings = Settings.builder()
            .put("cluster.routing.allocation.type", "desired_balance")
            .put(SnapshotRestoreAllocationSettings.SNAPSHOT_RESTORE_ALLOCATION_ENABLED.getKey(), false)
            .put(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED.getKey(), true)
            .put(AbstractEstimatedHeapAllocationDecider.MINIMUM_HEAP_SIZE_FOR_ENABLEMENT.getKey(), "1mb")
            .build();
        final Set<Setting<?>> registered = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        registered.add(SnapshotRestoreAllocationSettings.SNAPSHOT_RESTORE_ALLOCATION_ENABLED);
        registered.add(InternalClusterInfoService.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_THRESHOLD_DECIDER_ENABLED);
        registered.add(EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_LOW_WATERMARK);
        registered.add(EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK);
        registered.add(EstimatedHeapUsageAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ESTIMATED_HEAP_HIGH_WATERMARK_ENABLED);
        registered.add(AbstractEstimatedHeapAllocationDecider.MINIMUM_HEAP_SIZE_FOR_ENABLEMENT);
        registered.add(AbstractEstimatedHeapAllocationDecider.MINIMUM_LOGGING_INTERVAL);
        final ClusterSettings clusterSettings = new ClusterSettings(settings, registered);
        final var estimatedHeapSettings = new EstimatedHeapSettings(clusterSettings);
        var service = new AllocationService(
            new AllocationDeciders(
                List.of(
                    new RestoreInProgressAllocationDecider(),
                    new EstimatedHeapUsageAllocationDecider(estimatedHeapSettings, clusterSettings),
                    new StatelessAllocationDecider()
                )
            ),
            createShardsAllocator(settings),
            info::get,
            sizes::get,
            new StatelessShardRoutingRoleStrategy(),
            MeterRegistry.NOOP,
            clusterSettings
        );
        service.setExistingShardsAllocators(Map.of("stateless", new StatelessExistingShardsAllocator(clusterSettings)));
        service.setRestoreInProgressUpdaterFactory(restoreInProgressUpdaterFactory);
        return service;
    }

    private static ClusterState apiRestoreClusterState() {
        var restoreUUID = UUIDs.randomBase64UUID(random());
        var snapshot = new Snapshot(ProjectId.DEFAULT, "repo", new SnapshotId("snap", UUIDs.randomBase64UUID(random())));
        var indexId = new IndexId("test", UUIDs.randomBase64UUID(random()));
        var index = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()).put("index.allocation.existing_shards_allocator", "stateless"))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putInSyncAllocationIds(0, Set.of(UUIDs.randomBase64UUID(random())))
            .build();
        var shardId = new ShardId(index.getIndex(), 0);
        var recoverySource = new RecoverySource.SnapshotRecoverySource(restoreUUID, snapshot, IndexVersion.current(), indexId);
        var project = ProjectMetadata.builder(ProjectId.DEFAULT).put(index, false);
        var routing = RoutingTable.builder(new StatelessShardRoutingRoleStrategy()).addAsNewRestore(index, recoverySource, Set.of());
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(project))
            .routingTable(GlobalRoutingTable.builder().put(ProjectId.DEFAULT, routing).build())
            .nodes(
                DiscoveryNodes.builder()
                    .add(newNode(NODE, Set.of(DiscoveryNodeRole.INDEX_ROLE, DiscoveryNodeRole.MASTER_ROLE)))
                    .localNodeId(NODE)
                    .masterNodeId(NODE)
            )
            .putCustom(
                RestoreInProgress.TYPE,
                new RestoreInProgress.Builder().add(
                    new RestoreInProgress.Entry(
                        restoreUUID,
                        snapshot,
                        RestoreInProgress.State.STARTED,
                        false,
                        List.of(index.getIndex().getName()),
                        Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(NODE))
                    )
                ).build()
            )
            .build();
    }

    private static ClusterInfo heapInfo(int usagePercent) {
        long used = (long) Math.floor(HEAP_TOTAL * usagePercent / 100.0d);
        return ClusterInfo.builder()
            .nodeHeapMetrics(Map.of(NODE, new NodeHeapMetrics(NODE, HEAP_TOTAL, new NodeHeapEstimates(used, used / 2, used / 2))))
            .build();
    }

    private static SnapshotShardSizeInfo sizes(ClusterState state) {
        Map<InternalSnapshotsInfoService.SnapshotShard, Long> sizes = new java.util.HashMap<>();
        state.routingTable(ProjectId.DEFAULT).allShards().forEach(shard -> {
            var source = (RecoverySource.SnapshotRecoverySource) shard.recoverySource();
            sizes.put(
                new InternalSnapshotsInfoService.SnapshotShard(source.snapshot(), source.index(), shard.shardId()),
                ByteSizeValue.ofMb(10).getBytes()
            );
        });
        return new SnapshotShardSizeInfo(sizes);
    }

    private static ShardRouting primary(ClusterState state) {
        return state.routingTable(ProjectId.DEFAULT).index("test").shard(0).primaryShard();
    }

    private static String restoreUuid(ClusterState state) {
        return ((RecoverySource.SnapshotRecoverySource) primary(state).recoverySource()).restoreUUID();
    }
}
