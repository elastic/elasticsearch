/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.action.admin.indices.stats.ShardStats;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.blockAllDataNodes;
import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.unblockAllDataNodes;
import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.waitForBlockOnAnyDataNode;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests what happens to the primary of a newly created index while snapshot restores hold the recovery slots of the only index node.
 *
 * <p>A restore and a new primary are throttled by two separate limits. The data node bounds its own concurrent recoveries, and keeps
 * some of those slots for critical recoveries: a restore is not critical, a new primary is. The master bounds how many primaries may be
 * initializing on a node at once, and makes that distinction only when it is told what share of them non-critical recoveries may take.
 * So a new index gets past restores that fill the data node's slots, and gets past restores that would fill the master's when that
 * share is set: see {@link #testNewPrimaryStartsWhileRestoresFillInitialPrimariesLimit}.
 *
 * <p>The restores are held in flight by blocking the snapshot repository, which makes a handful of them enough to fill the slots.
 */
public class StatelessNewPrimaryDuringRestoreIT extends AbstractStatelessPluginIntegTestCase {

    private static final String REPO = "test-repo";
    private static final String SNAPSHOT = "test-snapshot";
    private static final String RESTORED_INDEX = "restored-index";
    private static final String NEW_INDEX = "new-index";

    /**
     * The base class registers its own repository type named {@code mock}, an object store backed by the file system, which cannot block.
     * The snapshot repository here has to, to hold the restores in flight, so it takes that name instead.
     */
    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockRepository.Plugin.class);
        return plugins;
    }

    /**
     * The base class randomizes the data node limits on incoming recoveries, and lifts the master's limits on only some seeds. Each test
     * sets the one limit it is about, so lift them all here.
     */
    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(unthrottledIncomingRecoveryNodeSettings())
            .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey(), Integer.MAX_VALUE)
            .put(
                ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING.getKey(),
                Integer.MAX_VALUE
            );
    }

    /**
     * The index node runs as many restores as its limit on non-critical recoveries allows and queues the rest. A new primary is a
     * critical recovery, so it takes one of the slots that limit leaves free, and the new index goes green while every restore is still
     * held.
     */
    public void testNewPrimaryStartsWhileRestoresFillNonCriticalRecoverySlots() throws Exception {
        startMasterOnlyNode();
        final int maxConcurrentRecoveries = between(2, 4);
        // Half of the slots, rounded up, so at least one slot is always left for critical recoveries
        final int nonCriticalLimit = (int) Math.ceil(maxConcurrentRecoveries * 0.5);
        final String indexNode = startIndexNode(
            Settings.builder()
                .put(
                    DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(),
                    maxConcurrentRecoveries
                )
                .put(
                    DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_NON_CRITICAL_INCOMING_RECOVERIES_PROPORTION_SETTING.getKey(),
                    "50%"
                )
                .build()
        );
        final int restoredShards = nonCriticalLimit + between(1, 3);
        snapshotAndDeleteIndex(restoredShards);

        blockAllDataNodes(REPO);
        try {
            startRestore();
            awaitClusterState(StatelessNewPrimaryDuringRestoreIT::allRestoredPrimariesInitializing);
            waitForBlockOnAnyDataNode(REPO);
            awaitRecoveryCountStats(
                Map.of(
                    indexNode,
                    stats -> stats.currentFromStore() == nonCriticalLimit
                        && stats.currentFromStoreQueued() == restoredShards - nonCriticalLimit
                )
            );

            createIndex(NEW_INDEX, indexSettings(1, 0).build());
            ensureGreen(NEW_INDEX);

            // The new primary started without any restore finishing or leaving the queue
            assertTrue(allRestoredPrimariesInitializing(internalCluster().clusterService().state()));
            awaitRecoveryCountStats(
                Map.of(
                    indexNode,
                    stats -> stats.currentFromStore() == nonCriticalLimit
                        && stats.currentFromStoreQueued() == restoredShards - nonCriticalLimit
                )
            );
        } finally {
            unblockAllDataNodes(REPO);
        }
        ensureGreen(RESTORED_INDEX, NEW_INDEX);
    }

    /**
     * The master counts every initializing primary on a node against {@code node_initial_primaries_recoveries}, whether it is being
     * restored or is new. A restore with more shards than that limit must not be able to take all of it: the primary of a new index
     * is still assigned and starts while the restore is in flight.
     *
     * <p>This relies on {@code node_initial_primaries_recoveries_max_non_critical_proportion}. Without it the restore fills the limit
     * and the new primary is throttled until a restoring shard finishes.
     */
    public void testNewPrimaryStartsWhileRestoresFillInitialPrimariesLimit() throws Exception {
        startMasterOnlyNode();
        startIndexNode();
        final int initialPrimariesLimit = between(4, 8);
        final int restoredShards = initialPrimariesLimit + between(1, 3);
        snapshotAndDeleteIndex(restoredShards);
        final String limitSetting = ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING
            .getKey();
        final String proportionSetting =
            ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_MAX_NON_CRITICAL_PROPORTION_SETTING
                .getKey();
        // Restores may take at most three quarters of the limit, which always leaves at least one slot for the new primary
        updateClusterSettings(Settings.builder().put(limitSetting, initialPrimariesLimit).put(proportionSetting, "75%"));

        try {
            blockAllDataNodes(REPO);
            try {
                startRestore();
                // The master has assigned as many restoring primaries as it will allow, and is holding the rest back
                awaitClusterState(
                    state -> restoredPrimaries(state).stream()
                        .anyMatch(
                            primary -> primary.unassigned()
                                && primary.unassignedInfo().lastAllocationStatus() == UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED
                        )
                );
                waitForBlockOnAnyDataNode(REPO);

                // Do not wait for the primary here, so that a failure is reported by the health check below
                assertAcked(
                    prepareCreate(NEW_INDEX).setSettings(indexSettings(1, 0).build()).setWaitForActiveShards(ActiveShardCount.NONE)
                );
                ensureGreen(NEW_INDEX);

                // The new primary started without any restore finishing
                final List<ShardRouting> restoredPrimaries = restoredPrimaries(internalCluster().clusterService().state());
                assertThat(restoredPrimaries, hasSize(restoredShards));
                for (ShardRouting primary : restoredPrimaries) {
                    assertFalse(primary.toString(), primary.active());
                }
            } finally {
                unblockAllDataNodes(REPO);
            }
            ensureGreen(RESTORED_INDEX, NEW_INDEX);
        } finally {
            updateClusterSettings(Settings.builder().putNull(limitSetting).putNull(proportionSetting));
        }
    }

    /**
     * A restore that takes all but one of the slots that {@code node_initial_primaries_recoveries} allows leaves room for one more
     * initializing primary. The primary of a new index takes that slot and starts straight away, while every restoring shard is still
     * held.
     */
    public void testNewPrimaryStartsWhileRestoresLeaveOneInitialPrimariesSlotFree() throws Exception {
        startMasterOnlyNode();
        startIndexNode();
        final int initialPrimariesLimit = between(4, 8);
        final int restoredShards = initialPrimariesLimit - 1;
        snapshotAndDeleteIndex(restoredShards);
        final String limitSetting = ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING
            .getKey();
        updateClusterSettings(Settings.builder().put(limitSetting, initialPrimariesLimit));

        try {
            blockAllDataNodes(REPO);
            try {
                startRestore();
                // The restore fits under the limit, so the master assigns every one of its primaries
                awaitClusterState(StatelessNewPrimaryDuringRestoreIT::allRestoredPrimariesInitializing);
                waitForBlockOnAnyDataNode(REPO);

                // Do not wait for the primary here, so that a failure is reported by the health check below
                assertAcked(
                    prepareCreate(NEW_INDEX).setSettings(indexSettings(1, 0).build()).setWaitForActiveShards(ActiveShardCount.NONE)
                );
                ensureGreen(NEW_INDEX);

                // The new primary started without any restore finishing
                final ClusterState state = internalCluster().clusterService().state();
                assertThat(restoredPrimaries(state), hasSize(restoredShards));
                assertTrue(allRestoredPrimariesInitializing(state));
            } finally {
                unblockAllDataNodes(REPO);
            }
            ensureGreen(RESTORED_INDEX, NEW_INDEX);
        } finally {
            updateClusterSettings(Settings.builder().putNull(limitSetting));
        }
    }

    /**
     * Creates {@link #RESTORED_INDEX} with documents in every shard, snapshots it and deletes it. An empty shard reads nothing from the
     * repository, so its restore would not wait on the block and would finish straight away.
     */
    private void snapshotAndDeleteIndex(int shards) {
        createIndex(RESTORED_INDEX, indexSettings(shards, 0).build());
        ensureGreen(RESTORED_INDEX);
        indexDocs(RESTORED_INDEX, 100 * shards);
        flush(RESTORED_INDEX);
        for (ShardStats shardStats : indicesAdmin().prepareStats(RESTORED_INDEX).clear().setDocs(true).get().getShards()) {
            assertThat(shardStats.getShardRouting().toString(), shardStats.getStats().getDocs().getCount(), greaterThan(0L));
        }
        createRepository(REPO, "mock");
        createSnapshot(REPO, SNAPSHOT, List.of(RESTORED_INDEX), List.of());
        assertAcked(indicesAdmin().prepareDelete(RESTORED_INDEX));
    }

    private static void startRestore() {
        clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT)
            .setIndices(RESTORED_INDEX)
            .setWaitForCompletion(false)
            .get();
    }

    private static List<ShardRouting> restoredPrimaries(ClusterState state) {
        final IndexRoutingTable indexRouting = state.routingTable().index(RESTORED_INDEX);
        if (indexRouting == null) {
            return List.of();
        }
        final List<ShardRouting> primaries = new ArrayList<>();
        for (int shard = 0; shard < indexRouting.size(); shard++) {
            primaries.add(indexRouting.shard(shard).primaryShard());
        }
        return primaries;
    }

    private static boolean allRestoredPrimariesInitializing(ClusterState state) {
        final IndexRoutingTable indexRouting = state.routingTable().index(RESTORED_INDEX);
        if (indexRouting == null) {
            return false;
        }
        for (int shard = 0; shard < indexRouting.size(); shard++) {
            final ShardRouting primary = indexRouting.shard(shard).primaryShard();
            if (primary.state() != ShardRoutingState.INITIALIZING || primary.recoverySource().getType() != RecoverySource.Type.SNAPSHOT) {
                return false;
            }
        }
        return true;
    }
}
