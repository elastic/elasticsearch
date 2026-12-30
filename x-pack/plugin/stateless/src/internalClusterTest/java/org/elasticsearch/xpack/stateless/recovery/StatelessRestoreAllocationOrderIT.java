/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.action.admin.indices.stats.ShardStats;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.decider.ThrottlingAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.blockAllDataNodes;
import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.unblockAllDataNodes;
import static org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase.waitForBlockOnAnyDataNode;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests the order in which the master allocates the primaries of concurrent snapshot restores once they compete for the same slots.
 *
 * <p>The master allocates unassigned primaries of more recently created indices first, and a restored index keeps the creation date of
 * the index that was snapshotted. So the order does not follow the order the restores were requested in: a restore of a newer index
 * that arrives later takes every slot that frees up, and the shards of the earlier restore that were still waiting keep waiting until
 * it has none left to allocate.
 *
 * <p>The restores are held in flight by blocking the snapshot repository, and the slots are bounded by
 * {@code node_initial_primaries_recoveries}.
 */
public class StatelessRestoreAllocationOrderIT extends AbstractStatelessPluginIntegTestCase {

    private static final String REPO = "test-repo";
    private static final String SNAPSHOT = "test-snapshot";
    // Index names break a tie between equal creation dates, highest name first. These names sort the other way round to the creation
    // dates, so only the creation dates can put the newer index first.
    private static final String OLDER_INDEX = "z-older-index";
    private static final String NEWER_INDEX = "a-newer-index";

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
     * The base class randomizes the data node limits on incoming recoveries. The test bounds the restores with the master's limit on
     * initializing primaries only, so lift the data node limits here.
     */
    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(unthrottledIncomingRecoveryNodeSettings())
            .put(ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_CONCURRENT_RECOVERIES_SETTING.getKey(), Integer.MAX_VALUE);
    }

    /**
     * A restore of the older index fills the limit on initializing primaries and leaves the rest of its shards waiting. A restore of
     * the newer index is then requested. As the slots free up, every shard of the newer index is allocated before any of the shards of
     * the older index that were already waiting when the second restore was requested.
     */
    public void testLaterRestoreOfNewerIndexIsAllocatedBeforeWaitingShardsOfEarlierRestore() throws Exception {
        startMasterOnlyNode();
        startIndexNode();
        final int initialPrimariesLimit = between(1, 2);
        final int olderShards = initialPrimariesLimit + between(2, 3);
        final int newerShards = between(2, 3);

        createIndexWithDocs(OLDER_INDEX, olderShards);
        final long olderCreationDate = creationDate(OLDER_INDEX);
        // Creation dates are in milliseconds, make sure the next index gets a later one
        assertTrue(waitUntil(() -> System.currentTimeMillis() > olderCreationDate));
        createIndexWithDocs(NEWER_INDEX, newerShards);
        final long newerCreationDate = creationDate(NEWER_INDEX);
        assertThat(newerCreationDate, greaterThan(olderCreationDate));

        createRepository(REPO, "mock");
        createSnapshot(REPO, SNAPSHOT, List.of(OLDER_INDEX, NEWER_INDEX), List.of());
        assertAcked(indicesAdmin().prepareDelete(OLDER_INDEX, NEWER_INDEX));

        final String limitSetting = ThrottlingAllocationDecider.CLUSTER_ROUTING_ALLOCATION_NODE_INITIAL_PRIMARIES_RECOVERIES_SETTING
            .getKey();
        updateClusterSettings(Settings.builder().put(limitSetting, initialPrimariesLimit));

        final ClusterService masterClusterService = internalCluster().getCurrentMasterNodeInstance(ClusterService.class);
        // The version of the first cluster state in which each primary was seen assigned to a node
        final Map<ShardId, Long> firstAssignedVersions = new ConcurrentHashMap<>();
        final ClusterStateListener recordAssignments = event -> {
            for (String index : List.of(OLDER_INDEX, NEWER_INDEX)) {
                for (ShardRouting primary : primaries(event.state(), index)) {
                    if (primary.assignedToNode()) {
                        firstAssignedVersions.putIfAbsent(primary.shardId(), event.state().version());
                    }
                }
            }
        };

        final Set<ShardId> olderShardsWaiting = new HashSet<>();
        try {
            blockAllDataNodes(REPO);
            try {
                startRestore(OLDER_INDEX);
                awaitClusterState(state -> countInitializing(state, OLDER_INDEX) == initialPrimariesLimit);
                awaitClusterState(state -> countThrottled(state, OLDER_INDEX) == olderShards - initialPrimariesLimit);
                waitForBlockOnAnyDataNode(REPO);

                startRestore(NEWER_INDEX);
                // The master has considered every shard of the newer index, and found no slot for any of them
                awaitClusterState(state -> countThrottled(state, NEWER_INDEX) == newerShards);

                final ClusterState stateBeforeUnblocking = masterClusterService.state();
                // The restored indices kept the creation dates of the indices in the snapshot
                assertThat(stateBeforeUnblocking.metadata().getProject().index(OLDER_INDEX).getCreationDate(), equalTo(olderCreationDate));
                assertThat(stateBeforeUnblocking.metadata().getProject().index(NEWER_INDEX).getCreationDate(), equalTo(newerCreationDate));
                assertThat(countInitializing(stateBeforeUnblocking, OLDER_INDEX), equalTo(initialPrimariesLimit));
                for (ShardRouting primary : primaries(stateBeforeUnblocking, OLDER_INDEX)) {
                    if (primary.unassigned()) {
                        olderShardsWaiting.add(primary.shardId());
                    }
                }
                assertThat(olderShardsWaiting, hasSize(olderShards - initialPrimariesLimit));

                masterClusterService.addListener(recordAssignments);
            } finally {
                unblockAllDataNodes(REPO);
            }
            ensureGreen(OLDER_INDEX, NEWER_INDEX);
        } finally {
            masterClusterService.removeListener(recordAssignments);
            updateClusterSettings(Settings.builder().putNull(limitSetting));
        }

        long lastNewerAssignment = Long.MIN_VALUE;
        for (ShardRouting primary : primaries(masterClusterService.state(), NEWER_INDEX)) {
            lastNewerAssignment = Math.max(lastNewerAssignment, firstAssignedVersions.get(primary.shardId()));
        }
        // Slots that free up together are handed out in a single cluster state update, so the last shards of the newer index may share
        // a version with the first waiting shards of the older one. None of the waiting shards may come before that.
        for (ShardId waiting : olderShardsWaiting) {
            assertThat(
                "all shards of the newer index must be assigned no later than " + waiting + ", assignments: " + firstAssignedVersions,
                lastNewerAssignment,
                lessThanOrEqualTo(firstAssignedVersions.get(waiting))
            );
        }
    }

    /**
     * Creates an index with documents in every shard. An empty shard reads nothing from the repository, so its restore would not wait
     * on the block and would finish straight away.
     */
    private void createIndexWithDocs(String index, int shards) {
        createIndex(index, indexSettings(shards, 0).build());
        ensureGreen(index);
        indexDocs(index, 100 * shards);
        flush(index);
        for (ShardStats shardStats : indicesAdmin().prepareStats(index).clear().setDocs(true).get().getShards()) {
            assertThat(shardStats.getShardRouting().toString(), shardStats.getStats().getDocs().getCount(), greaterThan(0L));
        }
    }

    private static long creationDate(String index) {
        return internalCluster().clusterService().state().metadata().getProject().index(index).getCreationDate();
    }

    private static void startRestore(String index) {
        clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT).setIndices(index).setWaitForCompletion(false).get();
    }

    private static List<ShardRouting> primaries(ClusterState state, String index) {
        final IndexRoutingTable indexRouting = state.routingTable().index(index);
        if (indexRouting == null) {
            return List.of();
        }
        final List<ShardRouting> primaries = new ArrayList<>();
        for (int shard = 0; shard < indexRouting.size(); shard++) {
            primaries.add(indexRouting.shard(shard).primaryShard());
        }
        return primaries;
    }

    private static int countInitializing(ClusterState state, String index) {
        return (int) primaries(state, index).stream().filter(ShardRouting::initializing).count();
    }

    /**
     * Counts the primaries the master tried to allocate and held back for want of a slot.
     */
    private static int countThrottled(ClusterState state, String index) {
        return (int) primaries(state, index).stream()
            .filter(
                primary -> primary.unassigned()
                    && primary.unassignedInfo().lastAllocationStatus() == UnassignedInfo.AllocationStatus.DECIDERS_THROTTLED
            )
            .count();
    }
}
