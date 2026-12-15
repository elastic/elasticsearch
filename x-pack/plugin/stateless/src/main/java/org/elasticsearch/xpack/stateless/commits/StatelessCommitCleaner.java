/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RetryableAction;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class StatelessCommitCleaner extends AbstractLifecycleComponent implements ClusterStateListener {
    private final Logger logger = LogManager.getLogger(StatelessCommitCleaner.class);

    /**
     * How long the blobs of a deleted index are kept before they are deleted, so that searches that were reading them when the index was
     * deleted can complete. This is best effort: the stale indices GC ({@code StaleIndicesGCService}) does not wait for it, so a GC run
     * right after the deletion can delete the blobs earlier. This interference should be very rare.
     */
    public static final Setting<TimeValue> DELETED_INDEX_BLOB_DELETION_DELAY_SETTING = Setting.timeSetting(
        "stateless.commits.deleted_index_blob_deletion_delay",
        TimeValue.timeValueSeconds(30),
        TimeValue.ZERO,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    private final AtomicBoolean isRunning = new AtomicBoolean(true);
    private final StatelessClusterConsistencyService consistencyService;
    private final ThreadPool threadPool;
    private final ObjectStoreService objectStoreService;
    private final ConcurrentLinkedQueue<StaleCompoundCommit> pendingCommitsToDelete = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<StaleCompoundCommit> pendingCommitsOfRelocatingPrimariesToDelete = new ConcurrentLinkedQueue<>();
    // Auxiliary sets storing commits pending deletion. We use it to pass info about all the existing blobs to the target node during
    // relocation. It might potentially include commits that had been passed to the object store service for deletion already and thus were
    // potentially already deleted. On the other hand, it might not include all pending deletions after shard is unregistered even if it's
    // later re-registered again.
    private final Map<ShardId, Set<StaleCompoundCommit>> commitsBeingProcessed = ConcurrentCollections.newConcurrentMap();
    private final Semaphore consistencyCheckPermit = new Semaphore(1);
    private final Semaphore relocatingPrimariesCheckPermit = new Semaphore(1);
    private volatile TimeValue deletedIndexBlobDeletionDelay;
    private final AtomicInteger delayedDeletesOfDeletedIndices = new AtomicInteger();

    public StatelessCommitCleaner(
        StatelessClusterConsistencyService consistencyService,
        ThreadPool threadPool,
        ObjectStoreService objectStoreService,
        ClusterSettings clusterSettings
    ) {
        this.consistencyService = consistencyService;
        this.threadPool = threadPool;
        this.objectStoreService = objectStoreService;
        clusterSettings.initializeAndWatch(DELETED_INDEX_BLOB_DELETION_DELAY_SETTING, delay -> this.deletedIndexBlobDeletionDelay = delay);
    }

    // protected for testing
    protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
        commitsBeingProcessed.computeIfAbsent(staleCompoundCommit.shardId(), k -> ConcurrentCollections.newConcurrentSet())
            .add(staleCompoundCommit);
        pendingCommitsToDelete.add(staleCompoundCommit);
        maybeTriggerConsistencyCheck();
    }

    private void maybeTriggerConsistencyCheck() {
        if (isRunning.get() && pendingCommitsToDelete.isEmpty() == false && consistencyCheckPermit.tryAcquire()) {
            List<StaleCompoundCommit> commitsToDelete = new ArrayList<>();
            StaleCompoundCommit commitToDelete;
            while ((commitToDelete = pendingCommitsToDelete.poll()) != null) {
                commitsToDelete.add(commitToDelete);
            }
            var validationTask = new ValidateCompoundCommitsDeletionTask(
                Collections.unmodifiableList(commitsToDelete),
                ActionListener.runBefore(new ActionListener<>() {
                    @Override
                    public void onResponse(Void unused) {
                        maybeTriggerConsistencyCheck();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        // The validation task runs until it gets a valid cluster state or until the service closes (when the node stops)
                        // meaning that we won't trigger a new consistency check to validate the commit deletion.
                        logger.warn("Unable to validate cluster state consistency to delete stale compound commits", e);
                    }
                }, consistencyCheckPermit::release)
            );
            validationTask.run();
        }
    }

    private class ValidateCompoundCommitsDeletionTask extends RetryableAction<Void> {

        private ValidateCompoundCommitsDeletionTask(List<StaleCompoundCommit> commitsToDelete, ActionListener<Void> listener) {
            super(
                org.apache.logging.log4j.LogManager.getLogger(StatelessCommitCleaner.class),
                threadPool,
                TimeValue.timeValueMillis(50),
                TimeValue.timeValueSeconds(5),
                TimeValue.MAX_VALUE,
                listener.map(v -> {
                    deleteStaleCommitsIfIndexDeletedOrNodeIsStillPrimary(commitsToDelete);
                    return null;
                }),
                threadPool.executor(ThreadPool.Names.GENERIC)
            );
        }

        @Override
        public void tryAction(ActionListener<Void> listener) {
            consistencyService.delayedEnsureClusterStateConsistentWithRootBlob(listener);
        }

        @Override
        public boolean shouldRetry(Exception e) {
            return isRunning.get();
        }
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (event.routingTableChanged()) {
            handlePendingCommitsOfRelocatingPrimariesToDelete(event.state());
        }
    }

    private void handlePendingCommitsOfRelocatingPrimariesToDelete() {
        handlePendingCommitsOfRelocatingPrimariesToDelete(consistencyService.state());
    }

    private void handlePendingCommitsOfRelocatingPrimariesToDelete(ClusterState state) {
        if (pendingCommitsOfRelocatingPrimariesToDelete.isEmpty() == false && relocatingPrimariesCheckPermit.tryAcquire()) {
            threadPool.generic().execute(() -> {
                boolean successful = false;
                try {
                    // Move commits from pending relocating primaries to the main list for deletion, if their primaries have started
                    boolean anyMoved = false;
                    for (var it = pendingCommitsOfRelocatingPrimariesToDelete.iterator(); it.hasNext();) {
                        var commit = it.next();
                        try {
                            // Can throw if the index or shard is not there anymore
                            final ProjectMetadata projectMetadata = state.metadata().projectFor(commit.shardId().getIndex());
                            if (state.routingTable(projectMetadata.id()).shardRoutingTable(commit.shardId()).primaryShard().started()) {
                                pendingCommitsToDelete.add(commit);
                                anyMoved = true;
                                it.remove();
                            }
                        } catch (IndexNotFoundException | ShardNotFoundException e) {
                            logger.trace(() -> Strings.format("Exception handling commit [%s] to delete of relocating primary", commit), e);
                            pendingCommitsToDelete.add(commit);
                            anyMoved = true;
                            it.remove();
                        }
                    }
                    if (anyMoved) {
                        maybeTriggerConsistencyCheck();
                    }
                    successful = true;
                } catch (Exception e) {
                    assert false : e;
                    logger.warn("Exception while iterating pending commits to delete of relocating primaries", e);
                } finally {
                    relocatingPrimariesCheckPermit.release();
                    if (successful && consistencyService.state().version() > state.version()) {
                        // Check again with latest cluster state in case the list is still not empty
                        handlePendingCommitsOfRelocatingPrimariesToDelete();
                    }
                }
            });
        }
    }

    private void deleteStaleCommitsIfIndexDeletedOrNodeIsStillPrimary(List<StaleCompoundCommit> commitsToDelete) {
        ClusterState state = consistencyService.state();
        boolean addedPendingCommitsOfRelocatingPrimariesToDelete = false;
        for (StaleCompoundCommit staleCompoundCommit : commitsToDelete) {
            ShardDeletionState shardDeletionState = getShardDeletionState(
                staleCompoundCommit.shardId(),
                staleCompoundCommit.allocationPrimaryTerm(),
                state
            );
            switch (shardDeletionState) {
                case LOCAL_NODE_IS_PRIMARY:
                    logger.debug("Delete shard file {}, reason {}", staleCompoundCommit, shardDeletionState);
                    objectStoreService.asyncDeleteShardFile(staleCompoundCommit);
                    removeFromCommitsBeingProcessed(staleCompoundCommit);
                    break;
                case INDEX_DELETED:
                    deleteShardFileOfDeletedIndex(staleCompoundCommit);
                    removeFromCommitsBeingProcessed(staleCompoundCommit);
                    break;
                case LOCAL_NODE_IS_RELOCATING_TARGET_PRIMARY:
                    logger.debug("Reinserting commit {} for pending deletion", staleCompoundCommit);
                    pendingCommitsOfRelocatingPrimariesToDelete.add(staleCompoundCommit);
                    addedPendingCommitsOfRelocatingPrimariesToDelete = true;
                    break;
                case LOCAL_NODE_IS_NOT_PRIMARY:
                    logger.debug("Unable to delete commit {} since the primary shard was re-assigned", staleCompoundCommit);
                    removeFromCommitsBeingProcessed(staleCompoundCommit);
                    break;
                default:
                    logger.warn("Unable to delete commit {} due to unrecognized shard state {}", staleCompoundCommit, shardDeletionState);
                    assert false : "unrecognized shard state " + shardDeletionState;
                    break;
            }
        }
        if (addedPendingCommitsOfRelocatingPrimariesToDelete) {
            handlePendingCommitsOfRelocatingPrimariesToDelete();
        }
    }

    /**
     * Search shards may still be reading the blobs of a deleted index, so these are only deleted after
     * {@link #DELETED_INDEX_BLOB_DELETION_DELAY_SETTING}. If this node stops before then, the blobs are left behind and the
     * {@code StaleIndicesGCService} deletes them.
     */
    private void deleteShardFileOfDeletedIndex(StaleCompoundCommit staleCompoundCommit) {
        final TimeValue deletedIndexBlobDeletionDelay = this.deletedIndexBlobDeletionDelay;
        if (deletedIndexBlobDeletionDelay.millis() == 0L) {
            logger.debug("Delete shard file {}, reason {}", staleCompoundCommit, ShardDeletionState.INDEX_DELETED);
            objectStoreService.asyncDeleteShardFile(staleCompoundCommit);
            return;
        }
        logger.debug(
            "Delete shard file {} in [{}], reason {}",
            staleCompoundCommit,
            deletedIndexBlobDeletionDelay,
            ShardDeletionState.INDEX_DELETED
        );
        delayedDeletesOfDeletedIndices.incrementAndGet();
        threadPool.schedule(() -> {
            try {
                if (isRunning.get()) {
                    objectStoreService.asyncDeleteShardFile(staleCompoundCommit);
                }
            } finally {
                delayedDeletesOfDeletedIndices.decrementAndGet();
            }
        }, deletedIndexBlobDeletionDelay, threadPool.generic());
    }

    private void removeFromCommitsBeingProcessed(StaleCompoundCommit staleCompoundCommit) {
        var shardCommits = commitsBeingProcessed.get(staleCompoundCommit.shardId());
        if (shardCommits != null) {
            shardCommits.remove(staleCompoundCommit);
        }
    }

    private enum ShardDeletionState {
        INDEX_DELETED,
        LOCAL_NODE_IS_PRIMARY,
        LOCAL_NODE_IS_RELOCATING_TARGET_PRIMARY,
        LOCAL_NODE_IS_NOT_PRIMARY
    }

    private ShardDeletionState getShardDeletionState(ShardId shardId, long allocationPrimaryTerm, ClusterState state) {
        if (state.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            // new master has not found out what to do yet, but this is essentially unassigned.
            return ShardDeletionState.LOCAL_NODE_IS_NOT_PRIMARY;
        }
        final Index index = shardId.getIndex();
        final ProjectMetadata projectMetadata = state.metadata().lookupProject(index).orElse(null);
        if (projectMetadata == null) {
            logger.debug("project not found while getting shard [{}] deletion state", shardId);
            return ShardDeletionState.INDEX_DELETED;
        }
        var indexRoutingTable = state.routingTable(projectMetadata.id()).index(index);
        if (indexRoutingTable == null) {
            // This should not be possible since https://github.com/elastic/elasticsearch/issues/33888
            logger.warn("found no index routing for {} but found it in metadata", shardId);
            assert false;
            // better safe than sorry in this case.
            return ShardDeletionState.LOCAL_NODE_IS_NOT_PRIMARY;
        }

        final var shardRoutingTable = indexRoutingTable.shard(shardId.getId());
        if (shardRoutingTable == null) {
            // A restore removed this shard ID. StaleIndicesGCService cleans its files after a consistent state read. Do not
            // treat it as a deleted index here, since a later restore or reshard may reuse the shard ID under the same UUID.
            return ShardDeletionState.LOCAL_NODE_IS_NOT_PRIMARY;
        }
        var primaryShard = shardRoutingTable.primaryShard();
        var localNode = state.nodes().getLocalNode();
        var currentPrimaryTerm = projectMetadata.index(index).primaryTerm(shardId.getId());

        if (currentPrimaryTerm == allocationPrimaryTerm) {
            if (localNode.getId().equals(primaryShard.currentNodeId())) {
                return ShardDeletionState.LOCAL_NODE_IS_PRIMARY;
            } else if (primaryShard.relocating() && localNode.getId().equals(primaryShard.relocatingNodeId())) {
                // Primary relocation underway. The primary shard routing is RELOCATING and the target shard routing should be INITIALIZING.
                return ShardDeletionState.LOCAL_NODE_IS_RELOCATING_TARGET_PRIMARY;
            }
        }
        return ShardDeletionState.LOCAL_NODE_IS_NOT_PRIMARY;
    }

    @Override
    protected void doStart() {
        consistencyService.clusterService().addListener(this);
    }

    @Override
    protected void doStop() {
        consistencyService.clusterService().removeListener(this);
    }

    @Override
    protected void doClose() {
        isRunning.set(false);
    }

    // visible for tests only
    public boolean hasPendingDeletes() {
        // order is semi-important, if we reversed it, we could falsely miss a pending delete
        return hasQueuedCommitsToDelete() || isValidatingCommitsToDelete() || getDelayedDeletesOfDeletedIndices() > 0;
    }

    // visible for tests only
    public boolean hasQueuedCommitsToDelete() {
        return pendingCommitsToDelete.isEmpty() == false;
    }

    // visible for tests only
    public boolean isValidatingCommitsToDelete() {
        return consistencyCheckPermit.availablePermits() == 0;
    }

    // visible for tests only
    public int getDelayedDeletesOfDeletedIndices() {
        return delayedDeletesOfDeletedIndices.get();
    }

    /**
     * @param shardId the shardId to get pending deletions for
     * @return the set of commits for the passed shardId that are pending deletion. This might include commits that were already deleted.
     */
    public Set<StaleCompoundCommit> getPendingDeletes(ShardId shardId) {
        Set<StaleCompoundCommit> pendingDeletes = new HashSet<>();
        pendingDeletes.addAll(commitsBeingProcessed.getOrDefault(shardId, Collections.emptySet()));
        pendingDeletes.addAll(objectStoreService.getCommitBlobsDeletionsInProgress(shardId));
        return pendingDeletes;
    }

    // Clean up the data structures tracking pending deletions for the passed shardId.
    public void clearPendingDeletesTracker(ShardId shardId) {
        commitsBeingProcessed.remove(shardId);
        // In ObjectStoreService tracking of in-progress deletions is cleared automatically when deletions for the shardId complete.
    }
}
