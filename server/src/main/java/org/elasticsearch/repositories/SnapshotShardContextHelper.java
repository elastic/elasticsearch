/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.SnapshotsInProgress;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexReshardService;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.snapshots.IndexShardSnapshotFailedException;
import org.elasticsearch.index.snapshots.IndexShardSnapshotStatus;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.snapshots.SnapshotsService;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.snapshots.SnapshotShardsService.getShardStateId;

public class SnapshotShardContextHelper {
    public static final Logger logger = LogManager.getLogger(SnapshotShardContextHelper.class);

    public static final Releasable NOOP_RELEASABLE = () -> {};

    private SnapshotShardContextHelper() {}

    public record SnapshotIndexCommitAndShardStateId(SnapshotIndexCommit snapshotIndexCommit, @Nullable String shardStateId) {}

    /**
     * Acquire an index commit for the shard snapshot, validating that the shard is a started primary and no resharding is in progress.
     * A {@code null} {@code snapshotStatus} means the snapshot is running on a remote node, abort handling and status updates skipped
     * on this node as they are handled on the remote node. When it is non-null, the snapshot is running locally and abort listener is
     * registered.
     */
    public static SnapshotIndexCommitAndShardStateId acquireSnapshotIndexCommit(
        ClusterService clusterService,
        IndexShard indexShard,
        Snapshot snapshot,
        boolean supportsRelocationDuringSnapshot,
        @Nullable IndexShardSnapshotStatus snapshotStatus
    ) throws IOException {
        final var shardId = indexShard.shardId();
        if (indexShard.routingEntry().primary() == false) {
            throw new IndexShardSnapshotFailedException(shardId, "snapshot should be performed only on primary");
        }
        if (supportsRelocationDuringSnapshot == false && indexShard.routingEntry().relocating()) {
            // do not snapshot when in the process of relocation of primaries so we won't get conflicts
            throw new IndexShardSnapshotFailedException(shardId, "cannot snapshot while relocating");
        }

        final IndexShardState indexShardState = indexShard.state();
        if (indexShardState == IndexShardState.CREATED || indexShardState == IndexShardState.RECOVERING) {
            if (supportsRelocationDuringSnapshot) {
                // When relocation during snapshots is supported, this node may hold an initializing relocation target while the active
                // primary is still on another node (or still recovering). Throw IllegalIndexShardStateException so the caller treats it
                // as a transient shard-not-available failure and retries against the active primary.
                throw new IllegalIndexShardStateException(shardId, indexShardState, "shard didn't fully recover yet");
            }
            // shard has just been created, or still recovering
            throw new IndexShardSnapshotFailedException(shardId, "shard didn't fully recover yet");
        }

        if (snapshotStatus != null) {
            snapshotStatus.updateStatusDescription("acquiring commit reference from IndexShard: triggers a shard flush");
        }
        final var snapshotIndexCommit = new SnapshotIndexCommit(indexShard.acquireIndexCommitForSnapshot());
        try {

            // The check below is needed to handle shard snapshots during resharding.
            // Resharding changes the number of shards in the index and moves data between shards.
            // These processes may cause shard snapshots to be inconsistent with each other (e.g. caught in between data
            // movements) or to be out of sync with index metadata (e.g. a newly added shard is not present in the snapshot).
            // We want to detect if a resharding operation has happened after this snapshot was started and if so we'll
            // fail the shard snapshot to avoid such inconsistency.
            // Note that the master already fails a shard snapshot whose index is being resharded at the time it assigns
            // it to a node (see SnapshotsServiceUtils#initShardSnapshotStatus) or when it would have moved a WAITING or
            // PAUSED_FOR_NODE_REMOVAL shard to INIT (see SnapshotsServiceUtils#processWaitingShardsAndRemovedNodes) absent
            // the resharding process. The data node check is still needed for both a resharding operation that starts after
            // the master started the shard snapshot, and for a resharding operation that already completed but did so
            // after the snapshot was created (so the snapshot only contains the pre-split shards).

            // We obtain a new `SnapshotsInProgress.Entry` here in order to not capture the original in the Runnable.
            // The information that we are interested in (the shards map keys) doesn't change so this is fine.
            SnapshotsInProgress.Entry snapshotEntry = SnapshotsInProgress.get(clusterService.state()).snapshot(snapshot);
            // The snapshot is deleted, there is no reason to proceed.
            if (snapshotEntry == null) {
                throw new IndexShardSnapshotFailedException(shardId, "snapshot is deleted");
            }

            int maximumShardIdForIndexInTheSnapshot = calculateMaximumShardIdForIndexInTheSnapshot(shardId, snapshotEntry);
            if (IndexReshardService.isShardSnapshotImpactedByResharding(
                indexShard.indexSettings().getIndexMetadata(),
                maximumShardIdForIndexInTheSnapshot
            )) {
                throw new IndexShardSnapshotFailedException(shardId, SnapshotsService.SHARD_BEING_RESHARDED_REASON);
            }

            final var shardStateId = getShardStateId(indexShard, snapshotIndexCommit.indexCommit()); // not aborted so indexCommit() ok
            if (snapshotStatus != null) {
                snapshotStatus.updateStatusDescription("commit reference acquired, proceeding with snapshot");
                snapshotStatus.addAbortListener(makeAbortListener(indexShard.shardId(), snapshot, snapshotIndexCommit));
                snapshotStatus.ensureNotAborted();
            }
            return new SnapshotIndexCommitAndShardStateId(snapshotIndexCommit, shardStateId);
        } catch (Exception e) {
            closeSnapshotIndexCommit(snapshotIndexCommit, shardId, snapshot);
            throw e;
        }
    }

    public static void closeSnapshotIndexCommit(SnapshotIndexCommit snapshotIndexCommit, ShardId shardId, Snapshot snapshot) {
        snapshotIndexCommit.closingBefore(new ActionListener<Void>() {
            @Override
            public void onResponse(Void unused) {}

            @Override
            public void onFailure(Exception e) {
                // we're already failing exceptionally, and prefer to propagate the original exception instead of this one
                logger.warn(Strings.format("exception closing commit for [%s] in [%s]", shardId, snapshot), e);
            }
        }).onResponse(null);
    }

    /**
     * Attempt to inc-ref on the snapshotIndexCommit. Returns a releasable that dec-refs when runs. It throws an exception
     * (AssertionError in tests) if inc-ref fails and the shard snapshot is not aborted.
     */
    public static Releasable withSnapshotIndexCommitRef(
        ShardId shardId,
        SnapshotId snapshotId,
        SnapshotIndexCommit snapshotIndexCommit,
        IndexShardSnapshotStatus snapshotStatus
    ) {
        assert snapshotStatus != null : "snapshotStatus must be non-null or the other overload variant should be used";
        return withSnapshotIndexCommitRef(shardId, snapshotId, snapshotIndexCommit, snapshotStatus, null);
    }

    /**
     * Similar to {@link #withSnapshotIndexCommitRef(ShardId, SnapshotId, SnapshotIndexCommit, IndexShardSnapshotStatus)} but also takes
     * a BooleanSupplier indicating whether the primary shard has been relocated away from this node. When relocation during snapshot is
     * enabled, the commit may be released on the source node after its primary has relocated while the shard snapshot keeps running.
     * In that case the blobs referenced by the commit are kept alive by the new primary on the target node, so the read can still
     * proceed without holding a local ref — we return a no-op {@link Releasable} instead of failing.
     */
    public static Releasable withSnapshotIndexCommitRef(
        ShardId shardId,
        SnapshotId snapshotId,
        SnapshotIndexCommit snapshotIndexCommit,
        @Nullable IndexShardSnapshotStatus snapshotStatus, // null if called on the primary node and snapshot runs on a different node
        @Nullable BooleanSupplier isShardRelocated // null if relocation not supported or the commit is acquired on a different node
    ) {
        maybeEnsureNotAborted(snapshotStatus); // check this first to avoid acquiring a ref when aborted even if refs are available
        // Also avoid acquiring a ref if shard is already relocated
        if (isShardRelocated != null && isShardRelocated.getAsBoolean()) {
            return NOOP_RELEASABLE;
        }
        if (snapshotIndexCommit.tryIncRef()) {
            return Releasables.releaseOnce(snapshotIndexCommit::decRef);
        } else {
            assert snapshotStatus != null : "only snapshot running locally can receive concurrent abort notification at this stage";
            maybeEnsureNotAborted(snapshotStatus);
            if (isShardRelocated != null && isShardRelocated.getAsBoolean()) {
                return NOOP_RELEASABLE;
            }
            assert false : shardId + " commit released earlier with status " + snapshotStatus;
            throw new IndexShardSnapshotFailedException(shardId, "commit released while starting snapshot " + snapshotId);
        }
    }

    public static void maybeEnsureNotAborted(@Nullable IndexShardSnapshotStatus snapshotStatus) {
        if (snapshotStatus != null) {
            snapshotStatus.ensureNotAborted();
        }
    }

    private static int calculateMaximumShardIdForIndexInTheSnapshot(ShardId shardIdStartingASnapshot, SnapshotsInProgress.Entry entry) {
        int maximum = shardIdStartingASnapshot.id();
        int i = maximum + 1;

        while (entry.shards().containsKey(new ShardId(shardIdStartingASnapshot.getIndex(), i))) {
            maximum = i;
            i += 1;
        }

        return maximum;
    }

    private static ActionListener<IndexShardSnapshotStatus.AbortStatus> makeAbortListener(
        ShardId shardId,
        Snapshot snapshot,
        SnapshotIndexCommit snapshotIndexCommit
    ) {
        return new ActionListener<>() {
            @Override
            public void onResponse(IndexShardSnapshotStatus.AbortStatus abortStatus) {
                if (abortStatus == IndexShardSnapshotStatus.AbortStatus.ABORTED) {
                    assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC, ThreadPool.Names.SNAPSHOT);
                    snapshotIndexCommit.releaseInitialReference();
                }
            }

            @Override
            public void onFailure(Exception e) {
                logger.error(() -> Strings.format("unexpected failure in %s", description()), e);
                assert false : e;
            }

            @Override
            public String toString() {
                return description();
            }

            private String description() {
                return Strings.format("abort listener for [%s] in [%s]", shardId, snapshot);
            }
        };
    }
}
