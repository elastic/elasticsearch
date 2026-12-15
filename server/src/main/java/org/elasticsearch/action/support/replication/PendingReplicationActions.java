/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.elasticsearch.action.support.RetryableAction;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.ReplicationGroup;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Tracks the in-flight replica requests of a primary so they can be cancelled promptly. Requests to a replica that leaves the replication
 * group fail with an {@link IndexShardClosedException}. Once the primary itself is closed they fail with a {@link PrimaryClosedException}
 * instead, so the replication operation can tell the two apart from the exception alone.
 */
public class PendingReplicationActions implements Consumer<ReplicationGroup>, Releasable {

    private final Map<String, Set<RetryableAction<?>>> onGoingReplicationActions = ConcurrentCollections.newConcurrentMap();
    private final ShardId shardId;
    private final ThreadPool threadPool;
    private volatile long replicationGroupVersion = -1;
    private volatile boolean closed;

    public PendingReplicationActions(ShardId shardId, ThreadPool threadPool) {
        this.shardId = shardId;
        this.threadPool = threadPool;
    }

    public void addPendingAction(String allocationId, RetryableAction<?> replicationAction) {
        Set<RetryableAction<?>> ongoingActionsOnNode = onGoingReplicationActions.get(allocationId);
        if (ongoingActionsOnNode != null) {
            ongoingActionsOnNode.add(replicationAction);
            if (onGoingReplicationActions.containsKey(allocationId) == false) {
                replicationAction.cancel(replicaUnavailable());
            }
        } else {
            replicationAction.cancel(replicaUnavailable());
        }
    }

    private Exception replicaUnavailable() {
        if (closed) {
            return primaryClosed();
        }
        return new IndexShardClosedException(
            shardId,
            "Replica unavailable - replica could have left ReplicationGroup or IndexShard might have closed"
        );
    }

    private Exception primaryClosed() {
        return new PrimaryClosedException(shardId);
    }

    public void removeReplicationAction(String allocationId, RetryableAction<?> action) {
        Set<RetryableAction<?>> ongoingActionsOnNode = onGoingReplicationActions.get(allocationId);
        if (ongoingActionsOnNode != null) {
            ongoingActionsOnNode.remove(action);
        }
    }

    @Override
    public void accept(ReplicationGroup replicationGroup) {
        if (isNewerVersion(replicationGroup)) {
            synchronized (this) {
                if (isNewerVersion(replicationGroup)) {
                    acceptNewTrackedAllocationIds(replicationGroup.getTrackedAllocationIds());
                    replicationGroupVersion = replicationGroup.getVersion();
                }
            }
        }
    }

    private boolean isNewerVersion(ReplicationGroup replicationGroup) {
        // Relative comparison to mitigate long overflow
        return replicationGroup.getVersion() - replicationGroupVersion > 0;
    }

    // Visible for testing
    synchronized void acceptNewTrackedAllocationIds(Set<String> trackedAllocationIds) {
        for (String targetAllocationId : trackedAllocationIds) {
            onGoingReplicationActions.computeIfAbsent(targetAllocationId, k -> ConcurrentCollections.newConcurrentSet());
        }
        ArrayList<RetryableAction<?>> toCancel = new ArrayList<>();
        for (String allocationId : onGoingReplicationActions.keySet()) {
            if (trackedAllocationIds.contains(allocationId) == false) {
                toCancel.addAll(onGoingReplicationActions.remove(allocationId));
            }
        }

        cancelActions(toCancel, () -> new IndexShardClosedException(shardId, "Replica left ReplicationGroup"));
    }

    @Override
    public synchronized void close() {
        // Set before the map is cleared, so an addPendingAction that finds its entry gone also sees the close.
        closed = true;
        final List<RetryableAction<?>> toCancel = onGoingReplicationActions.values().stream().flatMap(Collection::stream).toList();
        onGoingReplicationActions.clear();

        cancelActions(toCancel, this::primaryClosed);
    }

    private void cancelActions(List<RetryableAction<?>> toCancel, Supplier<Exception> cancellation) {
        if (toCancel.isEmpty() == false) {
            threadPool.executor(ThreadPool.Names.GENERIC).execute(() -> toCancel.forEach(action -> action.cancel(cancellation.get())));
        }
    }

    /**
     * The failure of a replica request that was cancelled because its primary closed. It only ever travels from the cancellation to the
     * listener of the replication operation on the primary, which turns it into a retryable failure. It is deliberately not an
     * {@code ElasticsearchException}, so it needs no entry in the exception registry and can never be mistaken for a failure that came
     * back from a replica.
     */
    static final class PrimaryClosedException extends Exception {
        PrimaryClosedException(ShardId shardId) {
            super("Primary closed [" + shardId + "]");
        }
    }
}
