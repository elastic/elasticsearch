/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.transport.RemoteClusterAware;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * The snapshot of a query: a point in time on the indices it reads, so every read of a shard sees the same version. Opened and
 * closed by {@link QuerySnapshots}.
 */
public final class QuerySnapshot {
    private final BytesReference pointInTimeId;
    private final Map<ShardId, SearchContextIdForNode> shards;
    private final Map<String, Exception> skippedClusters;
    private final Supplier<ThreadContext.StoredContext> owner;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * @param pointInTimeId the id of the point in time
     * @param shards          the reader of each shard it holds, and the cluster and node that hold it
     * @param skippedClusters the clusters it skipped because they were unavailable, with why
     * @param owner           the thread context of the user who runs the query, who renews and closes it
     */
    QuerySnapshot(
        BytesReference pointInTimeId,
        Map<ShardId, SearchContextIdForNode> shards,
        Map<String, Exception> skippedClusters,
        Supplier<ThreadContext.StoredContext> owner
    ) {
        this.pointInTimeId = pointInTimeId;
        this.shards = Map.copyOf(shards);
        this.skippedClusters = Map.copyOf(skippedClusters);
        this.owner = owner;
    }

    BytesReference pointInTimeId() {
        return pointInTimeId;
    }

    Map<ShardId, SearchContextIdForNode> shards() {
        return shards;
    }

    Supplier<ThreadContext.StoredContext> owner() {
        return owner;
    }

    /**
     * The clusters it skipped because they were unavailable, with why. The query skips them too, see
     * {@link org.elasticsearch.xpack.esql.session.EsqlSession}.
     */
    public Map<String, Exception> skippedClusters() {
        return skippedClusters;
    }

    /**
     * The readers it holds on {@code clusterAlias}, or {@code null} if it skipped that cluster.
     */
    @Nullable
    SnapshotReaders readers(String clusterAlias) {
        if (skippedClusters.containsKey(clusterAlias)) {
            return null;
        }
        Map<ShardId, SearchContextIdForNode> readers = new HashMap<>();
        for (Map.Entry<ShardId, SearchContextIdForNode> entry : shards.entrySet()) {
            String alias = entry.getValue().getClusterAlias();
            if (Objects.equals(alias == null ? RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY : alias, clusterAlias)) {
                readers.put(entry.getKey(), entry.getValue());
            }
        }
        return new SnapshotReaders(readers);
    }

    /**
     * Whether the caller is the first to close it. It's no longer renewed once closed.
     */
    boolean markClosed() {
        return closed.compareAndSet(false, true);
    }

    boolean isClosed() {
        return closed.get();
    }
}
