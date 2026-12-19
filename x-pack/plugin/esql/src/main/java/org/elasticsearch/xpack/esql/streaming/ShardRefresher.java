/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.SingleResultDeduplicator;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Refreshes a shard of the stream index on behalf of readers, a node local call that needs no transport action and no privilege check.
 * Readers that ask while a refresh runs share the next one, so many readers of one shard cost one refresh at a time rather than one
 * each. A refresh that is shared is still never older than the request of a reader.
 * <p>
 * It must be added to the stream index as an {@link IndexEventListener}, to forget the shards that close.
 */
public final class ShardRefresher implements IndexEventListener {

    private final ThreadPool threadPool;
    private final CheckedConsumer<ShardId, Exception> refresh;
    private final Map<ShardId, SingleResultDeduplicator<Void>> deduplicators = new ConcurrentHashMap<>();

    /**
     * @param refresh refreshes the shard with the given id. It looks the shard up on every call, so that a refresh never runs on a shard
     *                instance that has closed.
     */
    public ShardRefresher(ThreadPool threadPool, CheckedConsumer<ShardId, Exception> refresh) {
        this.threadPool = threadPool;
        this.refresh = refresh;
    }

    /**
     * Completes {@code listener} after a refresh that started after this call, run on the {@link ThreadPool.Names#REFRESH} thread pool.
     */
    public void refresh(ShardId shardId, ActionListener<Void> listener) {
        deduplicators.computeIfAbsent(shardId, id -> new SingleResultDeduplicator<>(threadPool.getThreadContext(), l -> {
            threadPool.executor(ThreadPool.Names.REFRESH).execute(ActionRunnable.run(l, () -> refresh.accept(id)));
        })).execute(listener);
    }

    @Override
    public void afterIndexShardClosed(ShardId shardId, @Nullable IndexShard indexShard, Settings indexSettings) {
        deduplicators.remove(shardId);
    }
}
