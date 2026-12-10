/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardClosedException;
import org.elasticsearch.index.shard.IndexingOperationListener;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Lets a reader wait for the next write of a stream. The stream index is not refreshed while a stream runs, so a reader cannot see new
 * pages by itself. Nothing publishes the refreshes of a shard, so this watches the writes instead.
 * <p>
 * It must be added to the stream index as both an {@link IndexingOperationListener} and an {@link IndexEventListener}. The stream id is
 * the routing of every document of the stream, so a write is matched to its waiters by routing. A write does not tell which page it
 * stored, so any write of a stream wakes all waiters of that stream.
 */
public final class StreamWriteNotifier implements IndexingOperationListener, IndexEventListener {

    private final ThreadPool threadPool;
    private final Executor executor;
    // lists are only changed inside compute, and are owned by the caller once removed from the map
    private final Map<String, List<Waiter>> waiters = new ConcurrentHashMap<>();
    private final AtomicInteger waiterCount = new AtomicInteger();

    public StreamWriteNotifier(ThreadPool threadPool) {
        this.threadPool = threadPool;
        // listeners are completed here, so that the indexing thread, which runs the hooks, never runs a reader
        this.executor = threadPool.generic();
    }

    /**
     * A wait registered by {@link #awaitWrite}. {@link #cancel()} removes it without completing its listener.
     */
    public interface Registration {
        void cancel();
    }

    /**
     * Completes {@code listener} with {@code true} when a document of the stream is written, or with {@code false} when {@code timeout}
     * elapses first. It fails if the shard closes. A write that happened before this call is not reported.
     *
     * @param shardClosed whether the shard has closed, checked after the waiter is registered: a close before the check fails the
     *                    waiter here, a close after it sweeps the waiter in {@link #afterIndexShardClosed}, which runs once the
     *                    shard state is closed
     * @return the registered wait, for a reader that stops needing the write to cancel
     */
    public Registration awaitWrite(
        ShardId shardId,
        String streamId,
        TimeValue timeout,
        BooleanSupplier shardClosed,
        ActionListener<Boolean> listener
    ) {
        Waiter waiter = new Waiter(
            shardId,
            streamId,
            ContextPreservingActionListener.wrapPreservingContext(listener, threadPool.getThreadContext())
        );
        waiters.compute(streamId, (id, list) -> {
            List<Waiter> updated = list == null ? new ArrayList<>() : list;
            updated.add(waiter);
            waiterCount.incrementAndGet();
            return updated;
        });
        if (shardClosed.getAsBoolean()) {
            waiter.complete(false, new IndexShardClosedException(shardId));
            return waiter;
        }
        // scheduled after the registration, so that a timeout always finds the waiter to remove
        try {
            waiter.setTimeout(threadPool.schedule(() -> waiter.complete(false, null), timeout, executor));
        } catch (RuntimeException e) {
            // the timeout cannot be scheduled, for example on shutdown: do not leave the waiter registered
            waiter.complete(false, e);
        }
        return waiter;
    }

    @Override
    public void postIndex(ShardId shardId, Engine.Index index, Engine.IndexResult result) {
        if (result.getResultType() == Engine.Result.Type.SUCCESS) {
            streamWritten(index.routing());
        }
    }

    // the columnar writer indexes through batches, which would otherwise be materialized into one operation per page
    @Override
    public IndexOperationBatch preIndexBatch(ShardId shardId, IndexOperationBatch batch) {
        return batch;
    }

    @Override
    public void postIndexBatch(ShardId shardId, IndexOperationBatch batch, List<Engine.IndexResult> results) {
        for (int i = 0; i < results.size(); i++) {
            if (results.get(i).getResultType() == Engine.Result.Type.SUCCESS) {
                streamWritten(batch.routingString(i));
            }
        }
    }

    @Override
    public void beforeIndexShardClosed(ShardId shardId, @Nullable IndexShard indexShard, Settings indexSettings) {
        failWaitersOf(shardId);
    }

    /**
     * Swept again because a reader can register its waiter after the sweep of {@link #beforeIndexShardClosed}. This event runs once
     * the shard state is closed, so a waiter that both sweeps miss sees the closed state in {@code awaitWrite} and fails there.
     */
    @Override
    public void afterIndexShardClosed(ShardId shardId, @Nullable IndexShard indexShard, Settings indexSettings) {
        failWaitersOf(shardId);
    }

    private void failWaitersOf(ShardId shardId) {
        List<Waiter> closing = new ArrayList<>();
        for (String streamId : waiters.keySet()) {
            waiters.computeIfPresent(streamId, (id, list) -> {
                list.removeIf(waiter -> waiter.shardId.equals(shardId) && closing.add(waiter));
                return list.isEmpty() ? null : list;
            });
        }
        for (Waiter waiter : closing) {
            executor.execute(() -> waiter.complete(false, new IndexShardClosedException(shardId)));
        }
    }

    int waiterCount() {
        return waiterCount.get();
    }

    /**
     * Wakes the waiters of a stream. The hooks call it for each document written, and nearly always nobody waits.
     */
    public void streamWritten(@Nullable String streamId) {
        if (streamId == null || waiters.isEmpty()) {
            return;
        }
        List<Waiter> woken = waiters.remove(streamId);
        if (woken != null) {
            for (Waiter waiter : woken) {
                executor.execute(() -> waiter.complete(true, null));
            }
        }
    }

    private void remove(Waiter waiter) {
        waiters.computeIfPresent(waiter.streamId, (id, list) -> {
            list.remove(waiter);
            return list.isEmpty() ? null : list;
        });
    }

    private final class Waiter implements Registration {
        private final ShardId shardId;
        private final String streamId;
        private final ActionListener<Boolean> listener;
        private boolean done;
        private Scheduler.Cancellable timeout;

        private Waiter(ShardId shardId, String streamId, ActionListener<Boolean> listener) {
            this.shardId = shardId;
            this.streamId = streamId;
            this.listener = listener;
        }

        synchronized void setTimeout(Scheduler.Cancellable timeout) {
            if (done) {
                // woken before the timeout was scheduled
                timeout.cancel();
            } else {
                this.timeout = timeout;
            }
        }

        /**
         * Completes the waiter once; later calls, such as a timeout racing a write, do nothing.
         */
        void complete(boolean written, @Nullable Exception failure) {
            if (finish() == false) {
                return;
            }
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse(written);
            }
        }

        @Override
        public void cancel() {
            finish();
        }

        private boolean finish() {
            synchronized (this) {
                if (done) {
                    return false;
                }
                done = true;
                if (timeout != null) {
                    timeout.cancel();
                }
            }
            remove(this);
            waiterCount.decrementAndGet();
            return true;
        }
    }
}
