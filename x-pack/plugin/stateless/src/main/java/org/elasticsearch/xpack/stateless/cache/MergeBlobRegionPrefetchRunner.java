/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.InstrumentedThrottledTaskRunner;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.concurrent.Executor;
import java.util.function.Consumer;

/// Bounds how many merge blob regions are prefetched at any one time across all shards of a search node.
///
/// Each region is queued here and only starts once a slot is free. It then runs on the prefetch executor, where one prewarm thread
/// allocates the region in the cache (which may evict, taking the cache lock) and fetches it. The slot is held until the region is
/// fetched, so this also bounds how many merge blob regions are reserved in the cache at a time.
///
/// When a slot frees, the next region joins the back of the prefetch executor's queue, so a commit prefetch already waiting there gets
/// the next free prefetch slot ahead of it.
public class MergeBlobRegionPrefetchRunner {

    private final InstrumentedThrottledTaskRunner<ActionListener<Releasable>> runner;

    public MergeBlobRegionPrefetchRunner(
        Executor prefetchExecutor,
        int prefetchExecutorMaxRunningTasks,
        ThreadPool threadPool,
        MeterRegistry meterRegistry
    ) {
        this.runner = new InstrumentedThrottledTaskRunner<>(
            "merge_blob_region_prefetch",
            // todo(merge-blobs): introduce setting to cap the number of max running tasks to a ratio of prefetchExecutorMaxRunningTasks
            prefetchExecutorMaxRunningTasks,
            prefetchExecutor,
            meterRegistry,
            threadPool::relativeTimeInNanos
        );
    }

    /// Runs `regionFetch` on the prefetch executor once a slot is free. The slot is held until the listener given to `regionFetch` is
    /// completed, not until `regionFetch` returns, since the fetch can be deferred (e.g. waiting for fill memory budget).
    ///
    /// @param regionFetch allocates the region in the cache and fetches it, completing the listener it is given once the region is fetched
    /// @param listener completed once the region is fetched, or failed if `regionFetch` could not be run
    public void enqueue(Consumer<ActionListener<Void>> regionFetch, ActionListener<Void> listener) {
        // todo(future-merge-blobs): check metrics whether first merge blob to queue starves the next one, might need a fairness scheme
        runner.enqueueTask(new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                ActionListener.run(ActionListener.releaseAfter(listener, releasable), regionFetch::accept);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }

            @Override
            public String toString() {
                return "merge blob region prefetch";
            }
        });
    }
}
