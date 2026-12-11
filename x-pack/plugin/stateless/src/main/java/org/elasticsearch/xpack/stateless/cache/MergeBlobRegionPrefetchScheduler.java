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

import java.util.function.Consumer;

/// Bounds how many merge blob regions are prefetched at any one time across all shards of a search node.
///
/// Regions are held back before they are allocated in the cache,
/// so this also bounds how many merge blob regions are reserved in the cache at a time.
///
/// Primarily used for not starving commit prefetching by prefetching too many merge blob regions.
public class MergeBlobRegionPrefetchScheduler implements StatelessSharedBlobCacheService.RegionFetchScheduler {

    private final InstrumentedThrottledTaskRunner<ActionListener<Releasable>> runner;

    // todo(merge-blobs): introduce setting to cap the number of max running tasks to a ratio of maxRunningTasks
    public MergeBlobRegionPrefetchScheduler(ThreadPool threadPool, MeterRegistry meterRegistry) {
        this(SearchCommitPrefetcher.PrefetchExecutor.maxRunningTasks(threadPool), threadPool, meterRegistry);
    }

    MergeBlobRegionPrefetchScheduler(int maxConcurrentRegions, ThreadPool threadPool, MeterRegistry meterRegistry) {
        this.runner = new InstrumentedThrottledTaskRunner<>(
            "merge_blob_region_prefetch",
            maxConcurrentRegions,
            threadPool.generic(), // region fetch may evict, which takes a lock
            meterRegistry,
            threadPool::relativeTimeInNanos
        );
    }

    @Override
    public void schedule(long regionBlobOffset, Consumer<ActionListener<Boolean>> regionFetch, ActionListener<Boolean> listener) {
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
                return "merge blob region fetch at offset [" + regionBlobOffset + "]";
            }
        });
    }
}
