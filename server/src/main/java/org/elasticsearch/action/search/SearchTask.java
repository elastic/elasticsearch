/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;

import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Task storing information about a currently running {@link SearchRequest}.
 */
public class SearchTask extends CancellableTask {
    // generating description in a lazy way since source can be quite big
    private final Supplier<String> descriptionSupplier;
    private SearchProgressListener progressListener = SearchProgressListener.NOOP;
    private Supplier<SearchResponseMerger> searchResponseMergerSupplier;  // used for CCS minimize_roundtrips=true
    private volatile Supplier<DirectoryMetrics> directoryMetricsSoFar = () -> DirectoryMetrics.EMPTY;
    private volatile Consumer<SearchLoadMetrics> failedShardLoad = load -> {};
    private volatile CoordinatorQueryLoad coordinatorLoad;
    private volatile boolean chargeQueryRequestsWhileSent;
    private volatile Map<String, Object> metricAttributes;
    private volatile long metricNowInMillis;

    public SearchTask(
        long id,
        String type,
        String action,
        Supplier<String> descriptionSupplier,
        TaskId parentTaskId,
        Map<String, String> headers
    ) {
        super(id, type, action, null, parentTaskId, headers);
        this.descriptionSupplier = descriptionSupplier;
    }

    @Override
    public final String getDescription() {
        return descriptionSupplier.get();
    }

    /**
     * Attach a {@link SearchProgressListener} to this task.
     */
    public final void setProgressListener(SearchProgressListener progressListener) {
        this.progressListener = progressListener;
    }

    /**
     * Return the {@link SearchProgressListener} attached to this task.
     */
    public final SearchProgressListener getProgressListener() {
        return progressListener;
    }

    /**
     * @return the Supplier of {@link SearchResponseMerger} attached to this task. Will be null
     * for local-only search and cross-cluster searches with minimize_roundtrips=false.
     */
    public Supplier<SearchResponseMerger> getSearchResponseMergerSupplier() {
        return searchResponseMergerSupplier;
    }

    /**
     * @param supplier Attach a Supplier of {@link SearchResponseMerger} to this task.
     *                 For use with CCS minimize_roundtrips=true
     */
    public void setSearchResponseMergerSupplier(Supplier<SearchResponseMerger> supplier) {
        this.searchResponseMergerSupplier = supplier;
    }

    /**
     * The metrics the shards reported so far, for a search that fails without a response.
     */
    public final DirectoryMetrics directoryMetricsSoFar() {
        return directoryMetricsSoFar.get();
    }

    final void setDirectoryMetricsSoFar(Supplier<DirectoryMetrics> directoryMetricsSoFar) {
        this.directoryMetricsSoFar = directoryMetricsSoFar;
    }

    /**
     * Adds the load of shards that failed, which their failures cannot carry.
     */
    public final void addFailedShardLoad(SearchLoadMetrics load) {
        if (load.equals(SearchLoadMetrics.EMPTY) == false) {
            failedShardLoad.accept(load);
        }
    }

    /** The attributes of the metrics of this search, or {@code null} if they are not recorded. */
    @Nullable
    final Map<String, Object> metricAttributes() {
        return metricAttributes;
    }

    /** The time the time range of this search is relative to. */
    final long metricNowInMillis() {
        return metricNowInMillis;
    }

    final void setMetricAttributes(Map<String, Object> metricAttributes, long nowInMillis) {
        this.metricNowInMillis = nowInMillis;
        this.metricAttributes = metricAttributes;
    }

    /**
     * Where the coordination work of this search is charged, or {@code null} before its shards are known.
     */
    @Nullable
    final CoordinatorQueryLoad coordinatorLoad() {
        return coordinatorLoad;
    }

    /**
     * Charges the task running on this thread to the indices of this search, if its coordination work is charged.
     */
    final void attributeCoordinatorLoad() {
        CoordinatorQueryLoad load = coordinatorLoad;
        if (load != null) {
            load.attribute();
        }
    }

    /**
     * Charges what the search ran and waited, once it is over.
     */
    final void completeCoordinatorLoad() {
        CoordinatorQueryLoad load = coordinatorLoad;
        if (load != null) {
            long now = System.nanoTime();
            if (TaskLoadAttribution.target() == load) {
                // the task goes on with the next search of an _msearch, which attributes it on its own
                TaskLoadAttribution.retarget(null, now);
            }
            load.complete(now);
        }
    }

    /**
     * Sets where the coordination work of this search is charged, once: a search that pre-filters its shards starts its phases twice.
     *
     * @return where the coordination work of this search is charged
     */
    final synchronized CoordinatorQueryLoad coordinatorLoadIfUnset(Supplier<CoordinatorQueryLoad> load) {
        if (coordinatorLoad == null) {
            coordinatorLoad = load.get();
        }
        return coordinatorLoad;
    }

    final void setFailedShardLoad(Consumer<SearchLoadMetrics> failedShardLoad) {
        this.failedShardLoad = failedShardLoad;
    }

    /**
     * Whether the requests that carry the query of this search to other nodes are charged to the request breaker while they are sent,
     * see {@link SearchTransportService#queryRequestOptions}.
     */
    final boolean chargeQueryRequestsWhileSent() {
        return chargeQueryRequestsWhileSent;
    }

    final void setChargeQueryRequestsWhileSent() {
        this.chargeQueryRequestsWhileSent = true;
    }

    /**
     * Whether the caller cancelled the search, rather than the search itself after a shard failure when partial results are not
     * allowed.
     */
    public boolean isCancelledByCaller() {
        String reason = getReasonCancelled();
        return isCancelled()
            && (reason == null || reason.contains(AbstractSearchAsyncAction.INTERNAL_PARTIAL_RESULTS_CANCEL_REASON) == false);
    }

    /**
     * Is this async search?
     */
    public boolean isAsync() {
        return false;
    }
}
