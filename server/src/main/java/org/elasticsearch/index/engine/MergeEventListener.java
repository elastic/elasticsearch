/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.elasticsearch.index.merge.OnGoingMerge;

/// Receives the lifecycle events of the merges that are run by the [ThreadPoolMergeExecutorService].
///
/// The callbacks are invoked synchronously, on any thread that triggers the event, which may hold locks. Implementations must be fast and
/// non-blocking, must not call back into the engine, the merge scheduler or the merge executor, and must hand off any work that may block.
///
/// Every merge that is reported as aborted was previously reported as queued.
public interface MergeEventListener {

    /**
     *
     * @param merge
     * @param estimateMergeMemoryBytes estimate of the memory needed to perform a merge
     */
    void onMergeQueued(OnGoingMerge merge, long estimateMergeMemoryBytes);

    void onMergeStarted(OnGoingMerge merge);

    void onMergeCompleted(OnGoingMerge merge);

    void onMergeAborted(OnGoingMerge merge);
}
