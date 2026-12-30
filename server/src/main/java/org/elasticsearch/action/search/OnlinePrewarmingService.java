/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.index.shard.IndexShard;

import java.util.Objects;

/**
 * Interface for prewarming the segments of a shard, tailored for consumption at
 * higher volumes than alternative warming strategies (i.e. offline / recovery warming)
 * that are more speculative.
 */
public interface OnlinePrewarmingService {
    OnlinePrewarmingService NOOP = indexShard -> {};

    /**
     * Prewarms resources (typically segments) for the given index shard.
     *
     * @param indexShard the index shard for which resources should be prewarmed
     */
    void prewarm(IndexShard indexShard);

    /**
     * Triggers best-effort online prewarming for a non-shard node resource (such as an external
     * dataset metadata cache) outside shard recovery and segment warming.
     * <p>
     * The default implementation validates arguments and invokes {@code trigger.run()} inline on
     * the calling thread so existing implementations (including {@link #NOOP}) stay compatible
     * without changes. Any unchecked exception thrown by {@code trigger} propagates directly to
     * the caller; implementations that offload or swallow failures may override this method.
     *
     * @param resourceType logical resource category (for example {@code "esql_dataset"})
     * @param resourceId identifier of the resource being prewarmed
     * @param trigger callback that schedules or executes prewarming
     */
    default void prewarmResource(String resourceType, String resourceId, Runnable trigger) {
        Objects.requireNonNull(resourceType, "resourceType must not be null");
        Objects.requireNonNull(resourceId, "resourceId must not be null");
        Objects.requireNonNull(trigger, "trigger must not be null");
        trigger.run();
    }
}
