/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

/// The kind of one cache warming job, for example the warming that runs while a search shard recovers ([#SEARCH]) or while an
/// indexing shard recovers ([#INDEXING]).
///
/// The kind decides how the tasks of a job are ordered against other warming tasks (see [Priority]) and whether the job skips the file
/// locations that lie in region 0 of a blob (see [#skipsWarmingForRegion0Locations]).
///
/// It is a class of its own, and not nested in [SharedBlobCacheWarmingService], so that the classes that only need to name a kind do
/// not depend on the service.
public enum WarmingType {
    INDEXING_EARLY(true, Priority.HIGH),
    INDEXING(true, Priority.HIGH),
    INDEXING_MERGE(false, Priority.LOW),
    // search shard recovery doesn't guarantee that all of region 0 has been cached, because header reads served from
    // index shards are served at page rather than region granularity.
    SEARCH(false, Priority.NORMAL),
    HOLLOWING(true, Priority.NORMAL),
    UNHOLLOWING(true, Priority.NORMAL),
    INDEXING_BCC_HEADER_PREWARM(false, Priority.HIGH);

    final boolean skipsWarmingForRegion0Locations;

    /// Priority of a warming task where a task with higher priority is warmed before a task with lower priority
    /// (see [SharedBlobCacheWarmingService.AbstractWarmingTask#compareTo] and
    /// [org.elasticsearch.common.util.concurrent.PrioritizedThrottledAsyncTaskRunner]).
    /// All types have NORMAL priority except [WarmingType#INDEXING_BCC_HEADER_PREWARM], [WarmingType#INDEXING_EARLY], and
    /// [WarmingType#INDEXING] that have HIGH priority, and [WarmingType#INDEXING_MERGE] that has LOW priority.
    /// [WarmingType#INDEXING_BCC_HEADER_PREWARM] and [WarmingType#INDEXING] are HIGH because both are on the hot path of a relocation:
    /// region-0 warming precedes the BCC header reads, and [WarmingType#INDEXING] warms metadata that may reside outside region 0 but
    /// is still needed to open the engine. [WarmingType#INDEXING_EARLY] is HIGH as well: it is not on the hot path itself, but it warms
    /// the same files ahead of the handoff, so if little has changed on the source it can reduce the handoff time.
    enum Priority {
        LOW(0),
        NORMAL(1),
        HIGH(2);

        private final int value;

        Priority(int value) {
            this.value = value;
        }

        /// returns true if task with priority `this` is to be warmed before a task of priority `that`
        /// e.g., `HIGH.isHigherThan(LOW)` returns true and `NORMAL.isHigherThan(NORMAL)` returns false
        boolean isHigherThan(Priority that) {
            return value > that.value;
        }
    }

    final Priority priority;

    WarmingType(boolean skipsWarmingForRegion0Locations, Priority priority) {
        this.skipsWarmingForRegion0Locations = skipsWarmingForRegion0Locations;
        this.priority = priority;
    }
}
