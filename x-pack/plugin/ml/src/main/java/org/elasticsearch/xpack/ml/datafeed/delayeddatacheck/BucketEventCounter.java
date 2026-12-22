/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;

import java.util.List;
import java.util.Map;

/** Counts the events that a datafeed source has now, per bucket. */
@FunctionalInterface
public interface BucketEventCounter {

    /**
     * The event counts per bucket of one read.
     * @param counts the event count per bucket, keyed by bucket start time in epoch milliseconds
     * @param complete {@code false} if some shards or remote clusters did not contribute, so the counts can be too low
     */
    record BucketEventCounts(Map<Long, Long> counts, boolean complete) {}

    /** Returns the current event counts per bucket for {@code [start, end)}. */
    BucketEventCounts countBucketEvents(long start, long end);

    /**
     * Returns the current event counts per bucket for the given ranges, sorted by start. Buckets outside the ranges can be in the
     * result. This default reads the smallest range that holds them all.
     */
    default BucketEventCounts countBucketEvents(List<SearchInterval> ranges) {
        assert ranges.isEmpty() == false : "no ranges to count";
        return countBucketEvents(ranges.getFirst().startMs(), ranges.getLast().endMs());
    }

    /** Returns the current event count per bucket, keyed by bucket start time in epoch milliseconds, for {@code [start, end)}. */
    default Map<Long, Long> currentBucketEventCounts(long start, long end) {
        return countBucketEvents(start, end).counts();
    }
}
