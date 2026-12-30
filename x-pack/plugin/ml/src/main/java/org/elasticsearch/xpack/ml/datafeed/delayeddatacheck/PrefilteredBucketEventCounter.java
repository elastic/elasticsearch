/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataCheckSchedule.ReadRange;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Counts events per bucket with an expensive replay of the datafeed query, and uses a cheap raw count of the source documents to
 * replay only the buckets whose raw count changed since the last read. A document that the datafeed missed raises the raw count of
 * its bucket, so a bucket with an unchanged raw count keeps the count of its last replay.
 * <p>
 * A count-neutral change, such as a delete and a late insert in the same bucket, leaves the raw count unchanged. One full replay per
 * window closes that gap. A raw count that is partial, unavailable or failed replays the whole range. When the last full replay took
 * less than twice the raw count, the raw count does not pay off and every read is a full replay. The raw count stands in for the
 * fixed cost of one query here: with Lucene pushdown it costs about that much at any cardinality.
 * <p>
 * The state is in memory only. Only the datafeed job thread reads it.
 */
public class PrefilteredBucketEventCounter implements BucketEventCounter {

    private static final Logger logger = LogManager.getLogger(PrefilteredBucketEventCounter.class);

    /** A datafeed source that also counts its raw documents and reads several ranges at once. */
    public interface Source extends BucketEventCounter {

        /** Returns the raw source document count per bucket for {@code [start, end)}, or {@code null} if it cannot be counted. */
        @Nullable
        BucketEventCounts countRawSourceEvents(long start, long end);

        /** Returns the event counts per bucket of the datafeed query for the given ranges, in one read. */
        BucketEventCounts countBucketEvents(List<ReadRange> ranges);
    }

    private final Source source;
    private final long bucketSpan;
    private final long window;
    private final String jobId;
    private final LongSupplier currentTimeMillis;
    // Per bucket start: the last raw count and the last replay count, both 0 for an empty bucket. A missing key is unknown.
    private final Map<Long, Long> rawCounts = new HashMap<>();
    private final Map<Long, Long> replayCounts = new HashMap<>();
    private long lastFullReplayMs = -1;
    private long lastFullReplayTookMs = -1;
    private long lastRawTookMs = -1;

    public PrefilteredBucketEventCounter(Source source, long bucketSpan, long window, String jobId, LongSupplier currentTimeMillis) {
        assert bucketSpan > 0 : "bucketSpan must be positive";
        this.source = Objects.requireNonNull(source);
        this.bucketSpan = bucketSpan;
        this.window = window;
        this.jobId = Objects.requireNonNull(jobId);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis);
    }

    @Override
    public BucketEventCounts countBucketEvents(long start, long end) {
        long nowMs = currentTimeMillis.getAsLong();
        rawCounts.keySet().removeIf(bucketStartMs -> bucketStartMs < start);
        replayCounts.keySet().removeIf(bucketStartMs -> bucketStartMs < start);

        BucketEventCounts raw = skipRawCount() ? null : countRaw(start, end);
        boolean backstopDue = lastFullReplayMs < 0 || nowMs - lastFullReplayMs >= window;
        if (raw == null || raw.complete() == false || backstopDue) {
            return replayAll(start, end, raw, nowMs);
        }

        List<Long> changed = new ArrayList<>();
        for (long bucketStartMs = start; bucketStartMs < end; bucketStartMs += bucketSpan) {
            Long previousRaw = rawCounts.get(bucketStartMs);
            long rawCount = raw.counts().getOrDefault(bucketStartMs, 0L);
            if (previousRaw == null || previousRaw != rawCount || replayCounts.containsKey(bucketStartMs) == false) {
                changed.add(bucketStartMs);
            }
        }
        if (changed.isEmpty() == false) {
            BucketEventCounts replay = source.countBucketEvents(mergeAdjacent(changed));
            if (replay.complete() == false) {
                // Keep the old raw counts, so the next read replays these buckets again.
                Map<Long, Long> counts = knownCounts(start, end);
                counts.putAll(replay.counts());
                return new BucketEventCounts(counts, false);
            }
            for (long bucketStartMs : changed) {
                rawCounts.put(bucketStartMs, raw.counts().getOrDefault(bucketStartMs, 0L));
                replayCounts.put(bucketStartMs, replay.counts().getOrDefault(bucketStartMs, 0L));
            }
        }
        return new BucketEventCounts(knownCounts(start, end), true);
    }

    private boolean skipRawCount() {
        return lastFullReplayTookMs >= 0 && lastRawTookMs >= 0 && lastFullReplayTookMs < 2 * lastRawTookMs;
    }

    @Nullable
    private BucketEventCounts countRaw(long start, long end) {
        long startMs = currentTimeMillis.getAsLong();
        try {
            BucketEventCounts raw = source.countRawSourceEvents(start, end);
            if (raw != null) {
                lastRawTookMs = currentTimeMillis.getAsLong() - startMs;
            }
            return raw;
        } catch (Exception e) {
            logger.debug(() -> "[" + jobId + "] delayed data check raw count failed. Replaying the whole range.", e);
            return null;
        }
    }

    private BucketEventCounts replayAll(long start, long end, @Nullable BucketEventCounts raw, long nowMs) {
        long startMs = currentTimeMillis.getAsLong();
        BucketEventCounts replay = source.countBucketEvents(List.of(new ReadRange(start, end)));
        if (replay.complete()) {
            lastFullReplayMs = nowMs;
            lastFullReplayTookMs = currentTimeMillis.getAsLong() - startMs;
            boolean rawKnown = raw != null && raw.complete();
            for (long bucketStartMs = start; bucketStartMs < end; bucketStartMs += bucketSpan) {
                replayCounts.put(bucketStartMs, replay.counts().getOrDefault(bucketStartMs, 0L));
                if (rawKnown) {
                    rawCounts.put(bucketStartMs, raw.counts().getOrDefault(bucketStartMs, 0L));
                } else {
                    rawCounts.remove(bucketStartMs);
                }
            }
        }
        return replay;
    }

    /** The last replay count of each bucket in {@code [start, end)} with events. */
    private Map<Long, Long> knownCounts(long start, long end) {
        Map<Long, Long> counts = new HashMap<>();
        replayCounts.forEach((bucketStartMs, count) -> {
            if (bucketStartMs >= start && bucketStartMs < end && count > 0) {
                counts.put(bucketStartMs, count);
            }
        });
        return counts;
    }

    /** Merges the sorted bucket starts into ranges, one per run of adjacent buckets. */
    private List<ReadRange> mergeAdjacent(List<Long> bucketStarts) {
        List<ReadRange> ranges = new ArrayList<>();
        long rangeStart = bucketStarts.get(0);
        long rangeEnd = rangeStart + bucketSpan;
        for (long bucketStartMs : bucketStarts.subList(1, bucketStarts.size())) {
            if (bucketStartMs != rangeEnd) {
                ranges.add(new ReadRange(rangeStart, rangeEnd));
                rangeStart = bucketStartMs;
            }
            rangeEnd = bucketStartMs + bucketSpan;
        }
        ranges.add(new ReadRange(rangeStart, rangeEnd));
        return ranges;
    }
}
