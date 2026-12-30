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
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.utils.Intervals;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Measures how long late documents take to become searchable, so that the missing data warning can recommend a close
 * {@code query_delay}. For 30 minutes it reads the event count of each young {@code frequency} chunk at the realtime runs where the
 * chunk age crosses a step, and keeps the largest age at which a read first saw a count rise.
 * <p>
 * The state is in memory only. All methods except {@link #stop()} run on the datafeed job thread.
 */
public final class QueryDelayMeasurement {

    private static final Logger logger = LogManager.getLogger(QueryDelayMeasurement.class);

    static final long DURATION_MS = TimeValue.timeValueMinutes(30).millis();
    static final long REMEASURE_INTERVAL_MS = TimeValue.timeValueHours(2).millis();
    // Realtime runs start this long after a chunk boundary (DatafeedJob.NEXT_TASK_DELAY_MS). Without it a 1m read snaps to 2m.
    static final long RUN_OFFSET_MS = 100;
    private static final long[] READ_AGES_MINUTES = { 1, 2, 3, 5, 10, 15, 20, 30 };

    /**
     * The outcome of one measurement.
     * @param riseAgeMs the largest chunk age at which a read first saw a rise, empty if no read saw a rise
     * @param reachedYoungRangeEnd {@code true} if that rise was seen by the last read of the young range, so the delay can be longer
     */
    public record Result(OptionalLong riseAgeMs, boolean reachedYoungRangeEnd) {}

    // The base and read schedule of one chunk. A null highest count means that a baseline read must set the base first.
    private static final class ChunkReads {
        @Nullable
        Long highestCount;
        long nextReadAgeMs;

        ChunkReads(@Nullable Long highestCount) {
            this.highestCount = highestCount;
            this.nextReadAgeMs = TimeValue.timeValueMinutes(READ_AGES_MINUTES[0]).millis();
        }
    }

    private final long frequencyMs;
    private final BucketEventCounter chunkCounter;
    // Shared by all datafeeds on the node, so a lag of a shared pipeline does not start a measurement in all of them at once.
    private final Semaphore nodePermits;
    private final AtomicBoolean holdsPermit = new AtomicBoolean();
    private volatile boolean stopped;

    // Chunk start in epoch milliseconds to its reads, in time order.
    private final Map<Long, ChunkReads> chunks = new TreeMap<>();
    private long lastSearchedEndMs;
    private boolean running;
    private long startedMs;
    private long youngRangeMs;
    private long riseAgeMs = -1;
    private boolean measuredBefore;
    private long strictBoundAtLastStartMs;

    public QueryDelayMeasurement(long frequencyMs, BucketEventCounter chunkCounter, Semaphore nodePermits) {
        assert frequencyMs > 0 : "frequency must be positive, got " + frequencyMs;
        this.frequencyMs = frequencyMs;
        this.chunkCounter = Objects.requireNonNull(chunkCounter);
        this.nodePermits = Objects.requireNonNull(nodePermits);
    }

    public boolean isRunning() {
        return running;
    }

    /**
     * Starts a measurement if none ran before, or if the last one started at least 2 hours ago and the strict bound moved up a step
     * since then. Returns {@code false} without a start when the node already runs its maximum number of measurements.
     */
    public boolean startIfDue(long nowMs, long strictBoundMs, long youngRangeMs) {
        if (running || stopped) {
            return false;
        }
        if (measuredBefore && (nowMs - startedMs < REMEASURE_INTERVAL_MS || strictBoundMs <= strictBoundAtLastStartMs)) {
            return false;
        }
        if (nodePermits.tryAcquire() == false) {
            return false;
        }
        holdsPermit.set(true);
        // stop() can run between the check above and the permit: it then finds no permit to release.
        if (stopped) {
            releasePermit();
            return false;
        }
        running = true;
        measuredBefore = true;
        startedMs = nowMs;
        strictBoundAtLastStartMs = strictBoundMs;
        this.youngRangeMs = youngRangeMs;
        riseAgeMs = -1;
        chunks.clear();
        // A rise against the search count of a chunk searched before the start would only bound the delay from the search.
        for (long end = Intervals.alignToFloor(lastSearchedEndMs, frequencyMs); end >= frequencyMs; end -= frequencyMs) {
            if (ageMs(nowMs, end) >= youngRangeMs) {
                break;
            }
            chunks.put(end - frequencyMs, new ChunkReads(null));
        }
        return true;
    }

    /**
     * Records a search run over {@code [startMs, endMs)} that finished without an error.
     * @param count the documents the run counted, or {@code null} if not known. A run over more than one chunk gets baseline reads.
     */
    public void recordSearchRun(long startMs, long endMs, @Nullable Long count) {
        lastSearchedEndMs = Math.max(lastSearchedEndMs, endMs);
        if (running == false) {
            return;
        }
        long chunkStartMs = Intervals.alignToFloor(startMs, frequencyMs);
        boolean oneChunk = endMs - chunkStartMs == frequencyMs;
        for (; chunkStartMs < endMs; chunkStartMs += frequencyMs) {
            chunks.put(chunkStartMs, new ChunkReads(oneChunk ? count : null));
        }
    }

    /** Reads the chunks whose age crossed a step since their last read. An incomplete or failed read changes nothing. */
    public void readYoungChunks(long nowMs) {
        if (running == false) {
            return;
        }
        List<SearchInterval> due = new ArrayList<>();
        Iterator<Map.Entry<Long, ChunkReads>> it = chunks.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, ChunkReads> chunk = it.next();
            long ageMs = ageMs(nowMs, chunk.getKey() + frequencyMs);
            boolean needsBaseline = chunk.getValue().highestCount == null;
            if (needsBaseline && ageMs >= youngRangeMs) {
                // No step read is left after this age, so the baseline would not be used.
                it.remove();
            } else if (needsBaseline || ageMs >= chunk.getValue().nextReadAgeMs) {
                due.add(new SearchInterval(chunk.getKey(), chunk.getKey() + frequencyMs));
            }
        }
        if (due.isEmpty()) {
            return;
        }
        BucketEventCounter.BucketEventCounts read;
        try {
            read = chunkCounter.countBucketEvents(due);
        } catch (Exception e) {
            logger.debug("Delayed data check skipped a young chunk read that failed", e);
            return;
        }
        if (read.complete() == false) {
            return;
        }
        for (SearchInterval range : due) {
            updateChunk(range, read.counts().getOrDefault(range.startMs(), 0L), ageMs(nowMs, range.endMs()));
        }
    }

    private void updateChunk(SearchInterval range, long count, long ageMs) {
        ChunkReads chunk = chunks.get(range.startMs());
        if (chunk.highestCount != null && count > chunk.highestCount && ageMs > riseAgeMs) {
            riseAgeMs = ageMs;
        }
        // A lower read can come from documents that were deleted. It is not a base for a later rise.
        chunk.highestCount = chunk.highestCount == null ? count : Math.max(chunk.highestCount, count);
        OptionalLong next = nextReadAgeMs(ageMs);
        if (next.isPresent()) {
            chunk.nextReadAgeMs = next.getAsLong();
        } else {
            chunks.remove(range.startMs());
        }
    }

    /** Ends the measurement 30 minutes after its start and returns its result. */
    public Optional<Result> finishIfDone(long nowMs) {
        if (running == false || nowMs - startedMs < DURATION_MS) {
            return Optional.empty();
        }
        running = false;
        chunks.clear();
        releasePermit();
        boolean reachedEnd = riseAgeMs >= 0 && nextReadAgeMs(riseAgeMs).isEmpty();
        return Optional.of(new Result(riseAgeMs < 0 ? OptionalLong.empty() : OptionalLong.of(riseAgeMs), reachedEnd));
    }

    /** Releases the node permit and prevents new measurements. Safe to call from any thread, more than once. */
    public void stop() {
        stopped = true;
        releasePermit();
    }

    private void releasePermit() {
        if (holdsPermit.compareAndSet(true, false)) {
            nodePermits.release();
        }
    }

    private OptionalLong nextReadAgeMs(long ageMs) {
        for (long minutes : READ_AGES_MINUTES) {
            long readAgeMs = TimeValue.timeValueMinutes(minutes).millis();
            if (readAgeMs > youngRangeMs) {
                break;
            }
            if (readAgeMs > ageMs) {
                return OptionalLong.of(readAgeMs);
            }
        }
        return OptionalLong.empty();
    }

    private static long ageMs(long nowMs, long chunkEndMs) {
        return nowMs - RUN_OFFSET_MS - chunkEndMs;
    }
}
