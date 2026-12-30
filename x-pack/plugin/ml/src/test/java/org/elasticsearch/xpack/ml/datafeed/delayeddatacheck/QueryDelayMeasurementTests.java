/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.QueryDelayMeasurement.Result;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.Semaphore;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class QueryDelayMeasurementTests extends ESTestCase {

    private static final long MINUTE_MS = TimeValue.timeValueMinutes(1).millis();
    private static final long HOUR_MS = TimeValue.timeValueHours(1).millis();
    private static final long FREQUENCY_MS = MINUTE_MS;
    private static final long YOUNG_RANGE_MS = 15 * MINUTE_MS;
    private static final long STRICT_BOUND_MS = 15 * MINUTE_MS;
    // A chunk boundary. Realtime runs start RUN_OFFSET_MS after a boundary.
    private static final long T0 = 1_000 * HOUR_MS;
    private static final long RUN_OFFSET_MS = QueryDelayMeasurement.RUN_OFFSET_MS;
    private static final long CHUNK = T0 - MINUTE_MS;

    private final FakeChunkCounter counter = new FakeChunkCounter();
    private final Semaphore permits = new Semaphore(2);

    public void testRiseAtYoungReadShouldGiveTheChunkAgeWithoutTheRunOffset() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);

        counter.counts.put(CHUNK, 12L);
        readAt(measurement, 1);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.of(MINUTE_MS), false)));
    }

    public void testReadsShouldHappenAtTheStepAgesUpToTheYoungRange() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.counts.put(CHUNK, 10L);

        for (long run = 1; run <= 20; run++) {
            readAt(measurement, run);
        }

        assertThat(counter.readAgesOf(CHUNK), contains(1L, 2L, 3L, 5L, 10L, 15L));
    }

    public void testRiseShouldUseTheAgeOfTheFirstReadThatSawIt() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.counts.put(CHUNK, 10L);
        readAt(measurement, 3);

        counter.counts.put(CHUNK, 11L);
        readAt(measurement, 4);
        readAt(measurement, 5);
        readAt(measurement, 10);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.of(5 * MINUTE_MS), false)));
    }

    public void testChunkSearchedBeforeTheStartShouldGetABaselineRead() {
        // The search count of this chunk is not known here, so its first count is the base and not a rise.
        QueryDelayMeasurement measurement = startedMeasurement(T0);
        counter.counts.put(CHUNK, 7L);
        readAt(measurement, 1);

        counter.counts.put(CHUNK, 9L);
        readAt(measurement, 2);

        assertThat(counter.readAgesOf(CHUNK), contains(1L, 2L));
        assertThat(finish(measurement), equalTo(new Result(OptionalLong.of(2 * MINUTE_MS), false)));
    }

    public void testBaselineShouldOnlyCoverChunksInTheYoungRange() {
        startedMeasurement(T0).readYoungChunks(T0 + RUN_OFFSET_MS);

        List<SearchInterval> read = counter.reads.get(0);
        assertThat(read.size(), equalTo((int) (YOUNG_RANGE_MS / FREQUENCY_MS)));
        assertThat(read.get(0), equalTo(new SearchInterval(T0 - YOUNG_RANGE_MS, T0 - YOUNG_RANGE_MS + FREQUENCY_MS)));
    }

    public void testRunOverSeveralChunksShouldGetBaselineReads() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(T0 - 3 * MINUTE_MS, T0, 30L);
        counter.counts.put(T0 - 3 * MINUTE_MS, 50L);
        counter.counts.put(T0 - 2 * MINUTE_MS, 50L);
        counter.counts.put(CHUNK, 50L);

        readAt(measurement, 1);

        assertThat(counter.reads.get(0).size(), equalTo(3));
        assertThat(finish(measurement), equalTo(new Result(OptionalLong.empty(), false)));
    }

    public void testRunWithUnknownCountShouldGetABaselineRead() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, null);
        counter.counts.put(CHUNK, 50L);

        readAt(measurement, 1);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.empty(), false)));
    }

    public void testReadBelowTheHighestCountShouldNotBeABaseForARise() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.counts.put(CHUNK, 8L);
        readAt(measurement, 1);

        counter.counts.put(CHUNK, 10L);
        readAt(measurement, 2);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.empty(), false)));
    }

    public void testIncompleteReadShouldBeSkipped() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.counts.put(CHUNK, 50L);
        counter.complete = false;
        readAt(measurement, 1);

        counter.complete = true;
        counter.counts.put(CHUNK, 10L);
        readAt(measurement, 2);

        assertThat(counter.readAgesOf(CHUNK), contains(1L, 2L));
        assertThat(finish(measurement), equalTo(new Result(OptionalLong.empty(), false)));
    }

    public void testFailedReadShouldBeSkipped() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.failure = new IllegalStateException("search failed");
        readAt(measurement, 1);

        counter.failure = null;
        counter.counts.put(CHUNK, 11L);
        readAt(measurement, 2);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.of(2 * MINUTE_MS), false)));
    }

    public void testRiseAtTheEndOfTheYoungRangeShouldBeMarked() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        measurement.recordSearchRun(CHUNK, T0, 10L);
        counter.counts.put(CHUNK, 10L);
        readAt(measurement, 10);

        counter.counts.put(CHUNK, 11L);
        readAt(measurement, 15);

        assertThat(finish(measurement), equalTo(new Result(OptionalLong.of(15 * MINUTE_MS), true)));
    }

    public void testShouldNotReadOrRecordWhenNotRunning() {
        QueryDelayMeasurement measurement = new QueryDelayMeasurement(FREQUENCY_MS, counter, permits);
        measurement.recordSearchRun(CHUNK, T0, 10L);

        readAt(measurement, 1);

        assertThat(counter.reads, empty());
        assertThat(measurement.finishIfDone(T0 + HOUR_MS).isPresent(), is(false));
    }

    public void testShouldFinishAfterThirtyMinutesAndReleaseThePermit() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        long startMs = T0 + RUN_OFFSET_MS;

        assertThat(measurement.finishIfDone(startMs + QueryDelayMeasurement.DURATION_MS - 1).isPresent(), is(false));
        assertThat(measurement.isRunning(), is(true));
        assertThat(measurement.finishIfDone(startMs + QueryDelayMeasurement.DURATION_MS).isPresent(), is(true));
        assertThat(measurement.isRunning(), is(false));
        assertThat(permits.availablePermits(), equalTo(2));
    }

    public void testShouldMeasureAgainOnlyAfterTwoHoursAndAStepUpOfTheStrictBound() {
        QueryDelayMeasurement measurement = startedMeasurement(0);
        finish(measurement);
        long startMs = T0 + RUN_OFFSET_MS;

        assertThat(measurement.startIfDue(startMs + HOUR_MS, 2 * STRICT_BOUND_MS, YOUNG_RANGE_MS), is(false));
        assertThat(measurement.startIfDue(startMs + 2 * HOUR_MS, STRICT_BOUND_MS, YOUNG_RANGE_MS), is(false));
        assertThat(measurement.startIfDue(startMs + 2 * HOUR_MS, 2 * STRICT_BOUND_MS, YOUNG_RANGE_MS), is(true));
    }

    public void testShouldNotStartWithoutAPermit() {
        QueryDelayMeasurement first = startedMeasurement(0);
        startedMeasurement(0);
        QueryDelayMeasurement third = new QueryDelayMeasurement(FREQUENCY_MS, counter, permits);

        assertThat(third.startIfDue(T0, STRICT_BOUND_MS, YOUNG_RANGE_MS), is(false));

        first.stop();
        assertThat(third.startIfDue(T0, STRICT_BOUND_MS, YOUNG_RANGE_MS), is(true));
    }

    public void testStopShouldReleaseThePermitOnceAndPreventNewStarts() {
        QueryDelayMeasurement measurement = startedMeasurement(0);

        measurement.stop();
        measurement.stop();

        assertThat(permits.availablePermits(), equalTo(2));
        assertThat(measurement.startIfDue(T0 + 3 * HOUR_MS, 2 * STRICT_BOUND_MS, YOUNG_RANGE_MS), is(false));
        assertThat(permits.availablePermits(), equalTo(2));
    }

    private QueryDelayMeasurement startedMeasurement(long lastSearchedEndMs) {
        QueryDelayMeasurement measurement = new QueryDelayMeasurement(FREQUENCY_MS, counter, permits);
        if (lastSearchedEndMs > 0) {
            measurement.recordSearchRun(lastSearchedEndMs - FREQUENCY_MS, lastSearchedEndMs, 5L);
        }
        assertThat(measurement.startIfDue(T0 + RUN_OFFSET_MS, STRICT_BOUND_MS, YOUNG_RANGE_MS), is(true));
        return measurement;
    }

    /** Reads as the realtime run does that starts the given number of minutes after {@link #T0}. */
    private void readAt(QueryDelayMeasurement measurement, long minutesAfterT0) {
        counter.nowMs = T0 + minutesAfterT0 * MINUTE_MS + RUN_OFFSET_MS;
        measurement.readYoungChunks(counter.nowMs);
    }

    private static Result finish(QueryDelayMeasurement measurement) {
        return measurement.finishIfDone(T0 + RUN_OFFSET_MS + QueryDelayMeasurement.DURATION_MS).orElseThrow();
    }

    private static class FakeChunkCounter implements BucketEventCounter {
        final Map<Long, Long> counts = new HashMap<>();
        final List<List<SearchInterval>> reads = new ArrayList<>();
        final List<Long> readTimes = new ArrayList<>();
        boolean complete = true;
        RuntimeException failure;
        long nowMs;

        @Override
        public BucketEventCounts countBucketEvents(long start, long end) {
            throw new UnsupportedOperationException("young reads use ranges");
        }

        @Override
        public BucketEventCounts countBucketEvents(List<SearchInterval> ranges) {
            reads.add(ranges);
            readTimes.add(nowMs);
            if (failure != null) {
                throw failure;
            }
            Map<Long, Long> result = new HashMap<>();
            for (SearchInterval range : ranges) {
                result.put(range.startMs(), counts.getOrDefault(range.startMs(), 0L));
            }
            return new BucketEventCounts(result, complete);
        }

        /** The ages in whole minutes of the reads that included the chunk that ends at {@link #T0}. */
        List<Long> readAgesOf(long chunkStartMs) {
            List<Long> ages = new ArrayList<>();
            for (int i = 0; i < reads.size(); i++) {
                if (reads.get(i).contains(new SearchInterval(chunkStartMs, chunkStartMs + FREQUENCY_MS))) {
                    ages.add((readTimes.get(i) - RUN_OFFSET_MS - chunkStartMs - FREQUENCY_MS) / MINUTE_MS);
                }
            }
            return ages;
        }
    }
}
