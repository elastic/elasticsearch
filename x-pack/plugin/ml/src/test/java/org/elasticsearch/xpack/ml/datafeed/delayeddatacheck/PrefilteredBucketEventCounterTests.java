/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.BucketEventCounter.BucketEventCounts;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataCheckSchedule.ReadRange;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class PrefilteredBucketEventCounterTests extends ESTestCase {

    private static final long SPAN = 60_000L;
    private static final long WINDOW = 10 * SPAN;
    private static final long START = 100 * SPAN;
    private static final long END = START + WINDOW;
    private static final long CHECK_INTERVAL = 3 * SPAN;

    private final AtomicLong now = new AtomicLong(END + SPAN);
    private final FakeSource source = new FakeSource();

    public void testFirstReadShouldCountRawThenReplayTheWholeRange() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();

        BucketEventCounts counts = counter.countBucketEvents(START, END);

        assertThat(counts, equalTo(new BucketEventCounts(Map.of(bucket(2), 4L), true)));
        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(START, END)))));
    }

    public void testReplaySetShouldBeTheChangedBucketsWithAdjacentOnesMerged() {
        source.put(bucket(1), 5, 5);
        source.put(bucket(2), 5, 4);
        source.put(bucket(3), 2, 2);
        source.put(bucket(6), 1, 1);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        // A rise in buckets 2 and 3, a drop in bucket 6, and a new bucket 8. Bucket 1 is unchanged.
        source.put(bucket(2), 6, 5);
        source.put(bucket(3), 3, 3);
        source.put(bucket(6), 0, 0);
        source.put(bucket(8), 1, 1);
        now.addAndGet(CHECK_INTERVAL);
        BucketEventCounts counts = counter.countBucketEvents(START, END);

        List<ReadRange> expectedRanges = List.of(
            new ReadRange(bucket(2), bucket(4)),
            new ReadRange(bucket(6), bucket(7)),
            new ReadRange(bucket(8), bucket(9))
        );
        assertThat(source.calls, equalTo(List.of("raw", "replay " + expectedRanges)));
        assertThat(counts, equalTo(new BucketEventCounts(Map.of(bucket(1), 5L, bucket(2), 5L, bucket(3), 3L, bucket(8), 1L), true)));
    }

    public void testUnchangedRawCountsShouldNotReplay() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        now.addAndGet(CHECK_INTERVAL);
        BucketEventCounts counts = counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw")));
        assertThat(counts, equalTo(new BucketEventCounts(Map.of(bucket(2), 4L), true)));
    }

    public void testWholeRangeShouldBeReplayedOncePerWindow() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);

        // A delete and a late insert in the same bucket leave the raw count unchanged.
        source.put(bucket(2), 5, 5);
        now.addAndGet(CHECK_INTERVAL);
        assertThat(counter.countBucketEvents(START, END).counts(), equalTo(Map.of(bucket(2), 4L)));
        source.calls.clear();

        now.addAndGet(WINDOW - CHECK_INTERVAL);
        BucketEventCounts counts = counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(START, END)))));
        assertThat(counts.counts(), equalTo(Map.of(bucket(2), 5L)));
    }

    public void testPartialOrUnavailableRawCountShouldReplayTheWholeRange() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        if (randomBoolean()) {
            source.rawComplete = false;
        } else {
            source.rawAvailable = false;
        }
        now.addAndGet(CHECK_INTERVAL);
        counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(START, END)))));
    }

    public void testFailedRawCountShouldReplayTheWholeRange() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        source.rawFailure = new IllegalArgumentException("unknown index");
        now.addAndGet(CHECK_INTERVAL);
        BucketEventCounts counts = counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(START, END)))));
        assertThat(counts, equalTo(new BucketEventCounts(Map.of(bucket(2), 4L), true)));
    }

    public void testCheapReplayShouldSkipThePreFilter() {
        source.put(bucket(2), 5, 4);
        // The replay costs less than twice the raw count, so the raw count does not pay off.
        source.rawCostMs = 1000;
        source.replayCostMs = 1500;
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        now.addAndGet(CHECK_INTERVAL);
        counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("replay " + List.of(new ReadRange(START, END)))));
    }

    public void testExpensiveReplayShouldUseThePreFilter() {
        source.put(bucket(2), 5, 4);
        source.rawCostMs = 1000;
        source.replayCostMs = 2000;
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        now.addAndGet(CHECK_INTERVAL);
        counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw")));
    }

    public void testIncompleteReplayOfChangedBucketsShouldReplayThemAgain() {
        source.put(bucket(2), 5, 4);
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);

        source.put(bucket(2), 6, 5);
        source.replayComplete = false;
        now.addAndGet(CHECK_INTERVAL);
        assertThat(counter.countBucketEvents(START, END).complete(), is(false));
        source.calls.clear();

        source.replayComplete = true;
        now.addAndGet(CHECK_INTERVAL);
        BucketEventCounts counts = counter.countBucketEvents(START, END);

        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(bucket(2), bucket(3))))));
        assertThat(counts, equalTo(new BucketEventCounts(Map.of(bucket(2), 5L), true)));
    }

    public void testSubRangeShouldReplayBucketsWithoutAnEarlierRead() {
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(bucket(5), END);
        source.calls.clear();

        now.addAndGet(CHECK_INTERVAL);
        counter.countBucketEvents(bucket(3), bucket(6));

        // Buckets 3 and 4 were never read, bucket 5 is known and unchanged.
        assertThat(source.calls, equalTo(List.of("raw", "replay " + List.of(new ReadRange(bucket(3), bucket(5))))));
    }

    public void testEmptySourceShouldNotReplayAfterTheFirstRead() {
        PrefilteredBucketEventCounter counter = newCounter();
        counter.countBucketEvents(START, END);
        source.calls.clear();

        now.addAndGet(CHECK_INTERVAL);
        assertThat(counter.countBucketEvents(START, END).counts().entrySet(), empty());
        assertThat(source.calls, equalTo(List.of("raw")));
    }

    private PrefilteredBucketEventCounter newCounter() {
        return new PrefilteredBucketEventCounter(source, SPAN, WINDOW, "job", now::get);
    }

    private static long bucket(int index) {
        return START + index * SPAN;
    }

    /** Raw and replay counts per bucket. Each read moves the clock forward by its cost. */
    private class FakeSource implements PrefilteredBucketEventCounter.Source {
        final Map<Long, Long> raw = new HashMap<>();
        final Map<Long, Long> replay = new HashMap<>();
        final List<String> calls = new ArrayList<>();
        boolean rawAvailable = true;
        boolean rawComplete = true;
        boolean replayComplete = true;
        RuntimeException rawFailure;
        long rawCostMs = 1000;
        long replayCostMs = 10_000;

        void put(long bucketStartMs, long rawCount, long replayCount) {
            raw.put(bucketStartMs, rawCount);
            replay.put(bucketStartMs, replayCount);
        }

        @Override
        public BucketEventCounts countRawSourceEvents(long start, long end) {
            calls.add("raw");
            now.addAndGet(rawCostMs);
            if (rawFailure != null) {
                throw rawFailure;
            }
            if (rawAvailable == false) {
                return null;
            }
            return new BucketEventCounts(select(raw, List.of(new ReadRange(start, end))), rawComplete);
        }

        @Override
        public BucketEventCounts countBucketEvents(long start, long end) {
            return countBucketEvents(List.of(new ReadRange(start, end)));
        }

        @Override
        public BucketEventCounts countBucketEvents(List<ReadRange> ranges) {
            calls.add("replay " + ranges);
            now.addAndGet(replayCostMs);
            return new BucketEventCounts(select(replay, ranges), replayComplete);
        }

        private static Map<Long, Long> select(Map<Long, Long> counts, List<ReadRange> ranges) {
            Map<Long, Long> selected = new HashMap<>();
            counts.forEach((bucketStartMs, count) -> {
                if (count > 0 && ranges.stream().anyMatch(r -> bucketStartMs >= r.startMs() && bucketStartMs < r.endMs())) {
                    selected.put(bucketStartMs, count);
                }
            });
            return selected;
        }
    }
}
