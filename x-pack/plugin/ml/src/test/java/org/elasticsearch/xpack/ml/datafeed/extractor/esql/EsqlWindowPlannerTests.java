/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class EsqlWindowPlannerTests extends ESTestCase {

    private static final long SPAN = 900_000L;

    public void testSingleBucketWindowsAreAligned() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 4 * SPAN, SPAN, false, SPAN, SPAN);
        List<SearchInterval> windows = drain(planner);
        assertThat(windows.size(), equalTo(4));
        for (int i = 0; i < 4; i++) {
            assertThat(windows.get(i), equalTo(new SearchInterval(i * SPAN, (i + 1) * SPAN)));
        }
    }

    public void testUnalignedStartAndEndProducePartialEdgeWindows() {
        long start = SPAN / 3;
        long end = 2 * SPAN + SPAN / 2;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(start, end, SPAN, false, SPAN, SPAN);
        assertThat(
            drain(planner),
            equalTo(List.of(new SearchInterval(start, SPAN), new SearchInterval(SPAN, 2 * SPAN), new SearchInterval(2 * SPAN, end)))
        );
    }

    public void testMultiBucketGrowsFromObservedRows() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 1000 * SPAN, SPAN);
        SearchInterval first = planner.next();
        assertThat(first, equalTo(new SearchInterval(0, SPAN)));
        planner.onWindowRead(first, 10_000, 100_000);
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 6 * SPAN)));
    }

    public void testEmptyWindowGrowsToMaxSpan() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 20 * SPAN, SPAN);
        SearchInterval first = planner.next();
        planner.onWindowRead(first, 0, 100_000);
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 21 * SPAN)));
    }

    public void testMultiBucketWindowAtRowLimitShouldBeOverLimitButSingleBucketAtMinimumLengthShouldNot() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 1000 * SPAN, SPAN);
        SearchInterval first = planner.next();
        assertFalse(planner.isOverWindowLimit(1000, 1000));
        planner.onWindowRead(first, 0, 1000);
        planner.next();
        assertTrue(planner.isOverWindowLimit(1000, 1000));
        assertFalse(planner.isOverWindowLimit(999, 1000));
    }

    public void testSplitOfWindowAtMinimumLengthShouldBeRejected() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 6 * SPAN, SPAN);
        planner.next();

        expectThrows(AssertionError.class, planner::splitCurrent);
    }

    public void testMultiBucketWindowOverLimitShouldBeReadAgainWithHalfItsBuckets() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 6 * SPAN, SPAN);
        SearchInterval first = planner.next();
        planner.onWindowRead(first, 0, 100_000);
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 7 * SPAN)));

        planner.splitCurrent();
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 4 * SPAN)));
        planner.splitCurrent();
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 2 * SPAN)));
        assertFalse(planner.isOverWindowLimit(Long.MAX_VALUE, 1));
        assertThat(planner.next(), equalTo(new SearchInterval(2 * SPAN, 3 * SPAN)));
    }

    public void testSingleBucketShouldBeHalvedAtMultiplesOfTheMinimumWindow() {
        long interval = SPAN / 12;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, SPAN, SPAN, false, SPAN, interval);
        planner.next();
        planner.splitCurrent();
        assertThat(planner.next(), equalTo(new SearchInterval(0, 6 * interval)));
        planner.splitCurrent();
        assertThat(planner.next(), equalTo(new SearchInterval(0, 3 * interval)));
        planner.splitCurrent();
        // Half of 3 intervals rounds down to 1 interval, so no window ends inside an interval.
        assertThat(planner.next(), equalTo(new SearchInterval(0, interval)));
        assertFalse(planner.isOverWindowLimit(1, 1));
        assertThat(planner.next(), equalTo(new SearchInterval(interval, 3 * interval)));
        assertTrue(planner.isOverWindowLimit(1, 1));
    }

    public void testDenseSplitBucketShouldKeepTheHalvedLengthInTheNextBucketWithoutTimeSpan() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 2 * SPAN, SPAN, false, SPAN, 1);
        planner.next();
        planner.splitCurrent();
        for (SearchInterval half : List.of(new SearchInterval(0, SPAN / 2), new SearchInterval(SPAN / 2, SPAN))) {
            assertThat(planner.next(), equalTo(half));
            planner.onWindowRead(half, 6_000, 10_000);
        }
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, SPAN + SPAN / 2)));
    }

    public void testSparseWindowsAfterASplitShouldGrowBackToMultiBucketWindows() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 1000 * SPAN, 1);
        planner.next();
        planner.splitCurrent();
        for (SearchInterval half : List.of(new SearchInterval(0, SPAN / 2), new SearchInterval(SPAN / 2, SPAN))) {
            assertThat(planner.next(), equalTo(half));
            planner.onWindowRead(half, 0, 10_000);
        }
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 100 * SPAN)));
    }

    public void testSparseFirstHalfThenDenseSecondHalfShouldKeepTheHalvedLengthInTheNextBucket() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 2 * SPAN, SPAN, true, 1000 * SPAN, 1);
        planner.next();
        planner.splitCurrent();
        SearchInterval first = planner.next();
        planner.onWindowRead(first, 100, 10_000);
        SearchInterval second = planner.next();
        planner.onWindowRead(second, 6_000, 10_000);
        // The dense half shows that a full bucket would reach the limit again.
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, SPAN + SPAN / 2)));
    }

    public void testSubBucketWindowShouldEstimateRowsPerBucketFromItsLength() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 100 * SPAN, SPAN, true, 1000 * SPAN, 1);
        planner.next();
        planner.splitCurrent();
        // 2500 rows in half a bucket is 5000 rows per bucket, so a window of half the row limit holds 1 bucket.
        for (SearchInterval half : List.of(new SearchInterval(0, SPAN / 2), new SearchInterval(SPAN / 2, SPAN))) {
            assertThat(planner.next(), equalTo(half));
            planner.onWindowRead(half, 2_500, 10_000);
        }
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, 2 * SPAN)));
    }

    public void testRawTimeSpanBelowBucketSpanShouldCutEachBucket() {
        long timeSpan = SPAN / 3;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 2 * SPAN, SPAN, true, timeSpan, 1);
        List<SearchInterval> windows = drain(planner);
        assertThat(windows.size(), equalTo(6));
        for (int i = 0; i < 6; i++) {
            assertThat(windows.get(i), equalTo(new SearchInterval(i * timeSpan, (i + 1) * timeSpan)));
        }
    }

    public void testSplitSubBucketWindowLengthShouldBeKeptWithinTheBucket() {
        long timeSpan = SPAN / 3;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, SPAN, SPAN, false, timeSpan, 1);
        assertThat(planner.next(), equalTo(new SearchInterval(0, timeSpan)));
        planner.splitCurrent();
        assertThat(planner.next(), equalTo(new SearchInterval(0, timeSpan / 2)));
        assertThat(planner.next(), equalTo(new SearchInterval(timeSpan / 2, timeSpan)));
        assertThat(planner.next(), equalTo(new SearchInterval(timeSpan, timeSpan + timeSpan / 2)));
    }

    public void testDenseSplitSubBucketWindowLengthShouldBeKeptInTheNextBucket() {
        long timeSpan = SPAN / 3;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 2 * SPAN, SPAN, true, timeSpan, 1);
        planner.next();
        planner.splitCurrent();
        long half = timeSpan / 2;
        List<SearchInterval> windows = new ArrayList<>();
        while (planner.hasNext()) {
            SearchInterval window = planner.next();
            windows.add(window);
            // Each half window holds more than half the row limit, so the length does not grow back.
            planner.onWindowRead(window, 6_000, 10_000);
        }
        assertThat(windows.get(0), equalTo(new SearchInterval(0, half)));
        SearchInterval firstOfNextBucket = windows.stream().filter(window -> window.startMs() >= SPAN).findFirst().get();
        assertThat(firstOfNextBucket, equalTo(new SearchInterval(SPAN, SPAN + half)));
    }

    public void testSparseWindowsAfterASplitShouldGrowBackToTheMaximumSpan() {
        long timeSpan = 8;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, SPAN, SPAN, false, timeSpan, 1);
        // A dense spike at time 0 halves the window down to 1 ms.
        SearchInterval window = planner.next();
        while (window.endMs() - window.startMs() > 1) {
            planner.splitCurrent();
            window = planner.next();
        }
        assertThat(window, equalTo(new SearchInterval(0, 1)));
        planner.onWindowRead(window, 10_000, 10_000);
        // The requeued halves [1, 2), [2, 4) and [4, 8) are read without rows.
        assertThat(planner.next(), equalTo(new SearchInterval(1, 2)));
        planner.onWindowRead(new SearchInterval(1, 2), 0, 10_000);
        assertThat(planner.next(), equalTo(new SearchInterval(2, 4)));
        planner.onWindowRead(new SearchInterval(2, 4), 0, 10_000);
        assertThat(planner.next(), equalTo(new SearchInterval(4, 8)));
        planner.onWindowRead(new SearchInterval(4, 8), 0, 10_000);
        // Three sparse windows double 1 ms back to 8 ms.
        assertThat(planner.next(), equalTo(new SearchInterval(8, 16)));
    }

    public void testWindowsAtHalfTheRowLimitShouldKeepTheHalvedLength() {
        long timeSpan = 8;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, SPAN, SPAN, false, timeSpan, 1);
        planner.next();
        planner.splitCurrent();
        SearchInterval first = planner.next();
        planner.onWindowRead(first, 5_000, 10_000);
        SearchInterval second = planner.next();
        planner.onWindowRead(second, 5_000, 10_000);
        assertThat(planner.next(), equalTo(new SearchInterval(8, 12)));
    }

    public void testAggregatedTimeSpanBelowBucketSpanShouldRoundDownToTheMinimumWindow() {
        long interval = SPAN / 12;
        // 2.5 intervals round down to 2.
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, SPAN, SPAN, false, 5 * interval / 2, interval);
        List<SearchInterval> windows = drain(planner);
        assertThat(windows.size(), equalTo(6));
        assertThat(windows.get(0), equalTo(new SearchInterval(0, 2 * interval)));
        assertThat(windows.get(5), equalTo(new SearchInterval(10 * interval, SPAN)));
    }

    public void testWindowsNeverCrossEnd() {
        long end = 3 * SPAN + 10;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, end, SPAN, true, 1000 * SPAN, SPAN);
        SearchInterval first = planner.next();
        planner.onWindowRead(first, 0, 100_000);
        assertThat(planner.next(), equalTo(new SearchInterval(SPAN, end)));
        assertFalse(planner.hasNext());
    }

    public void testRangeWithinTheSpanCapShouldBeOneWindowEvenAcrossJobBuckets() {
        long end = 12 * SPAN + 7;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(SPAN / 3, end, SPAN, false, 1000 * SPAN, 1);

        assertThat(planner.next(), equalTo(new SearchInterval(SPAN / 3, end)));
        assertFalse(planner.hasNext());
    }

    public void testRangeAboveTheManualSpanShouldKeepItsPartitioning() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, 12 * SPAN, SPAN, false, 4 * SPAN, 1);

        assertThat(planner.next(), equalTo(new SearchInterval(0, SPAN)));
    }

    public void testCappedFullRangeShouldBeSplitInTimeOrderAndNeverReissued() {
        long end = 8 * SPAN;
        EsqlWindowPlanner planner = new EsqlWindowPlanner(0, end, SPAN, false, 1000 * SPAN, 1);
        assertThat(planner.next(), equalTo(new SearchInterval(0, end)));
        assertTrue(planner.isOverWindowLimit(100, 100));

        planner.splitCurrent();

        assertThat(planner.next(), equalTo(new SearchInterval(0, 4 * SPAN)));
        planner.onWindowRead(new SearchInterval(0, 4 * SPAN), 1, 100);
        assertThat(planner.next(), equalTo(new SearchInterval(4 * SPAN, 8 * SPAN)));
        assertFalse(planner.hasNext());
    }

    public void testSkipToShouldReportWhetherTheCursorMoved() {
        EsqlWindowPlanner planner = new EsqlWindowPlanner(10, 100 * SPAN, SPAN, true, 1000 * SPAN, 1);

        assertFalse(planner.skipTo(5));
        assertTrue(planner.skipTo(3 * SPAN));
        assertTrue(planner.skipTo(Long.MAX_VALUE));
        assertFalse(planner.hasNext());
    }

    private static List<SearchInterval> drain(EsqlWindowPlanner planner) {
        List<SearchInterval> windows = new ArrayList<>();
        while (planner.hasNext()) {
            SearchInterval window = planner.next();
            windows.add(window);
            planner.onWindowRead(window, 1, 10_000);
        }
        return windows;
    }
}
