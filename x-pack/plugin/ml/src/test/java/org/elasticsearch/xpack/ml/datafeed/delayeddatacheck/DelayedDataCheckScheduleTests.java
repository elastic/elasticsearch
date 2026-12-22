/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataCheckSchedule.ReadRange;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class DelayedDataCheckScheduleTests extends ESTestCase {

    private static final long MINUTE_MS = 60_000L;
    private static final long HOUR_MS = 60 * MINUTE_MS;

    public void testCheckIntervalShouldBeTheMaximumWhenTheWindowIsLong() {
        assertThat(DelayedDataCheckSchedule.checkInterval(30 * MINUTE_MS, 2 * HOUR_MS, 5 * MINUTE_MS), equalTo(30 * MINUTE_MS));
    }

    public void testCheckIntervalShouldLeaveOneFrequencyOfTheWindow() {
        assertThat(DelayedDataCheckSchedule.checkInterval(30 * MINUTE_MS, 20 * MINUTE_MS, 5 * MINUTE_MS), equalTo(15 * MINUTE_MS));
    }

    public void testCheckIntervalShouldBeZeroWhenTheWindowIsNotLongerThanTheFrequency() {
        assertThat(DelayedDataCheckSchedule.checkInterval(30 * MINUTE_MS, 5 * MINUTE_MS, 5 * MINUTE_MS), equalTo(0L));
        assertThat(DelayedDataCheckSchedule.checkInterval(30 * MINUTE_MS, 0L, 5 * MINUTE_MS), equalTo(0L));
    }

    public void testAgeLadderShouldApplyFromOneHourSpans() {
        assertThat(DelayedDataCheckSchedule.usesAgeLadder(HOUR_MS), is(true));
        assertThat(DelayedDataCheckSchedule.usesAgeLadder(4 * HOUR_MS), is(true));
        assertThat(DelayedDataCheckSchedule.usesAgeLadder(30 * MINUTE_MS), is(false));
    }

    public void testAgeLadderShouldReadOneRangeOverTheBucketsThatCrossedAStep() {
        long frequency = 10 * MINUTE_MS;
        long windowEnd = 8 * HOUR_MS;
        long previousRun = windowEnd + 39 * MINUTE_MS;
        long now = previousRun + 10 * MINUTE_MS;
        // Steps 10, 20, 40, 80, 160, 320 and 640 minutes. Ages move by 10 minutes, from 39m for the last bucket.
        ReadRange range = DelayedDataCheckSchedule.ageLadderRange(previousRun, now, 0, windowEnd, HOUR_MS, frequency);

        // Bucket 7h: 39m to 49m crosses 40m. Bucket 5h: 159m to 169m crosses 160m. Bucket 2h: 339m to 349m crosses nothing.
        // Bucket 3h: 279m to 289m crosses nothing. Bucket 6h: 99m to 109m crosses nothing. So the range is 5h to 8h.
        assertThat(range, equalTo(new ReadRange(5 * HOUR_MS, 8 * HOUR_MS)));
    }

    public void testAgeLadderShouldReadNothingWhenNoBucketCrossedAStep() {
        long frequency = 10 * MINUTE_MS;
        long windowEnd = 8 * HOUR_MS;
        // Bucket ages at this run 45m to 7h 45m: no age crossed a step in the last 5 minutes.
        long now = windowEnd + 45 * MINUTE_MS;
        long previousRun = now - 5 * MINUTE_MS;

        assertThat(DelayedDataCheckSchedule.ageLadderRange(previousRun, now, 0, windowEnd, HOUR_MS, frequency), nullValue());
    }

    public void testAgeLadderShouldReadANewlyFinalizedBucketOnceItsAgeReachesTheFrequency() {
        long frequency = 10 * MINUTE_MS;
        long windowEnd = 8 * HOUR_MS;
        long previousRun = windowEnd + 5 * MINUTE_MS;
        long now = windowEnd + 15 * MINUTE_MS;

        assertThat(
            DelayedDataCheckSchedule.ageLadderRange(previousRun, now, 0, windowEnd, HOUR_MS, frequency),
            equalTo(new ReadRange(windowEnd - HOUR_MS, windowEnd))
        );
    }

    public void testAgeLadderShouldReadEachBucketOncePerStep() {
        long frequency = 10 * MINUTE_MS;
        long bucketStart = 23 * HOUR_MS;
        long windowEnd = 24 * HOUR_MS;
        int reads = 0;
        for (long now = windowEnd + frequency; now < windowEnd + 23 * HOUR_MS; now += frequency) {
            if (DelayedDataCheckSchedule.ageLadderRange(now - frequency, now, bucketStart, windowEnd, HOUR_MS, frequency) != null) {
                reads++;
            }
        }
        // Steps 10, 20, 40, 80, 160, 320, 640 and 1280 minutes, all inside 23 hours.
        assertThat(reads, equalTo(8));
    }
}
