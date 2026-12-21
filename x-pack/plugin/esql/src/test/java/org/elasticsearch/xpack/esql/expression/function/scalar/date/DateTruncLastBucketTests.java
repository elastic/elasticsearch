/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.test.ESTestCase;

import java.time.Duration;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * {@link DateTrunc.LastBucket} must round every value as the rounding does, whatever the order of the values: sorted runs like
 * the timestamps of time series, values on and next to bucket edges, and values in no order.
 */
public class DateTruncLastBucketTests extends ESTestCase {
    private static final long YEAR_1900_MILLIS = -2208988800000L;
    private static final long YEAR_2300_MILLIS = 10413792000000L;

    public void testSortedRuns() {
        for (int i = 0; i < 200; i++) {
            long start = randomLongBetween(YEAR_1900_MILLIS, YEAR_2300_MILLIS);
            Rounding.Prepared rounding = randomRounding(start);
            DateTrunc.LastBucket lastBucket = new DateTrunc.LastBucket(true);
            long step = randomFrom(1L, 1000L, 15_000L, randomLongBetween(1, 10_000_000));
            boolean descending = randomBoolean();
            long x = start;
            for (int row = 0; row < 2000; row++) {
                assertRound(rounding, lastBucket, x);
                x = descending ? x - step : x + step;
            }
        }
    }

    public void testBucketEdges() {
        for (int i = 0; i < 500; i++) {
            long x = randomLongBetween(YEAR_1900_MILLIS, YEAR_2300_MILLIS);
            Rounding.Prepared rounding = randomRounding(x);
            DateTrunc.LastBucket lastBucket = new DateTrunc.LastBucket(true);
            long key = rounding.round(x);
            long next = rounding.nextRoundingValue(key);
            for (long y : new long[] { x, key - 1, key, key + 1, next - 1, next, next + 1, key, x }) {
                assertRound(rounding, lastBucket, y);
            }
        }
    }

    public void testNoOrder() {
        for (int i = 0; i < 200; i++) {
            long center = randomLongBetween(YEAR_1900_MILLIS, YEAR_2300_MILLIS);
            Rounding.Prepared rounding = randomRounding(center);
            DateTrunc.LastBucket lastBucket = new DateTrunc.LastBucket(true);
            long spread = randomFrom(1000L, 3_600_000L, 400L * 24 * 3_600_000L);
            for (int row = 0; row < 500; row++) {
                assertRound(rounding, lastBucket, center + randomLongBetween(-spread, spread));
            }
        }
    }

    private static void assertRound(Rounding.Prepared rounding, DateTrunc.LastBucket lastBucket, long x) {
        assertEquals(rounding + " x=" + x, rounding.round(x), lastBucket.round(rounding, x));
    }

    /**
     * A random rounding, rounding down or up, sometimes prepared for a range of timestamps around {@code xMillis}, which picks
     * the precomputed-array implementations.
     */
    private static Rounding.Prepared randomRounding(long xMillis) {
        Object interval = randomBoolean()
            ? randomFrom(
                Duration.ofSeconds(1),
                Duration.ofMinutes(1),
                Duration.ofMinutes(5),
                Duration.ofHours(1),
                Duration.ofHours(3),
                Duration.ofDays(1),
                Duration.ofMillis(randomLongBetween(1, 100_000_000))
            )
            : randomFrom(
                Period.ofDays(1),
                Period.ofDays(7),
                Period.ofDays(between(2, 10)),
                Period.ofMonths(1),
                Period.ofMonths(between(2, 6)),
                Period.ofYears(1)
            );
        ZoneId zone = randomFrom(
            ZoneOffset.UTC,
            ZoneId.of("America/New_York"),
            ZoneId.of("Europe/Berlin"),
            ZoneId.of("Australia/Lord_Howe"),
            ZoneId.of("Asia/Kathmandu"),
            randomZone()
        );
        long offset = randomBoolean() ? 0 : randomLongBetween(-3_600_000, 3_600_000);
        Rounding.RoundingConvention convention = randomFrom(Rounding.RoundingConvention.values());
        Long min = null;
        Long max = null;
        if (randomBoolean()) {
            min = xMillis - randomLongBetween(200_000_000_000L, 1_000_000_000_000L);
            max = xMillis + randomLongBetween(200_000_000_000L, 1_000_000_000_000L);
        }
        return DateTrunc.createRounding(interval, zone, min, max, offset, convention);
    }
}
