/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql;

import java.util.Locale;

/**
 * Generates the CSV data of the {@code few_series} data set, which has 2,000 time series with 120
 * points each, to test the approximation of time-series queries when there are too few time
 * series to sample just whole series. The data is generated from simple rules instead of committed
 * as a CSV file, because the CSV file would be very large.
 * <p>
 * The data set contains 240,000 rows: 2,000 time series with one point every minute for 2 hours,
 * starting at 2024-05-10T00:00:00Z. Like in {@link ManySeriesData}, time series
 * {@code i} has the base value {@code v = (i-1) % 100 + 1}, so 1, 2, ..., 100, 1, 2, ... for the
 * various other fields. The data set has the following columns:
 * <ul>
 *     <li>{@code host}: the dimension identifying the time series: h0001, h0002, ..., h2000</li>
 *     <li>{@code value}: a gauge with the values {@code v-0.25}, {@code v}, {@code v+0.25}, {@code v-0.25}, ...
 *     (hence its average is {@code v}, and its last value is {@code v+0.25})</li>
 *     <li>{@code requests}: a counter that starts at 0 and increases by {@code v+1}, {@code v-1}, {@code v},
 *     {@code v+1}, ... per second in the consecutive 1-minute intervals (hence its rate is {@code v})</li>
 * </ul>
 * <p>
 * When sampling time series, at least 1,000 time series are sampled. If whole time series are
 * sampled, that's 120,000 rows, so an approximation setting of {@code rows=10000} needs to
 * sample within time series too (Prob_total = 1/24, Prob_series = 1/2, Prob_point = 1/12).
 * <p>
 * When restricting the data set to the first 900 time series ({@code WHERE host <= "h0900"}; fewer
 * than the threshold), all time series must be kept, so only points within the series are sampled.
 */
public final class FewSeriesData {

    private static final int SERIES_COUNT = 2000;
    private static final int POINTS_PER_SERIES = 2 * 60;
    private static final int SECONDS_PER_POINT = 60;

    /** The number of different base values; time series {@code i} has base value {@code (i-1) % BASE_VALUE_COUNT + 1}. */
    private static final int BASE_VALUE_COUNT = 100;

    /** The difference between the gauge value and {@code v}, per point, repeating. */
    private static final double[] VALUE_OFFSETS = { -0.25, 0, 0.25 };

    /** The difference between the counter increase per second and {@code v}, per interval between consecutive points, repeating. */
    private static final int[] RATE_OFFSETS = { 1, -1, 0 };

    private FewSeriesData() {}

    /**
     * Returns the CSV content of the data set, in the format of the CSV files read by {@link CsvTestsDataLoader}.
     */
    public static String generate() {
        StringBuilder csv = new StringBuilder(SERIES_COUNT * POINTS_PER_SERIES * 48);
        csv.append("@timestamp:date,host:keyword,value:double,requests:counter_long\n");
        for (int i = 1; i <= SERIES_COUNT; i++) {
            String host = String.format(Locale.ROOT, "h%04d", i);
            int v = (i - 1) % BASE_VALUE_COUNT + 1;
            long requests = 0;
            for (int point = 0; point < POINTS_PER_SERIES; point++) {
                if (point > 0) {
                    requests += (long) SECONDS_PER_POINT * (v + RATE_OFFSETS[(point - 1) % RATE_OFFSETS.length]);
                }
                csv.append(String.format(Locale.ROOT, "2024-05-10T%02d:%02d:00.000Z", point / 60, point % 60))
                    .append(',')
                    .append(host)
                    .append(',')
                    .append(v + VALUE_OFFSETS[point % VALUE_OFFSETS.length])
                    .append(',')
                    .append(requests)
                    .append('\n');
            }
        }
        return csv.toString();
    }
}
