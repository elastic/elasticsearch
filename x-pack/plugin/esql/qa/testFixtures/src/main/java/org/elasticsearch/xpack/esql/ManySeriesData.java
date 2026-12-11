/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql;

import java.util.Locale;

/**
 * Generates the CSV data of the {@code many_series} data set, which has many time series to test
 * the approximation of time-series queries. The data is generated from simple rules instead of
 * committed as a CSV file, because the CSV file would be very large.
 * <p>
 * The data set contains 240,000 rows: 40,000 time series with a point every 10 minutes for 1 hour,
 * starting at 2024-05-10T00:00:00Z. Time series {@code i} has the base value {@code v = (i-1) % 100 + 1},
 * so 1, 2, ..., 100, 1, 2, ... for the various other fields. The data set has the following columns:
 * <ul>
 *     <li>{@code host}: the dimension identifying the time series: h00001, h00002, ..., h40000</li>
 *     <li>{@code group}: "low" if {@code v <= 50}, otherwise "high" (20,000 time series each)</li>
 *     <li>{@code value}: a gauge with the values {@code v}, {@code v-0.25}, {@code v+0.25} in the first half hour and
 *     {@code v+10}, {@code v+9.75}, {@code v+10.25} in the second half hour (hence its average is {@code v} in the first half
 *     hour, {@code v+10} in the second half hour, and {@code v+5} over the whole hour)</li>
 *     <li>{@code requests}: a counter that starts at 0 and increases by {@code v+1}, {@code v-1}, {@code v}, {@code v+1},
 *     {@code v-1} per second in the consecutive 10-minute intervals (hence its rate over half an hour or over the whole hour
 *     is {@code v})</li>
 * </ul>
 */
public final class ManySeriesData {

    private static final int SERIES_COUNT = 40_000;
    private static final int POINTS_PER_SERIES = 6;
    private static final int SECONDS_PER_POINT = 600;

    /** The difference between the gauge value and {@code v}, per point. */
    private static final double[] VALUE_OFFSETS = { 0, -0.25, 0.25, 10, 9.75, 10.25 };

    /** The difference between the counter increase per second and {@code v}, per interval between consecutive points. */
    private static final int[] RATE_OFFSETS = { 1, -1, 0, 1, -1 };

    private ManySeriesData() {}

    /**
     * Returns the CSV content of the data set, in the format of the CSV files read by {@link CsvTestsDataLoader}.
     */
    public static String generate() {
        StringBuilder csv = new StringBuilder(SERIES_COUNT * POINTS_PER_SERIES * 50);
        csv.append("@timestamp:date,host:keyword,group:keyword,value:double,requests:counter_long\n");
        for (int i = 1; i <= SERIES_COUNT; i++) {
            int v = (i - 1) % 100 + 1;
            String host = String.format(Locale.ROOT, "h%05d", i);
            String group = v <= 50 ? "low" : "high";
            long requests = 0;
            for (int point = 0; point < POINTS_PER_SERIES; point++) {
                if (point > 0) {
                    requests += (long) SECONDS_PER_POINT * (v + RATE_OFFSETS[point - 1]);
                }
                csv.append(String.format(Locale.ROOT, "2024-05-10T00:%02d:00.000Z", point * SECONDS_PER_POINT / 60))
                    .append(',')
                    .append(host)
                    .append(',')
                    .append(group)
                    .append(',')
                    .append(v + VALUE_OFFSETS[point])
                    .append(',')
                    .append(requests)
                    .append('\n');
            }
        }
        return csv.toString();
    }
}
