/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.action.search.TimeRangeBucket;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.RequestedTimeRange;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome.CANCELLED;
import static org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome.FAILED;
import static org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome.SUCCESS;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.INDEX_MODE;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.INDEX_MODE_METRICS;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.OUTCOME;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.QUERY_DURATION_HISTOGRAM;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.QUERY_TOTAL;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.SOURCE_COMMAND;
import static org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager.TIME_RANGE_FILTER_FROM;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class PlanTelemetryManagerTests extends ESTestCase {

    private static final Instant START = Instant.parse("2026-01-02T12:00:00Z");

    public void testRecordQuery() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        PlanTelemetryManager manager = new PlanTelemetryManager(registry);

        record(manager, QuerySourceCommand.TS, lastHours(1), SUCCESS, millis(42));
        record(manager, QuerySourceCommand.OTHER, null, SUCCESS, millis(3));
        record(manager, QuerySourceCommand.FROM, lastHours(48), CANCELLED, millis(7));
        record(manager, QuerySourceCommand.UNKNOWN, null, FAILED, millis(1));

        // Only successful queries have their duration recorded...
        List<Measurement> durations = registry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, QUERY_DURATION_HISTOGRAM);
        assertThat(durations, hasSize(2));
        assertMeasurement(durations.get(0), 42, Map.of(SOURCE_COMMAND, "TS", TIME_RANGE_FILTER_FROM, "1_hour"));
        assertMeasurement(durations.get(1), 3, Map.of(SOURCE_COMMAND, "OTHER"));

        // ...but every query is counted, with its outcome.
        List<Measurement> counts = registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, QUERY_TOTAL);
        assertThat(counts, hasSize(4));
        assertMeasurement(counts.get(0), 1, Map.of(SOURCE_COMMAND, "TS", TIME_RANGE_FILTER_FROM, "1_hour", OUTCOME, "success"));
        assertMeasurement(counts.get(1), 1, Map.of(SOURCE_COMMAND, "OTHER", OUTCOME, "success"));
        assertMeasurement(counts.get(2), 1, Map.of(SOURCE_COMMAND, "FROM", TIME_RANGE_FILTER_FROM, "3_days", OUTCOME, "cancelled"));
        assertMeasurement(counts.get(3), 1, Map.of(SOURCE_COMMAND, "UNKNOWN", OUTCOME, "failed"));
    }

    public void testPublishCountsEachIndexModeOncePerQuery() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        PlanTelemetryManager manager = new PlanTelemetryManager(registry);
        PlanTelemetry telemetry = telemetry(QuerySourceCommand.FROM);
        telemetry.indexModes(EnumSet.of(IndexMode.LOGSDB, IndexMode.TIME_SERIES));
        telemetry.indexModes(EnumSet.of(IndexMode.LOGSDB));

        manager.publish(telemetry, true);
        manager.publish(telemetry, false);

        List<Measurement> counts = registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, INDEX_MODE_METRICS);
        counts.forEach(count -> assertThat(count.getLong(), equalTo(1L)));
        assertThat(
            counts.stream().map(Measurement::attributes).toList(),
            containsInAnyOrder(
                Map.of(INDEX_MODE, "logsdb", PlanTelemetryManager.SUCCESS, true),
                Map.of(INDEX_MODE, "time_series", PlanTelemetryManager.SUCCESS, true),
                Map.of(INDEX_MODE, "logsdb", PlanTelemetryManager.SUCCESS, false),
                Map.of(INDEX_MODE, "time_series", PlanTelemetryManager.SUCCESS, false)
            )
        );
    }

    public void testPublishCountsNoIndexModesForQueryWithoutIndices() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        new PlanTelemetryManager(registry).publish(telemetry(QuerySourceCommand.OTHER), true);

        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, INDEX_MODE_METRICS), empty());
    }

    /**
     * Each attribute multiplies the series every node exports for each query metric. Changing these numbers changes the cost of the
     * query metrics across the fleet.
     */
    public void testDeclaredAttributes() {
        assertThat(PlanTelemetryManager.QUERY_ATTRIBUTES.names(), equalTo(Set.of(SOURCE_COMMAND, TIME_RANGE_FILTER_FROM)));
        assertThat(
            PlanTelemetryManager.QUERY_TOTAL_ATTRIBUTES.names(),
            equalTo(Sets.addToCopy(PlanTelemetryManager.QUERY_ATTRIBUTES.names(), OUTCOME))
        );
    }

    /**
     * The attribute is the age of the range's lower bound at the query's now, like Query DSL's, not the length of the range.
     */
    public void testTimeRangeFilterFrom() {
        // A short range a week ago reads old data.
        Instant weekAgo = START.minus(Duration.ofDays(7));
        assertTimeRangeFilterFrom(weekAgo, weekAgo.plusSeconds(60), "7_days");
        // Ages at a threshold, or up to the tolerance past it, land in the bucket named after it.
        Instant fifteenMinutesAgo = START.minus(Duration.ofMinutes(15));
        Instant atTolerance = fifteenMinutesAgo.minusMillis(TimeRangeBucket.TELEMETRY_THRESHOLD_TOLERANCE.millis());
        assertTimeRangeFilterFrom(fifteenMinutesAgo, START, "15_minutes");
        assertTimeRangeFilterFrom(atTolerance, START, "15_minutes");
        assertTimeRangeFilterFrom(atTolerance.minusMillis(1), START, "1_hour");
        // Only the lower bound counts, a range without one has no age.
        assertTimeRangeFilterFrom(fifteenMinutesAgo, null, "15_minutes");
        assertTimeRangeFilterFrom(null, START, null);
        // A range in the future, and one far outside the epoch millisecond range, land in the first and last bucket.
        assertTimeRangeFilterFrom(START.plus(Duration.ofDays(1)), START.plus(Duration.ofDays(2)), "15_minutes");
        assertTimeRangeFilterFrom(Instant.MIN, START, "older_than_14_days");
    }

    private static void assertTimeRangeFilterFrom(@Nullable Instant from, @Nullable Instant to, @Nullable String expected) {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        RequestedTimeRange range = new RequestedTimeRange(from, to, START);
        record(new PlanTelemetryManager(registry), QuerySourceCommand.FROM, range, SUCCESS, millis(1));
        Measurement count = registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, QUERY_TOTAL).getFirst();
        assertThat(range.toString(), count.attributes().get(TIME_RANGE_FILTER_FROM), equalTo(expected));
    }

    private static void record(
        PlanTelemetryManager manager,
        QuerySourceCommand sourceCommand,
        @Nullable RequestedTimeRange range,
        QueryMetricsListener.Outcome outcome,
        TimeValue took
    ) {
        manager.recordQuery(PlanTelemetryManager.queryAttributes(sourceCommand, range), outcome, took);
    }

    private static void assertMeasurement(Measurement measurement, long value, Map<String, Object> attributes) {
        assertThat(measurement.getLong(), equalTo(value));
        assertThat(measurement.attributes(), equalTo(attributes));
    }

    private static RequestedTimeRange lastHours(int hours) {
        return new RequestedTimeRange(START.minus(Duration.ofHours(hours)), START, START);
    }

    private static TimeValue millis(long millis) {
        return TimeValue.timeValueMillis(millis);
    }
}
