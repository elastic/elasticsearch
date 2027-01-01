/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.BYTES_SENT_HISTOGRAM;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.MAX_BYTES_SET;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.MAX_ROWS_SET;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.REQUESTS_TOTAL;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.RESPONSE_DURATION_HISTOGRAM;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.ROWS_SENT_HISTOGRAM;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.STORE;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.TERMINATION;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class StreamMetricsTests extends ESTestCase {

    public void testRecordResponse() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        metrics.recordResponse("none", StreamMetrics.Termination.LIMIT_ROWS, true, false, 1_000, 4_096, 250, 12);

        Map<String, Object> byStore = Map.of(STORE, "none");
        Map<String, Object> byTermination = Map.of(STORE, "none", TERMINATION, "limit_rows");
        assertMeasurement(
            only(registry, InstrumentType.LONG_COUNTER, REQUESTS_TOTAL),
            1,
            Map.of(STORE, "none", TERMINATION, "limit_rows", MAX_ROWS_SET, true, MAX_BYTES_SET, false)
        );
        assertMeasurement(only(registry, InstrumentType.LONG_HISTOGRAM, TIME_TO_FIRST_ROW_HISTOGRAM), 12, byStore);
        assertMeasurement(only(registry, InstrumentType.LONG_HISTOGRAM, RESPONSE_DURATION_HISTOGRAM), 250, byTermination);
        assertMeasurement(only(registry, InstrumentType.LONG_HISTOGRAM, ROWS_SENT_HISTOGRAM), 1_000, byTermination);
        assertMeasurement(only(registry, InstrumentType.LONG_HISTOGRAM, BYTES_SENT_HISTOGRAM), 4_096, byTermination);
    }

    /** A response that sent no rows is still counted, and still has a duration, but it has no time to first row. */
    public void testNoTimeToFirstRowForAResponseWithoutRows() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        metrics.recordResponse("none", StreamMetrics.Termination.COMPLETED, false, false, 0, 100, 5, -1);

        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, TIME_TO_FIRST_ROW_HISTOGRAM), empty());
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, REQUESTS_TOTAL), hasSize(1));
        assertMeasurement(
            only(registry, InstrumentType.LONG_HISTOGRAM, RESPONSE_DURATION_HISTOGRAM),
            5,
            Map.of(STORE, "none", TERMINATION, "completed")
        );
        assertMeasurement(
            only(registry, InstrumentType.LONG_HISTOGRAM, ROWS_SENT_HISTOGRAM),
            0,
            Map.of(STORE, "none", TERMINATION, "completed")
        );
    }

    /** A time to first row of zero is a real sample, not a missing one. */
    public void testZeroTimeToFirstRowIsRecorded() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        new StreamMetrics(registry).recordResponse("none", StreamMetrics.Termination.COMPLETED, false, false, 1, 10, 0, 0);

        assertMeasurement(only(registry, InstrumentType.LONG_HISTOGRAM, TIME_TO_FIRST_ROW_HISTOGRAM), 0, Map.of(STORE, "none"));
    }

    public void testEveryTerminationIsCountedUnderItsOwnName() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        for (StreamMetrics.Termination termination : StreamMetrics.Termination.values()) {
            metrics.recordResponse("none", termination, false, false, 0, 0, 0, -1);
        }

        List<Measurement> counts = registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, REQUESTS_TOTAL);
        assertThat(counts, hasSize(StreamMetrics.Termination.values().length));
        for (int i = 0; i < counts.size(); i++) {
            assertThat(counts.get(i).attributes().get(TERMINATION), equalTo(StreamMetrics.Termination.values()[i].toString()));
        }
    }

    /** These names are what dashboards and alerts key on, so they must not change by accident. */
    public void testTerminationNames() {
        assertThat(StreamMetrics.Termination.COMPLETED.toString(), equalTo("completed"));
        assertThat(StreamMetrics.Termination.FAILED.toString(), equalTo("failed"));
        assertThat(StreamMetrics.Termination.LIMIT_ROWS.toString(), equalTo("limit_rows"));
        assertThat(StreamMetrics.Termination.LIMIT_BYTES.toString(), equalTo("limit_bytes"));
        assertThat(StreamMetrics.Termination.CLIENT_CLOSED.toString(), equalTo("client_closed"));
    }

    /** The store mode is an attribute, not part of any name, so the stored modes can be added without new metrics. */
    public void testTheStoreModeIsAnAttribute() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        metrics.recordResponse("none", StreamMetrics.Termination.COMPLETED, false, false, 1, 1, 1, 1);
        metrics.recordResponse("overflow", StreamMetrics.Termination.COMPLETED, false, false, 1, 1, 1, 1);

        List<Measurement> counts = registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, REQUESTS_TOTAL);
        assertThat(counts, hasSize(2));
        assertThat(counts.get(0).attributes().get(STORE), equalTo("none"));
        assertThat(counts.get(1).attributes().get(STORE), equalTo("overflow"));
    }

    public void testNoopRecordsNothingAndDoesNotFail() {
        StreamMetrics.NOOP.recordResponse("none", StreamMetrics.Termination.FAILED, true, true, 1, 1, 1, 1);
    }

    /** The names are written out: they are what dashboards and alerts key on, so they must not change by accident. */
    public void testRecordReaped() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        metrics.recordReaped(3, 2, 5);

        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, "es.esql.stream.reaper.deleted.total"), 3, Map.of());
        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, "es.esql.stream.reaper.failures.total"), 2, Map.of());
        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, "es.esql.stream.reaper.swept.total"), 5, Map.of());
    }

    /** A run without removed streams adds nothing to its counter, and the same goes for failed and swept streams. */
    public void testRecordReapedCountsOnlyWhatARunDid() {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        StreamMetrics metrics = new StreamMetrics(registry);

        metrics.recordReaped(0, 0, 0);
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_SWEPT_TOTAL), empty());
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_DELETED_TOTAL), empty());
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_FAILURES_TOTAL), empty());

        metrics.recordReaped(0, 2, 0);
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_SWEPT_TOTAL), empty());
        assertThat(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_DELETED_TOTAL), empty());
        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_FAILURES_TOTAL), 2, Map.of());

        metrics.recordReaped(4, 0, 0);
        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_DELETED_TOTAL), 4, Map.of());
        assertMeasurement(only(registry, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_FAILURES_TOTAL), 2, Map.of());
    }

    /**
     * The reaper records at the end of a run, where an exception would keep the run from completing. A counter that fails does not
     * lose what the others count.
     */
    public void testRecordReapedWithACounterThatThrows() {
        RecordingMeterRegistry deletedThrows = withCounterThatThrows(StreamMetrics.REAPER_DELETED_TOTAL);
        new StreamMetrics(deletedThrows).recordReaped(3, 2, 5);
        assertMeasurement(only(deletedThrows, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_FAILURES_TOTAL), 2, Map.of());
        assertMeasurement(only(deletedThrows, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_SWEPT_TOTAL), 5, Map.of());

        RecordingMeterRegistry failuresThrows = withCounterThatThrows(StreamMetrics.REAPER_FAILURES_TOTAL);
        new StreamMetrics(failuresThrows).recordReaped(3, 2, 5);
        assertMeasurement(only(failuresThrows, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_DELETED_TOTAL), 3, Map.of());
        assertMeasurement(only(failuresThrows, InstrumentType.LONG_COUNTER, StreamMetrics.REAPER_SWEPT_TOTAL), 5, Map.of());
    }

    /** The real registry, but the counter {@code broken} fails as that of a broken meter would. */
    private static RecordingMeterRegistry withCounterThatThrows(String broken) {
        return new RecordingMeterRegistry() {
            @Override
            protected LongCounter buildLongCounter(String name, String description, String unit) {
                if (name.equals(broken) == false) {
                    return super.buildLongCounter(name, description, unit);
                }
                return new LongCounter() {
                    @Override
                    public String getName() {
                        return name;
                    }

                    @Override
                    public void increment() {
                        throw new IllegalStateException("simulated failure of [" + name + "]");
                    }

                    @Override
                    public void incrementBy(long inc) {
                        throw new IllegalStateException("simulated failure of [" + name + "]");
                    }

                    @Override
                    public void incrementBy(long inc, Map<String, Object> attributes) {
                        throw new IllegalStateException("simulated failure of [" + name + "]");
                    }
                };
            }
        };
    }

    private static Measurement only(RecordingMeterRegistry registry, InstrumentType type, String name) {
        List<Measurement> measurements = registry.getRecorder().getMeasurements(type, name);
        assertThat(name, measurements, hasSize(1));
        return measurements.getFirst();
    }

    private static void assertMeasurement(Measurement measurement, long value, Map<String, Object> attributes) {
        assertThat(measurement.getLong(), equalTo(value));
        assertThat(measurement.attributes(), equalTo(attributes));
    }
}
