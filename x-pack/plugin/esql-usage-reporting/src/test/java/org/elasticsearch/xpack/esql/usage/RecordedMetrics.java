/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;

import java.time.Clock;
import java.util.List;
import java.util.Map;

/**
 * A real {@link UsageReportingMetrics} over a {@link RecordingMeterRegistry}, with readers for what was recorded. The recording
 * registry is the node's own test double for the {@code MeterRegistry}, so the instruments are the real ones and nothing is mocked.
 */
final class RecordedMetrics {

    final RecordingMeterRegistry registry = new RecordingMeterRegistry();
    final UsageReportingMetrics metrics;

    RecordedMetrics(Clock clock) {
        this.metrics = new UsageReportingMetrics(registry, clock);
    }

    /** The sum of a counter over the measurements whose attributes are {@code attributes}. */
    long counter(String name, Map<String, Object> attributes) {
        return sum(registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, name), attributes);
    }

    /** The sum of a counter over all its attributes. */
    long counter(String name) {
        return registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, name).stream().mapToLong(Measurement::getLong).sum();
    }

    /** The values recorded by a histogram. */
    List<Long> histogram(String name) {
        return registry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, name).stream().map(Measurement::getLong).toList();
    }

    /** Runs the callbacks of the asynchronous instruments once and returns the last measurement of a gauge. */
    long gauge(String name) {
        registry.getRecorder().resetCalls();
        registry.getRecorder().collect();
        List<Measurement> measurements = registry.getRecorder().getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, name);
        if (measurements.size() != 1) {
            throw new AssertionError("expected one measurement of [" + name + "] but got " + measurements);
        }
        return measurements.get(0).getLong();
    }

    /** Runs the callbacks and returns the value of an asynchronous counter for the attributes. */
    long asyncCounter(String name, Map<String, Object> attributes) {
        registry.getRecorder().resetCalls();
        registry.getRecorder().collect();
        return sum(registry.getRecorder().getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, name), attributes);
    }

    List<String> registeredAsync() {
        List<String> names = registry.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_GAUGE);
        names.addAll(registry.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_COUNTER));
        return names;
    }

    private static long sum(List<Measurement> measurements, Map<String, Object> attributes) {
        return measurements.stream().filter(m -> m.attributes().equals(attributes)).mapToLong(Measurement::getLong).sum();
    }
}
