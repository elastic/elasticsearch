/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.core5.pool.PoolStats;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LeaseOutcome;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.AVAILABLE_CONNECTIONS;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.EIS_POOL;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.EXTERNAL_POOL;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LEASED_CONNECTIONS;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LEASE_OUTCOME_ATTRIBUTE;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LEASE_TIME;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.MAX_ROUTE_CONNECTIONS;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.MAX_TOTAL_CONNECTIONS;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.PENDING_CONNECTIONS;
import static org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.POOL_ATTRIBUTE;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

public class HttpConnectionPoolMetricsTests extends ESTestCase {

    private static final List<String> GAUGES = List.of(
        LEASED_CONNECTIONS,
        PENDING_CONNECTIONS,
        AVAILABLE_CONNECTIONS,
        MAX_TOTAL_CONNECTIONS,
        MAX_ROUTE_CONNECTIONS
    );
    private static final Map<String, Object> CONSTANT_ATTRIBUTES = Map.of("es_stack_version", "9.9.9", "es_deployment_type", "hosted");

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();

    public void testGauges_ReportEveryRegisteredPool() {
        try (var metrics = new HttpConnectionPoolMetrics(meterRegistry, CONSTANT_ATTRIBUTES)) {
            metrics.register(EXTERNAL_POOL, () -> new PoolStats(1, 2, 3, 50), () -> 50, () -> 20);
            metrics.register(EIS_POOL, () -> new PoolStats(20, 80, 0, 500), () -> 500, () -> 200);

            meterRegistry.getRecorder().collect();

            assertGauge(LEASED_CONNECTIONS, measurement(1, EXTERNAL_POOL), measurement(20, EIS_POOL));
            assertGauge(PENDING_CONNECTIONS, measurement(2, EXTERNAL_POOL), measurement(80, EIS_POOL));
            assertGauge(AVAILABLE_CONNECTIONS, measurement(3, EXTERNAL_POOL), measurement(0, EIS_POOL));
            assertGauge(MAX_TOTAL_CONNECTIONS, measurement(50, EXTERNAL_POOL), measurement(500, EIS_POOL));
            assertGauge(MAX_ROUTE_CONNECTIONS, measurement(20, EXTERNAL_POOL), measurement(200, EIS_POOL));
        }
    }

    public void testGauges_DoNotReportAPoolAfterItsRegistrationIsClosed() {
        try (var metrics = new HttpConnectionPoolMetrics(meterRegistry, CONSTANT_ATTRIBUTES)) {
            metrics.register(EXTERNAL_POOL, () -> new PoolStats(1, 0, 0, 50), () -> 50, () -> 20);
            var eisRegistration = metrics.register(
                EIS_POOL,
                () -> { throw new AssertionError("the closed pool must not be read"); },
                () -> {
                    throw new AssertionError("the closed pool must not be read");
                },
                () -> { throw new AssertionError("the closed pool must not be read"); }
            );

            eisRegistration.close();
            meterRegistry.getRecorder().collect();

            assertGauge(LEASED_CONNECTIONS, measurement(1, EXTERNAL_POOL));
            assertGauge(MAX_TOTAL_CONNECTIONS, measurement(50, EXTERNAL_POOL));
            assertGauge(MAX_ROUTE_CONNECTIONS, measurement(20, EXTERNAL_POOL));
        }
    }

    public void testRegister_FailsForAPoolThatIsAlreadyRegistered() {
        try (var metrics = new HttpConnectionPoolMetrics(meterRegistry, CONSTANT_ATTRIBUTES)) {
            metrics.register(EIS_POOL, () -> new PoolStats(1, 0, 0, 50), () -> 50, () -> 20);

            var exception = expectThrows(
                IllegalStateException.class,
                () -> metrics.register(EIS_POOL, () -> new PoolStats(2, 0, 0, 50), () -> 50, () -> 20)
            );
            assertThat(exception.getMessage(), containsString("[" + EIS_POOL + "] is already registered"));

            meterRegistry.getRecorder().collect();
            assertGauge(LEASED_CONNECTIONS, measurement(1, EIS_POOL));
        }
    }

    public void testRecord_AddsThePoolAndTheOutcomeToTheLeaseTime() {
        try (var metrics = new HttpConnectionPoolMetrics(meterRegistry, CONSTANT_ATTRIBUTES)) {
            var external = metrics.register(EXTERNAL_POOL, () -> new PoolStats(0, 0, 0, 50), () -> 50, () -> 20);
            var eis = metrics.register(EIS_POOL, () -> new PoolStats(0, 0, 0, 50), () -> 50, () -> 20);

            external.record(LeaseOutcome.LEASED, 3);
            eis.record(LeaseOutcome.LEASED, 2_000);
            eis.record(LeaseOutcome.FAILED, 4_000);
            eis.record(LeaseOutcome.CANCELLED, 30_000);

            assertThat(
                meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_HISTOGRAM, LEASE_TIME),
                contains(
                    leaseMeasurement(3, EXTERNAL_POOL, "leased"),
                    leaseMeasurement(2_000, EIS_POOL, "leased"),
                    leaseMeasurement(4_000, EIS_POOL, "failed"),
                    leaseMeasurement(30_000, EIS_POOL, "cancelled")
                )
            );
        }
    }

    public void testClose_RemovesTheGaugesAndIsIdempotent() {
        var metrics = new HttpConnectionPoolMetrics(meterRegistry, CONSTANT_ATTRIBUTES);
        metrics.register(EIS_POOL, () -> new PoolStats(1, 0, 0, 50), () -> 50, () -> 20);
        assertThat(meterRegistry.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_GAUGE), containsInAnyOrder(GAUGES.toArray()));

        metrics.close();
        metrics.close();

        assertThat(meterRegistry.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_GAUGE), empty());
    }

    private void assertGauge(String name, Measurement... expected) {
        var measurements = meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, name);
        assertThat(name, measurements, hasSize(expected.length));
        assertThat(name, measurements, containsInAnyOrder(expected));
    }

    private static Measurement measurement(long value, String pool) {
        var attributes = new HashMap<>(CONSTANT_ATTRIBUTES);
        attributes.put(POOL_ATTRIBUTE, pool);
        return new Measurement(value, attributes, false);
    }

    private static Measurement leaseMeasurement(long value, String pool, String outcome) {
        var attributes = new HashMap<>(CONSTANT_ATTRIBUTES);
        attributes.put(POOL_ATTRIBUTE, pool);
        attributes.put(LEASE_OUTCOME_ATTRIBUTE, outcome);
        return new Measurement(value, attributes, false);
    }
}
