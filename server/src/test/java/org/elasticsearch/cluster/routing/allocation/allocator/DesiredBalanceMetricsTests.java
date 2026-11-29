/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.allocator;

import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceMetrics.AllocationStats;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceStatsTests.randomDesiredBalanceStats;
import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

public class DesiredBalanceMetricsTests extends ESTestCase {

    public void testZeroAllMetrics() {
        DesiredBalanceMetrics metrics = new DesiredBalanceMetrics(MeterRegistry.NOOP);
        long unassignedShards = randomNonNegativeLong();
        long totalAllocations = randomNonNegativeLong();
        long undesiredAllocations = randomNonNegativeLong();
        final var desiredBalanceStats = randomDesiredBalanceStats();
        metrics.updateMetrics(
            new AllocationStats(unassignedShards, totalAllocations, undesiredAllocations),
            Map.of(),
            Map.of(),
            desiredBalanceStats
        );
        assertEquals(totalAllocations, metrics.totalAllocations());
        assertEquals(unassignedShards, metrics.unassignedShards());
        assertEquals(undesiredAllocations, metrics.undesiredAllocations());
        assertSame(desiredBalanceStats, metrics.desiredBalanceStats());
        metrics.zeroAllMetrics();
        assertEquals(0, metrics.totalAllocations());
        assertEquals(0, metrics.unassignedShards());
        assertEquals(0, metrics.undesiredAllocations());
        assertSame(desiredBalanceStats, metrics.desiredBalanceStats()); // not zeroed out
    }

    public void testComputationHistogramsAreAttributedWithFinishReason() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        DesiredBalanceMetrics metrics = new DesiredBalanceMetrics(meterRegistry);
        final var reason = randomFrom(DesiredBalance.ComputationFinishReason.values());
        final long duration = randomNonNegativeInt();
        final long iterations = randomNonNegativeInt();
        final long shardMoves = randomNonNegativeInt();

        metrics.recordComputation(reason, duration, iterations, shardMoves);

        final var expectedAttributes = Map.<String, Object>of(
            DesiredBalanceMetrics.COMPUTATION_REASON_ATTRIBUTE,
            reason.name().toLowerCase(Locale.ROOT)
        );
        final var recorder = meterRegistry.getRecorder();
        for (var expected : Map.of(
            DesiredBalanceMetrics.COMPUTATION_DURATION_HISTOGRAM_METRIC_NAME,
            duration,
            DesiredBalanceMetrics.COMPUTATION_ITERATIONS_HISTOGRAM_METRIC_NAME,
            iterations,
            DesiredBalanceMetrics.COMPUTATION_SHARD_MOVES_HISTOGRAM_METRIC_NAME,
            shardMoves
        ).entrySet()) {
            final var measurements = recorder.getMeasurements(InstrumentType.LONG_HISTOGRAM, expected.getKey());
            assertThat(measurements, hasSize(1));
            assertEquals(expected.getValue().longValue(), measurements.getFirst().getLong());
            assertEquals(expectedAttributes, measurements.getFirst().attributes());
        }
    }

    public void testMetricsAreOnlyPublishedWhenNodeIsMaster() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        DesiredBalanceMetrics metrics = new DesiredBalanceMetrics(meterRegistry);

        long unassignedShards = randomNonNegativeLong();
        long totalAllocations = randomLongBetween(100, 10000000);
        long undesiredAllocations = randomLongBetween(0, totalAllocations);
        DesiredBalanceStats desiredBalanceStats = randomDesiredBalanceStats();
        metrics.updateMetrics(
            new AllocationStats(unassignedShards, totalAllocations, undesiredAllocations),
            Map.of(),
            Map.of(),
            desiredBalanceStats
        );

        // Collect when not master
        meterRegistry.getRecorder().collect();
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.UNDESIRED_ALLOCATION_COUNT_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.TOTAL_SHARDS_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.UNASSIGNED_SHARDS_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_ASYNC_GAUGE, DesiredBalanceMetrics.UNDESIRED_ALLOCATION_RATIO_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.COMPUTATIONS_SUBMITTED_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.COMPUTATIONS_EXECUTED_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.COMPUTATIONS_CONVERGED_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.COMPUTATIONS_ITERATIONS_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.COMPUTATIONS_TIME_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.RECONCILIATIONS_TIME_METRIC_NAME),
            empty()
        );

        // Collect when master
        metrics.setNodeIsMaster(true);
        meterRegistry.getRecorder().collect();
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.UNDESIRED_ALLOCATION_COUNT_METRIC_NAME),
            measures(undesiredAllocations)
        );
        assertThat(
            meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.TOTAL_SHARDS_METRIC_NAME),
            measures(totalAllocations)
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.UNASSIGNED_SHARDS_METRIC_NAME),
            measures(unassignedShards)
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_ASYNC_GAUGE, DesiredBalanceMetrics.UNDESIRED_ALLOCATION_RATIO_METRIC_NAME),
            measures((double) undesiredAllocations / totalAllocations)
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.COMPUTATIONS_SUBMITTED_METRIC_NAME),
            measures(desiredBalanceStats.computationSubmitted())
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.COMPUTATIONS_EXECUTED_METRIC_NAME),
            measures(desiredBalanceStats.computationExecuted())
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.COMPUTATIONS_CONVERGED_METRIC_NAME),
            measures(desiredBalanceStats.computationConverged())
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.COMPUTATIONS_ITERATIONS_METRIC_NAME),
            measures(desiredBalanceStats.computationIterations())
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.COMPUTATIONS_TIME_METRIC_NAME),
            measures(desiredBalanceStats.cumulativeComputationTime())
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, DesiredBalanceMetrics.RECONCILIATIONS_TIME_METRIC_NAME),
            measures(desiredBalanceStats.cumulativeReconciliationTime())
        );
    }

    public void testUndesiredAllocationRatioIsZeroWhenTotalShardsIsZero() {
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        DesiredBalanceMetrics metrics = new DesiredBalanceMetrics(meterRegistry);
        long unassignedShards = randomNonNegativeLong();
        metrics.updateMetrics(new AllocationStats(unassignedShards, 0, 0), Map.of(), Map.of(), DesiredBalanceStats.ZERO);

        metrics.setNodeIsMaster(true);
        meterRegistry.getRecorder().collect();
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_ASYNC_GAUGE, DesiredBalanceMetrics.UNDESIRED_ALLOCATION_RATIO_METRIC_NAME),
            measures(0.0d)
        );
    }
}
