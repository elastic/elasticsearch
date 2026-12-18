/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation.allocator;

import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceMetrics.AllocationStats;
import org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceMetrics.RoleAllocationStats;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.routing.allocation.allocator.DesiredBalanceStatsTests.randomDesiredBalanceStats;
import static org.elasticsearch.telemetry.RecordingMeterRegistry.measures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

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

    public void testShardsWithExhaustedRetriesMetrics() {
        final var meterRegistry = new RecordingMeterRegistry();
        final var nowMillis = new AtomicLong(randomLongBetween(0, Long.MAX_VALUE / 2));
        final var metrics = new DesiredBalanceMetrics(meterRegistry, nowMillis::get);
        final long searchShards = randomLongBetween(1, 100);
        final long oldestUnassignedTimeMillis = nowMillis.get() - randomLongBetween(0, TimeValue.timeValueDays(1).millis());
        metrics.updateMetrics(
            new AllocationStats(
                0,
                Map.of(
                    ShardRouting.Role.INDEX_ONLY,
                    new RoleAllocationStats(randomNonNegativeLong(), 0),
                    ShardRouting.Role.SEARCH_ONLY,
                    new RoleAllocationStats(randomNonNegativeLong(), 0, searchShards, oldestUnassignedTimeMillis)
                )
            ),
            Map.of(),
            Map.of(),
            DesiredBalanceStats.ZERO
        );

        // not published when not master
        meterRegistry.getRecorder().collect();
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_MAX_AGE_METRIC_NAME),
            empty()
        );

        // roles without stuck copies report zero and no age
        metrics.setNodeIsMaster(true);
        final long elapsedMillis = randomLongBetween(0, TimeValue.timeValueHours(12).millis());
        nowMillis.addAndGet(elapsedMillis);
        meterRegistry.getRecorder().collect();
        assertThat(
            valuesByRole(meterRegistry, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_METRIC_NAME),
            equalTo(Map.of(ShardRouting.Role.INDEX_ONLY.name(), 0L, ShardRouting.Role.SEARCH_ONLY.name(), searchShards))
        );
        assertThat(
            valuesByRole(meterRegistry, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_MAX_AGE_METRIC_NAME),
            equalTo(Map.of(ShardRouting.Role.SEARCH_ONLY.name(), nowMillis.get() - oldestUnassignedTimeMillis))
        );

        meterRegistry.getRecorder().resetCalls();
        metrics.zeroAllMetrics();
        meterRegistry.getRecorder().collect();
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_METRIC_NAME),
            empty()
        );
        assertThat(
            meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_MAX_AGE_METRIC_NAME),
            empty()
        );
    }

    public void testShardsWithExhaustedRetriesMaxAgeIsCappedAtZero() {
        final var meterRegistry = new RecordingMeterRegistry();
        final long nowMillis = randomLongBetween(0, Long.MAX_VALUE / 2);
        final var metrics = new DesiredBalanceMetrics(meterRegistry, () -> nowMillis);
        // e.g. the copy failed on a previous master whose clock was ahead
        final long oldestUnassignedTimeMillis = nowMillis + randomLongBetween(1, TimeValue.timeValueMinutes(1).millis());
        metrics.updateMetrics(
            new AllocationStats(
                0,
                Map.of(ShardRouting.Role.DEFAULT, new RoleAllocationStats(randomNonNegativeLong(), 0, 1, oldestUnassignedTimeMillis))
            ),
            Map.of(),
            Map.of(),
            DesiredBalanceStats.ZERO
        );
        metrics.setNodeIsMaster(true);
        meterRegistry.getRecorder().collect();
        assertThat(
            valuesByRole(meterRegistry, DesiredBalanceMetrics.SHARDS_WITH_EXHAUSTED_RETRIES_MAX_AGE_METRIC_NAME),
            equalTo(Map.of(ShardRouting.Role.DEFAULT.name(), 0L))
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

    private static Map<Object, Long> valuesByRole(RecordingMeterRegistry meterRegistry, String metricName) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_ASYNC_GAUGE, metricName)
            .stream()
            .collect(Collectors.toMap(m -> m.attributes().get(DesiredBalanceMetrics.SHARD_ROLE_ATTRIBUTE), Measurement::getLong));
    }
}
