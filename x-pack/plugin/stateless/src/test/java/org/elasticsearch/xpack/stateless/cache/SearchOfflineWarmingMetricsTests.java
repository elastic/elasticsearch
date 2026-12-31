/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.commits.BccUploadMetrics;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.stateless.cache.SearchRecoveryWarmingTestUtils.measurementsTotal;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class SearchOfflineWarmingMetricsTests extends ESTestCase {

    /// Checks that each blob is counted once at every stage of its life, including when it is dropped before it ever started, which
    /// is the stage that the tests of the warming service do not reach.
    public void testCountsABlobThroughItsLife() {
        final var registry = new RecordingMeterRegistry();
        final var metrics = new SearchOfflineWarmingMetrics(registry);
        final var attributes = bccSizeAttributes(randomLongBetween(1, ByteSizeValue.ofMb(64).getBytes()));

        metrics.blobEnqueued(attributes);
        assertThat(blobCounts(registry), equalTo(List.of(1L, 0L, 0L)));
        metrics.blobStarted(attributes);
        assertThat(blobCounts(registry), equalTo(List.of(0L, 1L, 0L)));
        metrics.blobDone(attributes);
        assertThat(blobCounts(registry), equalTo(List.of(0L, 0L, 1L)));

        // a blob that is dropped before it starts is no longer enqueued, and it is not counted as done
        metrics.blobEnqueued(attributes);
        assertThat(blobCounts(registry), equalTo(List.of(1L, 0L, 1L)));
        metrics.blobFailedBeforeStart(attributes);
        assertThat(blobCounts(registry), equalTo(List.of(0L, 0L, 1L)));

        // every change of every counter is broken down by the attributes of the blob
        final var expectedAttributes = List.of(attributes);
        assertThat(
            distinctAttributes(
                registry,
                InstrumentType.LONG_UP_DOWN_COUNTER,
                SearchOfflineWarmingMetrics.BCC_BLOBS_ENQUEUED_CURRENT_METRIC
            ),
            equalTo(expectedAttributes)
        );
        assertThat(
            distinctAttributes(registry, InstrumentType.LONG_UP_DOWN_COUNTER, SearchOfflineWarmingMetrics.BCC_BLOBS_RUNNING_CURRENT_METRIC),
            equalTo(expectedAttributes)
        );
        assertThat(
            distinctAttributes(registry, InstrumentType.LONG_COUNTER, SearchOfflineWarmingMetrics.BCC_BLOBS_DONE_TOTAL_METRIC),
            equalTo(expectedAttributes)
        );
    }

    public void testRecordsTheWarmingRatioAndTheRequestedBytesOfABlob() {
        final var registry = new RecordingMeterRegistry();
        final var metrics = new SearchOfflineWarmingMetrics(registry);
        final long blobSize = randomLongBetween(1, ByteSizeValue.ofMb(64).getBytes());
        final long requestedBytes = randomLongBetween(1, blobSize);
        final var attributes = bccSizeAttributes(blobSize);

        metrics.recordBlobWarmed(requestedBytes, blobSize, attributes);

        final var ratios = registry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, SearchOfflineWarmingMetrics.RATIO_METRIC);
        assertThat(ratios, hasSize(1));
        assertThat(ratios.getFirst().getDouble(), equalTo((double) requestedBytes / blobSize));
        assertThat(ratios.getFirst().attributes(), equalTo(attributes));

        final var bytes = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, SearchOfflineWarmingMetrics.REQUESTED_BYTES_TOTAL_METRIC);
        assertThat(bytes, hasSize(1));
        assertThat(bytes.getFirst().getLong(), equalTo(requestedBytes));
        assertThat(bytes.getFirst().attributes(), equalTo(attributes));
    }

    /// The attributes of a blob of `blobSize` bytes, as the warmer builds them: the size bucket of the blob.
    private static Map<String, Object> bccSizeAttributes(long blobSize) {
        return Map.of(BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY, BccUploadMetrics.bccSizeBucket(blobSize));
    }

    /// The distinct attributes of all the changes that were recorded for a metric.
    private static List<Map<String, Object>> distinctAttributes(RecordingMeterRegistry registry, InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name).stream().map(Measurement::attributes).distinct().toList();
    }

    /// The number of blobs currently enqueued, the number currently running and the total number done, in that order.
    private static List<Long> blobCounts(RecordingMeterRegistry registry) {
        return List.of(
            measurementsTotal(registry, InstrumentType.LONG_UP_DOWN_COUNTER, SearchOfflineWarmingMetrics.BCC_BLOBS_ENQUEUED_CURRENT_METRIC),
            measurementsTotal(registry, InstrumentType.LONG_UP_DOWN_COUNTER, SearchOfflineWarmingMetrics.BCC_BLOBS_RUNNING_CURRENT_METRIC),
            measurementsTotal(registry, InstrumentType.LONG_COUNTER, SearchOfflineWarmingMetrics.BCC_BLOBS_DONE_TOTAL_METRIC)
        );
    }
}
