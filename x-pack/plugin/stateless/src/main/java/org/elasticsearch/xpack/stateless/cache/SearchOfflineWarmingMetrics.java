/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.telemetry.metric.DoubleHistogram;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongUpDownCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.xpack.stateless.commits.BccUploadMetrics;

import java.util.List;
import java.util.Map;

/// Metrics describing the progress of the offline warming of a search shard, which warms one byte range of each blob of the shard.
///
/// All the metrics are broken down by the [BccUploadMetrics#BCC_SIZE_ATTRIBUTE_KEY] size bucket of the blob, which the caller passes
/// in as `bccSizeAttributes`.
///
/// The blob counters track a blob through its life, so each blob should go through one of these sequences of calls:
/// - [#blobEnqueued], [#blobStarted], then [#blobDone], or
/// - [#blobEnqueued], then [#blobFailedBeforeStart] if the blob never got to start.
///
/// This keeps the paired changes of the counters in one place, so that no blob is left counted as enqueued or running.
public class SearchOfflineWarmingMetrics {

    /// How much of a blob was warmed, as a ratio between 0.0 and 1.0 of the size of the blob.
    public static final String RATIO_METRIC = "es.blob_cache_warming.ratio.histogram";

    /// The total length of the byte ranges that were requested to be warmed.
    public static final String REQUESTED_BYTES_TOTAL_METRIC = "es.blob_cache_warming.requested_bytes.total";

    /// The number of blobs that wait to be picked up by the warming executor.
    public static final String BCC_BLOBS_ENQUEUED_CURRENT_METRIC = "es.blob_cache_warming.bcc_blobs.enqueued.current";

    /// The number of blobs that are being warmed.
    public static final String BCC_BLOBS_RUNNING_CURRENT_METRIC = "es.blob_cache_warming.bcc_blobs.running.current";

    /// The total number of blobs that are done, including the cancelled ones.
    public static final String BCC_BLOBS_DONE_TOTAL_METRIC = "es.blob_cache_warming.bcc_blobs.done.total";

    private final DoubleHistogram warmingRatioHistogram;
    private final LongCounter requestedBytesCounter;
    private final LongUpDownCounter enqueuedBlobsCounter;
    private final LongUpDownCounter runningBlobsCounter;
    private final LongCounter doneBlobsCounter;

    SearchOfflineWarmingMetrics(MeterRegistry registry) {
        this.warmingRatioHistogram = registry.registerDoubleHistogram(
            RATIO_METRIC,
            "The warming ratio (between 0.0 and 1.0) of bcc blobs, broken down by the ["
                + BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY
                + "] size bucket",
            "1",
            List.of(0.0, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 1.0)
        );
        this.requestedBytesCounter = registry.registerLongCounter(
            REQUESTED_BYTES_TOTAL_METRIC,
            "Total byte range length requested for offline blob cache warming, broken down by the ["
                + BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY
                + "] size bucket",
            "bytes"
        );
        this.enqueuedBlobsCounter = registry.registerLongUpDownCounter(
            BCC_BLOBS_ENQUEUED_CURRENT_METRIC,
            "Number of BCC blobs currently enqueued for warming, waiting to be picked up by the warming executor",
            "count"
        );
        this.runningBlobsCounter = registry.registerLongUpDownCounter(
            BCC_BLOBS_RUNNING_CURRENT_METRIC,
            "Number of BCC blobs currently warming (picked up by the executor but not yet warmed to the desired ratio), "
                + "including the ones whose regions are waiting to be fetched",
            "count"
        );
        this.doneBlobsCounter = registry.registerLongCounter(
            BCC_BLOBS_DONE_TOTAL_METRIC,
            "Total number of BCC blobs warmed (includes cancelled tasks)",
            "count"
        );
    }

    /// Records that the first `requestedBytes` of a blob of `blobSize` bytes were warmed.
    void recordBlobWarmed(long requestedBytes, long blobSize, Map<String, Object> bccSizeAttributes) {
        assert blobSize > 0 ;
        warmingRatioHistogram.record((double) requestedBytes / blobSize, bccSizeAttributes);
        requestedBytesCounter.incrementBy(requestedBytes, bccSizeAttributes);
    }

    /// Records a blob that is waiting to be picked up by the warming executor.
    void blobEnqueued(Map<String, Object> bccSizeAttributes) {
        enqueuedBlobsCounter.add(1, bccSizeAttributes);
    }

    /// Records that the warming executor picked up an enqueued blob, which now runs until [#blobDone].
    void blobStarted(Map<String, Object> bccSizeAttributes) {
        runningBlobsCounter.add(1, bccSizeAttributes);
        enqueuedBlobsCounter.add(-1, bccSizeAttributes);
    }

    /// Records that a blob that [started][#blobStarted] is done, whether it was warmed, failed or was cancelled.
    void blobDone(Map<String, Object> bccSizeAttributes) {
        runningBlobsCounter.add(-1, bccSizeAttributes);
        doneBlobsCounter.incrementBy(1, bccSizeAttributes);
    }

    /// Records that an enqueued blob was dropped, for example because the executor rejected it, before it ever [started][#blobStarted].
    void blobFailedBeforeStart(Map<String, Object> bccSizeAttributes) {
        enqueuedBlobsCounter.add(-1, bccSizeAttributes);
    }
}
