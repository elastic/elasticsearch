/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlBucketEventCounter;

import java.util.Objects;
import java.util.concurrent.Semaphore;

/**
 * Builds the appropriate {@link DelayedDataDetector} implementation, with the appropriate settings, given the parameters.
 */
public class DelayedDataDetectorFactory {

    // There are eight 15min buckets in a two hour span, so matching that number as the fallback for very long buckets
    private static final int DEFAULT_NUMBER_OF_BUCKETS_TO_SPAN = 8;
    private static final long DEFAULT_CHECK_WINDOW_MS = 7_200_000L; // 2 hours in Milliseconds
    private static final long MAX_MEASURED_BUCKET_SPAN_MS = TimeValue.timeValueHours(1).millis();

    /**
     * This will build the appropriate detector given the parameters.
     *
     * If {@link DatafeedConfig#getDelayedDataCheckConfig()} is not `isEnabled()`, then a {@link NullDelayedDataDetector} is returned, which
     * does not do any checks, and only supplies an empty collection.
     *
     * @param job The {@link Job} object for the given `datafeedConfig`
     * @param datafeedConfig The {@link DatafeedConfig} for which to create the {@link DelayedDataDetector}
     * @param client The {@link Client} capable of taking action against the ES Cluster.
     * @param xContentRegistry The current NamedXContentRegistry with which to parse the query
     * @return A new {@link DelayedDataDetector}
     */
    public static DelayedDataDetector buildDetector(
        Job job,
        DatafeedConfig datafeedConfig,
        Client client,
        NamedXContentRegistry xContentRegistry
    ) {
        if (datafeedConfig.getDelayedDataCheckConfig().isEnabled()) {
            long window = validateAndCalculateWindowLength(
                job.getAnalysisConfig().getBucketSpan(),
                datafeedConfig.getDelayedDataCheckConfig().getCheckWindow()
            );
            long bucketSpan = job.getAnalysisConfig().getBucketSpan() == null ? 0 : job.getAnalysisConfig().getBucketSpan().millis();
            BucketEventCounter counter = buildCounter(job, datafeedConfig, bucketSpan, client, xContentRegistry);
            return new DatafeedDelayedDataDetector(bucketSpan, window, job.getId(), client, counter);
        } else {
            return new NullDelayedDataDetector();
        }
    }

    /**
     * Builds the measurement of the query delay that the missing data warning recommends. Returns {@code null} when the delayed data
     * check is disabled, and for bucket spans of 1 hour or more, which use the strict bound of the check only.
     * @param nodePermits the measurements that can run at the same time on this node
     */
    @Nullable
    public static QueryDelayMeasurement buildQueryDelayMeasurement(
        Job job,
        DatafeedConfig datafeedConfig,
        long frequencyMs,
        Client client,
        NamedXContentRegistry xContentRegistry,
        Semaphore nodePermits
    ) {
        TimeValue bucketSpan = job.getAnalysisConfig().getBucketSpan();
        if (datafeedConfig.getDelayedDataCheckConfig().isEnabled() == false
            || bucketSpan == null
            || bucketSpan.millis() >= MAX_MEASURED_BUCKET_SPAN_MS) {
            return null;
        }
        // The counter buckets by frequency, so that each young read counts the chunks of separate realtime searches.
        BucketEventCounter chunkCounter = buildCounter(job, datafeedConfig, frequencyMs, client, xContentRegistry);
        return new QueryDelayMeasurement(frequencyMs, chunkCounter, nodePermits);
    }

    private static BucketEventCounter buildCounter(
        Job job,
        DatafeedConfig datafeedConfig,
        long spanMs,
        Client client,
        NamedXContentRegistry xContentRegistry
    ) {
        if (datafeedConfig.getEsqlQuery() != null) {
            // An ES|QL datafeed has no indices or DSL query, so the DSL counter would fail on it.
            return new EsqlBucketEventCounter(
                job.getId(),
                spanMs,
                job.getDataDescription().getTimeField(),
                job.getAnalysisConfig().getSummaryCountFieldName(),
                datafeedConfig.getEsqlQuery(),
                datafeedConfig.getHeaders(),
                datafeedConfig.getProjectRouting(),
                client
            );
        }
        return new SearchBucketEventCounter(
            job.getId(),
            spanMs,
            job.getDataDescription().getTimeField(),
            datafeedConfig.getParsedQuery(xContentRegistry),
            datafeedConfig.getIndices().toArray(new String[0]),
            datafeedConfig.getIndicesOptions(),
            datafeedConfig.getRuntimeMappings(),
            client
        );
    }

    private static long validateAndCalculateWindowLength(TimeValue bucketSpan, TimeValue currentWindow) {
        if (bucketSpan == null) {
            return 0;
        }
        if (currentWindow == null) { // we should provide a good default as the user did not specify a window
            return Math.max(DEFAULT_CHECK_WINDOW_MS, DEFAULT_NUMBER_OF_BUCKETS_TO_SPAN * bucketSpan.millis());
        }
        if (currentWindow.compareTo(bucketSpan) < 0) {
            throw new IllegalArgumentException(
                Messages.getMessage(
                    Messages.DATAFEED_CONFIG_DELAYED_DATA_CHECK_TOO_SMALL,
                    currentWindow.getStringRep(),
                    bucketSpan.getStringRep()
                )
            );
        } else if (currentWindow.millis() > bucketSpan.millis() * DelayedDataCheckConfig.MAX_NUMBER_SPANABLE_BUCKETS) {
            throw new IllegalArgumentException(
                Messages.getMessage(
                    Messages.DATAFEED_CONFIG_DELAYED_DATA_CHECK_SPANS_TOO_MANY_BUCKETS,
                    currentWindow.getStringRep(),
                    bucketSpan.getStringRep()
                )
            );
        }
        return currentWindow.millis();
    }

    public static class BucketWithMissingData {

        private final long missingDocumentCount;
        private final long lateDocumentCount;
        private final Bucket bucket;
        @Nullable
        private final Long observedDelayMs;
        @Nullable
        private final Long delayBeforeRiseMs;

        public static BucketWithMissingData fromMissingAndBucket(long missingDocumentCount, Bucket bucket) {
            return new BucketWithMissingData(missingDocumentCount, missingDocumentCount, bucket, null, null);
        }

        /** A bucket without search-time counts: the whole gap counts as late. */
        public static BucketWithMissingData fromMissingAndBucket(long missingDocumentCount, Bucket bucket, @Nullable Long observedDelayMs) {
            return new BucketWithMissingData(missingDocumentCount, missingDocumentCount, bucket, observedDelayMs, null);
        }

        public static BucketWithMissingData fromMissingLateAndBucket(
            long missingDocumentCount,
            long lateDocumentCount,
            Bucket bucket,
            @Nullable Long observedDelayMs,
            @Nullable Long delayBeforeRiseMs
        ) {
            return new BucketWithMissingData(missingDocumentCount, lateDocumentCount, bucket, observedDelayMs, delayBeforeRiseMs);
        }

        private BucketWithMissingData(
            long missingDocumentCount,
            long lateDocumentCount,
            Bucket bucket,
            @Nullable Long observedDelayMs,
            @Nullable Long delayBeforeRiseMs
        ) {
            this.missingDocumentCount = missingDocumentCount;
            this.lateDocumentCount = lateDocumentCount;
            this.bucket = bucket;
            this.observedDelayMs = observedDelayMs;
            this.delayBeforeRiseMs = delayBeforeRiseMs;
        }

        public long getTimeStamp() {
            return bucket.getEpoch();
        }

        public Bucket getBucket() {
            return bucket;
        }

        public long getMissingDocumentCount() {
            return missingDocumentCount;
        }

        /**
         * Returns the part of the missing documents that became searchable after the datafeed searched the bucket. The rest is outside
         * the datafeed scope or was not analyzed by the job, and a later query delay does not recover it.
         */
        public long getLateDocumentCount() {
            return lateDocumentCount;
        }

        /**
         * Returns the time from the bucket end to the check that last saw its event count rise,
         * or {@code null} when no check since the detector started saw that rise.
         */
        @Nullable
        public Long getObservedDelayMs() {
            return observedDelayMs;
        }

        /**
         * Returns the time from the bucket end to the last check before the rise, which saw no rise, or {@code null} if no check
         * read the bucket before the rise. The late documents became searchable after it.
         */
        @Nullable
        public Long getDelayBeforeRiseMs() {
            return delayBeforeRiseMs;
        }

        @Override
        public boolean equals(Object other) {
            if (other == this) {
                return true;
            }

            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            BucketWithMissingData that = (BucketWithMissingData) other;

            return Objects.equals(that.bucket, bucket)
                && Objects.equals(that.missingDocumentCount, missingDocumentCount)
                && lateDocumentCount == that.lateDocumentCount
                && Objects.equals(that.observedDelayMs, observedDelayMs)
                && Objects.equals(that.delayBeforeRiseMs, delayBeforeRiseMs);
        }

        @Override
        public int hashCode() {
            return Objects.hash(bucket, missingDocumentCount, lateDocumentCount, observedDelayMs, delayBeforeRiseMs);
        }
    }

}
