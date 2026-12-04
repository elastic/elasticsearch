/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ElasticsearchWrapperException;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentElasticsearchExtension;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.action.util.PageParams;
import org.elasticsearch.xpack.core.ml.action.FlushJobAction;
import org.elasticsearch.xpack.core.ml.action.GetBucketsAction;
import org.elasticsearch.xpack.core.ml.action.GetJobsStatsAction;
import org.elasticsearch.xpack.core.ml.action.PersistJobAction;
import org.elasticsearch.xpack.core.ml.action.PostDataAction;
import org.elasticsearch.xpack.core.ml.annotations.Annotation;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.core.ml.job.process.autodetect.state.DataCounts;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.core.security.user.InternalUsers;
import org.elasticsearch.xpack.ml.annotations.AnnotationPersister;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetector;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorUtils;
import org.elasticsearch.xpack.ml.datafeed.extractor.DatafeedFieldConflictDiagnostics;
import org.elasticsearch.xpack.ml.datafeed.extractor.DatafeedFieldConflictTracker;
import org.elasticsearch.xpack.ml.datafeed.extractor.chunked.ChunkedDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlPayload;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlResult;
import org.elasticsearch.xpack.ml.datafeed.extractor.scroll.ScrollDataExtractorFactory;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.core.ClientHelper.ML_ORIGIN;

class DatafeedJob {

    private static final Logger LOGGER = LogManager.getLogger(DatafeedJob.class);
    private static final int NEXT_TASK_DELAY_MS = 100;
    private static final long INCOMPLETE_CHUNK_AUDIT_INTERVAL_MS = TimeValue.timeValueHours(24).millis();
    private static final long NO_INCOMPLETE_CHUNK_AUDIT = -1L;
    private static final long NO_RESUME_CAP = -1L;
    private static final long NO_NEXT_BATCH = -1L;

    private final AnomalyDetectionAuditor auditor;
    private final AnnotationPersister annotationPersister;
    private final String datafeedId;
    @Nullable
    private final String projectRouting;
    private final String jobId;
    @Nullable
    private final String cloudCredentialId;
    private final DataDescription dataDescription;
    private final long frequencyMs;
    private final long queryDelayMs;
    private final Client client;
    private final DataExtractorFactory dataExtractorFactory;
    private final DatafeedTimingStatsReporter timingStatsReporter;
    private final Supplier<Long> currentTimeSupplier;
    private final DelayedDataDetector delayedDataDetector;
    private final Integer maxEmptySearches;
    private final Integer maxConsecutiveExtractionFailures;
    private final long delayedDataCheckFreq;
    private final CrossClusterSearchStats crossClusterSearchStats;
    private final DatafeedFieldConflictTracker fieldConflictTracker = new DatafeedFieldConflictTracker();
    private final boolean skipLongEmptyGaps;
    private final long bucketSpanMs;
    private final long latencyMs;

    private volatile long lookbackStartTimeMs;
    private volatile long latestFinalBucketEndTimeMs;
    private volatile long lastDataCheckTimeMs;
    private volatile Tuple<String, Annotation> lastDataCheckAnnotationWithId;
    private volatile Long lastEndTimeMs;
    private final LongUnaryOperator lastEndTimeForRecord;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private volatile boolean isIsolated;
    private volatile boolean haveEverSeenData;
    // Re-audit persistent truncation at most once per day so operators are reminded without flooding the audit log.
    private volatile long lastIncompleteChunkAuditMs = NO_INCOMPLETE_CHUNK_AUDIT;
    private volatile long consecutiveDelayedDataBuckets;
    private volatile SearchInterval searchInterval;
    @Nullable
    private volatile DataExtractor activeDataExtractor;
    private volatile long latestPostedRecordTimeMs;
    // A post failed without an answer, so the native process may hold rows the job has not counted. Cleared by reconciliation.
    private volatile boolean unconfirmedPost;

    DatafeedJob(
        String datafeedId,
        @Nullable String projectRouting,
        String jobId,
        @Nullable String cloudCredentialId,
        DataDescription dataDescription,
        long frequencyMs,
        long queryDelayMs,
        DataExtractorFactory dataExtractorFactory,
        DatafeedTimingStatsReporter timingStatsReporter,
        Client client,
        AnomalyDetectionAuditor auditor,
        AnnotationPersister annotationPersister,
        Supplier<Long> currentTimeSupplier,
        DelayedDataDetector delayedDataDetector,
        Integer maxEmptySearches,
        Integer maxConsecutiveExtractionFailures,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataCheckFreq,
        CrossClusterSearchStats crossClusterSearchStats,
        LongUnaryOperator lastEndTimeForRecord,
        boolean skipLongEmptyGaps,
        long bucketSpanMs,
        long latencyMs
    ) {
        this.datafeedId = datafeedId;
        this.projectRouting = projectRouting;
        this.jobId = jobId;
        this.cloudCredentialId = cloudCredentialId;
        this.dataDescription = Objects.requireNonNull(dataDescription);
        this.frequencyMs = frequencyMs;
        this.queryDelayMs = queryDelayMs;
        this.dataExtractorFactory = dataExtractorFactory;
        this.timingStatsReporter = timingStatsReporter;
        this.client = client;
        this.auditor = auditor;
        this.annotationPersister = annotationPersister;
        this.currentTimeSupplier = currentTimeSupplier;
        this.delayedDataDetector = delayedDataDetector;
        this.maxEmptySearches = maxEmptySearches;
        this.maxConsecutiveExtractionFailures = maxConsecutiveExtractionFailures;
        this.latestFinalBucketEndTimeMs = latestFinalBucketEndTimeMs;
        this.lastEndTimeForRecord = Objects.requireNonNull(lastEndTimeForRecord);
        long lastEndTime = Math.max(
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs >= 0 ? lastEndTimeForRecord.applyAsLong(latestRecordTimeMs) : latestRecordTimeMs
        );
        if (lastEndTime > 0) {
            lastEndTimeMs = lastEndTime;
        }
        this.haveEverSeenData = haveSeenDataPreviously;
        this.delayedDataCheckFreq = delayedDataCheckFreq;
        this.crossClusterSearchStats = Objects.requireNonNull(crossClusterSearchStats);
        assert skipLongEmptyGaps == false || bucketSpanMs > 0 : "bucket span must be positive, got " + bucketSpanMs;
        this.skipLongEmptyGaps = skipLongEmptyGaps;
        this.bucketSpanMs = bucketSpanMs;
        this.latencyMs = latencyMs;
        this.latestPostedRecordTimeMs = latestRecordTimeMs;
    }

    void isolate() {
        isIsolated = true;
        timingStatsReporter.disallowPersisting();
        cancelActiveExtractor();
    }

    boolean isIsolated() {
        return isIsolated;
    }

    public String getJobId() {
        return jobId;
    }

    public Integer getMaxEmptySearches() {
        return maxEmptySearches;
    }

    public Integer getMaxConsecutiveExtractionFailures() {
        return maxConsecutiveExtractionFailures;
    }

    public long numberOfSearchesIn24Hours() {
        return (60_000 * 60 * 24) / frequencyMs;
    }

    /**
     * Resolves the effective threshold of consecutive extraction failures after which the datafeed stops itself.
     * When the datafeed config leaves this unset, the default is roughly one day's worth of searches (at least one),
     * so a persistently broken datafeed surfaces within a day rather than retrying indefinitely. A configured
     * positive value is used verbatim. The config builder maps {@code -1} to the default (null), so a built config
     * never holds a non-positive threshold; {@link DatafeedRunner} additionally treats any non-positive threshold as
     * "never stop", which keeps us safe against a legacy {@code -1} arriving over the wire from an older node.
     */
    public long effectiveMaxConsecutiveExtractionFailures() {
        if (maxConsecutiveExtractionFailures != null) {
            return maxConsecutiveExtractionFailures;
        }
        return Math.max(1, numberOfSearchesIn24Hours());
    }

    public void finishReportingTimingStats() {
        timingStatsReporter.finishReporting();
    }

    @Nullable
    public SearchInterval getSearchInterval() {
        return searchInterval;
    }

    Long runLookBack(long startTime, Long endTime) throws Exception {
        lookbackStartTimeMs = skipToStartTime(startTime);
        Optional<Long> endMs = Optional.ofNullable(endTime);
        long lookbackEnd = endMs.orElse(currentTimeSupplier.get() - queryDelayMs);
        boolean isLookbackOnly = endMs.isPresent();
        if (lookbackEnd <= lookbackStartTimeMs) {
            if (isLookbackOnly) {
                return null;
            } else {
                auditor.info(jobId, Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_STARTED_REALTIME));
                return nextRealtimeTimestamp();
            }
        }

        String msg = Messages.getMessage(
            Messages.JOB_AUDIT_DATAFEED_STARTED_FROM_TO,
            DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(lookbackStartTimeMs),
            endTime == null ? "real-time" : DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(lookbackEnd),
            TimeValue.timeValueMillis(frequencyMs).getStringRep()
        );
        auditor.info(jobId, msg);
        LOGGER.info("[{}] {}", jobId, msg);

        FlushJobAction.Request request = new FlushJobAction.Request(jobId);
        request.setCalcInterim(true);
        request.setRefreshRequired(false);
        run(lookbackStartTimeMs, lookbackEnd, request);
        if (shouldPersistAfterLookback(isLookbackOnly)) {
            sendPersistRequest();
        }

        if (isRunning() && isIsolated == false) {
            auditor.info(jobId, Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_LOOKBACK_COMPLETED));
            LOGGER.info("[{}] Lookback has finished", jobId);
            if (isLookbackOnly) {
                return null;
            } else {
                auditor.info(jobId, Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_CONTINUED_REALTIME));
                return nextRealtimeTimestamp();
            }
        }
        if (isIsolated == false) {
            LOGGER.debug("[{}] Lookback finished after being stopped", jobId);
        }
        return null;
    }

    private long skipToStartTime(long startTime) {
        if (lastEndTimeMs != null) {
            if (lastEndTimeMs + 1 > startTime) {
                // start time is before last checkpoint, thus continue from checkpoint
                return lastEndTimeMs + 1;
            }
            // start time is after last checkpoint, thus we need to skip time
            FlushJobAction.Request request = new FlushJobAction.Request(jobId);
            request.setSkipTime(String.valueOf(startTime));
            request.setRefreshRequired(false);
            FlushJobAction.Response flushResponse = flushJob(request);
            recordFinalizedBucketEnd(flushResponse);
            LOGGER.info("[{}] Skipped to time [{}]", jobId, flushResponse.getLastFinalizedBucketEnd().toEpochMilli());
            return flushResponse.getLastFinalizedBucketEnd().toEpochMilli();
        }
        return startTime;
    }

    long runRealtime() throws Exception {
        long start = lastEndTimeMs == null ? lookbackStartTimeMs : Math.max(lookbackStartTimeMs, lastEndTimeMs + 1);
        long nowMinusQueryDelay = currentTimeSupplier.get() - queryDelayMs;
        long end = toIntervalStartEpochMs(nowMinusQueryDelay);
        FlushJobAction.Request request = new FlushJobAction.Request(jobId);
        request.setWaitForNormalization(false);
        request.setRefreshRequired(false);
        request.setCalcInterim(true);
        request.setAdvanceTime(String.valueOf(end));
        // A record posted after a long gap makes autodetect write the gap's empty buckets too, so skip before extracting.
        skipLongEmptyGapBefore(start);
        run(start, end, request);
        checkForMissingDataIfNecessary();
        return nextRealtimeTimestamp();
    }

    /**
     * For ES|QL datafeeds, skips the model clock over an empty gap before {@code timeMs} that holds too many buckets to write.
     *
     * @return whether a flush was sent, so the caller knows the datafeed may have been stopped or isolated while it blocked
     */
    private boolean skipLongEmptyGapBefore(long timeMs) {
        if (skipLongEmptyGaps == false || isRunning() == false || isIsolated) {
            return false;
        }
        boolean flushed = unconfirmedPost;
        if (unconfirmedPost) {
            reconcileUnconfirmedPost();
        }
        long lastRecordMs = latestPostedRecordTimeMs;
        // Autodetect starts its clock at the first record, so a job without records has no gap to fill.
        if (lastRecordMs < 0) {
            return flushed;
        }
        long lastRecordBucketEndMs = EmptyGapPolicy.bucketEndMs(lastRecordMs, bucketSpanMs);
        long advanceTimeMs = lastRecordBucketEndMs + latencyMs;
        // The builder passes an inclusive end (bucket start + span - 1). Flush acknowledgements are exclusive and aligned.
        long finalizedEndMs = Intervals.alignToCeil(Math.max(latestFinalBucketEndTimeMs, 0), bucketSpanMs);
        // Autodetect finalizes the last record's bucket only after its end plus latency, so the gap starts there. With this start
        // a latency longer than the gap leaves no gap, and the advance flush below can never pass the skip time.
        long gapStartMs = Math.max(advanceTimeMs, finalizedEndMs);
        // The limit applies to the whole gap, so a delayed data window cannot hide a flood.
        if (EmptyGapPolicy.exceedsLimit(gapStartMs, timeMs, bucketSpanMs) == false) {
            return flushed;
        }
        // Keep the delayed data check window written: that check compares source counts with finalized bucket results.
        // Autodetect rounds a skip time up to the next bucket, so floor it to keep the bucket that holds the target.
        long skipEndMs = Intervals.alignToFloor(timeMs - delayedDataDetector.getWindow(), bucketSpanMs);
        if (skipEndMs <= gapStartMs) {
            return flushed;
        }
        long skippedBuckets = (skipEndMs - gapStartMs) / bucketSpanMs;
        String gapStart = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(gapStartMs);
        String gapEnd = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(skipEndMs);
        String bucketSpan = TimeValue.timeValueMillis(bucketSpanMs).toString();
        try {
            if (lastRecordBucketEndMs > finalizedEndMs) {
                // Skipping alone would drop the still open bucket that holds the last record.
                FlushJobAction.Request advanceRequest = new FlushJobAction.Request(jobId);
                advanceRequest.setAdvanceTime(String.valueOf(advanceTimeMs));
                advanceRequest.setWaitForNormalization(false);
                advanceRequest.setRefreshRequired(false);
                recordFinalizedBucketEnd(flushJob(advanceRequest));
            }
            if (isRunning() == false || isIsolated) {
                return true;
            }
            FlushJobAction.Request skipRequest = new FlushJobAction.Request(jobId);
            skipRequest.setSkipTime(String.valueOf(skipEndMs));
            skipRequest.setRefreshRequired(false);
            recordFinalizedBucketEnd(flushJob(skipRequest));
        } catch (AnalysisProblemException e) {
            throw new AnalysisProblemException(
                e.nextDelayInMsSinceEpoch,
                e.shouldStop,
                new ElasticsearchException(
                    Messages.getMessage(
                        Messages.DATAFEED_SKIP_EMPTY_GAP_FAILED,
                        datafeedId,
                        jobId,
                        String.valueOf(skippedBuckets),
                        bucketSpan,
                        gapStart,
                        gapEnd,
                        e.getCause().getMessage()
                    ),
                    e.getCause()
                )
            );
        }
        String msg = Messages.getMessage(
            Messages.JOB_AUDIT_DATAFEED_SKIPPED_EMPTY_GAP,
            String.valueOf(skippedBuckets),
            bucketSpan,
            gapStart,
            gapEnd
        );
        auditor.info(jobId, msg);
        LOGGER.info("[{}] {}", jobId, msg);
        return true;
    }

    /**
     * After a failed post the native process may hold some of the rows, so {@link #latestPostedRecordTimeMs} can be too old. A flush
     * makes autodetect process what it received, and the job's live data counts then show the newest record it has.
     */
    private void reconcileUnconfirmedPost() {
        FlushJobAction.Request drainRequest = new FlushJobAction.Request(jobId);
        drainRequest.setWaitForNormalization(false);
        drainRequest.setRefreshRequired(false);
        recordFinalizedBucketEnd(flushJob(drainRequest));
        try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
            GetJobsStatsAction.Response response = client.execute(GetJobsStatsAction.INSTANCE, new GetJobsStatsAction.Request(jobId))
                .actionGet();
            for (GetJobsStatsAction.Response.JobStats stats : response.getResponse().results()) {
                if (stats.getDataCounts() != null && stats.getDataCounts().getLatestRecordTimeStamp() != null) {
                    latestPostedRecordTimeMs = Math.max(
                        latestPostedRecordTimeMs,
                        stats.getDataCounts().getLatestRecordTimeStamp().getTime()
                    );
                }
            }
        } catch (Exception e) {
            throw new AnalysisProblemException(nextRealtimeTimestamp(), isConflictException(e), e);
        }
        unconfirmedPost = false;
    }

    private void recordFinalizedBucketEnd(FlushJobAction.Response flushResponse) {
        Instant lastFinalizedBucketEnd = flushResponse.getLastFinalizedBucketEnd();
        if (lastFinalizedBucketEnd != null) {
            latestFinalBucketEndTimeMs = lastFinalizedBucketEnd.toEpochMilli();
        }
    }

    private void checkForMissingDataIfNecessary() {
        if (isRunning() && isIsolated == false && checkForMissingDataTriggered()) {

            // Keep track of the last bucket time for which we did a missing data check
            this.lastDataCheckTimeMs = this.currentTimeSupplier.get();
            List<BucketWithMissingData> missingDataBuckets = delayedDataDetector.detectMissingData(latestFinalBucketEndTimeMs);
            if (missingDataBuckets.isEmpty() == false) {
                long totalRecordsMissing = missingDataBuckets.stream().mapToLong(BucketWithMissingData::getMissingDocumentCount).sum();
                Bucket lastBucket = missingDataBuckets.get(missingDataBuckets.size() - 1).getBucket();
                // Get the end of the last bucket and make it milliseconds
                Date endTime = new Date((lastBucket.getEpoch() + lastBucket.getBucketSpan()) * 1000);

                String msg = Messages.getMessage(
                    Messages.JOB_AUDIT_DATAFEED_MISSING_DATA,
                    totalRecordsMissing,
                    XContentElasticsearchExtension.DEFAULT_FORMATTER.format(lastBucket.getTimestamp().toInstant())
                );

                Annotation annotation = createDelayedDataAnnotation(missingDataBuckets.get(0).getBucket().getTimestamp(), endTime, msg);

                // Have we an annotation that covers the same area with the same message?
                // Cannot use annotation.equals(other) as that checks createTime
                if (lastDataCheckAnnotationWithId != null
                    && annotation.getAnnotation().equals(lastDataCheckAnnotationWithId.v2().getAnnotation())
                    && annotation.getTimestamp().equals(lastDataCheckAnnotationWithId.v2().getTimestamp())
                    && annotation.getEndTimestamp().equals(lastDataCheckAnnotationWithId.v2().getEndTimestamp())) {
                    return;
                }
                if (lastDataCheckAnnotationWithId != null) {
                    // NOTE: this check takes advantage of the following:
                    // * Bucket span is constant
                    // * The endtime has changed since our previous annotation
                    // * DatafeedJob objects only ever move forward in time
                    // All that to say, checking if the lastBucket overlaps the previous annotation end-time, that means that this current
                    // bucket with missing data is consecutive to the previous one.
                    if (lastBucket.getEpoch() * 1000 <= (lastDataCheckAnnotationWithId.v2().getEndTimestamp().getTime() + 1)) {
                        consecutiveDelayedDataBuckets++;
                    } else {
                        consecutiveDelayedDataBuckets = 0;
                    }
                } else {
                    consecutiveDelayedDataBuckets = 0;
                }
                // to prevent audit log spam on many consecutive buckets missing data, we should throttle writing the messages
                if (shouldWriteDelayedDataAudit()) {
                    // Creating a warning in addition to updating/creating our annotation. This allows the issue to be plainly visible
                    // in the job list page.
                    auditor.warning(jobId, msg);
                }

                if (lastDataCheckAnnotationWithId == null) {
                    lastDataCheckAnnotationWithId = annotationPersister.persistAnnotation(null, annotation);
                } else {
                    String annotationId = lastDataCheckAnnotationWithId.v1();
                    Annotation updatedAnnotation = updateAnnotation(annotation);
                    lastDataCheckAnnotationWithId = annotationPersister.persistAnnotation(annotationId, updatedAnnotation);
                }
            }
        }
    }

    private boolean shouldWriteDelayedDataAudit() {
        if (consecutiveDelayedDataBuckets < 3) {
            return true;
        }
        if (consecutiveDelayedDataBuckets < 100) {
            return consecutiveDelayedDataBuckets % 10 == 0;
        }
        return consecutiveDelayedDataBuckets % 100 == 0;
    }

    private Annotation createDelayedDataAnnotation(Date startTime, Date endTime, String msg) {
        Date currentTime = new Date(currentTimeSupplier.get());
        return new Annotation.Builder().setAnnotation(msg)
            .setCreateTime(currentTime)
            .setCreateUsername(InternalUsers.XPACK_USER.principal())
            .setTimestamp(startTime)
            .setEndTimestamp(endTime)
            .setJobId(jobId)
            .setModifiedTime(currentTime)
            .setModifiedUsername(InternalUsers.XPACK_USER.principal())
            .setType(Annotation.Type.ANNOTATION)
            .setEvent(Annotation.Event.DELAYED_DATA)
            .build();
    }

    private Annotation updateAnnotation(Annotation annotation) {
        return new Annotation.Builder(lastDataCheckAnnotationWithId.v2()).setAnnotation(annotation.getAnnotation())
            .setTimestamp(annotation.getTimestamp())
            .setEndTimestamp(annotation.getEndTimestamp())
            .setModifiedTime(new Date(currentTimeSupplier.get()))
            .setModifiedUsername(InternalUsers.XPACK_USER.principal())
            .build();
    }

    /**
     * We wait for `delayedDataCheckFreq` interval till the next missing data check.
     *
     * However, if our delayed data window is smaller than that, we will probably want to check at every available window (if freq. allows).
     * This is to help to miss as few buckets in the delayed data check as possible.
     *
     * If our frequency/query delay are longer then our default interval or window size, we will end up looking for missing data on
     * every real-time trigger. This should be OK as the we are pulling from the Index as such a slow pace, another query will
     * probably not even be noticeable at such a large timescale.
     */
    private boolean checkForMissingDataTriggered() {
        return this.currentTimeSupplier.get() > this.lastDataCheckTimeMs + Math.min(delayedDataCheckFreq, delayedDataDetector.getWindow());
    }

    /**
     * Stops the datafeed job
     *
     * @return <code>true</code> when the datafeed was running and this method invocation stopped it,
     *         otherwise <code>false</code> is returned
     */
    public boolean stop() {
        boolean stopped = running.compareAndSet(true, false);
        if (stopped) {
            cancelActiveExtractor();
        }
        return stopped;
    }

    public boolean isRunning() {
        return running.get();
    }

    private void run(long start, long end, FlushJobAction.Request flushRequest) {
        if (end <= start) {
            return;
        }

        LOGGER.trace("[{}] Searching data in: [{}, {})", jobId, start, end);

        // A storage for errors that should only be thrown after advancing time
        RuntimeException error = null;

        long recordCount = 0;
        // Set when a post of an ES|QL response failed: the last time that may be marked as read, which spares the unsent batches.
        long resumeCapMs = NO_RESUME_CAP;
        List<LinkedClusterState> linkedClusterStates = List.of();
        DataExtractor dataExtractor = dataExtractorFactory.newExtractor(start, end);
        activeDataExtractor = dataExtractor;
        try {
            extraction: while (dataExtractor.hasNext()) {
                if ((isIsolated || isRunning() == false) && dataExtractor.isCancelled() == false) {
                    dataExtractor.cancel();
                }
                if (isIsolated) {
                    return;
                }

                DataExtractor.Result result;
                try {
                    result = dataExtractor.next();
                    searchInterval = result.searchInterval();
                    if (result.linkedClusterStates().isEmpty() == false) {
                        linkedClusterStates = DataExtractorUtils.preferRicherLinkedClusterStates(
                            linkedClusterStates,
                            result.linkedClusterStates()
                        );
                    }
                } catch (Exception e) {
                    // stop() and isolate() flip state before cancel(); unrelated task cancellation is an extraction failure.
                    if (dataExtractor.isCancelled() || isRunning() == false || isIsolated) {
                        LOGGER.debug(
                            () -> format(
                                "[%s] extraction aborted (running=%s, isolated=%s, cancelled=%s)",
                                jobId,
                                isRunning(),
                                isIsolated,
                                dataExtractor.isCancelled()
                            ),
                            e
                        );
                        return;
                    }
                    LOGGER.warn(() -> "[" + jobId + "] error while extracting data", e);
                    // When extraction problems are encountered, we do not want to advance time.
                    // Instead, it is preferable to retry the given interval next time an extraction
                    // is triggered.

                    // Update CCS stats with any cluster states the extractor observed before failing.
                    // This keeps skipped_clusters accurate in the running datafeed stats API even when
                    // every search round fails due to remote clusters being unavailable. Use the full
                    // updateCrossClusterSearchStats() path so that any confirmed scope change is also
                    // audited and annotated rather than silently dropped.
                    List<LinkedClusterState> partialStates = dataExtractor.getLinkedClusterStates();
                    if (partialStates.isEmpty() == false) {
                        updateCrossClusterSearchStats(partialStates);
                    }

                    // For aggregated datafeeds it is possible for our users to use fields without doc values.
                    // In that case, it is really useful to display an error message explaining exactly that.
                    // Unfortunately, there are no great ways to identify the issue but search for 'doc values'
                    // deep in the exception.
                    if (e.toString().contains("doc values")) {
                        throw new ExtractionProblemException(
                            nextRealtimeTimestamp(),
                            new IllegalArgumentException(
                                "One or more fields do not have doc values; please enable doc values for all analysis fields for datafeeds"
                                    + " using aggregations"
                            )
                        );
                    }
                    DataExtractorUtils.CloudCredentialFailureKind credentialFailureKind = DataExtractorUtils
                        .classifyCloudCredentialSearchFailure(e, cloudCredentialId);
                    Exception enrichedFailure = DatafeedCloudCredentialDiagnostics.enrichIfCloudCredentialFailure(
                        cloudCredentialId,
                        credentialFailureKind,
                        e
                    );
                    throw new ExtractionProblemException(
                        nextRealtimeTimestamp(),
                        DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject(datafeedId, projectRouting, enrichedFailure)
                    );
                }
                if (isIsolated) {
                    return;
                }
                if (result.data().isPresent()) {
                    List<PostBatch> batches = postBatches(result);
                    for (int i = 0; i < batches.size(); i++) {
                        PostBatch batch = batches.get(i);
                        if (isIsolated) {
                            return;
                        }
                        // The posts and flushes of an earlier batch block, so a stop can arrive between two batches.
                        if (i > 0 && isRunning() == false) {
                            break extraction;
                        }
                        // A batch after a long empty stretch makes autodetect write the stretch's empty buckets, so skip before posting.
                        boolean flushed = skipLongEmptyGapBefore(batch.gapCheckTimeMs());
                        // The skip flushes block, so the datafeed may have been isolated or stopped meanwhile.
                        if (isIsolated) {
                            return;
                        }
                        if (flushed && isRunning() == false) {
                            break extraction;
                        }
                        DataCounts counts;
                        try {
                            counts = postBatch(batch, result.data().get());
                            LOGGER.trace(
                                () -> format(
                                    "[%s] Processed another %s records with latest timestamp [%s]",
                                    jobId,
                                    counts.getProcessedRecordCount(),
                                    counts.getLatestRecordTimeStamp()
                                )
                            );
                            timingStatsReporter.reportDataCounts(counts);
                        } catch (Exception e) {
                            if (e instanceof InterruptedException) {
                                Thread.currentThread().interrupt();
                            }
                            if (isIsolated) {
                                return;
                            }
                            LOGGER.error(() -> "[" + jobId + "] error while posting data", e);

                            // a conflict exception means the job state is not open any more.
                            // we should therefore stop the datafeed.
                            boolean shouldStop = isConflictException(e);

                            // When an analysis problem occurs, it means something catastrophic has
                            // happened to the c++ process. We sent a batch of data to the c++ process
                            // yet we do not know how many of those were processed. It is better to
                            // advance time in order to avoid importing duplicate data.
                            error = new AnalysisProblemException(nextRealtimeTimestamp(), shouldStop, e);
                            if (result instanceof EsqlResult esqlResult && esqlResult.payload() != null) {
                                // Only this batch is given up. The batches after it were never sent and the next search must reach them.
                                resumeCapMs = batch.nextBatchStartMs() != NO_NEXT_BATCH
                                    ? batch.nextBatchStartMs() - 1
                                    : result.searchInterval().endMs() - 1;
                                // The failed post may have reached autodetect, so the next gap skip must not trust older progress.
                                unconfirmedPost = skipLongEmptyGaps;
                            }
                            break extraction;
                        }
                        unconfirmedPost = false;
                        recordCount += counts.getProcessedRecordCount();
                        haveEverSeenData |= (recordCount > 0);
                        if (counts.getLatestRecordTimeStamp() != null) {
                            long latestRecordMs = counts.getLatestRecordTimeStamp().getTime();
                            lastEndTimeMs = lastEndTimeForRecord.applyAsLong(latestRecordMs);
                            latestPostedRecordTimeMs = Math.max(latestPostedRecordTimeMs, latestRecordMs);
                        }
                    }
                }
            }

            if (isRunning() && isIsolated == false && dataExtractor.isCancelled() == false) {
                long readUntilMs = resumeCapMs != NO_RESUME_CAP ? resumeCapMs : dataExtractor.getEndTime() - 1;
                lastEndTimeMs = Math.max(lastEndTimeMs == null ? 0 : lastEndTimeMs, readUntilMs);
            }
            LOGGER.debug(
                "[{}] Complete iterating data extractor [{}], [{}], [{}], [{}], [{}]",
                jobId,
                error,
                recordCount,
                lastEndTimeMs,
                isRunning(),
                dataExtractor.isCancelled()
            );

            CrossClusterSearchStats.ScopeChangeResult scopeChange = updateCrossClusterSearchStats(linkedClusterStates);

            Optional<SearchInterval> incompleteSearchInterval = dataExtractor.getIncompleteSearchInterval();

            // We can now throw any stored error as we have updated time.
            if (error != null) {
                throw error;
            }

            // If the datafeed was stopped, then it is possible that by the time
            // we call flush the job is closed. Thus, we don't flush unless the
            // datafeed is still running.
            if (isRunning() && isIsolated == false) {
                if (flushRequest.getAdvanceTime() != null) {
                    // A catch-up window can end long after its last record, for example after an extraction failure.
                    skipLongEmptyGapBefore(end);
                }
                // The gap flushes block, so the datafeed may have stopped or been isolated meanwhile.
                if (isRunning() == false || isIsolated) {
                    return;
                }
                recordFinalizedBucketEnd(flushJob(flushRequest));

                if (scopeChange != null) {
                    handleFieldConflictsAfterScopeChange(scopeChange);
                    checkForAnomaliesAfterScopeChange(scopeChange);
                }

                // Only after post and flush succeeded, so an error path never reports the interval as skipped. A cancelled
                // run is excluded: its end-time advance is not guaranteed, so it makes no claim about skipped intervals.
                // Stop, cancel, or isolate before this block neither audits nor resets the episode flag, so the next
                // truncated cycle may WARN again. Resetting on a non-claim cycle would duplicate WARNs.
                if (dataExtractor.isCancelled() == false) {
                    if (incompleteSearchInterval.isPresent() == false) {
                        lastIncompleteChunkAuditMs = NO_INCOMPLETE_CHUNK_AUDIT;
                    } else {
                        long now = currentTimeSupplier.get();
                        if (lastIncompleteChunkAuditMs < 0 || now - lastIncompleteChunkAuditMs >= INCOMPLETE_CHUNK_AUDIT_INTERVAL_MS) {
                            lastIncompleteChunkAuditMs = now;
                            notifyIncompleteEsqlChunk(incompleteSearchInterval.get());
                        } else {
                            LOGGER.debug("[{}] ES|QL chunk still incomplete for {}", jobId, incompleteSearchInterval.get());
                        }
                    }
                }
            }

            if (recordCount == 0) {
                throw new EmptyDataCountException(nextRealtimeTimestamp(), haveEverSeenData);
            }
        } finally {
            // Ensure the extractor is always destroyed to clean up scroll contexts
            dataExtractor.destroy();
            activeDataExtractor = null;
        }
    }

    /**
     * Audits an extraction that ended on a chunk truncated at the row limit. The window has been posted and flushed and
     * lastEndTimeMs has moved past it, so the rows beyond the limit are never extracted again. The user must be told.
     */
    private void notifyIncompleteEsqlChunk(SearchInterval interval) {
        String message = Messages.getMessage(
            Messages.DATAFEED_ESQL_INCOMPLETE_CHUNK,
            Instant.ofEpochMilli(interval.startMs()),
            Instant.ofEpochMilli(interval.endMs()),
            EsqlDataExtractor.INJECTED_ROW_LIMIT
        );
        LOGGER.warn("[{}] {}", jobId, message);
        auditor.warning(jobId, message);
    }

    private void cancelActiveExtractor() {
        // Single read: run()'s finally nulls this field from the datafeed thread while stop()/isolate() call in.
        DataExtractor extractor = activeDataExtractor;
        if (extractor != null) {
            extractor.cancel();
        }
    }

    /**
     * Updates cross-cluster search stats with linked cluster states from this cycle.
     * If a scope change is confirmed, persists an annotation and emits a warning.
     *
     * @return the scope change result if one was confirmed this cycle, or {@code null}
     */
    @Nullable
    private CrossClusterSearchStats.ScopeChangeResult updateCrossClusterSearchStats(List<LinkedClusterState> linkedClusterStates) {
        CrossClusterSearchStats.ScopeChangeResult scopeChangeResult = crossClusterSearchStats.update(linkedClusterStates);
        if (scopeChangeResult.scopeChanged()) {
            String message = CrossClusterSearchStats.buildScopeChangeMessage(scopeChangeResult);
            LOGGER.info("[{}] {}", jobId, message);
            auditor.warning(jobId, message);
            persistScopeChangeAnnotation(scopeChangeResult, message);
            return scopeChangeResult;
        }
        return null;
    }

    private void handleFieldConflictsAfterScopeChange(CrossClusterSearchStats.ScopeChangeResult scopeChange) {
        ScrollDataExtractorFactory scrollFactory = scrollFactory();
        if (scrollFactory == null) {
            return;
        }

        if (scopeChange.confirmedUnlinks().isEmpty() == false) {
            processFieldConflictDelta(fieldConflictTracker.handleUnlink(scopeChange.confirmedUnlinks()), scopeChange);
        }

        if (scopeChange.confirmedLinks().isEmpty()) {
            return;
        }

        // Re-scan the full configured scope (not the post-exclusion effective indices) so a fixed mapping
        // in a currently-excluded project can be detected and the project re-included. Report-only optional
        // warnings for an excluded project are acceptable.
        try {
            FieldCapabilitiesResponse response = scrollFactory.fetchFieldCapabilities();
            processFieldConflictDelta(
                fieldConflictTracker.applyRecheck(response, scrollFactory.job().allInputFields(), dataDescription.getTimeField()),
                scopeChange
            );
        } catch (Exception e) {
            LOGGER.warn(() -> "[" + jobId + "] field conflict recheck after scope change failed", e);
        }
    }

    private void processFieldConflictDelta(
        DatafeedFieldConflictTracker.TrackerDelta delta,
        CrossClusterSearchStats.ScopeChangeResult scopeChange
    ) {
        if (delta.isEmpty()) {
            return;
        }

        String timeField = dataDescription.getTimeField();
        for (DatafeedFieldConflictDiagnostics.FieldTypeConflict conflict : delta.newOrChangedConflicts()) {
            if (conflict.field().equals(timeField) && DatafeedFieldConflictDiagnostics.isIncompatibleTimeField(conflict)) {
                emitTimeFieldConflictExclusions(conflict, timeField, scopeChange.confirmedLinks());
            } else if (DatafeedFieldConflictDiagnostics.isIncompatibleOptionalField(conflict)) {
                emitOptionalFieldConflictWarning(conflict);
            }
        }

        includeProjectsAfterResolvedTimeFieldConflict(delta.resolvedFields(), timeField);
        includeProjectsAfterUnlink(scopeChange.confirmedUnlinks());
    }

    private void emitTimeFieldConflictExclusions(
        DatafeedFieldConflictDiagnostics.FieldTypeConflict conflict,
        String timeField,
        Set<String> newlyLinkedProjects
    ) {
        Set<String> projectsToExclude = new LinkedHashSet<>(DatafeedFieldConflictDiagnostics.projectsInConflict(conflict));
        projectsToExclude.retainAll(newlyLinkedProjects);
        for (String excludedProject : projectsToExclude) {
            dataExtractorFactory.excludeProject(excludedProject);
            fieldConflictTracker.markProjectExcludedForTimeFieldConflict(excludedProject);
            String message = DatafeedFieldConflictDiagnostics.timeFieldProjectExcludedError(
                datafeedId,
                timeField,
                excludedProject,
                conflict
            );
            LOGGER.warn("[{}] {}", jobId, message);
            auditor.error(jobId, message);
        }
    }

    private void emitOptionalFieldConflictWarning(DatafeedFieldConflictDiagnostics.FieldTypeConflict conflict) {
        String message = DatafeedFieldConflictDiagnostics.optionalFieldWarning(datafeedId, conflict);
        LOGGER.warn("[{}] {}", jobId, message);
        auditor.warning(jobId, message);
    }

    private void includeProjectsAfterResolvedTimeFieldConflict(List<String> resolvedFields, String timeField) {
        if (resolvedFields.contains(timeField) == false) {
            return;
        }
        for (String excludedProject : fieldConflictTracker.timeFieldExcludedProjects()) {
            dataExtractorFactory.includeProject(excludedProject);
            fieldConflictTracker.markProjectIncludedForTimeFieldConflict(excludedProject);
        }
    }

    private void includeProjectsAfterUnlink(Set<String> unlinkedProjects) {
        for (String unlinkedProject : unlinkedProjects) {
            if (fieldConflictTracker.timeFieldExcludedProjects().contains(unlinkedProject)) {
                dataExtractorFactory.includeProject(unlinkedProject);
                fieldConflictTracker.markProjectIncludedForTimeFieldConflict(unlinkedProject);
            }
        }
    }

    @Nullable
    private ScrollDataExtractorFactory scrollFactory() {
        DataExtractorFactory factory = dataExtractorFactory;
        if (factory instanceof ChunkedDataExtractorFactory chunkedFactory) {
            factory = chunkedFactory.getDelegate();
        }
        if (factory instanceof ScrollDataExtractorFactory scrollFactory) {
            return scrollFactory;
        }
        return null;
    }

    private void persistScopeChangeAnnotation(CrossClusterSearchStats.ScopeChangeResult scopeChangeResult, String message) {
        Date changeTime = Date.from(scopeChangeResult.changeTimestamp());
        Date now = new Date(currentTimeSupplier.get());
        annotationPersister.persistAnnotation(null, Annotation.searchScopeChanged(jobId, message, changeTime, now));
    }

    /**
     * One-shot backward anomaly lookback after a scope change has been confirmed and the job
     * has been flushed. Queries finalized buckets from the scope change timestamp to now for
     * elevated anomaly scores (>= 75). If found, emits a warning correlating the anomalies
     * with the scope change.
     */
    private void checkForAnomaliesAfterScopeChange(CrossClusterSearchStats.ScopeChangeResult scopeChange) {
        try {
            GetBucketsAction.Request request = new GetBucketsAction.Request(jobId);
            request.setStart(String.valueOf(scopeChange.changeTimestamp().toEpochMilli()));
            request.setEnd(String.valueOf(currentTimeSupplier.get()));
            request.setAnomalyScore(75.0);
            request.setExcludeInterim(true);
            request.setPageParams(new PageParams(0, 0));

            GetBucketsAction.Response response;
            try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
                response = client.execute(GetBucketsAction.INSTANCE, request).actionGet();
            }

            long elevatedBucketCount = response.getBuckets().count();
            if (elevatedBucketCount > 0) {
                String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(scopeChange.changeTimestamp().toEpochMilli());
                String changeSummary = buildScopeChangeSummary(scopeChange);
                String anomalyMessage = Messages.getMessage(
                    Messages.JOB_AUDIT_DATAFEED_SCOPE_CHANGE_ANOMALIES,
                    timestamp,
                    changeSummary,
                    elevatedBucketCount
                );
                auditor.warning(jobId, anomalyMessage);
            }
        } catch (Exception e) {
            LOGGER.warn(() -> "[" + jobId + "] error checking for anomalies after scope change", e);
        }
    }

    private static String buildScopeChangeSummary(CrossClusterSearchStats.ScopeChangeResult result) {
        String linked = String.join(", ", new TreeSet<>(result.confirmedLinks()));
        String unlinked = String.join(", ", new TreeSet<>(result.confirmedUnlinks()));
        if (linked.isEmpty() == false && unlinked.isEmpty() == false) {
            return linked + " linked; " + unlinked + " unlinked";
        } else if (linked.isEmpty() == false) {
            return linked + " linked";
        } else {
            return unlinked + " unlinked";
        }
    }

    /** One post: a slice of an ES|QL response (no copy), or the whole stream of any other extractor. */
    private record PostBatch(@Nullable BytesReference slice, long gapCheckTimeMs, long nextBatchStartMs) {}

    /**
     * Cuts an extraction result into the batches that are posted one by one. An ES|QL response is cut before each row that follows a gap
     * the datafeed skips, so the skip runs between two posts. The gap check time is that row's time, not the search start, which can
     * be long before it. Other results are one batch checked at the search start.
     */
    private static List<PostBatch> postBatches(DataExtractor.Result result) {
        EsqlPayload payload = result instanceof EsqlResult esqlResult ? esqlResult.payload() : null;
        if (payload == null) {
            return List.of(new PostBatch(null, result.searchInterval().startMs(), NO_NEXT_BATCH));
        }
        List<EsqlPayload.PostStart> starts = payload.starts();
        List<PostBatch> batches = new ArrayList<>(starts.size());
        for (int i = 0; i < starts.size(); i++) {
            int from = starts.get(i).byteOffset();
            boolean last = i == starts.size() - 1;
            int to = last ? payload.ndjson().length() : starts.get(i + 1).byteOffset();
            batches.add(
                new PostBatch(
                    payload.ndjson().slice(from, to - from),
                    starts.get(i).recordTimeMs(),
                    last ? NO_NEXT_BATCH : starts.get(i + 1).recordTimeMs()
                )
            );
        }
        return batches;
    }

    private DataCounts postBatch(PostBatch batch, InputStream data) throws IOException {
        if (batch.slice() != null) {
            return postData(batch.slice(), XContentType.JSON);
        }
        try (data) {
            return postData(Streams.readFully(data), XContentType.JSON);
        }
    }

    private DataCounts postData(BytesReference content, XContentType xContentType) {
        PostDataAction.Request request = new PostDataAction.Request(jobId);
        request.setDataDescription(dataDescription);
        request.setContent(content, xContentType);
        try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
            PostDataAction.Response response = client.execute(PostDataAction.INSTANCE, request).actionGet();
            return response.getDataCounts();
        }
    }

    private static boolean isConflictException(Exception e) {
        return e instanceof ElasticsearchStatusException && ((ElasticsearchStatusException) e).status() == RestStatus.CONFLICT;
    }

    private long nextRealtimeTimestamp() {
        // We find the timestamp of the start of the next frequency interval.
        // The goal is to minimize any lag. To do so,
        // we offset the time by the query delay modulo frequency.
        // For example, if frequency is 60s and query delay 90s,
        // we run 30s past the minute. If frequency is 1s and query delay 10s,
        // we don't add anything and we'll run every second.
        long next = currentTimeSupplier.get() + frequencyMs;
        return toIntervalStartEpochMs(next) + queryDelayMs % frequencyMs + NEXT_TASK_DELAY_MS;
    }

    private long toIntervalStartEpochMs(long epochMs) {
        return (epochMs / frequencyMs) * frequencyMs;
    }

    private FlushJobAction.Response flushJob(FlushJobAction.Request flushRequest) {
        try {
            LOGGER.trace("[" + jobId + "] Sending flush request");
            try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
                return client.execute(FlushJobAction.INSTANCE, flushRequest).actionGet();
            }
        } catch (Exception e) {
            LOGGER.debug("[" + jobId + "] error while flushing job", e);

            // a conflict exception means the job state is not open any more.
            // we should therefore stop the datafeed.
            boolean shouldStop = isConflictException(e);

            // When an analysis problem occurs, it means something catastrophic has
            // happened to the c++ process. We sent a batch of data to the c++ process
            // yet we do not know how many of those were processed. It is better to
            // advance time in order to avoid importing duplicate data.
            throw new AnalysisProblemException(nextRealtimeTimestamp(), shouldStop, e);
        }
    }

    private boolean shouldPersistAfterLookback(boolean isLookbackOnly) {
        return isLookbackOnly == false && isIsolated == false && isRunning();
    }

    private void sendPersistRequest() {
        try {
            LOGGER.trace("[" + jobId + "] Sending persist request");
            try (ThreadContext.StoredContext ignore = client.threadPool().getThreadContext().stashWithOrigin(ML_ORIGIN)) {
                client.execute(PersistJobAction.INSTANCE, new PersistJobAction.Request(jobId));
            }
        } catch (Exception e) {
            LOGGER.debug("[" + jobId + "] error while persisting job", e);
        }
    }

    /**
     * Visible for testing
     */
    Long lastEndTimeMs() {
        return lastEndTimeMs;
    }

    CrossClusterSearchStats getCrossClusterSearchStats() {
        return crossClusterSearchStats;
    }

    static class AnalysisProblemException extends ElasticsearchException implements ElasticsearchWrapperException {

        final boolean shouldStop;
        final long nextDelayInMsSinceEpoch;

        AnalysisProblemException(long nextDelayInMsSinceEpoch, boolean shouldStop, Throwable cause) {
            super(cause);
            this.shouldStop = shouldStop;
            this.nextDelayInMsSinceEpoch = nextDelayInMsSinceEpoch;
        }
    }

    static class ExtractionProblemException extends ElasticsearchException implements ElasticsearchWrapperException {

        final long nextDelayInMsSinceEpoch;

        ExtractionProblemException(long nextDelayInMsSinceEpoch, Throwable cause) {
            super(cause);
            this.nextDelayInMsSinceEpoch = nextDelayInMsSinceEpoch;
        }
    }

    static class EmptyDataCountException extends RuntimeException {

        final long nextDelayInMsSinceEpoch;
        final boolean haveEverSeenData;

        EmptyDataCountException(long nextDelayInMsSinceEpoch, boolean haveEverSeenData) {
            this.nextDelayInMsSinceEpoch = nextDelayInMsSinceEpoch;
            this.haveEverSeenData = haveEverSeenData;
        }
    }
}
