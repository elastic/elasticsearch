/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;

/**
 * Reads an ES|QL datafeed in windows aligned to the job bucket span. Each window query has no {@code SORT}. The rows of a window are
 * posted in bucket order, because autodetect needs bucket order but accepts any row order inside one bucket.
 */
final class EsqlWindowedDataExtractor implements DataExtractor {

    private static final Logger LOGGER = LogManager.getLogger(EsqlWindowedDataExtractor.class);
    private static final int MAX_EMPTY_WINDOWS_BEFORE_PROBE = 1024;

    private final EsqlDataExtractor queries;
    private final EsqlDataExtractorContext context;
    private final EsqlWindowPlanner planner;
    private final long bucketSpanMs;
    private final long rowLimit;
    private final boolean multiBucket;
    private boolean probed;
    private boolean gapProbesDisabled;
    private int emptyWindowsSinceProbe;
    private int emptyWindowsBeforeProbe = 1;
    private volatile boolean cancelled;
    private volatile List<LinkedClusterState> linkedClusterStates = List.of();
    private Optional<SearchInterval> incompleteInterval = Optional.empty();

    /**
     * {@code queries} runs the window and summary queries. Its own {@code next()} is not used. A split cuts windows at multiples of
     * {@code minWindowMs}. {@code rowLimit} is the most rows one window query returns.
     */
    EsqlWindowedDataExtractor(
        EsqlDataExtractor queries,
        long bucketSpanMs,
        boolean multiBucket,
        long maxSpanMs,
        long minWindowMs,
        long rowLimit
    ) {
        this.queries = queries;
        this.context = queries.getContext();
        this.bucketSpanMs = bucketSpanMs;
        this.multiBucket = multiBucket;
        this.rowLimit = rowLimit;
        this.planner = new EsqlWindowPlanner(context.start(), context.end(), bucketSpanMs, multiBucket, maxSpanMs, minWindowMs);
    }

    @Override
    public DataSummary getSummary() {
        return queries.getSummary();
    }

    @Override
    public boolean hasNext() {
        return cancelled == false && planner.hasNext();
    }

    @Override
    public Result next() throws IOException {
        if (cancelled == false) {
            if (planner.hasNext() == false) {
                throw new NoSuchElementException();
            }
            skipToEarliestData();
        }
        while (cancelled == false && planner.hasNext()) {
            SearchInterval window = planner.next();
            List<BucketDocument> documents = readWindow(window);
            if (cancelled) {
                break;
            }
            if (planner.isOverWindowLimit(documents.size(), rowLimit)) {
                LOGGER.debug("[{}] window [{}, {}) reached the row limit, splitting it", context.jobId(), window.startMs(), window.endMs());
                planner.splitCurrent();
                continue;
            }
            planner.onWindowRead(window, documents.size(), rowLimit);
            LOGGER.debug("[{}] read [{}] rows for window [{}, {})", context.jobId(), documents.size(), window.startMs(), window.endMs());
            if (documents.isEmpty()) {
                skipProvenEmptyStretch(window);
                // Empty windows are skipped, so a caller that reads one result, such as preview, gets rows when the range has any.
                if (planner.hasNext()) {
                    continue;
                }
            } else {
                emptyWindowsSinceProbe = 0;
            }
            // A window at its minimum length that reaches the row limit is posted in part.
            boolean truncated = documents.size() >= rowLimit;
            if (truncated) {
                // Windows are posted in time order, so the interval grows to the end of the latest truncated window.
                incompleteInterval = Optional.of(
                    incompleteInterval.map(first -> new SearchInterval(first.startMs(), window.endMs())).orElse(window)
                );
            }
            return new EsqlResult(
                window,
                toStream(documents),
                linkedClusterStates,
                documents.size(),
                docCounts(window, documents, truncated)
            );
        }
        // A cancelled read drops its rows, so it covers no bucket. Otherwise the summary found no rows in the range.
        SearchInterval covered = new SearchInterval(context.start(), cancelled ? context.start() : context.end());
        return new EsqlResult(covered, Optional.empty(), linkedClusterStates, 0);
    }

    /**
     * Every row counts as the summary count of its bucket, for the documents in scope and the documents sent.
     * The buckets of a truncated window are incomplete.
     */
    private Map<Long, DocCounts> docCounts(SearchInterval window, List<BucketDocument> documents, boolean truncated) {
        Map<Long, DocCounts> counts = new HashMap<>();
        for (BucketDocument document : documents) {
            counts.merge(document.bucket() * bucketSpanMs, new DocCounts(document.count(), document.count(), false), DocCounts::plus);
        }
        if (truncated) {
            for (long bucketStart = Math.floorDiv(window.startMs(), bucketSpanMs) * bucketSpanMs; bucketStart < window
                .endMs(); bucketStart += bucketSpanMs) {
                counts.merge(bucketStart, DocCounts.incompleteOnly(), DocCounts::plus);
            }
        }
        return counts;
    }

    /**
     * A lookback sizes the first window from one summary query. The same query skips the empty time before the first row, or all of
     * the range when it has no rows. This assumes the rows of a time range do not depend on rows outside it, as windowing requires.
     */
    private void skipToEarliestData() {
        if (multiBucket == false || probed) {
            return;
        }
        probed = true;
        try {
            DataSummary data = queries.getSummary();
            if (data.hasData()) {
                long firstBucket = Math.floorDiv(data.earliestTime(), bucketSpanMs) * bucketSpanMs;
                planner.skipTo(firstBucket);
                planner.onWindowRead(new SearchInterval(firstBucket, data.latestTime() + 1), data.totalHits(), rowLimit);
            } else {
                planner.skipTo(context.end());
            }
        } finally {
            linkedClusterStates = queries.getLinkedClusterStates();
        }
    }

    /**
     * After empty windows, asks whether any row is left in the rest of the range and jumps to it. The wait for the next ask doubles
     * while an ask finds rows right ahead, so dense data with short empty stretches does not pay for a probe on every window. A
     * failure of the probe fails the extraction, except for a circuit breaker, which only stops later probes.
     */
    private void skipProvenEmptyStretch(SearchInterval emptyWindow) {
        if (multiBucket == false
            || gapProbesDisabled
            || planner.hasRequeued()
            || ++emptyWindowsSinceProbe < emptyWindowsBeforeProbe
            || planner.hasNext() == false) {
            return;
        }
        emptyWindowsSinceProbe = 0;
        DataSummary ahead;
        try {
            ahead = queries.getSummary(emptyWindow.endMs(), context.end());
        } catch (Exception e) {
            if (ExceptionsHelper.unwrapCause(e) instanceof CircuitBreakingException == false) {
                throw e;
            }
            LOGGER.debug(() -> "[" + context.jobId() + "] the gap probe tripped a circuit breaker, reading windows without it", e);
            gapProbesDisabled = true;
            return;
        } finally {
            linkedClusterStates = queries.getLinkedClusterStates();
        }
        boolean skipped;
        if (ahead.hasData()) {
            long firstBucket = Math.floorDiv(ahead.earliestTime(), bucketSpanMs) * bucketSpanMs;
            skipped = planner.skipTo(firstBucket);
            planner.onWindowRead(new SearchInterval(firstBucket, ahead.latestTime() + 1), ahead.totalHits(), rowLimit);
        } else {
            skipped = planner.skipTo(context.end());
        }
        emptyWindowsBeforeProbe = skipped ? 1 : Math.min(emptyWindowsBeforeProbe * 2, MAX_EMPTY_WINDOWS_BEFORE_PROBE);
    }

    private List<BucketDocument> readWindow(SearchInterval window) throws IOException {
        try {
            return queries.withResponse(
                EsqlDataExtractorQueryUtils.buildWindowQuery(context.esqlQuery()),
                EsqlDataExtractorQueryUtils.requestFilter(context.timeField(), window.startMs(), window.endMs(), context.extraFilters()),
                List.of(new EsqlQueryParam("timeField", context.timeField(), IDENTIFIER)),
                response -> toDocuments(window, response)
            );
        } finally {
            linkedClusterStates = queries.getLinkedClusterStates();
        }
    }

    /** Serializes every returned row, one document each, and returns them in bucket order. */
    private List<BucketDocument> toDocuments(SearchInterval window, EsqlResponse response) throws IOException {
        List<? extends ColumnInfo> columns = response.columns();
        EsqlDataExtractor.checkRequiredColumns(columns, context);
        Iterator<Object> times = response.column(EsqlToJsonProcessor.indexOfColumn(columns, context.timeField())).iterator();
        String countField = context.requiredSummaryCountField();
        Iterator<Object> summaryCounts = countField == null
            ? null
            : response.column(EsqlToJsonProcessor.indexOfColumn(columns, countField)).iterator();
        var timeWindow = new EsqlToJsonProcessor.TimeWindow(context.jobId(), context.timeField(), window.startMs(), window.endMs());
        ByteArrayOutputStream scratch = new ByteArrayOutputStream();
        List<BucketDocument> documents = new ArrayList<>();
        try (EsqlToJsonProcessor processor = new EsqlToJsonProcessor(columns, timeWindow, scratch)) {
            Iterator<Iterable<Object>> rows = response.rows().iterator();
            while (rows.hasNext() && cancelled == false) {
                Object time = times.next();
                processor.process(rows.next(), time);
                long bucket = Math.floorDiv(EsqlDatafeedColumnValues.toEpochMillis(time), bucketSpanMs);
                long count = summaryCounts == null ? 1L : summaryCounts.next() instanceof Number n ? n.longValue() : 0L;
                documents.add(new BucketDocument(bucket, scratch.toByteArray(), count));
                scratch.reset();
            }
        }
        // A stable sort, so the rows of one bucket keep their response order.
        documents.sort(Comparator.comparingLong(BucketDocument::bucket));
        return documents;
    }

    private record BucketDocument(long bucket, byte[] json, long count) {}

    private static Optional<InputStream> toStream(List<BucketDocument> documents) throws IOException {
        if (documents.isEmpty()) {
            return Optional.empty();
        }
        // The parts are chained, not copied, and stay readable after the extractor is destroyed.
        BytesReference[] parts = new BytesReference[documents.size()];
        for (int i = 0; i < parts.length; i++) {
            parts[i] = new BytesArray(documents.get(i).json());
        }
        return Optional.of(CompositeBytesReference.of(parts).streamInput());
    }

    @Override
    public boolean isCancelled() {
        return cancelled;
    }

    @Override
    public void cancel() {
        cancelled = true;
        queries.cancel();
    }

    @Override
    public void destroy() {
        cancel();
    }

    @Override
    public long getEndTime() {
        return context.end();
    }

    @Override
    public List<LinkedClusterState> getLinkedClusterStates() {
        return linkedClusterStates;
    }

    /** The smallest interval covering every window that holds as many rows as one window allows. */
    @Override
    public Optional<SearchInterval> getIncompleteSearchInterval() {
        return incompleteInterval;
    }
}
