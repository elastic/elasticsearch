/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.LongSupplier;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;

/**
 * Reads an ES|QL datafeed in windows aligned to the job bucket span. Each window query has no {@code SORT}. The rows of a window are
 * posted in bucket order, because autodetect needs bucket order but accepts any row order inside one bucket.
 */
final class EsqlWindowedDataExtractor implements DataExtractor {

    private static final Logger LOGGER = LogManager.getLogger(EsqlWindowedDataExtractor.class);

    private final EsqlDataExtractor queries;
    private final EsqlDataExtractorContext context;
    private final EsqlWindowPlanner planner;
    private final long bucketSpanMs;
    private final LongSupplier rowLimit;
    private final boolean multiBucket;
    private boolean probed;
    private volatile boolean cancelled;
    private volatile List<LinkedClusterState> linkedClusterStates = List.of();
    private Optional<SearchInterval> incompleteInterval = Optional.empty();

    /**
     * {@code queries} runs the window and summary queries. Its own {@code next()} is not used. A split cuts windows at multiples of
     * {@code minWindowMs}. {@code rowLimit} gives the most rows one window query returns, and is read before each query.
     */
    EsqlWindowedDataExtractor(
        EsqlDataExtractor queries,
        long bucketSpanMs,
        boolean multiBucket,
        long maxSpanMs,
        long minWindowMs,
        LongSupplier rowLimit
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
            // The row limit is a dynamic setting, so each window is compared with the limit in force when it was read.
            long windowRowLimit = rowLimit.getAsLong();
            List<BucketDocument> documents;
            try {
                documents = readWindow(window);
            } catch (Exception e) {
                if (ExceptionsHelper.unwrapCause(e) instanceof CircuitBreakingException breaker) {
                    if (cancelled) {
                        break;
                    }
                    splitAfterBreaker(window, e, breaker);
                    continue;
                }
                throw e;
            }
            if (cancelled) {
                break;
            }
            if (planner.isOverWindowLimit(documents.size(), windowRowLimit)) {
                LOGGER.debug("[{}] window [{}, {}) reached the row limit, splitting it", context.jobId(), window.startMs(), window.endMs());
                planner.splitCurrent();
                continue;
            }
            planner.onWindowRead(window, documents.size(), windowRowLimit);
            LOGGER.debug("[{}] read [{}] rows for window [{}, {})", context.jobId(), documents.size(), window.startMs(), window.endMs());
            // Empty windows are skipped, so a caller that reads one result, such as preview, gets rows when the range has any.
            if (documents.isEmpty() && planner.hasNext()) {
                continue;
            }
            // A window at its minimum length that reaches the row limit is posted in part.
            if (documents.size() >= windowRowLimit && incompleteInterval.isEmpty()) {
                incompleteInterval = Optional.of(window);
            }
            return new EsqlResult(window, toStream(documents), linkedClusterStates, documents.size());
        }
        // Cancelled: the rows read are dropped, so the result covers no bucket.
        return new EsqlResult(new SearchInterval(context.start(), context.start()), Optional.empty(), linkedClusterStates, 0);
    }

    /** Re-reads a multi-bucket window as single buckets after a breaker failure. A window of one bucket or less fails. */
    private void splitAfterBreaker(SearchInterval window, Exception failure, CircuitBreakingException breaker) {
        if (planner.isCurrentMultiBucket()) {
            LOGGER.debug("[{}] window [{}, {}) hit the memory breaker, splitting it", context.jobId(), window.startMs(), window.endMs());
            planner.readCurrentAsSingleBuckets();
            return;
        }
        String message = Messages.getMessage(
            Messages.DATAFEED_ESQL_WINDOW_MEMORY,
            Instant.ofEpochMilli(window.startMs()),
            Instant.ofEpochMilli(window.endMs())
        );
        throw new ElasticsearchStatusException(message, ExceptionsHelper.status(breaker), failure);
    }

    /**
     * A lookback skips the empty time before the first row with one summary query, and sizes the first window from the rows it
     * counts. A real-time window is one bucket. The summary runs the user query over the whole lookback, so it can trip the memory
     * breaker. The skip and the size are only an optimization, so a breaker failure means no skip and a first window of one bucket.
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
                planner.onWindowRead(new SearchInterval(firstBucket, data.latestTime() + 1), data.totalHits(), rowLimit.getAsLong());
            } else {
                planner.skipTo(context.end());
            }
        } catch (Exception e) {
            if (ExceptionsHelper.unwrapCause(e) instanceof CircuitBreakingException == false) {
                throw e;
            }
            LOGGER.debug(() -> "[" + context.jobId() + "] the summary query hit the memory breaker, reading without a skip", e);
        } finally {
            linkedClusterStates = queries.getLinkedClusterStates();
        }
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
        var timeWindow = new EsqlToJsonProcessor.TimeWindow(context.jobId(), context.timeField(), window.startMs(), window.endMs());
        ByteArrayOutputStream scratch = new ByteArrayOutputStream();
        List<BucketDocument> documents = new ArrayList<>();
        try (EsqlToJsonProcessor processor = new EsqlToJsonProcessor(columns, timeWindow, scratch)) {
            Iterator<Iterable<Object>> rows = response.rows().iterator();
            while (rows.hasNext() && cancelled == false) {
                Object time = times.next();
                processor.process(rows.next(), time);
                long bucket = Math.floorDiv(EsqlDatafeedColumnValues.toEpochMillis(time), bucketSpanMs);
                documents.add(new BucketDocument(bucket, scratch.toByteArray()));
                scratch.reset();
            }
        }
        // A stable sort, so the rows of one bucket keep their response order.
        documents.sort(Comparator.comparingLong(BucketDocument::bucket));
        return documents;
    }

    private record BucketDocument(long bucket, byte[] json) {}

    private static Optional<InputStream> toStream(List<BucketDocument> documents) throws IOException {
        if (documents.isEmpty()) {
            return Optional.empty();
        }
        BytesStreamOutput out = new BytesStreamOutput();
        for (BucketDocument document : documents) {
            out.write(document.json());
        }
        return Optional.of(out.bytes().streamInput());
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

    /** The first window that holds as many rows as one window allows. */
    @Override
    public Optional<SearchInterval> getIncompleteSearchInterval() {
        return incompleteInterval;
    }
}
