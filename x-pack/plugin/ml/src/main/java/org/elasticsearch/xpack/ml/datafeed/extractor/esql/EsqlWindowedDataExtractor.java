/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam.ParamClassification.IDENTIFIER;

/**
 * Reads an aggregated ES|QL datafeed in windows aligned to the job bucket span. Each window query has no {@code SORT}. The rows of a
 * window are buffered and posted in bucket order, so a result holds whole buckets only.
 */
final class EsqlWindowedDataExtractor implements DataExtractor {

    private static final Logger LOGGER = LogManager.getLogger(EsqlWindowedDataExtractor.class);

    private final EsqlRowSource rows;
    private final EsqlDataExtractorContext context;
    private final Supplier<DataSummary> summary;
    private final EsqlWindowPlanner planner;
    private final long bucketSpanMs;
    private final long effectiveRowLimit;
    private final boolean multiBucket;
    private boolean probed;
    private volatile boolean cancelled;
    private volatile List<LinkedClusterState> linkedClusterStates = List.of();
    private Optional<SearchInterval> incompleteInterval = Optional.empty();

    EsqlWindowedDataExtractor(
        EsqlRowSource rows,
        EsqlDataExtractorContext context,
        Supplier<DataSummary> summary,
        long bucketSpanMs,
        boolean multiBucket,
        long maxSpanMs,
        long effectiveRowLimit
    ) {
        this.rows = rows;
        this.context = context;
        this.summary = summary;
        this.bucketSpanMs = bucketSpanMs;
        this.effectiveRowLimit = effectiveRowLimit;
        this.multiBucket = multiBucket;
        long maxRowsPerWindow = Math.min(EsqlWindowPlanner.MAX_BUFFERED_ROWS, effectiveRowLimit);
        this.planner = new EsqlWindowPlanner(context.start(), context.end(), bucketSpanMs, multiBucket, maxSpanMs, maxRowsPerWindow);
    }

    @Override
    public DataSummary getSummary() {
        return summary.get();
    }

    @Override
    public boolean hasNext() {
        return cancelled == false && planner.hasNext();
    }

    @Override
    public Result next() throws IOException {
        if (cancelled == false && planner.hasNext() == false) {
            throw new NoSuchElementException();
        }
        if (cancelled == false) {
            skipToEarliestData();
        }
        while (cancelled == false && planner.hasNext()) {
            SearchInterval window = planner.next();
            BucketOrderedBuffer buffer = new BucketOrderedBuffer(bucketSpanMs, (int) Math.min(effectiveRowLimit, Integer.MAX_VALUE));
            long rowsRead = readWindow(window, buffer);
            if (cancelled) {
                break;
            }
            if (planner.isOverWindowLimit(rowsRead)) {
                LOGGER.debug(
                    "[{}] window [{}, {}) reached the window row limit, reading it bucket by bucket",
                    context.jobId(),
                    window.startMs(),
                    window.endMs()
                );
                planner.splitCurrentIntoSingleBuckets();
                continue;
            }
            planner.onWindowRead(window, rowsRead);
            LOGGER.debug("[{}] read [{}] rows for window [{}, {})", context.jobId(), rowsRead, window.startMs(), window.endMs());
            if (rowsRead >= effectiveRowLimit && incompleteInterval.isEmpty()) {
                incompleteInterval = Optional.of(window);
            }
            long rowCount = buffer.size();
            return new Result(window, toStream(buffer), linkedClusterStates, rowCount);
        }
        // Cancelled: the buffered rows are dropped, so the result covers no bucket.
        return new Result(new SearchInterval(context.start(), context.start()), Optional.empty(), linkedClusterStates, 0);
    }

    /** A lookback skips the empty time before the first row with one summary query. A real-time window is one bucket. */
    private void skipToEarliestData() {
        if (multiBucket == false || probed) {
            return;
        }
        probed = true;
        try {
            DataSummary dataSummary = summary.get();
            if (dataSummary.hasData()) {
                planner.skipTo(Math.floorDiv(dataSummary.earliestTime(), bucketSpanMs) * bucketSpanMs);
            } else {
                planner.skipTo(context.end());
            }
        } finally {
            linkedClusterStates = rows.linkedClusterStates();
        }
    }

    private long readWindow(SearchInterval window, BucketOrderedBuffer buffer) throws IOException {
        List<EsqlQueryParam> params = List.of(new EsqlQueryParam("timeField", context.timeField(), IDENTIFIER));
        try (WindowReader reader = new WindowReader(window, buffer)) {
            return rows.read(
                EsqlDataExtractorQueryUtils.buildWindowQuery(context.esqlQuery()),
                EsqlDataExtractorQueryUtils.requestFilter(context.timeField(), window.startMs(), window.endMs(), context.extraFilters()),
                params,
                reader
            );
        } finally {
            linkedClusterStates = rows.linkedClusterStates();
        }
    }

    private static Optional<InputStream> toStream(BucketOrderedBuffer buffer) throws IOException {
        if (buffer.size() == 0) {
            return Optional.empty();
        }
        BytesStreamOutput out = new BytesStreamOutput();
        for (Iterator<byte[]> docs = buffer.drainInBucketOrder(); docs.hasNext();) {
            out.write(docs.next());
        }
        return Optional.of(out.bytes().streamInput());
    }

    /** Serializes each row to its own document before it is buffered, because the response is closed after the read. */
    private final class WindowReader implements EsqlRowSource.RowConsumer, Releasable {
        private final SearchInterval window;
        private final BucketOrderedBuffer buffer;
        private final ByteArrayOutputStream scratch = new ByteArrayOutputStream();
        private EsqlToJsonProcessor processor;
        private long seen;

        WindowReader(SearchInterval window, BucketOrderedBuffer buffer) {
            this.window = window;
            this.buffer = buffer;
        }

        @Override
        public void columns(List<? extends ColumnInfo> columns) throws IOException {
            EsqlDataExtractor.checkRequiredColumns(columns, context);
            var timeWindow = new EsqlToJsonProcessor.TimeWindow(context.jobId(), context.timeField(), window.startMs(), window.endMs());
            processor = new EsqlToJsonProcessor(columns, timeWindow, scratch);
        }

        @Override
        public boolean row(Iterable<Object> row, Object time) throws IOException {
            processor.process(row, time);
            byte[] document = scratch.toByteArray();
            scratch.reset();
            seen++;
            boolean stored = buffer.add(EsqlDatafeedColumnValues.toEpochMillis(time), document);
            return stored && cancelled == false && planner.isOverWindowLimit(seen) == false;
        }

        @Override
        public void close() {
            if (processor != null) {
                processor.close();
            }
        }
    }

    @Override
    public boolean isCancelled() {
        return cancelled;
    }

    @Override
    public void cancel() {
        cancelled = true;
        rows.cancel();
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

    /** The first window that returned as many rows as the row limit allows. */
    @Override
    public Optional<SearchInterval> getIncompleteSearchInterval() {
        return incompleteInterval;
    }
}
