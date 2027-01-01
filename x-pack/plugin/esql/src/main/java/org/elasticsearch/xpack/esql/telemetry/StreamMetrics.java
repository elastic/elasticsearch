/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * APM metrics for {@code POST /_query/stream}, covering what the generic REST and ES|QL query metrics cannot see in a streamed
 * response: why the response ended, when its first row was encoded, how long it stayed open, and how much was encoded into it.
 *
 * <p>The shared ES|QL metrics ({@code es.esql.query.*} and the {@code _xpack/usage} counters) are deliberately not touched: a stream
 * query still counts in them like any other query, and a response that ends at {@code max_rows} or {@code max_bytes} shows up there
 * as a cancellation, because that is how the query is ended. {@link Termination} is what tells those apart from a client that went
 * away.</p>
 *
 * <p>The row, byte and first-row measurements are taken on the encoding side: they are counted as each chunk of the response is
 * encoded, before the chunk is handed to the HTTP layer to be written. If the connection closes during that write, the chunk is
 * still counted, and so is the first-row sample if it was that chunk's. These values are therefore an upper bound on what reached
 * the client and not a delivery guarantee. This is the same meaning as {@code next_offset} in the last line of the response.</p>
 *
 * <p>Every metric of a response carries the {@link #STORE} attribute, which is {@code none} until the stored modes launch. That way the
 * stored modes show up as new values of the same attribute rather than as new metrics. The counters of the reaper have no
 * attributes: it only removes stored streams.</p>
 *
 * @see <a href="https://github.com/elastic/elasticsearch/blob/main/modules/apm/METERING.md">METERING</a>
 */
public class StreamMetrics {

    private static final Logger logger = LogManager.getLogger(StreamMetrics.class);

    /** A {@link StreamMetrics} that records nothing, for callers and tests that do not measure. */
    public static final StreamMetrics NOOP = new StreamMetrics(MeterRegistry.NOOP);

    /**
     * Number of streaming responses, by {@link #STORE}, {@link #TERMINATION}, {@link #MAX_ROWS_SET} and {@link #MAX_BYTES_SET}.
     * Counted once per response, when it is released.
     */
    public static final String REQUESTS_TOTAL = "es.esql.stream.requests.total";

    /**
     * Milliseconds from the start of the response handling to the first chunk with a row being encoded for the client, by
     * {@link #STORE}. A response that encoded no rows has no sample, so the count of this histogram is the number of responses that
     * encoded at least one row. The client may never have received that row, because the sample is taken before the HTTP write.
     */
    public static final String TIME_TO_FIRST_ROW_HISTOGRAM = "es.esql.stream.time_to_first_row.histogram";

    /**
     * Milliseconds that a response was open, from the start of the response handling until it was released, by {@link #STORE} and
     * {@link #TERMINATION}. This is not the query's {@code took}: a response that ends at a limit or because the client went away is
     * over before the query is.
     */
    public static final String RESPONSE_DURATION_HISTOGRAM = "es.esql.stream.response.duration.histogram";

    /**
     * Rows encoded into one response, by {@link #STORE} and {@link #TERMINATION}. Rows in a chunk whose HTTP write failed are
     * included, so this is not a count of rows the client received.
     */
    public static final String ROWS_SENT_HISTOGRAM = "es.esql.stream.rows_sent.histogram";

    /**
     * Bytes encoded into one response, by {@link #STORE} and {@link #TERMINATION}. This counts the columns line and the rows, which is
     * what {@code max_bytes} counts, and not the last line. Bytes in a chunk whose HTTP write failed are included, so this is not a
     * count of bytes the client received.
     */
    public static final String BYTES_SENT_HISTOGRAM = "es.esql.stream.bytes_sent.histogram";

    /** The {@code store} mode of the request: {@code none}, {@code overflow} or {@code all}. */
    public static final String STORE = "es_esql_stream_store";

    /** How the response ended, one of the {@link Termination} values. */
    public static final String TERMINATION = "es_esql_stream_termination";

    /** Whether the request set {@code max_rows}. */
    public static final String MAX_ROWS_SET = "es_esql_stream_max_rows_set";

    /** Whether the request set {@code max_bytes}. */
    public static final String MAX_BYTES_SET = "es_esql_stream_max_bytes_set";

    /** How a streaming response ended. Written to the {@link #TERMINATION} attribute in lower case. */
    public enum Termination {
        /** The whole result was sent, and the last line says so. */
        COMPLETED,
        /**
         * The query or the response failed. Usually the error reaches the client, in the last line. But there are two cases where
         * it does not. When encoding a chunk fails on the server, the connection is closed with no valid last line, so the client
         * gets a truncated body and no error. When {@code sendResponse} throws while sending the first part of the response, no
         * error response follows: the REST layer has already marked the response as sent and refuses a second one for the same
         * request, so the client gets no body, or a closed connection. Both cases overwrite an outcome already decided, such as
         * {@code COMPLETED}. A sample with this value therefore does not mean the client got an error.
         *
         * <p>A write that fails after {@code sendResponse} has returned, and that the HTTP layer reports when the write completes,
         * does not land here: it only releases the response, which keeps the outcome already decided. For example, an empty result
         * whose connection closes before any bytes are written is still counted as {@code COMPLETED}.</p>
         */
        FAILED,
        /** The response ended at {@code max_rows}, with rows left over. */
        LIMIT_ROWS,
        /** The response ended at {@code max_bytes}, with rows left over. */
        LIMIT_BYTES,
        /**
         * The client went away, or the query was cancelled, before the outcome of the response was decided: the response was released
         * with no outcome, or the query failed with a cancellation. That is a disconnect in nearly every case, but a cancel through
         * the task management API ends up here too. An outcome that was already decided when the client went away, for example a
         * footer that was never read, keeps its own value. It also covers a connection that was already closed when a page, the
         * end of the result or a failure would have picked another outcome, because a cancellation that the close causes is
         * asynchronous. With {@code store: all} a disconnect usually does not cancel the query, but the response still ends
         * here: the query goes on to store the rest of the result.
         */
        CLIENT_CLOSED;

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Millisecond boundaries, from 1 ms to 1 hour: a stream, unlike a query, may stay open for much longer than a few minutes. */
    private static final List<Long> MILLIS_BUCKET_BOUNDARIES = List.of(
        1L,
        5L,
        10L,
        25L,
        50L,
        100L,
        250L,
        500L,
        1_000L,
        2_500L,
        5_000L,
        10_000L,
        30_000L,
        60_000L,
        300_000L,
        600_000L,
        1_800_000L,
        3_600_000L
    );

    /** Row count boundaries, from 0 (a response with no rows) to 10 million. */
    private static final List<Long> ROWS_BUCKET_BOUNDARIES = List.of(0L, 1L, 10L, 100L, 1_000L, 10_000L, 100_000L, 1_000_000L, 10_000_000L);

    /** Byte boundaries, from 0 to 1 GiB. */
    private static final List<Long> BYTES_BUCKET_BOUNDARIES = List.of(
        0L,
        1_024L,
        10_240L,
        102_400L,
        1_048_576L,
        10_485_760L,
        104_857_600L,
        1_073_741_824L
    );

    /** Expired streams the reaper removed. */
    public static final String REAPER_DELETED_TOTAL = "es.esql.stream.reaper.deleted.total";

    /** Streams the reaper could not remove, sweep or read. A stream that keeps failing counts on every run. */
    public static final String REAPER_FAILURES_TOTAL = "es.esql.stream.reaper.failures.total";

    /**
     * Streams without metadata whose pages the reaper removed. A few are normal, as after a query that outlives the expiration of its
     * stream. Many can mean that streams lose their metadata.
     */
    public static final String REAPER_SWEPT_TOTAL = "es.esql.stream.reaper.swept.total";

    private final LongCounter requestsCounter;
    private final LongCounter reaperDeletedCounter;
    private final LongCounter reaperFailuresCounter;
    private final LongCounter reaperSweptCounter;
    private final LongHistogram timeToFirstRowHistogram;
    private final LongHistogram responseDurationHistogram;
    private final LongHistogram rowsSentHistogram;
    private final LongHistogram bytesSentHistogram;

    public StreamMetrics(MeterRegistry meterRegistry) {
        requestsCounter = meterRegistry.registerLongCounter(
            REQUESTS_TOTAL,
            "ES|QL streaming responses, by store mode, how the response ended and which limits the request set",
            "unit"
        );
        reaperDeletedCounter = meterRegistry.registerLongCounter(
            REAPER_DELETED_TOTAL,
            "Expired stored ES|QL streams removed from the stream system index",
            "unit"
        );
        reaperFailuresCounter = meterRegistry.registerLongCounter(
            REAPER_FAILURES_TOTAL,
            "Stored ES|QL streams that could not be removed from the stream system index",
            "unit"
        );
        reaperSweptCounter = meterRegistry.registerLongCounter(
            REAPER_SWEPT_TOTAL,
            "Stored ES|QL streams without metadata whose pages were removed from the stream system index",
            "unit"
        );
        timeToFirstRowHistogram = meterRegistry.registerLongHistogram(
            TIME_TO_FIRST_ROW_HISTOGRAM,
            "Time from the start of an ES|QL streaming response to the encoding of its first row, by store mode",
            "ms",
            MILLIS_BUCKET_BOUNDARIES
        );
        responseDurationHistogram = meterRegistry.registerLongHistogram(
            RESPONSE_DURATION_HISTOGRAM,
            "Time an ES|QL streaming response was open, by store mode and how it ended",
            "ms",
            MILLIS_BUCKET_BOUNDARIES
        );
        rowsSentHistogram = meterRegistry.registerLongHistogram(
            ROWS_SENT_HISTOGRAM,
            "Rows an ES|QL streaming response encoded, by store mode and how it ended",
            "unit",
            ROWS_BUCKET_BOUNDARIES
        );
        bytesSentHistogram = meterRegistry.registerLongHistogram(
            BYTES_SENT_HISTOGRAM,
            "Bytes an ES|QL streaming response encoded, by store mode and how it ended",
            "bytes",
            BYTES_BUCKET_BOUNDARIES
        );
    }

    /**
     * Records one finished response. Best-effort: a failure to record is logged and swallowed, because this runs while the response
     * is released and must not keep its resources from being released.
     *
     * @param store                  the {@code store} mode of the request
     * @param termination            how the response ended
     * @param maxRowsSet             whether the request set {@code max_rows}
     * @param maxBytesSet            whether the request set {@code max_bytes}
     * @param rowsSent               rows encoded into the response, whether or not the write to the client succeeded
     * @param bytesSent              bytes encoded into the response, whether or not the write to the client succeeded
     * @param responseMillis         how long the response was open
     * @param timeToFirstRowMillis   time until the first row was encoded, or a negative value if no row was encoded
     */
    public void recordResponse(
        String store,
        Termination termination,
        boolean maxRowsSet,
        boolean maxBytesSet,
        long rowsSent,
        long bytesSent,
        long responseMillis,
        long timeToFirstRowMillis
    ) {
        try {
            Map<String, Object> storeAttributes = Map.of(STORE, store);
            Map<String, Object> terminationAttributes = Map.of(STORE, store, TERMINATION, termination.toString());
            requestsCounter.incrementBy(
                1,
                Map.of(STORE, store, TERMINATION, termination.toString(), MAX_ROWS_SET, maxRowsSet, MAX_BYTES_SET, maxBytesSet)
            );
            if (timeToFirstRowMillis >= 0) {
                timeToFirstRowHistogram.record(timeToFirstRowMillis, storeAttributes);
            }
            responseDurationHistogram.record(responseMillis, terminationAttributes);
            rowsSentHistogram.record(rowsSent, terminationAttributes);
            bytesSentHistogram.record(bytesSent, terminationAttributes);
        } catch (Exception e) {
            logger.debug("failed to record streaming response metrics", e);
        }
    }

    /**
     * Records a run of the reaper. As in {@link #recordResponse}, a failure to record does not fail it. Each counter is recorded on its
     * own, so that one that fails does not lose the others.
     */
    public void recordReaped(long deleted, long failed, long swept) {
        if (deleted > 0) {
            incrementBy(reaperDeletedCounter, deleted);
        }
        if (failed > 0) {
            incrementBy(reaperFailuresCounter, failed);
        }
        if (swept > 0) {
            incrementBy(reaperSweptCounter, swept);
        }
    }

    private static void incrementBy(LongCounter counter, long count) {
        try {
            counter.incrementBy(count);
        } catch (Exception e) {
            logger.debug("failed to record stream reaper metrics", e);
        }
    }
}
