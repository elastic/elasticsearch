/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DataSummary;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.Result;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class EsqlWindowedDataExtractorTests extends ESTestCase {

    private static final long SPAN = 900_000L;
    private static final String TIME_FIELD = "time";

    public void testRowsPostedInBucketOrder() throws IOException {
        // Bucket 0 is empty, so the second window spans buckets 1 to 3 and its rows arrive shuffled.
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(3 * SPAN, SPAN, 2 * SPAN, SPAN + 5, 2 * SPAN + 5));
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 4 * SPAN, 10_000);

        Result empty = extractor.next();
        Result result = extractor.next();

        assertThat(empty.data().isPresent(), equalTo(false));
        assertThat(times(result), contains(SPAN, SPAN + 5, 2 * SPAN, 2 * SPAN + 5, 3 * SPAN));
        assertThat(result.rowCount(), equalTo(5L));
        assertThat(extractor.hasNext(), equalTo(false));
    }

    public void testCapExceededFallsBackToSingleBuckets() throws IOException {
        // The first bucket is empty, so the planner then grows the window to three buckets.
        FakeRowSource rows = new FakeRowSource((start, end) -> {
            if (start < SPAN) {
                return List.of();
            }
            return end - start > SPAN ? manyRows(start, 10_000) : List.of(start);
        });
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 4 * SPAN, 10_000);

        Result first = extractor.next();
        assertThat(first.data().isPresent(), equalTo(false));
        Result second = extractor.next();

        assertThat(
            rows.reads,
            contains(new SearchInterval(0, SPAN), new SearchInterval(SPAN, 4 * SPAN), new SearchInterval(SPAN, 2 * SPAN))
        );
        assertThat(times(second), contains(SPAN));
        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    public void testTruncatedSingleBucketIsIncomplete() throws IOException {
        FakeRowSource rows = new FakeRowSource((start, end) -> manyRows(start, 5_000));
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 2 * SPAN, 5_000);

        Result first = extractor.next();
        extractor.next();

        assertThat(first.rowCount(), equalTo(5_000L));
        assertThat(extractor.getIncompleteSearchInterval().get(), equalTo(new SearchInterval(0, SPAN)));
    }

    public void testCancelDropsBufferedRows() throws IOException {
        EsqlWindowedDataExtractor[] holder = new EsqlWindowedDataExtractor[1];
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(0L, 1L, 2L));
        rows.afterFirstRow = () -> holder[0].cancel();
        holder[0] = extractor(rows, 0, SPAN, 10_000);

        Result result = holder[0].next();

        assertThat(result.data().isPresent(), equalTo(false));
        assertThat(result.rowCount(), equalTo(0L));
        assertThat(holder[0].hasNext(), equalTo(false));
        assertThat(rows.cancelled, equalTo(true));
    }

    public void testSkippedClusterFailsTheWindowAndKeepsItsState() throws IOException {
        LinkedClusterState skipped = new LinkedClusterState("remote", LinkedClusterState.Status.SKIPPED, "down", 0);
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(start));
        // The sync row source fails a read whose response has a skipped cluster, after it recorded the state.
        rows.skippedOnRead = 2;
        rows.skippedState = skipped;
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 2 * SPAN, 10_000);

        Result first = extractor.next();
        expectThrows(ResourceNotFoundException.class, extractor::next);

        assertThat(times(first), contains(0L));
        assertThat(first.linkedClusterStates(), empty());
        assertThat(extractor.getLinkedClusterStates(), contains(skipped));
    }

    public void testLookbackSkipsToEarliestData() throws IOException {
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(1000 * SPAN + 5));
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 2000 * SPAN, 10_000, new DataSummary(1000 * SPAN + 5, 1000 * SPAN + 5, 1));

        Result result = extractor.next();

        assertThat(rows.reads.get(0).startMs(), equalTo(1000 * SPAN));
        assertThat(times(result), contains(1000 * SPAN + 5));
    }

    public void testNoDataEndsAfterSummary() throws IOException {
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(start));
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, 2000 * SPAN, 10_000, new DataSummary(null, null, 0));

        Result result = extractor.next();

        assertThat(result.data().isPresent(), equalTo(false));
        assertThat(rows.reads, empty());
        assertThat(extractor.hasNext(), equalTo(false));
    }

    public void testRealtimeWindowIssuesNoSummaryQuery() throws IOException {
        FakeRowSource rows = new FakeRowSource((start, end) -> List.of(start));
        EsqlDataExtractorContext context = new EsqlDataExtractorContext("job", "FROM x", TIME_FIELD, 0, SPAN, Map.of(), null, null, null);
        EsqlWindowedDataExtractor extractor = new EsqlWindowedDataExtractor(rows, context, () -> {
            throw new AssertionError("no summary expected");
        }, SPAN, false, 1000 * SPAN, 10_000);

        assertThat(times(extractor.next()), contains(0L));
    }

    public void testNextAfterCancelReturnsEmptyResult() throws IOException {
        EsqlWindowedDataExtractor extractor = extractor(new FakeRowSource((start, end) -> List.of(start)), 0, SPAN, 10_000);
        extractor.cancel();

        assertThat(extractor.next().data().isPresent(), equalTo(false));
    }

    public void testFailedReadThrowsAndLeavesNoIncompleteInterval() {
        FakeRowSource rows = new FakeRowSource((start, end) -> { throw new IllegalStateException("boom"); });
        EsqlWindowedDataExtractor extractor = extractor(rows, 0, SPAN, 10_000);

        expectThrows(IllegalStateException.class, extractor::next);

        assertThat(extractor.getIncompleteSearchInterval().isPresent(), equalTo(false));
    }

    private static EsqlWindowedDataExtractor extractor(FakeRowSource rows, long start, long end, long effectiveRowLimit) {
        return extractor(rows, start, end, effectiveRowLimit, new DataSummary(start, end, 1));
    }

    private static EsqlWindowedDataExtractor extractor(
        FakeRowSource rows,
        long start,
        long end,
        long effectiveRowLimit,
        DataSummary dataSummary
    ) {
        EsqlDataExtractorContext context = new EsqlDataExtractorContext(
            "job",
            "FROM x",
            TIME_FIELD,
            start,
            end,
            Map.of(),
            null,
            null,
            null
        );
        boolean multiBucket = end - start > SPAN;
        return new EsqlWindowedDataExtractor(rows, context, () -> dataSummary, SPAN, multiBucket, 1000 * SPAN, effectiveRowLimit);
    }

    private static List<Long> manyRows(long start, int count) {
        List<Long> times = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            times.add(start);
        }
        return times;
    }

    private static List<Long> times(Result result) throws IOException {
        List<Long> times = new ArrayList<>();
        if (result.data().isPresent()) {
            String ndjson = new String(result.data().get().readAllBytes(), StandardCharsets.UTF_8);
            for (String line : ndjson.split("\n")) {
                times.add(Long.parseLong(line.replaceAll(".*\"" + TIME_FIELD + "\":(\\d+).*", "$1")));
            }
        }
        return times;
    }

    /** Stands in for the ES|QL response: every window read returns the row times the function gives for the window range. */
    private static final class FakeRowSource implements EsqlRowSource {
        final List<SearchInterval> reads = new ArrayList<>();
        final BiFunction<Long, Long, List<Long>> timesForWindow;
        List<LinkedClusterState> states = List.of();
        int skippedOnRead = -1;
        LinkedClusterState skippedState;
        Runnable afterFirstRow = () -> {};
        boolean cancelled;

        FakeRowSource(BiFunction<Long, Long, List<Long>> timesForWindow) {
            this.timesForWindow = timesForWindow;
        }

        @Override
        public long read(String query, QueryBuilder filter, List<EsqlQueryParam> params, RowConsumer consumer) throws IOException {
            RangeQueryBuilder range = (RangeQueryBuilder) filter;
            long start = ((Number) range.from()).longValue();
            long end = ((Number) range.to()).longValue();
            reads.add(new SearchInterval(start, end));
            if (reads.size() == skippedOnRead) {
                states = List.of(skippedState);
                throw new ResourceNotFoundException("remote cluster skipped");
            }
            List<Long> times = timesForWindow.apply(start, end).stream().filter(t -> t >= start && t < end).toList();
            consumer.columns(List.of(column(TIME_FIELD, "date"), column("count", "long")));
            long seen = 0;
            for (long time : times) {
                seen++;
                String iso = Instant.ofEpochMilli(time).toString();
                boolean more = consumer.row(List.of(iso, 1L), iso);
                if (seen == 1) {
                    afterFirstRow.run();
                }
                if (more == false) {
                    break;
                }
            }
            return seen;
        }

        @Override
        public List<LinkedClusterState> linkedClusterStates() {
            return states;
        }

        @Override
        public void cancel() {
            cancelled = true;
        }
    }

    private static ColumnInfo column(String name, String outputType) {
        ColumnInfo col = mock(ColumnInfo.class);
        when(col.name()).thenReturn(name);
        when(col.outputType()).thenReturn(outputType);
        return col;
    }
}
