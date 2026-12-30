/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.http.HttpChannel;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.rest.AbstractRestChannel;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamIdTests;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.MAX_BYTES_SET;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.MAX_ROWS_SET;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.STORE;
import static org.elasticsearch.xpack.esql.telemetry.StreamMetrics.TERMINATION;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class EsqlStreamResponseListenerTests extends ESTestCase {

    private static final StreamedQueryStats NO_STATS = new StreamedQueryStats(false, 0L, List.of());

    private BlockFactory blockFactory;
    private RecordingMeterRegistry meterRegistry;
    private StreamMetrics streamMetrics;
    private ThreadPool threadPool;

    private final StreamId storedStreamId = StreamIdTests.randomStreamId();

    @Before
    public void newBlockFactory() {
        blockFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
    }

    @Before
    public void newStreamMetrics() {
        meterRegistry = new RecordingMeterRegistry();
        streamMetrics = new StreamMetrics(meterRegistry);
    }

    @After
    public void blockFactoryEmpty() {
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    @After
    public void terminateThreadPool() {
        if (threadPool != null) {
            terminate(threadPool);
        }
    }

    @SuppressWarnings("unchecked")
    public void testSinglePage() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);

        Drained drained = drainStream(s, List.of(buildSimplePage(42, "alice")), 100L, List.of());
        assertNotNull(s.response());
        assertThat(s.response().status(), equalTo(RestStatus.OK));
        assertThat(s.response().contentType(), equalTo("application/x-ndjson"));

        List<Map<String, Object>> cols = (List<Map<String, Object>>) drained.columns().get("columns");
        assertThat(cols.size(), equalTo(2));
        assertThat(cols.get(0), equalTo(Map.of("name", "id", "type", "integer")));
        assertThat(cols.get(1), equalTo(Map.of("name", "name", "type", "keyword")));

        assertThat(drained.rows(), equalTo(List.of(List.of(42, "alice"))));

        assertThat(
            drained.footer(),
            equalTo(Map.of("status", 200, "took", 100, "is_partial", false, "warnings", List.of(), "complete", true))
        );
    }

    public void testMultiplePages() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        List<Page> pages = List.of(buildSimplePage(1, "a"), buildSimplePage(2, "b"), buildSimplePage(3, "c"));
        Drained drained = drainStream(s, pages, 50L, List.of());

        assertThat(drained.rows(), equalTo(List.of(List.of(1, "a"), List.of(2, "b"), List.of(3, "c"))));
        assertThat(drained.footer(), not(hasKey("next_offset")));
    }

    public void testEachRowIsOneLine() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 4));

        String raw = encodeBodyPart(pagePart).utf8ToString();
        assertTrue("every row must end with a newline", raw.endsWith("\n"));
        String[] lines = raw.split("\n");
        assertThat("a page of three rows must be written as three lines", lines.length, equalTo(3));
        for (int i = 0; i < lines.length; i++) {
            assertThat("a row is a bare JSON array with no wrapper", lines[i], equalTo("[" + i + ",\"xxxx\"]"));
        }
        s.response().close();
    }

    public void testNextOffsetCountsRowsAcrossPages() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 0);
        Drained drained = drainStream(s, List.of(buildLargePage(3, 1), buildLargePage(2, 1)), incompleteStoredFooter());

        assertThat(drained.rows().size(), equalTo(5));
        assertThat(drained.footer().get("next_offset"), equalTo(5));
        assertThat(drained.footer().get("complete"), equalTo(false));
    }

    /** The bytes of the columns line for {@link #simpleColumns()}, measured rather than hard-coded. */
    private int columnsLineBytes() throws IOException {
        Subscribed probe = subscribe(StreamOptions.NONE);
        probe.producer().addPage(buildSimplePage(0, "x"));
        int bytes = encodeBodyPart(probe.response().chunkedContent()).length();
        probe.response().close();
        return bytes;
    }

    /** The size of the first line of the read of a stored stream, which has the id of the stream as well as the columns. */
    private int storedColumnsLineBytes() throws IOException {
        Subscribed probe = subscribeStored(StreamOptions.NONE, 0);
        probe.producer().addPage(buildSimplePage(0, "x"));
        int bytes = encodeBodyPart(probe.response().chunkedContent()).length();
        probe.response().close();
        return bytes;
    }

    /** A row of {@link #buildLargePage} with a one-character value and a one-digit id, as a line: {@code [0,"x"]} and a newline. */
    private static final int ROW_LINE_BYTES = 8;

    /**
     * Sends one page of {@code pageRows} rows to a response with the given limits, where the limit falls inside the page,
     * and returns the rows that were written and the last line. Checks that releasing the response cancels the subscription,
     * which is what stops the query.
     */
    private Drained sendOnePageEndingAtLimit(StreamOptions options, int pageRows) throws IOException {
        Subscribed s = subscribe(options);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(pageRows, 1));
        List<List<Object>> rows = decodeRows(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {});
        assertTrue("a response that ends at a limit ends with the last line", footerPart.isLastPart());
        Map<String, Object> footer = decodeLine(footerPart);
        assertFalse("the subscription stays open until the response is released", s.publisher().isClosed());
        s.response().close();
        assertTrue("releasing the response cancels the subscription, which stops the query", s.publisher().isClosed());
        return new Drained(Map.of(), rows, footer);
    }

    public void testStoreFailureReplacesTheFooter() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT));
        s.listener().onStoreFailure(new IllegalStateException("store failed"));

        Drained drained = drainStream(s, List.of(buildSimplePage(1, "a")), 100L, List.of());

        assertThat(drained.rows(), equalTo(List.of(List.of(1, "a"))));
        assertThat(drained.footer().get("complete"), equalTo(false));
        assertThat(drained.footer(), hasKey("error"));
    }

    public void testStoreFailureReplacesTheLimitFooter() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT));
        s.listener().onStoreFailure(new IllegalStateException("store failed"));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(3));

        Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> {}));

        assertThat(footer.get("complete"), equalTo(false));
        assertThat(footer, hasKey("error"));
        s.response().close();
    }

    public void testStoreFailureWithMaxRowsZeroStillSendsTheResponse() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));

        s.listener().onStoreFailure(new IllegalStateException("store failed"));

        RestResponse response = s.response();
        assertNotNull("the response must be sent even though the query was stopped", response);
        ChunkedRestResponseBodyPart columnsPart = response.chunkedContent();
        assertThat(decodeLine(columnsPart), hasKey("columns"));
        ChunkedRestResponseBodyPart footerPart = nextPart(columnsPart, () -> {});
        assertTrue(footerPart.isLastPart());
        Map<String, Object> footer = decodeLine(footerPart);
        assertThat(footer.get("complete"), equalTo(false));
        assertThat(footer, hasKey("error"));
        response.close();
        assertTrue(s.publisher().isClosed());
    }

    public void testStoreFailureWhenAPageFillsTheLimitExactlyStillSendsTheLastLine() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(2));

        s.listener().onStoreFailure(new IllegalStateException("store failed"));

        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {});
        assertTrue(footerPart.isLastPart());
        Map<String, Object> footer = decodeLine(footerPart);
        assertThat(footer.get("complete"), equalTo(false));
        assertThat(footer, hasKey("error"));
        s.response().close();
        assertTrue(s.publisher().isClosed());
    }

    public void testStoreFailureAfterTheLimitStopsTheQuery() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT));
        decodeRows(sendFirstPage(s, buildLargePage(5, 1)));
        assertFalse(s.publisher().isClosed());

        s.listener().onStoreFailure(new RuntimeException("store failed"));

        assertTrue(s.publisher().isClosed());
        s.response().close();
    }

    public void testStoreFailureBeforeTheLimitKeepsTheQueryRunning() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 100, StreamOptions.NO_LIMIT));
        decodeRows(sendFirstPage(s, buildLargePage(5, 1)));

        s.listener().onStoreFailure(new RuntimeException("store failed"));

        assertFalse(s.publisher().isClosed());
        s.response().close();
    }

    private static void assertLimitFooter(Map<String, Object> footer) {
        assertThat(footer.get("status"), equalTo(200));
        assertThat(footer.get("is_partial"), equalTo(false));
        assertThat("a response that ended at a limit is not complete", footer.get("complete"), equalTo(false));
        assertThat("the rows that were not sent are not stored, so they cannot be read", footer, not(hasKey("next_offset")));
        assertThat(footer, hasKey("took"));
        assertThat(footer, not(hasKey("error")));
        assertThat("the query did not finish, so there are no statistics", footer, not(hasKey("documents_found")));
    }

    public void testMaxRowsInsideAPage() throws IOException {
        Drained drained = sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT), 5);
        assertThat(drained.rows(), equalTo(List.of(List.of(0, "x"), List.of(1, "x"), List.of(2, "x"))));
        assertLimitFooter(drained.footer());
    }

    /** The last line of a response that ended at a limit reports the failures the query recorded, not a fixed false. */
    public void testLimitFooterReportsIsPartial() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT), () -> true);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        decodeRows(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {});
        Map<String, Object> footer = decodeLine(footerPart);
        assertThat(footer.get("is_partial"), equalTo(true));
        assertThat(footer.get("complete"), equalTo(false));
        s.response().close();
    }

    /**
     * An earlier phase's warnings are not in the response headers, so the last line must take them from the completed work.
     * Otherwise it says {@code is_partial: true} without the warning that explains why.
     */
    public void testLimitFooterReportsCompletedPhaseWarnings() throws IOException {
        Set<String> completedWarnings = new LinkedHashSet<>();
        Subscribed s = subscribe(
            simpleColumns(),
            null,
            ZoneOffset.UTC,
            new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT),
            () -> true,
            () -> Set.copyOf(completedWarnings),
            new ThreadContext(Settings.EMPTY)
        );
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        // Reported by an earlier phase after the stream started: the next page brings it.
        completedWarnings.add("Line 1:1: skipped a row; results are partial");
        decodeRows(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> s.producer().addPage(buildLargePage(2, 1)));
        Map<String, Object> footer = decodeLine(footerPart);
        assertThat(footer.get("is_partial"), equalTo(true));
        assertThat(footer.get("warnings"), equalTo(List.of("Line 1:1: skipped a row; results are partial")));
        s.response().close();
    }

    /** The flag comes with each page, so a failure recorded after the stream started still shows. */
    public void testLimitFooterReadsIsPartialOfTheLastPage() throws IOException {
        AtomicBoolean partial = new AtomicBoolean(false);
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT), partial::get);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        partial.set(true);
        decodeRows(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> s.producer().addPage(buildLargePage(2, 1)));
        assertThat(decodeLine(footerPart).get("is_partial"), equalTo(true));
        s.response().close();
    }

    public void testLimitFooterReportsTheTookOfTheQuery() throws IOException {
        AtomicLong clock = new AtomicLong();
        AtomicLong queryTook = new AtomicLong(7);
        Subscribed s = subscribeWithStats(
            new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT),
            clock::get,
            () -> new StreamedQueryStats(false, queryTook.get(), List.of())
        );
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        decodeRows(pagePart);
        queryTook.set(42);
        clock.addAndGet(TimeUnit.SECONDS.toNanos(5));
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> s.producer().addPage(buildLargePage(2, 1)));
        assertThat(decodeLine(footerPart).get("took"), equalTo(42));
        s.response().close();
    }

    public void testFailureBeforeTheFirstPageReportsTheStatsOfTheStart() throws IOException {
        Subscribed s = subscribeWithStats(StreamOptions.NONE, System::nanoTime, () -> new StreamedQueryStats(true, 17L, List.of("w1")));
        s.publisher().failStream(new ElasticsearchStatusException("boom", RestStatus.BAD_REQUEST));
        Map<String, Object> line = decodeLine(s.response().chunkedContent());
        assertThat(line.get("took"), equalTo(17));
        assertThat(line.get("is_partial"), equalTo(true));
        assertThat(line.get("warnings"), equalTo(List.of("w1")));
    }

    /**
     * The last line carries the query's warnings even when it is built on a thread whose context has none of them, as the
     * HTTP thread's context is. That is the case when the limit falls inside a page, and when it falls on a page boundary.
     */
    public void testLimitFooterKeepsQueryWarningsOnAnotherThreadContext() throws IOException {
        // Limit inside a page: the last line is built while the page's rows are encoded.
        ThreadContext insideContext = new ThreadContext(Settings.EMPTY);
        insideContext.addResponseHeader("Warning", HeaderWarning.formatWarning("limit added"));
        Subscribed inside = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT), insideContext);
        try (ThreadContext.StoredContext ignored = insideContext.stashContext()) {
            ChunkedRestResponseBodyPart pagePart = sendFirstPage(inside, buildLargePage(5, 1));
            assertThat(decodeRows(pagePart).size(), equalTo(3));
            Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> {}));
            assertLimitFooter(footer);
            assertThat(footer.get("warnings"), equalTo(List.of("limit added")));
        }
        inside.response().close();

        // Limit on a page boundary: the last line is built when the next page arrives.
        ThreadContext boundaryContext = new ThreadContext(Settings.EMPTY);
        boundaryContext.addResponseHeader("Warning", HeaderWarning.formatWarning("limit added"));
        Subscribed boundary = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT), boundaryContext);
        try (ThreadContext.StoredContext ignored = boundaryContext.stashContext()) {
            ChunkedRestResponseBodyPart pagePart = sendFirstPage(boundary, buildLargePage(2, 1));
            assertThat(decodeRows(pagePart).size(), equalTo(2));
            Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> boundary.producer().addPage(buildLargePage(2, 1))));
            assertLimitFooter(footer);
            assertThat(footer.get("warnings"), equalTo(List.of("limit added")));
        }
        boundary.response().close();
    }

    public void testMaxRowsOnAPageBoundaryFollowedByAnotherPage() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(2));
        // The limit is filled exactly, so whether the result goes on is only known when the next signal arrives.
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> s.producer().addPage(buildLargePage(2, 1)));
        assertTrue(footerPart.isLastPart());
        assertLimitFooter(decodeLine(footerPart));
        s.response().close();
        assertTrue(s.publisher().isClosed());
    }

    /** A result exactly as large as {@code max_rows} is complete: nothing was left unsent. */
    public void testMaxRowsEqualToTheResultSizeIsComplete() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT));
        Drained drained = drainStream(s, List.of(buildLargePage(3, 1)), 5L, List.of());

        assertThat(drained.rows().size(), equalTo(3));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat(drained.footer(), not(hasKey("next_offset")));
    }

    public void testMaxRowsLargerThanTheResultIsComplete() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 100, StreamOptions.NO_LIMIT));
        Drained drained = drainStream(s, List.of(buildLargePage(3, 1), buildLargePage(2, 1)), 5L, List.of());

        assertThat(drained.rows().size(), equalTo(5));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat(drained.footer(), not(hasKey("next_offset")));
    }

    /** With {@code max_rows: 0} the response is the columns line and the last line, and no row is written. */
    public void testMaxRowsZeroWritesNoRows() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        s.producer().addPage(buildLargePage(2, 1));

        RestResponse response = s.response();
        assertNotNull("the first page proves the result is not empty, so the response is sent", response);
        assertThat(response.status(), equalTo(RestStatus.OK));
        ChunkedRestResponseBodyPart columnsPart = response.chunkedContent();
        assertThat(decodeLine(columnsPart), hasKey("columns"));
        ChunkedRestResponseBodyPart footerPart = nextPart(columnsPart, () -> {});
        assertTrue(footerPart.isLastPart());
        assertLimitFooter(decodeLine(footerPart));
        response.close();
        assertTrue(s.publisher().isClosed());
    }

    /** An empty result is complete whatever {@code max_rows} is, because no page ever shows that more rows exist. */
    public void testMaxRowsZeroOnAnEmptyResultIsComplete() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        Drained drained = drainStream(s, List.of(), 5L, List.of());

        assertThat(drained.rows(), equalTo(List.of()));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat(drained.footer(), not(hasKey("next_offset")));
    }

    public void testMaxBytesStopsBetweenRows() throws IOException {
        // The columns line and exactly two row lines fill the limit, so a third row is not written.
        StreamOptions options = new StreamOptions(
            StreamOptions.Store.NONE,
            StreamOptions.NO_LIMIT,
            columnsLineBytes() + 2 * ROW_LINE_BYTES
        );
        Drained drained = sendOnePageEndingAtLimit(options, 5);

        assertThat(drained.rows(), equalTo(List.of(List.of(0, "x"), List.of(1, "x"))));
        assertLimitFooter(drained.footer());
    }

    public void testMaxBytesAlwaysWritesTheFirstRow() throws IOException {
        // The columns line alone is larger than the limit, but a response with a limit still makes progress.
        Drained drained = sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, StreamOptions.NO_LIMIT, 1), 5);

        assertThat(drained.rows(), equalTo(List.of(List.of(0, "x"))));
        assertLimitFooter(drained.footer());
    }

    public void testMaxBytesAcrossPages() throws IOException {
        StreamOptions options = new StreamOptions(
            StreamOptions.Store.NONE,
            StreamOptions.NO_LIMIT,
            columnsLineBytes() + 3 * ROW_LINE_BYTES
        );
        Subscribed s = subscribe(options);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(2, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(2));
        // One more row still fits, so the second page starts to be written, and its second row would pass the limit.
        pagePart = nextPart(pagePart, () -> s.producer().addPage(buildLargePage(2, 1)));
        assertThat("the third row fits; the fourth does not and is not written", decodeRows(pagePart).size(), equalTo(1));
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {});
        assertTrue(footerPart.isLastPart());
        assertLimitFooter(decodeLine(footerPart));
        s.response().close();
    }

    public void testTheFirstLimitReachedWins() throws IOException {
        Drained byRows = sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 1, ByteSizeValue.ofGb(1).getBytes()), 5);
        assertThat(byRows.rows().size(), equalTo(1));
        assertLimitFooter(byRows.footer());

        Drained byBytes = sendOnePageEndingAtLimit(
            new StreamOptions(StreamOptions.Store.NONE, 4, columnsLineBytes() + 2 * ROW_LINE_BYTES),
            5
        );
        assertThat(byBytes.rows().size(), equalTo(2));
        assertLimitFooter(byBytes.footer());
    }

    /** Only one last line is ever written: a failure that arrives after the response ended at a limit is dropped. */
    public void testFailureAfterTheLimitWasReachedIsIgnored() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(2));
        s.publisher().failStream(new RuntimeException("late failure"));

        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {});
        assertTrue(footerPart.isLastPart());
        assertLimitFooter(decodeLine(footerPart));
        s.response().close();
    }

    public void testFooterWithWarnings() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        Drained drained = drainStream(s, List.of(), 42L, List.of("warning1", "warning2"));

        assertThat(
            drained.footer(),
            equalTo(Map.of("status", 200, "took", 42, "is_partial", false, "warnings", List.of("warning1", "warning2"), "complete", true))
        );
    }

    @SuppressWarnings("unchecked")
    public void testFooterWithProfile() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);

        // Build a minimal profile stub: a ChunkedToXContent that renders {"profile":{"k":"v"}}.
        StreamFooter footer = new StreamFooter(
            200,
            10L,
            false,
            List.of(),
            null,
            null,
            null,
            params -> List.<ToXContent>of((b, p) -> b.startObject("profile").field("k", "v").endObject()).iterator(),
            true,
            0L
        );

        // The response is only sent once the footer arrives, so complete the publisher first and then drain.
        s.producer().finish();
        s.publisher().completeWithFooter(footer);
        assertTrue("expected a chunked response", s.response().isChunked());
        ChunkedRestResponseBodyPart currentPart = s.response().chunkedContent();
        List<Map<String, Object>> lines = new ArrayList<>();
        lines.add(decodeLine(currentPart));

        ChunkedRestResponseBodyPart footerPart = nextPart(currentPart, () -> {});
        assertTrue("footer must be the last part", footerPart.isLastPart());
        lines.add(decodeLine(footerPart));

        assertThat(lines.size(), equalTo(2));
        Map<String, Object> footerLine = lines.get(1);
        assertThat("profile key must be present in footer", footerLine, hasKey("profile"));
        Map<String, Object> profile = (Map<String, Object>) footerLine.get("profile");
        assertThat("profile content must be rendered", profile.get("k"), equalTo("v"));
        // Existing fields must still be present.
        assertThat(footerLine.get("status"), equalTo(200));
        assertThat(footerLine.get("took"), equalTo(10));
        assertThat(footerLine.get("is_partial"), equalTo(false));
        assertThat(footerLine.get("complete"), equalTo(true));
        assertThat(footerLine, not(hasKey("next_offset")));
    }

    public void testLargeFooterSplitsAcrossChunks() throws IOException {
        // Build a profile stub that produces many small chunks.
        final int chunkCount = 100;
        StreamFooter footer = new StreamFooter(200, 0L, false, List.of(), null, null, null, params -> new Iterator<ToXContent>() {
            private int remaining = chunkCount;

            @Override
            public boolean hasNext() {
                return remaining > 0;
            }

            @Override
            public ToXContent next() {
                if (remaining-- <= 0) {
                    throw new java.util.NoSuchElementException();
                }
                final int idx = chunkCount - remaining;
                return (b, p) -> b.field("f" + idx, idx);
            }
        }, true, 0L);

        Subscribed s = subscribe(simpleColumns(), null);
        // The response is only sent once the footer arrives, so complete the publisher first.
        s.producer().finish();
        s.publisher().completeWithFooter(footer);
        assertTrue("expected a chunked response", s.response().isChunked());
        ChunkedRestResponseBodyPart currentPart = s.response().chunkedContent();
        // Consume the columns part.
        encodeBodyPart(currentPart);

        ChunkedRestResponseBodyPart footerPart = nextPart(currentPart, () -> {});
        assertTrue("footer must be the last part", footerPart.isLastPart());

        // Encode with a tiny sizeHint to force multiple chunks.
        List<ReleasableBytesReference> refs = new ArrayList<>();
        int encodedChunks = 0;
        while (footerPart.isPartComplete() == false) {
            refs.add(footerPart.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE));
            encodedChunks++;
        }
        assertThat("large footer must encode in more than one chunk", encodedChunks, greaterThan(1));

        // The reassembled bytes must be valid JSON followed by exactly one newline.
        String raw = CompositeBytesReference.of(refs.toArray(new BytesReference[0])).utf8ToString();
        assertTrue("footer must end with a newline", raw.endsWith("\n"));
        Map<String, Object> parsed = parseJson(raw.strip());
        refs.forEach(ReleasableBytesReference::close);

        // All profile fields must be present.
        for (int i = 1; i <= chunkCount; i++) {
            assertThat("field f" + i + " must be present in the reassembled footer", parsed, hasKey("f" + i));
        }
        assertThat("status must be present", parsed, hasKey("status"));
    }

    public void testFooterIsPartial() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        Drained drained = drainStream(s, List.of(), 10L, List.of(), true);

        assertThat(drained.footer().get("is_partial"), equalTo(true));
        assertThat(
            "every row the query produced was sent, so a partial result is still complete",
            drained.footer().get("complete"),
            equalTo(true)
        );
    }

    public void testEmptyResults() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        Drained drained = drainStream(s, List.of(), 10L, List.of());
        assertThat(s.response().status(), equalTo(RestStatus.OK));
        assertThat(drained.columns(), hasKey("columns"));
        assertThat(drained.rows().size(), equalTo(0));
        assertThat(drained.footer().get("took"), equalTo(10));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat(drained.footer(), not(hasKey("next_offset")));
    }

    @SuppressWarnings("unchecked")
    public void testDropNullColumns() throws IOException {
        List<ColumnInfoImpl> allColumns = List.of(
            new ColumnInfoImpl("id", "integer", null),
            new ColumnInfoImpl("tags", "keyword", null),
            new ColumnInfoImpl("name", "keyword", null)
        );
        boolean[] nullColumns = { false, true, false };
        Subscribed s = subscribe(allColumns, nullColumns);

        Block idBlock = blockFactory.newIntArrayVector(new int[] { 7 }, 1).asBlock();
        BytesRefBlock.Builder tagsBuilder = blockFactory.newBytesRefBlockBuilder(1);
        tagsBuilder.appendNull();
        Block tagsBlock = tagsBuilder.build();
        BytesRefBlock.Builder nameBuilder = blockFactory.newBytesRefBlockBuilder(1);
        nameBuilder.appendBytesRef(new BytesRef("bob"));
        Block nameBlock = nameBuilder.build();
        Page page = new Page(idBlock, tagsBlock, nameBlock);
        s.producer().addPage(page);

        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        Map<String, Object> columnsMap = decodeLine(columnsPart);
        List<Map<String, Object>> allCols = (List<Map<String, Object>>) columnsMap.get("all_columns");
        assertThat(allCols.size(), equalTo(3));

        List<Map<String, Object>> visibleCols = (List<Map<String, Object>>) columnsMap.get("columns");
        assertThat(visibleCols.size(), equalTo(2));
        assertThat(visibleCols.get(0).get("name"), equalTo("id"));
        assertThat(visibleCols.get(1).get("name"), equalTo("name"));

        ChunkedRestResponseBodyPart pagePart = nextPart(columnsPart, () -> {});

        assertThat(decodeRows(pagePart), equalTo(List.of(List.of(7, "bob"))));

        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(0L, List.of(), false);
        });
        assertThat(decodeLine(footerPart), not(hasKey("next_offset")));
    }

    public void testOnFailureRuntimeException() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);
        listener.onFailure(new RuntimeException("exception"));

        RestResponse restResponse = channel.capturedResponse();
        assertThat(restResponse.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertThat(channel.errors().get(), equalTo(1));

        assertErrorLine(restResponse.chunkedContent(), 500, "runtime_exception", "exception", null);
        assertTrue("error part should be the last part", restResponse.chunkedContent().isLastPart());
    }

    public void testOnFailureElasticsearchStatusException() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);
        listener.onFailure(new ElasticsearchStatusException("not allowed", RestStatus.FORBIDDEN));

        RestResponse restResponse = channel.capturedResponse();
        assertThat(restResponse.status(), equalTo(RestStatus.FORBIDDEN));

        assertErrorLine(restResponse.chunkedContent(), 403, "status_exception", null, null);
    }

    public void testErrorTypeIsCanonicalExceptionNameAfterUnwrapping() throws IOException {
        ElasticsearchStatusException cause = new ElasticsearchStatusException("not allowed", RestStatus.FORBIDDEN);
        RemoteTransportException wrapper = new RemoteTransportException("node/action", cause);

        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);
        listener.onFailure(wrapper);

        RestResponse restResponse = channel.capturedResponse();
        assertThat(restResponse.status(), equalTo(RestStatus.FORBIDDEN));

        String expectedType = ElasticsearchException.getExceptionName(ExceptionsHelper.unwrapCause(wrapper));
        assertErrorLine(restResponse.chunkedContent(), 403, expectedType, null, null);
    }

    public void testFailStreamMidStream() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new RuntimeException("compute failed")));

        assertErrorLine(errorPart, 500, "runtime_exception", "compute failed", null);
        assertTrue("error part should be the last part", errorPart.isLastPart());
    }

    /**
     * The last line of a failed stream reports the peak memory of the query, without the other stats.
     */
    public void testFailStreamReportsThePeakMemory() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        encodeBodyPart(pagePart);
        RuntimeException failure = new RuntimeException("compute failed");
        long peakMemoryBytes = randomLongBetween(1, Integer.MAX_VALUE);
        StreamFooter footer = new StreamFooter(500, 1, false, List.of(), null, null, failure, null, false, peakMemoryBytes);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(failure, footer));

        Map<String, Object> line = decodeLine(errorPart);
        assertThat(line, hasKey("error"));
        assertThat(((Number) line.get("search_peak_memory_bytes")).longValue(), equalTo(peakMemoryBytes));
        assertThat(line, not(hasKey("documents_found")));
    }

    public void testFailStreamMidStreamReportsTheRowsAlreadyWritten() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 0);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 1));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new RuntimeException("compute failed")));

        assertErrorLine(errorPart, 500, "runtime_exception", "compute failed", 3);
    }

    public void testFailStreamNoContinuationOutstanding() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        assertFalse("page part must not be the last part before the error arrives", pagePart.isLastPart());
        s.publisher().failStream(new RuntimeException("compute failed mid-write"));
        assertFalse("page part must still not be the last part after failStream", pagePart.isLastPart());
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> {});
        assertErrorLine(errorPart, 500, "runtime_exception", "compute failed mid-write", null);
        assertTrue("error part should be the last part", errorPart.isLastPart());
    }

    /**
     * If the stream fails after the success footer was published, buffered pages are dropped, so the terminal
     * line must report the failure rather than echo the stored success footer.
     */
    public void testFailStreamAfterCompleteWithFooterReportsIncomplete() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        // No demand is outstanding, so this page stays buffered and is dropped by failStream.
        s.producer().addPage(buildSimplePage(2, "second"));
        s.producer().finish();
        s.publisher().completeWithFooter(0L, List.of(), false);
        s.publisher().failStream(new RuntimeException("post-footer failure"));
        assertThat("only the first page is written", decodeRows(pagePart).size(), equalTo(1));
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> {});

        assertErrorLine(errorPart, 500, "runtime_exception", "post-footer failure", null);
        assertTrue("error part should be the last part", errorPart.isLastPart());
    }

    public void testDoubleTerminalEmitsOnce() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new RuntimeException("first failure")));
        assertErrorLine(errorPart, 500, "runtime_exception", "first failure", null);
        assertTrue("error part should be the last part", errorPart.isLastPart());
        s.listener().onFailure(new RuntimeException("second failure"));
        assertThat(s.channel().capturedResponse().status(), equalTo(RestStatus.OK));
    }

    public void testInFlightPageIsReleasedWhenChannelDies() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        assertNotNull(pagePart);
        s.response().close();
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    public void testInFlightPageNotDoubleReleasedAfterEncode() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(2, "bob"));
        assertNotNull(pagePart);
        encodeBodyPart(pagePart);
        s.response().close();
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    public void testLargePageSplitsAcrossChunks() throws IOException {
        final int rowCount = 50;
        Subscribed s = subscribe(simpleColumns(), null);

        final int valueLength = 300;
        Page page = buildLargePage(rowCount, valueLength);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, page);

        List<ReleasableBytesReference> refs = new ArrayList<>();
        int chunkCount = 0;
        while (pagePart.isPartComplete() == false) {
            ReleasableBytesReference chunk = pagePart.encodeChunk(1024, BytesRefRecycler.NON_RECYCLING_INSTANCE);
            assertTrue("a chunk must end on a row boundary", chunk.utf8ToString().endsWith("\n"));
            refs.add(chunk);
            chunkCount++;
        }
        assertThat("large page must encode in more than one chunk", chunkCount, greaterThan(1));

        String raw = CompositeBytesReference.of(refs.toArray(new BytesReference[0])).utf8ToString();
        refs.forEach(ReleasableBytesReference::close);

        String[] lines = raw.split("\n");
        assertThat("all rows must be present after multi-chunk reassembly", lines.length, equalTo(rowCount));
        for (int i = 0; i < rowCount; i++) {
            assertThat("row " + i + " must have the correct id", parseJsonArray(lines[i]).get(0), equalTo(i));
        }

        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(0L, List.of(), false);
        });
        assertThat(decodeLine(footerPart), not(hasKey("next_offset")));
        s.response().close();
    }

    public void testReleaseAfterPartialEncodeThrows() throws IOException {
        final int rowCount = 50;
        Subscribed s = subscribe(simpleColumns(), null);

        Page page = buildLargePage(rowCount, 300);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, page);
        assertFalse("page part must not be complete before any encoding", pagePart.isPartComplete());

        pagePart.encodeChunk(1024, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        assertFalse("page part must still be incomplete after one partial chunk", pagePart.isPartComplete());

        s.response().close();
        assertThat("all page blocks must be released after close", blockFactory.breaker().getUsed(), equalTo(0L));

        expectThrows(IllegalStateException.class, () -> pagePart.encodeChunk(1024, BytesRefRecycler.NON_RECYCLING_INSTANCE));
    }

    public void testSubscribeBeforeSendResponseClosesEventLoopRace() throws IOException {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        EarlyGetNextPartChannel channel = new EarlyGetNextPartChannel();
        EsqlStreamResponseListener listener = newResponseListener(channel);

        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );
        assertThat("no response before the first page", channel.okResponses, equalTo(0));
        assertThat(channel.errorResponses, equalTo(0));
        assertTrue("publisher should be unblocked after early demand", publisher.waitForWriting().listener().isDone());
        assertNull("no part should be delivered before a page is added", channel.earlyPart.get());

        Page page = buildSimplePage(7, "carol");
        producer.addPage(page);
        assertThat("first page must send the response", channel.okResponses, equalTo(1));
        assertThat(channel.errorResponses, equalTo(0));
        ChunkedRestResponseBodyPart pagePart = channel.earlyPart.get();
        assertNotNull("a getNextPart issued inside sendResponse must receive the stashed first page", pagePart);
        encodeBodyPart(pagePart);
    }

    public void testFailedFirstSendMustNotLeaveTheProducerBlocked() {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        ThrowingOkChannel channel = new ThrowingOkChannel();
        EsqlStreamResponseListener listener = newResponseListener(channel);

        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );
        assertThat("no 200 OK before the first page", channel.okAttempts, equalTo(0));

        producer.addPage(buildSimplePage(1, "first"));
        assertThat("the 200 OK write must be attempted exactly once", channel.okAttempts, equalTo(1));
        assertThat("exactly one error response must be sent", channel.errorResponses, equalTo(1));
        assertThat(publisher.failure().getMessage(), equalTo("simulated channel failure on 200 OK write"));
        assertTrue(
            "publisher gate must be open after a failed send so the driver is not stuck",
            publisher.waitForWriting().listener().isDone()
        );
        assertThat("all blocks must be released after a failed send", blockFactory.breaker().getUsed(), equalTo(0L));

        listener.onFailure(new RuntimeException("compute failed after bad send"));
        assertThat(channel.errorResponses, equalTo(1));
    }

    /** The outcome of an empty result is decided before it is sent, but the send fails, so the response is a failure. */
    public void testMetricsForAFailedSendOfAnEmptyResult() {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        ThrowingOkChannel channel = new ThrowingOkChannel();
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            new ThreadContext(Settings.EMPTY),
            null,
            null,
            null,
            null,
            StreamOptions.NONE,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics
        );
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );

        producer.finish();
        publisher.completeWithFooter(0L, List.of(), false);

        assertThat(channel.okAttempts, equalTo(1));
        assertThat(channel.errorResponses, equalTo(1));
        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
    }

    /**
     * The send fails after the response is released, and the time the listener spends handling that failure must not count toward the
     * duration. The clock is moved forward right after the close, so a duration that ended at the later metric recording would be
     * a second longer.
     */
    public void testDurationOfAFailedSendEndsAtTheRelease() {
        AtomicLong clock = new AtomicLong();
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        ThrowingOkChannel channel = new ThrowingOkChannel(() -> clock.addAndGet(TimeUnit.SECONDS.toNanos(1)));
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            new ThreadContext(Settings.EMPTY),
            null,
            null,
            null,
            null,
            StreamOptions.NONE,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics,
            clock::get
        );
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(5));
        producer.finish();
        publisher.completeWithFooter(0L, List.of(), false);

        assertThat(channel.okAttempts, equalTo(1));
        assertThat(channel.errorResponses, equalTo(1));
        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
        assertThat(onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.RESPONSE_DURATION_HISTOGRAM).getLong(), equalTo(5L));
    }

    /** The limit is decided before the columns line is sent, but the send fails, so the response is a failure and not a limit. */
    public void testMetricsForAFailedSendWithMaxRowsZero() {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        ThrowingOkChannel channel = new ThrowingOkChannel();
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            new ThreadContext(Settings.EMPTY),
            null,
            null,
            null,
            null,
            new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT),
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics
        );
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );

        producer.addPage(buildLargePage(2, 1));

        assertThat(channel.okAttempts, equalTo(1));
        assertThat(channel.errorResponses, equalTo(1));
        assertResponseRecorded(StreamMetrics.Termination.FAILED, true, false, 0);
    }

    /** The first page's send fails: the response is a failure, not a client that went away. */
    public void testMetricsForAFailedSendOfTheFirstPage() {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        ThrowingOkChannel channel = new ThrowingOkChannel();
        EsqlStreamResponseListener listener = newResponseListener(channel);
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );

        producer.addPage(buildSimplePage(1, "first"));

        assertThat(channel.okAttempts, equalTo(1));
        assertThat(channel.errorResponses, equalTo(1));
        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
    }

    /**
     * Fails every 200 OK write. Like {@code DefaultRestChannel}, it closes the response before it throws, which runs the listener's
     * release inside {@code sendResponse}, before the listener has seen the exception.
     *
     * <p>Unlike the real {@code RestController} channel, which refuses a second response for a request, it accepts the error send
     * that follows. So {@code errorResponses} shows that the listener attempts that send, not that a client would receive it.</p>
     *
     * <p>{@code afterClose} runs between the close and the throw, which is where the listener handles the failure after the response
     * is already released.</p>
     */
    private static class ThrowingOkChannel extends AbstractRestChannel {
        private final Runnable afterClose;
        int okAttempts;
        int errorResponses;

        ThrowingOkChannel() {
            this(() -> {});
        }

        ThrowingOkChannel(Runnable afterClose) {
            super(new FakeRestRequest(), true);
            this.afterClose = afterClose;
        }

        @Override
        public void sendResponse(RestResponse response) {
            if (response.status() == RestStatus.OK) {
                okAttempts++;
                response.close();
                afterClose.run();
                throw new RuntimeException("simulated channel failure on 200 OK write");
            } else {
                errorResponses++;
            }
        }
    }

    private static class EarlyGetNextPartChannel extends AbstractRestChannel {
        final AtomicReference<ChunkedRestResponseBodyPart> earlyPart = new AtomicReference<>();
        int okResponses;
        int errorResponses;

        EarlyGetNextPartChannel() {
            super(new FakeRestRequest(), true);
        }

        @Override
        public void sendResponse(RestResponse response) {
            if (response.status() == RestStatus.OK) {
                okResponses++;
            } else {
                errorResponses++;
            }
            if (response.isChunked() && response.status() == RestStatus.OK) {
                response.chunkedContent().getNextPart(ActionListener.wrap(earlyPart::set, e -> fail("unexpected failure: " + e)));
            }
        }
    }

    /**
     * {@link FakeRestRequest.FakeHttpChannel} always reports itself open. The listener reads {@link HttpChannel#isOpen()} to tell
     * whether the client went away before an outcome was picked, so these tests need a channel that is closed after {@link #close()},
     * as a real one is.
     */
    private static class ClosableHttpChannel extends FakeRestRequest.FakeHttpChannel {
        private volatile boolean open = true;
        private final AtomicInteger closeListeners = new AtomicInteger();

        ClosableHttpChannel() {
            super(null);
        }

        @Override
        public void addCloseListener(ActionListener<Void> listener) {
            closeListeners.incrementAndGet();
            super.addCloseListener(listener);
        }

        @Override
        public boolean isOpen() {
            return open;
        }

        @Override
        public void close() {
            open = false;
            super.close();
        }
    }

    /** The same request as {@code new FakeRestRequest()}, on a channel that reports closed once it is closed. */
    private static RestRequest requestWithClosableChannel() {
        return RestRequest.requestWithoutParameters(
            XContentParserConfiguration.EMPTY,
            new FakeRestRequest.FakeHttpRequest(RestRequest.Method.GET, "", BytesArray.EMPTY, new HashMap<>()),
            new ClosableHttpChannel()
        );
    }

    private record Subscribed(
        PageStreamPublisher publisher,
        PageStreamPublisher.Producer producer,
        FakeRestChannel channel,
        EsqlStreamResponseListener listener
    ) {
        /** Null until the first page, footer or error has been delivered. */
        RestResponse response() {
            return channel.capturedResponse();
        }
    }

    private Subscribed subscribe(List<ColumnInfoImpl> columns, boolean[] nullColumns) {
        return subscribe(columns, nullColumns, ZoneOffset.UTC);
    }

    private Subscribed subscribe(List<ColumnInfoImpl> columns, boolean[] nullColumns, ZoneId zoneId) {
        return subscribe(columns, nullColumns, zoneId, StreamOptions.NONE);
    }

    private Subscribed subscribe(StreamOptions options) {
        return subscribe(simpleColumns(), null, ZoneOffset.UTC, options);
    }

    private Subscribed subscribe(StreamOptions options, BooleanSupplier isPartial) {
        return subscribe(simpleColumns(), null, ZoneOffset.UTC, options, isPartial);
    }

    private Subscribed subscribe(List<ColumnInfoImpl> columns, boolean[] nullColumns, ZoneId zoneId, StreamOptions options) {
        return subscribe(columns, nullColumns, zoneId, options, () -> false);
    }

    private Subscribed subscribe(
        List<ColumnInfoImpl> columns,
        boolean[] nullColumns,
        ZoneId zoneId,
        StreamOptions options,
        BooleanSupplier isPartial
    ) {
        return subscribe(columns, nullColumns, zoneId, options, isPartial, new ThreadContext(Settings.EMPTY));
    }

    private EsqlStreamResponseListener newResponseListener(RestChannel channel) {
        return newResponseListener(channel, new ThreadContext(Settings.EMPTY));
    }

    private EsqlStreamResponseListener newResponseListener(RestChannel channel, ThreadContext threadContext) {
        return new EsqlStreamResponseListener(
            channel,
            threadContext,
            null,
            null,
            null,
            null,
            StreamOptions.NONE,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics
        );
    }

    private Subscribed subscribe(StreamOptions options, ThreadContext threadContext) {
        return subscribe(simpleColumns(), null, ZoneOffset.UTC, options, () -> false, threadContext);
    }

    private Subscribed subscribe(
        List<ColumnInfoImpl> columns,
        boolean[] nullColumns,
        ZoneId zoneId,
        StreamOptions options,
        BooleanSupplier isPartial,
        ThreadContext threadContext
    ) {
        return subscribe(columns, nullColumns, zoneId, options, isPartial, Set::of, threadContext);
    }

    private Subscribed subscribe(
        List<ColumnInfoImpl> columns,
        boolean[] nullColumns,
        ZoneId zoneId,
        StreamOptions options,
        BooleanSupplier isPartial,
        Supplier<Set<String>> completedWarnings,
        ThreadContext threadContext
    ) {
        Supplier<StreamedQueryStats> stats = () -> new StreamedQueryStats(
            isPartial.getAsBoolean(),
            0L,
            List.copyOf(completedWarnings.get())
        );
        return subscribe(columns, nullColumns, zoneId, options, stats, threadContext, System::nanoTime);
    }

    /** Subscribes a listener that reads the given clock, so a test controls the durations the listener reports. */
    private Subscribed subscribe(LongSupplier nanoTime) {
        return subscribeWithStats(StreamOptions.NONE, nanoTime, () -> NO_STATS);
    }

    private Subscribed subscribeWithStats(StreamOptions options, LongSupplier nanoTime, Supplier<StreamedQueryStats> stats) {
        return subscribe(simpleColumns(), null, ZoneOffset.UTC, options, stats, new ThreadContext(Settings.EMPTY), nanoTime);
    }

    private Subscribed subscribe(
        List<ColumnInfoImpl> columns,
        boolean[] nullColumns,
        ZoneId zoneId,
        StreamOptions options,
        Supplier<StreamedQueryStats> stats,
        ThreadContext threadContext,
        LongSupplier nanoTime
    ) {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        FakeRestChannel channel = new FakeRestChannel(requestWithClosableChannel(), true);
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            threadContext,
            null,
            null,
            null,
            null,
            options,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics,
            nanoTime
        );
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(columns, nullColumns, zoneId, null, stats.get(), Map.of(), writerCompletion -> {}),
            stats,
            publisher
        );
        return new Subscribed(publisher, producer, channel, listener);
    }

    private ChunkedRestResponseBodyPart sendFirstPage(Subscribed s, Page page) throws IOException {
        s.producer().addPage(page);
        RestResponse response = s.response();
        assertNotNull("the first page must send the response", response);
        assertThat(response.status(), equalTo(RestStatus.OK));
        ChunkedRestResponseBodyPart columnsPart = response.chunkedContent();
        encodeBodyPart(columnsPart);
        return nextPart(columnsPart, () -> {});
    }

    private static ChunkedRestResponseBodyPart nextPart(ChunkedRestResponseBodyPart current, Runnable trigger) {
        AtomicReference<ChunkedRestResponseBodyPart> ref = new AtomicReference<>();
        current.getNextPart(ActionListener.wrap(ref::set, e -> fail("unexpected failure in getNextPart: " + e)));
        trigger.run();
        ChunkedRestResponseBodyPart next = ref.get();
        assertNotNull("body part must be delivered synchronously", next);
        return next;
    }

    private Map<String, Object> decodeLine(ChunkedRestResponseBodyPart part) throws IOException {
        return parseJson(encodeBodyPart(part).utf8ToString().strip());
    }

    /** Encodes a page part and parses every line of it as one row. */
    private static List<List<Object>> decodeRows(ChunkedRestResponseBodyPart part) throws IOException {
        String raw = encodeBodyPart(part).utf8ToString();
        assertTrue("every row must end with a newline", raw.endsWith("\n"));
        List<List<Object>> rows = new ArrayList<>();
        for (String line : raw.split("\n")) {
            rows.add(parseJsonArray(line));
        }
        return rows;
    }

    private void assertErrorLine(ChunkedRestResponseBodyPart part, int status, String type, String reason, @Nullable Integer nextOffset)
        throws IOException {
        Map<String, Object> line = decodeLine(part);
        assertThat(line.get("status"), equalTo(status));
        assertThat("a failed response is never complete", line.get("complete"), equalTo(false));
        if (nextOffset == null) {
            assertThat("the rows that were not sent are not stored, so they cannot be read", line, not(hasKey("next_offset")));
        } else {
            assertThat("next_offset must be the number of rows already written", line.get("next_offset"), equalTo(nextOffset));
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) line.get("error");
        assertThat(error.get("type"), equalTo(type));
        if (reason != null) {
            assertThat(error.get("reason"), equalTo(reason));
        } else {
            assertNotNull(error.get("reason"));
        }
    }

    public void testNoResponseBeforeFirstPage() {
        Subscribed s = subscribe(simpleColumns(), null);
        assertNull("initializing the stream alone must not send the response", s.response());
        assertTrue("init must request the first page", s.publisher().waitForWriting().listener().isDone());
    }

    public void testFailStreamBeforeFirstPageSendsHttpError() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        s.publisher().failStream(new ElasticsearchStatusException("not allowed", RestStatus.FORBIDDEN));
        RestResponse response = s.response();
        assertNotNull(response);
        assertThat(response.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(s.channel().responses().get(), equalTo(0));
        assertErrorLine(response.chunkedContent(), 403, "status_exception", null, null);
        assertTrue("the error footer must be the only part", response.chunkedContent().isLastPart());
    }

    public void testFailStreamBeforeFirstPageUsesTransportFooter() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ElasticsearchStatusException e = new ElasticsearchStatusException("too many", RestStatus.TOO_MANY_REQUESTS);
        s.publisher().failStream(e, new StreamFooter(429, 17L, false, List.of("w1"), null, null, e, null, false, 0L));
        RestResponse response = s.response();
        assertThat(response.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        Map<String, Object> line = decodeLine(response.chunkedContent());
        assertThat(line.get("status"), equalTo(429));
        assertThat(line.get("took"), equalTo(17));
        assertThat(line.get("warnings"), equalTo(List.of("w1")));
        assertThat(line, hasKey("error"));
    }

    public void testFailStreamWhileFirstPageIsStashed() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        s.producer().addPage(buildSimplePage(1, "first"));
        s.publisher().failStream(new RuntimeException("compute failed"));
        RestResponse response = s.response();
        assertThat(response.status(), equalTo(RestStatus.OK));
        ChunkedRestResponseBodyPart columnsPart = response.chunkedContent();
        assertThat(decodeLine(columnsPart), hasKey("columns"));
        ChunkedRestResponseBodyPart pagePart = nextPart(columnsPart, () -> {});
        assertThat(decodeRows(pagePart), equalTo(List.of(List.of(1, "first"))));
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> {});
        assertErrorLine(errorPart, 500, "runtime_exception", "compute failed", null);
        assertTrue(errorPart.isLastPart());
    }

    public void testChannelClosedWithStashedPageReleasesBlocks() {
        Subscribed s = subscribe(simpleColumns(), null);
        s.producer().addPage(buildSimplePage(1, "first"));
        s.response().close();
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    @SuppressWarnings("unchecked")
    public void testFooterWithClusters() throws IOException {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS);
        executionInfo.swapCluster(
            RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
            (k, v) -> new EsqlExecutionInfo.Cluster(
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                "test"
            )
        );

        Subscribed s = subscribe(simpleColumns(), null);
        s.producer().finish();
        s.publisher().completeWithFooter(new StreamFooter(200, 50L, false, List.of(), null, executionInfo, null, null, true, 0L));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);

        ChunkedRestResponseBodyPart footerPart = nextPart(columnsPart, () -> {});
        assertTrue("footer must be the last part", footerPart.isLastPart());
        Map<String, Object> footer = decodeLine(footerPart);

        assertThat(footer, hasKey("_clusters"));
        Map<String, Object> clustersMap = (Map<String, Object>) footer.get("_clusters");
        assertThat(clustersMap.get("total"), equalTo(1));
        assertThat("_clusters must appear before error (error absent here)", footer, not(hasKey("error")));
    }

    public void testFooterWithoutClusters() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        Map<String, Object> footer = drainStream(s, List.of(), 5L, List.of()).footer();
        assertThat("footer must not contain _clusters when metadata is absent", footer, not(hasKey("_clusters")));
    }

    public void testFooterWithoutReportableClusters() throws IOException {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY);
        executionInfo.swapCluster(
            RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
            (k, v) -> new EsqlExecutionInfo.Cluster(
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY,
                "test"
            )
        );

        Subscribed s = subscribe(simpleColumns(), null);
        s.producer().finish();
        s.publisher().completeWithFooter(new StreamFooter(200, 50L, false, List.of(), null, executionInfo, null, null, true, 0L));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);

        ChunkedRestResponseBodyPart footerPart = nextPart(columnsPart, () -> {});
        assertTrue("footer must be the last part", footerPart.isLastPart());
        Map<String, Object> footer = decodeLine(footerPart);

        assertThat("footer must not contain _clusters when metadata is not reportable", footer, not(hasKey("_clusters")));
    }

    public void testFailStreamBeforeFirstPageCopiesHeaders() {
        Subscribed s = subscribe(simpleColumns(), null);
        ElasticsearchSecurityException e = new ElasticsearchSecurityException("no", RestStatus.UNAUTHORIZED);
        e.addBodyHeader("WWW-Authenticate", "Basic realm=\"security\"");
        s.publisher().failStream(e);
        RestResponse response = s.response();
        assertNotNull(response);
        assertThat(response.status(), equalTo(RestStatus.UNAUTHORIZED));
        assertThat(response.getHeaders().get("WWW-Authenticate"), equalTo(List.of("Basic realm=\"security\"")));
    }

    public void testDatetimeValuesUseTheQueryTimeZone() throws IOException {
        long epochMillis = 1748649600123L; // 2025-05-31T00:00:00.123Z
        List<ColumnInfoImpl> columns = List.of(new ColumnInfoImpl("ts", DataType.DATETIME, null));
        ZoneId paris = ZoneId.of("Europe/Paris");
        Subscribed s = subscribe(columns, null, paris);

        LongBlock longBlock = blockFactory.newLongArrayVector(new long[] { epochMillis }, 1).asBlock();
        Page page = new Page(longBlock);

        List<List<Object>> rows = drainStream(s, List.of(page), 0L, List.of()).rows();
        assertThat(rows.size(), greaterThan(0));
        assertThat("datetime must be formatted with the query time zone", rows.get(0).get(0), equalTo("2025-05-31T02:00:00.123+02:00"));
    }

    public void testDateNanosValuesUseTheQueryTimeZone() throws IOException {
        long epochNanos = 1748649600123456789L; // 2025-05-31T00:00:00.123456789Z
        List<ColumnInfoImpl> columns = List.of(new ColumnInfoImpl("ts", DataType.DATE_NANOS, null));
        ZoneId paris = ZoneId.of("Europe/Paris");
        Subscribed s = subscribe(columns, null, paris);

        LongBlock longBlock = blockFactory.newLongArrayVector(new long[] { epochNanos }, 1).asBlock();
        Page page = new Page(longBlock);

        List<List<Object>> rows = drainStream(s, List.of(page), 0L, List.of()).rows();
        assertThat(rows.size(), greaterThan(0));
        assertThat(
            "date_nanos must be formatted with the query time zone",
            rows.get(0).get(0),
            equalTo("2025-05-31T02:00:00.123456789+02:00")
        );
    }

    private static List<ColumnInfoImpl> simpleColumns() {
        return List.of(new ColumnInfoImpl("id", "integer", null), new ColumnInfoImpl("name", "keyword", null));
    }

    private Page buildSimplePage(int id, String name) {
        Block idBlock = blockFactory.newIntArrayVector(new int[] { id }, 1).asBlock();
        BytesRefBlock.Builder nameBuilder = blockFactory.newBytesRefBlockBuilder(1);
        nameBuilder.appendBytesRef(new BytesRef(name));
        Block nameBlock = nameBuilder.build();
        return new Page(idBlock, nameBlock);
    }

    private Page buildLargePage(int rowCount, int valueLength) {
        int[] ids = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            ids[i] = i;
        }
        Block idBlock = blockFactory.newIntArrayVector(ids, rowCount).asBlock();
        BytesRefBlock.Builder nameBuilder = blockFactory.newBytesRefBlockBuilder(rowCount);
        byte[] value = new byte[valueLength];
        Arrays.fill(value, (byte) 'x');
        BytesRef valueRef = new BytesRef(value);
        for (int i = 0; i < rowCount; i++) {
            nameBuilder.appendBytesRef(valueRef);
        }
        return new Page(idBlock, nameBuilder.build());
    }

    private static BytesReference encodeBodyPart(ChunkedRestResponseBodyPart part) throws IOException {
        List<BytesReference> refs = new ArrayList<>();
        while (part.isPartComplete() == false) {
            refs.add(part.encodeChunk(randomIntBetween(2, 10), BytesRefRecycler.NON_RECYCLING_INSTANCE));
        }
        return CompositeBytesReference.of(refs.toArray(new BytesReference[0]));
    }

    /** What a client sees on the wire: the columns line, every row, and the last line. */
    private record Drained(Map<String, Object> columns, List<List<Object>> rows, Map<String, Object> footer) {}

    private List<Measurement> measurements(InstrumentType type, String name) {
        return meterRegistry.getRecorder().getMeasurements(type, name);
    }

    private Measurement onlyMeasurement(InstrumentType type, String name) {
        List<Measurement> measurements = measurements(type, name);
        assertThat(name, measurements, hasSize(1));
        return measurements.getFirst();
    }

    /**
     * Asserts that exactly one response was recorded, that it ended as {@code termination} with the given limits set by the request
     * and {@code rowsSent} rows sent, and that its histograms carry the same attributes.
     */
    private void assertResponseRecorded(StreamMetrics.Termination termination, boolean maxRowsSet, boolean maxBytesSet, long rowsSent) {
        Measurement count = onlyMeasurement(InstrumentType.LONG_COUNTER, StreamMetrics.REQUESTS_TOTAL);
        assertThat(count.getLong(), equalTo(1L));
        assertThat(
            count.attributes(),
            equalTo(Map.of(STORE, "none", TERMINATION, termination.toString(), MAX_ROWS_SET, maxRowsSet, MAX_BYTES_SET, maxBytesSet))
        );
        Map<String, Object> attributes = Map.of(STORE, "none", TERMINATION, termination.toString());
        Measurement duration = onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.RESPONSE_DURATION_HISTOGRAM);
        assertThat(duration.attributes(), equalTo(attributes));
        assertThat(duration.getLong(), greaterThanOrEqualTo(0L));
        Measurement rows = onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.ROWS_SENT_HISTOGRAM);
        assertThat(rows.attributes(), equalTo(attributes));
        assertThat(rows.getLong(), equalTo(rowsSent));
        Measurement bytes = onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.BYTES_SENT_HISTOGRAM);
        assertThat(bytes.attributes(), equalTo(attributes));
        assertThat(bytes.getLong(), greaterThanOrEqualTo(0L));
    }

    /**
     * The time to first row ends when the first row is encoded. The clock moves by a different amount before the columns line, the
     * first row, the remaining rows and the footer plus release, so a measurement taken at any of the other events gives a different
     * value than the one asserted.
     */
    public void testMetricsForACompletedResponse() throws IOException {
        AtomicLong clock = new AtomicLong();
        Subscribed s = subscribe(clock::get);
        s.producer().addPage(buildLargePage(3, 1));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1)); // the columns line is encoded at 1 ms
        encodeBodyPart(columnsPart);
        ChunkedRestResponseBodyPart pagePart = nextPart(columnsPart, () -> {});

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(10)); // the first row is encoded at 11 ms
        pagePart.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE); // a size hint of 1 stops after one row
        assertFalse("the chunk must have left rows for the next chunk", pagePart.isPartComplete());

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(100)); // the remaining rows are encoded at 111 ms
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(5L, List.of(), false);
        });

        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1000)); // the footer is encoded and the response released at 1111 ms
        encodeBodyPart(footerPart);
        assertThat(
            "nothing is recorded until the response is released",
            measurements(InstrumentType.LONG_COUNTER, StreamMetrics.REQUESTS_TOTAL),
            empty()
        );

        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.COMPLETED, false, false, 3);
        Measurement firstRow = onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM);
        assertThat(firstRow.attributes(), equalTo(Map.of(STORE, "none")));
        assertThat(firstRow.getLong(), equalTo(11L));
        assertThat(onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.RESPONSE_DURATION_HISTOGRAM).getLong(), equalTo(1111L));
        assertThat(onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.BYTES_SENT_HISTOGRAM).getLong(), greaterThan(0L));
    }

    public void testMetricsForAnEmptyResult() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        drainStream(s, List.of(), 5L, List.of());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.COMPLETED, false, false, 0);
        assertThat(
            "a response that sent no rows has no time to first row",
            measurements(InstrumentType.LONG_HISTOGRAM, StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM),
            empty()
        );
    }

    public void testMetricsForAResponseThatEndsAtMaxRows() throws IOException {
        sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT), 5);

        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, false, 2);
        assertThat(measurements(InstrumentType.LONG_HISTOGRAM, StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM), hasSize(1));
    }

    public void testMetricsForAResponseThatEndsAtMaxBytes() throws IOException {
        long maxBytes = columnsLineBytes() + 2 * ROW_LINE_BYTES;
        // columnsLineBytes() sends and releases a response of its own, which is recorded as well
        meterRegistry.getRecorder().resetCalls();

        sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, StreamOptions.NO_LIMIT, maxBytes), 5);

        assertResponseRecorded(StreamMetrics.Termination.LIMIT_BYTES, false, true, 2);
        assertThat(
            onlyMeasurement(InstrumentType.LONG_HISTOGRAM, StreamMetrics.BYTES_SENT_HISTOGRAM).getLong(),
            greaterThanOrEqualTo(maxBytes)
        );
    }

    /**
     * The cancellation a closed connection requests is asynchronous, so a page can reach the listener after the connection closed
     * and before the query is cancelled. The client went away before the limit was picked, so this is not a limit outcome.
     */
    public void testMetricsForADisconnectBeforeAMaxRowsLimitOfZero() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        s.channel().request().getHttpChannel().close();
        s.producer().addPage(buildLargePage(2, 1));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);
        assertTrue(nextPart(columnsPart, () -> {}).isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.CLIENT_CLOSED, true, false, 0);
    }

    /** A connection that closes after the limit was picked does not change the outcome. */
    public void testMetricsForADisconnectAfterAMaxRowsLimitOfZero() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        s.producer().addPage(buildLargePage(2, 1));
        s.channel().request().getHttpChannel().close();
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);
        assertTrue(nextPart(columnsPart, () -> {}).isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, false, 0);
    }

    /** A result that completes after the connection closed, and before the query is cancelled, was not completed for its client. */
    public void testMetricsForADisconnectBeforeTheResultCompletes() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        s.channel().request().getHttpChannel().close();
        s.producer().finish();
        s.publisher().completeWithFooter(0L, List.of(), false);
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);
        assertTrue(nextPart(columnsPart, () -> {}).isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.CLIENT_CLOSED, false, false, 0);
    }

    public void testMetricsForAMaxRowsLimitOfZero() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        s.producer().addPage(buildLargePage(2, 1));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        encodeBodyPart(columnsPart);
        assertTrue(nextPart(columnsPart, () -> {}).isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, false, 0);
        assertThat(
            "no row was written, so there is no time to first row",
            measurements(InstrumentType.LONG_HISTOGRAM, StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM),
            empty()
        );
    }

    /** When both limits are set, the one that ends the response is the one that is recorded, and a row limit wins a tie. */
    public void testMetricsRecordTheLimitThatEndedTheResponse() throws IOException {
        long bytesFor2Rows = columnsLineBytes() + 2 * ROW_LINE_BYTES;
        meterRegistry.getRecorder().resetCalls();

        sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 1, ByteSizeValue.ofGb(1).getBytes()), 5);
        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, true, 1);
        meterRegistry.getRecorder().resetCalls();

        sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 4, bytesFor2Rows), 5);
        assertResponseRecorded(StreamMetrics.Termination.LIMIT_BYTES, true, true, 2);
        meterRegistry.getRecorder().resetCalls();

        // Both limits are filled by the same row, so the row limit is the one recorded.
        sendOnePageEndingAtLimit(new StreamOptions(StreamOptions.Store.NONE, 2, bytesFor2Rows), 5);
        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, true, 2);
    }

    /** The query is cancelled once the response ends at a limit; that failure must not replace the limit as the way it ended. */
    public void testMetricsKeepTheLimitWhenTheQueryIsCancelledAfterIt() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 2, StreamOptions.NO_LIMIT));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(2));
        s.publisher().failStream(new TaskCancelledException("the streaming response ended before the query finished"));
        assertTrue(nextPart(pagePart, () -> {}).isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.LIMIT_ROWS, true, false, 2);
    }

    /** A store failure turns the last line of a response that hit a limit into an error, so it is recorded as a failure. */
    public void testMetricsForAStoreFailureThatEndsAtALimit() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT));
        s.listener().onStoreFailure(new IllegalStateException("store failed"));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(3));
        assertThat(decodeLine(nextPart(pagePart, () -> {})), hasKey("error"));
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, true, false, 3);
    }

    /** Same as above when the response ends before any row is sent, which takes the other branch of the response. */
    public void testMetricsForAStoreFailureWithMaxRowsZero() throws IOException {
        Subscribed s = subscribe(new StreamOptions(StreamOptions.Store.NONE, 0, StreamOptions.NO_LIMIT));
        s.listener().onStoreFailure(new IllegalStateException("store failed"));
        RestResponse response = s.response();
        ChunkedRestResponseBodyPart columnsPart = response.chunkedContent();
        encodeBodyPart(columnsPart);
        assertTrue(nextPart(columnsPart, () -> {}).isLastPart());
        response.close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, true, false, 0);
    }

    public void testMetricsForAFailureAfterRowsWereSent() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 1));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new RuntimeException("compute failed")));
        assertTrue(errorPart.isLastPart());
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 3);
    }

    public void testMetricsForAFailureBeforeTheFirstRow() {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        newResponseListener(channel).onFailure(new RuntimeException("exception"));
        channel.capturedResponse().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
        assertThat(measurements(InstrumentType.LONG_HISTOGRAM, StreamMetrics.TIME_TO_FIRST_ROW_HISTOGRAM), empty());
    }

    /** A cancelled query is a client that went away, whether it was cancelled before the response started or after. */
    public void testMetricsForACancelledQuery() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        newResponseListener(channel).onFailure(new TaskCancelledException("cancelled"));
        channel.capturedResponse().close();
        assertResponseRecorded(StreamMetrics.Termination.CLIENT_CLOSED, false, false, 0);
        meterRegistry.getRecorder().resetCalls();

        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 1));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new TaskCancelledException("cancelled")));
        assertTrue(errorPart.isLastPart());
        s.response().close();
        assertResponseRecorded(StreamMetrics.Termination.CLIENT_CLOSED, false, false, 3);
    }

    /** A response that is released before any outcome was decided, such as when the connection closes, was cut off by the client. */
    public void testMetricsForAResponseReleasedBeforeItsOutcome() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 1));
        encodeBodyPart(pagePart);
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.CLIENT_CLOSED, false, false, 3);
    }

    /**
     * A server-side failure while encoding the columns line is a failed response, not a client that went away. The recycler
     * stub is needed because the real recyclers never fail.
     */
    public void testMetricsForAColumnsEncodingFailure() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        s.producer().addPage(buildLargePage(3, 100));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();

        expectThrows(IllegalStateException.class, () -> columnsPart.encodeChunk(1024, new FailingRecycler()));
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
        assertThat("all page blocks must be released after close", blockFactory.breaker().getUsed(), equalTo(0L));
    }

    /** A server-side failure while encoding a row is a failed response, not a client that went away. */
    public void testMetricsForARowEncodingFailure() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 100));

        expectThrows(IllegalStateException.class, () -> pagePart.encodeChunk(1024, new FailingRecycler()));
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 0);
        assertThat("all page blocks must be released after close", blockFactory.breaker().getUsed(), equalTo(0L));
    }

    public void testRowEncodingFailureFailsAStoredStream() throws IOException {
        Subscribed s = subscribeWithWriter();
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 100));

        expectThrows(
            IllegalStateException.class,
            equalTo("simulated failure while encoding a chunk"),
            () -> pagePart.encodeChunk(1024, new FailingRecycler())
        );
        s.response().close();

        assertTrue(s.publisher().isClosed());
        assertThat(s.publisher().failure().getMessage(), equalTo("simulated failure while encoding a chunk"));
    }

    public void testDisconnectBeforeTheStreamIdIsSentCancelsAStoredStream() {
        Subscribed s = subscribeWithWriter();
        s.producer().addPage(buildLargePage(3, 1));

        s.response().close();

        assertTrue(s.publisher().isClosed());
    }

    public void testDisconnectBeforeTheFirstPageCancelsAStoredStream() {
        Subscribed s = subscribeWithWriter();

        s.channel().request().getHttpChannel().close();

        assertTrue(s.publisher().isClosed());
        assertThat(s.publisher().failure(), instanceOf(TaskCancelledException.class));
        assertNotNull("the failure must still send a response", s.response());
        s.response().close();
    }

    public void testDisconnectAfterTheStreamIdIsSentKeepsAStoreAllStreamRunning() throws IOException {
        Subscribed s = subscribeWithWriter(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT);
        sendFirstPage(s, buildLargePage(3, 1));

        s.response().close();

        assertFalse(s.publisher().isClosed());
    }

    public void testDisconnectBeforeTheResponseEndsCancelsAnOverflowStream() throws IOException {
        Subscribed s = subscribeWithWriter(StreamOptions.Store.OVERFLOW, StreamOptions.NO_LIMIT);
        decodeRows(sendFirstPage(s, buildLargePage(3, 1)));

        s.response().close();

        assertTrue(s.publisher().isClosed());
    }

    public void testDisconnectAfterALimitKeepsAnOverflowStreamRunning() throws IOException {
        Subscribed s = subscribeWithWriter(StreamOptions.Store.OVERFLOW, 3);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart), hasSize(3));
        Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> {}));
        assertThat(footer.get("complete"), equalTo(false));
        assertThat(footer.get("next_offset"), equalTo(3));

        s.response().close();

        assertFalse(s.publisher().isClosed());
    }

    public void testDisconnectAfterAStoreFailureCancelsAStoredStream() throws IOException {
        Subscribed s = subscribeWithWriter();
        sendFirstPage(s, buildLargePage(3, 1));
        s.listener().onStoreFailure(new IllegalStateException("store failed"));
        assertFalse(s.publisher().isClosed());

        s.response().close();

        assertTrue(s.publisher().isClosed());
    }

    public void testStoreFailureAfterADisconnectCancelsAStoreAllStream() throws IOException {
        Subscribed s = subscribeWithWriter(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT);
        sendFirstPage(s, buildLargePage(3, 1));
        s.response().close();
        assertFalse(s.publisher().isClosed());

        s.listener().onStoreFailure(new IllegalStateException("store failed"));

        assertTrue(s.publisher().isClosed());
    }

    public void testReleasedStoredStreamsLeaveNoCloseCallbacksOnAReusedChannel() throws IOException {
        RestRequest request = requestWithClosableChannel();
        ClosableHttpChannel httpChannel = (ClosableHttpChannel) request.getHttpChannel();
        int streams = between(2, 10);
        List<Subscribed> released = new ArrayList<>();
        for (int i = 0; i < streams; i++) {
            Subscribed s = subscribeWithWriter(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, request);
            sendFirstPage(s, buildLargePage(3, 1));
            s.response().close();
            released.add(s);
        }
        Subscribed active = subscribeWithWriter(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, request);
        assertThat(HttpChannelCloseCallbacks.callbackCount(httpChannel), equalTo(1));
        assertThat(httpChannel.closeListeners.get(), equalTo(1));

        httpChannel.close();

        assertFalse(HttpChannelCloseCallbacks.isTracked(httpChannel));
        assertTrue(active.publisher().isClosed());
        assertThat(active.publisher().failure(), instanceOf(TaskCancelledException.class));
        active.response().close();
        for (Subscribed s : released) {
            assertFalse(s.publisher().isClosed());
        }
    }

    private Subscribed subscribeWithWriter() {
        return subscribeWithWriter(randomFrom(StreamOptions.Store.ALL, StreamOptions.Store.OVERFLOW), StreamOptions.NO_LIMIT);
    }

    private Subscribed subscribeWithWriter(StreamOptions.Store store, long maxRows) {
        return subscribeWithWriter(store, maxRows, requestWithClosableChannel());
    }

    private Subscribed subscribeWithWriter(StreamOptions.Store store, long maxRows, RestRequest request) {
        if (threadPool == null) {
            threadPool = new TestThreadPool(getTestName());
        }
        StreamOptions options = new StreamOptions(store, maxRows, StreamOptions.NO_LIMIT);
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        FakeRestChannel channel = new FakeRestChannel(request, true);
        NoOpNodeClient client = new NoOpNodeClient(threadPool) {
            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {}
        };
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            threadPool.getThreadContext(),
            client,
            ProjectId.DEFAULT,
            new EscfBulkService(
                new IndexingPressure(Settings.EMPTY),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            ),
            new NoopCircuitBreaker("test"),
            options,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            streamMetrics
        );
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, storedStreamId, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );
        return new Subscribed(publisher, producer, channel, listener);
    }

    /**
     * A success footer that fails to encode is a failed response even though the stream completed: the outcome decided when the
     * footer was published must not stand, because the client never got a valid last line.
     */
    public void testMetricsForAFooterEncodingFailureAfterCompletion() throws IOException {
        Subscribed s = subscribe(simpleColumns(), null);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(3, 1));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(0L, List.of(), false);
        });
        assertTrue(footerPart.isLastPart());

        expectThrows(IllegalStateException.class, () -> footerPart.encodeChunk(1024, new FailingRecycler()));
        s.response().close();

        assertResponseRecorded(StreamMetrics.Termination.FAILED, false, false, 3);
        assertThat("all page blocks must be released after close", blockFactory.breaker().getUsed(), equalTo(0L));
    }

    /**
     * Test stub: a recycler with tiny pages that hands out its first page, which a {@code RecyclerBytesStreamOutput} takes when it
     * is created, and throws on the next. Any line wider than a page therefore fails while it is being encoded. The real
     * recyclers never fail, so there is no other way to make encoding throw.
     */
    private static final class FailingRecycler implements Recycler<BytesRef> {
        private static final int PAGE_SIZE = 32;
        private int obtained = 0;

        @Override
        public Recycler.V<BytesRef> obtain() {
            if (obtained++ > 0) {
                throw new IllegalStateException("simulated failure while encoding a chunk");
            }
            BytesRef page = new BytesRef(new byte[PAGE_SIZE]);
            return new Recycler.V<>() {
                @Override
                public BytesRef v() {
                    return page;
                }

                @Override
                public boolean isRecycled() {
                    return false;
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public int pageSize() {
            return PAGE_SIZE;
        }
    }

    private Drained drainStream(Subscribed s, List<Page> pages, long tookMillis, List<String> warnings) throws IOException {
        return drainStream(s, pages, tookMillis, warnings, false);
    }

    private Drained drainStream(Subscribed s, List<Page> pages, long tookMillis, List<String> warnings, boolean isPartial)
        throws IOException {
        return drainStream(s, pages, new StreamFooter(200, tookMillis, isPartial, warnings, null, null, null, null, true, 0L));
    }

    private Drained drainStream(Subscribed s, List<Page> pages, StreamFooter footer) throws IOException {
        Runnable finish = () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(footer);
        };
        if (pages.isEmpty()) {
            finish.run();
        } else {
            s.producer().addPage(pages.get(0));
        }
        RestResponse restResponse = s.response();
        assertNotNull("the response must be sent once the first page or the footer arrives", restResponse);
        assertTrue("expected a chunked response", restResponse.isChunked());
        ChunkedRestResponseBodyPart currentPart = restResponse.chunkedContent();

        Map<String, Object> columns = decodeLine(currentPart);
        assertFalse("columns part must not be the last part", currentPart.isLastPart());

        List<List<Object>> rows = new ArrayList<>();
        if (pages.isEmpty() == false) {
            currentPart = nextPart(currentPart, () -> {});
            rows.addAll(decodeRows(currentPart));
            assertFalse("page body part must not be the last part yet", currentPart.isLastPart());
            for (Page page : pages.subList(1, pages.size())) {
                currentPart = nextPart(currentPart, () -> s.producer().addPage(page));
                rows.addAll(decodeRows(currentPart));
                assertFalse("page body part must not be the last part yet", currentPart.isLastPart());
            }
        }

        ChunkedRestResponseBodyPart footerPart = nextPart(currentPart, pages.isEmpty() ? () -> {} : finish);
        assertTrue("footer must be the last part", footerPart.isLastPart());
        return new Drained(columns, rows, decodeLine(footerPart));
    }

    @SuppressWarnings("unchecked")
    public void testOnErrorBeforeStartUsesTheGivenFooter() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);

        RuntimeException cause = new RuntimeException("injected");
        StreamFooter footer = new StreamFooter(500, 12345L, false, List.of("warning from sub-plan"), null, null, cause, null, false, 0L);
        listener.onError(footer, new ElasticsearchStatusException("other", RestStatus.BAD_REQUEST));
        assertNull("the response must wait for the failure of the action", channel.capturedResponse());
        listener.onFailure(new ElasticsearchStatusException("other", RestStatus.BAD_REQUEST));

        RestResponse restResponse = channel.capturedResponse();
        assertThat(restResponse.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        Map<String, Object> line = decodeLine(restResponse.chunkedContent());
        assertThat(
            "error must come from the supplied footer",
            ((Map<String, Object>) line.get("error")).get("reason"),
            equalTo("injected")
        );
        assertThat("took must come from the supplied footer", line.get("took"), equalTo(12345));
        @SuppressWarnings("unchecked")
        List<String> warnings = (List<String>) line.get("warnings");
        assertThat("warnings must come from the supplied footer", warnings, equalTo(List.of("warning from sub-plan")));
        assertFalse("failure footer must not carry stats keys", line.containsKey("documents_found"));
    }

    @SuppressWarnings("unchecked")
    public void testFallbackPreHeaderFooterHasTookAndWarnings() throws IOException {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("limit added"));

        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel, threadContext);
        listener.onFailure(new RuntimeException("boom"));

        RestResponse restResponse = channel.capturedResponse();
        Map<String, Object> line = decodeLine(restResponse.chunkedContent());
        int took = (int) line.get("took");
        assertTrue("fallback took must be non-negative", took >= 0);
        @SuppressWarnings("unchecked")
        List<String> warnings = (List<String>) line.get("warnings");
        assertThat("thread-context warning must appear in fallback footer", warnings, equalTo(List.of("limit added")));
        assertFalse("fallback footer must not carry stats keys", line.containsKey("documents_found"));
    }

    private static FakeRestRequest requestWithParams(Map<String, String> params) {
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withParams(new HashMap<>(params)).build();
    }

    @SuppressWarnings("unchecked")
    public void testErrorTraceAddsStackTrace() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(requestWithParams(Map.of("error_trace", "true")), true);
        newResponseListener(channel).onFailure(new ElasticsearchStatusException("bad", RestStatus.BAD_REQUEST));
        Map<String, Object> error = (Map<String, Object>) decodeLine(channel.capturedResponse().chunkedContent()).get("error");
        assertThat(error, hasKey("stack_trace"));
    }

    @SuppressWarnings("unchecked")
    public void testErrorTraceSuppressedFor401AndHeadersCopied() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(requestWithParams(Map.of("error_trace", "true")), true);
        ElasticsearchSecurityException e = new ElasticsearchSecurityException("no", RestStatus.UNAUTHORIZED);
        e.addBodyHeader("WWW-Authenticate", "Basic realm=\"security\"");
        newResponseListener(channel).onFailure(e);

        RestResponse response = channel.capturedResponse();
        assertThat(response.status(), equalTo(RestStatus.UNAUTHORIZED));
        assertThat(response.getHeaders().get("WWW-Authenticate"), equalTo(List.of("Basic realm=\"security\"")));
        Map<String, Object> error = (Map<String, Object>) decodeLine(response.chunkedContent()).get("error");
        assertThat(error, not(hasKey("stack_trace")));
    }

    @SuppressWarnings("unchecked")
    public void testNonDetailedErrorsRenderTypeAndReasonOnly() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), false);
        newResponseListener(channel).onFailure(new ElasticsearchException("wrapper", new ElasticsearchException("root")));
        Map<String, Object> error = (Map<String, Object>) decodeLine(channel.capturedResponse().chunkedContent()).get("error");
        assertThat(error.keySet(), equalTo(Set.of("type", "reason")));
    }

    @SuppressWarnings("unchecked")
    public void testErrorObjectHasRootCauseAndCausedBy() throws IOException {
        ElasticsearchException root = new ElasticsearchException("root cause message");
        ElasticsearchException wrapper = new ElasticsearchException("wrapper message", root);

        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);
        listener.onFailure(wrapper);

        RestResponse restResponse = channel.capturedResponse();
        Map<String, Object> line = decodeLine(restResponse.chunkedContent());
        Map<String, Object> error = (Map<String, Object>) line.get("error");
        assertNotNull("error must be present", error);
        assertThat("type must match the exception name", error.get("type"), equalTo(ElasticsearchException.getExceptionName(wrapper)));
        assertNotNull("root_cause must be present", error.get("root_cause"));
        assertNotNull("caused_by must be present", error.get("caused_by"));
    }

    private static List<Object> parseJsonArray(String json) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            return parser.list();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseJson(String json) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            return parser.map();
        }
    }

    public void testStoredStreamHeaderCarriesTheStreamId() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 0);
        Drained drained = drainStream(s, List.of(buildSimplePage(1, "a")), 5L, List.of());
        assertThat(drained.columns().get("stream_id"), equalTo(storedStreamId.encoded()));
        assertThat(drained.columns(), hasKey("columns"));
    }

    public void testRunningQueryThatIsNotStoredHasNoStreamId() throws IOException {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = newResponseListener(channel);
        // the task of a query always holds a stream id, whether the result is stored or not
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, storedStreamId, NO_STATS, Map.of(), writerCompletion -> {}),
            () -> NO_STATS,
            publisher
        );
        Subscribed s = new Subscribed(publisher, producer, channel, listener);
        Drained drained = drainStream(s, List.of(buildSimplePage(1, "a")), 5L, List.of());
        assertFalse("only a stored stream has an id to show", drained.columns().containsKey("stream_id"));
    }

    public void testStoredStreamNextOffsetCountsFromTheFirstRow() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 100);
        Drained drained = drainStream(s, List.of(buildSimplePage(1, "a"), buildSimplePage(2, "b")), incompleteStoredFooter());
        assertThat(drained.rows().size(), equalTo(2));
        assertThat("the offset is the position in the whole result", drained.footer().get("next_offset"), equalTo(102));
    }

    public void testStoredStreamWithoutRowsReportsTheFirstRowAsNextOffset() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 7);
        s.producer().finish();
        s.publisher().completeWithFooter(new StreamFooter(200, 5L, false, List.of(), null, null, null, null, false, 0L));
        ChunkedRestResponseBodyPart columnsPart = s.response().chunkedContent();
        decodeLine(columnsPart);
        Map<String, Object> footer = decodeLine(nextPart(columnsPart, () -> {}));
        assertThat(footer.get("next_offset"), equalTo(7));
        assertThat("the stream says it is not complete", footer.get("complete"), equalTo(false));
    }

    public void testCompleteStoredStreamReadToTheLastRowHasNoNextOffset() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 4);
        Drained drained = drainStream(s, List.of(buildSimplePage(5, "e")), 5L, List.of());
        assertThat(drained.rows(), equalTo(List.of(List.of(5, "e"))));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat("no row is left to read", drained.footer(), not(hasKey("next_offset")));
    }

    public void testCompleteStoredStreamReadPastTheLastRowHasNoNextOffset() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 5);
        Drained drained = drainStream(s, List.of(), 5L, List.of());
        assertThat(drained.rows(), equalTo(List.of()));
        assertThat(drained.footer().get("complete"), equalTo(true));
        assertThat("no row is left to read", drained.footer(), not(hasKey("next_offset")));
    }

    public void testFailureBeforeAStoredStreamStartsHasNoNextOffset() throws IOException {
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(
            channel,
            new ThreadContext(Settings.EMPTY),
            StreamOptions.NONE,
            500
        );
        listener.onFailure(new ElasticsearchStatusException("not found", RestStatus.NOT_FOUND));
        RestResponse response = channel.capturedResponse();
        assertThat(response.status(), equalTo(RestStatus.NOT_FOUND));
        assertErrorLine(response.chunkedContent(), 404, "status_exception", "not found", null);
    }

    public void testStoredStreamFailureAfterRowsCountsFromTheFirstRow() throws IOException {
        Subscribed s = subscribeStored(StreamOptions.NONE, 40);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "first"));
        encodeBodyPart(pagePart);
        ChunkedRestResponseBodyPart errorPart = nextPart(pagePart, () -> s.publisher().failStream(new RuntimeException("read failed")));
        assertErrorLine(errorPart, 500, "runtime_exception", "read failed", 41);
        assertTrue("error part should be the last part", errorPart.isLastPart());
    }

    public void testStoredStreamCompleteComesFromTheFooter() throws IOException {
        boolean complete = randomBoolean();
        Subscribed s = subscribeStored(StreamOptions.NONE, 0);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildSimplePage(1, "a"));
        decodeRows(pagePart);
        ChunkedRestResponseBodyPart footerPart = nextPart(pagePart, () -> {
            s.producer().finish();
            s.publisher().completeWithFooter(new StreamFooter(200, 5L, false, List.of(), null, null, null, null, complete, 0L));
        });
        assertThat(decodeLine(footerPart).get("complete"), equalTo(complete));
        s.response().close();
    }

    public void testMaxRowsInsideAPageOfAStoredStreamCountsFromTheFirstRow() throws IOException {
        Subscribed s = subscribeStored(new StreamOptions(StreamOptions.Store.NONE, 3, StreamOptions.NO_LIMIT), 10);
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(5, 1));
        assertThat(decodeRows(pagePart).size(), equalTo(3));
        Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> {}));
        assertThat("the limit counts the rows of this response, not the offset", footer.get("next_offset"), equalTo(13));
        assertThat(footer.get("complete"), equalTo(false));
        s.response().close();
        assertTrue("ending at a limit stops the producer", s.publisher().isClosed());
    }

    public void testLimitFooterOfAStoredStreamHasTheStoredValues() throws IOException {
        // The first line and exactly two row lines fill the limit, so a third row is not written.
        StreamOptions options = new StreamOptions(
            StreamOptions.Store.NONE,
            StreamOptions.NO_LIMIT,
            storedColumnsLineBytes() + 2 * ROW_LINE_BYTES
        );
        Subscribed s = subscribeStored(options, 10, new StreamedQueryStats(true, 1234L, List.of("w3", "w1", "w2")));
        ChunkedRestResponseBodyPart pagePart = sendFirstPage(s, buildLargePage(20, 1));
        assertThat(decodeRows(pagePart), equalTo(List.of(List.of(0, "x"), List.of(1, "x"))));
        Map<String, Object> footer = decodeLine(nextPart(pagePart, () -> {}));
        assertThat(footer.get("status"), equalTo(200));
        assertThat("the time the query took, as stored", footer.get("took"), equalTo(1234));
        assertThat(footer.get("is_partial"), equalTo(true));
        assertThat("the stored warnings, in their order", footer.get("warnings"), equalTo(List.of("w3", "w1", "w2")));
        assertThat("the response ended at a limit", footer.get("complete"), equalTo(false));
        assertThat(footer.get("next_offset"), equalTo(12));
        s.response().close();
    }

    private static StreamFooter incompleteStoredFooter() {
        return new StreamFooter(200, 5L, false, List.of(), null, null, null, null, false, 0L);
    }

    /** A listener that reads a stored stream from {@code firstRow}: it has no writer, and the stream brings its own id. */
    private Subscribed subscribeStored(StreamOptions options, long firstRow) {
        return subscribeStored(options, firstRow, NO_STATS);
    }

    private Subscribed subscribeStored(StreamOptions options, long firstRow, StreamedQueryStats stats) {
        PageStreamPublisher publisher = new PageStreamPublisher();
        PageStreamPublisher.Producer producer = publisher.registerProducer();
        FakeRestChannel channel = new FakeRestChannel(new FakeRestRequest(), true);
        EsqlStreamResponseListener listener = new EsqlStreamResponseListener(channel, new ThreadContext(Settings.EMPTY), options, firstRow);
        new StreamListenerSubscriber(listener).start(
            new StreamHeader(simpleColumns(), null, ZoneOffset.UTC, storedStreamId, stats, Map.of(), writerCompletion -> {}),
            () -> stats,
            publisher
        );
        return new Subscribed(publisher, producer, channel, listener);
    }
}
