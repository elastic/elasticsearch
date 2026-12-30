/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.into.IntoOptions.Collisions;
import org.hamcrest.Matcher;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.into.IntoPageWriter.Factory.Indexing.INDEX;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.DEST;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.IN_FLIGHT;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.CONFLICT;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.CREATED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.FAILED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.FORBIDDEN;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.MAPPER_REJECTED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED_WITHOUT_MESSAGE;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED_WITH_LONG_MESSAGE;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REJECTED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REMOTE_MAPPER_REJECTED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.PAGE_BYTES;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.bulks;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.mockBigArrays;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.noFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class IntoPageWriterTests extends ComputeTestCase {
    private static final List<Attribute> COLUMNS = List.of(
        new ReferenceAttribute(Source.EMPTY, "host", DataType.KEYWORD),
        new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME)
    );

    private ManualTimerThreadPool threadPool;
    private IntoTestUtils.CapturingClient client;
    private BlockFactory factory;
    private DriverContext driverContext;
    private IntoPageWriter.Factory sink;
    private IntoPageWriter writer;

    @Before
    public void setUpWriter() {
        threadPool = new ManualTimerThreadPool(getTestName());
        client = new IntoTestUtils.CapturingClient(threadPool);
        factory = blockFactory();
        driverContext = new DriverContext(mockBigArrays(), factory, null);
        sink = newSink(factory.breaker());
        writer = sink.create(driverContext);
    }

    /** Holds what is scheduled until the test runs it, so that no test waits for a timer. */
    private static final class ManualTimerThreadPool extends TestThreadPool {
        private final List<Timer> timers = new ArrayList<>();

        ManualTimerThreadPool(String name) {
            super(name);
        }

        @Override
        public synchronized Scheduler.ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
            Timer timer = new Timer(command);
            timers.add(timer);
            return timer;
        }

        /** Runs the timers that were not cancelled, in the order they were scheduled. */
        synchronized void runTimers() {
            List<Timer> due = List.copyOf(timers);
            timers.clear();
            for (Timer timer : due) {
                if (timer.cancelled == false) {
                    timer.command.run();
                }
            }
        }

        synchronized boolean hasTimers() {
            return timers.stream().anyMatch(timer -> timer.cancelled == false);
        }

        private static final class Timer implements Scheduler.ScheduledCancellable {
            private final Runnable command;
            private boolean cancelled;

            Timer(Runnable command) {
                this.command = command;
            }

            @Override
            public boolean cancel() {
                boolean wasCancelled = cancelled;
                cancelled = true;
                return wasCancelled == false;
            }

            @Override
            public boolean isCancelled() {
                return cancelled;
            }

            @Override
            public long getDelay(TimeUnit unit) {
                return 0;
            }

            @Override
            public int compareTo(Delayed other) {
                return 0;
            }
        }
    }

    @After
    public void stopThreadPool() {
        if (client != null) {
            while (client.listeners.isEmpty() == false) {
                client.fail(new IllegalStateException("test cleanup"));
            }
        }
        if (threadPool != null) {
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        }
    }

    private static List<Map<String, Object>> sources(BulkRequest bulk) throws IOException {
        List<Map<String, Object>> sources = new ArrayList<>();
        for (DocWriteRequest<?> request : bulk.requests()) {
            IndexRequest index = (IndexRequest) request;
            index.indexSource().ensureInlineSource();
            sources.add(XContentHelper.convertToMap(index.indexSource().bytes(), false, XContentType.JSON).v2());
        }
        return sources;
    }

    public void testPageToSourceConversion() throws IOException {
        try (BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(2); LongBlock.Builder ts = factory.newLongBlockBuilder(2)) {
            host.beginPositionEntry().appendBytesRef(new BytesRef("h1")).appendBytesRef(new BytesRef("h2")).endPositionEntry();
            ts.appendLong(1_750_000_000_000L);
            host.appendNull();
            ts.appendLong(0L);
            writer.consume(new Page(host.build(), ts.build()));
        }

        assertThat(client.bulks, hasSize(1));
        List<DocWriteRequest<?>> requests = client.bulks.getFirst().requests();
        assertThat(requests.stream().map(DocWriteRequest::opType).toList(), everyItem(equalTo(DocWriteRequest.OpType.CREATE)));
        assertThat(requests.stream().map(DocWriteRequest::index).toList(), everyItem(equalTo(DEST)));
        assertThat(
            sources(client.bulks.getFirst()),
            equalTo(
                List.of(Map.of("host", List.of("h1", "h2"), "ts", "2025-06-15T15:06:40.000Z"), Map.of("ts", "1970-01-01T00:00:00.000Z"))
            )
        );
    }

    public void testEscfBatchProperties() throws IOException {
        var escfSink = newSink(factory.breaker());
        IntoPageWriter escfWriter = escfSink.create(new DriverContext(mockBigArrays(), factory, null));
        try (BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(2); LongBlock.Builder ts = factory.newLongBlockBuilder(2)) {
            host.beginPositionEntry().appendBytesRef(new BytesRef("h1")).appendBytesRef(new BytesRef("h2")).endPositionEntry();
            ts.appendLong(1_750_000_000_000L);
            host.appendNull();
            ts.appendLong(0L);
            escfWriter.consume(new Page(host.build(), ts.build()));
        }

        assertThat(client.bulks, hasSize(1));
        BulkRequest bulk = client.bulks.getFirst();
        assertTrue(bulk.hasPreBuiltBatches());
        assertFalse(bulk.createMissingTargets());
        assertThat(bulk.requests().stream().map(r -> ((IndexRequest) r).indexSource().rowIndex()).toList(), equalTo(List.of(0, 1)));
        assertThat(
            sources(bulk),
            equalTo(
                List.of(Map.of("host", List.of("h1", "h2"), "ts", "2025-06-15T15:06:40.000Z"), Map.of("ts", "1970-01-01T00:00:00.000Z"))
            )
        );
        client.answer(CREATED, CREATED);
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEscfBatchBytesIncludeRecyclerOverhead() {
        BlockFactory limited = blockFactory();
        DriverContext escfContext = new DriverContext(mockBigArrays(), limited, null);
        var escfSink = newSink(limited.breaker());
        IntoPageWriter escfWriter = escfSink.create(escfContext);
        escfWriter.consume(page("h1"));
        long charged = escfContext.breaker().getUsed();
        long twoPageMin = 2L * escfContext.bigArrays().bytesRefRecycler().pageSize();
        assertThat(charged, greaterThanOrEqualTo(twoPageMin));
        client.answer(CREATED);
        assertThat(escfContext.breaker().getUsed(), equalTo(0L));
    }

    public void testBreakerTripReleasesTheCharge() {
        // One row charges more than a page. The trip must release that charge and send nothing.
        long pageSize = driverContext.bigArrays().bytesRefRecycler().pageSize();
        BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(pageSize + 100));
        var escfSink = newSink(limited.breaker());
        IntoPageWriter escfWriter = escfSink.create(new DriverContext(mockBigArrays(), limited, null));
        expectThrows(CircuitBreakingException.class, () -> escfWriter.consume(page("h1")));
        assertThat(limited.breaker().getUsed(), equalTo(0L));
        assertThat(client.bulks, empty());
    }

    public void testBackpressureAtInFlightByteLimit() {
        int pages = IN_FLIGHT + 1;
        for (int i = 0; i < pages; i++) {
            assertThat(writer.isBlocked(), equalTo(Operator.NOT_BLOCKED));
            writer.consume(widePage());
        }
        assertThat(driverContext.breaker().getUsed(), greaterThan(0L));
        IsBlockedResult blocked = writer.isBlocked();
        assertFalse(blocked.listener().isDone());

        client.answer(CREATED);
        assertTrue(blocked.listener().isDone());
        assertThat(writer.isBlocked(), equalTo(Operator.NOT_BLOCKED));

        while (client.bulks.isEmpty() == false) {
            client.answer(CREATED);
        }
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testSourceBytesChargedUntilBulkSettles() {
        writer.consume(page("h1", "h2"));
        long charged = driverContext.breaker().getUsed();
        assertThat(charged, greaterThan(0L));

        client.answer(CREATED, CREATED);
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testCircuitBreakerTripReleasesReservedRows() {
        writer.consume(page("h1"));
        long oneRow = driverContext.breaker().getUsed();
        client.answer(CREATED);
        assertThat(oneRow, greaterThan(0L));

        BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(oneRow));
        var factory = newSink(limited.breaker());
        var limitedWriter = factory.create(new DriverContext(mockBigArrays(), limited, null));
        expectThrows(CircuitBreakingException.class, () -> limitedWriter.consume(page("h1", "h2")));
        assertThat(client.bulks, empty());
        assertThat(limited.breaker().getUsed(), equalTo(0L));
    }

    public void testCrankyBreakerReleasesAndStatsMatchWrittenRows() {
        CircuitBreaker breaker = new CrankyCircuitBreakerService.CrankyCircuitBreaker(2);
        var crankySink = newSink(breaker);
        IntoPageWriter crankyWriter = crankySink.create(new DriverContext(mockBigArrays(), factory, null));
        int written = 0;
        boolean tripped = false;
        for (int i = 0; i < 1000; i++) {
            try {
                crankyWriter.consume(page("h" + i));
            } catch (CircuitBreakingException e) {
                assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                tripped = true;
                break;
            }
            int actions = client.bulks.getFirst().numberOfActions();
            client.answer(CREATED);
            written += actions;
        }
        assertTrue("cranky breaker did not trip", tripped);
        assertThat(client.bulks, empty());
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(crankyWriter.stats(), equalTo(noFailures(written, written)));
    }

    public void testFinishWaitsForOutstandingBulks() {
        writer.consume(page("h1"));
        writer.consume(page("h2"));
        writer.finish();
        IsBlockedResult blocked = writer.isBlocked();

        client.answer(CREATED);
        assertFalse(writer.isFinished());
        assertFalse(blocked.listener().isDone());
        assertTrue(driverContext.hasPendingAsyncActions());

        client.answer(CREATED);
        assertTrue(writer.isFinished());
        assertTrue(blocked.listener().isDone());
        assertFalse(driverContext.hasPendingAsyncActions());
        assertThat(sink.failure(), nullValue());
        assertThat(writer.stats(), equalTo(noFailures(2, 2)));
    }

    /** An async STOP runs the stop hooks of the driver: the writer drops what it is offered from then on. */
    public void testStopDropsLaterPagesAndFinishesWithWhatWasTaken() {
        writer.consume(page("h1"));
        assertThat(client.bulks, hasSize(1));

        assertTrue("a write was cut", driverContext.runStopHooks());
        assertFalse("nothing is left to cut", driverContext.runStopHooks());
        writer.consume(page("h2"));
        writer.finish();
        assertThat("no page is written after the stop", client.bulks, hasSize(1));
        assertFalse("the bulk in flight still settles", writer.isFinished());

        client.answer(CREATED);
        assertTrue(writer.isFinished());
        assertThat(client.bulks, empty());
        assertThat(sink.failure(), nullValue());
        assertThat(writer.stats(), equalTo(noFailures(1, 1)));
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    /** A stopped query answers as soon as it can: the rows that were taken but not sent are dropped, not sent after the stop. */
    public void testStopDropsTheRowsThatWereNotSent() {
        writer.consume(page("sent"));
        writer.consume(page("held"));
        assertThat(client.bulks, hasSize(1));

        assertTrue(driverContext.runStopHooks());
        assertTrue("a stopped writer does not wait for capacity", writer.isBlocked().listener().isDone());
        writer.finish();
        client.answer(CREATED);
        assertThat("the held rows are not sent", client.bulks, empty());
        assertTrue(writer.isFinished());
        assertThat(sink.failure(), nullValue());
        assertThat(writer.stats(), equalTo(noFailures(1, 1)));
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    /**
     * A write that took its last page is not done while its bulks are in flight: a stop then still cuts it, so that the query waits
     * for the statistics of those bulks and does not answer without them.
     */
    public void testStopAfterTheLastPageCutsAWriteThatHasNotSettled() {
        writer.consume(page("h1"));
        writer.finish();
        assertThat(client.bulks, hasSize(1));

        assertTrue("the bulk has not settled", driverContext.runStopHooks());
        assertFalse("nothing is left to cut", driverContext.runStopHooks());
        assertFalse("the bulk in flight still settles", writer.isFinished());
        client.answer(CREATED);
        assertTrue(writer.isFinished());
        assertThat(sink.failure(), nullValue());
        assertThat(writer.stats(), equalTo(noFailures(1, 1)));
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    public void testStopAfterTheBulksSettledCutsNothing() {
        writer.consume(page("h1"));
        writer.finish();
        client.answer(CREATED);
        assertTrue(writer.isFinished());
        assertFalse("the write is done", driverContext.runStopHooks());
        assertThat(writer.stats(), equalTo(noFailures(1, 1)));
    }

    public void testCloseAfterFinishKeepsTheAsyncActionUntilBulksSettle() {
        writer.consume(page("h1"));
        writer.finish();
        writer.close();
        assertTrue(driverContext.hasPendingAsyncActions());
        client.answer(CREATED);
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    /** Closing the writer after finish() releases the rows that wait for a retry. */
    public void testCloseAfterFinishDropsRowsThatWaitToBeSentAgain() {
        writer.consume(page("ok", "busy"));
        writer.finish();
        client.answer(CREATED, REJECTED);
        assertTrue(threadPool.hasTimers());
        writer.close();
        assertFalse(threadPool.hasTimers());
        assertFalse(driverContext.hasPendingAsyncActions());
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testCloseWithoutFinishDropsRowsThatWereNotSent() {
        for (int i = 0; i < IN_FLIGHT + 1; i++) {
            writer.consume(widePage());
        }
        assertThat(client.bulks, hasSize(IN_FLIGHT));

        // A cancelled or failed driver closes without finish(): the page held back for lack of capacity must not be written afterwards.
        writer.close();
        for (int i = 0; i < IN_FLIGHT; i++) {
            client.answer(CREATED);
        }
        assertThat(client.bulks, empty());
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    public void testCloseWithoutFinishDropsTheProducersOpenBatch() {
        writer.consume(page("sent"));
        writer.consume(page("held"));
        assertThat(client.bulks, hasSize(1));

        // A bulk slot is still free, so closing the producer before failing the writer would send the held batch.
        writer.close();
        client.answer(CREATED);
        assertThat(client.bulks, empty());
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    public void testCloseAfterFailureReleasesTheAsyncAction() {
        IntoPageWriter sourceWriter = sourceColumnSink(IntoOptions.DEFAULT).create(driverContext);
        expectThrows(EsqlIllegalArgumentException.class, () -> sourceWriter.consume(multiValuedSourcePage()));
        assertTrue(driverContext.hasPendingAsyncActions());
        sourceWriter.close();
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    public void testCloseAndSettleReleaseTheAsyncActionOnce() {
        writer.consume(page("h1"));
        AtomicInteger completions = new AtomicInteger();
        driverContext.waitForAsyncActions(ActionListener.running(completions::incrementAndGet));
        writer.close();
        client.answer(CREATED);
        assertThat(completions.get(), equalTo(0));
        driverContext.finish();
        assertThat(completions.get(), equalTo(1));
    }

    public void testRefusedRowFailsAndLaterPagesAreDropped() {
        writer.consume(page("ok", "bad"));
        client.answer(CREATED, REFUSED);
        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("mapper_parsing_exception"));

        writer.consume(page("dropped"));
        assertThat(client.bulks, empty());
    }

    public void testKeepGoingCountsRefusedRowsAndKeepsWriting() {
        keepGoingSink();
        writer.consume(page("ok", "bad", "ok"));
        client.answer(CREATED, REFUSED, CREATED);
        assertThat(sink.failure(), nullValue());

        writer.consume(page("later"));
        client.answer(CREATED);
        writer.finish();

        assertTrue(writer.isFinished());
        assertThat(writer.failure(), nullValue());
        assertThat(
            writer.stats(),
            equalTo(
                IntoStats.builder().total(4).created(3).failures(1).failureDetails(List.of("[400] mapper_parsing_exception[1]")).build()
            )
        );
    }

    public void testKeepGoingCapsFailureDetailsKeepingTheFirstOnes() {
        keepGoingSink();
        int refused = IntoStats.MAX_FAILURE_DETAILS + between(1, 10);
        String[] hosts = new String[refused];
        Arrays.fill(hosts, "bad");
        writer.consume(page(hosts));
        IntoTestUtils.Outcome[] outcomes = new IntoTestUtils.Outcome[refused];
        Arrays.fill(outcomes, REFUSED);
        client.answer(outcomes);
        writer.finish();

        IntoStats stats = writer.stats();
        assertThat(stats.total(), equalTo((long) refused));
        assertThat(stats.failures(), equalTo((long) refused));
        assertThat(stats.created(), equalTo(0L));
        assertThat(
            stats.failureDetails(),
            equalTo(IntStream.range(0, IntoStats.MAX_FAILURE_DETAILS).mapToObj(i -> "[400] mapper_parsing_exception[" + i + "]").toList())
        );
    }

    public void testKeepGoingDetailFallsBackToTheExceptionNameWithoutAMessage() {
        keepGoingSink();
        writer.consume(page("bad"));
        client.answer(REFUSED_WITHOUT_MESSAGE);
        writer.finish();

        assertThat(writer.stats().failureDetails(), equalTo(List.of("[400] IllegalArgumentException")));
    }

    public void testKeepGoingTruncatesLongFailureDetails() {
        keepGoingSink();
        writer.consume(page("bad"));
        client.answer(REFUSED_WITH_LONG_MESSAGE);
        writer.finish();

        List<String> details = writer.stats().failureDetails();
        assertThat(details, hasSize(1));
        assertThat(details.getFirst().length(), lessThanOrEqualTo(1024));
        assertThat(details.getFirst(), startsWith("[400] xxx"));
    }

    /** A row rejected with 429 is sent again under {@code keep_going} and counted once. */
    public void testKeepGoingSendsATransientItemFailureAgain() {
        keepGoingSink();
        writer.consume(page("ok", "busy"));
        client.answer(CREATED, REJECTED);
        assertThat(client.bulks, empty());
        threadPool.runTimers();
        assertThat(client.bulks, hasSize(1));
        client.answer(CREATED);
        writer.finish();

        assertNull(sink.failure());
        assertThat(writer.stats().total(), equalTo(2L));
        assertThat(writer.stats().created(), equalTo(2L));
        assertThat(writer.stats().failures(), equalTo(0L));
    }

    /** A caller who may not write has not sent a row the destination dislikes, so the query fails, whatever {@code keep_going} says. */
    public void testKeepGoingStillFailsOnForbiddenItem() {
        keepGoingSink();
        writer.consume(page("ok", "denied"));
        client.answer(CREATED, FORBIDDEN);
        writer.finish();

        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(writer.stats().failures(), equalTo(0L));
    }

    /** A row that the mapping rejects is a refusal even when its exception has no status of its own, and so is reported as a 500. */
    public void testKeepGoingCountsAMapperExceptionAsARefusal() {
        keepGoingSink();
        writer.consume(page("ok", "clashes"));
        client.answer(CREATED, MAPPER_REJECTED);
        writer.finish();

        assertNull(sink.failure());
        IntoStats stats = writer.stats();
        assertThat(stats.created(), equalTo(1L));
        assertThat(stats.failures(), equalTo(1L));
        assertThat(stats.failureDetails(), hasSize(1));
        assertThat(stats.failureDetails().getFirst(), startsWith("[500] Pass-through source [a] has a conflicting param"));
    }

    /** The mapping update can be handled by another node, so the rejection arrives in a transport exception to look through. */
    public void testKeepGoingCountsARemoteMapperExceptionAsARefusalWithoutTheTransportHop() {
        keepGoingSink();
        writer.consume(page("ok", "clashes"));
        client.answer(CREATED, REMOTE_MAPPER_REJECTED);
        writer.finish();

        assertNull(sink.failure());
        IntoStats stats = writer.stats();
        assertThat(stats.created(), equalTo(1L));
        assertThat(stats.failures(), equalTo(1L));
        assertThat(
            stats.failureDetails(),
            equalTo(List.of("[500] Pass-through source [a] has a conflicting param [priority=1] with source [b]"))
        );
    }

    public void testKeepGoingStillFailsOnServerErrorItem() {
        keepGoingSink();
        writer.consume(page("ok", "broken"));
        client.answer(CREATED, FAILED);
        writer.finish();

        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertThat(writer.stats().failures(), equalTo(0L));
    }

    public void testKeepGoingStillFailsOnWholeBulkFailure() {
        keepGoingSink();
        writer.consume(page("h1"));
        Exception rejected = new IllegalStateException("rejected");
        client.fail(rejected);
        writer.finish();

        assertThat(writer.failure(), sameInstance(rejected));
    }

    public void testWholeBulkFailureIsRecordedAndSettles() {
        writer.consume(page("h1"));
        Exception rejected = new IllegalStateException("rejected");
        client.fail(rejected);
        writer.finish();

        assertTrue(writer.isFinished());
        assertThat(sink.failure(), sameInstance(rejected));
        assertFalse(driverContext.hasPendingAsyncActions());
    }

    public void testDestinationNotFoundIsNotMistakenForMissingSourceShard() {
        writer.consume(page("h1"));
        client.fail(new IndexNotFoundException("dst"));
        writer.finish();

        assertFalse(TransportActions.isShardNotAvailableException(sink.failure()));
    }

    public void testEmptyPageSendsNothing() {
        writer.consume(page());
        writer.finish();

        assertThat(client.bulks, empty());
        assertTrue(writer.isFinished());
        assertThat(writer.stats(), equalTo(noFailures(0, 0)));
    }

    public void testMultiValuedIdIsRejected() {
        IntoPageWriter idWriter = writerWithIds(Collisions.ABORT);
        Page page;
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(2);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(2)
        ) {
            id.appendBytesRef(new BytesRef("ok"));
            host.appendBytesRef(new BytesRef("h1"));
            id.beginPositionEntry().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).endPositionEntry();
            host.appendBytesRef(new BytesRef("h2"));
            page = new Page(id.build(), host.build());
        }
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            containsString("must be single-valued, found [[a, b]]"),
            () -> idWriter.consume(page)
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(client.bulks, empty());
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertThat(sink.failure(), sameInstance(e));
    }

    /** A row whose {@code _id} has several values is refused on its own under {@code keep_going}, like an empty or an over-long one. */
    public void testKeepGoingRefusesOnlyTheRowsWithAMultiValuedId() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        Page page;
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(3);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(3)
        ) {
            id.appendBytesRef(new BytesRef("a"));
            id.beginPositionEntry().appendBytesRef(new BytesRef("x")).appendBytesRef(new BytesRef("y")).endPositionEntry();
            id.appendBytesRef(new BytesRef("c"));
            host.appendBytesRef(new BytesRef("h1")).appendBytesRef(new BytesRef("h2")).appendBytesRef(new BytesRef("h3"));
            page = new Page(id.build(), host.build());
        }
        idWriter.consume(page);

        assertThat(client.bulks.getFirst().requests().stream().map(DocWriteRequest::id).toList(), equalTo(List.of("a", "c")));
        client.answer(CREATED, CREATED);
        idWriter.finish();

        assertThat(sink.failure(), nullValue());
        assertThat(
            idWriter.stats(),
            equalTo(
                IntoStats.builder()
                    .total(3)
                    .created(2)
                    .failures(1)
                    .failureDetails(List.of("[400] [_id] must be single-valued, found [x, y]"))
                    .build()
            )
        );
    }

    /** The values of a multi-valued {@code _id} can be large, and are only there to point at the row, so only a preview is decoded. */
    public void testTheReasonForAMultiValuedIdOnlyPreviewsItsValues() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        Page page;
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(1);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(1)
        ) {
            id.beginPositionEntry();
            for (int i = 0; i < 5; i++) {
                id.appendBytesRef(new BytesRef("x".repeat(600)));
            }
            id.endPositionEntry();
            host.appendBytesRef(new BytesRef("h1"));
            page = new Page(id.build(), host.build());
        }
        idWriter.consume(page);
        idWriter.finish();

        assertThat(client.bulks, empty());
        assertThat(
            idWriter.stats().failureDetails(),
            equalTo(List.of("[400] [_id] must be single-valued, found [" + "x".repeat(256) + "..., ... 4 more]"))
        );
    }

    /** Values that take no bytes, like empty ones, are not shown without limit either. */
    public void testTheReasonForAMultiValuedIdPreviewsAtMostTenValues() {
        assertThat(
            multiValuedIdReason(Collections.nCopies(100, "")),
            equalTo("[400] [_id] must be single-valued, found [" + ", ".repeat(10) + "... 90 more]")
        );
    }

    /** The preview is cut where a character starts, as the bytes of half of one would read as a character that is not in the id. */
    public void testThePreviewOfAMultiValuedIdDoesNotCutACharacter() {
        // The 256 bytes of the preview end between the two bytes of the first é
        String value = "x".repeat(255) + "éé";
        assertThat(
            multiValuedIdReason(List.of(value, "b")),
            equalTo("[400] [_id] must be single-valued, found [" + "x".repeat(255) + "..., b]")
        );
    }

    private String multiValuedIdReason(List<String> values) {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        Page page;
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(1);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(1)
        ) {
            id.beginPositionEntry();
            for (String value : values) {
                id.appendBytesRef(new BytesRef(value));
            }
            id.endPositionEntry();
            host.appendBytesRef(new BytesRef("h1"));
            page = new Page(id.build(), host.build());
        }
        idWriter.consume(page);
        idWriter.finish();
        return idWriter.stats().failureDetails().getFirst();
    }

    public void testMultiValuedIdStopsSiblingWriters() {
        IntoPageWriter idWriter = writerWithIds(Collisions.ABORT);
        IntoPageWriter sibling = sink.create(new DriverContext(mockBigArrays(), factory, null));
        Page bad;
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(1);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(1)
        ) {
            id.beginPositionEntry().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).endPositionEntry();
            host.appendBytesRef(new BytesRef("h1"));
            bad = new Page(id.build(), host.build());
        }
        expectThrows(ElasticsearchStatusException.class, () -> idWriter.consume(bad));

        sibling.consume(idPage(new String[] { "c" }, "dropped"));
        assertThat(client.bulks, empty());
    }

    public void testKeepCountsCollisionsAndContinues() {
        IntoPageWriter idWriter = writerWithIds(Collisions.KEEP);
        idWriter.consume(idPage(new String[] { "a", "b", "c" }, "h1", "h2", "h3"));
        client.answer(CREATED, CONFLICT, CONFLICT);
        assertThat(sink.failure(), nullValue());

        idWriter.consume(idPage(new String[] { "d" }, "h4"));
        client.answer(CREATED);
        idWriter.finish();
        assertTrue(idWriter.isFinished());
        assertThat(idWriter.stats(), equalTo(IntoStats.builder().total(4).created(2).versionConflicts(2).build()));
    }

    public void testKeepStillFailsOnARefusedRow() {
        IntoPageWriter idWriter = writerWithIds(Collisions.KEEP);
        idWriter.consume(idPage(new String[] { "a", "b" }, "h1", "h2"));
        client.answer(CONFLICT, REFUSED);
        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("mapper_parsing_exception"));
    }

    /** Only {@code keep} tolerates a conflict. An index request has no version check, so a 409 under replace is not a collision. */
    public void testOnlyKeepToleratesAConflict() {
        for (Collisions collisions : List.of(Collisions.ABORT, Collisions.REPLACE)) {
            IntoPageWriter idWriter = writerWithIds(collisions);
            idWriter.consume(idPage(new String[] { "a" }, "h1"));
            client.answer(CONFLICT);
            ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
            assertThat(collisions.toString(), failure.status(), equalTo(RestStatus.CONFLICT));
            // Only abort has the option to point to: under replace a conflict is not a collision
            Matcher<String> hint = containsString("use \"collisions\": \"keep\" or \"collisions\": \"replace\"");
            assertThat(collisions.toString(), failure.getMessage(), collisions == Collisions.ABORT ? hint : not(hint));
        }
    }

    /** Neither policy that the hint points to works on a data stream, so it is not given there. */
    public void testNoHintForAConflictOnADataStream() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().collisions(Collisions.ABORT).build(), true);
        idWriter.consume(idPage(new String[] { "a" }, "h1"));
        client.answer(CONFLICT);
        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.CONFLICT));
        assertThat(failure.getMessage(), not(containsString("collisions")));
    }

    /** An empty or over-long {@code _id} would fail the whole bulk, so the run fails before anything is sent. */
    public void testInvalidIdFailsTheRunWithoutKeepGoing() {
        for (String invalid : List.of("", "x".repeat(IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES + 1))) {
            IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(false).build());
            ElasticsearchStatusException e = expectThrows(
                ElasticsearchStatusException.class,
                () -> idWriter.consume(idPage(new String[] { "a", invalid }, "h1", "h2"))
            );
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(client.bulks, empty());
            assertThat(driverContext.breaker().getUsed(), equalTo(0L));
            assertThat(sink.failure(), sameInstance(e));
        }
    }

    /** The rows next to an invalid {@code _id} are still written, and each invalid one is counted as refused, with its reason. */
    public void testKeepGoingRefusesOnlyTheRowsWithAnInvalidId() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        String tooLong = "x".repeat(IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES + 1);
        idWriter.consume(idPage(new String[] { "a", "", tooLong, "d" }, "h1", "h2", "h3", "h4"));

        BulkRequest bulk = client.bulks.getFirst();
        assertThat(bulk.requests().stream().map(DocWriteRequest::id).toList(), equalTo(List.of("a", "d")));
        client.answer(CREATED, CREATED);
        idWriter.finish();

        assertThat(sink.failure(), nullValue());
        assertThat(
            idWriter.stats(),
            equalTo(
                IntoStats.builder()
                    .total(4)
                    .created(2)
                    .failures(2)
                    .failureDetails(
                        List.of(
                            "[400] if _id is specified it must not be empty",
                            "[400] _id is too long, must be no longer than 512 bytes but was: 513"
                        )
                    )
                    .build()
            )
        );
    }

    /** The limit is in bytes of UTF-8, not in characters: it takes 512 bytes to be sent and 513 to be refused. */
    public void testIdLengthLimitIsInUtf8Bytes() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        int limit = IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES;
        String ascii512 = "x".repeat(limit);
        String twoByteChars512 = "é".repeat(limit / 2);
        String twoByteChars600 = "é".repeat(300);
        String twoByteChars513 = "é".repeat(limit / 2) + "x";
        idWriter.consume(idPage(new String[] { ascii512, twoByteChars512, twoByteChars600, twoByteChars513 }, "h1", "h2", "h3", "h4"));

        assertThat(
            client.bulks.getFirst().requests().stream().map(DocWriteRequest::id).toList(),
            equalTo(List.of(ascii512, twoByteChars512))
        );
        client.answer(CREATED, CREATED);
        idWriter.finish();
        assertThat(
            idWriter.stats(),
            equalTo(
                IntoStats.builder()
                    .total(4)
                    .created(2)
                    .failures(2)
                    .failureDetails(
                        List.of(
                            "[400] _id is too long, must be no longer than 512 bytes but was: 600",
                            "[400] _id is too long, must be no longer than 512 bytes but was: 513"
                        )
                    )
                    .build()
            )
        );
    }

    /** Every refused row is counted, but only a sample of the reasons is reported, and it is the first reasons. */
    public void testKeepGoingCountsEveryInvalidIdButKeepsTheFirstDetails() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        int cap = IntoStats.MAX_FAILURE_DETAILS;
        int beyondCap = 5;
        String tooLong = "x".repeat(IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES + 1);
        // The empty ones fill the sample, and the ones that come after it have another reason, so that keeping the last ones shows
        String[] ids = new String[cap + beyondCap + 2];
        Arrays.fill(ids, 1, 1 + cap, "");
        Arrays.fill(ids, 1 + cap, 1 + cap + beyondCap, tooLong);
        ids[0] = "first";
        ids[ids.length - 1] = "last";
        String[] hosts = new String[ids.length];
        Arrays.setAll(hosts, i -> "h" + i);
        idWriter.consume(idPage(ids, hosts));

        assertThat(client.bulks.getFirst().requests().stream().map(DocWriteRequest::id).toList(), equalTo(List.of("first", "last")));
        client.answer(CREATED, CREATED);
        idWriter.finish();

        IntoStats stats = idWriter.stats();
        assertThat(stats.total(), equalTo((long) ids.length));
        assertThat(stats.created(), equalTo(2L));
        assertThat(stats.failures(), equalTo((long) cap + beyondCap));
        assertThat(stats.failureDetails(), equalTo(Collections.nCopies(cap, "[400] if _id is specified it must not be empty")));
    }

    public void testKeepGoingSendsNothingWhenEveryIdIsInvalid() {
        IntoPageWriter idWriter = writerWithIds(IntoOptions.builder().keepGoing(true).build());
        idWriter.consume(idPage(new String[] { "", "" }, "h1", "h2"));
        idWriter.finish();

        assertThat(client.bulks, empty());
        assertTrue(idWriter.isFinished());
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
        assertThat(
            idWriter.stats(),
            equalTo(
                IntoStats.builder()
                    .total(2)
                    .failures(2)
                    .failureDetails(
                        List.of("[400] if _id is specified it must not be empty", "[400] if _id is specified it must not be empty")
                    )
                    .build()
            )
        );
    }

    private IntoPageWriter writerWithIds(Collisions collisions) {
        return writerWithIds(IntoOptions.builder().collisions(collisions).build());
    }

    private IntoPageWriter writerWithIds(IntoOptions options) {
        return writerWithIds(options, false);
    }

    private IntoPageWriter writerWithIds(IntoOptions options, boolean writesToDataStream) {
        List<Attribute> columns = List.of(
            new ReferenceAttribute(Source.EMPTY, IdFieldMapper.NAME, DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, "host", DataType.KEYWORD)
        );
        sink = newSink(factory.breaker(), columns, options, writesToDataStream);
        return sink.create(driverContext);
    }

    /** One row per host, with {@code ids[i]} as the {@code _id} of row {@code i}; a {@code null} id is a null {@code _id}. */
    private Page idPage(String[] ids, String... hosts) {
        assertThat(ids.length, equalTo(hosts.length));
        try (
            BytesRefBlock.Builder id = factory.newBytesRefBlockBuilder(ids.length);
            BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(hosts.length)
        ) {
            for (int i = 0; i < ids.length; i++) {
                if (ids[i] == null) {
                    id.appendNull();
                } else {
                    id.appendBytesRef(new BytesRef(ids[i]));
                }
                host.appendBytesRef(new BytesRef(hosts[i]));
            }
            return new Page(id.build(), host.build());
        }
    }

    private IntoPageWriter.Factory newSink(CircuitBreaker breaker) {
        return newSink(breaker, COLUMNS, IntoOptions.DEFAULT);
    }

    private IntoPageWriter.Factory newSink(CircuitBreaker breaker, List<Attribute> columns) {
        return newSink(breaker, columns, IntoOptions.DEFAULT);
    }

    private IntoPageWriter.Factory newSink(CircuitBreaker breaker, IntoOptions options) {
        return newSink(breaker, COLUMNS, options);
    }

    private IntoPageWriter.Factory newSink(CircuitBreaker breaker, List<Attribute> columns, IntoOptions options) {
        return newSink(breaker, columns, options, false);
    }

    private IntoPageWriter.Factory newSink(
        CircuitBreaker breaker,
        List<Attribute> columns,
        IntoOptions options,
        boolean writesToDataStream
    ) {
        return IntoPageWriter.Factory.createFactory(
            bulks(),
            client,
            breaker,
            DEST,
            columns,
            INDEX,
            options,
            writesToDataStream,
            PAGE_BYTES
        );
    }

    /** Replaces the default {@link #sink} and {@link #writer} with ones that run under {@code keep_going}. */
    private void keepGoingSink() {
        sink = newSink(factory.breaker(), IntoOptions.builder().keepGoing(true).build());
        writer = sink.create(driverContext);
    }

    public void testUnsignedLongAboveLongMaxIsSentAsADecimalString() throws IOException {
        Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.UNSIGNED_LONG);
        var unsignedWriter = newSink(driverContext.breaker(), List.of(column)).create(driverContext);
        try (LongBlock.Builder values = factory.newLongBlockBuilder(1)) {
            values.appendLong(NumericUtils.asLongUnsigned(BigInteger.TWO.pow(64).subtract(BigInteger.ONE)));
            unsignedWriter.consume(new Page(values.build()));
        }
        assertThat(sources(client.bulks.getFirst()), equalTo(List.of(Map.of("n", "18446744073709551615"))));
        client.answer(CREATED);
    }

    /** A sink of one {@code SOURCE} column named {@code doc}. */
    private IntoPageWriter.Factory sourceColumnSink(IntoOptions options) {
        Attribute column = new ReferenceAttribute(Source.EMPTY, "doc", DataType.SOURCE);
        return newSink(driverContext.breaker(), List.of(column), options);
    }

    /** One row holding two SOURCE objects, which cannot be written as one document field. */
    private Page multiValuedSourcePage() {
        try (BytesRefBlock.Builder values = factory.newBytesRefBlockBuilder(1)) {
            values.beginPositionEntry()
                .appendBytesRef(new BytesRef("{\"n\":1}"))
                .appendBytesRef(new BytesRef("{\"n\":2}"))
                .endPositionEntry();
            return new Page(values.build());
        }
    }

    public void testPipelineDestinationIsRejected() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "my-pipeline"))
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(true, project, "dest")
        );
        assertThat(e.getMessage(), containsString("ingest pipelines"));
    }

    public void testNodeDoesNotSayWhyTheDestinationIsNoLongerEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "my-pipeline"))
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestinationUnchanged(true, project, "dest")
        );
        assertThat(e.status(), equalTo(RestStatus.CONFLICT));
        assertThat(e.getMessage(), not(containsString("pipeline")));
    }

    public void testNodeStillSaysThatBatchIndexingWasDisabled() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestinationUnchanged(false, project, "dest")
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("requires batch indexing"));
    }

    public void testBatchIndexingDisabledIsRejected() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(false, project, "dest")
        );
        assertThat(e.getMessage(), containsString("requires batch indexing"));
    }

    public void testConcreteIndexWithoutRoutingPathIsEligible() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(IndexMetadata.builder("dest").settings(indexSettings(IndexVersion.current(), 1, 0)))
            .build();
        assertPreBuilt(project, true);
    }

    public void testIndexWithDefaultPipelineIsNotEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.DEFAULT_PIPELINE.getKey(), "my-pipeline"))
            .build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build(), false);
    }

    public void testIndexWithFinalPipelineIsNotEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.FINAL_PIPELINE.getKey(), "my-final-pipeline"))
            .build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build(), false);
    }

    public void testConcreteIndexWithRoutingPathIsNotEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim.host")
                    .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB)
            )
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(true, project, "dest")
        );
        assertThat(e.getMessage(), containsString("route from _source"));
    }

    // Before the E6 fix, project.index("my-alias") returned null so routesFromSource returned false.
    public void testAliasWhoseWriteIndexHasRoutingPathIsNotEligible() {
        IndexMetadata backing = IndexMetadata.builder("backing-000001")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim.host")
                    .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB)
            )
            .putAlias(AliasMetadata.builder("my-alias").writeIndex(true))
            .build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(backing, true).build(), "my-alias", false);
    }

    public void testDataStreamWhoseWriteIndexHasRoutingPathIsNotEligible() {
        IndexMetadata backing = IndexMetadata.builder(".ds-metrics-000001")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim.host")
                    .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB)
            )
            .build();
        Index backingIndex = backing.getIndex();
        DataStream ds = DataStream.builder("metrics", List.of(backingIndex)).build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(backing, true).put(ds).build(), "metrics", false);
    }

    public void testMissingNameMatchingV2TemplateIsNotEligible() {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder().indexPatterns(List.of("metrics-*")).build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        assertPreBuilt(project, "metrics-logs-123", false);
    }

    public void testMissingIndexWithNoTemplateIsEligible() {
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).build(), "new-dest", true);
    }

    public void testLegacyTemplateIsNotEligible() {
        IndexTemplateMetadata template = IndexTemplateMetadata.builder("legacy")
            .patterns(List.of("legacy-*"))
            .settings(Settings.builder().put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "host").build())
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(template).build();
        assertPreBuilt(project, "legacy-logs", false);
    }

    public void testWritersShareCapacity() {
        IntoPageWriter writerB = sink.create(driverContext);

        for (int i = 0; i < IN_FLIGHT + 1; i++) {
            writer.consume(widePage());
        }
        assertFalse(writer.isBlocked().listener().isDone());
        assertFalse(writerB.isBlocked().listener().isDone());

        client.answer(CREATED);
        assertThat(writer.isBlocked(), equalTo(Operator.NOT_BLOCKED));
        assertThat(writerB.isBlocked(), equalTo(Operator.NOT_BLOCKED));
        while (client.bulks.isEmpty() == false) {
            client.answer(CREATED);
        }
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    /** {@code count} host values of {@code width} bytes each, that start with their position. */
    private static String[] hosts(int count, int width) {
        String[] hosts = new String[count];
        for (int i = 0; i < count; i++) {
            hosts[i] = Strings.format("%08d", i) + "x".repeat(width - 8);
        }
        return hosts;
    }

    /** The hosts of the bulks the writer sent, which are answered as they come, until it has nothing more to send. */
    private record Delivered(List<String> hosts, long largestBulkHostBytes, int bulks) {}

    private Delivered answerEveryBulk() throws IOException {
        List<String> hosts = new ArrayList<>();
        long largest = 0;
        int bulks = 0;
        while (client.bulks.isEmpty() == false) {
            BulkRequest bulk = client.bulks.getFirst();
            long bulkHostBytes = 0;
            for (Map<String, Object> source : sources(bulk)) {
                String host = (String) source.get("host");
                hosts.add(host);
                bulkHostBytes += host.length();
            }
            largest = Math.max(largest, bulkHostBytes);
            bulks++;
            IntoTestUtils.Outcome[] created = new IntoTestUtils.Outcome[bulk.numberOfActions()];
            Arrays.fill(created, CREATED);
            client.answer(created);
            // the driver goes on with the page it holds
            writer.isBlocked();
        }
        return new Delivered(hosts, largest, bulks);
    }

    /** Rows of {@code width} bytes that make a page of between {@code min} and {@code max} normal pages. */
    private String[] hostsOfPages(double min, double max, int width) {
        long pageBytes = sink.pageBytes();
        return hosts(between((int) (min * pageBytes / width), (int) (max * pageBytes / width)), width);
    }

    public void testLargePagesAreSplitToAboutAPage() throws IOException {
        long pageBytes = sink.pageBytes();
        int width = between(2000, (int) (pageBytes / 10));
        String[] hosts = hostsOfPages(12, 20, width);
        Page page = page(hosts);
        long bytes = page.ramBytesUsedByBlocks();
        assertThat(bytes, greaterThan(2 * pageBytes));
        writer.consume(page);
        // the writer holds the rest of the page until its bulks settle, so it does not queue the whole page
        assertThat(client.bulks, hasSize(IN_FLIGHT));
        assertThat(driverContext.breaker().getUsed() - bytes, lessThanOrEqualTo(IN_FLIGHT * 2 * pageBytes));
        assertFalse(writer.isBlocked().listener().isDone());
        Delivered delivered = answerEveryBulk();
        writer.finish();
        assertTrue(writer.isFinished());
        assertThat(delivered.hosts(), equalTo(Arrays.asList(hosts)));
        // A range is about a page of rows and a bulk takes ranges until it holds the target, a page in these tests, so a bulk is
        // a range or a little more: the slack is the rows that are rounded up to fill a range. Without the split it holds the
        // whole page.
        assertThat(delivered.largestBulkHostBytes(), lessThanOrEqualTo(pageBytes * 3 / 2));
        assertThat(delivered.bulks(), greaterThan(2));
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testAPageNotMuchLargerThanAPageIsNotSplit() throws IOException {
        long pageBytes = sink.pageBytes();
        int width = between(2000, (int) (pageBytes / 10));
        String[] hosts = hostsOfPages(0.1, 1.8, width);
        Page page = page(hosts);
        assertThat(page.ramBytesUsedByBlocks(), lessThanOrEqualTo(2 * pageBytes));
        writer.consume(page);
        assertThat(client.bulks, hasSize(1));
        assertThat(client.bulks.getFirst().numberOfActions(), equalTo(hosts.length));
        Delivered delivered = answerEveryBulk();
        writer.finish();
        assertTrue(writer.isFinished());
        assertThat(delivered.hosts(), equalTo(Arrays.asList(hosts)));
    }

    public void testARowLargerThanAPageGoesThroughWithItsNeighbours() throws IOException {
        long pageBytes = sink.pageBytes();
        String[] hosts = hostsOfPages(3, 6, between(2000, (int) (pageBytes / 20)));
        int huge = between(0, hosts.length - 1);
        hosts[huge] = Strings.format("%08d", huge) + "x".repeat((int) (pageBytes * between(2, 4)));
        writer.consume(page(hosts));
        Delivered delivered = answerEveryBulk();
        writer.finish();
        assertTrue(writer.isFinished());
        assertThat(delivered.hosts(), equalTo(Arrays.asList(hosts)));
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testFinishingWhileAPageIsSplitWaitsForItsLastRange() throws IOException {
        String[] hosts = hostsOfPages(12, 20, between(2000, (int) (sink.pageBytes() / 10)));
        writer.consume(page(hosts));
        assertThat(client.bulks, hasSize(IN_FLIGHT));
        // the driver has no more pages, but the writer has not sent the whole of this one
        writer.finish();
        assertFalse(writer.isFinished());
        assertFalse(writer.isBlocked().listener().isDone());
        Delivered delivered = answerEveryBulk();
        assertTrue(writer.isFinished());
        assertThat(writer.isBlocked(), equalTo(Operator.NOT_BLOCKED));
        assertThat(delivered.hosts(), equalTo(Arrays.asList(hosts)));
        writer.close();
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    public void testFinishingWhileAPageIsSplitStillEndsWhenTheWriteIsStopped() throws IOException {
        writer.consume(page(hostsOfPages(12, 20, between(2000, (int) (sink.pageBytes() / 10)))));
        writer.finish();
        assertFalse(writer.isFinished());
        assertTrue(driverContext.runStopHooks());
        answerEveryBulk();
        assertTrue(writer.isFinished());
        writer.close();
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    /**
     * The blocks of a page belong to the breaker of its driver, which one thread at a time may use. The bulks settle on other
     * threads, which must not slice or release what the driver holds.
     */
    public void testTheRestOfASplitPageIsSlicedAndReleasedOnTheDriverThread() throws Exception {
        try (
            LocalCircuitBreaker local = new LocalCircuitBreaker(
                factory.breaker(),
                ByteSizeValue.ofKb(16).getBytes(),
                ByteSizeValue.ofKb(64).getBytes()
            )
        ) {
            writer.close();
            CircuitBreaker queryBreaker = factory.breaker();
            factory = factory.newChildFactory(local);
            driverContext = new DriverContext(mockBigArrays(), factory, null);
            // the writer charges the query's breaker, which the bulks release from other threads
            sink = newSink(queryBreaker);
            writer = sink.create(driverContext);
            assertTrue(local.assertBeginRunLoop());
            String[] hosts = hostsOfPages(12, 20, between(2000, (int) (sink.pageBytes() / 10)));
            writer.consume(page(hosts));
            writer.finish();
            List<String> delivered = new ArrayList<>();
            while (writer.isFinished() == false) {
                BulkRequest bulk = client.bulks.getFirst();
                for (Map<String, Object> source : sources(bulk)) {
                    delivered.add((String) source.get("host"));
                }
                IntoTestUtils.Outcome[] created = new IntoTestUtils.Outcome[bulk.numberOfActions()];
                Arrays.fill(created, CREATED);
                onAnotherThread(() -> client.answer(created));
                writer.isBlocked();
            }
            assertThat(delivered, equalTo(Arrays.asList(hosts)));
            writer.close();
            assertTrue(local.assertEndRunLoop());
        }
    }

    private static void onAnotherThread(Runnable action) throws InterruptedException {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        thread.start();
        thread.join();
        if (failure.get() != null) {
            throw new AssertionError("the other thread failed", failure.get());
        }
    }

    public void testTheRestOfASplitPageIsReleasedOnceWhateverEndsTheWrite() {
        writer.consume(page(hostsOfPages(12, 20, between(2000, (int) (sink.pageBytes() / 10)))));
        assertThat(client.bulks, hasSize(IN_FLIGHT));
        switch (between(0, 2)) {
            case 0 -> writer.close();
            case 1 -> assertTrue(driverContext.runStopHooks());
            case 2 -> client.fail(new IllegalStateException("boom"));
            default -> throw new AssertionError();
        }
        while (client.bulks.isEmpty() == false) {
            client.fail(new IllegalStateException("settled"));
        }
        writer.close();
        // the page, its ranges and what the writer held are all given back, once
        assertThat(driverContext.breaker().getUsed(), equalTo(0L));
    }

    private static void assertPreBuilt(ProjectMetadata project, boolean eligible) {
        assertPreBuilt(project, "dest", eligible);
    }

    private static void assertPreBuilt(ProjectMetadata project, String target, boolean eligible) {
        if (eligible) {
            IntoPageWriter.Factory.requireBatchDestination(true, project, target);
        } else {
            expectThrows(ElasticsearchStatusException.class, () -> IntoPageWriter.Factory.requireBatchDestination(true, project, target));
        }
    }

    private Page page(String... hosts) {
        try (BytesRefBlock.Builder host = factory.newBytesRefBlockBuilder(hosts.length)) {
            for (String value : hosts) {
                host.appendBytesRef(new BytesRef(value));
            }
            return new Page(host.build(), factory.newConstantLongBlockWith(0L, hosts.length));
        }
    }

    private Page widePage() {
        byte[] value = new byte[Operator.TARGET_PAGE_SIZE];
        Arrays.fill(value, (byte) 'a');
        return page(new String(value, StandardCharsets.UTF_8));
    }
}
