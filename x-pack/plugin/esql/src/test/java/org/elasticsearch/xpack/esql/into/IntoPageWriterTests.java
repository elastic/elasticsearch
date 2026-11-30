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
import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.into.IntoPageWriter.Factory.Indexing.INDEX;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.DEST;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.IN_FLIGHT;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.CREATED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.FAILED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.FORBIDDEN;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.MAPPER_REJECTED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED_WITHOUT_MESSAGE;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED_WITH_LONG_MESSAGE;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REJECTED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REMOTE_MAPPER_REJECTED;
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

    private ThreadPool threadPool;
    private IntoTestUtils.CapturingClient client;
    private BlockFactory blockFactory;
    private DriverContext driverContext;
    private IntoPageWriter.Factory sink;
    private IntoPageWriter writer;

    @Before
    public void setUpWriter() {
        threadPool = new TestThreadPool(getTestName());
        client = new IntoTestUtils.CapturingClient(threadPool);
        blockFactory = blockFactory();
        driverContext = new DriverContext(mockBigArrays(), blockFactory, null);
        sink = newSink(blockFactory.breaker());
        writer = sink.create(driverContext);
    }

    @After
    public void stopThreadPool() {
        if (client != null) {
            while (client.listeners.isEmpty() == false) {
                client.fail(new EsRejectedExecutionException("test cleanup"));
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
        try (
            BytesRefBlock.Builder host = blockFactory.newBytesRefBlockBuilder(2);
            LongBlock.Builder ts = blockFactory.newLongBlockBuilder(2)
        ) {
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
        var escfSink = newSink(blockFactory.breaker());
        IntoPageWriter escfWriter = escfSink.create(new DriverContext(mockBigArrays(), blockFactory, null));
        try (
            BytesRefBlock.Builder host = blockFactory.newBytesRefBlockBuilder(2);
            LongBlock.Builder ts = blockFactory.newLongBlockBuilder(2)
        ) {
            host.beginPositionEntry().appendBytesRef(new BytesRef("h1")).appendBytesRef(new BytesRef("h2")).endPositionEntry();
            ts.appendLong(1_750_000_000_000L);
            host.appendNull();
            ts.appendLong(0L);
            escfWriter.consume(new Page(host.build(), ts.build()));
        }

        assertThat(client.bulks, hasSize(1));
        BulkRequest bulk = client.bulks.getFirst();
        assertTrue(bulk.hasPreBuiltBatches());
        assertThat(bulk.requests().stream().map(r -> ((IndexRequest) r).indexSource().rowIndex()).toList(), equalTo(List.of(0, 1)));
        assertThat(
            sources(bulk),
            equalTo(
                List.of(Map.of("host", List.of("h1", "h2"), "ts", "2025-06-15T15:06:40.000Z"), Map.of("ts", "1970-01-01T00:00:00.000Z"))
            )
        );
        client.answer(CREATED, CREATED);
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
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
        BlockFactory crankyFactory = crankyBlockFactory();
        var crankySink = newSink(crankyFactory.breaker());
        IntoPageWriter crankyWriter = crankySink.create(new DriverContext(mockBigArrays(), crankyFactory, null));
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
        assertTrue(tripped);
        assertThat(client.bulks, empty());
        assertThat(crankyFactory.breaker().getUsed(), equalTo(0L));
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

    public void testCloseAfterFinishKeepsTheAsyncActionUntilBulksSettle() {
        writer.consume(page("h1"));
        writer.finish();
        writer.close();
        assertTrue(driverContext.hasPendingAsyncActions());
        client.answer(CREATED);
        assertFalse(driverContext.hasPendingAsyncActions());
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
        Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.UNSIGNED_LONG);
        var exactWriter = newSink(driverContext.breaker(), List.of(column)).create(driverContext);
        expectThrows(EsqlIllegalArgumentException.class, () -> {
            try (LongBlock.Builder values = blockFactory.newLongBlockBuilder(1)) {
                values.appendLong(NumericUtils.asLongUnsigned(BigInteger.TWO.pow(63).add(BigInteger.ONE)));
                exactWriter.consume(new Page(values.build()));
            }
        });
        assertTrue(driverContext.hasPendingAsyncActions());
        exactWriter.close();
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
        assertThat(writer.stats(), equalTo(new IntoStats(4, 3, 1, List.of("[400] mapper_parsing_exception[1]"))));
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

    public void testKeepGoingStillFailsOnTransientItemFailure() {
        keepGoingSink();
        writer.consume(page("ok", "busy"));
        client.answer(CREATED, REJECTED);
        writer.finish();

        ElasticsearchStatusException failure = asInstanceOf(ElasticsearchStatusException.class, sink.failure());
        assertThat(failure.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(writer.stats().failures(), equalTo(0L));

        writer.consume(page("dropped"));
        assertThat(client.bulks, empty());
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
        Exception rejected = new EsRejectedExecutionException("rejected");
        client.fail(rejected);
        writer.finish();

        assertThat(writer.failure(), sameInstance(rejected));
    }

    public void testWholeBulkFailureIsRecordedAndSettles() {
        writer.consume(page("h1"));
        Exception rejected = new EsRejectedExecutionException("rejected");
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
        return IntoPageWriter.Factory.createFactory(bulks(), client, breaker, DEST, columns, INDEX, options);
    }

    /** Replaces the default {@link #sink} and {@link #writer} with ones that run under {@code keep_going}. */
    private void keepGoingSink() {
        sink = newSink(blockFactory.breaker(), IntoOptions.builder().keepGoing(true).build());
        writer = sink.create(driverContext);
    }

    public void testUnsignedLongAboveLongMaxIsRejected() {
        BigInteger big = BigInteger.TWO.pow(63).add(BigInteger.ONE);
        Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.UNSIGNED_LONG);
        var exactWriter = newSink(driverContext.breaker(), List.of(column)).create(driverContext);
        EsqlIllegalArgumentException e = expectThrows(EsqlIllegalArgumentException.class, () -> {
            try (LongBlock.Builder values = blockFactory.newLongBlockBuilder(1)) {
                values.appendLong(NumericUtils.asLongUnsigned(big));
                exactWriter.consume(new Page(values.build()));
            }
        });
        assertThat(e.getMessage(), containsString("unsigned_long"));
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

    public void testMissingNameMatchingV2TemplateIsEligible() {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder().indexPatterns(List.of("metrics-*")).build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        assertPreBuilt(project, "metrics-logs-123", true);
    }

    public void testMissingNameMatchingDataStreamTemplateIsEligible() {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of("metrics-*"))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        assertPreBuilt(project, "metrics-logs-123", true);
    }

    public void testMissingNameMatchingTemplateWithDefaultPipelineIsNotEligible() {
        assertTemplateDestinationRejected(
            Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "my-pipeline"),
            "ingest pipelines"
        );
    }

    public void testMissingNameMatchingTemplateWithFinalPipelineIsNotEligible() {
        assertTemplateDestinationRejected(
            Settings.builder().put(IndexSettings.FINAL_PIPELINE.getKey(), "my-final-pipeline"),
            "ingest pipelines"
        );
    }

    public void testMissingNameMatchingTemplateWithRoutingPathIsNotEligible() {
        assertTemplateDestinationRejected(
            Settings.builder()
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim.host")
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB),
            "route from _source"
        );
    }

    /** The template's settings come from a component template too, which is where a real template usually keeps them. */
    public void testMissingNameMatchingTemplateWhoseComponentHasPipelineIsNotEligible() {
        ComponentTemplate component = new ComponentTemplate(
            Template.builder().settings(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "my-pipeline")).build(),
            null,
            null
        );
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of("metrics-*"))
            .componentTemplates(List.of("my-component"))
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put("my-template", template)
            .put("my-component", component)
            .build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(true, project, "metrics-logs-123")
        );
        assertThat(e.getMessage(), containsString("ingest pipelines"));
    }

    /**
     * A time series index that is created with dimensions, as it is from the dimensions in its mapping, is routed on them, which a batch
     * does from its columns. The dimensions are a setting of the index that is added when it is created, so a template has none, and a
     * template for such an index is no obstacle either.
     */
    public void testMissingNameMatchingTimeSeriesTemplateIsEligible() {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of("metrics-*"))
            .template(Template.builder().settings(Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        assertPreBuilt(project, "metrics-logs-123", true);
    }

    public void testTimeSeriesIndexWithDimensionsIsEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                    .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "host")
            )
            .build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build(), true);
    }

    public void testTimeSeriesDataStreamWithDimensionsIsEligible() {
        IndexMetadata backing = IndexMetadata.builder(".ds-metrics-000001")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                    .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "host")
            )
            .build();
        DataStream ds = DataStream.builder("metrics", List.of(backing.getIndex())).build();
        assertPreBuilt(ProjectMetadata.builder(randomProjectIdOrDefault()).put(backing, true).put(ds).build(), "metrics", true);
    }

    /**
     * A time series index that only has a routing path is routed on the fields of the source, which a batch cannot do yet: the bulk
     * has no batch routing for it. Refusing it here says so, instead of the write failing for every row.
     */
    public void testTimeSeriesIndexWithOnlyARoutingPathIsNotEligible() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                    .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "host")
            )
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, true).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(true, project, "dest")
        );
        assertThat(e.getMessage(), containsString("route from _source"));
    }

    public void testMissingNameMatchingTemplateWithOnlyARoutingPathIsNotEligible() {
        assertTemplateDestinationRejected(
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "host"),
            "route from _source"
        );
    }

    /** The node re-checks the destination before it writes, and a template that still describes it must not read as a change. */
    public void testNodeAcceptsMissingNameMatchingEligibleTemplate() {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder().indexPatterns(List.of("metrics-*")).build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        IntoPageWriter.Factory.requireBatchDestinationUnchanged(true, project, "metrics-logs-123");
    }

    private static void assertTemplateDestinationRejected(Settings.Builder settings, String reason) {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of("metrics-*"))
            .template(Template.builder().settings(settings))
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put("my-template", template).build();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> IntoPageWriter.Factory.requireBatchDestination(true, project, "metrics-logs-123")
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString(reason));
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
        try (BytesRefBlock.Builder host = blockFactory.newBytesRefBlockBuilder(hosts.length)) {
            for (String value : hosts) {
                host.appendBytesRef(new BytesRef(value));
            }
            return new Page(host.build(), blockFactory.newConstantLongBlockWith(0L, hosts.length));
        }
    }

    private Page widePage() {
        byte[] value = new byte[Operator.TARGET_PAGE_SIZE];
        Arrays.fill(value, (byte) 'a');
        return page(new String(value, StandardCharsets.UTF_8));
    }
}
