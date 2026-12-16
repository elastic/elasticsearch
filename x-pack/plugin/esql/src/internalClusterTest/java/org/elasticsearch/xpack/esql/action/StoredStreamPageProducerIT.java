/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.StoredRead;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamDeleter;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamWriter;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_BYTES;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_FAILURE;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.TransportReadStreamPagesActionIT.waitingReaders;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests {@code StoredStreamPageProducer} against the real stream index: it reads a stored stream and publishes its rows to the
 * listener that writes the response, as the stream GET does. The REST route, the owner check and the transport action are not
 * involved, see {@link StreamQueryTestUtils#readStoredStream}. A stream is stored in one of two ways:
 * <ul>
 *   <li>by a real {@code POST /_query/stream} with {@code store: all} ({@link #storeQueryResult}), for a result read in parts and by
 *       concurrent readers, from every node;</li>
 *   <li>by a {@link SystemIndexStreamWriter} that the test drives ({@link #createStream}), for what a query cannot be made to do on
 *       demand: pages of known sizes, and a stream that is running, failed or canceled.</li>
 * </ul>
 * <p>
 * The cluster has several nodes, because a stream is stored in the index: any node can read a stream that another node ran.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 3, numClientNodes = 0)
public class StoredStreamPageProducerIT extends AbstractEsqlIntegTestCase {

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    private BlockFactory pageFactory;
    private String readNode;
    private static final String SOURCE_INDEX = "stream_get_source";
    private static final long NO_LIMIT = GetStreamResultRequest.NO_LIMIT;
    private final List<Writer> writers = new ArrayList<>();
    private final List<Exception> writerFailures = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, StreamId> streamIds = new HashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(PageReadCounter.class);
        return plugins;
    }

    @Before
    public void setUpStreams() throws IOException {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        // The cluster may have dedicated master nodes. A read runs on a data node, as the stream GET does.
        readNode = internalCluster().getRandomDataNodeName();
        pageFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
    }

    @After
    public void tearDownStreams() throws IOException {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        assertThat("the writer must not fail", writerFailures, empty());
        assertThat("every page was released", pageFactory.breaker().getUsed(), equalTo(0L));
    }

    // ---- streams written by the test: reading, limits and resuming

    public void testBasicStreamGet() throws Exception {
        Writer writer = createStream("basic");
        // no page is stored yet: the running status with no rows, not an error
        Read empty = get("basic");
        assertThat(empty.first().get("stream_id"), equalTo(id("basic")));
        assertThat(empty.values(), equalTo(List.of()));
        assertIncomplete(empty, 0);
        // rows are stored while the stream is still running: they come back at once
        writer.append(4).append(3);
        Read running = get("basic");
        assertThat(running.values(), equalTo(range(0, 7)));
        assertIncomplete(running, 7);

        // the stream finishes: the end of the result, from the next offset
        writer.append(5).complete();
        Read end = get("basic", "offset", "7");
        assertThat(end.values(), equalTo(range(7, 12)));
        assertComplete(end);
        // the stored result can be read again, from any offset
        assertThat(get("basic").values(), equalTo(range(0, 12)));
        assertThat(get("basic", "offset", "5", "max_rows", "3").values(), equalTo(range(5, 8)));
    }

    public void testStatusOnlyAndLimits() throws Exception {
        createStream("limits").append(4).append(3).append(5).complete();
        Read statusOnly = get("limits", "max_rows", "0");
        assertThat(statusOnly.values(), equalTo(List.of()));
        assertThat(statusOnly.first().get("stream_id"), equalTo(id("limits")));
        assertThat("status only: complete is about the stream, which has ended", statusOnly.last().get("complete"), equalTo(true));
        assertThat(statusOnly.last(), not(hasKey("next_offset")));
        assertThat(get("limits", "max_bytes", "0").values(), equalTo(List.of()));
        assertThat(get("limits", "max_rows", "5").values(), equalTo(range(0, 5)));
        // max_bytes counts the first line, as it does for the POST, and a response always has its first row
        assertThat(get("limits", "max_bytes", "1b").values(), equalTo(range(0, 1)));
        // the rows [0] to [9] are 4 bytes each: 10 bytes after the first line is reached at the third row
        int firstLine = get("limits", "max_rows", "0").firstLineBytes();
        assertThat(get("limits", "max_bytes", (firstLine + 10) + "b").values(), equalTo(range(0, 3)));
        assertThat(get("limits", "max_rows", "100", "max_bytes", (firstLine + 5) + "b").values(), equalTo(range(0, 2)));
        assertThat(get("limits").values(), equalTo(range(0, 12)));
        // at the end of the result there is nothing left to read
        Read atTheEnd = get("limits", "offset", "12");
        assertThat(atTheEnd.values(), equalTo(List.of()));
        assertComplete(atTheEnd);
    }

    public void testResumeWithAByteLimitReadsEveryRowOnce() throws Exception {
        createStream("resume-bytes").appendPages(10, 25).complete();
        int firstLine = get("resume-bytes", "max_rows", "0").firstLineBytes();
        List<Long> all = readAll(offset -> {
            // about ten rows after the first line, whatever page they are in
            Read read = get("resume-bytes", "offset", Long.toString(offset), "max_bytes", (firstLine + 40) + "b");
            assertThat("every response makes progress", read.values().size(), greaterThan(0));
            return read;
        });
        assertThat(all, equalTo(range(0, 250)));
    }

    public void testALargeResultIsReadInBatches() throws Exception {
        int batches = 3;
        createStream("large").appendPages(batches, DEFAULT_MAX_BATCH_ROWS).complete();
        awaitStored();
        PageReadCounter.reads.set(0);

        Read read = get("large");

        long rows = (long) batches * DEFAULT_MAX_BATCH_ROWS;
        assertThat(read.values(), equalTo(range(0, rows)));
        assertComplete(read);
        assertThat("one read for each page", PageReadCounter.reads.get(), equalTo(batches));
    }

    // ---- streams stored by POST /_query/stream

    public void testResumeWithARowLimitReadsEveryRowOnce() throws Exception {
        int docCount = between(200, 600);
        String streamId = storeQueryResult(docCount).streamId();
        List<Long> all = readAll(
            offset -> getFrom(readNode, streamId, "offset", Long.toString(offset), "max_rows", Integer.toString(randomIntBetween(1, 50)))
        );
        assertThat(all, equalTo(range(0, docCount)));
    }

    public void testAStreamThatPostStoredCanBeReadFromAnyNode() throws Exception {
        int docCount = between(100, 500);
        Stored stored = storeQueryResult(docCount);

        for (String node : internalCluster().getNodeNames()) {
            Read read = getFrom(node, stored.streamId());

            assertThat(
                "the header is the one of the POST, with the same stream id",
                read.first().get("stream_id"),
                equalTo(stored.streamId())
            );
            assertThat(read.first().get("columns"), equalTo(stored.header().get("columns")));
            assertThat("a read from [" + node + "]", read.values(), equalTo(range(0, docCount)));
            assertThat(read.last().get("status"), equalTo(200));
            assertThat(read.last().get("is_partial"), equalTo(false));
            assertComplete(read);
            assertThat(read.last(), not(hasKey("error")));
        }
    }

    public void testConcurrentGetsOfOneStream() throws Exception {
        int docCount = between(200, 600);
        String streamId = storeQueryResult(docCount).streamId();
        int clients = 8;
        // chosen here: the random context of the test belongs to this thread
        List<Long> offsets = new ArrayList<>();
        List<String> nodes = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            offsets.add(randomLongBetween(0, docCount));
            nodes.add(randomFrom(internalCluster().getNodeNames()));
        }
        try (ExecutorService executor = Executors.newFixedThreadPool(clients)) {
            List<Future<Read>> reads = new ArrayList<>();
            for (int i = 0; i < clients; i++) {
                String node = nodes.get(i);
                long offset = offsets.get(i);
                reads.add(executor.submit(() -> getFrom(node, streamId, "offset", Long.toString(offset))));
            }
            for (int i = 0; i < clients; i++) {
                Read read = reads.get(i).get(30, TimeUnit.SECONDS);
                assertThat(
                    "a read from [" + nodes.get(i) + "] at offset [" + offsets.get(i) + "] of [" + docCount + "] ended with " + read.last(),
                    read.values(),
                    equalTo(range(offsets.get(i), docCount))
                );
            }
        }
    }

    // ---- streams that are running, failed or canceled

    public void testAStreamThatIsStillRunning() throws Exception {
        createStream("running", Instant.now().plusSeconds(3600), List.of("a warning")).append(10);
        Read read = get("running", "offset", "5");
        assertThat("the rows stored so far, from the offset", read.values(), equalTo(range(5, 10)));
        assertThat(read.last().get("status"), equalTo(200));
        assertThat("a stream that is running has no time yet", read.last().get("took"), equalTo(0));
        assertIncomplete(read, 10);
        assertThat("the warnings stored so far are reported", read.last().get("warnings"), equalTo(List.of("a warning")));
    }

    public void testAReadReturnsAsSoonAsMaxRowsAreStored() throws Exception {
        Writer writer = createStream("max-rows");
        awaitStored();
        PageReadCounter.reads.set(0);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Read> read = executor.submit(() -> readWhileWaiting("max-rows", 0, 5, TimeValue.timeValueMinutes(1)));
            assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

            writer.append(3);
            assertBusy(() -> assertThat(PageReadCounter.reads.get(), greaterThanOrEqualTo(2)));
            writer.append(3);

            Read result = read.get(30, TimeUnit.SECONDS);
            assertThat(result.values(), equalTo(range(0, 5)));
            assertIncomplete(result, 5);
        }
    }

    public void testAReadReturnsTheStoredRowsOnceTheWaitTimeoutIsReached() throws Exception {
        Writer writer = createStream("wait-timeout");
        awaitStored();
        writer.append(3);
        String id = id("wait-timeout");
        assertBusy(() -> assertTrue(client().prepareGet(INDEX, id + "_0").setRouting(id).get().isExists()));
        TimeValue waitTimeout = TimeValue.timeValueSeconds(2);

        long start = System.nanoTime();
        Read read = readWhileWaiting("wait-timeout", 0, NO_LIMIT, waitTimeout);

        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), greaterThanOrEqualTo(waitTimeout.millis() - 500));
        assertThat(read.values(), equalTo(range(0, 3)));
        assertIncomplete(read, 3);
    }

    public void testAReadWaitsUntilTheStreamCompletes() throws Exception {
        Writer writer = createStream("until-complete").append(3);
        awaitStored();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Read> read = executor.submit(
                () -> readWhileWaiting("until-complete", 0, NO_LIMIT, GetStreamResultRequest.MAX_WAIT_TIMEOUT)
            );
            assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

            writer.append(2).complete();

            Read result = read.get(30, TimeUnit.SECONDS);
            assertThat(result.values(), equalTo(range(0, 5)));
            assertComplete(result);
        }
    }

    public void testAReadWithoutAWaitTimeoutWaitsForTheDefault() throws Exception {
        Writer writer = createStream("default-wait");
        awaitStored();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Read> read = executor.submit(() -> readWhileWaiting("default-wait", 0, NO_LIMIT, null));
            assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

            writer.append(3).complete();

            Read result = read.get(30, TimeUnit.SECONDS);
            assertThat(result.values(), equalTo(range(0, 3)));
            assertComplete(result);
        }
    }

    public void testAZeroWaitTimeoutRefreshesToFindStoredRows() throws Exception {
        Writer writer = createStream("zero-wait");
        awaitStored();
        writer.append(3);
        String id = id("zero-wait");
        assertBusy(() -> assertTrue(client().prepareGet(INDEX, id + "_0").setRouting(id).get().isExists()));

        Read read = readWhileWaiting("zero-wait", 0, NO_LIMIT, TimeValue.ZERO);

        assertThat(read.values(), equalTo(range(0, 3)));
        assertIncomplete(read, 3);
    }

    public void testAReadWaitsForTheEndOfARunningStream() throws Exception {
        Writer writer = createStream("waits-for-end").append(3);
        awaitStored();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Read> read = executor.submit(() -> readWhileWaiting("waits-for-end", 3, NO_LIMIT, TimeValue.timeValueMinutes(1)));
            assertBusy(() -> assertThat(waitingReaders(), equalTo(1)));

            writer.complete();

            Read result = read.get(30, TimeUnit.SECONDS);
            assertThat(result.values(), equalTo(List.of()));
            assertComplete(result);
        }
    }

    public void testFailedStream() throws Exception {
        createStream("failed").append(4).fail(new IllegalStateException("boom"));
        Read read = get("failed");
        assertThat(read.values(), equalTo(range(0, 4)));
        assertFailure(read, 500, 4, "boom");
        // nothing left to read at the offset: still a success, and the response is the first line and the last line
        Read atTheEnd = get("failed", "offset", "4");
        assertThat(atTheEnd.values(), equalTo(List.of()));
        assertFailure(atTheEnd, 500, 4, "boom");
    }

    public void testFailedStreamKeepsTheStatusOfTheFailure() throws Exception {
        createStream("bad-request").append(2).fail(new IllegalArgumentException("bad"));
        assertFailure(get("bad-request"), 400, 2, "bad");
        assertFailure(get("bad-request", "offset", "2"), 400, 2, "bad");
    }

    /** The last line reports the stored failure with the type it had when the POST reported it, not the type of a wrapper. */
    public void testFailedStreamKeepsTheTypeOfTheFailure() throws Exception {
        createStream("typed").append(2).fail(new IllegalArgumentException("bad"));
        Map<?, ?> error = (Map<?, ?>) get("typed").last().get("error");
        assertThat("the error: " + error, error.get("type"), equalTo("illegal_argument_exception"));
        Map<?, ?> rootCause = (Map<?, ?>) ((List<?>) error.get("root_cause")).getFirst();
        assertThat("the root cause: " + rootCause, rootCause.get("type"), equalTo("illegal_argument_exception"));
    }

    public void testACanceledStreamReportsTheCancellation() throws Exception {
        createStream("canceled").append(3).cancel();
        Read read = get("canceled");
        assertThat(read.values(), equalTo(range(0, 3)));
        assertThat(read.last().get("complete"), equalTo(false));
        assertThat(read.last(), hasKey("error"));
    }

    // ---- reads that fail

    public void testAnOffsetPastTheEndOfTheResultIsRejected() throws Exception {
        createStream("short").append(5).complete();

        StoredRead read = getRaw(readNode, id("short"), "offset", "6");

        assertThat(read.status(), equalTo(400));
        assertThat(String.join("\n", read.lines()), containsString("offset [6] is beyond the end of the result [5]"));
        // the end itself is a valid offset: there is nothing left to read
        assertThat(get("short", "offset", "5").values(), equalTo(List.of()));
    }

    public void testAReadOfACancelledTaskFails() throws Exception {
        createStream("cancelled").append(5).complete();
        awaitStored();

        StoredRead read = readStored(readNode, id("cancelled"), null, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, true);

        assertThat(read.status(), equalTo(400));
        assertThat(String.join("\n", read.lines()), containsString("cancelled"));
    }

    /**
     * The pages of a stream are documents of the same index as its metadata, with the id {@code <stream id>_<seq>} and routed by the
     * stream id. A get of such an id reads the page document when the id, used as the routing, lands on the shard of the stream. It is
     * not a stream, so the reader must find no metadata for it.
     */
    public void testTheIdOfAPageDocumentIsNotAStream() throws Exception {
        // enough pages for some of their ids to route to the shard of the stream, whatever the number of shards is
        int pages = 100;
        createStream("pages").appendPages(pages, 1).complete().awaitStored();

        List<String> reachable = new ArrayList<>();
        for (int seq = 0; seq < pages; seq++) {
            String pageId = id("pages") + "_" + seq;
            if (client().prepareGet(INDEX, pageId).setRouting(pageId).get().isExists()) {
                reachable.add(pageId);
            }
        }
        assertThat("some page document must be readable by its own id for this test to mean anything", reachable, not(empty()));

        SystemIndexStreamReader reader = new SystemIndexStreamReader(
            EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client(), ProjectId.DEFAULT)
        );
        for (String pageId : reachable) {
            PlainActionFuture<StreamMetadata> metadata = new PlainActionFuture<>();
            reader.getStreamMetadata(pageId, metadata);
            expectThrows(ResourceNotFoundException.class, "the id of a page document [" + pageId + "]", metadata::actionGet);
        }
    }

    // ---- reads of a stream whose stored rows do not match what the read asks for or what its metadata says

    public void testAReadBelowTheFirstStoredRowOfAnOverflowStreamIsRejected() throws Exception {
        // As the POST stores a stream with store: overflow when its limit is in the fourth page: the first three pages, 60 rows,
        // were sent to the client and never stored, and the pages from the fourth on are stored from seq 0 with their own offset.
        Writer writer = createStream("overflow");
        writer.rows = 60;
        writer.append(40).complete();
        String id = id("overflow");
        assertThat("from the first stored row", getFrom(readNode, id, "offset", "60").values(), equalTo(range(60, 100)));
        StoredRead raw = getRaw(readNode, id, "offset", "0");
        // validate IllegalArgumentException in addPages
        assertThat(raw.status(), equalTo(400));
        assertThat(String.join("\n", raw.lines()), containsString("the rows from [0] to [60] of the stream are not stored"));
        // a row inside the stored pages is read as usual
        assertThat(getFrom(readNode, id, "offset", "75").values(), equalTo(range(75, 100)));
    }

    public void testAFailedStreamIsNotReportedAsFailedBeforeItsRowsAreReadable() throws Exception {
        Writer writer = createStream("gap").append(4);
        awaitStored();
        // 6 more rows are stored, and then the final status, without the refresh that the writer makes with it
        writer.append(6);
        String id = id("gap");
        assertBusy(() -> assertTrue(client().prepareGet(INDEX, id + "_1").setRouting(id).get().isExists()));
        rewriteMetadata(id, source -> source.put(STREAM_STATUS, "FAILED"), false);

        Read read = read(readStored(readNode, id, null, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));

        assertThat("the rows that a search sees", read.values(), equalTo(range(0, 4)));
        assertThat(
            "6 more rows are stored, so the last line must not report the failure yet: " + read.last(),
            read.last(),
            not(hasKey("error"))
        );
        assertIncomplete(read, 4);

        // once the rows are visible, the client that comes back gets them, and then the failure
        indicesAdmin().prepareRefresh(INDEX).get();
        writer.status = StreamMetadata.Status.FAILED;
        Read rest = getFrom(readNode, id, "offset", "4");
        assertThat(rest.values(), equalTo(range(4, 10)));
        assertThat(rest.last(), hasKey("error"));
    }

    public void testAStoredFailureWithAStatusCodeThisNodeDoesNotKnow() throws Exception {
        createStream("status").append(2).fail(new IllegalStateException("boom"));
        awaitStored();
        String id = id("status");
        rewriteMetadata(id, source -> source.put(STREAM_FAILURE, "{\"type\":\"t\",\"reason\":\"boom\",\"status\":799}"), true);

        Read read = read(getRaw(readNode, id));

        assertThat(read.values(), equalTo(range(0, 2)));
        // a code that is not known is reported as an internal error
        assertFailure(read, 500, 2, "boom");
        // with no row to read too, when nothing was sent before the last line
        Read atTheEnd = getFrom(readNode, id, "offset", "2");
        assertThat(atTheEnd.values(), equalTo(List.of()));
        assertFailure(atTheEnd, 500, 2, "boom");
    }

    // ---- a row limit that ends exactly at the last stored row

    public void testARowLimitThatEndsAtTheLastRowOfAFailedStreamReportsTheFailure() throws Exception {
        createStream("failed-at-limit").append(2).append(2).fail(new IllegalStateException("boom"));

        Read truncated = get("failed-at-limit", "max_rows", "3");
        assertThat(truncated.values(), equalTo(range(0, 3)));
        assertThat("a row is left, so the failure is not reported yet", truncated.last(), not(hasKey("error")));

        Read read = get("failed-at-limit", "max_rows", "4");
        assertThat(read.values(), equalTo(range(0, 4)));
        assertFailure(read, 500, 4, "boom");
    }

    public void testAStreamThatCompletesAfterItWasFoundIsReportedAsComplete() throws Exception {
        Writer writer = createStream("ends").append(2).append(2);
        awaitStored();
        String id = id("ends");
        StreamMetadata foundRunning = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id);
        assertThat(foundRunning.status(), equalTo(StreamMetadata.Status.RUNNING));
        writer.complete();
        awaitStored();

        Read all = read(readStored(readNode, id, foundRunning, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));
        assertThat(all.values(), equalTo(range(0, 4)));
        assertThat("without a limit: " + all.last(), all.last().get("complete"), equalTo(true));

        Read limited = read(readStored(readNode, id, foundRunning, 0, 4, NO_LIMIT, TimeValue.ZERO, false));
        assertThat(limited.values(), equalTo(range(0, 4)));
        assertThat("with a limit that ends at the last row: " + limited.last(), limited.last().get("complete"), equalTo(true));
        assertThat(limited.last(), not(hasKey("next_offset")));
    }

    // ---- a stream that is deleted after it was found, before or during the read

    public void testAStreamDeletedAfterItWasFoundIsNotReadAsComplete() throws Exception {
        createStream("deleted").append(3).append(3).complete();
        awaitStored();
        StreamMetadata found = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id("deleted"));
        assertThat(found.status(), equalTo(StreamMetadata.Status.COMPLETE));
        deleteStream("deleted");
        indicesAdmin().prepareRefresh(INDEX).get();

        Read read = read(readStored(readNode, id("deleted"), found, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));

        assertThat(read.values(), empty());
        assertThat("the last line: " + read.last(), read.last().get("status"), equalTo(200));
        assertThat("the last line: " + read.last(), read.last(), not(hasKey("error")));
        assertIncomplete(read, 0);
    }

    public void testAStreamDeletedInPartAfterItWasFoundReturnsNoRows() throws Exception {
        createStream("deleted-part").append(3).append(3).append(3).append(3).complete();
        awaitStored();
        String id = id("deleted-part");
        StreamMetadata found = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id);
        assertThat(found.status(), equalTo(StreamMetadata.Status.COMPLETE));
        Client store = new OriginSettingClient(client(), ESQL_ORIGIN);
        store.prepareDelete(INDEX, id).setRouting(id).get();
        store.prepareDelete(INDEX, id + "_0").setRouting(id).get();
        store.prepareDelete(INDEX, id + "_1").setRouting(id).get();
        writers.clear();
        indicesAdmin().prepareRefresh(INDEX).get();

        Read read = read(readStored(readNode, id, found, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));

        assertThat(read.values(), empty());
        assertThat("the last line: " + read.last(), read.last(), not(hasKey("error")));
        assertIncomplete(read, 0);
    }

    public void testAStreamDeletedWithoutARefreshIsStillReadWhole() throws Exception {
        createStream("deleted-unseen").append(3).append(3).complete();
        awaitStored();
        StreamMetadata found = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id("deleted-unseen"));
        assertThat(found.status(), equalTo(StreamMetadata.Status.COMPLETE));
        deleteStream("deleted-unseen");

        Read read = read(readStored(readNode, id("deleted-unseen"), found, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));

        assertThat(read.values(), equalTo(range(0, 6)));
        assertThat("the last line: " + read.last(), read.last(), not(hasKey("error")));
        assertComplete(read);
    }

    public void testAStreamThatEndedAndWasDeletedAfterItWasFoundRunning() throws Exception {
        Writer writer = createStream("deleted-running").append(3).append(3);
        awaitStored();
        String id = id("deleted-running");
        StreamQueryTestUtils.awaitMetadataStatus(client(), id, StreamMetadata.Status.RUNNING);
        StreamMetadata foundRunning = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id);
        writer.complete();
        awaitStored();
        deleteStream("deleted-running");

        Read unseen = read(readStored(readNode, id, foundRunning, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));
        int nextOffset = ((Number) unseen.last().get("next_offset")).intValue();
        assertThat("the last line: " + unseen.last(), unseen.values(), equalTo(range(0, nextOffset)));
        assertFailure(unseen, 404, nextOffset, id);

        indicesAdmin().prepareRefresh(INDEX).get();
        Read seen = read(readStored(readNode, id, foundRunning, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));
        assertThat(seen.values(), empty());
        assertThat("the last line: " + seen.last(), seen.last(), not(hasKey("error")));
        assertIncomplete(seen, 0);
    }

    public void testAFailedStreamDeletedAfterItWasFoundDoesNotReportItsFailure() throws Exception {
        createStream("deleted-failed").append(3).append(3).fail(new IllegalStateException("boom"));
        awaitStored();
        StreamMetadata found = StreamQueryTestUtils.readStreamMetadata(internalCluster().client(readNode), id("deleted-failed"));
        assertThat(found.status(), equalTo(StreamMetadata.Status.FAILED));
        deleteStream("deleted-failed");
        indicesAdmin().prepareRefresh(INDEX).get();

        Read read = read(readStored(readNode, id("deleted-failed"), found, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO, false));

        assertThat(read.values(), empty());
        assertThat("the last line: " + read.last(), read.last(), not(hasKey("error")));
        assertIncomplete(read, 0);
    }

    public void testAStreamDeletedBetweenTwoReadsEndsAsNotComplete() throws Exception {
        createStream("deleted-between").append(600).append(600).complete();
        awaitStored();
        ManualRead read = new ManualRead(id("deleted-between"));
        read.subscription.request(1);
        assertBusy(() -> assertThat("the first page was delivered", read.rows.get(), equalTo(600)));
        read.holdReads = true;
        read.subscription.request(1);
        assertBusy(() -> assertNotNull("the read of the second page is under way", read.heldRead.get()));

        deleteStream("deleted-between");
        indicesAdmin().prepareRefresh(INDEX).get();
        read.heldRead.get().run();

        assertBusy(() -> assertThat("the read ended", read.completions, hasSize(1)));
        assertThat("the action completed as a success", read.completions, equalTo(List.of(ActionResponse.Empty.INSTANCE)));
        assertThat(read.rows.get(), equalTo(600));
        assertThat(read.error.get(), nullValue());
        assertThat("the last line: " + read.publisher.footer(), read.publisher.footer().status(), equalTo(200));
        assertThat("the last line: " + read.publisher.footer(), read.publisher.footer().error(), nullValue());
        assertFalse("rows are missing, so the read is not complete", read.complete.getAsBoolean());
    }

    // ---- a task that is cancelled after the read started

    public void testACancelWhileTheReadWaitsForDemandEndsTheStream() throws Exception {
        createStream("cancel-waiting").append(3).append(3).complete();
        awaitStored();
        ManualRead read = new ManualRead(id("cancel-waiting"));
        assertThat("the subscriber asked for nothing, so nothing is read", read.reads.get(), equalTo(0));

        TaskCancelHelper.cancel(read.task, "test");

        assertThat("the stream ends without more demand", read.error.get(), instanceOf(TaskCancelledException.class));
        assertThat(read.completions, hasSize(1));
        assertThat(read.completions.getFirst(), instanceOf(TaskCancelledException.class));
        assertThat("a cancelled read must not start reading", read.reads.get(), equalTo(0));
        assertThat(read.rows.get(), equalTo(0));
    }

    public void testACancelWhileAPageReadIsInFlightReleasesItsPages() throws Exception {
        createStream("cancel-reading").append(3).append(3).complete();
        awaitStored();
        ManualRead read = new ManualRead(id("cancel-reading"));
        read.holdReads = true;
        read.subscription.request(1);
        assertThat("the read of the first batch is under way", read.reads.get(), equalTo(1));

        TaskCancelHelper.cancel(read.task, "test");

        assertThat("the stream ends without waiting for the read", read.error.get(), instanceOf(TaskCancelledException.class));
        assertThat("the action waits for its read", read.completions, empty());

        read.heldRead.get().run();
        safeAwait(read.readReturned);
        assertThat("the pages of the late read were released", pageFactory.breaker().getUsed(), equalTo(0L));
        assertThat("the action completes once its read returned", read.completions, hasSize(1));
        assertThat(read.completions.getFirst(), instanceOf(TaskCancelledException.class));
        assertThat(read.reads.get(), equalTo(1));
        assertThat(read.rows.get(), equalTo(0));
    }

    /**
     * A cancel and the end of the read race: the task is cancelled while the subscriber is busy with a page, so the error is
     * delivered later, and then the read ends. The last line must be the one of the cancellation, which ended the stream, not the
     * stored failure of the query.
     */
    public void testACancelThatRacesTheEndOfTheReadKeepsItsLastLine() throws Exception {
        Writer writer = createStream("cancel-race").append(3).append(3);
        awaitStored();
        // found running, so the end of the read reads the metadata again, which the test holds
        ManualRead read = new ManualRead(id("cancel-race"));
        writer.fail(new IllegalStateException("boom"));
        awaitStored();
        read.holdMetadataReads = true;
        read.subscription.request(1);
        assertBusy(() -> assertNotNull("the read reached its end and reads the metadata again", read.heldMetadataRead.get()));
        assertThat("the first page was delivered, the second one waits for demand", read.rows.get(), equalTo(3));

        // the subscriber is busy with the second page, on another thread
        read.blockNext = new CountDownLatch(1);
        Thread subscriberThread = new Thread(() -> read.subscription.request(1));
        subscriberThread.start();
        try {
            safeAwait(read.inNext);
            TaskCancelHelper.cancel(read.task, "test");
            assertThat("the error waits for the subscriber", read.error.get(), nullValue());
            // the read ends now, after the cancel
            read.heldMetadataRead.get().run();
            safeAwait(read.metadataReadReturned);

            assertThat(
                "the last line is the one of the cancellation: " + read.publisher.footer(),
                read.publisher.footer().error(),
                instanceOf(TaskCancelledException.class)
            );
        } finally {
            read.blockNext.countDown();
            subscriberThread.join(TimeUnit.SECONDS.toMillis(10));
        }
        assertThat(read.error.get(), instanceOf(TaskCancelledException.class));
        assertThat(read.completions, hasSize(1));
        assertThat(read.completions.getFirst(), instanceOf(TaskCancelledException.class));
    }

    /** A cancel after the read ended changes nothing: the rows that wait for the subscriber are delivered, and then the last line. */
    public void testACancelAfterTheReadEndedStillDeliversItsRows() throws Exception {
        createStream("cancel-late").append(3).append(3).fail(new IllegalStateException("boom"));
        awaitStored();
        ManualRead read = new ManualRead(id("cancel-late"));
        read.subscription.request(1);
        assertBusy(() -> assertThat("the read ended", read.completions, hasSize(1)));
        assertThat("the first page was delivered, the second one waits for demand", read.rows.get(), equalTo(3));

        TaskCancelHelper.cancel(read.task, "test");
        read.subscription.request(2);

        assertThat("the rows that were read are delivered", read.rows.get(), equalTo(6));
        assertThat(read.error.get(), nullValue());
        assertTrue("the stream completed", read.completed);
        assertThat("the last line is the stored failure: " + read.publisher.footer(), read.publisher.footer().status(), equalTo(500));
        assertThat("the action completed once, as a success", read.completions, equalTo(List.of(ActionResponse.Empty.INSTANCE)));
    }

    // ---- warnings

    /** A read cut short by max_rows or max_bytes must not drop the stored warnings. */
    public void testStoredWarningsAreReportedWhenALimitEndsTheRead() throws Exception {
        createStream("warn", Instant.now().plusSeconds(3600), List.of("stored warning")).append(4).append(4).complete();

        assertThat("a full read", get("warn").last().get("warnings"), equalTo(List.of("stored warning")));
        Read byRows = get("warn", "max_rows", "1");
        assertThat(byRows.values(), equalTo(range(0, 1)));
        assertThat("cut short by max_rows: " + byRows.last(), byRows.last().get("warnings"), equalTo(List.of("stored warning")));
        int firstLine = get("warn", "max_rows", "0").firstLineBytes();
        Read byBytes = get("warn", "max_bytes", (firstLine + 5) + "b");
        assertThat(byBytes.values(), equalTo(range(0, 2)));
        assertThat("cut short by max_bytes: " + byBytes.last(), byBytes.last().get("warnings"), equalTo(List.of("stored warning")));
        assertThat("status only", get("warn", "max_rows", "0").last().get("warnings"), equalTo(List.of("stored warning")));
    }

    // ---- helpers

    private Writer createStream(String label) {
        return createStream(label, Instant.now().plusSeconds(3600), List.of());
    }

    private Writer createStream(String label, Instant expiration, List<String> warnings) {
        String node = internalCluster().getRandomDataNodeName();
        Client client = internalCluster().client(node);
        SystemIndexStreamWriter streamWriter = new SystemIndexStreamWriter(
            new OriginSettingClient(client.projectClient(ProjectId.DEFAULT), ESQL_ORIGIN),
            internalCluster().getInstance(EscfBulkService.class, node),
            internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST),
            TransportVersion.current(),
            writerFailures::add
        );
        String id = id(label);
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("n", "long", null));
        streamWriter.createStarted(streamIds.get(label), expiration, ZoneOffset.UTC, columns, Map.of(), warnings);
        Writer writer = new Writer(id, streamWriter);
        writers.add(writer);
        return writer;
    }

    private String id(String label) {
        return streamIds.computeIfAbsent(
            label,
            l -> StreamId.newStreamId(new TaskId(clusterService().localNode().getId(), randomNonNegativeLong()))
        ).encoded();
    }

    private final class Writer {
        final String id;
        private final SystemIndexStreamWriter writer;
        long rows = 0;
        int pages = 0;
        /** The status the metadata document has when everything written so far is stored. */
        private StreamMetadata.Status status = StreamMetadata.Status.RUNNING;
        private int pagesChecked = 0;

        Writer(String id, SystemIndexStreamWriter writer) {
            this.id = id;
            this.writer = writer;
        }

        Writer append(int pageRows) {
            long[] values = new long[pageRows];
            for (int i = 0; i < pageRows; i++) {
                values[i] = rows + i;
            }
            Page page = new Page(pageFactory.newLongArrayVector(values, pageRows).asBlock());
            try {
                writer.appendPage(rows, page);
            } finally {
                page.releaseBlocks();
            }
            rows += pageRows;
            pages++;
            return this;
        }

        Writer appendPages(int pageCount, int pageRows) {
            for (int i = 0; i < pageCount; i++) {
                append(pageRows);
            }
            return this;
        }

        Writer complete() {
            writer.markComplete(false, 5);
            status = StreamMetadata.Status.COMPLETE;
            return this;
        }

        Writer cancel() {
            writer.markCanceled(5);
            status = StreamMetadata.Status.CANCELED;
            return this;
        }

        Writer fail(Exception e) {
            writer.markFailed(5, e);
            status = StreamMetadata.Status.FAILED;
            return this;
        }

        void awaitStored() throws Exception {
            StreamQueryTestUtils.awaitMetadataStatus(client(), id, status);
            assertBusy(() -> {
                for (int seq = pagesChecked; seq < pages; seq++) {
                    String pageId = id + "_" + seq;
                    assertTrue("page [" + pageId + "] must exist", client().prepareGet(INDEX, pageId).setRouting(id).get().isExists());
                }
            });
            pagesChecked = pages;
            // Wait until every replica has started. A replica refreshes once when its recovery ends, so a write or a delete that a
            // test makes without a refresh while the replica still recovers would be visible to a search on it.
            ensureGreen(INDEX);
            indicesAdmin().prepareRefresh(INDEX).get();
        }
    }

    private record Read(int httpStatus, Map<String, Object> first, List<Long> values, Map<String, Object> last, int firstLineBytes) {}

    private Read get(String label, String... params) throws Exception {
        return getFrom(readNode, id(label), params);
    }

    private Read getFrom(String node, String streamId, String... params) throws Exception {
        StoredRead stored = getRaw(node, streamId, params);
        assertThat(stored.status(), equalTo(200));
        return read(stored);
    }

    /**
     * Reads a stored stream on {@code node}. The parameters are pairs of a name and a value: {@code offset}, {@code max_rows} and
     * {@code max_bytes}, which is a number of bytes or a size with a unit.
     */
    private StoredRead getRaw(String node, String streamId, String... params) throws Exception {
        awaitStored();
        long offset = 0;
        long maxRows = NO_LIMIT;
        long maxBytes = NO_LIMIT;
        for (int i = 0; i < params.length; i += 2) {
            switch (params[i]) {
                case "offset" -> offset = Long.parseLong(params[i + 1]);
                case "max_rows" -> maxRows = Long.parseLong(params[i + 1]);
                case "max_bytes" -> maxBytes = ByteSizeValue.parseBytesSizeValue(params[i + 1], "max_bytes").getBytes();
                default -> throw new IllegalArgumentException("unknown parameter [" + params[i] + "]");
            }
        }
        return readStored(node, streamId, null, offset, maxRows, maxBytes, TimeValue.ZERO, false);
    }

    private Read readWhileWaiting(String label, long offset, long maxRows, @Nullable TimeValue waitTimeout) throws IOException {
        return read(readStored(readNode, id(label), null, offset, maxRows, NO_LIMIT, waitTimeout, false));
    }

    /**
     * Reads a stored stream on {@code node} as it is now, without waiting for what the writers of the test stored.
     *
     * @param metadata the metadata the producer starts from, or {@code null} to read it now
     */
    private StoredRead readStored(
        String node,
        String streamId,
        @Nullable StreamMetadata metadata,
        long offset,
        long maxRows,
        long maxBytes,
        @Nullable TimeValue waitTimeout,
        boolean cancelBefore
    ) throws IOException {
        Client client = internalCluster().client(node);
        return StreamQueryTestUtils.readStoredStream(
            client,
            internalCluster().getInstance(BlockFactoryProvider.class, node).blockFactory(),
            metadata == null ? StreamQueryTestUtils.readStreamMetadata(client, streamId) : metadata,
            streamId,
            offset,
            maxRows,
            maxBytes,
            waitTimeout,
            cancelBefore
        );
    }

    /** Parses an NDJSON body: the first line, the rows, and the last line. A response with no rows is the first and the last line. */
    private static Read read(StoredRead stored) throws IOException {
        List<String> lines = stored.lines();
        List<Long> values = new ArrayList<>();
        for (int i = 1; i < lines.size() - 1; i++) {
            try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, lines.get(i))) {
                values.add(((Number) parser.list().get(0)).longValue());
            }
        }
        // the first line and its newline
        return new Read(
            stored.status(),
            parse(lines.getFirst()),
            values,
            parse(lines.getLast()),
            lines.getFirst().getBytes(StandardCharsets.UTF_8).length + 1
        );
    }

    private static Map<String, Object> parse(String line) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, line)) {
            return parser.map();
        }
    }

    private static void assertComplete(Read read) {
        assertThat("the last line: " + read.last(), read.last().get("complete"), equalTo(true));
        assertThat("the last line: " + read.last(), read.last(), not(hasKey("next_offset")));
    }

    private static void assertIncomplete(Read read, long nextOffset) {
        assertThat("the last line: " + read.last(), read.last().get("complete"), equalTo(false));
        assertThat("the last line: " + read.last(), ((Number) read.last().get("next_offset")).longValue(), equalTo(nextOffset));
    }

    private static List<Long> range(long from, long to) {
        return LongStream.range(from, to).boxed().toList();
    }

    /** Reads a stream to its end, each read from the {@code next_offset} of the one before, and returns the rows of every read. */
    private static List<Long> readAll(CheckedFunction<Long, Read, Exception> readFrom) throws Exception {
        List<Long> all = new ArrayList<>();
        long offset = 0;
        boolean complete = false;
        for (int calls = 0; complete == false; calls++) {
            assertThat("the reads must reach the end", calls, lessThan(1000));
            Read read = readFrom.apply(offset);
            all.addAll(read.values());
            complete = (boolean) read.last().get("complete");
            if (complete == false) {
                offset = ((Number) read.last().get("next_offset")).longValue();
            }
        }
        return all;
    }

    private void awaitStored() throws Exception {
        for (Writer writer : writers) {
            writer.awaitStored();
        }
    }

    public static class PageReadCounter extends Plugin implements ActionPlugin {
        static final AtomicInteger reads = new AtomicInteger();

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter.Simple() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                protected boolean apply(String action, ActionRequest request, ActionListener<?> listener) {
                    if (action.equals(TransportReadStreamPagesAction.NAME)) {
                        reads.incrementAndGet();
                    }
                    return true;
                }
            });
        }
    }

    private record Stored(String streamId, Map<String, Object> header) {}

    private Stored storeQueryResult(int docCount) throws Exception {
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        String postNode = randomFrom(internalCluster().getNodeNames());
        Client postClient = internalCluster().client(postNode);
        List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
            postClient,
            postClient,
            internalCluster().getInstance(EscfBulkService.class, postNode),
            internalCluster().getInstance(CircuitBreakerService.class, postNode).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | SORT value | KEEP value | LIMIT " + docCount),
            new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT)
        );
        Map<String, Object> header = parse(lines.getFirst());
        String streamId = (String) header.get("stream_id");
        assertNotNull("the first line must carry the stream id", streamId);
        StreamQueryTestUtils.awaitMetadataStatus(client(), streamId, StreamMetadata.Status.COMPLETE);
        assertBusy(() -> assertThat(getFrom(readNode, streamId, "max_rows", "1").values(), hasSize(1)));
        return new Stored(streamId, header);
    }

    private static void assertFailure(Read read, int status, int nextOffset, String reason) {
        assertThat("the GET itself succeeded", read.httpStatus(), equalTo(200));
        assertThat("the failure of the stream is not the status of the GET", read.httpStatus(), not(equalTo(status)));
        assertThat(read.last().get("status"), equalTo(status));
        assertIncomplete(read, nextOffset);
        assertThat(((Map<?, ?>) read.last().get("error")).get("reason"), equalTo(reason));
    }

    private void rewriteMetadata(String streamId, Consumer<Map<String, Object>> change, boolean refresh) {
        Client store = new OriginSettingClient(client(), ESQL_ORIGIN);
        Map<String, Object> source = new HashMap<>(store.prepareGet(INDEX, streamId).setRouting(streamId).get().getSourceAsMap());
        change.accept(source);
        store.prepareIndex(INDEX)
            .setId(streamId)
            .setRouting(streamId)
            .setSource(source)
            .setRefreshPolicy(refresh ? WriteRequest.RefreshPolicy.IMMEDIATE : WriteRequest.RefreshPolicy.NONE)
            .get();
    }

    private void deleteStream(String label) {
        Client store = EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client(), ProjectId.DEFAULT);
        PlainActionFuture<Boolean> deleted = new PlainActionFuture<>();
        new SystemIndexStreamDeleter(store).delete(StreamQueryTestUtils.readStreamMetadata(client(), id(label)), false, deleted);
        assertTrue("the stream was deleted", safeGet(deleted));
        // awaitStored() expects the metadata of every stream it knows
        writers.removeIf(writer -> writer.id.equals(id(label)));
    }

    /**
     * A read that the test drives by hand, to end it at a chosen moment: the subscriber asks for pages only when the test does, and a read
     * of pages or of the metadata can be held before it is sent. The reader is the real one, which only delays its reads. The pages are
     * decoded with the block factory of the test, so a page that is not released is seen.
     */
    private final class ManualRead implements Flow.Subscriber<Page> {
        final CancellableTask task = new CancellableTask(1, "test", "test", "read of a stored stream", TaskId.EMPTY_TASK_ID, Map.of());
        /** How the action completed, each time it did: the failure, or the response of a success. */
        final List<Object> completions = Collections.synchronizedList(new ArrayList<>());
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicInteger rows = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();
        final AtomicReference<Runnable> heldRead = new AtomicReference<>();
        final CountDownLatch readReturned = new CountDownLatch(1);
        final AtomicReference<Runnable> heldMetadataRead = new AtomicReference<>();
        final CountDownLatch metadataReadReturned = new CountDownLatch(1);
        final CountDownLatch inNext = new CountDownLatch(1);
        volatile boolean holdReads;
        volatile boolean holdMetadataReads;
        /** When set, {@code onNext} counts down {@link #inNext} and waits for it. */
        volatile CountDownLatch blockNext;
        volatile boolean completed;
        volatile Flow.Subscription subscription;
        volatile PageStreamPublisher publisher;
        volatile BooleanSupplier complete;

        ManualRead(String streamId) {
            Client client = internalCluster().client(readNode);
            SystemIndexStreamReader reader = new SystemIndexStreamReader(
                EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, ProjectId.DEFAULT)
            ) {
                @Override
                public void getStreamPages(
                    TransportReadStreamPagesAction.Request request,
                    ActionListener<TransportReadStreamPagesAction.Response> listener
                ) {
                    reads.incrementAndGet();
                    Runnable read = () -> super.getStreamPages(request, ActionListener.runAfter(listener, readReturned::countDown));
                    if (holdReads) {
                        heldRead.set(read);
                    } else {
                        read.run();
                    }
                }

                @Override
                public void getStreamMetadata(String streamId, ActionListener<StreamMetadata> listener) {
                    Runnable read = () -> super.getStreamMetadata(
                        streamId,
                        ActionListener.runAfter(listener, metadataReadReturned::countDown)
                    );
                    if (holdMetadataReads) {
                        heldMetadataRead.set(read);
                    } else {
                        read.run();
                    }
                }
            };
            GetStreamResultRequest request = new GetStreamResultRequest(streamId, 0, NO_LIMIT, NO_LIMIT, TimeValue.ZERO)
                .withResultStreamListener(ActionListener.wrap(stream -> {
                    publisher = stream.publisher();
                    complete = stream.complete();
                    publisher.subscribe(this);
                }, completions::add));
            new StoredStreamPageProducer(
                task,
                request,
                StreamQueryTestUtils.readStreamMetadata(client, streamId),
                reader,
                pageFactory,
                ActionListener.wrap(completions::add, completions::add),
                DEFAULT_MAX_BATCH_ROWS,
                DEFAULT_MAX_BATCH_BYTES,
                client.threadPool()::relativeTimeInMillis
            ).start();
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(Page page) {
            rows.addAndGet(page.getPositionCount());
            page.releaseBlocks();
            CountDownLatch block = blockNext;
            if (block != null) {
                inNext.countDown();
                safeAwait(block);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            error.set(throwable);
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }
}
