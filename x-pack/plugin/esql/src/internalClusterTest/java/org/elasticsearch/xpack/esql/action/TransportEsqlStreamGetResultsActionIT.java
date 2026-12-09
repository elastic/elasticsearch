/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.Cancellable;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.ResponseListener;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlStreamGetResultsAction;
import org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesAction;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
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
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Tests {@code GET /_query/stream/{id}} over HTTP on a cluster without security: the REST handler, the transport action and the
 * response a client gets. How a stored stream is read (offsets, limits, batches) is tested in {@code StoredStreamPageProducerIT}, and
 * the GET on a cluster with security in {@code EsqlStreamSecurityIT}.
 * <p>
 * A stream is stored in one of two ways:
 * <ul>
 *   <li>{@link #storeQueryResult}: a real {@code POST /_query/stream} with {@code store: all};</li>
 *   <li>{@link #createStream}: a {@link SystemIndexStreamWriter} that the test drives.</li>
 * </ul>
 * The cluster has three data nodes, so that a stream can be read from a node that did not run it.
 * <p>
 * TODO (follow-up): {@code wait_timeout} is accepted but not honored, so a read never waits for rows. When it is honored, test rows
 *  that arrive and a stream that completes during a wait, and a client that disconnects while it waits.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 3, numClientNodes = 0)
public class TransportEsqlStreamGetResultsActionIT extends AbstractEsqlIntegTestCase {

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    private BlockFactory pageFactory;
    private final Map<String, RestClient> restClients = new HashMap<>();
    private String httpNode;
    private static final String SOURCE_INDEX = "stream_get_source";
    private final List<Writer> writers = new ArrayList<>();
    private final List<Exception> writerFailures = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, StreamId> streamIds = new HashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(PageReads.class);
        return plugins;
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Before
    public void setUpStreams() throws IOException {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        httpNode = internalCluster().getRandomNodeName();
        PageReads.count.set(0);
        PageReads.hold = false;
        PageReads.held.set(null);
        pageFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
    }

    @After
    public void tearDownStreams() throws IOException {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        for (RestClient restClient : restClients.values()) {
            restClient.close();
        }
        assertThat("the writer must not fail", writerFailures, empty());
        assertThat("every page was released", pageFactory.breaker().getUsed(), equalTo(0L));
    }

    // ---- reading a stream

    public void testBasicStreamGet() throws Exception {
        Writer writer = createStream("basic");
        // no page is stored yet: a short wait_timeout returns the running status with no rows, not an error
        Read empty = get("basic", "wait_timeout", "50ms");
        assertThat(empty.first().get("stream_id"), equalTo(id("basic")));
        assertThat(empty.values(), equalTo(List.of()));
        assertThat(empty.last().get("complete"), equalTo(false));
        assertThat(empty.last().get("next_offset"), equalTo(0));
        // Rows are stored while the stream is still running: they come back at once, even with a long wait_timeout. Nothing else
        // would end this wait before the 60 seconds, so a GET that waits here is seen in the time it takes.
        writer.append(4).append(3);
        long start = System.nanoTime();
        Read running = get("basic", "wait_timeout", "60s");
        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start), lessThan(30L));
        assertThat(running.values(), equalTo(range(0, 7)));
        assertThat(running.last().get("complete"), equalTo(false));
        assertThat(running.last().get("next_offset"), equalTo(7));

        // the stream finishes: the end of the result, from the next offset
        writer.append(5).complete();
        Read end = get("basic", "offset", "7");
        assertThat(end.values(), equalTo(range(7, 12)));
        assertThat(end.last().get("complete"), equalTo(true));
        assertThat(end.last().get("next_offset"), equalTo(12));
        // the stored result can be read again, from any offset
        assertThat(get("basic").values(), equalTo(range(0, 12)));
        assertThat(get("basic", "offset", "5", "max_rows", "3").values(), equalTo(range(5, 8)));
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
            assertThat(read.last().get("complete"), equalTo(true));
            assertThat(read.last().get("next_offset"), equalTo(docCount));
            assertThat(read.last(), not(hasKey("error")));
        }
    }

    public void testAResultWithManyColumnTypesIsReadBackAsThePostReturnedIt() throws Exception {
        String index = "stream_get_types";
        assertAcked(
            prepareCreate(index).setMapping(
                "id",
                "type=integer",
                "kw",
                "type=keyword",
                "date",
                "type=date",
                "number",
                "type=double",
                "flag",
                "type=boolean",
                "address",
                "type=ip"
            )
        );
        int docCount = between(20, 100);
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            Map<String, Object> source = new HashMap<>();
            source.put("id", i);
            // a field that is left out is a null in the result
            if (randomBoolean()) {
                source.put("kw", randomBoolean() ? "one-" + i : List.of("a-" + i, "b-" + i));
            }
            if (randomBoolean()) {
                source.put("date", "2026-01-01T00:00:00.000Z");
            }
            if (randomBoolean()) {
                source.put("number", i + 0.5);
            }
            if (randomBoolean()) {
                source.put("flag", i % 2 == 0);
            }
            if (randomBoolean()) {
                source.put("address", "10.0.0." + (i % 250));
            }
            docs.add(client().prepareIndex(index).setSource(source));
        }
        indexRandom(true, docs);

        List<String> posted = postAndStore("FROM " + index + " | SORT id | KEEP id, kw, date, number, flag, address | LIMIT " + docCount);
        String streamId = (String) parse(posted.getFirst()).get("stream_id");
        awaitReadable(streamId);

        Response response = restClient(httpNode).performRequest(new Request("GET", "/_query/stream/" + streamId));
        List<String> read = List.of(EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8).split("\n"));
        assertThat(read, hasSize(docCount + 2));
        assertThat("the first line, with the columns and their types", read.getFirst(), equalTo(posted.getFirst()));
        assertThat("the rows", read.subList(1, read.size() - 1), equalTo(posted.subList(1, posted.size() - 1)));
    }

    // ---- limits

    public void testStatusOnlyAndLimits() throws Exception {
        createStream("limits").append(4).append(3).append(5).complete();
        Read statusOnly = get("limits", "max_rows", "0");
        assertThat(statusOnly.values(), equalTo(List.of()));
        assertThat(statusOnly.first().get("stream_id"), equalTo(id("limits")));
        assertThat("status only: complete is about the stream, which has ended", statusOnly.last().get("complete"), equalTo(true));
        assertThat(statusOnly.last().get("next_offset"), equalTo(0));
        assertThat(get("limits", "max_bytes", "0").values(), equalTo(List.of()));
        Read rowLimit = get("limits", "max_rows", "5");
        assertThat(rowLimit.values(), equalTo(range(0, 5)));
        assertThat("the limit ended the response, not the result", rowLimit.last().get("complete"), equalTo(false));
        assertThat(rowLimit.last().get("next_offset"), equalTo(5));
        // max_bytes counts the first line, as it does for the POST, and a response always has its first row
        assertThat(get("limits", "max_bytes", "1b").values(), equalTo(range(0, 1)));
        // the rows [0] to [9] are 4 bytes each: 10 bytes after the first line is reached at the third row
        int firstLine = statusOnly.firstLineBytes();
        assertThat(get("limits", "max_bytes", (firstLine + 10) + "b").values(), equalTo(range(0, 3)));
        assertThat(get("limits", "max_rows", "100", "max_bytes", (firstLine + 5) + "b").values(), equalTo(range(0, 2)));
        // a limit that is exactly the rest of the result: the response is complete
        Read toTheEnd = get("limits", "offset", "7", "max_rows", "5");
        assertThat(toTheEnd.values(), equalTo(range(7, 12)));
        assertThat(toTheEnd.last().get("complete"), equalTo(true));
        assertThat(toTheEnd.last().get("next_offset"), equalTo(12));
    }

    /**
     * A result of several batches of pages: it is read whole with one read of pages for each batch, and a client that follows
     * {@code next_offset} with a row limit or a byte limit gets every row once.
     */
    public void testALargeResultIsReadInBatchesAndCanBeResumed() throws Exception {
        int batches = 3;
        Writer writer = createStream("large");
        for (int i = 0; i < batches; i++) {
            writer.append(DEFAULT_MAX_BATCH_ROWS);
        }
        writer.complete();
        awaitStored();
        long rows = (long) batches * DEFAULT_MAX_BATCH_ROWS;
        PageReads.count.set(0);

        Read whole = get("large");

        assertThat(whole.values(), equalTo(range(0, rows)));
        assertThat(whole.last().get("complete"), equalTo(true));
        assertThat(whole.last().get("next_offset"), equalTo((int) rows));
        assertThat("one read of pages for each batch", PageReads.count.get(), equalTo(batches));

        assertThat(resume("large", () -> new String[] { "max_rows", Integer.toString(between(1, 700)) }), equalTo(range(0, rows)));
        // a few hundred rows after the first line, whatever page they are in
        int bytes = whole.firstLineBytes() + between(500, 3000);
        assertThat(resume("large", () -> new String[] { "max_bytes", bytes + "b" }), equalTo(range(0, rows)));
    }

    public void testBatchSettingsDecideTheNumberOfReads() throws Exception {
        int pages = 6;
        Writer writer = createStream("tuned");
        for (int i = 0; i < pages; i++) {
            writer.append(10);
        }
        writer.complete();
        awaitStored();
        String rowsKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        String bytesKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_BYTES_SETTING.getKey();
        try {
            PageReads.count.set(0);
            assertThat(get("tuned").values(), equalTo(range(0, pages * 10)));
            assertThat("the defaults hold the result in one batch", PageReads.count.get(), equalTo(1));

            updateClusterSettings(Settings.builder().put(rowsKey, 20));
            PageReads.count.set(0);
            assertThat(get("tuned").values(), equalTo(range(0, pages * 10)));
            assertThat("two pages of 10 rows in a batch of 20 rows", PageReads.count.get(), equalTo(pages / 2));

            // a page is larger than a byte, and the first page of a read is returned whatever its size
            updateClusterSettings(Settings.builder().putNull(rowsKey).put(bytesKey, "1b"));
            PageReads.count.set(0);
            assertThat(get("tuned").values(), equalTo(range(0, pages * 10)));
            assertThat("one page in a batch of one byte", PageReads.count.get(), equalTo(pages));

            // the same holds for a row limit below the rows of a page
            updateClusterSettings(Settings.builder().put(rowsKey, 1).putNull(bytesKey));
            PageReads.count.set(0);
            assertThat(get("tuned").values(), equalTo(range(0, pages * 10)));
            assertThat("one page in a batch of one row", PageReads.count.get(), equalTo(pages));
        } finally {
            updateClusterSettings(Settings.builder().putNull(rowsKey).putNull(bytesKey));
        }
    }

    public void testASettingChangeDuringTheLookupDoesNotApplyToThatGet() throws Exception {
        int pages = 6;
        Writer writer = createStream("lookup");
        for (int i = 0; i < pages; i++) {
            writer.append(10);
        }
        writer.complete();
        awaitStored();
        String rowsKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        updateClusterSettings(Settings.builder().put(rowsKey, 20));
        try {
            PageReads.count.set(0);
            PageReads.holdLookup = true;
            PlainActionFuture<Response> response = new PlainActionFuture<>();
            restClient(httpNode).performRequestAsync(new Request("GET", "/_query/stream/" + id("lookup")), new ResponseListener() {
                @Override
                public void onSuccess(Response r) {
                    response.onResponse(r);
                }

                @Override
                public void onFailure(Exception e) {
                    response.onFailure(e);
                }
            });
            assertBusy(() -> assertNotNull("the lookup of the stream is under way", PageReads.heldLookup.get()));

            // enough for the whole result in one batch, if the GET that is looking its stream up took it
            updateClusterSettings(Settings.builder().put(rowsKey, pages * 10));
            // only the lookup is held, not the metadata the GET reads again at the end
            PageReads.holdLookup = false;
            PageReads.heldLookup.getAndSet(null).run();

            Read read = read(response.get(30, TimeUnit.SECONDS));
            assertThat(read.values(), equalTo(range(0, pages * 10)));
            assertThat("every batch has the 20 rows of the setting the GET started with", PageReads.count.get(), equalTo(pages / 2));
        } finally {
            // a failure before the release must not leave the lookup held, or the setting changed, for the tests that follow
            PageReads.holdLookup = false;
            Runnable held = PageReads.heldLookup.getAndSet(null);
            if (held != null) {
                held.run();
            }
            updateClusterSettings(Settings.builder().putNull(rowsKey));
        }
    }

    public void testLimitsAndOffsetsWithSeveralPagesInABatch() throws Exception {
        int pages = 6;
        int rows = pages * 10;
        Writer writer = createStream("batched");
        for (int i = 0; i < pages; i++) {
            writer.append(10);
        }
        writer.complete();
        awaitStored();
        String rowsKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        updateClusterSettings(Settings.builder().put(rowsKey, 20));
        try {
            // the limit inside a page, at the end of the first page of a batch, and at the end of a batch
            for (int limit : new int[] { 15, 10, 20, 35, 30, 40 }) {
                PageReads.count.set(0);
                Read limited = get("batched", "max_rows", Integer.toString(limit));
                assertThat(limited.values(), equalTo(range(0, limit)));
                assertThat("rows are left after " + limit, limited.last().get("complete"), equalTo(false));
                assertThat(limited.last().get("next_offset"), equalTo(limit));
                assertThat("no batch is read after the one that reaches " + limit, PageReads.count.get(), equalTo((limit + 19) / 20));
            }
            // a limit that is exactly the result ends at the end of the last batch: the response is complete
            Read exact = get("batched", "max_rows", Integer.toString(rows));
            assertThat(exact.values(), equalTo(range(0, rows)));
            assertThat(exact.last().get("complete"), equalTo(true));
            // the offset inside a page, at the start of the second page of a batch, and at the start of a batch
            for (int offset : new int[] { 25, 30, 20, 59 }) {
                Read fromOffset = get("batched", "offset", Integer.toString(offset));
                assertThat(fromOffset.values(), equalTo(range(offset, rows)));
                assertThat(fromOffset.last().get("complete"), equalTo(true));
                assertThat(fromOffset.last().get("next_offset"), equalTo(rows));
            }
            Read middle = get("batched", "offset", "15", "max_rows", "30");
            assertThat(middle.values(), equalTo(range(15, 45)));
            assertThat(middle.last().get("complete"), equalTo(false));

            assertThat(resume("batched", () -> new String[] { "max_rows", Integer.toString(between(1, 25)) }), equalTo(range(0, rows)));
            int firstLine = exact.firstLineBytes();
            assertThat(resume("batched", () -> new String[] { "max_bytes", (firstLine + between(1, 100)) + "b" }), equalTo(range(0, rows)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(rowsKey));
        }
    }

    // ---- a stream whose query failed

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

    public void testAFailedStreamReadInSeveralBatches() throws Exception {
        createStream("failed-batches").append(10).append(10).append(10).append(10).fail(new IllegalStateException("boom"));
        String rowsKey = TransportEsqlStreamGetResultsAction.STREAM_MAX_BATCH_ROWS_SETTING.getKey();
        updateClusterSettings(Settings.builder().put(rowsKey, 20));
        try {
            PageReads.count.set(0);
            Read whole = get("failed-batches");
            assertThat(whole.values(), equalTo(range(0, 40)));
            assertFailure(whole, 500, 40, "boom");
            assertThat(PageReads.count.get(), equalTo(2));

            Read firstBatch = get("failed-batches", "max_rows", "20");
            assertThat(firstBatch.values(), equalTo(range(0, 20)));
            assertThat("rows are left, so the failure is not reported yet", firstBatch.last(), not(hasKey("error")));
            assertThat(firstBatch.last().get("next_offset"), equalTo(20));

            Read toTheLastRow = get("failed-batches", "max_rows", "40");
            assertThat(toTheLastRow.values(), equalTo(range(0, 40)));
            assertFailure(toTheLastRow, 500, 40, "boom");

            Read secondBatch = get("failed-batches", "offset", "20");
            assertThat(secondBatch.values(), equalTo(range(20, 40)));
            assertFailure(secondBatch, 500, 40, "boom");
        } finally {
            updateClusterSettings(Settings.builder().putNull(rowsKey));
        }
    }

    // ---- errors and streams that are not found

    public void testErrors() throws Exception {
        createStream("errors").append(3).complete();
        assertThat(status(expectThrows(ResponseException.class, () -> get("unknown"))), equalTo(404));
        assertBadRequest("[offset]", "offset", "-1");
        assertBadRequest("[max_rows] must be greater than or equal to 0 but was [-1]", "max_rows", "-1");
        assertBadRequest("[max_bytes]", "max_bytes", "lots");
        // keep_alive is not supported yet
        assertBadRequest("unrecognized parameter: [keep_alive]", "keep_alive", "1h");
        // NDJSON is the only format, as for the POST
        assertBadRequest("[format] must be [ndjson] for [GET /_query/stream/{id}], got [csv]", "format", "csv");
        assertThat(get("errors", "format", "ndjson").values(), equalTo(range(0, 3)));

        // the offset of the end of the result is still in it: there is nothing left to read. The one after it is not.
        Read atTheEnd = get("errors", "offset", "3");
        assertThat(atTheEnd.values(), equalTo(List.of()));
        assertThat(atTheEnd.last().get("complete"), equalTo(true));
        assertThat(atTheEnd.last().get("next_offset"), equalTo(3));
        ResponseException beyond = assertBadRequest("offset [4] is beyond the end of the result [3]", "offset", "4");
        // an error of the read, not of the parameters: the body is the last line of a stream
        Read body = read(beyond.getResponse());
        assertThat(body.last().get("status"), equalTo(400));
        assertThat(body.last().get("complete"), equalTo(false));
        assertThat(body.last().get("next_offset"), equalTo(4));
    }

    public void testAcceptHeaderMustAllowNdjson() throws Exception {
        createStream("accept").append(3).complete();
        awaitStored();
        Request rejected = new Request("GET", "/_query/stream/" + id("accept"));
        rejected.setOptions(rejected.getOptions().toBuilder().addHeader("Accept", "text/csv"));
        ResponseException e = expectThrows(ResponseException.class, () -> restClient(httpNode).performRequest(rejected));
        assertThat(status(e), equalTo(400));
        assertThat(e.getMessage(), containsString("[Accept] must allow [application/x-ndjson] for [GET /_query/stream/{id}]"));

        Request accepted = new Request("GET", "/_query/stream/" + id("accept"));
        accepted.setOptions(accepted.getOptions().toBuilder().addHeader("Accept", "application/x-ndjson"));
        assertThat(read(restClient(httpNode).performRequest(accepted)).values(), equalTo(range(0, 3)));
    }

    public void testUnknownAndExpiredStreamsAreNotFound() throws Exception {
        // nothing was ever stored, so the index does not exist yet: a 404, not an error of the index
        assertThat(status(expectThrows(ResponseException.class, () -> get("unknown"))), equalTo(404));
        createStream("expired", Instant.now().minusSeconds(60), List.of()).append(1).complete();
        createStream("alive").append(1).complete();
        // the index exists now, and has other streams
        assertThat(status(expectThrows(ResponseException.class, () -> get("unknown"))), equalTo(404));
        ResponseException expired = expectThrows(ResponseException.class, () -> get("expired"));
        assertThat(status(expired), equalTo(404));
        assertThat("an expired stream looks like an unknown one", read(expired.getResponse()).last().get("status"), equalTo(404));
        assertThat(get("alive").values(), equalTo(range(0, 1)));
        for (String id : List.of("*", "_all", "a,b", "not%20base64%20!", randomAlphaOfLength(10))) {
            assertThat("[" + id + "]", status(expectThrows(ResponseException.class, () -> getFrom(httpNode, id))), equalTo(404));
        }
    }

    public void testTheIdOfAPageDocumentIsNotFound() throws Exception {
        Writer writer = createStream("pages");
        // enough pages for some of their ids to route to the shard of the stream, whatever the number of shards is
        int pages = 100;
        for (int i = 0; i < pages; i++) {
            writer.append(1);
        }
        writer.complete();
        writer.awaitStored();

        List<String> reachable = new ArrayList<>();
        for (int seq = 0; seq < pages; seq++) {
            String pageId = id("pages") + "_" + seq;
            if (client().prepareGet(INDEX, pageId).setRouting(pageId).get().isExists()) {
                reachable.add(pageId);
            }
        }
        assertThat("some page document must be readable by its own id for this test to mean anything", reachable, not(empty()));

        for (String pageId : reachable) {
            assertThat(
                "the id of a page document [" + pageId + "] is not the id of a stream",
                status(expectThrows(ResponseException.class, () -> getFrom(httpNode, pageId))),
                equalTo(404)
            );
        }
    }

    public void testARequestWithoutAResultStreamListenerFailsAfterTheLookup() throws Exception {
        createStream("no-listener").append(2).complete();
        awaitStored();
        GetStreamResultRequest request = new GetStreamResultRequest(
            id("no-listener"),
            0,
            GetStreamResultRequest.NO_LIMIT,
            GetStreamResultRequest.NO_LIMIT,
            null
        );

        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> client().execute(EsqlStreamGetResultAction.INSTANCE, request).actionGet()
        );

        assertThat(e.getMessage(), equalTo("[resultStreamListener] is required to read a stream"));
    }

    // ---- a client that goes away

    public void testAClientThatDisconnectsCancelsTheRead() throws Exception {
        createStream("disconnect").append(3).append(3).complete();
        awaitStored();
        PageReads.hold = true;
        PlainActionFuture<Response> response = new PlainActionFuture<>();
        Cancellable request = restClient(httpNode).performRequestAsync(
            new Request("GET", "/_query/stream/" + id("disconnect")),
            new ResponseListener() {
                @Override
                public void onSuccess(Response r) {
                    response.onResponse(r);
                }

                @Override
                public void onFailure(Exception e) {
                    response.onFailure(e);
                }
            }
        );
        assertBusy(() -> assertNotNull("the read of the first pages is under way", PageReads.held.get()));
        assertThat("the GET is running", getTasks(), hasSize(1));

        request.cancel();

        assertBusy(() -> assertThat("the GET ended without the pages of its read", getTasks(), empty()));
        // the client was told of the cancel: a response that never came would be a TimeoutException here
        ExecutionException e = expectThrows(ExecutionException.class, () -> response.get(30, TimeUnit.SECONDS));
        assertThat(e.getCause(), instanceOf(CancellationException.class));

        // the read returns its pages after the GET ended
        PageReads.hold = false;
        PageReads.held.getAndSet(null).run();
        assertThat("no other page was read", PageReads.count.get(), equalTo(1));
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
        id(label);
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("n", "long", null));
        streamWriter.createStarted(streamIds.get(label), expiration, ZoneOffset.UTC, columns, Map.of(), warnings);
        Writer writer = new Writer(id(label), streamWriter);
        writers.add(writer);
        return writer;
    }

    private String id(String label) {
        return streamIds.computeIfAbsent(label, l -> StreamId.newStreamId(newTaskId())).encoded();
    }

    private TaskId newTaskId() {
        return new TaskId(clusterService().localNode().getId(), randomNonNegativeLong());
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

        Writer complete() {
            writer.markComplete(false, 5, rows);
            status = StreamMetadata.Status.COMPLETE;
            return this;
        }

        Writer fail(Exception e) {
            writer.markFailed(false, 5, e);
            status = StreamMetadata.Status.FAILED;
            return this;
        }

        void awaitStored() throws Exception {
            awaitMetadataStatus(id, status);
            assertBusy(() -> {
                for (int seq = pagesChecked; seq < pages; seq++) {
                    String pageId = id + "_" + seq;
                    assertTrue("page [" + pageId + "] must exist", client().prepareGet(INDEX, pageId).setRouting(id).get().isExists());
                }
            });
            pagesChecked = pages;
            indicesAdmin().prepareRefresh(INDEX).get();
        }
    }

    private record Read(int httpStatus, Map<String, Object> first, List<Long> values, Map<String, Object> last, int firstLineBytes) {}

    private Read get(String label, String... params) throws Exception {
        return getFrom(httpNode, id(label), params);
    }

    private Read getFrom(String node, String streamId, String... params) throws Exception {
        awaitStored();
        Request request = new Request("GET", "/_query/stream/" + streamId);
        for (int i = 0; i < params.length; i += 2) {
            request.addParameter(params[i], params[i + 1]);
        }
        Response response = restClient(node).performRequest(request);
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        return read(response);
    }

    private void awaitStored() throws Exception {
        for (Writer writer : writers) {
            writer.awaitStored();
        }
    }

    private void awaitMetadataStatus(String streamId, StreamMetadata.Status status) throws Exception {
        StreamQueryTestUtils.awaitMetadataStatus(client(), streamId, status);
    }

    private synchronized RestClient restClient(String node) throws IOException {
        RestClient restClient = restClients.get(node);
        if (restClient == null) {
            restClient = createRestClient(node);
            restClients.put(node, restClient);
        }
        return restClient;
    }

    /** Parses an NDJSON body: the first line, the rows and the last line. */
    private static Read read(Response response) throws IOException {
        assertThat(response.getEntity().getContentType().getValue(), startsWith("application/x-ndjson"));
        String[] lines = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8).split("\n");
        List<Long> values = new ArrayList<>();
        for (int i = 1; i < lines.length - 1; i++) {
            try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, lines[i])) {
                values.add(((Number) parser.list().get(0)).longValue());
            }
        }
        // the first line and its newline
        return new Read(
            response.getStatusLine().getStatusCode(),
            parse(lines[0]),
            values,
            parse(lines[lines.length - 1]),
            lines[0].getBytes(StandardCharsets.UTF_8).length + 1
        );
    }

    private static Map<String, Object> parse(String line) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, line)) {
            return parser.map();
        }
    }

    private static List<Long> range(long from, long to) {
        List<Long> values = new ArrayList<>();
        for (long i = from; i < to; i++) {
            values.add(i);
        }
        return values;
    }

    /**
     * Reads the stream as a client that resumes does: each read starts at the {@code next_offset} of the one before, with the limit
     * that {@code limit} gives, until a read is complete.
     *
     * @return the values of every read, in the order they were read
     */
    private List<Long> resume(String label, Supplier<String[]> limit) throws Exception {
        List<Long> all = new ArrayList<>();
        long offset = 0;
        boolean complete = false;
        while (complete == false) {
            String[] limitParams = limit.get();
            Read read = get(label, "offset", Long.toString(offset), limitParams[0], limitParams[1]);
            assertThat("every response makes progress", read.values(), not(empty()));
            all.addAll(read.values());
            assertThat(read.last().get("next_offset"), equalTo((int) (offset + read.values().size())));
            offset += read.values().size();
            complete = (boolean) read.last().get("complete");
        }
        return all;
    }

    private record Stored(String streamId, Map<String, Object> header) {}

    private Stored storeQueryResult(int docCount) throws Exception {
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        List<String> lines = postAndStore("FROM " + SOURCE_INDEX + " | SORT value | KEEP value | LIMIT " + docCount);
        Map<String, Object> header = parse(lines.getFirst());
        String streamId = (String) header.get("stream_id");
        awaitReadable(streamId);
        return new Stored(streamId, header);
    }

    /**
     * Runs a query as {@code POST /_query/stream} with {@code store: all} does, on a random node, and waits until the stream is stored
     * as complete.
     *
     * @return the lines of the response of the POST
     */
    private List<String> postAndStore(String query) throws Exception {
        String postNode = randomFrom(internalCluster().getNodeNames());
        Client postClient = internalCluster().client(postNode);
        List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
            postClient,
            postClient,
            internalCluster().getInstance(EscfBulkService.class, postNode),
            internalCluster().getInstance(CircuitBreakerService.class, postNode).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest(query),
            new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT)
        );
        String streamId = (String) parse(lines.getFirst()).get("stream_id");
        assertNotNull("the first line must carry the stream id", streamId);
        awaitMetadataStatus(streamId, StreamMetadata.Status.COMPLETE);
        return lines;
    }

    private void awaitReadable(String streamId) throws Exception {
        assertBusy(() -> assertThat(getFrom(httpNode, streamId, "max_rows", "1").values(), hasSize(1)));
    }

    private static void assertFailure(Read read, int status, int nextOffset, String reason) {
        assertThat("the GET itself succeeded", read.httpStatus(), equalTo(200));
        assertThat("the failure of the stream is not the status of the GET", read.httpStatus(), not(equalTo(status)));
        assertThat(read.last().get("status"), equalTo(status));
        assertThat(read.last().get("complete"), equalTo(false));
        assertThat(read.last().get("next_offset"), equalTo(nextOffset));
        assertThat(((Map<?, ?>) read.last().get("error")).get("reason"), equalTo(reason));
    }

    /** Fails unless a read of the stream {@code errors} with these parameters is a 400 with this text in its body. */
    private ResponseException assertBadRequest(String message, String... params) {
        ResponseException e = expectThrows(ResponseException.class, () -> get("errors", params));
        assertThat(e.getMessage(), status(e), equalTo(400));
        assertThat(e.getMessage(), containsString(message));
        return e;
    }

    private static int status(ResponseException e) {
        return e.getResponse().getStatusLine().getStatusCode();
    }

    private List<TaskInfo> getTasks() {
        return clusterAdmin().prepareListTasks().setActions(EsqlStreamGetResultAction.NAME).get().getTasks();
    }

    /** Counts the reads of pages, and holds one before it is sent when the test asks for it. */
    public static class PageReads extends Plugin implements ActionPlugin {
        static final AtomicInteger count = new AtomicInteger();
        /** While set, a read of pages is not sent: it waits in {@link #held} until the test runs it. */
        static volatile boolean hold;
        static final AtomicReference<Runnable> held = new AtomicReference<>();
        /** While set, a get of a document of the stream index is not sent: it waits in {@link #heldLookup} until the test runs it. */
        static volatile boolean holdLookup;
        static final AtomicReference<Runnable> heldLookup = new AtomicReference<>();

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                    Task task,
                    String action,
                    Request request,
                    ActionListener<Response> listener,
                    ActionFilterChain<Request, Response> chain
                ) {
                    Runnable proceed = () -> chain.proceed(task, action, request, listener);
                    if (action.equals(TransportReadStreamPagesAction.NAME)) {
                        count.incrementAndGet();
                        if (hold) {
                            held.set(proceed);
                            return;
                        }
                    }
                    if (holdLookup && request instanceof GetRequest get && INDEX.equals(get.index())) {
                        heldLookup.set(proceed);
                        return;
                    }
                    proceed.run();
                }
            });
        }
    }
}
