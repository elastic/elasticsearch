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
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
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
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamWriter;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

/**
 * {@code GET /_query/stream/{id}} on streams that are stored in the real system index, written by the real writer, over HTTP, on a
 * cluster of several nodes. The metadata of a stream is read from the index, so any node can answer for a stream that another node ran.
 * <p>
 * The pages are not read from the index yet, so a stored stream comes back with its header and its last line and no rows.
 * <p>
 * TODO (follow-up, page read): these tests assert that a stored stream has no rows and is not complete. When the pages are read
 * from the index, assert the rows and {@code complete: true} instead, and add: a read that resumes from {@code next_offset} to the
 * end, {@code max_rows} and {@code max_bytes} on stored pages, a stream read while its query still runs, and lost pages.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, numDataNodes = 3, numClientNodes = 0)
public class SystemIndexStreamStorageIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE_INDEX = "stream_get_source";

    @BeforeClass
    public static void onlyWhereStreamsAreStored() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
        assumeTrue("the stream GET is registered only where streams can be created", RestEsqlStreamQueryAction.ENABLED);
        assumeTrue("streams are stored with this feature flag", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
    }

    private final Map<String, RestClient> restClients = new HashMap<>();
    private final List<Exception> writerFailures = Collections.synchronizedList(new ArrayList<>());

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void tearDownClients() throws IOException {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        for (RestClient restClient : restClients.values()) {
            restClient.close();
        }
        assertThat("the writer must not fail", writerFailures, empty());
    }

    /** What a client sees: the HTTP status and every line of the body. */
    private record Read(int status, List<Map<String, Object>> lines) {
        Map<String, Object> first() {
            return lines.getFirst();
        }

        Map<String, Object> last() {
            return lines.getLast();
        }

        /** The lines between the first and the last, which are the rows. */
        int rows() {
            return Math.max(0, lines.size() - 2);
        }
    }

    private RestClient restClient(String node) throws IOException {
        RestClient restClient = restClients.get(node);
        if (restClient == null) {
            restClient = createRestClient(node);
            restClients.put(node, restClient);
        }
        return restClient;
    }

    /** Reads the stream through the REST layer of {@code node}, whatever the status is. */
    private Read get(String node, String id, String... params) throws IOException {
        Request request = new Request("GET", "/_query/stream/" + id);
        for (int i = 0; i < params.length; i += 2) {
            request.addParameter(params[i], params[i + 1]);
        }
        Response response;
        try {
            response = restClient(node).performRequest(request);
        } catch (ResponseException e) {
            response = e.getResponse();
        }
        List<Map<String, Object>> lines = new ArrayList<>();
        for (String line : EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8).split("\n")) {
            if (line.isEmpty() == false) {
                try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, line)) {
                    // a row is a JSON array, which is not needed here: only the lines that are objects are kept
                    if (line.startsWith("{")) {
                        lines.add(parser.map());
                    } else {
                        lines.add(Map.of("row", parser.list()));
                    }
                }
            }
        }
        return new Read(response.getStatusLine().getStatusCode(), lines);
    }

    private String randomNode() {
        return randomFrom(internalCluster().getNodeNames());
    }

    private int indexDocs() {
        int docCount = between(100, 500);
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        return docCount;
    }

    /** A writer of a stream with one long column, the way the stream POST writes, on {@code node}. */
    private SystemIndexStreamWriter writer(String node) {
        Client client = internalCluster().client(node);
        return new SystemIndexStreamWriter(
            new OriginSettingClient(client.projectClient(ProjectId.DEFAULT), ESQL_ORIGIN),
            internalCluster().getInstance(EscfBulkService.class, node),
            internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST),
            TransportVersion.current(),
            writerFailures::add
        );
    }

    /** A task id as the query of a stream has one: a node of the cluster and a number. */
    private TaskId newTaskId() {
        return new TaskId(clusterService().localNode().getId(), randomNonNegativeLong());
    }

    /** Starts a stream that does not expire during the test. */
    private String startStream(SystemIndexStreamWriter writer) {
        return startStream(writer, Instant.now().plusSeconds(3600));
    }

    private String startStream(SystemIndexStreamWriter writer, Instant expiration) {
        List<ColumnInfo> columns = List.of(new ColumnInfoImpl("n", "long", null));
        return writer.createStarted(newTaskId(), expiration, ZoneOffset.UTC, columns, Map.of(), List.of("a warning"));
    }

    private void awaitMetadataStatus(String id, String status) throws Exception {
        assertBusy(() -> {
            GetResponse response;
            try {
                response = client().prepareGet(INDEX, id).setRouting(id).get();
            } catch (IndexNotFoundException | NoShardAvailableActionException e) {
                // assertBusy retries an assertion, not an exception: the first bulk creates the index, and it is not there yet
                throw new AssertionError("the results index is not ready yet", e);
            }
            assertTrue("the metadata document of [" + id + "] must exist", response.isExists());
            assertThat(response.getSourceAsMap().get(STREAM_STATUS), equalTo(status));
        });
    }

    // ---- a stream that the stream POST stored ----

    public void testAStreamThatPostStoredCanBeReadFromAnyNode() throws Exception {
        int docCount = indexDocs();
        String postNode = randomNode();
        Client postClient = internalCluster().client(postNode);
        List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
            postClient,
            postClient,
            internalCluster().getInstance(EscfBulkService.class, postNode),
            internalCluster().getInstance(CircuitBreakerService.class, postNode).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT " + docCount),
            new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT)
        );
        Map<String, Object> postHeader;
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, lines.getFirst())) {
            postHeader = parser.map();
        }
        String streamId = (String) postHeader.get("stream_id");
        assertNotNull(streamId);
        awaitMetadataStatus(streamId, "COMPLETE");

        for (String node : internalCluster().getNodeNames()) {
            Read read = get(node, streamId);

            assertThat("a read from [" + node + "]", read.status(), equalTo(200));
            assertThat("the header is the one of the POST, with the same stream id", read.first().get("stream_id"), equalTo(streamId));
            assertThat(read.first().get("columns"), equalTo(postHeader.get("columns")));
            // the pages are not read from the index yet
            assertThat(read.rows(), equalTo(0));
            Map<String, Object> last = read.last();
            assertThat(last.get("status"), equalTo(200));
            assertThat(last.get("is_partial"), equalTo(false));
            assertThat(last.get("complete"), equalTo(false));
            assertThat(last.get("next_offset"), equalTo(0));
            assertThat(((Number) last.get("took")).longValue(), greaterThanOrEqualTo(0L));
            assertThat(last, not(hasKey("error")));
        }
    }

    // ---- streams that a test writes, to control what is stored ----

    public void testOffsetsAreCheckedAgainstTheStoredRowCount() throws Exception {
        SystemIndexStreamWriter writer = writer(randomNode());
        String id = startStream(writer);
        writer.markComplete(false, 5, 1, 10);
        awaitMetadataStatus(id, "COMPLETE");
        String node = randomNode();

        // nothing was read, so the result is not complete, and the next offset is where the read started
        Read middle = get(node, id, "offset", "3");
        assertThat(middle.status(), equalTo(200));
        assertThat(middle.last().get("next_offset"), equalTo(3));
        assertThat(middle.last().get("complete"), equalTo(false));

        // at the end of the result there is nothing left to read
        Read end = get(node, id, "offset", "10");
        assertThat(end.last().get("next_offset"), equalTo(10));
        assertThat(end.last().get("complete"), equalTo(true));

        Read beyond = get(node, id, "offset", "11");
        assertThat(beyond.status(), equalTo(400));
        assertThat(beyond.last().get("status"), equalTo(400));
        assertThat(beyond.last().get("error").toString(), containsString("beyond the end"));

        Read statusOnly = get(node, id, "max_rows", "0");
        assertThat(statusOnly.status(), equalTo(200));
        assertThat(statusOnly.rows(), equalTo(0));
        assertThat(statusOnly.first().get("stream_id"), equalTo(id));
        assertThat("status only: complete says that the stream has ended", statusOnly.last().get("complete"), equalTo(true));
    }

    public void testAStreamThatIsStillRunning() throws Exception {
        SystemIndexStreamWriter writer = writer(randomNode());
        String id = startStream(writer);
        awaitMetadataStatus(id, "RUNNING");

        Read read = get(randomNode(), id, "offset", "5");

        assertThat(read.status(), equalTo(200));
        Map<String, Object> last = read.last();
        assertThat(last.get("status"), equalTo(200));
        assertThat("a stream that is running has no time yet", last.get("took"), equalTo(0));
        assertThat(last.get("complete"), equalTo(false));
        assertThat(last.get("next_offset"), equalTo(5));
        assertThat("the warnings stored so far are reported", last.get("warnings"), equalTo(List.of("a warning")));
    }

    public void testAFailedStreamReportsTheStoredFailure() throws Exception {
        SystemIndexStreamWriter writer = writer(randomNode());
        String id = startStream(writer);
        writer.markFailed(true, 7, new IllegalStateException("boom"));
        awaitMetadataStatus(id, "FAILED");

        Read read = get(randomNode(), id);

        // there is no row to write, so the response is an HTTP error, with the last line as its only line
        assertThat(read.status(), equalTo(500));
        Map<String, Object> last = read.last();
        assertThat(last.get("status"), equalTo(500));
        assertThat(last.get("took"), equalTo(7));
        assertThat(last.get("is_partial"), equalTo(true));
        assertThat(last.get("complete"), equalTo(false));
        assertThat(last.get("next_offset"), equalTo(0));
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) last.get("error");
        assertThat(error.get("reason"), equalTo("boom"));
    }

    public void testACanceledStreamReportsTheCancellation() throws Exception {
        SystemIndexStreamWriter writer = writer(randomNode());
        String id = startStream(writer);
        writer.markCanceled();
        awaitMetadataStatus(id, "CANCELED");

        Read read = get(randomNode(), id);

        assertThat(read.last().get("complete"), equalTo(false));
        assertThat(read.last(), hasKey("error"));
    }

    public void testUnknownAndExpiredStreamsAreNotFound() throws Exception {
        String unknown = StreamId.newStreamId(newTaskId()).encoded();
        // nothing was ever stored, so the index does not exist yet: a 404, not an error of the storage
        assertThat(get(randomNode(), unknown).status(), equalTo(404));

        // a writer writes one stream
        SystemIndexStreamWriter expiredWriter = writer(randomNode());
        String expired = startStream(expiredWriter, Instant.now().minusSeconds(60));
        expiredWriter.markComplete(false, 1, 0, 0);
        awaitMetadataStatus(expired, "COMPLETE");
        String alive = startStream(writer(randomNode()));
        awaitMetadataStatus(alive, "RUNNING");

        // the index exists now, and has other streams
        assertThat(get(randomNode(), unknown).status(), equalTo(404));
        Read expiredRead = get(randomNode(), expired);
        assertThat(expiredRead.status(), equalTo(404));
        assertThat("an expired stream looks like an unknown one", expiredRead.last().get("status"), equalTo(404));
        assertThat(get(randomNode(), alive).status(), equalTo(200));
    }

    /**
     * The pages of a stream are documents of the same index as its metadata, with the id {@code <stream id>_<seq>} and routed by the
     * stream id. A request for such an id reads the page document when the id, used as the routing, lands on the shard of the stream.
     * It is not a stream, so it must be not found, like any other id that is not one.
     */
    public void testTheIdOfAPageDocumentIsNotFound() throws Exception {
        SystemIndexStreamWriter writer = writer(randomNode());
        String id = startStream(writer);
        BlockFactory blockFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
        // enough pages for some of their ids to route to the shard of the stream, whatever the number of shards is
        int pages = 100;
        for (int seq = 0; seq < pages; seq++) {
            Page page = new Page(blockFactory.newLongArrayVector(new long[] { seq }, 1).asBlock());
            try {
                writer.appendPage(seq, seq, page);
            } finally {
                page.releaseBlocks();
            }
        }
        writer.markComplete(false, 1, pages, pages);
        awaitMetadataStatus(id, "COMPLETE");

        List<String> reachable = new ArrayList<>();
        for (int seq = 0; seq < pages; seq++) {
            String pageId = id + "_" + seq;
            if (client().prepareGet(INDEX, pageId).setRouting(pageId).get().isExists()) {
                reachable.add(pageId);
            }
        }
        assertThat("some page document must be readable by its own id for this test to mean anything", reachable, not(empty()));

        String node = randomNode();
        for (String pageId : reachable) {
            Read read = get(node, pageId);
            assertThat("the id of a page document [" + pageId + "] is not the id of a stream", read.status(), equalTo(404));
        }
    }
}
