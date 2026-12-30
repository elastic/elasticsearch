/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.rest.AbstractRestChannel;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamWriter;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.test.ESIntegTestCase.client;
import static org.elasticsearch.test.ESIntegTestCase.internalCluster;
import static org.elasticsearch.test.ESTestCase.assertBusy;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomNonNegativeLong;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_BYTES;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public final class StreamQueryTestUtils {

    private StreamQueryTestUtils() {}

    /**
     * Runs a stream query the way the REST handler of the stream POST does: the result goes through an
     * {@link EsqlStreamResponseListener}, which writes the NDJSON response and stores the stream if the options say so.
     *
     * @param queryClient the client that runs the query, which carries the headers of the user who starts it
     * @param storeClient the client the stream is stored with, as the node's client is in the REST handler
     * @return the lines of the response
     */
    static List<String> executeStreamRequestOverRest(
        Client queryClient,
        Client storeClient,
        EscfBulkService bulks,
        CircuitBreaker breaker,
        EsqlQueryRequest queryRequest,
        StreamOptions options
    ) throws IOException {
        return executeStreamRequestOverRest(queryClient, storeClient, bulks, breaker, queryRequest, options, started -> {});
    }

    /**
     * As {@link #executeStreamRequestOverRest(Client, Client, EscfBulkService, CircuitBreaker, EsqlQueryRequest, StreamOptions)},
     * and tells the test when the stream starts.
     *
     * @param onStreamStarted called with the stream when the query starts it, before the response listener gets it. The query is
     *                        still running then, so its task can be looked at.
     */
    static List<String> executeStreamRequestOverRest(
        Client queryClient,
        Client storeClient,
        EscfBulkService bulks,
        CircuitBreaker breaker,
        EsqlQueryRequest queryRequest,
        StreamOptions options,
        Consumer<StreamHeader> onStreamStarted
    ) throws IOException {
        PlainActionFuture<RestResponse> responseFuture = new PlainActionFuture<>();
        var channel = new AbstractRestChannel(new FakeRestRequest(), true) {
            @Override
            public void sendResponse(RestResponse response) {
                responseFuture.onResponse(response);
            }
        };
        var listener = new EsqlStreamResponseListener(
            channel,
            queryClient.threadPool().getThreadContext(),
            storeClient,
            ProjectId.DEFAULT,
            bulks,
            breaker,
            options,
            EsqlQueryRequest.DEFAULT_KEEP_ALIVE,
            StreamMetrics.NOOP
        );
        var streamListener = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
                onStreamStarted.accept(header);
                listener.onStart(header, subscription);
            }

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                listener.onNext(stats, page);
            }

            @Override
            public void onComplete(StreamFooter footer) {
                listener.onComplete(footer);
            }

            @Override
            public void onError(@Nullable StreamFooter footer, Exception e) {
                listener.onError(footer, e);
            }
        };
        queryClient.execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(queryRequest, streamListener, false, options.store() == StreamOptions.Store.NONE),
            listener
        );
        try (RestResponse response = ESTestCase.safeGet(responseFuture)) {
            return drain(response);
        }
    }

    /**
     * Runs a stream query that is expected to fail, and returns the failure the action ends with. Nobody reads the stream.
     * Public so that tests of other packages can run a stream query, whose request is not.
     */
    public static Exception executeStreamExpectingFailure(Client client, EsqlQueryRequest queryRequest) {
        var unreadStream = new EsqlStreamListener() {
            @Override
            public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {}

            @Override
            public void onNext(StreamedQueryStats stats, Page page) {
                page.releaseBlocks();
            }

            @Override
            public void onComplete(StreamFooter footer) {}

            @Override
            public void onError(@Nullable StreamFooter footer, Exception e) {}
        };
        ActionFuture<ActionResponse.Empty> future = client.execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(queryRequest, unreadStream, false)
        );
        return ESTestCase.expectThrows(Exception.class, () -> future.actionGet(TimeValue.timeValueSeconds(30)));
    }

    /**
     * The task that runs the query of this stream, on the node the stream id names, or {@code null} if that node has no such task.
     * The task of a query is gone when the query ended.
     */
    static Task taskOfStream(InternalTestCluster cluster, StreamId streamId) {
        for (TransportService transportService : cluster.getInstances(TransportService.class)) {
            if (transportService.getLocalNode().getId().equals(streamId.taskId().getNodeId())) {
                return transportService.getTaskManager().getTask(streamId.taskId().getId());
            }
        }
        return null;
    }

    /**
     * The owner this task holds right now, or {@code null} if it holds none or is not the task of a stream query. A test that
     * looks at the owner when the stream starts calls this in the callback: the task object can be read later too, but then it
     * no longer tells what the task held at that moment.
     */
    static Map<String, String> ownerOfTask(Task task) {
        return task instanceof EsqlStreamQueryRequestTask streamTask ? streamTask.originHeaders() : null;
    }

    /** The lines of a chunked NDJSON response. */
    private static List<String> drain(RestResponse response) throws IOException {
        List<String> lines = new ArrayList<>();
        ChunkedRestResponseBodyPart part = response.chunkedContent();
        while (true) {
            while (part.isPartComplete() == false) {
                lines.addAll(part.encodeChunk(1024, BytesRefRecycler.NON_RECYCLING_INSTANCE).utf8ToString().lines().toList());
            }
            if (part.isLastPart()) {
                return lines;
            }
            PlainActionFuture<ChunkedRestResponseBodyPart> next = new PlainActionFuture<>();
            part.getNextPart(next);
            part = ESTestCase.safeGet(next);
        }
    }

    public static StreamHeader executeStreamRequest(Client client, EsqlQueryRequest source, CountingStreamSubscriber subscriber)
        throws Exception {
        return executeStreamRequest(client, source, subscriber, false);
    }

    public static StreamHeader executeStreamRequest(
        Client client,
        EsqlQueryRequest source,
        CountingStreamSubscriber subscriber,
        boolean dropNullColumns
    ) throws Exception {
        ActionFuture<ActionResponse.Empty> future = client.execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(source, subscriber, dropNullColumns)
        );
        future.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);
        StreamHeader header = subscriber.header;
        ESTestCase.assertNotNull("the stream never started — no HTTP response would have been sent for this query", header);
        ESTestCase.safeAwait(subscriber.completed);
        subscriber.rethrowIfFailed();
        return header;
    }

    public static class CountingStreamSubscriber implements EsqlStreamListener {

        public final AtomicInteger rowCount = new AtomicInteger();
        public final AtomicReference<Exception> failure = new AtomicReference<>();
        public final CountDownLatch completed = new CountDownLatch(1);
        public volatile StreamHeader header;
        public volatile StreamFooter footer;
        private volatile EsqlStreamSubscription subscription;

        @Override
        public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
            this.header = header;
            this.subscription = subscription;
            subscription.requestNext();
        }

        @Override
        public void onNext(StreamedQueryStats stats, Page page) {
            try {
                rowCount.addAndGet(page.getPositionCount());
                page.releaseBlocks();
            } finally {
                subscription.requestNext();
            }
        }

        @Override
        public void onError(@Nullable StreamFooter footer, Exception e) {
            this.footer = footer;
            failure.set(e);
            completed.countDown();
        }

        @Override
        public void onComplete(StreamFooter footer) {
            this.footer = footer;
            completed.countDown();
        }

        public void rethrowIfFailed() throws Exception {
            Exception e = failure.get();
            if (e != null) {
                throw e;
            }
        }
    }

    /** What a read of a stored stream sent: the HTTP status and the lines of its body. */
    record StoredRead(int status, List<String> lines) {}

    /** The metadata of a stored stream, as a {@link SystemIndexStreamReader} reads it now. */
    static StreamMetadata readStreamMetadata(Client client, String streamId) {
        SystemIndexStreamReader reader = new SystemIndexStreamReader(
            EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, ProjectId.DEFAULT)
        );
        PlainActionFuture<StreamMetadata> metadataFuture = new PlainActionFuture<>();
        reader.getStreamMetadata(streamId, metadataFuture);
        return ESTestCase.safeGet(metadataFuture);
    }

    /**
     * Reads a stored stream with a {@link StoredStreamPageProducer}, the way the stream GET does but without the REST route and the
     * owner check, which are the job of the transport action. The response is written by an {@link EsqlStreamResponseListener} to a
     * fake channel.
     *
     * @param metadata the metadata the stream was found with, see {@link #readStreamMetadata}. A test that reads it first and changes
     *                 the stream before the read gets the producer to start from metadata that is no longer current, as it does when
     *                 a stream ends while it is read.
     */
    static StoredRead readStoredStream(
        Client client,
        BlockFactory blockFactory,
        StreamMetadata metadata,
        String streamId,
        long offset,
        long maxRows,
        long maxBytes,
        @Nullable TimeValue waitTimeout,
        boolean cancelBefore
    ) throws IOException {
        SystemIndexStreamReader reader = new SystemIndexStreamReader(
            EsqlStreamResultsIndexDescriptor.createSystemIndexClient(client, ProjectId.DEFAULT)
        );

        PlainActionFuture<RestResponse> responseFuture = new PlainActionFuture<>();
        var channel = new AbstractRestChannel(new FakeRestRequest(), true) {
            @Override
            public void sendResponse(RestResponse response) {
                responseFuture.onResponse(response);
            }
        };
        var listener = new EsqlStreamResponseListener(
            channel,
            client.threadPool().getThreadContext(),
            new StreamOptions(StreamOptions.Store.NONE, maxRows, maxBytes),
            offset
        );
        GetStreamResultRequest request = new GetStreamResultRequest(streamId, offset, maxRows, maxBytes, waitTimeout, null)
            .withStreamListener(listener);
        CancellableTask task = new CancellableTask(1, "test", "test", "read of a stored stream", TaskId.EMPTY_TASK_ID, Map.of());
        if (cancelBefore) {
            TaskCancelHelper.cancel(task, "test");
        }
        new StoredStreamPageProducer(
            task,
            request,
            metadata,
            reader,
            blockFactory,
            listener,
            DEFAULT_MAX_BATCH_ROWS,
            DEFAULT_MAX_BATCH_BYTES,
            client.threadPool()::relativeTimeInMillis
        ).start();
        try (RestResponse response = ESTestCase.safeGet(responseFuture)) {
            List<String> lines = response.isChunked() ? drain(response) : response.content().utf8ToString().lines().toList();
            return new StoredRead(response.status().getStatus(), lines);
        }
    }

    public static Map<String, Object> awaitMetadataStatus(Client client, String streamId, StreamMetadata.Status status) throws Exception {
        AtomicReference<Map<String, Object>> source = new AtomicReference<>();
        ESTestCase.assertBusy(() -> {
            try {
                var metadata = client.prepareGet(INDEX, streamId).setRouting(streamId).get();
                assertTrue("the metadata document of [" + streamId + "] must exist", metadata.isExists());
                assertThat(metadata.getSourceAsMap().get(STREAM_STATUS), equalTo(status.name()));
                source.set(metadata.getSourceAsMap());
            } catch (IndexNotFoundException | NoShardAvailableActionException e) {
                throw new AssertionError("the stream index is not ready yet", e);
            }
        });
        return source.get();
    }

    // ---- stored streams, shared by the integration tests of GET and DELETE

    public record Read(int httpStatus, Map<String, Object> first, List<Long> values, Map<String, Object> last, int firstLineBytes) {}

    /** Parses an NDJSON body: the first line, the rows and the last line. */
    public static Read read(Response response) throws IOException {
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

    public static Map<String, Object> parse(String line) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, line)) {
            return parser.map();
        }
    }

    public static List<Long> range(long from, long to) {
        List<Long> values = new ArrayList<>();
        for (long i = from; i < to; i++) {
            values.add(i);
        }
        return values;
    }

    public static int status(ResponseException e) {
        return e.getResponse().getStatusLine().getStatusCode();
    }

    /**
     * Streams stored in the stream index, and reads of them over HTTP, for the integration tests of the stream endpoints. The tests of
     * {@code GET} and {@code DELETE} share it: they differ in what they do with the streams.
     * <p>
     * A stream comes from {@link #createStream}, a {@link SystemIndexStreamWriter} that the test drives, or from {@link #postAndStore},
     * which runs a query the way the REST handler of {@code POST /_query/stream} does with {@code store: all}, through its response
     * listener and without an HTTP request. The reads and deletes need real HTTP ({@code addMockHttpTransport} is
     * {@code false}), and the cluster setting {@code BatchIndexingEnabled.BATCH_INDEXING} on.
     */
    public static final class StoredStreams {

        private final Function<String, RestClient> restClientFactory;
        private final String httpNode;
        private final BlockFactory pageFactory;
        private final Map<String, RestClient> restClients = new HashMap<>();
        private final List<Writer> writers = new ArrayList<>();
        private final List<Exception> writerFailures = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, StreamId> streamIds = new HashMap<>();

        /**
         * @param restClientFactory makes a client of the HTTP endpoint of a node. The fixture closes the clients it asked for.
         */
        public StoredStreams(Function<String, RestClient> restClientFactory) {
            this.restClientFactory = restClientFactory;
            this.httpNode = internalCluster().getRandomNodeName();
            this.pageFactory = BlockFactory.builder(
                new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
            ).build();
        }

        /** The node that a read goes to when the test does not name one. */
        public String httpNode() {
            return httpNode;
        }

        /** Closes the clients, and checks that no writer failed and that every page was released. */
        public void tearDown() throws IOException {
            for (RestClient restClient : restClients.values()) {
                restClient.close();
            }
            assertThat("the writer must not fail", writerFailures, empty());
            assertThat("every page was released", pageFactory.breaker().getUsed(), equalTo(0L));
        }

        // ---- streams

        public Writer createStream(String label) {
            return createStream(label, Instant.now().plusSeconds(3600), List.of());
        }

        public Writer createStream(String label, Instant expiration, List<String> warnings) {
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

        /** The id of the stream that {@link #createStream} makes for the label. */
        public String id(String label) {
            return streamIds.computeIfAbsent(label, l -> StreamId.newStreamId(newTaskId())).encoded();
        }

        /** A task id on the local node that no stream has. */
        public TaskId newTaskId() {
            return new TaskId(internalCluster().clusterService().localNode().getId(), randomNonNegativeLong());
        }

        /**
         * Runs a query as {@code POST /_query/stream} with {@code store: all} does, on a random node, and waits until the stream is stored
         * as complete.
         *
         * @return the lines of the response of the POST
         */
        public List<String> postAndStore(String query) throws Exception {
            String postNode = randomFrom(internalCluster().getNodeNames());
            Client postClient = internalCluster().client(postNode);
            List<String> lines = executeStreamRequestOverRest(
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

        /** Forgets the writer of a stream that was deleted: it has nothing to show up in the index any more. */
        public void forget(String streamId) {
            writers.removeIf(writer -> writer.id.equals(streamId));
        }

        /** A writer of a stream, that the test drives page by page. */
        public final class Writer {
            public final String id;
            private final SystemIndexStreamWriter writer;
            public long rows = 0;
            public int pages = 0;
            /** The status the metadata document has when everything written so far is stored. */
            private StreamMetadata.Status status = StreamMetadata.Status.RUNNING;
            private int pagesChecked = 0;

            private Writer(String id, SystemIndexStreamWriter writer) {
                this.id = id;
                this.writer = writer;
            }

            public Writer append(int pageRows) {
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

            public Writer complete() {
                writer.markComplete(false, 5);
                status = StreamMetadata.Status.COMPLETE;
                return this;
            }

            public Writer fail(Exception e) {
                writer.markFailed(5, e);
                status = StreamMetadata.Status.FAILED;
                return this;
            }

            void awaitOnEveryCopy() throws Exception {
                awaitMetadataStatusOnEveryCopy(id, status);
            }

            /** The status the metadata document has when everything written so far is stored. */
            public StreamMetadata.Status status() {
                return status;
            }

            void awaitStored() throws Exception {
                if (status != StreamMetadata.Status.RUNNING) {
                    // every copy has the final status once the writer is finished
                    ESTestCase.safeAwait((ActionListener<Void> l) -> writer.onFinished(ActionListener.running(() -> l.onResponse(null))));
                }
                awaitMetadataStatus(id, status);
                assertBusy(() -> {
                    for (int seq = pagesChecked; seq < pages; seq++) {
                        String pageId = id + "_" + seq;
                        assertTrue("page [" + pageId + "] must exist", client().prepareGet(INDEX, pageId).setRouting(id).get().isExists());
                    }
                });
                pagesChecked = pages;
                client().admin().indices().prepareRefresh(INDEX).get();
            }
        }

        // ---- waiting for what the writers stored

        /** Waits until every writer's stream has what the writer wrote, as one copy of the shard shows it. */
        public void awaitStored() throws Exception {
            for (Writer writer : List.copyOf(writers)) {
                writer.awaitStored();
            }
        }

        /**
         * Waits until every active copy of the shard of each stream has the status its writer stored. A realtime GET is served by one copy
         * of the shard, so a read that saw the status proves only that copy has it. A delete reads the stream from any copy: one that is
         * behind answers "not stored", and the delete is a 404 where the stream is running or finished.
         */
        public void awaitOnEveryCopy() throws Exception {
            for (Writer writer : List.copyOf(writers)) {
                writer.awaitOnEveryCopy();
            }
        }

        public void awaitMetadataStatus(String streamId, StreamMetadata.Status status) throws Exception {
            StreamQueryTestUtils.awaitMetadataStatus(client(), streamId, status);
        }

        /** As {@link #awaitOnEveryCopy}, for a stream that no writer of the fixture wrote, such as one that a POST stored. */
        public void awaitMetadataStatusOnEveryCopy(String streamId, StreamMetadata.Status status) throws Exception {
            assertBusy(() -> {
                ClusterState state = internalCluster().clusterService().state();
                IndexMetadata indexMetadata = state.metadata().getProject(ProjectId.DEFAULT).index(INDEX);
                int shard = IndexRouting.fromIndexMetadata(indexMetadata).getShard(streamId, streamId);
                for (ShardRouting copy : state.routingTable(ProjectId.DEFAULT).shardRoutingTable(INDEX, shard).activeShards()) {
                    GetResponse stored = client().prepareGet(INDEX, streamId)
                        .setRouting(streamId)
                        .setPreference("_only_nodes:" + copy.currentNodeId())
                        .get();
                    assertTrue("the copy on [" + copy.currentNodeId() + "] has the metadata of [" + streamId + "]", stored.isExists());
                    assertThat(stored.getSourceAsMap().get(STREAM_STATUS), equalTo(status.name()));
                }
            });
        }

        // ---- reads over HTTP

        /** {@code GET} of the stream that {@link #createStream} made for the label, via {@link #httpNode()}. */
        public Read get(String label, String... params) throws Exception {
            return getFrom(httpNode, id(label), params);
        }

        public Read getFrom(String node, String streamId, String... params) throws Exception {
            awaitStored();
            Request request = new Request("GET", "/_query/stream/" + streamId);
            for (int i = 0; i < params.length; i += 2) {
                request.addParameter(params[i], params[i + 1]);
            }
            Response response = restClient(node).performRequest(request);
            assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
            return read(response);
        }

        public synchronized RestClient restClient(String node) {
            return restClients.computeIfAbsent(node, restClientFactory);
        }
    }
}
