/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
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
import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.StoredStreamPageProducer;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_BYTES;
import static org.elasticsearch.xpack.esql.plugin.TransportReadStreamPagesActionRequestTests.DEFAULT_MAX_BATCH_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.hamcrest.Matchers.equalTo;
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
            public void onError(@Nullable StreamFooter footer, Throwable throwable) {
                listener.onError(footer, throwable);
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
            public void onError(@Nullable StreamFooter footer, Throwable throwable) {}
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
        public final AtomicReference<Throwable> failure = new AtomicReference<>();
        public final CountDownLatch completed = new CountDownLatch(1);
        public volatile StreamHeader header;
        public volatile StreamFooter footer;
        private volatile EsqlStreamSubscription subscription;

        @Override
        public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
            this.header = header;
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(StreamedQueryStats stats, Page page) {
            try {
                rowCount.addAndGet(page.getPositionCount());
                page.releaseBlocks();
            } finally {
                subscription.request(1);
            }
        }

        @Override
        public void onError(@Nullable StreamFooter footer, Throwable throwable) {
            this.footer = footer;
            failure.set(throwable);
            completed.countDown();
        }

        @Override
        public void onComplete(StreamFooter footer) {
            this.footer = footer;
            completed.countDown();
        }

        public void rethrowIfFailed() throws Exception {
            Throwable t = failure.get();
            if (t instanceof Exception e) {
                throw e;
            } else if (t != null) {
                throw new AssertionError("subscriber received unexpected error", t);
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
        GetStreamResultRequest request = new GetStreamResultRequest(streamId, offset, maxRows, maxBytes, waitTimeout).withStreamListener(
            listener
        );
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
}
