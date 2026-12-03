/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.rest.AbstractRestChannel;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Shared helpers for integration tests that exercise streaming ES|QL execution
 * ({@code POST /_query/stream}).
 */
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
        Consumer<EsqlStreamQueryAction.ResultStream> onStreamStarted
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
        queryClient.execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(queryRequest, listener.resultStreamListener().delegateFailure((delegate, resultStream) -> {
                onStreamStarted.accept(resultStream);
                delegate.onResponse(resultStream);
            }), false, listener::setPreHeaderFailureFooter),
            listener
        );
        try (RestResponse response = ESTestCase.safeGet(responseFuture)) {
            return drain(response);
        }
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

    public static EsqlStreamQueryAction.ResultStream executeStreamRequest(
        Client client,
        EsqlQueryRequest source,
        CountingStreamSubscriber subscriber
    ) throws Exception {
        return executeStreamRequest(client, source, subscriber, false);
    }

    public static EsqlStreamQueryAction.ResultStream executeStreamRequest(
        Client client,
        EsqlQueryRequest source,
        CountingStreamSubscriber subscriber,
        boolean dropNullColumns
    ) throws Exception {
        AtomicReference<EsqlStreamQueryAction.ResultStream> startRef = new AtomicReference<>();
        ActionFuture<ActionResponse.Empty> future = client.execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(source, ActionListener.wrap(resultStream -> {
                startRef.set(resultStream);
                resultStream.publisher().subscribe(subscriber);
            }, subscriber.failure::set), dropNullColumns)
        );
        future.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);
        EsqlStreamQueryAction.ResultStream resultStream = startRef.get();
        ESTestCase.assertNotNull(
            "resultStreamListener was never called — no HTTP response would have been sent for this query",
            resultStream
        );
        ESTestCase.safeAwait(subscriber.completed);
        subscriber.rethrowIfFailed();
        return resultStream;
    }

    public static class CountingStreamSubscriber implements Flow.Subscriber<Page> {

        public final AtomicInteger rowCount = new AtomicInteger();
        public final AtomicReference<Throwable> failure = new AtomicReference<>();
        public final CountDownLatch completed = new CountDownLatch(1);
        private volatile Flow.Subscription subscription;

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(Page page) {
            try {
                rowCount.addAndGet(page.getPositionCount());
                page.releaseBlocks();
            } finally {
                subscription.request(1);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            failure.set(throwable);
            completed.countDown();
        }

        @Override
        public void onComplete() {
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
}
