/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http.netty4;

import io.netty.buffer.ByteBufHolder;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.ReferenceCountUtil;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.bytes.ZeroBytesReference;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.network.ThreadWatchdogHelper;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.http.AggregatingDispatcher;
import org.elasticsearch.http.HttpBody;
import org.elasticsearch.http.HttpHeadersValidationException;
import org.elasticsearch.http.HttpResponse;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.netty4.Netty4Utils;
import org.elasticsearch.transport.netty4.NettyAllocator;
import org.elasticsearch.transport.netty4.SharedGroupFactory;
import org.elasticsearch.transport.netty4.TLSConfig;
import org.junit.After;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;
import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.core.Is.is;

public class Netty4HttpPipeliningHandlerTests extends ESTestCase {

    private final ExecutorService handlerService = Executors.newFixedThreadPool(randomIntBetween(4, 8));
    private final ExecutorService eventLoopService = Executors.newFixedThreadPool(1);
    private final Map<String, CountDownLatch> waitingRequests = new ConcurrentHashMap<>();
    private final Map<String, CountDownLatch> finishingRequests = new ConcurrentHashMap<>();

    private final ThreadPool threadPool = new TestThreadPool("pipelining test");

    @After
    public void cleanup() throws Exception {
        waitingRequests.keySet().forEach(this::finishRequest);
        terminateExecutorService(handlerService);
        terminateExecutorService(eventLoopService);
        threadPool.shutdownNow();
    }

    private void terminateExecutorService(ExecutorService executorService) throws InterruptedException {
        if (executorService.isShutdown() == false) {
            executorService.shutdown();
            assertTrue(executorService.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private CountDownLatch finishRequest(String url) {
        waitingRequests.get(url).countDown();
        return finishingRequests.get(url);
    }

    public void testThatPipeliningWorksWithFastSerializedRequests() throws InterruptedException {
        final int numberOfRequests = randomIntBetween(2, 128);
        final EmbeddedChannel embeddedChannel = makeEmbeddedChannelWithSimulatedWork(numberOfRequests);

        for (int i = 0; i < numberOfRequests; i++) {
            embeddedChannel.writeInbound(createHttpRequest("/" + i));
        }

        final List<CountDownLatch> latches = new ArrayList<>();
        for (final String url : waitingRequests.keySet()) {
            latches.add(finishRequest(url));
        }

        for (final CountDownLatch latch : latches) {
            latch.await();
        }

        embeddedChannel.flush();

        for (int i = 0; i < numberOfRequests; i++) {
            assertReadHttpMessageHasContent(embeddedChannel, String.valueOf(i));
        }

        assertTrue(embeddedChannel.isOpen());
    }

    private EmbeddedChannel makeEmbeddedChannelWithSimulatedWork(int numberOfRequests) {
        return new EmbeddedChannel(
            new Netty4HttpPipeliningHandler(
                numberOfRequests,
                Integer.MAX_VALUE,
                httpServerTransport(),
                new ThreadWatchdog.ActivityTracker(),
                "http"
            ) {
                @Override
                protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                    ctx.fireChannelRead(pipelinedRequest);
                }
            },
            new WorkEmulatorHandler()
        );
    }

    private Netty4HttpServerTransport httpServerTransport() {
        return new Netty4HttpServerTransport(
            Settings.EMPTY,
            new NetworkService(List.of()),
            threadPool,
            xContentRegistry(),
            new AggregatingDispatcher(),
            ClusterSettings.createBuiltInClusterSettings(),
            new SharedGroupFactory(Settings.EMPTY),
            TelemetryProvider.NOOP,
            TLSConfig.noTLS(),
            null,
            null
        );
    }

    public void testThatPipeliningWorksWhenSlowRequestsInDifferentOrder() throws InterruptedException {
        final int numberOfRequests = randomIntBetween(2, 128);
        final EmbeddedChannel embeddedChannel = makeEmbeddedChannelWithSimulatedWork(numberOfRequests);

        for (int i = 0; i < numberOfRequests; i++) {
            embeddedChannel.writeInbound(createHttpRequest("/" + i));
        }

        // random order execution
        final List<String> urls = new ArrayList<>(waitingRequests.keySet());
        Randomness.shuffle(urls);
        final List<CountDownLatch> latches = new ArrayList<>();
        for (final String url : urls) {
            latches.add(finishRequest(url));
        }

        for (final CountDownLatch latch : latches) {
            latch.await();
        }

        embeddedChannel.flush();

        for (int i = 0; i < numberOfRequests; i++) {
            assertReadHttpMessageHasContent(embeddedChannel, String.valueOf(i));
        }

        assertTrue(embeddedChannel.isOpen());
    }

    public void testThatPipeliningClosesConnectionWithTooManyEvents() throws InterruptedException {
        final int numberOfRequests = randomIntBetween(2, 128);
        final EmbeddedChannel embeddedChannel = makeEmbeddedChannelWithSimulatedWork(numberOfRequests);

        for (int i = 0; i < 1 + numberOfRequests + 1; i++) {
            embeddedChannel.writeInbound(createHttpRequest("/" + i));
        }

        final List<CountDownLatch> latches = new ArrayList<>();
        final List<Integer> requests = IntStream.range(1, numberOfRequests + 1).boxed().collect(Collectors.toList());
        Randomness.shuffle(requests);

        for (final Integer request : requests) {
            latches.add(finishRequest(request.toString()));
        }

        for (final CountDownLatch latch : latches) {
            latch.await();
        }

        finishRequest(Integer.toString(numberOfRequests + 1)).await();

        embeddedChannel.flush();

        assertFalse(embeddedChannel.isOpen());
    }

    public void testPipeliningRequestsAreReleased() {
        final int numberOfRequests = 10;
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(
            new Netty4HttpPipeliningHandler(
                numberOfRequests + 1,
                Integer.MAX_VALUE,
                httpServerTransport(),
                new ThreadWatchdog.ActivityTracker(),
                "http"
            )
        );

        for (int i = 0; i < numberOfRequests; i++) {
            embeddedChannel.writeInbound(createHttpRequest("/" + i));
        }

        Netty4HttpRequest inbound;
        ArrayList<Netty4HttpRequest> requests = new ArrayList<>();
        while ((inbound = embeddedChannel.readInbound()) != null) {
            requests.add(inbound);
        }

        ArrayList<ChannelPromise> promises = new ArrayList<>();
        for (int i = 1; i < requests.size(); ++i) {
            ChannelPromise promise = embeddedChannel.newPromise();
            promises.add(promise);
            Netty4HttpRequest pipelinedRequest = requests.get(i);
            Netty4FullHttpResponse resp = pipelinedRequest.createResponse(RestStatus.OK, BytesArray.EMPTY);
            embeddedChannel.writeAndFlush(resp, promise);
        }

        for (ChannelPromise promise : promises) {
            assertFalse(promise.isDone());
        }
        embeddedChannel.close().syncUninterruptibly();
        for (ChannelPromise promise : promises) {
            assertTrue(promise.isDone());
            assertTrue(promise.cause() instanceof ClosedChannelException);
        }
    }

    public void testSmallFullResponsesAreSentDirectly() {
        final List<Object> messagesSeen = new ArrayList<>();
        final var embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/test"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final var maxSize = (int) NettyAllocator.suggestedMaxAllocationSize() / 2;
        final var content = new ZeroBytesReference(between(0, maxSize));
        final var response = request.createResponse(RestStatus.OK, content);
        assertThat(response, instanceOf(FullHttpResponse.class));
        final var promise = embeddedChannel.newPromise();
        embeddedChannel.writeAndFlush(response, promise);
        assertTrue(promise.isDone());
        assertThat(messagesSeen, hasSize(1));
        assertSame(response, messagesSeen.get(0));
    }

    public void testLargeFullResponsesAreSplit() {
        final List<Object> messagesSeen = new ArrayList<>();
        final var embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/test"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final var minSize = (int) NettyAllocator.suggestedMaxAllocationSize();
        final var content = new ZeroBytesReference(between(minSize, (int) (minSize * 1.5)));
        final var response = request.createResponse(RestStatus.OK, content);
        assertThat(response, instanceOf(FullHttpResponse.class));
        final var promise = embeddedChannel.newPromise();
        embeddedChannel.writeAndFlush(response, promise);
        assertTrue(promise.isDone());
        assertThat(messagesSeen, hasSize(3));
        final var headersMessage = asInstanceOf(DefaultHttpResponse.class, messagesSeen.get(0));
        assertEquals(RestStatus.OK.getStatus(), headersMessage.status().code());
        assertThat(headersMessage, not(instanceOf(FullHttpResponse.class)));
        final var chunk1 = asInstanceOf(DefaultHttpContent.class, messagesSeen.get(1));
        final var chunk2 = asInstanceOf(DefaultLastHttpContent.class, messagesSeen.get(2));
        assertEquals(content.length(), chunk1.content().readableBytes() + chunk2.content().readableBytes());
        assertThat(chunk1, not(instanceOf(FullHttpResponse.class)));
        assertThat(chunk2, not(instanceOf(FullHttpResponse.class)));
    }

    public void testDecoderErrorSurfacedAsNettyInboundError() {
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(getTestHttpHandler());
        // a request with a decoder error
        final DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/uri");
        Exception cause = new ElasticsearchException("Boom");
        request.setDecoderResult(DecoderResult.failure(cause));
        embeddedChannel.writeInbound(request);
        final Netty4HttpRequest nettyRequest = embeddedChannel.readInbound();
        assertThat(nettyRequest.getInboundException(), sameInstance(cause));
    }

    private static void sendFailedChunk(EmbeddedChannel channel) {
        final var chunk = new DefaultLastHttpContent();
        chunk.setDecoderResult(DecoderResult.failure(new IllegalArgumentException("invalid chunk size")));
        channel.writeInbound(chunk);
        assertEquals(0, chunk.refCnt());
    }

    public void testDecoderFailureAfterHeaderValidationFailed() {
        for (boolean responseSent : new boolean[] { true, false }) {
            final var failure = new HttpHeadersValidationException(new ElasticsearchException("rejected headers"));
            final var channel = new EmbeddedChannel(
                new Netty4HttpHeaderValidator((request, ch, listener) -> listener.onFailure(failure), threadPool.getThreadContext()),
                getTestHttpHandler()
            );
            try {
                final var headers = new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/");
                HttpUtil.setTransferEncodingChunked(headers, true);
                channel.writeInbound(headers);
                final Netty4HttpRequest request = channel.readInbound();
                assertSame(failure, request.getInboundException());
                if (responseSent) {
                    final var response = request.createResponse(RestStatus.UNAUTHORIZED, BytesArray.EMPTY);
                    channel.writeOutbound(response);
                    assertSame(response, channel.outboundMessages().peek());
                    channel.releaseOutbound();
                }

                // The validator is now dropping body chunks, but a decoder failure must still reach the pipelining handler.
                assertTrue(channel.isOpen());
                sendFailedChunk(channel);
                if (responseSent) {
                    assertFalse(channel.isOpen());
                    assertNull(channel.readOutbound());
                } else {
                    assertBadRequestAndClosed(channel);
                }
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    public void testDecoderFailureAfterResponseStarted() {
        for (boolean complete : new boolean[] { true, false }) {
            final var channel = new EmbeddedChannel(getTestHttpHandler());
            try {
                channel.writeInbound(new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/"));
                final Netty4HttpRequest request = channel.readInbound();
                final var promise = channel.newPromise();
                if (complete) {
                    channel.writeAndFlush(request.createResponse(RestStatus.OK, BytesArray.EMPTY), promise);
                    assertTrue(promise.isSuccess());
                } else {
                    // Hold the response open by exceeding the high watermark without flushing.
                    final var chunk = new BytesArray(new byte[channel.config().getWriteBufferHighWaterMark() + 1]);
                    channel.write(request.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(2, chunk)), promise);
                    assertFalse(promise.isDone());
                }
                if (complete) {
                    channel.releaseOutbound();
                    sendFailedChunk(channel);
                    assertFalse(channel.isOpen());
                    assertNull(channel.readOutbound());
                } else {
                    sendFailedChunk(channel);
                    assertTrue("must not close before the response has been written", channel.isOpen());
                    assertFalse(promise.isDone());
                    // the response is written out in full as the client catches up, and only then is the connection closed
                    while (promise.isDone() == false) {
                        channel.releaseOutbound();
                        channel.flush();
                        channel.runPendingTasks();
                        channel.runScheduledPendingTasks();
                    }
                    assertTrue(promise.isSuccess());
                    assertFalse(channel.isOpen());
                }
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    public void testDecoderFailureWhileWaitingForChunkedResponseContinuation() {
        final var channel = new EmbeddedChannel(getTestHttpHandler());
        try {
            channel.writeInbound(new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/"));
            final Netty4HttpRequest request = channel.readInbound();
            final var promise = channel.newPromise();
            final var continuation = startChunkedResponse(channel, request, promise);
            sendFailedChunk(channel);
            assertTrue("must not close while the response is incomplete", channel.isOpen());
            assertNull(channel.readOutbound());

            // The connection is closed only once the rest of the response has been written.
            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("second")));
            channel.runPendingTasks();
            assertTrue(promise.isSuccess());
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testDecoderFailureWhileWaitingForPreviousResponseContinuation() {
        final var channel = new EmbeddedChannel(getTestHttpHandler());
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final var promise = channel.newPromise();
            final var continuation = startChunkedResponse(channel, first, promise);

            channel.writeInbound(new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/second"));
            final Netty4HttpRequest second = channel.readInbound();
            assertEquals("/second", second.uri());
            sendFailedChunk(channel);
            assertTrue(channel.isOpen());
            assertFalse(promise.isDone());
            assertNull(channel.readOutbound());

            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("last")));
            channel.runPendingTasks();
            assertTrue(promise.isSuccess());
            final var lastChunk = asInstanceOf(LastHttpContent.class, channel.readOutbound());
            try {
                assertEquals("last", lastChunk.content().toString(StandardCharsets.UTF_8));
            } finally {
                lastChunk.release();
            }
            assertBadRequestAndClosed(channel);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static ActionListener<ChunkedRestResponseBodyPart> startChunkedResponse(
        EmbeddedChannel channel,
        Netty4HttpRequest request,
        ChannelPromise promise
    ) {
        final var continuation = new SetOnce<ActionListener<ChunkedRestResponseBodyPart>>();
        final var firstPart = getRepeatedChunkResponseBody(1, new BytesArray("first"), continuation);
        channel.writeAndFlush(request.createResponse(RestStatus.OK, firstPart), promise);

        assertNotNull(continuation.get());
        assertFalse(promise.isDone());
        assertThat(channel.readOutbound(), instanceOf(Netty4ChunkedHttpResponse.class));
        final var chunk = asInstanceOf(DefaultHttpContent.class, channel.readOutbound());
        try {
            assertThat(chunk, not(instanceOf(LastHttpContent.class)));
            assertEquals("first", chunk.content().toString(StandardCharsets.UTF_8));
        } finally {
            chunk.release();
        }
        return continuation.get();
    }

    private static void assertBadRequestAndClosed(EmbeddedChannel channel) {
        final FullHttpResponse response = channel.readOutbound();
        try {
            assertEquals(400, response.status().code());
            assertEquals("close", response.headers().get("connection"));
            assertEquals("0", response.headers().get(CONTENT_LENGTH));
        } finally {
            response.release();
        }
        assertFalse(channel.isOpen());
        assertNull(channel.readOutbound());
    }

    public void testDecoderFailureWhilePreviousResponsePending() {
        final var channel = new EmbeddedChannel(getTestHttpHandler());
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeInbound(new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/second"));
            final Netty4HttpRequest second = channel.readInbound();
            final var promise = channel.newPromise();
            final boolean queued = randomBoolean();
            if (queued) {
                channel.writeAndFlush(second.createResponse(RestStatus.OK, BytesArray.EMPTY), promise);
            }
            sendFailedChunk(channel);
            if (queued == false) {
                channel.writeAndFlush(second.createResponse(RestStatus.OK, BytesArray.EMPTY), promise);
            }
            assertTrue(channel.isOpen());
            assertNull(channel.readOutbound());
            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            assertReadHttpMessageHasContent(channel, "first");
            assertBadRequestAndClosed(channel);
            assertDoneWithClosedChannel(promise);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    // The tests below check that rejections and 100 Continue are sequenced with the responses to earlier pipelined requests.

    private static final int MAX_CONTENT_LENGTH = 1024;

    private EmbeddedChannel contentSizeAndPipeliningChannel() {
        return new EmbeddedChannel(getTestHttpHandler(MAX_CONTENT_LENGTH));
    }

    private static DefaultHttpRequest requestWithHeader(String uri, String name, Object value) {
        final var request = new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, uri);
        request.headers().set(name, value);
        return request;
    }

    private static List<Object> drainOutbound(EmbeddedChannel channel) {
        final List<Object> messages = new ArrayList<>();
        Object message;
        while ((message = channel.readOutbound()) != null) {
            messages.add(message);
        }
        return messages;
    }

    private static void assertStatus(Object message, HttpResponseStatus expected) {
        assertThat(asInstanceOf(DefaultHttpResponse.class, message).status(), equalTo(expected));
    }

    /**
     * Sends a first request whose response is held back, then a second request that is rejected without being dispatched. Nothing may be
     * written until the first response is sent, and the first response must then be complete and come first.
     */
    private void runRejectedAfterPendingResponseScenario(Object secondRequest, HttpResponseStatus expectedStatus) {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();

            channel.writeInbound(secondRequest);
            assertThat("nothing may be written while the first response is pending", drainOutbound(channel), empty());

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertStatus(messages.get(1), expectedStatus);
            assertFalse(channel.isOpen());
            assertNull("rejected request must not be dispatched", channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static void assertReadFullResponse(Object message, String expectedContent) {
        final var response = asInstanceOf(FullHttpResponse.class, message);
        assertStatus(response, HttpResponseStatus.OK);
        assertEquals(expectedContent, response.content().toString(StandardCharsets.UTF_8));
    }

    public void testOversizedRequestRejectedAfterPendingResponse() {
        runRejectedAfterPendingResponseScenario(
            requestWithHeader("/second", CONTENT_LENGTH.toString(), MAX_CONTENT_LENGTH + 1),
            HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE
        );
    }

    public void testUnsupportedExpectationRejectedAfterPendingResponse() {
        runRejectedAfterPendingResponseScenario(
            requestWithHeader("/second", HttpHeaderNames.EXPECT.toString(), "unsupported"),
            HttpResponseStatus.EXPECTATION_FAILED
        );
    }

    /**
     * {@code 100 Continue} is interim so cannot be sent ahead of the earlier response, but it cannot be omitted (RFC 9110 §10.1.1)
     * since no content has arrived yet. It is sent once the earlier response has been written.
     */
    public void testContinueWaitsForPendingResponse() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();

            channel.writeInbound(requestWithHeader("/second", HttpHeaderNames.EXPECT.toString(), HttpHeaderValues.CONTINUE));
            assertThat("nothing may be written while the first response is pending", drainOutbound(channel), empty());
            final Netty4HttpRequest second = channel.readInbound();
            assertFalse(HttpUtil.is100ContinueExpected(second.getNettyRequest()));

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            // the 100 Continue is still sent (the client may be waiting for it) but only after the first response, which it would
            // otherwise be mistaken for part of
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertStatus(messages.get(1), HttpResponseStatus.CONTINUE);

            channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")));
            assertReadFullResponse(channel.readOutbound(), "second");
            assertTrue(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testContinueSentWithoutPendingResponse() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));

            channel.writeInbound(requestWithHeader("/second", HttpHeaderNames.EXPECT.toString(), "100-Continue"));
            final Netty4HttpRequest second = channel.readInbound();
            assertFalse(HttpUtil.is100ContinueExpected(second.getNettyRequest()));

            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertStatus(messages.get(1), HttpResponseStatus.CONTINUE);

            // the interim response does not consume the response sequence number
            channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")));
            assertReadFullResponse(channel.readOutbound(), "second");
            assertTrue(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The 413 must not be interleaved into a chunked response that is part-way through being written.
     */
    public void testOversizedRequestRejectedAfterChunkedResponseMidWrite() {
        final List<Object> messagesSeen = new ArrayList<>();
        final var channel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler(MAX_CONTENT_LENGTH));
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final BytesReference chunk = new BytesArray(randomByteArrayOfLength(channel.config().getWriteBufferHighWaterMark() + 1));
            final int chunks = randomIntBetween(2, 10);
            final var promise = channel.newPromise();
            channel.write(first.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks, chunk)), promise);
            assertFalse("should be part-way through the response", promise.isDone());
            assertThat(messagesSeen, hasSize(2));

            channel.writeInbound(requestWithHeader("/second", CONTENT_LENGTH.toString(), MAX_CONTENT_LENGTH + 1));
            assertThat("413 must not interleave with the chunked response", messagesSeen, hasSize(2));

            channel.flush();
            assertTrue(promise.isDone());
            assertThat(messagesSeen, hasSize(chunks + 2));
            assertChunkedMessageAtIndex(messagesSeen, 0, chunks, chunk);
            assertStatus(messagesSeen.get(chunks + 1), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * If the final response was already handed over when the request is rejected, the connection must still not be closed until that
     * response has been flushed, since closing the channel fails any write that is still pending.
     */
    public void testRejectionAfterResponseSentWaitsForResponseToBeFlushed() {
        final var requestRef = new SetOnce<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requestRef::set, e -> fail(e)));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(1))));
            final var request = requestRef.get();
            final var promise = channel.newPromise();
            channel.write(request.createResponse(RestStatus.OK, new BytesArray("response")), promise);

            // the rest of the body exceeds the limit, but the response was already sent
            channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(MAX_CONTENT_LENGTH + 1))));
            assertTrue("connection must stay open until the response is flushed", channel.isOpen());
            assertFalse(promise.isDone());

            channel.flush();
            assertTrue(promise.isDone());
            assertTrue(promise.isSuccess());
            assertReadFullResponse(channel.readOutbound(), "response");
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private void assertRejectedAndClosed(EmbeddedChannel channel, HttpResponseStatus expectedStatus) {
        final FullHttpResponse response = asInstanceOf(FullHttpResponse.class, channel.readOutbound());
        try {
            assertThat(response.status(), equalTo(expectedStatus));
            assertEquals("close", response.headers().get(HttpHeaderNames.CONNECTION));
            assertEquals("0", response.headers().get(CONTENT_LENGTH));
        } finally {
            response.release();
        }
        assertNull(channel.readOutbound());
        assertFalse(channel.isOpen());
    }

    public void testRejectedOnHeadersWithoutReadingFurther() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.config().setAutoRead(false);
            final var reads = new AtomicInteger();
            channel.pipeline().addFirst(new ChannelDuplexHandler() {
                @Override
                public void read(ChannelHandlerContext ctx) throws Exception {
                    reads.incrementAndGet();
                    super.read(ctx);
                }
            });
            final boolean tooLarge = randomBoolean();
            final var request = tooLarge
                ? requestWithHeader("/", CONTENT_LENGTH.toString(), MAX_CONTENT_LENGTH + 1)
                : requestWithHeader("/", HttpHeaderNames.EXPECT.toString(), randomIdentifier());
            final var body = new DefaultLastHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 10))));
            // the body is already in flight when the request is rejected
            channel.writeInbound(request, body);
            assertEquals("the body must be released", 0, body.refCnt());
            assertRejectedAndClosed(
                channel,
                tooLarge ? HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE : HttpResponseStatus.EXPECTATION_FAILED
            );
            assertNull("rejected request must not be dispatched", channel.readInbound());
            assertEquals("must not read after rejecting", 0, reads.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A chunked body has no declared length, so is counted as it is read, and the request has already been dispatched when the limit is
     * exceeded: its consumer must be told, and the content which broke the limit must be released.
     */
    public void testOversizedChunkedBodyRejectedMidBody() {
        final var received = new ArrayList<ReleasableBytesReference>();
        final var closed = new AtomicBoolean();
        final var channel = new EmbeddedChannel(
            new Netty4HttpPipeliningHandler(
                Integer.MAX_VALUE,
                MAX_CONTENT_LENGTH,
                httpServerTransport(),
                new ThreadWatchdog.ActivityTracker(),
                "http"
            ) {
                @Override
                protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                    // the body consumer is registered while the request is dispatched, before the first chunk is delivered
                    pipelinedRequest.body().asStream().setHandler(new HttpBody.ChunkHandler() {
                        @Override
                        public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                            received.add(chunk);
                        }

                        @Override
                        public void close() {
                            closed.set(true);
                        }
                    });
                    ctx.fireChannelRead(pipelinedRequest);
                }
            }
        );
        try {
            final var headers = new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/");
            HttpUtil.setTransferEncodingChunked(headers, true);
            channel.writeInbound(headers);
            assertNull("request is held until its first chunk", channel.readInbound());
            final int firstSize = between(1, MAX_CONTENT_LENGTH);
            channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(firstSize))));
            final Netty4HttpRequest dispatched = channel.readInbound();
            assertNotNull(dispatched);
            assertEquals("first chunk is delivered only when requested", 0, received.size());
            dispatched.body().asStream().next();
            channel.runPendingTasks();
            assertEquals(1, received.size());
            channel.config().setAutoRead(false);
            channel.runPendingTasks();
            final var reads = new AtomicInteger();
            channel.pipeline().addFirst(new ChannelDuplexHandler() {
                @Override
                public void read(ChannelHandlerContext ctx) throws Exception {
                    reads.incrementAndGet();
                    super.read(ctx);
                }
            });

            int sent = firstSize;
            while (true) {
                final int size = between(1, MAX_CONTENT_LENGTH);
                final var content = new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(size)));
                channel.writeInbound(content);
                sent += size;
                if (sent > MAX_CONTENT_LENGTH) {
                    assertEquals("the oversized content must be released", 0, content.refCnt());
                    break;
                }
                assertThat(received, hasSize(greaterThan(0)));
                assertFalse(closed.get());
            }
            channel.runPendingTasks();
            assertTrue("the request's body stream must be closed", closed.get());
            assertRejectedAndClosed(channel, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
            assertEquals("must not read after rejecting", 0, reads.get());
            received.forEach(ReleasableBytesReference::close);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Records what the body of each dispatched request is told: the chunks it receives (which the test must close) and whether it
     * was closed.
     */
    private static final class BodyRecorder {
        final List<ReleasableBytesReference> chunks = new ArrayList<>();
        final AtomicBoolean closed = new AtomicBoolean();

        void releaseChunks() {
            chunks.forEach(ReleasableBytesReference::close);
        }
    }

    /**
     * A channel which does not read by itself, and whose pipelining handler registers a {@link BodyRecorder} as the consumer of every
     * request body as it is dispatched, so that bodies are streamed in to it as they arrive.
     */
    private EmbeddedChannel readCountingChannel(BodyRecorder recorder) {
        final var channel = new EmbeddedChannel(
            new Netty4HttpPipeliningHandler(
                Integer.MAX_VALUE,
                MAX_CONTENT_LENGTH,
                httpServerTransport(),
                new ThreadWatchdog.ActivityTracker(),
                "http"
            ) {
                @Override
                protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                    pipelinedRequest.body().asStream().setHandler(new HttpBody.ChunkHandler() {
                        @Override
                        public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                            recorder.chunks.add(chunk);
                        }

                        @Override
                        public void close() {
                            recorder.closed.set(true);
                        }
                    });
                    ctx.fireChannelRead(pipelinedRequest);
                }
            }
        );
        channel.config().setAutoRead(false);
        channel.runPendingTasks();
        return channel;
    }

    private static AtomicInteger countReads(EmbeddedChannel channel) {
        final var reads = new AtomicInteger();
        channel.pipeline().addFirst(new ChannelDuplexHandler() {
            @Override
            public void read(ChannelHandlerContext ctx) throws Exception {
                reads.incrementAndGet();
                super.read(ctx);
            }
        });
        return reads;
    }

    private static DefaultHttpContent randomContent(int size) {
        return new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(size)));
    }

    /**
     * @return a request that is rejected on its headers alone, randomly for declaring too large a body or for an unsupported expectation
     */
    private static DefaultHttpRequest headerRejectedRequest(String uri) {
        return randomBoolean()
            ? requestWithHeader(uri, CONTENT_LENGTH.toString(), MAX_CONTENT_LENGTH + 1)
            : requestWithHeader(uri, HttpHeaderNames.EXPECT.toString(), randomIdentifier());
    }

    private static HttpResponseStatus headerRejectionStatus(HttpRequest request) {
        return request.headers().contains(CONTENT_LENGTH)
            ? HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE
            : HttpResponseStatus.EXPECTATION_FAILED;
    }

    private static void assertClosingResponse(Object message, HttpResponseStatus expectedStatus) {
        final var response = asInstanceOf(FullHttpResponse.class, message);
        try {
            assertThat(response.status(), equalTo(expectedStatus));
            assertEquals("close", response.headers().get(HttpHeaderNames.CONNECTION));
            assertEquals("0", response.headers().get(CONTENT_LENGTH));
        } finally {
            response.release();
        }
    }

    /**
     * A request whose headers are rejected while the response to the previous request is held back, with its body already in flight: the
     * body must be released without anything being read, and the rejection must wait for, and follow, the complete earlier response.
     */
    public void testHeaderRejectionWithBodyInFlightWaitsForPendingResponse() {
        final var recorder = new BodyRecorder();
        final var channel = readCountingChannel(recorder);
        try {
            final var reads = countReads(channel);
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.runPendingTasks();
            reads.set(0);

            final var rejected = headerRejectedRequest("/second");
            final var body = randomContent(between(1, 10));
            final var lastBody = new DefaultLastHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 10))));
            channel.writeInbound(rejected, body, lastBody);
            channel.runPendingTasks();
            assertEquals("the body must be released", 0, body.refCnt());
            assertEquals("the last body must be released", 0, lastBody.refCnt());
            assertThat("nothing may be written while the first response is pending", drainOutbound(channel), empty());
            assertTrue(channel.isOpen());
            assertEquals("must not read while the rejection is pending", 0, reads.get());

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            channel.runPendingTasks();
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertClosingResponse(messages.get(1), headerRejectionStatus(rejected));
            assertFalse(channel.isOpen());
            assertNull("rejected request must not be dispatched", channel.readInbound());
            assertEquals("must not read after the first response is flushed", 0, reads.get());
        } finally {
            recorder.releaseChunks();
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A request with no declared length which is accepted and dispatched, but whose body then exceeds the limit mid-body while the response
     * to the previous request is held back. The oversized content is released, the body's consumer is told, nothing more is read, and the
     * 413 follows the earlier response. If {@code expectContinue} then the 100 Continue is not sent, since it would overtake that response,
     * but the body is still counted and rejected.
     */
    private void runMidBodyRejectionBehindPendingResponse(boolean expectContinue) {
        final var recorder = new BodyRecorder();
        final var channel = readCountingChannel(recorder);
        try {
            final var reads = countReads(channel);
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final var second = new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/second");
            if (expectContinue) {
                second.headers().set(HttpHeaderNames.EXPECT, HttpHeaderValues.CONTINUE);
            }
            channel.writeInbound(second);
            assertNotNull("accepted request must be dispatched", channel.readInbound());
            channel.runPendingTasks();
            reads.set(0);

            int sent = 0;
            DefaultHttpContent oversized;
            while (true) {
                final var content = randomContent(between(1, MAX_CONTENT_LENGTH));
                sent += content.content().readableBytes();
                channel.writeInbound(content);
                if (sent > MAX_CONTENT_LENGTH) {
                    oversized = content;
                    break;
                }
                assertFalse("not yet over the limit", recorder.closed.get());
            }
            channel.runPendingTasks();
            assertEquals("the oversized content must be released", 0, oversized.refCnt());
            assertTrue("the body's consumer must be told", recorder.closed.get());
            assertThat("nothing may be written while the first response is pending", drainOutbound(channel), empty());
            assertEquals("must not read after rejecting", 0, reads.get());

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            channel.runPendingTasks();
            final var messages = drainOutbound(channel);
            assertThat("no 100 Continue may overtake the first response", messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertClosingResponse(messages.get(1), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
            assertFalse(channel.isOpen());
            assertEquals("must not read after the first response is flushed", 0, reads.get());
        } finally {
            recorder.releaseChunks();
            channel.finishAndReleaseAll();
        }
    }

    public void testMidBodyRejectionWaitsForPendingResponse() {
        runMidBodyRejectionBehindPendingResponse(false);
    }

    public void testMidBodyRejectionWithOmittedContinueWaitsForPendingResponse() {
        runMidBodyRejectionBehindPendingResponse(true);
    }

    /**
     * Whatever else arrives after a request has been rejected, while the earlier response is still pending, is released without being
     * dispatched or read, and does not produce a second response.
     */
    public void testMessagesAfterRejectionAreDiscarded() {
        final var recorder = new BodyRecorder();
        final var channel = readCountingChannel(recorder);
        try {
            final var reads = countReads(channel);
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.runPendingTasks();
            reads.set(0);

            final var rejected = headerRejectedRequest("/second");
            final var secondBody = randomContent(between(1, 10));
            channel.writeInbound(rejected, secondBody);
            final var thirdBody = new DefaultLastHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 10))));
            channel.writeInbound(new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/third"), thirdBody);
            final var moreBody = randomContent(between(1, 10));
            channel.writeInbound(moreBody);
            channel.runPendingTasks();

            assertEquals(0, secondBody.refCnt());
            assertEquals(0, thirdBody.refCnt());
            assertEquals(0, moreBody.refCnt());
            assertNull("nothing after the rejection may be dispatched", channel.readInbound());
            assertThat(drainOutbound(channel), empty());
            assertEquals("must not read after rejecting", 0, reads.get());

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            channel.runPendingTasks();
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertClosingResponse(messages.get(1), headerRejectionStatus(rejected));
            assertFalse(channel.isOpen());
            assertEquals("must not read after the first response is flushed", 0, reads.get());
        } finally {
            recorder.releaseChunks();
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The rejection must wait for a chunked response which is between parts, not just for one that has not started, and follow its last
     * part.
     */
    public void testRejectionWaitsForChunkedResponseContinuation() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final var promise = channel.newPromise();
            final var continuation = startChunkedResponse(channel, first, promise);

            final var rejected = headerRejectedRequest("/second");
            final var body = randomContent(between(1, 10));
            channel.writeInbound(rejected, body);
            channel.runPendingTasks();
            assertEquals(0, body.refCnt());
            assertThat("nothing may be written while the response awaits a continuation", drainOutbound(channel), empty());
            assertTrue(channel.isOpen());

            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("last")));
            channel.runPendingTasks();
            assertTrue(promise.isSuccess());
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            final var lastChunk = asInstanceOf(LastHttpContent.class, messages.get(0));
            try {
                assertEquals("last", lastChunk.content().toString(StandardCharsets.UTF_8));
            } finally {
                lastChunk.release();
            }
            assertClosingResponse(messages.get(1), headerRejectionStatus(rejected));
            assertFalse(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * If the channel closes while the rejection is still waiting behind earlier responses, nothing is written and nothing leaks: the body
     * is released, the promise of the queued response is failed, and that of the chunked response awaiting a continuation is failed
     * once it arrives.
     */
    public void testChannelClosedWhileRejectionIsPending() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final var firstPromise = channel.newPromise();
            final var continuation = startChunkedResponse(channel, first, firstPromise);

            channel.writeInbound(createHttpRequest("/second"));
            final Netty4HttpRequest second = channel.readInbound();
            final var secondPromise = channel.newPromise();
            channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")), secondPromise);
            assertFalse(secondPromise.isDone());

            final var body = randomContent(between(1, 10));
            channel.writeInbound(headerRejectedRequest("/third"), body);
            assertEquals(0, body.refCnt());
            assertThat(drainOutbound(channel), empty());

            channel.close();
            channel.runPendingTasks();
            assertThat("nothing may be written once closed", drainOutbound(channel), empty());
            assertDoneWithClosedChannel(secondPromise);

            // the promise of a response which is awaiting its continuation completes once that arrives, without any further output
            assertFalse(firstPromise.isDone());
            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("last")));
            channel.runPendingTasks();
            assertDoneWithClosedChannel(firstPromise);
            assertThat(drainOutbound(channel), empty());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testContinueExpectedClearedAndSent() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(requestWithHeader("/", HttpHeaderNames.EXPECT.toString(), HttpHeaderValues.CONTINUE));
            assertStatus(channel.readOutbound(), HttpResponseStatus.CONTINUE);
            final Netty4HttpRequest request = channel.readInbound();
            assertFalse(request.getNettyRequest().headers().contains(HttpHeaderNames.EXPECT));
            assertTrue(channel.isOpen());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static DefaultHttpRequest contentlessRequestExpectingContinue(boolean withZeroContentLength) {
        final var request = requestWithHeader("/second", HttpHeaderNames.EXPECT.toString(), HttpHeaderValues.CONTINUE);
        if (withZeroContentLength) {
            request.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
        }
        return request;
    }

    /**
     * A request that has no content is dispatched immediately, with no need to wait for the client to continue, and still gets its
     * {@code 100 Continue} (when no earlier response is pending), whether or not it declares {@code Content-Length: 0}.
     */
    public void testContentlessRequestExpectingContinueDispatchedImmediately() {
        for (boolean withZeroContentLength : new boolean[] { false, true }) {
            final var channel = contentSizeAndPipeliningChannel();
            try {
                channel.writeInbound(contentlessRequestExpectingContinue(withZeroContentLength));
                final Netty4HttpRequest request = channel.readInbound();
                assertNotNull("request must be dispatched without waiting for any content", request);
                assertFalse(request.getNettyRequest().headers().contains(HttpHeaderNames.EXPECT));
                assertStatus(channel.readOutbound(), HttpResponseStatus.CONTINUE);
                assertNull(channel.readOutbound());

                channel.writeAndFlush(request.createResponse(RestStatus.OK, new BytesArray("ok")));
                assertReadFullResponse(channel.readOutbound(), "ok");
                assertTrue(channel.isOpen());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    /**
     * Even when the {@code 100 Continue} has to wait for an earlier response, a request with no content is dispatched straight away.
     */
    public void testContentlessRequestExpectingContinueDispatchedBehindPendingResponse() {
        for (boolean withZeroContentLength : new boolean[] { false, true }) {
            final var channel = contentSizeAndPipeliningChannel();
            try {
                channel.writeInbound(createHttpRequest("/first"));
                final Netty4HttpRequest first = channel.readInbound();

                channel.writeInbound(contentlessRequestExpectingContinue(withZeroContentLength));
                final Netty4HttpRequest second = channel.readInbound();
                assertNotNull("request must be dispatched without waiting for any content", second);
                assertThat(drainOutbound(channel), empty());

                channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")));
                assertThat("second response must wait for the first", drainOutbound(channel), empty());
                channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
                final var messages = drainOutbound(channel);
                assertThat(messages, hasSize(2));
                assertReadFullResponse(messages.get(0), "first");
                assertReadFullResponse(messages.get(1), "second");
                assertTrue(channel.isOpen());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    /**
     * Once its final response has been written there is no longer anything for a {@code 100 Continue} to continue, so none is sent.
     */
    public void testContinueNotSentAfterFinalResponseAlreadyWritten() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeInbound(contentlessRequestExpectingContinue(randomBoolean()));
            final Netty4HttpRequest second = channel.readInbound();

            channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")));
            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            final var messages = drainOutbound(channel);
            assertThat(messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertReadFullResponse(messages.get(1), "second");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The {@code 100 Continue} must not be written into, or ahead of, an earlier chunked response that is still being written, but is
     * sent once that response completes.
     */
    public void testContinueWaitsForChunkedResponseToComplete() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            final var firstPromise = channel.newPromise();
            final var continuation = startChunkedResponse(channel, first, firstPromise);

            channel.writeInbound(contentlessRequestExpectingContinue(randomBoolean()));
            assertNotNull("request must be dispatched without waiting", channel.readInbound());
            assertThat("100 Continue must not interleave with the chunked response", drainOutbound(channel), empty());

            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("last")));
            channel.runPendingTasks();
            assertTrue(firstPromise.isSuccess());
            final var messages = drainOutbound(channel);
            try {
                assertThat(messages, hasSize(2));
                assertEquals("last", asInstanceOf(LastHttpContent.class, messages.get(0)).content().toString(StandardCharsets.UTF_8));
                assertStatus(messages.get(1), HttpResponseStatus.CONTINUE);
            } finally {
                messages.forEach(m -> {
                    if (m instanceof ByteBufHolder holder) {
                        holder.release();
                    }
                });
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Reading another request means the earlier one was complete, so its still-deferred {@code 100 Continue} is no longer wanted.
     */
    public void testDeferredContinueDroppedWhenLaterRequestRead() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeInbound(contentlessRequestExpectingContinue(randomBoolean()));
            final Netty4HttpRequest second = channel.readInbound();
            channel.writeInbound(LastHttpContent.EMPTY_LAST_CONTENT);
            channel.writeInbound(createHttpRequest("/third"));
            final Netty4HttpRequest third = channel.readInbound();

            channel.writeAndFlush(second.createResponse(RestStatus.OK, new BytesArray("second")));
            assertThat(drainOutbound(channel), empty());
            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            final var messages = drainOutbound(channel);
            assertThat("no 100 Continue for the second or third request", messages, hasSize(2));
            assertReadFullResponse(messages.get(0), "first");
            assertReadFullResponse(messages.get(1), "second");
            assertNotNull(third);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * If the response to the request awaiting its {@code 100 Continue} has already started being written there is nothing to continue.
     */
    public void testDeferredContinueDroppedWhenOwnResponseStarted() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeInbound(contentlessRequestExpectingContinue(randomBoolean()));
            final Netty4HttpRequest second = channel.readInbound();

            final var continuation = new SetOnce<ActionListener<ChunkedRestResponseBodyPart>>();
            channel.writeAndFlush(
                second.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(1, new BytesArray("second"), continuation))
            );
            assertThat(drainOutbound(channel), empty());

            final var firstFuture = channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            assertNull("writing must not fail, e.g. by trying to interleave a 100 Continue", firstFuture.cause());
            final var messages = drainOutbound(channel);
            try {
                assertThat(messages, hasSize(3));
                assertReadFullResponse(messages.get(0), "first");
                assertThat(messages.get(1), instanceOf(Netty4ChunkedHttpResponse.class));
                assertThat(messages.get(2), instanceOf(DefaultHttpContent.class));
            } finally {
                messages.stream().skip(2).forEach(m -> ((ByteBufHolder) m).release());
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * If the request awaiting its {@code 100 Continue} is itself rejected (here for an oversized first chunk) then the closing response
     * replaces it and no {@code 100 Continue} is sent.
     */
    public void testDeferredContinueDroppedWhenRequestRejected() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();

            channel.writeInbound(chunkedRequestExpecting(HttpHeaderValues.CONTINUE));
            assertThat(drainOutbound(channel), empty());
            channel.writeInbound(randomContent(MAX_CONTENT_LENGTH + 1));
            assertThat(drainOutbound(channel), empty());

            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")));
            assertReadFullResponse(channel.readOutbound(), "first");
            assertRejectedAndClosed(channel, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Closing the channel while the {@code 100 Continue} is deferred discards it: nothing is written and the pending response fails.
     */
    public void testDeferredContinueDiscardedWhenChannelClosed() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(createHttpRequest("/first"));
            final Netty4HttpRequest first = channel.readInbound();
            channel.writeInbound(contentlessRequestExpectingContinue(randomBoolean()));
            assertNotNull(channel.readInbound());

            channel.close();
            channel.runPendingTasks();
            final var promise = channel.newPromise();
            channel.writeAndFlush(first.createResponse(RestStatus.OK, new BytesArray("first")), promise);
            assertDoneWithClosedChannel(promise);
            assertThat(drainOutbound(channel), empty());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static DefaultHttpRequest chunkedRequest() {
        final var request = new DefaultHttpRequest(HTTP_1_1, HttpMethod.POST, "/");
        HttpUtil.setTransferEncodingChunked(request, true);
        return request;
    }

    public void testChunkedRequestHeldUntilFirstChunk() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.config().setAutoRead(false);
            channel.runPendingTasks();
            final var reads = new AtomicInteger();
            channel.pipeline().addFirst(new ChannelDuplexHandler() {
                @Override
                public void read(ChannelHandlerContext ctx) throws Exception {
                    reads.incrementAndGet();
                    super.read(ctx);
                }
            });
            channel.writeInbound(chunkedRequest());
            channel.runPendingTasks();
            assertNull("request must be held until the first chunk arrives", channel.readInbound());
            assertEquals("must read the first chunk", 1, reads.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private Netty4HttpPipeliningHandler dispatchingTestHttpHandler(
        Consumer<Netty4HttpRequest> onDispatch,
        Consumer<Throwable> onException
    ) {
        return dispatchingTestHttpHandler(onDispatch, onException, new ThreadWatchdog.ActivityTracker());
    }

    private Netty4HttpPipeliningHandler dispatchingTestHttpHandler(
        Consumer<Netty4HttpRequest> onDispatch,
        Consumer<Throwable> onException,
        ThreadWatchdog.ActivityTracker activityTracker
    ) {
        return new Netty4HttpPipeliningHandler(Integer.MAX_VALUE, MAX_CONTENT_LENGTH, httpServerTransport(), activityTracker, "http") {
            @Override
            protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                onDispatch.accept(pipelinedRequest);
            }

            @Override
            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                onException.accept(cause);
            }
        };
    }

    /**
     * If the request is released while it is being dispatched, before it could have asked for its first chunk, the first chunk is released.
     */
    public void testFirstChunkReleasedIfRequestReleasedDuringDispatch() {
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(Netty4HttpRequest::release, e -> fail(e)));
        try {
            final var body = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(body));
            channel.runPendingTasks();
            assertEquals(0, body.refCnt());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * If dispatching the request fails, the first chunk is released.
     */
    public void testFirstChunkReleasedIfDispatchFails() {
        final var caught = new ArrayList<Throwable>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(request -> {
            request.release();
            throw new IllegalStateException("simulated");
        }, caught::add));
        try {
            final var body = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(body));
            channel.runPendingTasks();
            assertThat(caught, hasSize(1));
            assertEquals(0, body.refCnt());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Closing the body stream of one request releases only that request's held first chunk, not that of a later request on the connection.
     */
    public void testClosingStreamDoesNotReleaseLaterRequestsFirstChunk() {
        final var requests = new ArrayList<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requests::add, e -> fail(e)));
        try {
            final var firstBody = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
            final var secondBody = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
            channel.writeInbound(chunkedRequest(), new DefaultLastHttpContent(firstBody));
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(secondBody));
            assertThat(requests, hasSize(2));

            requests.get(0).body().asStream().close();
            channel.runPendingTasks();
            assertEquals("first request's chunk released", 0, firstBody.refCnt());
            assertEquals("second request's chunk still held", 1, secondBody.refCnt());

            requests.get(1).body().asStream().close();
            channel.runPendingTasks();
            assertEquals("second request's chunk released", 0, secondBody.refCnt());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The held first chunk is released even if closing the chunk handler throws.
     */
    public void testHeldFirstChunkReleasedIfHandlerCloseThrows() {
        final var requestRef = new SetOnce<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requestRef::set, e -> fail(e)));
        try {
            final var body = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(body));
            final var stream = requestRef.get().body().asStream();
            stream.setHandler(new HttpBody.ChunkHandler() {
                @Override
                public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                    chunk.close();
                }

                @Override
                public void close() {
                    throw new IllegalStateException("simulated");
                }
            });
            expectThrows(IllegalStateException.class, stream::close);
            assertEquals("held chunk released", 0, body.refCnt());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A consumer which asks for the next chunk and then closes the stream may see its request rejected for exceeding the size limit
     * once the chunk arrives. No further reads may then be requested, since the rest of the body must not be read or decompressed.
     */
    public void testNoReadsAfterRejectionOfStreamClosedWhileChunkRequested() {
        final var requestRef = new SetOnce<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requestRef::set, e -> fail(e)));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[1])));
            final var stream = requestRef.get().body().asStream();
            stream.setHandler(new HttpBody.ChunkHandler() {
                @Override
                public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                    chunk.close();
                }

                @Override
                public void close() {}
            });
            stream.next();
            channel.runPendingTasks();

            final var reads = new AtomicInteger();
            channel.pipeline().addFirst(new ChannelDuplexHandler() {
                @Override
                public void read(ChannelHandlerContext ctx) throws Exception {
                    reads.incrementAndGet();
                    super.read(ctx);
                }
            });
            stream.next();
            stream.close();
            channel.runPendingTasks();
            final int readsBeforeRejection = reads.get();

            final var oversized = new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[MAX_CONTENT_LENGTH + 1]));
            channel.writeInbound(oversized);
            channel.runPendingTasks();
            assertEquals(0, oversized.refCnt());
            assertEquals("no reads once rejected", readsBeforeRejection, reads.get());
            assertRejectedAndClosed(channel, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The oversized chunk is already queued when the consumer asks for it and closes the stream. Flow control schedules its
     * delivery before the read scheduled by close(). An earlier pending response keeps the channel open after rejection.
     */
    public void testNoReadsAfterRejectionOfStreamClosedWhileChunkQueued() {
        final var requests = new ArrayList<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(new Netty4HttpFlowControlHandler(), dispatchingTestHttpHandler(request -> {
            requests.add(request);
            final var stream = request.body().asStream();
            stream.setHandler((chunk, isLast) -> {
                chunk.close();
                if (isLast == false) {
                    stream.next();
                    stream.close();
                }
            });
            stream.next();
        }, e -> fail(e)));
        try {
            channel.config().setAutoRead(false);
            channel.read();
            final var oversized = randomContent(MAX_CONTENT_LENGTH);
            final var readsAfterRejection = new AtomicInteger();
            channel.pipeline().addFirst(new ChannelDuplexHandler() {
                @Override
                public void read(ChannelHandlerContext ctx) throws Exception {
                    if (oversized.refCnt() == 0) {
                        readsAfterRejection.incrementAndGet();
                    }
                    super.read(ctx);
                }
            });
            channel.writeInbound(
                requestWithHeader("/first", CONTENT_LENGTH.toString(), 0),
                LastHttpContent.EMPTY_LAST_CONTENT,
                chunkedRequest(),
                randomContent(1),
                oversized
            );
            channel.runPendingTasks();
            assertThat(requests, hasSize(2));
            assertEquals(0, oversized.refCnt());
            assertTrue(channel.isOpen());
            assertNull(channel.readOutbound());

            channel.writeAndFlush(requests.get(0).createResponse(RestStatus.OK, new BytesArray("first")));
            channel.runPendingTasks();
            assertReadFullResponse(channel.readOutbound(), "first");
            assertRejectedAndClosed(channel, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
            assertEquals("no upstream reads after rejecting the queued chunk", 0, readsAfterRejection.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A failure in the consumer of the first chunk is reported like a failure in the consumer of any other chunk.
     */
    public void testFailureConsumingFirstChunkReachesExceptionCaught() {
        final var caught = new ArrayList<Throwable>();
        final var requestRef = new SetOnce<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requestRef::set, caught::add));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(10))));
            final var stream = requestRef.get().body().asStream();
            stream.setHandler((chunk, isLast) -> {
                chunk.close();
                throw new IllegalStateException("simulated");
            });
            stream.next();
            channel.runPendingTasks();
            assertThat(caught, hasSize(1));
            assertThat(caught.get(0), instanceOf(IllegalStateException.class));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A consumer which asks for the first chunk while the request is being dispatched, as the REST layer does, gets it straight away
     * rather than via a further event loop task, without disturbing the activity tracking of the dispatch itself.
     */
    public void testFirstChunkRequestedDuringDispatchIsDeliveredSynchronously() {
        final var delivered = new AtomicBoolean();
        final var deliveredBeforeDispatchReturned = new AtomicBoolean();
        final var activityTracker = new ThreadWatchdog.ActivityTracker();
        final var body = Unpooled.wrappedBuffer(randomByteArrayOfLength(between(1, 100)));
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(request -> {
            final var stream = request.body().asStream();
            stream.setHandler((chunk, isLast) -> {
                delivered.set(true);
                chunk.close();
            });
            stream.next();
            deliveredBeforeDispatchReturned.set(delivered.get());
        }, e -> fail(e), activityTracker));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(body));
            assertTrue("delivered before dispatch returned", deliveredBeforeDispatchReturned.get());
            assertEquals(0, body.refCnt());
            assertEquals("idle afterwards", 0, activityTracker.get() % 2);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * A failure consuming the first chunk reaches {@code exceptionCaught} with the default thread context, as a failure consuming any
     * other chunk does, even if the first chunk was requested while dispatching the request with a non-default thread context.
     */
    public void testFailureConsumingFirstChunkRequestedDuringDispatchSeesDefaultThreadContext() {
        final var threadContext = threadPool.getThreadContext();
        final var contextWasDefault = new ArrayList<Boolean>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(request -> {
            try (var ignored = threadContext.stashContext()) {
                // stashContext preserves tracing headers like this one, so only a fully empty context is the default context
                threadContext.putHeader(Task.X_OPAQUE_ID_HTTP_HEADER, "test-value");
                final var stream = request.body().asStream();
                stream.setHandler((chunk, isLast) -> {
                    chunk.close();
                    throw new IllegalStateException("simulated");
                });
                stream.next();
            }
        }, e -> contextWasDefault.add(threadContext.isDefaultContext())));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(10))));
            assertEquals(List.of(true), contextWasDefault);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * The consumer of the first chunk runs as part of the tracked activity of the event loop thread, as it does for any other chunk.
     */
    public void testConsumingFirstChunkIsTrackedAsActivity() {
        final var activityTracker = new ThreadWatchdog.ActivityTracker();
        final var requestRef = new SetOnce<Netty4HttpRequest>();
        final var channel = new EmbeddedChannel(dispatchingTestHttpHandler(requestRef::set, e -> fail(e), activityTracker));
        try {
            channel.writeInbound(chunkedRequest(), new DefaultHttpContent(Unpooled.wrappedBuffer(randomByteArrayOfLength(10))));
            assertEquals("idle between events", 0, activityTracker.get() % 2);
            final var activeWhileConsuming = new AtomicBoolean();
            final var stream = requestRef.get().body().asStream();
            stream.setHandler((chunk, isLast) -> {
                activeWhileConsuming.set(activityTracker.get() % 2 == 1);
                chunk.close();
            });
            stream.next();
            channel.runPendingTasks();
            assertTrue(activeWhileConsuming.get());
            assertEquals("idle again afterwards", 0, activityTracker.get() % 2);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testEmptyChunkedBodyHasTransferEncodingRemoved() {
        for (boolean empty : new boolean[] { true, false }) {
            final var channel = contentSizeAndPipeliningChannel();
            try {
                final var body = Unpooled.wrappedBuffer(empty ? new byte[0] : randomByteArrayOfLength(between(1, 100)));
                channel.writeInbound(chunkedRequest(), new DefaultLastHttpContent(body));
                final Netty4HttpRequest request = channel.readInbound();
                assertEquals(empty == false, HttpUtil.isTransferEncodingChunked(request.getNettyRequest()));
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    public void testFailedFirstChunkDispatchedAsBadRequest() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(chunkedRequest());
            final var failure = new IllegalArgumentException("invalid chunk size");
            final var chunk = new DefaultLastHttpContent();
            chunk.setDecoderResult(DecoderResult.failure(failure));
            channel.writeInbound(chunk);
            assertEquals(0, chunk.refCnt());
            final Netty4HttpRequest request = channel.readInbound();
            assertSame(failure, request.getInboundException());
            assertTrue(channel.isOpen());

            // the request kept the sequence number it was given when its headers arrived
            channel.writeAndFlush(request.createResponse(RestStatus.BAD_REQUEST, BytesArray.EMPTY));
            assertStatus(channel.readOutbound(), HttpResponseStatus.BAD_REQUEST);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testOversizedFirstChunkRejectedWithoutDispatchingHeldRequest() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            final var chunk = new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[MAX_CONTENT_LENGTH + 1]));
            channel.writeInbound(chunkedRequest(), chunk);
            assertEquals(0, chunk.refCnt());
            assertNull(channel.readInbound());
            assertRejectedAndClosed(channel, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static DefaultHttpRequest chunkedRequestExpecting(Object expectation) {
        final var request = requestWithHeader("/", HttpHeaderNames.EXPECT.toString(), expectation);
        HttpUtil.setTransferEncodingChunked(request, true);
        return request;
    }

    /**
     * A client that sends {@code Expect: 100-continue} withholds the body until it sees the interim response, so the response to a chunked
     * request must not wait for its first chunk, even though the request itself is held until then.
     */
    public void testContinueSentForChunkedRequestBeforeFirstChunk() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(chunkedRequestExpecting(HttpHeaderValues.CONTINUE));
            final var messages = drainOutbound(channel);
            assertThat("100 Continue must be sent without waiting for a chunk", messages, hasSize(1));
            assertStatus(messages.get(0), HttpResponseStatus.CONTINUE);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testUnsupportedExpectationRejectedForChunkedRequestBeforeFirstChunk() {
        final var channel = contentSizeAndPipeliningChannel();
        try {
            channel.writeInbound(chunkedRequestExpecting("unsupported"));
            assertRejectedAndClosed(channel, HttpResponseStatus.EXPECTATION_FAILED);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    /**
     * Every request, including one that is rejected, passes through the response compressor ahead of this handler, which queues the
     * {@code Accept-Encoding} of each request and pairs it with a response. The rejection must be sent through it too, otherwise the
     * queue is unbalanced.
     */
    public void testRejectionPairsWithCompressorAcceptEncoding() {
        final var channel = new EmbeddedChannel(new HttpContentCompressor(), getTestHttpHandler(MAX_CONTENT_LENGTH));
        try {
            final var first = new DefaultHttpRequest(HTTP_1_1, HttpMethod.GET, "/first");
            first.headers().set(HttpHeaderNames.ACCEPT_ENCODING, "gzip");
            channel.writeInbound(first, LastHttpContent.EMPTY_LAST_CONTENT);
            final Netty4HttpRequest firstRequest = channel.readInbound();

            final var second = requestWithHeader("/second", CONTENT_LENGTH.toString(), MAX_CONTENT_LENGTH + 1);
            second.headers().set(HttpHeaderNames.ACCEPT_ENCODING, "gzip");
            channel.writeInbound(second);

            channel.writeAndFlush(firstRequest.createResponse(RestStatus.OK, new BytesArray("first"))).syncUninterruptibly();
            final var messages = drainOutbound(channel);
            try {
                assertThat(messages.get(0), instanceOf(DefaultHttpResponse.class));
                assertStatus(messages.get(0), HttpResponseStatus.OK);
                final var last = messages.get(messages.size() - 1);
                assertThat(last, instanceOf(DefaultHttpResponse.class));
                assertStatus(last, HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
                assertFalse(channel.isOpen());
            } finally {
                messages.forEach(ReferenceCountUtil::release);
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    public void testResumesChunkedMessage() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final int chunks = randomIntBetween(2, 10);
        final HttpResponse response = request.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks, chunk));
        final ChannelPromise promise = embeddedChannel.newPromise();
        embeddedChannel.write(response, promise);
        assertFalse("should not be fully flushed right away", promise.isDone());
        assertThat(messagesSeen, hasSize(2));
        embeddedChannel.flush();
        assertTrue(promise.isDone());
        assertThat(messagesSeen, hasSize(chunks + 1));
        assertChunkedMessageAtIndex(messagesSeen, 0, chunks, chunk);
    }

    /**
     * The writability callback runs inside the flush that has just written a chunk, so the next chunk must not be rendered there: it would
     * let one response render chunk after chunk without returning to the event loop.
     */
    public void testChunkedWriteResumesOutsideTheWritabilityCallback() {
        final List<Object> messagesSeen = new ArrayList<>();
        final AtomicInteger rendered = new AtomicInteger();
        final List<Integer> renderedWhenWritable = new ArrayList<>();
        // After the pipelining handler in the pipeline, so it sees the event once that handler has dealt with it.
        final var writabilityRecorder = new ChannelInboundHandlerAdapter() {
            @Override
            public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
                if (ctx.channel().isWritable()) {
                    renderedWhenWritable.add(rendered.get());
                }
                super.channelWritabilityChanged(ctx);
            }
        };
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(
            capturingHandler(messagesSeen),
            getTestHttpHandler(),
            writabilityRecorder
        );
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        // Above the high watermark, so the channel is not writable after each chunk.
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final int chunks = randomIntBetween(2, 10);
        final ChunkedRestResponseBodyPart counting = countingBody(getRepeatedChunkResponseBody(chunks, chunk), rendered, Integer.MAX_VALUE);
        final ChannelPromise promise = embeddedChannel.newPromise();
        embeddedChannel.write(request.createResponse(RestStatus.OK, counting), promise);
        assertThat(rendered.get(), equalTo(1));
        assertFalse(promise.isDone());

        embeddedChannel.flush();

        assertThat("the channel became writable again", renderedWhenWritable, not(empty()));
        assertThat("the next chunk was rendered inside the writability callback", renderedWhenWritable.getFirst(), equalTo(1));
        assertTrue(promise.isDone());
        assertThat(rendered.get(), equalTo(chunks));
        assertThat(messagesSeen, hasSize(chunks + 1));
    }

    /**
     * The resume must be a scheduled task and not one passed to {@code execute}. The event loop collects its due scheduled tasks once per
     * pass, so a resume that is scheduled again by the task it ran waits for the next pass. An executed task is picked up in the same
     * pass, and the loop only checks its time budget every 64 tasks, so the chain could run for a long time.
     */
    public void testResumeIsScheduledOnTheEventLoop() {
        final AtomicInteger rendered = new AtomicInteger();
        final AtomicInteger renderedWhenWritable = new AtomicInteger(-1);
        final AtomicInteger renderedAfterScheduledTasks = new AtomicInteger(-1);
        // After the pipelining handler in the pipeline, so by the time it sees the event the resume has been scheduled. The pending tasks
        // of an EmbeddedChannel are not run until the outermost flush returns, so running only its scheduled tasks here tells which kind of
        // task the resume is: one passed to execute would not run.
        final var runScheduledTasks = new ChannelInboundHandlerAdapter() {
            @Override
            public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
                if (ctx.channel().isWritable() && renderedWhenWritable.get() == -1) {
                    renderedWhenWritable.set(rendered.get());
                    ((EmbeddedChannel) ctx.channel()).runScheduledPendingTasks();
                    renderedAfterScheduledTasks.set(rendered.get());
                }
                super.channelWritabilityChanged(ctx);
            }
        };
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(getTestHttpHandler(), runScheduledTasks);
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final ChunkedRestResponseBodyPart body = countingBody(
            getRepeatedChunkResponseBody(randomIntBetween(3, 10), chunk),
            rendered,
            Integer.MAX_VALUE
        );
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), embeddedChannel.newPromise());
        assertThat(rendered.get(), equalTo(1));

        embeddedChannel.flush();

        assertThat("the next chunk was rendered inside the writability callback", renderedWhenWritable.get(), equalTo(1));
        assertThat("the resume did not run as a scheduled task", renderedAfterScheduledTasks.get(), greaterThan(1));
    }

    /**
     * The watchdog must see a chunk that is rendered by the resumed write, as it did when the resume ran inside the writability callback
     * of the write throttling handler.
     */
    public void testResumedRenderIsTrackedByTheWatchdog() {
        final var watchdog = new ThreadWatchdog();
        final var activityTracker = watchdog.getActivityTrackerForCurrentThread();
        final var handler = new Netty4HttpPipeliningHandler(
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            httpServerTransport(),
            activityTracker,
            "http"
        ) {
            @Override
            protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                ctx.fireChannelRead(pipelinedRequest);
            }
        };
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(handler);
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final ChunkedRestResponseBodyPart repeated = getRepeatedChunkResponseBody(randomIntBetween(3, 10), chunk);
        final AtomicInteger rendered = new AtomicInteger();
        // The names of the threads that the watchdog finds stuck, checked twice as a thread is only stuck if it made no progress in
        // between.
        final List<List<String>> stuckAtFirstCheck = new ArrayList<>();
        final List<List<String>> stuckAtSecondCheck = new ArrayList<>();
        final ChunkedRestResponseBodyPart body = new ChunkedRestResponseBodyPart() {
            @Override
            public boolean isPartComplete() {
                return repeated.isPartComplete();
            }

            @Override
            public boolean isLastPart() {
                return repeated.isLastPart();
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                repeated.getNextPart(listener);
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
                if (rendered.incrementAndGet() == 2) {
                    // The first chunk after the one of the first write, so it is rendered by the resumed write. Only this one is checked:
                    // the
                    // watchdog keeps what it observed, so the next chunk of the same activity would be reported as stuck at the first
                    // check.
                    stuckAtFirstCheck.add(ThreadWatchdogHelper.getStuckThreadNames(watchdog));
                    stuckAtSecondCheck.add(ThreadWatchdogHelper.getStuckThreadNames(watchdog));
                }
                return repeated.encodeChunk(sizeHint, recycler);
            }

            @Override
            public String getResponseContentTypeString() {
                return repeated.getResponseContentTypeString();
            }
        };
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), embeddedChannel.newPromise());
        embeddedChannel.flush();

        assertThat("the resumed write rendered a chunk", stuckAtSecondCheck, not(empty()));
        for (var stuck : stuckAtFirstCheck) {
            assertThat(stuck, empty());
        }
        for (var stuck : stuckAtSecondCheck) {
            assertThat("the thread is active while the resumed write renders", stuck, equalTo(List.of(Thread.currentThread().getName())));
        }
        // thread is idle again
        assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), empty());
        assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), empty());
    }

    /** The resume is scheduled when the channel becomes writable, and the channel can close before it runs. */
    public void testChannelClosedWhileResumeIsPending() {
        final List<Object> messagesSeen = new ArrayList<>();
        final AtomicInteger rendered = new AtomicInteger();
        // After the pipelining handler in the pipeline, so by the time it sees the event the resume has been scheduled.
        final var closer = new ChannelInboundHandlerAdapter() {
            @Override
            public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
                if (ctx.channel().isWritable()) {
                    // Through the context, as EmbeddedChannel#close would first run the pending tasks, which a real event loop does not.
                    ctx.close();
                }
                super.channelWritabilityChanged(ctx);
            }
        };
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler(), closer);
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final ChunkedRestResponseBodyPart body = countingBody(
            getRepeatedChunkResponseBody(randomIntBetween(2, 10), chunk),
            rendered,
            Integer.MAX_VALUE
        );
        final ChannelPromise promise = embeddedChannel.newPromise();
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), promise);
        assertThat(rendered.get(), equalTo(1));

        embeddedChannel.flush();
        embeddedChannel.runPendingTasks();

        assertFalse(embeddedChannel.isOpen());
        assertDoneWithClosedChannel(promise);
        assertThat("no chunk is rendered once the channel is closed", rendered.get(), equalTo(1));
    }

    public void testEncodeFailureWhenResumed() {
        final List<Object> messagesSeen = new ArrayList<>();
        final AtomicInteger rendered = new AtomicInteger();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        // The second chunk is encoded by the resumed write, not by the first write.
        final ChunkedRestResponseBodyPart body = countingBody(getRepeatedChunkResponseBody(randomIntBetween(3, 10), chunk), rendered, 2);
        final ChannelPromise promise = embeddedChannel.newPromise();
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), promise);
        assertThat(rendered.get(), equalTo(1));
        assertFalse(promise.isDone());

        embeddedChannel.flush();

        assertThat(rendered.get(), equalTo(2));
        assertTrue(promise.isDone());
        assertFalse(promise.isSuccess());
        assertFalse(embeddedChannel.isOpen());
    }

    public void testResumesAfterChunkedMessage() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        embeddedChannel.writeInbound(createHttpRequest("/chunked2"));
        final Netty4HttpRequest request1 = embeddedChannel.readInbound();
        final Netty4HttpRequest request2 = embeddedChannel.readInbound();

        final int chunks1 = randomIntBetween(2, 10);
        final int chunks2 = randomIntBetween(2, 10);
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final HttpResponse response1 = request1.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks1, chunk));
        final HttpResponse response2 = request2.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks2, chunk));
        final ChannelPromise promise1 = embeddedChannel.newPromise();
        final ChannelPromise promise2 = embeddedChannel.newPromise();
        if (randomBoolean()) {
            // randomly write messages out of order
            embeddedChannel.write(response2, promise2);
            embeddedChannel.write(response1, promise1);
        } else {
            embeddedChannel.write(response1, promise1);
            embeddedChannel.write(response2, promise2);
        }
        assertFalse("should not be fully flushed right away", promise1.isDone());
        assertThat(messagesSeen, hasSize(2));
        embeddedChannel.flush();
        assertTrue(promise1.isDone());
        assertThat(messagesSeen, hasSize(chunks1 + chunks2 + 2));
        assertChunkedMessageAtIndex(messagesSeen, 0, chunks1, chunk);
        assertChunkedMessageAtIndex(messagesSeen, chunks1 + 1, chunks2, chunk);
        assertTrue(promise2.isDone());
    }

    public void testResumesSingleAfterChunkedMessage() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        embeddedChannel.writeInbound(createHttpRequest("/single"));
        final Netty4HttpRequest request1 = embeddedChannel.readInbound();
        final Netty4HttpRequest request2 = embeddedChannel.readInbound();

        final int chunks1 = randomIntBetween(2, 10);
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final HttpResponse response1 = request1.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks1, chunk));
        final BytesReference single = new BytesArray(
            randomByteArrayOfLength(randomIntBetween(1, embeddedChannel.config().getWriteBufferHighWaterMark()))
        );
        final HttpResponse response2 = request2.createResponse(RestStatus.OK, single);
        final ChannelPromise promise1 = embeddedChannel.newPromise();
        final ChannelPromise promise2 = embeddedChannel.newPromise();
        if (randomBoolean()) {
            // randomly write messages out of order
            embeddedChannel.write(response2, promise2);
            embeddedChannel.write(response1, promise1);
        } else {
            embeddedChannel.write(response1, promise1);
            embeddedChannel.write(response2, promise2);
        }
        assertFalse("should not be fully flushed right away", promise1.isDone());
        assertThat(messagesSeen, hasSize(2));
        embeddedChannel.flush();
        assertTrue(promise1.isDone());
        assertThat(messagesSeen, hasSize(chunks1 + 1 + 1));
        assertChunkedMessageAtIndex(messagesSeen, 0, chunks1, chunk);
        assertThat(messagesSeen.get(chunks1 + 1), instanceOf(Netty4FullHttpResponse.class));
        assertContentAtIndexEquals(messagesSeen, chunks1 + 1, single);
        assertTrue(promise2.isDone());
    }

    public void testChunkedResumesAfterSingleMessage() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request1 = embeddedChannel.readInbound();
        embeddedChannel.writeInbound(createHttpRequest("/chunked2"));
        final Netty4HttpRequest request2 = embeddedChannel.readInbound();

        final int chunks2 = randomIntBetween(2, 10);
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final HttpResponse response1 = request1.createResponse(RestStatus.OK, chunk);
        final HttpResponse response2 = request2.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks2, chunk));
        final ChannelPromise promise1 = embeddedChannel.newPromise();
        final ChannelPromise promise2 = embeddedChannel.newPromise();
        if (randomBoolean()) {
            // randomly write messages out of order
            embeddedChannel.write(response2, promise2);
            assertTrue(embeddedChannel.isWritable());
            embeddedChannel.write(response1, promise1);
            assertFalse(embeddedChannel.isWritable());
        } else {
            embeddedChannel.write(response1, promise1);
            assertFalse(embeddedChannel.isWritable());
            embeddedChannel.write(response2, promise2);
        }
        assertFalse("should not be fully flushed right away", promise1.isDone());
        assertThat("unexpected [" + messagesSeen + "]", messagesSeen, hasSize(1));
        embeddedChannel.flush();
        assertTrue(promise1.isDone());
        assertThat(messagesSeen, hasSize(chunks2 + 2));
        assertThat(messagesSeen.get(0), instanceOf(Netty4FullHttpResponse.class));
        assertChunkedMessageAtIndex(messagesSeen, 1, chunks2, chunk);
        assertTrue(promise2.isDone());
    }

    public void testChunkedWithSmallChunksResumesAfterSingleMessage() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request1 = embeddedChannel.readInbound();
        embeddedChannel.writeInbound(createHttpRequest("/chunked2"));
        final Netty4HttpRequest request2 = embeddedChannel.readInbound();

        final int chunks2 = randomIntBetween(2, 10);
        final HttpResponse response1 = request1.createResponse(
            RestStatus.OK,
            new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1))
        );
        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(randomIntBetween(10, 512)));
        final HttpResponse response2 = request2.createResponse(RestStatus.OK, getRepeatedChunkResponseBody(chunks2, chunk));
        final ChannelPromise promise1 = embeddedChannel.newPromise();
        final ChannelPromise promise2 = embeddedChannel.newPromise();
        if (randomBoolean()) {
            // randomly write messages out of order
            embeddedChannel.write(response2, promise2);
            assertTrue(embeddedChannel.isWritable());
            embeddedChannel.write(response1, promise1);
            assertFalse(embeddedChannel.isWritable());
        } else {
            embeddedChannel.write(response1, promise1);
            assertFalse(embeddedChannel.isWritable());
            embeddedChannel.write(response2, promise2);
        }
        assertFalse("should not be fully flushed right away", promise1.isDone());
        assertThat("unexpected [" + messagesSeen + "]", messagesSeen, hasSize(1));
        embeddedChannel.flush();
        assertTrue(promise1.isDone());
        assertThat(messagesSeen, hasSize(chunks2 + 2));
        assertThat(messagesSeen.get(0), instanceOf(Netty4FullHttpResponse.class));
        assertChunkedMessageAtIndex(messagesSeen, 1, chunks2, chunk);
        assertTrue(promise2.isDone());
    }

    public void testPipeliningRequestsAreReleasedAfterFailureOnChunked() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest chunkedResponseRequest = embeddedChannel.readInbound();

        final BytesReference chunk = new BytesArray(randomByteArrayOfLength(embeddedChannel.config().getWriteBufferHighWaterMark() + 1));
        final HttpResponse chunkedResponse = chunkedResponseRequest.createResponse(
            RestStatus.OK,
            getRepeatedChunkResponseBody(randomIntBetween(2, 10), chunk)
        );
        final ChannelPromise chunkedWritePromise = embeddedChannel.newPromise();
        embeddedChannel.write(chunkedResponse, chunkedWritePromise);

        for (int i = 0; i < randomIntBetween(5, 10); i++) {
            embeddedChannel.writeInbound(createHttpRequest("/" + i));
        }

        Netty4HttpRequest inbound;
        ArrayList<Netty4HttpRequest> requests = new ArrayList<>();
        while ((inbound = embeddedChannel.readInbound()) != null) {
            requests.add(inbound);
        }

        ArrayList<ChannelPromise> promises = new ArrayList<>();
        for (Netty4HttpRequest request : requests) {
            ChannelPromise promise = embeddedChannel.newPromise();
            promises.add(promise);
            Netty4FullHttpResponse resp = request.createResponse(RestStatus.OK, BytesArray.EMPTY);
            embeddedChannel.write(resp, promise);
        }
        assertFalse(chunkedWritePromise.isDone());
        for (ChannelPromise promise : promises) {
            assertFalse(promise.isDone());
        }
        embeddedChannel.close().syncUninterruptibly();
        assertDoneWithClosedChannel(chunkedWritePromise);
        for (ChannelPromise promise : promises) {
            assertDoneWithClosedChannel(promise);
        }
        // we wrote the first chunk and its headers only
        assertThat(messagesSeen, hasSize(2));
        assertThat(messagesSeen.get(0), instanceOf(Netty4ChunkedHttpResponse.class));
        assertThat(messagesSeen.get(1), instanceOf(DefaultHttpContent.class));
    }

    public void testReleasesEncodedChunkIfWriteSetupFails() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        final AtomicBoolean encoded = new AtomicBoolean();
        final List<ReleasableBytesReference> chunks = new ArrayList<>();
        final AtomicBoolean released = new AtomicBoolean();
        final ChunkedRestResponseBodyPart body = new ChunkedRestResponseBodyPart() {
            @Override
            public boolean isPartComplete() {
                // Fails once the chunk is encoded, before the handler has written it.
                if (encoded.get()) {
                    throw new IllegalStateException("simulated failure after encoding");
                }
                return false;
            }

            @Override
            public boolean isLastPart() {
                return true;
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                fail("no continuations here");
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
                assertTrue(encoded.compareAndSet(false, true));
                final var chunk = new ReleasableBytesReference(
                    new BytesArray(randomByteArrayOfLength(between(1, 1024))),
                    () -> released.set(true)
                );
                // An extra reference, so that a second release by the handler would release the chunk.
                chunk.mustIncRef();
                chunks.add(chunk);
                return chunk;
            }

            @Override
            public String getResponseContentTypeString() {
                return "application/octet-stream";
            }
        };
        final ChannelPromise promise = embeddedChannel.newPromise();
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), promise);
        embeddedChannel.flush();
        embeddedChannel.runPendingTasks();

        assertThat(chunks, hasSize(1));
        assertTrue(promise.isDone());
        assertFalse(promise.isSuccess());
        assertFalse(embeddedChannel.isOpen());
        assertFalse("the handler released the chunk more than once", released.get());

        // Dropping the extra reference releases the chunk only if the handler released its own.
        chunks.getFirst().decRef();
        assertTrue("the handler never released the chunk", released.get());
    }

    public void testReleasesPendingChunkOnceWhenChannelCloses() {
        final List<Object> messagesSeen = new ArrayList<>();
        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(capturingHandler(messagesSeen), getTestHttpHandler());
        embeddedChannel.writeInbound(createHttpRequest("/chunked"));
        final Netty4HttpRequest request = embeddedChannel.readInbound();
        // Above the high watermark, so the channel is not writable after the first chunk and no other chunk is encoded.
        final int chunkSize = embeddedChannel.config().getWriteBufferHighWaterMark() + 1;
        final List<ReleasableBytesReference> chunks = new ArrayList<>();
        final AtomicInteger released = new AtomicInteger();
        final ChunkedRestResponseBodyPart body = new ChunkedRestResponseBodyPart() {
            @Override
            public boolean isPartComplete() {
                return false;
            }

            @Override
            public boolean isLastPart() {
                return true;
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                fail("no continuations here");
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
                final var chunk = new ReleasableBytesReference(
                    new BytesArray(randomByteArrayOfLength(chunkSize)),
                    released::incrementAndGet
                );
                chunks.add(chunk);
                return chunk;
            }

            @Override
            public String getResponseContentTypeString() {
                return "application/octet-stream";
            }
        };
        final ChannelPromise promise = embeddedChannel.newPromise();
        // Written but not flushed, so the chunk's write is pending.
        embeddedChannel.write(request.createResponse(RestStatus.OK, body), promise);
        assertThat(chunks, hasSize(1));
        assertEquals("the chunk must not be released while its write is pending", 0, released.get());
        assertFalse(promise.isDone());

        // An extra reference, so that a second release by the handler would release the chunk.
        final ReleasableBytesReference chunk = chunks.getFirst();
        chunk.mustIncRef();

        // Closing the channel fails the pending write, which releases the chunk.
        embeddedChannel.close().syncUninterruptibly();
        assertThat(chunks, hasSize(1));
        assertDoneWithClosedChannel(promise);
        assertEquals("the handler released the chunk more than once", 0, released.get());

        // Dropping the extra reference releases the chunk only if the handler released its own.
        chunk.decRef();
        assertEquals("the handler never released the chunk", 1, released.get());
    }

    public void testActivityTracking() {
        final var watchdog = new ThreadWatchdog();
        final var activityTracker = watchdog.getActivityTrackerForCurrentThread();
        final var requestHandled = new AtomicBoolean();
        final var handler = new Netty4HttpPipeliningHandler(
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            httpServerTransport(),
            activityTracker,
            "http"
        ) {
            @Override
            protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                // thread is not idle while handling the request
                assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), empty());
                assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), equalTo(List.of(Thread.currentThread().getName())));
                ctx.fireChannelRead(pipelinedRequest);
                assertTrue(requestHandled.compareAndSet(false, true));
            }
        };

        final EmbeddedChannel embeddedChannel = new EmbeddedChannel(new ChannelDuplexHandler(), handler);
        embeddedChannel.writeInbound(createHttpRequest("/test"));
        assertTrue(requestHandled.get());

        // thread is now idle
        assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), empty());
        assertThat(ThreadWatchdogHelper.getStuckThreadNames(watchdog), empty());
    }

    // assert that a message of the given number of repeated chunks is found at the given index in the list and each chunk is equal to
    // the given BytesReference
    private static void assertChunkedMessageAtIndex(List<Object> messagesSeen, int index, int chunks, BytesReference chunkBytes) {
        assertThat(messagesSeen.get(index), instanceOf(Netty4ChunkedHttpResponse.class));
        for (int i = index + 1; i < chunks; i++) {
            assertThat(messagesSeen.get(i), instanceOf(DefaultHttpContent.class));
            assertContentAtIndexEquals(messagesSeen, i, chunkBytes);
        }
        assertThat(messagesSeen.get(index + chunks), instanceOf(LastHttpContent.class));
    }

    private static void assertContentAtIndexEquals(List<Object> messagesSeen, int index, BytesReference single) {
        assertThat(single, equalBytes(Netty4Utils.toBytesReference(((ByteBufHolder) messagesSeen.get(index)).content())));
    }

    private static void assertDoneWithClosedChannel(ChannelPromise chunkedWritePromise) {
        assertTrue(chunkedWritePromise.isDone());
        assertThat(chunkedWritePromise.cause(), instanceOf(ClosedChannelException.class));
    }

    private Netty4HttpPipeliningHandler getTestHttpHandler() {
        return getTestHttpHandler(Integer.MAX_VALUE);
    }

    private Netty4HttpPipeliningHandler getTestHttpHandler(int maxContentLength) {
        return new Netty4HttpPipeliningHandler(
            Integer.MAX_VALUE,
            maxContentLength,
            httpServerTransport(),
            new ThreadWatchdog.ActivityTracker(),
            "http"
        ) {
            @Override
            protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
                ctx.fireChannelRead(pipelinedRequest);
            }
        };
    }

    /**
     * Wraps {@code inner} to count the chunks that are encoded, and to fail the encoding of the {@code failOnRender}th one.
     */
    private static ChunkedRestResponseBodyPart countingBody(ChunkedRestResponseBodyPart inner, AtomicInteger rendered, int failOnRender) {
        return new ChunkedRestResponseBodyPart() {
            @Override
            public boolean isPartComplete() {
                return inner.isPartComplete();
            }

            @Override
            public boolean isLastPart() {
                return inner.isLastPart();
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                inner.getNextPart(listener);
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
                if (rendered.incrementAndGet() == failOnRender) {
                    throw new IllegalStateException("simulated failure to encode a chunk");
                }
                return inner.encodeChunk(sizeHint, recycler);
            }

            @Override
            public String getResponseContentTypeString() {
                return inner.getResponseContentTypeString();
            }
        };
    }

    private static ChunkedRestResponseBodyPart getRepeatedChunkResponseBody(int chunkCount, BytesReference chunk) {
        return getRepeatedChunkResponseBody(chunkCount, chunk, null);
    }

    private static ChunkedRestResponseBodyPart getRepeatedChunkResponseBody(
        int chunkCount,
        BytesReference chunk,
        SetOnce<ActionListener<ChunkedRestResponseBodyPart>> continuation
    ) {
        return new ChunkedRestResponseBodyPart() {

            private int remaining = chunkCount;

            @Override
            public boolean isPartComplete() {
                return remaining == 0;
            }

            @Override
            public boolean isLastPart() {
                return continuation == null;
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                assertNotNull(continuation);
                continuation.set(listener);
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
                assertThat(remaining, greaterThan(0));
                remaining--;
                return ReleasableBytesReference.wrap(chunk);
            }

            @Override
            public String getResponseContentTypeString() {
                return "application/octet-stream";
            }
        };
    }

    private static ChannelDuplexHandler capturingHandler(List<Object> messagesSeen) {
        return new ChannelDuplexHandler() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                assertTrue(ctx.channel().isWritable());
                messagesSeen.add(msg);
                super.write(ctx, msg, promise);
            }
        };
    }

    private void assertReadHttpMessageHasContent(EmbeddedChannel embeddedChannel, String expectedContent) {
        FullHttpResponse response = (FullHttpResponse) embeddedChannel.outboundMessages().poll();
        assertNotNull("Expected response to exist, maybe you did not wait long enough?", response);
        assertNotNull("Expected response to have content " + expectedContent, response.content());
        String data = new String(ByteBufUtil.getBytes(response.content()), StandardCharsets.UTF_8);
        assertThat(data, is(expectedContent));
    }

    private Object[] createHttpRequest(String uri) {
        return new Object[] { new DefaultHttpRequest(HTTP_1_1, HttpMethod.GET, uri), LastHttpContent.EMPTY_LAST_CONTENT };
    }

    private class WorkEmulatorHandler extends SimpleChannelInboundHandler<Netty4HttpRequest> {

        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, Netty4HttpRequest request) {
            final QueryStringDecoder decoder = new QueryStringDecoder(request.uri());

            final String uri = decoder.path().replace("/", "");
            final BytesReference content = new BytesArray(uri.getBytes(StandardCharsets.UTF_8));
            HttpResponse httpResponse = request.createResponse(RestStatus.OK, content);
            httpResponse.addHeader(CONTENT_LENGTH.toString(), Integer.toString(content.length()));

            final CountDownLatch waitingLatch = new CountDownLatch(1);
            waitingRequests.put(uri, waitingLatch);
            final CountDownLatch finishingLatch = new CountDownLatch(1);
            finishingRequests.put(uri, finishingLatch);

            handlerService.submit(() -> {
                try {
                    assertTrue(waitingLatch.await(1000, TimeUnit.SECONDS));
                    final ChannelPromise promise = ctx.newPromise();
                    eventLoopService.submit(() -> {
                        ctx.write(httpResponse, promise);
                        finishingLatch.countDown();
                    });
                } catch (InterruptedException e) {
                    fail(e.toString());
                }
            });
        }
    }
}
