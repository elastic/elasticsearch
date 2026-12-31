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
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;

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
import org.elasticsearch.http.HttpHeadersValidationException;
import org.elasticsearch.http.HttpResponse;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestStatus;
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
            new Netty4HttpPipeliningHandler(numberOfRequests, httpServerTransport(), new ThreadWatchdog.ActivityTracker(), "http") {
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
            new Netty4HttpPipeliningHandler(numberOfRequests + 1, httpServerTransport(), new ThreadWatchdog.ActivityTracker(), "http")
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
                new Netty4HttpContentSizeHandler(1024),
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
                channel.releaseOutbound();
                sendFailedChunk(channel);
                assertFalse(channel.isOpen());
                assertNull(channel.readOutbound());
                if (complete == false) {
                    assertDoneWithClosedChannel(promise);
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
            assertFalse(channel.isOpen());
            assertNull(channel.readOutbound());

            // A continuation arriving after the close must still complete the original write promise.
            continuation.onResponse(getRepeatedChunkResponseBody(1, new BytesArray("second")));
            channel.runPendingTasks();
            assertDoneWithClosedChannel(promise);
            assertNull(channel.readOutbound());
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
        final var handler = new Netty4HttpPipeliningHandler(Integer.MAX_VALUE, httpServerTransport(), activityTracker, "http") {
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
        final var handler = new Netty4HttpPipeliningHandler(Integer.MAX_VALUE, httpServerTransport(), activityTracker, "http") {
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
        return new Netty4HttpPipeliningHandler(Integer.MAX_VALUE, httpServerTransport(), new ThreadWatchdog.ActivityTracker(), "http") {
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
