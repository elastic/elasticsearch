/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http.netty4;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpContent;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;

import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.http.HttpBody;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;

public class Netty4HttpRequestBodyStreamTests extends ESTestCase {

    static HttpBody.ChunkHandler discardHandler = (chunk, isLast) -> chunk.close();
    private final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
    private CloseFutureListenerTrackingChannel channel;
    private ReadSniffer readSniffer;
    private Netty4HttpRequestBodyStream stream;

    @Before
    public void initStream() throws Exception {
        channel = new CloseFutureListenerTrackingChannel();
        channel.config().setAutoRead(false);
        readSniffer = new ReadSniffer();
        channel.pipeline().addLast(new Netty4HttpFlowControlHandler(), readSniffer);
        channel.pipeline().addLast(new SimpleChannelInboundHandler<HttpContent>(false) {
            @Override
            public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
                stream = new Netty4HttpRequestBodyStream(ctx, threadContext, new ThreadWatchdog.ActivityTracker(), null);
                stream.setHandler(discardHandler); // set default handler, each test might override one
                super.handlerAdded(ctx);
            }

            @Override
            protected void channelRead0(ChannelHandlerContext ctx, HttpContent msg) {
                stream.handleNettyContent(msg);
            }
        });
    }

    @After
    public void closeStream() throws Exception {
        stream.close();
    }

    // ensures all chunks are passed to downstream
    public void testPassAllChunks() {
        var chunks = new ArrayList<ReleasableBytesReference>();
        var totalBytes = new AtomicInteger();
        stream.setHandler((chunk, isLast) -> {
            chunks.add(chunk);
            totalBytes.addAndGet(chunk.length());
            chunk.close();
        });
        var chunkSize = 1024;
        var totalChunks = randomIntBetween(1, 100);
        for (int i = 0; i < totalChunks; i++) {
            channel.writeInbound(randomContent(chunkSize));
            stream.next();
            channel.runPendingTasks();

        }
        assertEquals(totalChunks, chunks.size());
        assertEquals(chunkSize * totalChunks, totalBytes.get());
    }

    // ensures that we read from channel after last chunk
    public void testChannelReadAfterLastContent() {
        channel.writeInbound(randomLastContent(10));
        stream.next();
        channel.runPendingTasks();
        assertEquals("should have at least 2 reads, one for last content, and one after last", 2, readSniffer.readCount);
    }

    // ensures when stream is closing we read and discard chunks
    public void testReadAndReleaseOnClosing() {
        var unexpectedChunk = new AtomicBoolean();
        stream.setHandler((chunk, isLast) -> unexpectedChunk.set(true));
        stream.close();
        channel.writeInbound(randomContent(1024));
        channel.writeInbound(randomLastContent(0));
        assertFalse("chunk should be discarded", unexpectedChunk.get());
        assertEquals("expect 3 reads, a first from stream.close, and other two after chunks", 3, readSniffer.readCount);
    }

    public void testReadFromHasCorrectThreadContext() throws InterruptedException {
        AtomicReference<Map<String, String>> headers = new AtomicReference<>();
        var eventLoop = new DefaultEventLoop();
        var gotLast = new AtomicBoolean(false);
        var chunkSize = 1024;
        threadContext.putHeader("header1", "value1");
        try {
            // activity tracker requires stream execution in the same thread, setting up stream inside event-loop
            eventLoop.submit(() -> {
                channel = new CloseFutureListenerTrackingChannel();
                channel.config().setAutoRead(false);
                channel.pipeline().addLast(new Netty4HttpFlowControlHandler());
                channel.pipeline().addLast(new SimpleChannelInboundHandler<HttpContent>(false) {
                    @Override
                    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
                        stream = new Netty4HttpRequestBodyStream(ctx, threadContext, new ThreadWatchdog.ActivityTracker(), null);
                        super.handlerAdded(ctx);
                    }

                    @Override
                    protected void channelRead0(ChannelHandlerContext ctx, HttpContent msg) {
                        stream.handleNettyContent(msg);
                    }
                });
                stream.setHandler(new HttpBody.ChunkHandler() {
                    @Override
                    public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                        headers.set(threadContext.getHeaders());
                        gotLast.set(isLast);
                        chunk.close();
                    }

                    @Override
                    public void close() {
                        headers.set(threadContext.getHeaders());
                    }
                });
            }).await();

            // one chunk is requested and delivered at a time, so that each next() gets the context captured when it was called
            threadContext.putHeader("header2", "value2");
            stream.next();

            eventLoop.submit(() -> channel.writeInbound(randomContent(chunkSize))).await();
            assertThat(headers.get(), hasEntry("header1", "value1"));
            assertThat(headers.get(), hasEntry("header2", "value2"));

            threadContext.putHeader("header3", "value3");
            stream.next();

            eventLoop.submit(() -> channel.writeInbound(randomLastContent(chunkSize))).await();
            assertThat(headers.get(), hasEntry("header1", "value1"));
            assertThat(headers.get(), hasEntry("header2", "value2"));
            assertThat(headers.get(), hasEntry("header3", "value3"));

            assertTrue("should receive last content", gotLast.get());

            headers.set(new HashMap<>());

            stream.close();

            assertThat(headers.get(), hasEntry("header1", "value1"));
            assertThat(headers.get(), hasEntry("header2", "value2"));
            assertThat(headers.get(), hasEntry("header3", "value3"));
        } finally {
            eventLoop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    public void testRemoveCloseListenerOnStreamClose() {
        assertThat(channel.closeFutureListeners, hasSize(1));
        stream.close();
        assertThat(channel.closeFutureListeners, empty());
        channel.writeInbound(randomContent(1024));
        channel.writeInbound(randomLastContent(0));
        assertThat(channel.closeFutureListeners, empty());
    }

    public void testRemoveCloseListenerAfterLastContent() {
        assertThat(channel.closeFutureListeners, hasSize(1));
        channel.writeInbound(randomLastContent(10));
        stream.next();
        channel.runPendingTasks();
        assertThat(channel.closeFutureListeners, empty());
        stream.close();
        assertThat(channel.closeFutureListeners, empty());
    }

    public void testCloseHandlerOnceOnChannelClose() {
        var handlerCloseCount = new AtomicInteger();
        stream.setHandler(new HttpBody.ChunkHandler() {
            @Override
            public void onNext(ReleasableBytesReference chunk, boolean isLast) {
                chunk.close();
            }

            @Override
            public void close() {
                handlerCloseCount.incrementAndGet();
            }
        });
        channel.writeInbound(randomContent(1024));
        stream.next();
        channel.runPendingTasks();
        channel.close();
        stream.close();
        assertEquals(1, handlerCloseCount.get());
    }

    // ensure that we catch all exceptions and throw them into channel pipeline
    public void testCatchExceptions() {
        var gotExceptions = new CountDownLatch(3); // number of tests below

        channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
            @Override
            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                gotExceptions.countDown();
            }
        });

        // catch exception for not buffered chunk, will be thrown on channel.fireChannelRead()
        stream.setHandler((a, b) -> { throw new RuntimeException(); });
        stream.next();
        channel.runPendingTasks();
        channel.writeInbound(randomContent(1));

        // catch exception for buffered chunk, will be thrown from eventLoop.submit()
        channel.writeInbound(randomContent(1));
        stream.next();
        channel.runPendingTasks();

        // should catch OOM exceptions too, see DieWithDignity
        // swallowing exceptions can result in dangling streams, hanging channels, and delayed shutdowns
        stream.setHandler((a, b) -> { throw new OutOfMemoryError(); });
        channel.writeInbound(randomContent(1));
        stream.next();
        channel.runPendingTasks();

        safeAwait(gotExceptions);
    }

    HttpContent randomContent(int size, boolean isLast) {
        var buf = Unpooled.wrappedBuffer(randomByteArrayOfLength(size));
        if (isLast) {
            return new DefaultLastHttpContent(buf);
        } else {
            return new DefaultHttpContent(buf);
        }
    }

    HttpContent randomContent(int size) {
        return randomContent(size, false);
    }

    HttpContent randomLastContent(int size) {
        return randomContent(size, true);
    }

    private static class CloseFutureListenerTrackingChannel extends EmbeddedChannel {
        private final Set<GenericFutureListener<?>> closeFutureListeners = new HashSet<>();
        private final ChannelPromise closeFuture = new DefaultChannelPromise(this) {
            @Override
            public ChannelPromise addListener(GenericFutureListener<? extends Future<? super Void>> listener) {
                closeFutureListeners.add(listener);
                return super.addListener(listener);
            }

            @Override
            public ChannelPromise removeListener(GenericFutureListener<? extends Future<? super Void>> listener) {
                closeFutureListeners.remove(listener);
                return super.removeListener(listener);
            }
        };

        CloseFutureListenerTrackingChannel() {
            super.closeFuture().addListener(future -> closeFuture.setSuccess());
        }

        @Override
        public ChannelFuture closeFuture() {
            return closeFuture;
        }
    }

}
