/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http.netty4;

import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandler;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.LastHttpContent;

import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.http.HttpBody;
import org.elasticsearch.transport.netty4.Netty4Utils;

import java.util.ArrayList;
import java.util.List;

/**
 * Netty based implementation of {@link HttpBody.Stream}.
 */
public class Netty4HttpRequestBodyStream implements HttpBody.Stream {

    private final List<ChunkHandler> tracingHandlers = new ArrayList<>(4);
    private final ThreadContext threadContext;
    private final ChannelHandlerContext ctx;
    private boolean closing = false;
    private boolean readLastChunk = false;
    private boolean aborted = false;
    private HttpBody.ChunkHandler handler;
    private ThreadContext.StoredContext requestContext;
    private final ChannelFutureListener closeListener = future -> doClose(false); // no point in reading from a closed channel
    /**
     * The first chunk of a chunked request, which the request handler has already read in order to decide whether the request has a
     * body at all. Like every other chunk it is only delivered once the consumer asks for it, see {@link #next}, and it is released if
     * the stream is closed first.
     */
    @Nullable
    private HttpContent heldFirstChunk;
    private final ThreadWatchdog.ActivityTracker activityTracker;

    Netty4HttpRequestBodyStream(
        ChannelHandlerContext ctx,
        ThreadContext threadContext,
        ThreadWatchdog.ActivityTracker activityTracker,
        @Nullable HttpContent firstChunk
    ) {
        this.heldFirstChunk = firstChunk;
        this.activityTracker = activityTracker;
        this.ctx = ctx;
        this.threadContext = threadContext;
        this.requestContext = threadContext.newStoredContext();
        Netty4Utils.addListener(ctx.channel().closeFuture(), closeListener);
    }

    @Override
    public ChunkHandler handler() {
        return handler;
    }

    @Override
    public void setHandler(ChunkHandler chunkHandler) {
        assert ctx.channel().eventLoop().inEventLoop() : Thread.currentThread().getName();
        this.handler = chunkHandler;
    }

    @Override
    public void addTracingHandler(ChunkHandler chunkHandler) {
        assert tracingHandlers.contains(chunkHandler) == false;
        tracingHandlers.add(chunkHandler);
    }

    private void read() {
        ctx.channel().eventLoop().execute(() -> {
            // A read scheduled before the request was rejected must not go ahead, as the rest of its body must not be read
            if (aborted == false) {
                ctx.read();
            }
        });
    }

    @Override
    public void next() {
        assert handler != null : "handler must be set before requesting next chunk";
        requestContext = threadContext.newStoredContext();
        // The consumer is normally already on the event loop, in which case there is no need for the extra hop (but we can't rely on it)
        if (ctx.channel().eventLoop().inEventLoop()) {
            deliverHeldFirstChunkOrRead();
        } else {
            ctx.channel().eventLoop().execute(this::deliverHeldFirstChunkOrRead);
        }
    }

    private void deliverHeldFirstChunkOrRead() {
        assert ctx.channel().eventLoop().inEventLoop() : Thread.currentThread().getName();
        if (heldFirstChunk == null) {
            ctx.read();
            return;
        }
        final var chunk = heldFirstChunk;
        heldFirstChunk = null;
        // Later chunks are delivered from channelRead, which tracks the activity of the thread; do the same here, unless we are already
        // running within channelRead, as when the consumer asks for the first chunk while the request is being dispatched.
        final boolean startedActivity = activityTracker.maybeStartActivity();
        try {
            handleNettyContent(chunk);
        } catch (RuntimeException | Error e) {
            // Failures consuming later chunks reach the handler's exceptionCaught from channelRead, in the default thread context; do
            // the same here, even if we are running within the dispatch of the request.
            try (var ignored = threadContext.newEmptyContext()) {
                ((ChannelInboundHandler) ctx.handler()).exceptionCaught(ctx, e);
            } catch (Exception inner) {
                e.addSuppressed(inner);
                throw e;
            }
        } finally {
            if (startedActivity) {
                activityTracker.stopActivity();
            }
        }
    }

    public void handleNettyContent(HttpContent httpContent) {
        assert ctx.channel().eventLoop().inEventLoop() : Thread.currentThread().getName();
        assert readLastChunk == false;
        if (closing) {
            httpContent.release();
            read();
        } else {
            try (var ignored = threadContext.restoreExistingContext(requestContext)) {
                var isLast = httpContent instanceof LastHttpContent;
                var buf = Netty4Utils.toReleasableBytesReference(httpContent.content());
                for (var tracer : tracingHandlers) {
                    tracer.onNext(buf, isLast);
                }
                handler.onNext(buf, isLast);
                if (isLast) {
                    readLastChunk = true;
                    ctx.channel().closeFuture().removeListener(closeListener);
                    read();
                }
            }
        }
    }

    @Override
    public void close() {
        if (ctx.channel().eventLoop().inEventLoop()) {
            doClose(true);
        } else {
            ctx.channel().eventLoop().submit(() -> doClose(true));
        }
    }

    /**
     * Close the stream, as {@link #close}, without requesting any further content from the channel: used when the request is being
     * rejected and the connection is about to be closed, so any remaining body must not be read or decompressed.
     */
    void abort() {
        assert ctx.channel().eventLoop().inEventLoop() : Thread.currentThread().getName();
        aborted = true;
        doClose(false);
    }

    private void doClose(boolean resumeReading) {
        assert ctx.channel().eventLoop().inEventLoop() : Thread.currentThread().getName();
        if (closing == false) {
            closing = true;
            ctx.channel().closeFuture().removeListener(closeListener);
            // release first, since closing the handler may throw
            if (heldFirstChunk != null) {
                heldFirstChunk.release();
                heldFirstChunk = null;
            }
            try (var ignored = threadContext.restoreExistingContext(requestContext)) {
                for (var tracer : tracingHandlers) {
                    Releasables.closeExpectNoException(tracer);
                }
                if (handler != null) {
                    handler.close();
                }
            }
            if (resumeReading && readLastChunk == false) {
                read();
            }
        }
    }
}
