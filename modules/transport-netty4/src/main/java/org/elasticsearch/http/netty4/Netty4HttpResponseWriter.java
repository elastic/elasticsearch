/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http.netty4;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.compression.JdkZlibEncoder;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.PromiseCombiner;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.transport.netty4.Netty4Utils;
import org.elasticsearch.transport.netty4.Netty4WriteThrottlingHandler;
import org.elasticsearch.transport.netty4.NettyAllocator;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.TimeUnit;

/**
 * Sends the <i>current</i> HTTP response of a single connection to the channel: it queues writes while the channel is unwritable, splits
 * large full responses, and renders chunked responses (including their continuations) as the channel allows. It knows nothing about the
 * ordering of responses; the {@link Netty4HttpPipeliningHandler} decides which response is current and is told, via its package-private
 * methods, when a response has been fully handed over and when the writer can accept the next one. Keeping this separate from the
 * ordering logic lets each be reasoned about on its own.
 */
class Netty4HttpResponseWriter {

    private static final Logger logger = LogManager.getLogger(Netty4HttpResponseWriter.class);

    private static final String DO_NOT_SPLIT = "es.unsafe.do_not_split_http_responses";

    private static final boolean DO_NOT_SPLIT_HTTP_RESPONSES;
    private static final int SPLIT_THRESHOLD;

    static {
        DO_NOT_SPLIT_HTTP_RESPONSES = Booleans.parseBoolean(System.getProperty(DO_NOT_SPLIT), false);
        // Netty will add some header bytes if it compresses this message. So we downsize slightly.
        SPLIT_THRESHOLD = (int) (NettyAllocator.suggestedMaxAllocationSize() * 0.99);
    }

    private record ChunkedWrite(
        int sequence,
        PromiseCombiner combiner,
        ChannelPromise onDone,
        ChunkedRestResponseBodyPart responseBodyPart
    ) {}

    private final Netty4HttpPipeliningHandler pipeliningHandler;
    private final Netty4HttpServerTransport serverTransport;
    private final ThreadWatchdog.ActivityTracker activityTracker;

    /**
     * The current {@link ChunkedWrite} if a chunked write is executed at the moment.
     */
    @Nullable
    private ChunkedWrite currentChunkedWrite;
    /** Whether a resume of the chunked write is already scheduled on the event loop. */
    private boolean flushScheduled;

    // Unlike currentChunkedWrite, stays true while waiting for a continuation.
    private boolean chunkedResponseStarted;

    /**
     * Queue of pending writes that are flushed as the channel becomes writable. Queuing operations here instead of passing them to
     * {@link ChannelHandlerContext#write} straight away prevents us from allocating buffers for operations that can not be written
     * to the channel at the moment needlessly in case compression is used which creates buffers containing the compressed content
     * in {@link io.netty.handler.codec.http.HttpContentCompressor#write}.
     */
    private final Queue<WriteOperation> queuedWrites = new ArrayDeque<>();

    Netty4HttpResponseWriter(
        Netty4HttpPipeliningHandler pipeliningHandler,
        Netty4HttpServerTransport serverTransport,
        ThreadWatchdog.ActivityTracker activityTracker
    ) {
        this.pipeliningHandler = pipeliningHandler;
        this.serverTransport = serverTransport;
        this.activityTracker = activityTracker;
    }

    /**
     * @return whether a chunked response has started but not yet completed its last part, including while waiting for a continuation
     */
    boolean isMidResponse() {
        return chunkedResponseStarted;
    }

    /**
     * Start sending the current response.
     */
    void write(ChannelHandlerContext ctx, Netty4HttpResponse readyResponse, ChannelPromise promise) {
        assert currentChunkedWrite == null : "unexpected existing write [" + currentChunkedWrite + "]";
        assert readyResponse != null : "cannot write null response";
        if (readyResponse instanceof Netty4FullHttpResponse fullResponse) {
            writeFullResponse(ctx, fullResponse, promise);
        } else if (readyResponse instanceof Netty4ChunkedHttpResponse chunkedResponse) {
            doWriteChunkedResponse(ctx, chunkedResponse, promise);
        } else if (readyResponse instanceof Netty4ChunkedHttpContinuation chunkedContinuation) {
            doWriteChunkedContinuation(ctx, chunkedContinuation, promise);
        } else {
            assert false : readyResponse.getClass().getCanonicalName();
            throw new IllegalStateException("illegal message type: " + readyResponse.getClass().getCanonicalName());
        }
    }

    /**
     * Write an interim ({@code 1xx}) response. Unlike {@link #write} this is not the response to a request: it does not complete the
     * current response so the write sequence is unaffected, and it is not a {@link Netty4HttpResponse}. It still goes through the
     * queue of pending writes so that it respects channel writability and is never written ahead of bytes that are already queued. The
     * caller must ensure that no response is part-way through being written, as the bytes would otherwise be interleaved with it.
     */
    void writeInterim(ChannelHandlerContext ctx, HttpResponse interimResponse) {
        assert interimResponse.status().codeClass() == HttpStatusClass.INFORMATIONAL : interimResponse.status();
        assert chunkedResponseStarted == false;
        enqueueWrite(ctx, (HttpObject) interimResponse, ctx.newPromise());
    }

    /**
     * Split up large responses to prevent batch compression {@link JdkZlibEncoder} down the pipeline.
     */
    void writeFullResponse(ChannelHandlerContext ctx, Netty4FullHttpResponse readyResponse, ChannelPromise promise) {
        if (DO_NOT_SPLIT_HTTP_RESPONSES || readyResponse.content().readableBytes() <= SPLIT_THRESHOLD) {
            enqueueWrite(ctx, readyResponse, promise);
        } else {
            splitAndWrite(ctx, readyResponse, promise);
        }
        pipeliningHandler.responseHandedOver();
    }

    private void doWriteChunkedResponse(ChannelHandlerContext ctx, Netty4ChunkedHttpResponse readyResponse, ChannelPromise promise) {
        final PromiseCombiner combiner = new PromiseCombiner(ctx.executor());
        final ChannelPromise first = ctx.newPromise();
        combiner.add((Future<Void>) first);
        chunkedResponseStarted = true;
        final var firstBodyPart = readyResponse.firstBodyPart();
        assert currentChunkedWrite == null;
        currentChunkedWrite = new ChunkedWrite(readyResponse.getSequence(), combiner, promise, firstBodyPart);
        if (enqueueWrite(ctx, readyResponse, first)) {
            // We were able to write out the first chunk directly, try writing out subsequent chunks until the channel becomes unwritable.
            // NB "writable" means there's space in the downstream ChannelOutboundBuffer, we aren't trying to saturate the physical channel.
            while (ctx.channel().isWritable()) {
                if (writeChunk(ctx, currentChunkedWrite)) {
                    finishChunkedWrite();
                    return;
                }
            }
        }
    }

    private void doWriteChunkedContinuation(ChannelHandlerContext ctx, Netty4ChunkedHttpContinuation continuation, ChannelPromise promise) {
        final PromiseCombiner combiner = continuation.combiner();
        assert currentChunkedWrite == null;
        final var bodyPart = continuation.bodyPart();
        assert bodyPart.isPartComplete() == false
            : "response with continuations must have at least one (possibly-empty) chunk in each part";
        currentChunkedWrite = new ChunkedWrite(continuation.getSequence(), combiner, promise, bodyPart);
        // NB "writable" means there's space in the downstream ChannelOutboundBuffer, we aren't trying to saturate the physical channel.
        while (ctx.channel().isWritable()) {
            if (writeChunk(ctx, currentChunkedWrite)) {
                finishChunkedWrite();
                return;
            }
        }
    }

    private void finishChunkedWrite() {
        if (currentChunkedWrite == null) {
            // failure during chunked response serialization, we're closing the channel
            return;
        }
        final var finishingWrite = currentChunkedWrite;
        currentChunkedWrite = null;
        final var finishingWriteBodyPart = finishingWrite.responseBodyPart();
        assert finishingWriteBodyPart.isPartComplete();
        final var endOfResponse = finishingWriteBodyPart.isLastPart();
        if (endOfResponse) {
            chunkedResponseStarted = false;
            pipeliningHandler.responseHandedOver();
            finishingWrite.combiner().finish(finishingWrite.onDone());
        } else {
            final var threadContext = serverTransport.getThreadPool().getThreadContext();
            assert Transports.assertDefaultThreadContext(threadContext);
            final var channel = finishingWrite.onDone().channel();
            ActionListener.run(
                new ContextPreservingActionListener<>(
                    threadContext.newRestorableContext(false),
                    ActionListener.assertOnce(new ActionListener<>() {
                        @Override
                        public void onResponse(ChunkedRestResponseBodyPart continuation) {
                            // always fork a fresh task to avoid stack overflow
                            assert Transports.assertDefaultThreadContext(threadContext);
                            channel.eventLoop()
                                .execute(
                                    () -> channel.writeAndFlush(
                                        new Netty4ChunkedHttpContinuation(
                                            finishingWrite.sequence(),
                                            continuation,
                                            finishingWrite.combiner()
                                        ),
                                        finishingWrite.onDone() // pass the terminal listener/promise along the line
                                    )
                                );
                            checkShutdown();
                        }

                        @Override
                        public void onFailure(Exception e) {
                            assert Transports.assertDefaultThreadContext(threadContext);
                            logger.error(
                                Strings.format("failed to get continuation of HTTP response body for [%s], closing connection", channel),
                                e
                            );
                            Netty4Utils.addListener(channel.close(), f -> {
                                finishingWrite.combiner().add(f.channel().newFailedFuture(e));
                                finishingWrite.combiner().finish(finishingWrite.onDone());
                            });
                            checkShutdown();
                        }

                        private void checkShutdown() {
                            if (channel.eventLoop().isShuttingDown()) {
                                // The event loop is shutting down, and https://github.com/netty/netty/issues/8007 means that we cannot know
                                // if the preceding activity made it onto its queue before shutdown or whether it will just vanish without a
                                // trace, so to avoid a leak we must double-check that the final listener is completed once the event loop
                                // is terminated. Note that the final listener came from Netty4Utils#safeWriteAndFlush so its executor is an
                                // ImmediateEventExecutor which means this completion is not subject to the same issue, it still works even
                                // if the event loop has already terminated.
                                channel.eventLoop()
                                    .terminationFuture()
                                    .addListener(ignored -> finishingWrite.onDone().tryFailure(new ClosedChannelException()));
                            }
                        }

                    })
                ),
                finishingWriteBodyPart::getNextPart
            );
        }
    }

    private void splitAndWrite(ChannelHandlerContext ctx, Netty4FullHttpResponse msg, ChannelPromise promise) {
        final PromiseCombiner combiner = new PromiseCombiner(ctx.executor());
        HttpResponse response = new DefaultHttpResponse(msg.protocolVersion(), msg.status(), msg.headers());
        combiner.add(enqueueWrite(ctx, response));
        ByteBuf content = msg.content();
        while (content.readableBytes() > SPLIT_THRESHOLD) {
            combiner.add(enqueueWrite(ctx, new DefaultHttpContent(content.readRetainedSlice(SPLIT_THRESHOLD))));
        }
        combiner.add(enqueueWrite(ctx, new DefaultLastHttpContent(content.readRetainedSlice(content.readableBytes()))));
        combiner.finish(promise);
    }

    void channelWritabilityChanged(ChannelHandlerContext ctx) throws IOException {
        if (ctx.channel().isWritable()) {
            if (currentChunkedWrite != null) {
                scheduleFlush(ctx);
            } else {
                doFlush(ctx);
            }
        }
    }

    /**
     * Resumes a chunked write on a later pass of the event loop instead of in the current one, so that a response does not keep rendering
     * chunks while the other channels on the loop wait. A scheduled task, unlike one passed to {@code execute}, is only picked up when the
     * loop next collects its due tasks, which is after it has gone round again.
     */
    private void scheduleFlush(ChannelHandlerContext ctx) {
        if (flushScheduled == false) {
            flushScheduled = true;
            ctx.executor().schedule(() -> {
                flushScheduled = false;
                // Tracked like the writability callback of the write throttling handler, so that the watchdog sees a render that stops
                // making
                // progress.
                final boolean startedActivity = activityTracker.maybeStartActivity();
                try {
                    doFlush(ctx);
                } catch (IOException e) {
                    pipeliningHandler.exceptionCaught(ctx, e);
                } finally {
                    if (startedActivity) {
                        activityTracker.stopActivity();
                    }
                }
            }, 0, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * @param ctx channel handler context
     *
     * @return true if a call to this method resulted in a call to {@link ChannelHandlerContext#flush()} on the given {@code ctx}
     */
    boolean doFlush(ChannelHandlerContext ctx) throws IOException {
        assert ctx.executor().inEventLoop();
        final Channel channel = ctx.channel();
        if (channel.isActive() == false) {
            failQueuedWrites(ctx);
            return false;
        }
        while (channel.isWritable()) {
            // NB "writable" means there's space in the downstream ChannelOutboundBuffer, we aren't trying to saturate the physical channel.
            WriteOperation currentWrite = queuedWrites.poll();
            if (currentWrite == null) {
                pipeliningHandler.doWriteQueued(ctx);
                if (channel.isWritable() == false) {
                    break;
                }
                currentWrite = queuedWrites.poll();
            }
            if (currentWrite == null) {
                // no bytes were found queued, check if a chunked message might have become writable
                if (currentChunkedWrite != null) {
                    if (writeChunk(ctx, currentChunkedWrite)) {
                        finishChunkedWrite();
                    }
                    continue;
                }
                break;
            }
            ctx.write(currentWrite.msg, currentWrite.promise);
        }
        ctx.flush();
        if (channel.isActive() == false) {
            failQueuedWrites(ctx);
        }
        return true;
    }

    private boolean writeChunk(ChannelHandlerContext ctx, ChunkedWrite chunkedWrite) {
        final var bodyPart = chunkedWrite.responseBodyPart();
        final var combiner = chunkedWrite.combiner();
        assert bodyPart.isPartComplete() == false : "should not continue to try and serialize once done";
        final ReleasableBytesReference bytes;
        try {
            bytes = bodyPart.encodeChunk(Netty4WriteThrottlingHandler.MAX_BYTES_PER_WRITE, serverTransport.recycler());
        } catch (Exception e) {
            return handleChunkingFailure(ctx, chunkedWrite, e);
        }
        // Register the release first, so the chunk is released even if it is never written. The pipeline fails a promise it has taken
        // rather than throwing, so an exception below means the write never took it.
        final ChannelPromise promise = ctx.newPromise();
        Netty4Utils.addListener(promise, ignored -> bytes.close());
        final boolean isPartComplete;
        try {
            final ByteBuf content = Netty4Utils.toByteBuf(bytes);
            isPartComplete = bodyPart.isPartComplete();
            final boolean isBodyComplete = isPartComplete && bodyPart.isLastPart();
            ctx.write(isBodyComplete ? new DefaultLastHttpContent(content) : new DefaultHttpContent(content), promise);
        } catch (Exception e) {
            promise.tryFailure(e);
            return handleChunkingFailure(ctx, chunkedWrite, e);
        }
        combiner.add(promise);
        return isPartComplete;
    }

    private boolean handleChunkingFailure(ChannelHandlerContext ctx, ChunkedWrite chunkedWrite, Exception e) {
        logger.error(Strings.format("caught exception while encoding or writing response chunk, closing connection %s", ctx.channel()), e);
        assert currentChunkedWrite == chunkedWrite;
        currentChunkedWrite = null;
        chunkedWrite.combiner().add(ctx.channel().close());
        chunkedWrite.combiner().add(ctx.newFailedFuture(e));
        chunkedWrite.combiner().finish(chunkedWrite.onDone());
        return true;
    }

    private void failQueuedWrites(ChannelHandlerContext ctx) {
        WriteOperation queuedWrite;
        while ((queuedWrite = queuedWrites.poll()) != null) {
            queuedWrite.failAsClosedChannel();
        }
        if (currentChunkedWrite != null) {
            final var chunkedWrite = currentChunkedWrite;
            currentChunkedWrite = null;
            chunkedWrite.combiner().add(ctx.newFailedFuture(new ClosedChannelException()));
            chunkedWrite.combiner().finish(chunkedWrite.onDone());
        }
        pipeliningHandler.failHeldResponses();
    }

    private Future<Void> enqueueWrite(ChannelHandlerContext ctx, HttpObject msg) {
        final ChannelPromise p = ctx.newPromise();
        enqueueWrite(ctx, msg, p);
        return p;
    }

    // returns true if the write was actually executed and false if it was just queued up
    private boolean enqueueWrite(ChannelHandlerContext ctx, HttpObject msg, ChannelPromise promise) {
        if (ctx.channel().isWritable() && queuedWrites.isEmpty()) {
            ctx.write(msg, promise);
            return true;
        } else {
            queuedWrites.add(new WriteOperation(msg, promise));
            return false;
        }
    }

    private record WriteOperation(HttpObject msg, ChannelPromise promise) {

        void failAsClosedChannel() {
            promise.tryFailure(new ClosedChannelException());
            ReferenceCountUtil.release(msg);
        }
    }
}
