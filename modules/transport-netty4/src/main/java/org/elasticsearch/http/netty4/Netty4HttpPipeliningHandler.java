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
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.ssl.SslCloseCompletionEvent;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.transport.netty4.Netty4Utils;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * Implements HTTP pipelining ordering, ensuring that responses are completely served in the same order as their corresponding requests.
 * This handler also throttles write operations and will not pass any writes to the next handler so long as the channel is not writable.
 * <p>
 * It is also where requests are admitted or rejected on {@code Expect} and content size (see {@link Netty4HttpRequestHandler}). That has
 * to happen here, rather than in a handler upstream of this one, because a rejection or a {@code 100 Continue} is a response and so must be
 * sequenced with the responses to earlier pipelined requests: written directly to the channel it could overtake them, or interleave with
 * a response that is part-way through being written, and closing the connection after it would truncate them.
 */
public class Netty4HttpPipeliningHandler extends ChannelDuplexHandler {

    private static final Logger logger = LogManager.getLogger(Netty4HttpPipeliningHandler.class);

    private final int maxEventsHeld;
    private final PriorityQueue<Tuple<? extends Netty4HttpResponse, ChannelPromise>> outboundHoldingQueue;

    /*
     * The current read and write sequence numbers. Read sequence numbers are attached to requests in the order they are read from the
     * channel, and then transferred to responses. A response is not written to the channel context until its sequence number matches the
     * current write sequence, implying that all preceding messages have been written.
     */
    private int readSequence;
    private int writeSequence;

    /**
     * Whether the most recently read request is still waiting for its {@code 100 Continue}, which is held until the responses to earlier
     * requests have been written. Reading another request means this one was complete, so it no longer needs it.
     */
    private boolean continuePending;

    /**
     * If set, the most recently read request (read sequence {@code readSequence - 1}) is being rejected: it is answered with a response
     * with this status which closes the connection, once all earlier responses have been written, and any other response to it is dropped.
     */
    @Nullable
    private RestStatus closingStatus;

    /**
     * The promise of the response most recently handed to the writer, which completes once that response is completely written.
     */
    @Nullable
    private ChannelPromise lastResponsePromise;

    private final Netty4HttpResponseWriter responseWriter;
    private final Netty4HttpServerTransport serverTransport;
    private final Netty4HttpRequestHandler requestHandler;

    /**
     * Construct a new pipelining handler; this handler should be used downstream of HTTP decoding/aggregation.
     *
     * @param maxEventsHeld the maximum number of channel events that will be retained prior to aborting the channel connection; this is
     *                      required as events cannot queue up indefinitely
     * @param maxContentLength the maximum size of a request body (after any decompression); larger requests are rejected with a
     *                         {@code 413 Request Entity Too Large} response and the connection is closed
     * @param scheme        either {@code "http"} or {@code "https"} depending on whether TLS is enabled for this channel
     */
    @SuppressWarnings("this-escape") // the request handler and response writer only call back into this handler once a channel event
                                     // arrives
    public Netty4HttpPipeliningHandler(
        final int maxEventsHeld,
        final int maxContentLength,
        final Netty4HttpServerTransport serverTransport,
        final ThreadWatchdog.ActivityTracker activityTracker,
        final String scheme
    ) {
        this.maxEventsHeld = maxEventsHeld;
        this.outboundHoldingQueue = new PriorityQueue<>(1, Comparator.comparingInt(t -> t.v1().getSequence()));
        this.serverTransport = serverTransport;
        this.requestHandler = new Netty4HttpRequestHandler(this, serverTransport, activityTracker, scheme, maxContentLength);
        this.responseWriter = new Netty4HttpResponseWriter(this, serverTransport, activityTracker);
    }

    /**
     * @return the sequence number to assign to the next request read from the channel, advancing the read sequence.
     */
    int nextReadSequence() {
        continuePending = false;
        return readSequence++;
    }

    /**
     * @return whether the final status has already been sent for the most recently read request.
     */
    private boolean finalResponseAlreadySent() {
        return writeSequence == readSequence || (writeSequence == readSequence - 1 && responseWriter.isMidResponse());
    }

    /**
     * Reject the most recently read request, closing the connection once the response to it has been written. If the final response was
     * already handed to the writer then it is left to finish, and the connection is closed once it has been completely written, since
     * closing the channel any earlier would fail writes that are still pending. Otherwise any response to the request is superseded by
     * one with the given status, sent once the responses to earlier requests have been written, which closes the connection.
     */
    void rejectRequest(ChannelHandlerContext ctx, RestStatus status) {
        if (finalResponseAlreadySent()) {
            assert lastResponsePromise != null;
            Netty4Utils.addListener(lastResponsePromise, ignored -> ctx.close());
            return;
        }
        assert closingStatus == null;
        closingStatus = status;
        if (writeSequence == readSequence - 1) {
            // the closing response can be written now; otherwise it waits for the earlier responses, and flushing here would
            // only let the writer carry on with an earlier response
            doWriteQueued(ctx);
            ctx.flush();
        }
    }

    /**
     * Send {@code 100 Continue} for the most recently read request, once the responses to earlier requests have been written so that it
     * is not mistaken for part of one of them. This is an interim response and does not advance the write sequence.
     */
    void sendContinue(ChannelHandlerContext ctx) {
        continuePending = true;
        sendPendingContinue(ctx);
    }

    /**
     * The current response has been completely handed over to the writer (queued or written, and for a chunked response, all of its
     * parts): advance to the next response sequence number.
     */
    void responseHandedOver() {
        writeSequence++;
    }

    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
        requestHandler.channelRead(ctx, msg);
    }

    // protected so tests can override it
    protected void handlePipelinedRequest(ChannelHandlerContext ctx, Netty4HttpRequest pipelinedRequest) {
        final Netty4HttpChannel channel = ctx.channel().attr(Netty4HttpServerTransport.HTTP_CHANNEL_KEY).get();
        boolean success = false;
        assert Transports.assertDefaultThreadContext(serverTransport.getThreadPool().getThreadContext());
        assert ctx.channel().eventLoop().inEventLoop();
        try {
            serverTransport.incomingRequest(pipelinedRequest, channel);
            success = true;
        } finally {
            if (success == false) {
                pipelinedRequest.release();
            }
        }
    }

    @Override
    public void write(final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise) {
        assert msg instanceof Netty4HttpResponse : "Invalid message type: " + msg.getClass();
        final Netty4HttpResponse restResponse = (Netty4HttpResponse) msg;
        if (closingStatus != null && restResponse.getSequence() == readSequence - 1) {
            // Completing this promise may itself close the connection, so wait for the closing response to be flushed.
            Netty4Utils.addListener(ctx.channel().closeFuture(), ignored -> promise.tryFailure(new ClosedChannelException()));
        } else if (restResponse.getSequence() != writeSequence) {
            // response is not at the current sequence number so we add it to the outbound queue
            enqueuePipelinedResponse(ctx, restResponse, promise);
        } else {
            // response is at the current sequence number and does not need to wait for any other response to be written
            doWrite(ctx, restResponse, promise);
            // see if we have any queued up responses that became writeable due to the above write
            doWriteQueued(ctx);
        }
    }

    private void enqueuePipelinedResponse(ChannelHandlerContext ctx, Netty4HttpResponse restResponse, ChannelPromise promise) {
        assert restResponse instanceof Netty4ChunkedHttpContinuation == false
            : "received out-of-order continuation at [" + restResponse.getSequence() + "], expecting [" + writeSequence + "]";
        assert restResponse.getSequence() > writeSequence
            : "response sequence [" + restResponse.getSequence() + "] we below write sequence [" + writeSequence + "]";
        if (outboundHoldingQueue.size() >= maxEventsHeld) {
            ctx.channel().close();
            promise.tryFailure(new ClosedChannelException());
        } else {
            assert outboundHoldingQueue.stream().noneMatch(t -> t.v1().getSequence() == restResponse.getSequence())
                : "duplicate outbound entries for seqno " + restResponse.getSequence();
            outboundHoldingQueue.add(new Tuple<>(restResponse, promise));
        }
    }

    // also called by the response writer when it has no queued writes and may be given the next response (if any)
    void doWriteQueued(ChannelHandlerContext ctx) {
        writeHeldResponses(ctx);
        sendPendingContinue(ctx);
    }

    /**
     * Send the pending {@code 100 Continue} once it is its request's turn. This interim response belongs to its own request so a client
     * reading the responses in order would attribute it to an earlier request if it were sent while that request's response is pending, or
     * part-way through being written. It therefore waits for the earlier responses rather than being omitted, which RFC 9110 &sect;10.1.1
     * only permits if some content has already been received or there is none.
     */
    private void sendPendingContinue(ChannelHandlerContext ctx) {
        if (continuePending == false || writeSequence < readSequence - 1) {
            return;
        }
        continuePending = false;
        if (writeSequence >= readSequence || responseWriter.isMidResponse()) {
            // the response to this request was already (at least partly) sent, so there is nothing to continue
            return;
        }
        responseWriter.writeInterim(
            ctx,
            new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE, Unpooled.EMPTY_BUFFER)
        );
        ctx.flush();
    }

    private void writeHeldResponses(ChannelHandlerContext ctx) {
        while (true) {
            if (closingStatus != null && writeSequence == readSequence - 1) {
                // Supersede any queued response for the rejected request. Channel closure fails its promise.
                final var response = new Netty4FullHttpResponse(writeSequence, HttpVersion.HTTP_1_1, closingStatus, BytesArray.EMPTY);
                response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0).set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                final var promise = ctx.newPromise();
                Netty4Utils.addListener(promise, ignored -> ctx.close());
                responseWriter.writeFullResponse(ctx, response, promise);
                return;
            }
            if (outboundHoldingQueue.isEmpty() || outboundHoldingQueue.peek().v1().getSequence() != writeSequence) {
                return;
            }
            final Tuple<? extends Netty4HttpResponse, ChannelPromise> top = outboundHoldingQueue.poll();
            assert top != null : "we know the outbound holding queue to not be empty at this point";
            doWrite(ctx, top.v1(), top.v2());
        }
    }

    private void doWrite(ChannelHandlerContext ctx, Netty4HttpResponse readyResponse, ChannelPromise promise) {
        assert readyResponse != null : "cannot write null response";
        assert readyResponse.getSequence() == writeSequence;
        lastResponsePromise = promise;
        responseWriter.write(ctx, readyResponse, promise);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws IOException {
        responseWriter.channelWritabilityChanged(ctx);
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void flush(ChannelHandlerContext ctx) throws IOException {
        if (responseWriter.doFlush(ctx) == false) {
            ctx.flush();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        responseWriter.doFlush(ctx);
        continuePending = false;
        requestHandler.channelInactive();
        super.channelInactive(ctx);
    }

    // called by the response writer when the channel is closed
    void failHeldResponses() {
        Tuple<? extends Netty4HttpResponse, ChannelPromise> pipelinedWrite;
        while ((pipelinedWrite = outboundHoldingQueue.poll()) != null) {
            pipelinedWrite.v2().tryFailure(new ClosedChannelException());
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        ExceptionsHelper.maybeDieOnAnotherThread(cause);
        assert Transports.assertDefaultThreadContext(serverTransport.getThreadPool().getThreadContext());

        Netty4HttpChannel channel = ctx.channel().attr(Netty4HttpServerTransport.HTTP_CHANNEL_KEY).get();
        if (cause instanceof Error) {
            serverTransport.onException(channel, new Exception(cause));
        } else {
            serverTransport.onException(channel, (Exception) cause);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof SslCloseCompletionEvent closeEvent) {
            if (closeEvent.isSuccess() && ctx.channel().isActive()) {
                logger.trace("received TLS close_notify, closing connection {}", ctx.channel());
                ctx.channel().close();
            }
        }
    }
}
