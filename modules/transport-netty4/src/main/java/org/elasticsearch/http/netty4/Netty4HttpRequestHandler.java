/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http.netty4;

import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.http.HttpHeadersValidationException;
import org.elasticsearch.rest.RestStatus;

/**
 * The request-reading half of the per-connection HTTP pipeline: turns decoded Netty messages into {@link Netty4HttpRequest}s (streaming
 * their bodies), handles decoder failures, enforces the maximum content length and the {@code Expect} header, holds a chunked request until
 * its first chunk arrives, and paces reads from the channel. Only {@code Expect: 100-continue} is supported; any other value is rejected
 * with {@code 417 Expectation Failed}, and a request that declares or turns out to have too large a body is rejected with
 * {@code 413 Request Entity Too Large}. Clients may send the body without waiting for {@code 100 Continue},
 * so a rejection always closes the connection rather than trying to resynchronise on the remaining body bytes.
 * <p>
 * Content is counted here, after decompression, so that the limit applies to the bytes the request actually yields.
 * <p>
 * A rejected request is still assigned a sequence number, and the rejection is a response like any other that has to be ordered after the
 * responses to earlier requests, which is why it is delegated to the {@link Netty4HttpPipeliningHandler}. After a rejection no more
 * is read from the channel. It is kept separate from the response-ordering logic in {@link Netty4HttpPipeliningHandler} so that each
 * side has a single responsibility; the two interact only via the latter's package-private methods.
 */
final class Netty4HttpRequestHandler {

    private final Netty4HttpPipeliningHandler pipeliningHandler;
    private final Netty4HttpServerTransport serverTransport;
    private final ThreadWatchdog.ActivityTracker activityTracker;
    private final String scheme;
    private final int maxContentLength;

    // chunked encoding does not provide a content length, so the length of the current request body is tracked as it is read
    private long currentContentLength;

    /**
     * A successfully-decoded chunked request that has been accepted and assigned its sequence number but not yet dispatched: it is held
     * until its first chunk arrives so that an empty chunked body can be turned into no body at all before the request is dispatched.
     * The checks on its headers, and any {@code 100 Continue}, do not wait for that chunk because the client may be waiting for them.
     */
    @Nullable
    private HttpRequest heldRequest;
    private int heldSequence;

    /** Whether a request has been rejected, after which the connection is closing and nothing more is read. */
    private boolean rejected;

    /**
     * HTTP request content stream for current request, it's null if there is no current request or request is fully-aggregated
     */
    @Nullable
    private Netty4HttpRequestBodyStream currentRequestStream;

    Netty4HttpRequestHandler(
        Netty4HttpPipeliningHandler pipeliningHandler,
        Netty4HttpServerTransport serverTransport,
        ThreadWatchdog.ActivityTracker activityTracker,
        String scheme,
        int maxContentLength
    ) {
        this.pipeliningHandler = pipeliningHandler;
        this.serverTransport = serverTransport;
        this.activityTracker = activityTracker;
        this.scheme = scheme;
        this.maxContentLength = maxContentLength;
    }

    void channelRead(final ChannelHandlerContext ctx, final Object msg) {
        activityTracker.startActivity();
        boolean shouldRead = true;
        try {
            if (rejected) {
                // a read that was already in flight when the request was rejected
                ReferenceCountUtil.release(msg);
                shouldRead = false;
            } else if (msg instanceof HttpRequest request) {
                assert heldRequest == null : "unexpected request while waiting for the first chunk of another";
                currentContentLength = 0;
                if (request.decoderResult().isFailure()) {
                    dispatchFailedRequest(ctx, request, pipeliningHandler.nextReadSequence());
                } else {
                    final String expectValue = request.headers().get(HttpHeaderNames.EXPECT);
                    final RestStatus rejectionStatus = rejectionStatus(request, expectValue);
                    if (rejectionStatus != null) {
                        pipeliningHandler.nextReadSequence();
                        ReferenceCountUtil.release(msg);
                        shouldRead = false;
                        reject(ctx, rejectionStatus);
                    } else {
                        // any Expect header other than 100-continue was rejected above
                        final boolean continueExpected = expectValue != null;
                        if (continueExpected) {
                            HttpUtil.set100ContinueExpected(request, false);
                        }
                        final int sequence = pipeliningHandler.nextReadSequence();
                        if (continueExpected) {
                            // the client may be waiting for this before sending any body, so it must not wait for the first chunk
                            pipeliningHandler.sendContinue(ctx);
                        }
                        if (HttpUtil.isTransferEncodingChunked(request)) {
                            heldRequest = request;
                            heldSequence = sequence;
                        } else {
                            dispatchAcceptedRequest(ctx, request, sequence, null);
                            shouldRead = false;
                        }
                    }
                }
            } else {
                assert msg instanceof HttpContent : "expect HttpContent got " + msg;
                shouldRead = false;
                final var content = (HttpContent) msg;
                if (heldRequest != null) {
                    final var request = heldRequest;
                    heldRequest = null;
                    if (content.decoderResult().isFailure()) {
                        // We still hold the headers, so reject the request before dispatching it as an empty request.
                        request.setDecoderResult(content.decoderResult());
                        content.release();
                        dispatchFailedRequest(ctx, request, heldSequence);
                        shouldRead = true;
                    } else if ((currentContentLength += content.content().readableBytes()) > maxContentLength) {
                        content.release();
                        ReferenceCountUtil.release(request);
                        reject(ctx, RestStatus.REQUEST_ENTITY_TOO_LARGE);
                    } else {
                        if (content instanceof LastHttpContent && content.content().readableBytes() == 0) {
                            // an empty chunked body is no body at all
                            HttpUtil.setTransferEncodingChunked(request, false);
                        }
                        dispatchAcceptedRequest(ctx, request, heldSequence, content);
                    }
                } else if (content.decoderResult().isFailure()) {
                    content.release();
                    reject(ctx, RestStatus.BAD_REQUEST);
                } else if ((currentContentLength += content.content().readableBytes()) > maxContentLength) {
                    content.release();
                    reject(ctx, RestStatus.REQUEST_ENTITY_TOO_LARGE);
                } else {
                    assert currentRequestStream != null : "current stream must exist before handling http content";
                    currentRequestStream.handleNettyContent(content);
                }
            }
        } finally {
            if (msg instanceof LastHttpContent) {
                currentRequestStream = null;
            }
            if (shouldRead) {
                ctx.channel().eventLoop().execute(ctx::read);
            }
            activityTracker.stopActivity();
        }
    }

    private void dispatchFailedRequest(ChannelHandlerContext ctx, HttpRequest request, int sequence) {
        final Throwable cause = request.decoderResult().cause();
        if (cause instanceof HttpHeadersValidationException == false) {
            // Only genuine decoder failures invalidate the connection. Preserve the detailed bad request response.
            request.headers().remove(HttpHeaderNames.CONTENT_LENGTH);
            request.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        }
        final Exception nonError;
        if (cause instanceof Error) {
            ExceptionsHelper.maybeDieOnAnotherThread(cause);
            nonError = new Exception(cause);
        } else {
            nonError = (Exception) cause;
        }
        pipeliningHandler.handlePipelinedRequest(ctx, new Netty4HttpRequest(sequence, request, nonError, scheme));
    }

    /**
     * @param first the first chunk of a chunked request, if it was read ahead of dispatching it: the request's body stream holds it
     *              until the consumer asks for it, and releases it if it is closed first, however soon.
     */
    private void dispatchAcceptedRequest(ChannelHandlerContext ctx, HttpRequest request, int sequence, @Nullable HttpContent first) {
        assert currentRequestStream == null : "current stream must be null for new request";
        final var contentStream = new Netty4HttpRequestBodyStream(
            ctx,
            serverTransport.getThreadPool().getThreadContext(),
            activityTracker,
            first
        );
        currentRequestStream = contentStream;
        pipeliningHandler.handlePipelinedRequest(ctx, new Netty4HttpRequest(sequence, request, contentStream, scheme));
    }

    /**
     * Release anything held when the channel closes.
     */
    void channelInactive() {
        if (heldRequest != null) {
            ReferenceCountUtil.release(heldRequest);
            heldRequest = null;
        }
    }

    /**
     * @return the status with which to reject a (non-failed) request on the basis of its headers alone, or {@code null} to accept it.
     */
    @Nullable
    private RestStatus rejectionStatus(HttpRequest request, @Nullable String expectValue) {
        if (expectValue != null && HttpHeaderValues.CONTINUE.toString().equalsIgnoreCase(expectValue) == false) {
            return RestStatus.EXPECTATION_FAILED;
        }
        if (HttpUtil.getContentLength(request, -1) > maxContentLength) {
            return RestStatus.REQUEST_ENTITY_TOO_LARGE;
        }
        return null;
    }

    /**
     * Reject the most recently read request and stop reading: the connection is closed once the response to it has been written.
     */
    private void reject(ChannelHandlerContext ctx, RestStatus status) {
        rejected = true;
        pipeliningHandler.rejectRequest(ctx, status);
        if (currentRequestStream != null) {
            // Tell the consumer of an already-dispatched request that its body has ended in failure, without reading any more of it.
            currentRequestStream.abort();
            currentRequestStream = null;
        }
    }
}
