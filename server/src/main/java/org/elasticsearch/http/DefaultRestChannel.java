/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStream;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.network.CloseableChannel;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.AbstractRestChannel;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.LoggingChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.tasks.Task.X_OPAQUE_ID_HTTP_HEADER;

/**
 * The default rest channel for incoming requests. This class implements the basic logic for sending a rest
 * response. It will set necessary headers nad ensure that bytes are released after the response is sent.
 */
public class DefaultRestChannel extends AbstractRestChannel {

    private static final Logger logger = LogManager.getLogger(DefaultRestChannel.class);

    /**
     * The size hint for the first chunk of a chunked response that has one part. This channel encodes that chunk before it creates the
     * HTTP response, and a body that is complete in the chunk goes out as a full response with a content length. The chunked response
     * machinery of the transport then only runs for a body that needs it, and the transport knows the size of each other body when it
     * decides whether to compress it.
     */
    private static final int FIRST_CHUNK_SIZE_HINT = ByteSizeUnit.KB.toIntBytes(256);

    static final String CLOSE = "close";
    static final String CONNECTION = "connection";
    static final String KEEP_ALIVE = "keep-alive";
    static final String CONTENT_TYPE = "content-type";
    static final String CONTENT_LENGTH = "content-length";
    static final String SET_COOKIE = "set-cookie";
    /**
     * Response header carrying this node's {@code cluster.name}, emitted only when
     * {@link HttpTransportSettings#SETTING_HTTP_CLUSTER_NAME_HEADER_ENABLED} is enabled.
     */
    static final String CLUSTER_NAME_HEADER = "Elastic-Cluster-Name";

    private final HttpRequest httpRequest;
    private final Recycler<BytesRef> recycler;
    private final HttpHandlingSettings settings;
    private final ThreadContext threadContext;
    private final HttpChannel httpChannel;
    private final CorsHandler corsHandler;
    private final HttpServerInstrumentation instrumentation;

    @Nullable
    private final HttpTracer httpLogger;

    DefaultRestChannel(
        HttpChannel httpChannel,
        HttpRequest httpRequest,
        RestRequest request,
        Recycler<BytesRef> recycler,
        HttpHandlingSettings settings,
        ThreadContext threadContext,
        CorsHandler corsHandler,
        @Nullable HttpTracer httpLogger,
        HttpServerInstrumentation instrumentation
    ) {
        super(request, settings.detailedErrorsEnabled());
        this.httpChannel = httpChannel;
        this.httpRequest = httpRequest;
        this.recycler = recycler;
        this.settings = settings;
        this.threadContext = threadContext;
        this.corsHandler = corsHandler;
        this.httpLogger = httpLogger;
        this.instrumentation = instrumentation;
    }

    @Override
    protected BytesStream newBytesOutput() {
        return new RecyclerBytesStreamOutput(recycler);
    }

    @Override
    public void sendResponse(RestResponse restResponse) {
        // We're sending a response so we know we won't be needing the request content again and release it
        httpRequest.release();

        final ArrayList<Releasable> toClose = new ArrayList<>(4);
        if (HttpUtils.shouldCloseConnection(httpRequest)) {
            toClose.add(() -> CloseableChannel.closeChannel(httpChannel));
        }
        toClose.add(instrumentation.prepareEnd(request, restResponse));
        toClose.add(restResponse);

        boolean success = false;
        String opaque = null;
        String contentLength = null;

        boolean isHeadRequest = false;
        try {
            if (request.method() == RestRequest.Method.HEAD) {
                isHeadRequest = true;
            }
        } catch (IllegalArgumentException ignored) {
            assert restResponse.status() == RestStatus.METHOD_NOT_ALLOWED
                : "request HTTP method is unsupported but HTTP status is not METHOD_NOT_ALLOWED(405)";
        }
        try {
            final HttpResponse httpResponse;
            if (isHeadRequest == false && restResponse.isChunked()) {
                ChunkedRestResponseBodyPart chunkedContent = restResponse.chunkedContent();
                if (httpLogger != null && httpLogger.isBodyTracerEnabled()) {
                    final var loggerStream = httpLogger.openResponseBodyLoggingStream(request.getRequestId());
                    toClose.add(() -> {
                        try {
                            loggerStream.close();
                        } catch (Exception e) {
                            assert false : e; // nothing much to go wrong here
                        }
                    });
                    chunkedContent = new LoggingChunkedRestResponseBodyPart(chunkedContent, loggerStream);
                }

                if (chunkedContent.isLastPart()) {
                    // A body with more than one part keeps all of its encoding on the transport thread, which the streaming responses
                    // rely on.
                    final FirstChunkEncodedBodyPart encodedContent;
                    final boolean isBodyComplete;
                    try {
                        encodedContent = new FirstChunkEncodedBodyPart(
                            chunkedContent.encodeChunk(FIRST_CHUNK_SIZE_HINT, recycler),
                            chunkedContent
                        );
                        toClose.add(encodedContent);
                        isBodyComplete = chunkedContent.isPartComplete();
                    } catch (Exception e) {
                        // The transport closes the connection when it cannot encode a chunk, and so does this channel. An exception
                        // would make the caller send an error response, which the REST layer refuses as a second response.
                        logger.error(
                            () -> Strings.format("caught exception while encoding response chunk, closing connection %s", httpChannel),
                            e
                        );
                        toClose.add(() -> CloseableChannel.closeChannel(httpChannel));
                        return;
                    }
                    if (isBodyComplete) {
                        final BytesReference content = encodedContent.firstChunk();
                        contentLength = String.valueOf(content.length());
                        httpResponse = httpRequest.createResponse(restResponse.status(), content);
                    } else {
                        httpResponse = httpRequest.createResponse(restResponse.status(), encodedContent);
                    }
                } else {
                    httpResponse = httpRequest.createResponse(restResponse.status(), chunkedContent);
                }
            } else {
                final BytesReference content = restResponse.content();
                if (content instanceof Releasable releasable) {
                    toClose.add(releasable);
                }
                toClose.add(this::releaseOutputBuffer);

                BytesReference finalContent = isHeadRequest ? BytesArray.EMPTY : content;

                if (httpLogger != null && httpLogger.isBodyTracerEnabled()) {
                    try (var responseBodyLoggingStream = httpLogger.openResponseBodyLoggingStream(request.getRequestId())) {
                        finalContent.writeTo(responseBodyLoggingStream);
                    } catch (Exception e) {
                        assert false : e; // nothing much to go wrong here
                    }
                }

                httpResponse = httpRequest.createResponse(restResponse.status(), finalContent);
            }
            corsHandler.setCorsResponseHeaders(httpRequest, httpResponse);

            opaque = request.header(X_OPAQUE_ID_HTTP_HEADER);
            if (opaque != null) {
                setHeaderField(httpResponse, X_OPAQUE_ID_HTTP_HEADER, opaque);
            }

            // Add all custom headers
            addCustomHeaders(httpResponse, restResponse.getHeaders());
            addCustomHeaders(httpResponse, restResponse.filterHeaders(threadContext.getResponseHeaders()));

            HttpUtils.addDateHeader(httpResponse, Instant.now());

            // Optionally surface the cluster name so clients (e.g. telemetry agents) can capture it without an extra
            // request, mirroring the X-Found-Handling-Cluster header added by the Elastic Cloud proxy. It is withheld
            // from unauthenticated responses so the cluster name is not disclosed to callers that failed authentication.
            if (settings.clusterNameHeaderValue() != null
                && restResponse.status() != RestStatus.UNAUTHORIZED
                && restResponse.status() != RestStatus.FORBIDDEN) {
                setHeaderField(httpResponse, CLUSTER_NAME_HEADER, settings.clusterNameHeaderValue());
            }

            // If our response doesn't specify a content-type header, set one
            setHeaderField(httpResponse, CONTENT_TYPE, restResponse.contentType(), false);
            if (restResponse.isChunked() == false) {
                // If our response has no content-length, calculate and set one
                contentLength = String.valueOf(restResponse.content().length());
                setHeaderField(httpResponse, CONTENT_LENGTH, contentLength, false);
            } else if (contentLength != null) {
                // the chunked body was complete in its first chunk
                setHeaderField(httpResponse, CONTENT_LENGTH, contentLength, false);
            } else {
                setHeaderField(httpResponse, "Transfer-Encoding", "chunked");
            }

            addCookies(httpResponse);

            ActionListener<Void> listener = ActionListener.releasing(Releasables.wrap(toClose));
            if (httpLogger != null) {
                final var finalContentLength = contentLength;
                final var finalOpaque = opaque;
                listener = ActionListener.runAfter(
                    listener,
                    () -> httpLogger.logResponse(restResponse, httpChannel, finalContentLength, finalOpaque, request.getRequestId(), true)
                );
            }

            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                httpChannel.sendResponse(httpResponse, listener);
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(toClose);
                if (httpLogger != null) {
                    httpLogger.logResponse(restResponse, httpChannel, contentLength, opaque, request.getRequestId(), false);
                }
            }
        }
    }

    private static void setHeaderField(HttpResponse response, String headerField, String value) {
        setHeaderField(response, headerField, value, true);
    }

    private static void setHeaderField(HttpResponse response, String headerField, String value, boolean override) {
        if (override || response.containsHeader(headerField) == false) {
            response.addHeader(headerField, value);
        }
    }

    private static void addCustomHeaders(HttpResponse response, Map<String, List<String>> customHeaders) {
        if (customHeaders != null) {
            for (Map.Entry<String, List<String>> headerEntry : customHeaders.entrySet()) {
                for (String headerValue : headerEntry.getValue()) {
                    setHeaderField(response, headerEntry.getKey(), headerValue);
                }
            }
        }
    }

    private void addCookies(HttpResponse response) {
        if (settings.resetCookies()) {
            List<String> cookies = request.getHttpRequest().strictCookies();
            if (cookies.isEmpty() == false) {
                for (String cookie : cookies) {
                    response.addHeader(SET_COOKIE, cookie);
                }
            }
        }
    }

    /**
     * The first part of a chunked body whose first chunk is encoded already. The HTTP transport gets that chunk from the first call to
     * {@link #encodeChunk} and takes over its release. Until then this object releases the chunk when it is closed, which covers a
     * response that the transport never writes and a body that goes out as a full response.
     */
    private static final class FirstChunkEncodedBodyPart implements ChunkedRestResponseBodyPart, Releasable {

        @Nullable // once the transport took it, or it is released
        private ReleasableBytesReference firstChunk;
        private final ChunkedRestResponseBodyPart delegate;

        FirstChunkEncodedBodyPart(ReleasableBytesReference firstChunk, ChunkedRestResponseBodyPart delegate) {
            this.firstChunk = firstChunk;
            this.delegate = delegate;
        }

        ReleasableBytesReference firstChunk() {
            return firstChunk;
        }

        @Override
        public boolean isPartComplete() {
            return firstChunk == null && delegate.isPartComplete();
        }

        @Override
        public boolean isLastPart() {
            return delegate.isLastPart();
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            delegate.getNextPart(listener);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            if (firstChunk != null) {
                final ReleasableBytesReference chunk = firstChunk;
                firstChunk = null;
                return chunk;
            }
            return delegate.encodeChunk(sizeHint, recycler);
        }

        @Override
        public String getResponseContentTypeString() {
            return delegate.getResponseContentTypeString();
        }

        @Override
        public void close() {
            Releasables.close(firstChunk);
            firstChunk = null;
        }
    }
}
