/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestCancellableNodeClient;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;

import java.util.List;

import static org.elasticsearch.rest.RestRequest.Method.GET;
import static org.elasticsearch.xpack.esql.formatter.TextFormat.URL_PARAM_FORMAT;

/**
 * {@code GET /_query/stream/{id}}: reads the stored result of a stream as NDJSON, the counterpart of {@code RestEsqlGetAsyncResultAction}.
 * The response is written by the {@link EsqlStreamResponseListener} that {@code POST /_query/stream} uses.
 * <ul>
 *   <li>{@code offset}: the first row to return.</li>
 *   <li>{@code max_rows} and {@code max_bytes}: stop after this many rows, or about this many bytes. {@code max_bytes} is a number of
 *       bytes or a size with a unit such as {@code 1mb}. Setting either to {@code 0} returns the status only, unlike
 *       {@code POST /_query/stream}, which rejects {@code max_bytes=0} because its response always writes the first row.</li>
 *   <li>{@code wait_timeout}: how long to keep reading rows that are not stored yet, until {@code max_rows} or {@code max_bytes} is
 *       reached. Defaults to 1m, at most 5m.</li>
 *   <li>{@code keep_alive}: how long to keep the stream from now on. It replaces the expiration time stored for the stream, as it does
 *       for {@code GET /_query/async/{id}}, so it may also shorten it. Without it the expiration time does not change. It must be
 *       greater than zero and at most {@code esql.stream.max_keep_alive}.</li>
 * </ul>
 * NDJSON is the only format: a {@code format} parameter or an {@code Accept} header that asks for another one is a 400, as for
 * {@code POST /_query/stream}.
 */
@ServerlessScope(Scope.PUBLIC)
public class RestEsqlGetStreamResultAction extends BaseRestHandler {

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, "/_query/stream/{id}"));
    }

    @Override
    public String getName() {
        return "esql_get_stream_result";
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
        // NDJSON is the only format, as for the POST
        RestEsqlStreamQueryAction.validateFormat("GET /_query/stream/{id}", request.param(URL_PARAM_FORMAT), request.header("Accept"));
        GetStreamResultRequest get = parseRequest(request);
        StreamOptions options = new StreamOptions(StreamOptions.Store.NONE, get.maxRows(), get.maxBytes());
        return channel -> {
            EsqlStreamResponseListener restListener = new EsqlStreamResponseListener(
                channel,
                client.threadPool().getThreadContext(),
                options,
                get.offset()
            );
            new RestCancellableNodeClient(client, request.getHttpChannel()).execute(
                EsqlStreamGetResultAction.INSTANCE,
                get.withStreamListener(restListener),
                restListener
            );
        };
    }

    /**
     * Reads the parameters. A limit that is not provided stays unlimited, and an unset {@code wait_timeout} is
     * {@link GetStreamResultRequest#DEFAULT_WAIT_TIMEOUT}. A value that cannot be parsed is a 400, and so is a negative offset or
     * limit, a {@code wait_timeout} above {@link GetStreamResultRequest#MAX_WAIT_TIMEOUT}, a negative {@code wait_timeout}, and a
     * {@code keep_alive} that is not greater than zero. A {@code keep_alive} that is not provided stays {@code null}.
     */
    static GetStreamResultRequest parseRequest(RestRequest request) {
        String streamId = request.param("id");
        long offset = request.paramAsLong("offset", 0L);
        long maxRows = GetStreamResultRequest.NO_LIMIT;
        if (request.hasParam("max_rows")) {
            maxRows = request.paramAsLong("max_rows", 0L);
            if (maxRows < 0) {
                // a negative value must not be read as the internal "not provided" marker
                throw new IllegalArgumentException("[max_rows] must be greater than or equal to 0 but was [" + maxRows + "]");
            }
        }
        long maxBytes = GetStreamResultRequest.NO_LIMIT;
        if (request.hasParam("max_bytes")) {
            maxBytes = parseMaxBytes(request.param("max_bytes"), request);
            if (maxBytes < 0) {
                throw new IllegalArgumentException("[max_bytes] must be greater than or equal to 0 but was [" + maxBytes + "]");
            }
        }
        TimeValue waitTimeout = request.paramAsTime("wait_timeout", null);
        TimeValue keepAlive = request.paramAsTime("keep_alive", null);
        return new GetStreamResultRequest(streamId, offset, maxRows, maxBytes, waitTimeout, keepAlive);
    }

    private static long parseMaxBytes(String value, RestRequest request) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            // not a bare number of bytes, so it has to be a size with a unit, and a value that is neither is a 400
            return request.paramAsSize("max_bytes", null).getBytes();
        }
    }
}
