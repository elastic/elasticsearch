/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.Level;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.RestRefCountedChunkedToXContentListener;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.MediaType;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.formatter.TextFormat;
import org.elasticsearch.xpack.esql.formatter.arrow.ArrowFormat;
import org.elasticsearch.xpack.esql.formatter.arrow.ArrowResponse;
import org.elasticsearch.xpack.esql.plugin.EsqlMediaTypeParser;

import java.io.IOException;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.formatter.TextFormat.CSV;
import static org.elasticsearch.xpack.esql.formatter.TextFormat.URL_PARAM_DELIMITER;

/**
 * Listens for a single {@link EsqlQueryResponse}, builds a corresponding {@link RestResponse} and sends it.
 */
public final class EsqlResponseListener extends RestRefCountedChunkedToXContentListener<EsqlQueryResponse> {
    /**
     * A simple, thread-safe stop watch for timing a single action.
     * Allows to stop the time for building a response and to log it at a later point.
     */
    private static class ThreadSafeStopWatch {
        /**
         * Start time of the watch
         */
        private final long startTimeNS = System.nanoTime();

        /**
         * End time of the watch
         */
        private long endTimeNS;

        /**
         * Is the stop watch currently running?
         */
        private boolean running = true;

        /**
         * Starts the {@link ThreadSafeStopWatch} immediately after construction.
         */
        ThreadSafeStopWatch() {}

        /**
         * Stop the stop watch (or do nothing if it was already stopped) and return the elapsed time since starting.
         * @return the elapsed time since starting the watch
         */
        public TimeValue stop() {
            synchronized (this) {
                if (running) {
                    endTimeNS = System.nanoTime();
                    running = false;
                }

                return new TimeValue(endTimeNS - startTimeNS, TimeUnit.NANOSECONDS);
            }
        }
    }

    private static final Logger LOGGER = LogManager.getLogger(EsqlResponseListener.class);
    private static final String HEADER_NAME_TOOK_NANOS = "Took-nanos";
    private final RestChannel channel;
    private final RestRequest restRequest;
    private final MediaType mediaType;
    /**
     * Keep the initial query for logging purposes.
     */
    private final String esqlQueryOrId;
    /**
     * Stop the time it took to build a response to later log it. Use something thread-safe here because stopping time requires state and
     * {@link EsqlResponseListener} might be used from different threads.
     */
    private final ThreadSafeStopWatch stopWatch = new ThreadSafeStopWatch();

    /**
     * To correctly time the execution of a request, a {@link EsqlResponseListener} must be constructed immediately before execution begins.
     */
    public EsqlResponseListener(RestChannel channel, RestRequest restRequest, EsqlQueryRequest esqlRequest) {
        this(channel, restRequest, esqlRequest.queryDescription(), EsqlMediaTypeParser.getResponseMediaType(restRequest, esqlRequest));
    }

    /**
     * Async query GET API does not have an EsqlQueryRequest.
     */
    public EsqlResponseListener(RestChannel channel, RestRequest getRequest) {
        this(channel, getRequest, getRequest.param("id"), EsqlMediaTypeParser.getResponseMediaType(getRequest, XContentType.JSON));
    }

    private EsqlResponseListener(RestChannel channel, RestRequest restRequest, String esqlQueryOrId, MediaType mediaType) {
        super(channel);
        this.channel = channel;
        this.restRequest = restRequest;
        this.esqlQueryOrId = esqlQueryOrId;
        this.mediaType = mediaType;
        checkDelimiter();
    }

    @Override
    protected void processResponse(EsqlQueryResponse esqlQueryResponse) throws IOException {
        logPartialFailures(channel.request().rawPath(), channel.request().params(), esqlQueryResponse.getExecutionInfo());
        channel.sendResponse(buildResponse(esqlQueryResponse));
    }

    /**
     * The most bytes asked of one chunk when values are written again token by token. Such a chunk holds the network thread for as long
     * as it takes to write it, and the usual hint is large enough for that to delay other requests on the same connection thread.
     */
    private static final int SLOW_PATH_CHUNK_BYTES = 64 * 1024;

    /**
     * Whether the response is pretty printed, filtered or not JSON. A serialised value such as a {@code _source} can only be copied as it
     * is into a compact, unfiltered JSON response; in any other it is parsed and written again, which costs far more per byte.
     */
    private boolean takesSlowPath() {
        return restRequest.paramAsBoolean("pretty", false) || restRequest.hasParam("filter_path") || mediaType != XContentType.JSON;
    }

    /**
     * Wraps a body part so that each of its chunks is asked for at most {@code maxBytes}, however large a hint the transport gives.
     */
    static ChunkedRestResponseBodyPart capChunks(ChunkedRestResponseBodyPart part, int maxBytes) {
        return new ChunkedRestResponseBodyPart() {
            @Override
            public boolean isPartComplete() {
                return part.isPartComplete();
            }

            @Override
            public boolean isLastPart() {
                return part.isLastPart();
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                part.getNextPart(listener.map(next -> capChunks(next, maxBytes)));
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
                return part.encodeChunk(Math.min(sizeHint, maxBytes), recycler);
            }

            @Override
            public String getResponseContentTypeString() {
                return part.getResponseContentTypeString();
            }
        };
    }

    private RestResponse buildResponse(EsqlQueryResponse esqlResponse) throws IOException {
        boolean success = false;
        final Releasable releasable = releasableFromResponse(esqlResponse);
        try {
            RestResponse restResponse;
            if (mediaType instanceof TextFormat format) {
                restResponse = RestResponse.chunked(
                    RestStatus.OK,
                    ChunkedRestResponseBodyPart.fromTextChunks(format.contentType(restRequest), format.format(restRequest, esqlResponse)),
                    releasable
                );
            } else if (mediaType == ArrowFormat.INSTANCE) {
                boolean dropNullColumns = restRequest.paramAsBoolean(EsqlQueryResponse.DROP_NULL_COLUMNS_OPTION, false);
                var columns = esqlResponse.columns().stream().map(c -> new ArrowResponse.Column(c.type(), c.name())).toList();
                ArrowResponse arrowResponse = dropNullColumns
                    ? new ArrowResponse(columns, esqlResponse.pages(), esqlResponse.nullColumns())
                    : new ArrowResponse(columns, esqlResponse.pages());
                restResponse = RestResponse.chunked(RestStatus.OK, arrowResponse, Releasables.wrap(arrowResponse, releasable));
            } else {
                ChunkedRestResponseBodyPart part = ChunkedRestResponseBodyPart.fromXContent(esqlResponse, channel.request(), channel);
                if (takesSlowPath()) {
                    part = capChunks(part, SLOW_PATH_CHUNK_BYTES);
                }
                restResponse = RestResponse.chunked(RestStatus.OK, part, releasable);
            }
            restResponse.addHeader(HEADER_NAME_TOOK_NANOS, Long.toString(getTook(esqlResponse, TimeUnit.NANOSECONDS)));
            success = true;
            return restResponse;
        } finally {
            if (success == false) {
                releasable.close();
            }
        }
    }

    /**
     * If the {@link EsqlQueryResponse} has overallTook time present, use that, as it persists across
     * REST calls, so it works properly with long-running async-searches.
     * @param esqlResponse
     * @return took time in nanos either from the {@link EsqlQueryResponse} or the stopWatch in this object
     */
    private long getTook(EsqlQueryResponse esqlResponse, TimeUnit timeUnit) {
        assert timeUnit == TimeUnit.NANOSECONDS || timeUnit == TimeUnit.MILLISECONDS : "Unsupported TimeUnit: " + timeUnit;
        TimeValue tookTime = stopWatch.stop();
        if (esqlResponse != null && esqlResponse.getExecutionInfo() != null && esqlResponse.getExecutionInfo().overallTook() != null) {
            tookTime = esqlResponse.getExecutionInfo().overallTook();
        }
        if (timeUnit == TimeUnit.NANOSECONDS) {
            return tookTime.nanos();
        } else {
            return tookTime.millis();
        }
    }

    /**
     * Log internal server errors all the time and log queries if debug is enabled.
     */
    public ActionListener<EsqlQueryResponse> wrapWithLogging() {
        ActionListener<EsqlQueryResponse> listener = ActionListener.wrap(this::onResponse, ex -> {
            logOnFailure(ex);
            onFailure(ex);
        });
        if (LOGGER.isDebugEnabled() == false) {
            return listener;
        }
        Consumer<EsqlQueryResponse> logger = response -> LOGGER.debug(
            "ESQL query execution {}.\nQuery string or async ID: [{}]\nExecution time: {}ms",
            response == null ? "failed" : "finished",
            esqlQueryOrId,
            getTook(response, TimeUnit.MILLISECONDS)
        );
        return ActionListener.wrap(r -> {
            listener.onResponse(r);
            logger.accept(r);
        }, ex -> {
            // In case of failure, stop the time manually before sending out the response.
            logger.accept(null);
            listener.onFailure(ex);
        });
    }

    public static void logOnFailure(Throwable throwable) {
        RestStatus status = ExceptionsHelper.status(throwable);
        var level = status.getStatus() >= 500 ? Level.WARN : Level.DEBUG;
        LOGGER.log(level, () -> "ESQL request failed with status [" + status + "]: ", throwable);
    }

    /*
     * Special handling for the "delimiter" parameter which should only be
     * checked for being present or not in the case of CSV format. We cannot
     * override {@link BaseRestHandler#responseParams()} because this
     * parameter should only be checked for CSV, not other formats.
     */
    private void checkDelimiter() {
        if (mediaType != CSV && restRequest.hasParam(URL_PARAM_DELIMITER)) {
            String message = String.format(
                Locale.ROOT,
                "parameter: [%s] can only be used with the format [%s] for request [%s]",
                URL_PARAM_DELIMITER,
                CSV.queryParameter(),
                restRequest.path()
            );
            throw new IllegalArgumentException(message);
        }
    }

    /**
     * Log all partial request failures to the {@code rest.suppressed} logger
     * so an operator can categorize them after the fact.
     */
    public static void logPartialFailures(String rawPath, Map<String, String> params, EsqlExecutionInfo executionInfo) {
        if (executionInfo == null) {
            return;
        }
        for (EsqlExecutionInfo.Cluster cluster : executionInfo.getClusters().values()) {
            for (ShardSearchFailure failure : cluster.getFailures()) {
                if (LOGGER.isWarnEnabled()) {
                    String clusterMessage = cluster.getClusterAlias().equals(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)
                        ? ""
                        : ", cluster: " + cluster.getClusterAlias();
                    LOGGER.warn("partial failure at path: {}, params: {}{}", rawPath, params, clusterMessage, failure);
                }
            }
        }
    }
}
