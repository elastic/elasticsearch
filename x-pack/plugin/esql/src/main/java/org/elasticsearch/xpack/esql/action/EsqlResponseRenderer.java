/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.rest.OffThreadXContentResponse;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.MediaType;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;

import java.io.IOException;
import java.util.concurrent.Executor;

/**
 * Renders an {@link EsqlQueryResponse} off the network thread when the response cannot be written cheaply.
 * <p>
 * A {@code _source} or {@code _unmapped_fields} value is copied as raw bytes when the response is compact JSON with no filter. Otherwise,
 * which is {@code pretty}, a {@code filter_path} that keeps the value, or any format other than JSON, it is parsed and written again token
 * by token, and that takes time in proportion to the size of the value. By default that happens in
 * {@link org.elasticsearch.rest.ChunkedRestResponseBodyPart#encodeChunk}, on a network thread that HTTP and node-to-node traffic share.
 * For these requests {@link OffThreadXContentResponse} does it on the {@code esql_worker} pool instead. Every other response, which is
 * nearly all of them, is written as before.
 */
public final class EsqlResponseRenderer {

    /** Renders nothing off the network thread. For handlers that are created without the services that this needs. */
    public static final EsqlResponseRenderer DISABLED = new EsqlResponseRenderer();

    private final SetOnce<BigArrays> bigArrays = new SetOnce<>();

    /**
     * Gives the renderer the memory that the rendered bytes come from. It is called once, when the plugin has created its components,
     * before any request can arrive.
     */
    public void setBigArrays(BigArrays bigArrays) {
        this.bigArrays.set(bigArrays);
    }

    /**
     * @param responseType the format of the response, which is chosen by the {@code format} parameter or the {@code Accept} header and is
     *                     not the format of the request body
     * @return whether the response to this request is better rendered off the network thread: the value of a {@code SOURCE} column
     * cannot be copied raw if the response is pretty-printed or filtered, or is not JSON.
     */
    static boolean takesSlowPath(RestRequest request, MediaType responseType) {
        return request.paramAsBoolean("pretty", false) || request.hasParam("filter_path") || responseType != XContentType.JSON;
    }

    /**
     * @return whether {@link #render} should be used for a response of this type to this request. Only the x-content formats are
     * rendered this way: the text and Arrow formats do not parse the value of a {@code SOURCE} column again.
     */
    boolean applies(RestRequest request, MediaType responseType) {
        return bigArrays.get() != null && responseType instanceof XContentType && takesSlowPath(request, responseType);
    }

    /**
     * Renders the first part of the response on the calling thread, which must not be a network thread, and the others on the
     * {@code esql_worker} pool.
     *
     * @param resources keeps the response alive. It is released with the returned response, or by the caller if this throws.
     */
    OffThreadXContentResponse render(EsqlQueryResponse response, RestChannel channel, ThreadPool threadPool, Releasable resources)
        throws IOException {
        return OffThreadXContentResponse.create(response, channel.request(), channel, executor(threadPool), bigArrays.get(), resources);
    }

    /**
     * @return the executor for rendering, or {@code null} if this is the renderer that does not render
     */
    @Nullable
    static Executor executor(ThreadPool threadPool) {
        return threadPool.executor(EsqlPlugin.computePool());
    }
}
