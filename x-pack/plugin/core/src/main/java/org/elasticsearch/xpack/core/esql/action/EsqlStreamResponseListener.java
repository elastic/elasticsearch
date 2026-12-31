/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.esql.action;

import org.elasticsearch.core.Nullable;

import java.util.List;

/**
 * Receives the result of a streamed ES|QL query, page by page. It lets plugins that cannot depend on ES|QL read a stream.
 * <p>
 * {@link EsqlStreamInternalQueryAction} also has an {@code ActionListener}. The stream is started when it calls {@link #onStarted}.
 * The contract is:
 * <ol>
 *   <li>The {@code ActionListener} always completes after this listener got its last call.</li>
 *   <li>{@link #onComplete} is followed by {@code ActionListener.onResponse}.</li>
 *   <li>{@link #onFailure} is followed by {@code ActionListener.onFailure}.</li>
 *   <li>If the action fails before the stream is started, this listener gets no call. Only {@code ActionListener.onFailure} is
 *       called.</li>
 *   <li>After {@link #onStarted}, exactly one of {@link #onComplete} or {@link #onFailure} is called later. This is also true after
 *       {@link Stream#cancel} or {@link Stream#fail}: the stream then ends with {@link #onFailure}.</li>
 *   <li>{@link #onPage} is called zero or more times, after {@link #onStarted} and before {@link #onComplete} or {@link #onFailure}.
 *   </li>
 *   <li>{@link #onComplete} and {@link #onFailure} must not throw an exception.</li>
 * </ol>
 * The stream calls this listener one call at a time, but possibly on different threads.
 */
public interface EsqlStreamResponseListener {

    /**
     * Called one time, before the first page. The stream sends no page until the listener calls {@link Stream#request}.
     * If this method throws an exception, the stream fails.
     */
    void onStarted(Header header, Stream stream);

    /**
     * Called one time for each page that the listener requested.
     * The page is released when this method returns. Thus the listener must read it before it returns.
     *
     * @param isPartialSoFar {@code true} if the query has recorded a failure so far. A later page or the footer can still become
     *                       partial, so only {@link Footer#isPartial()} is final.
     */
    void onPage(boolean isPartialSoFar, PageReader page);

    /**
     * Called one time, after the last page. This call also needs demand.
     * Thus the listener must request pages until it gets this call or {@link #onFailure}.
     * The stream is complete, so {@link Stream#fail} has no effect here.
     */
    void onComplete(Footer footer);

    /**
     * Called one time when the stream fails after {@link #onStarted}. This call needs no demand.
     *
     * @param footer the summary of the query until the failure, or {@code null} if there is none
     */
    void onFailure(@Nullable Footer footer, Exception e);

    /**
     * The data that the listener gets before the first page.
     *
     * @param columns the columns of the result, in the order of the values in each row
     */
    record Header(List<? extends ColumnInfo> columns) {}

    /**
     * The summary of the query, that the listener gets at the end of the stream.
     *
     * @param tookMillis the time that the query took, in milliseconds
     * @param isPartial  {@code true} if the result does not contain all the data, for example because a cluster or a shard failed
     * @param clusters   the status of each cluster, as in {@link EsqlResponse#clusters()}
     */
    record Footer(long tookMillis, boolean isPartial, List<EsqlClusterInfo> clusters) {}

    /**
     * Reads the values of one page. It is valid only during {@link EsqlStreamResponseListener#onPage}. A read after that fails.
     * <p>
     * A single value is returned as is. A multi-value is a {@link List}. A missing value is {@code null}.
     */
    interface PageReader {

        /** Returns the rows of the page. Each row has one value for each column, in the order of {@link Header#columns()}. */
        Iterable<List<Object>> rows();

        /** Returns the values of one column, one value for each row of the page. */
        Iterable<Object> column(int columnIndex);
    }

    /**
     * Lets the listener control the stream. The listener can call these methods from inside its own callbacks.
     */
    interface Stream {

        /**
         * Asks the stream for {@code n} more pages.
         * The stream sends no page and no {@link EsqlStreamResponseListener#onComplete} without demand.
         */
        void request(long n);

        /** Stops the stream because the listener needs no more pages. The query is cancelled. */
        void cancel();

        /** Stops the stream because the listener failed. The query fails with {@code e}. */
        void fail(Exception e);
    }
}
