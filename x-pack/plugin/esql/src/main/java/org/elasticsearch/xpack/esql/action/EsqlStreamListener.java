/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;

/**
 * Receives the result of an ES|QL stream query without the REST layer.
 * The stream ends with one call to {@link #onComplete} or one call to {@link #onError}.
 * If the listener cancels the subscription, the stream makes no more calls to the listener.
 * If the request fails before the action starts, for example at validation, the stream makes no calls to the listener.
 * Only the {@code ActionListener} of the action gets that failure.
 * The query releases its resources only when the {@code ActionListener} of the action completes, which is after {@link #onComplete}
 * or {@link #onError}.
 */
public interface EsqlStreamListener {

    /**
     * The stream calls this method one time, before the first page.
     * The stream sends pages and calls {@link #onComplete} only after the listener calls {@code subscription.request(n)}.
     * If this method throws an exception, the stream fails and calls {@link #onError}.
     */
    void onStart(StreamHeader header, EsqlStreamSubscription subscription);

    /**
     * The stream calls this method one time for each page that the listener requests with {@code subscription.request(n)}.
     * The stream does not send more pages than the listener requests.
     * The listener owns the page and must release it with {@link Page#releaseBlocks()}.
     */
    void onNext(StreamedQueryStats stats, Page page);

    /**
     * The stream calls this method one time, after the last page.
     * This call also needs demand. Thus the listener must continue to request pages until this call occurs.
     * {@code footer.complete()} is false when the response has only a part of the result.
     * An example is a read of a stored stream that is still running.
     * For a read of a stored stream that failed, the footer contains the stored failure.
     */
    void onComplete(StreamFooter footer);

    /**
     * If the query fails before the stream starts, the stream calls this method without a call to {@link #onStart}.
     * The footer is null if the failure has no footer.
     * After {@link #onStart}, {@code footer.error()} is always set if the footer is not null.
     */
    void onError(@Nullable StreamFooter footer, Throwable throwable);
}
