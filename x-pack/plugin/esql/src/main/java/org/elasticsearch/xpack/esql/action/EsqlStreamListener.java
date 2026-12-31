/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;

/**
 * Receives the result of an ES|QL stream query without the REST layer.
 * <p>
 * The stream action also has an {@code ActionListener}. The stream is started when it calls {@link #onStart}. The contract is:
 * <ol>
 *   <li>The {@code ActionListener} always completes after this listener got its last call.</li>
 *   <li>{@link #onComplete} is followed by {@code ActionListener.onResponse}.</li>
 *   <li>{@link #onError} is followed by {@code ActionListener.onFailure}.</li>
 *   <li>If the action fails before the stream is started, this listener gets no call. Only {@code ActionListener.onFailure} is
 *       called.</li>
 *   <li>After {@link #onStart}, exactly one of {@link #onComplete} or {@link #onError} is called later. This is also true after
 *       {@link EsqlStreamSubscription#cancel} or {@link EsqlStreamSubscription#fail}: the stream then ends with {@link #onError}.</li>
 *   <li>{@link #onNext} is called zero or more times, after {@link #onStart} and before {@link #onComplete} or {@link #onError}.</li>
 *   <li>{@link #onComplete} and {@link #onError} must not throw an exception.</li>
 * </ol>
 * The query releases its resources only when the {@code ActionListener} completes.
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
     * The stream calls this method one time, when the stream fails after {@link #onStart}. This call needs no demand.
     * The footer is null if the failure has no footer. Otherwise {@code footer.error()} is set.
     */
    void onError(@Nullable StreamFooter footer, Exception e);
}
