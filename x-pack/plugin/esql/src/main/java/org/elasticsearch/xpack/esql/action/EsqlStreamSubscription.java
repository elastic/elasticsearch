/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

/**
 * Lets an {@link EsqlStreamListener} control the stream that it receives.
 * It is like {@link java.util.concurrent.Flow.Subscription}, but the listener can also fail the stream with its own error.
 * Thus the query ends with the error of the consumer, and not with a cancellation.
 */
public interface EsqlStreamSubscription {

    /**
     * Asks the stream for {@code n} more pages. The stream sends no page and no {@link EsqlStreamListener#onComplete} without demand.
     */
    void request(long n);

    /**
     * Stops the stream because the listener needs no more pages. The query is cancelled.
     * After this call, the stream makes no more calls to the listener.
     */
    void cancel();

    /**
     * Stops the stream because the listener failed, for example when it cannot send the pages to the client.
     * The query fails with {@code e}.
     */
    void fail(Exception e);
}
