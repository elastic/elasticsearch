/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.client5.http.HttpRoute;
import org.apache.hc.client5.http.nio.AsyncClientConnectionManager;
import org.apache.hc.client5.http.nio.AsyncConnectionEndpoint;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.ConnectionInitiator;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LeaseOutcome;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LeaseTimeRecorder;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Measures how long each request waits for a pooled connection. The HTTP client leases the connection internally while it
 * executes a request, so the connection manager is the only place where that wait can be observed.
 * <p>
 * A lease completes when the pool assigns a connection to the request, which is before that connection is opened. The recorded
 * time is therefore the time spent queuing in the pool and excludes establishing the TCP connection and the TLS handshake.
 * <p>
 * Everything else is delegated unchanged, including closing: the HTTP client closes its connection manager when it shuts down.
 */
final class LeaseTimingConnectionManager implements AsyncClientConnectionManager {

    private final AsyncClientConnectionManager delegate;
    private final LeaseTimeRecorder recorder;
    private final LongSupplier relativeTimeInNanos;

    LeaseTimingConnectionManager(AsyncClientConnectionManager delegate, LeaseTimeRecorder recorder) {
        // The thread pool's relative clock is cached and too coarse to time a lease
        this(delegate, recorder, System::nanoTime);
    }

    // Default for testing
    LeaseTimingConnectionManager(AsyncClientConnectionManager delegate, LeaseTimeRecorder recorder, LongSupplier relativeTimeInNanos) {
        this.delegate = Objects.requireNonNull(delegate);
        this.recorder = Objects.requireNonNull(recorder);
        this.relativeTimeInNanos = Objects.requireNonNull(relativeTimeInNanos);
    }

    @Override
    public Future<AsyncConnectionEndpoint> lease(
        String id,
        HttpRoute route,
        Object state,
        Timeout requestTimeout,
        FutureCallback<AsyncConnectionEndpoint> callback
    ) {
        long startNanos = relativeTimeInNanos.getAsLong();
        // The wait is recorded in a try block so that the client's callback is completed no matter what: a lease whose callback is
        // never completed leaves its request hanging forever.
        return delegate.lease(id, route, state, requestTimeout, new FutureCallback<>() {
            @Override
            public void completed(AsyncConnectionEndpoint endpoint) {
                try {
                    record(LeaseOutcome.LEASED, startNanos);
                } finally {
                    if (callback != null) {
                        callback.completed(endpoint);
                    }
                }
            }

            @Override
            public void failed(Exception e) {
                try {
                    record(LeaseOutcome.FAILED, startNanos);
                } finally {
                    if (callback != null) {
                        callback.failed(e);
                    }
                }
            }

            @Override
            public void cancelled() {
                try {
                    // Requests that give up while waiting are the longest waits, so they are recorded as well
                    record(LeaseOutcome.CANCELLED, startNanos);
                } finally {
                    if (callback != null) {
                        callback.cancelled();
                    }
                }
            }
        });
    }

    private void record(LeaseOutcome outcome, long startNanos) {
        recorder.record(outcome, TimeUnit.NANOSECONDS.toMillis(relativeTimeInNanos.getAsLong() - startNanos));
    }

    @Override
    public void release(AsyncConnectionEndpoint endpoint, Object newState, TimeValue validDuration) {
        delegate.release(endpoint, newState, validDuration);
    }

    @Override
    public Future<AsyncConnectionEndpoint> connect(
        AsyncConnectionEndpoint endpoint,
        ConnectionInitiator connectionInitiator,
        Timeout connectTimeout,
        Object attachment,
        HttpContext context,
        FutureCallback<AsyncConnectionEndpoint> callback
    ) {
        return delegate.connect(endpoint, connectionInitiator, connectTimeout, attachment, context, callback);
    }

    @Override
    public void upgrade(AsyncConnectionEndpoint endpoint, Object attachment, HttpContext context) {
        delegate.upgrade(endpoint, attachment, context);
    }

    // Overridden because the interface's default implementation completes the callback before the upgrade has finished
    @Override
    public void upgrade(
        AsyncConnectionEndpoint endpoint,
        Object attachment,
        HttpContext context,
        FutureCallback<AsyncConnectionEndpoint> callback
    ) {
        delegate.upgrade(endpoint, attachment, context, callback);
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public void close(CloseMode closeMode) {
        delegate.close(closeMode);
    }
}
