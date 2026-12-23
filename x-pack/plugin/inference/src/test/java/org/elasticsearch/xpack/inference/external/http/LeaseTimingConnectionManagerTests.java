/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.client5.http.HttpRoute;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.nio.AsyncClientConnectionManager;
import org.apache.hc.client5.http.nio.AsyncConnectionEndpoint;
import org.apache.hc.core5.concurrent.BasicFuture;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.ConnectionInitiator;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LeaseOutcome;
import org.elasticsearch.xpack.inference.external.http.HttpConnectionPoolMetrics.LeaseTimeRecorder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;

public class LeaseTimingConnectionManagerTests extends ESTestCase {

    private static final HttpRoute ROUTE = new HttpRoute(new HttpHost("http", "localhost", 9200));

    private record RecordedLease(LeaseOutcome outcome, long elapsedMillis) {}

    private final List<RecordedLease> recordedLeases = new ArrayList<>();
    private final LeaseTimeRecorder recorder = (outcome, elapsedMillis) -> recordedLeases.add(new RecordedLease(outcome, elapsedMillis));
    private final AtomicLong nanoTime = new AtomicLong(randomLong());

    public void testLease_RecordsTheWaitForEveryOutcome() {
        var delegate = new CapturingConnectionManager();
        var manager = new LeaseTimingConnectionManager(delegate, recorder, nanoTime::get);

        var completedCallback = new RecordingCallback();
        manager.lease("id", ROUTE, null, Timeout.DISABLED, completedCallback);
        assertThat(recordedLeases, empty());
        advanceTime(TimeUnit.MILLISECONDS.toNanos(1_500) + 999_999);
        // AsyncConnectionEndpoint is an abstract class that is only passed through here, so a mock is sufficient
        var endpoint = mock(AsyncConnectionEndpoint.class);
        delegate.leaseCallback.completed(endpoint);
        assertThat(completedCallback.events, contains("completed"));
        assertThat(completedCallback.endpoint, sameInstance(endpoint));

        var failedCallback = new RecordingCallback();
        manager.lease("id", ROUTE, null, Timeout.DISABLED, failedCallback);
        advanceTime(TimeUnit.MILLISECONDS.toNanos(250));
        var failure = new IllegalStateException("pool is shut down");
        delegate.leaseCallback.failed(failure);
        assertThat(failedCallback.events, contains("failed"));
        assertThat(failedCallback.failure, sameInstance(failure));

        var cancelledCallback = new RecordingCallback();
        manager.lease("id", ROUTE, null, Timeout.DISABLED, cancelledCallback);
        advanceTime(TimeUnit.SECONDS.toNanos(30));
        delegate.leaseCallback.cancelled();
        assertThat(cancelledCallback.events, contains("cancelled"));

        assertThat(
            recordedLeases,
            contains(
                new RecordedLease(LeaseOutcome.LEASED, 1_500),
                new RecordedLease(LeaseOutcome.FAILED, 250),
                new RecordedLease(LeaseOutcome.CANCELLED, 30_000)
            )
        );
    }

    /**
     * A request whose lease callback is never completed hangs forever, so a failure to record the wait must not get in the way.
     */
    public void testLease_CompletesTheCallbackWhenRecordingFails() {
        var delegate = new CapturingConnectionManager();
        var manager = new LeaseTimingConnectionManager(delegate, (outcome, elapsedMillis) -> {
            throw new IllegalStateException("recording failed");
        }, nanoTime::get);

        var completedCallback = new RecordingCallback();
        manager.lease("completed", ROUTE, null, Timeout.DISABLED, completedCallback);
        expectThrows(IllegalStateException.class, () -> delegate.leaseCallback.completed(mock(AsyncConnectionEndpoint.class)));
        assertThat(completedCallback.events, contains("completed"));

        var failedCallback = new RecordingCallback();
        manager.lease("failed", ROUTE, null, Timeout.DISABLED, failedCallback);
        expectThrows(IllegalStateException.class, () -> delegate.leaseCallback.failed(new IllegalStateException("pool is shut down")));
        assertThat(failedCallback.events, contains("failed"));

        var cancelledCallback = new RecordingCallback();
        manager.lease("cancelled", ROUTE, null, Timeout.DISABLED, cancelledCallback);
        expectThrows(IllegalStateException.class, () -> delegate.leaseCallback.cancelled());
        assertThat(cancelledCallback.events, contains("cancelled"));
    }

    public void testDelegatesToTheConnectionManager() throws Exception {
        var delegate = new CapturingConnectionManager();
        var manager = new LeaseTimingConnectionManager(delegate, recorder, nanoTime::get);
        var endpoint = mock(AsyncConnectionEndpoint.class);
        var callback = new RecordingCallback();
        var state = new Object();
        var timeout = Timeout.ofSeconds(randomIntBetween(1, 100));

        // the client is allowed to lease without a callback, the wait is still recorded
        var leaseFuture = manager.lease("id", ROUTE, state, timeout, null);
        delegate.leaseCallback.completed(endpoint);
        manager.release(endpoint, null, TimeValue.ZERO_MILLISECONDS);
        var connectFuture = manager.connect(endpoint, null, Timeout.DISABLED, null, null, callback);
        manager.upgrade(endpoint, null, null);
        manager.upgrade(endpoint, null, null, callback);
        manager.close(CloseMode.GRACEFUL);
        manager.close();

        assertThat(leaseFuture, sameInstance(delegate.leaseFuture));
        assertThat(delegate.leaseArguments, contains("id", ROUTE, state, timeout));
        assertThat(connectFuture, sameInstance(delegate.connectFuture));
        assertThat(delegate.calls, contains("lease", "release", "connect", "upgrade", "upgradeWithCallback", "close(GRACEFUL)", "close"));
        // the callback of the upgrade is left to the delegate, which completes it once the upgrade has finished
        assertThat(callback.events, empty());
        assertThat(recordedLeases, contains(new RecordedLease(LeaseOutcome.LEASED, 0)));
    }

    /**
     * The decorator relies on the pool completing the lease callback for every outcome. This runs it against the real pool to
     * verify that in particular cancelling the future of a lease that is waiting for a connection reaches the callback, as that
     * is how a request that gives up while queuing is recorded.
     */
    public void testLease_WithTheRealPool_RecordsLeasedAndCancelledLeases() throws Exception {
        try (var pool = PoolingAsyncClientConnectionManagerBuilder.create().setMaxConnPerRoute(1).setMaxConnTotal(1).build()) {
            var manager = new LeaseTimingConnectionManager(pool, recorder, nanoTime::get);

            var leasedCallback = new RecordingCallback();
            manager.lease("leased", ROUTE, null, Timeout.DISABLED, leasedCallback);
            assertThat(leasedCallback.events, contains("completed"));
            assertThat(recordedLeases, contains(new RecordedLease(LeaseOutcome.LEASED, 0)));

            // the only connection of the route is leased, so this request waits in the pool
            var waitingCallback = new RecordingCallback();
            var waitingLease = manager.lease("waiting", ROUTE, null, Timeout.DISABLED, waitingCallback);
            assertThat(pool.getTotalStats().getPending(), equalTo(1));
            assertThat(waitingCallback.events, empty());

            advanceTime(TimeUnit.SECONDS.toNanos(5));
            assertThat(waitingLease.cancel(false), is(true));

            assertThat(waitingCallback.events, contains("cancelled"));
            assertThat(
                recordedLeases,
                contains(new RecordedLease(LeaseOutcome.LEASED, 0), new RecordedLease(LeaseOutcome.CANCELLED, 5_000))
            );

            // a request that waited and then got the connection is recorded with the time it waited
            var queuedCallback = new RecordingCallback();
            manager.lease("queued", ROUTE, null, Timeout.DISABLED, queuedCallback);
            advanceTime(TimeUnit.SECONDS.toNanos(2));
            manager.release(leasedCallback.endpoint, null, TimeValue.ZERO_MILLISECONDS);

            assertThat(queuedCallback.events, contains("completed"));
            assertThat(recordedLeases.get(2), equalTo(new RecordedLease(LeaseOutcome.LEASED, 2_000)));
            // The pool only drops a cancelled request from its queue the next time it hands out connections, which was the release
            assertThat(pool.getTotalStats().getPending(), equalTo(0));
        }
    }

    private void advanceTime(long nanos) {
        nanoTime.addAndGet(nanos);
    }

    private static class RecordingCallback implements FutureCallback<AsyncConnectionEndpoint> {
        private final List<String> events = new ArrayList<>();
        private AsyncConnectionEndpoint endpoint;
        private Exception failure;

        @Override
        public void completed(AsyncConnectionEndpoint result) {
            events.add("completed");
            endpoint = result;
        }

        @Override
        public void failed(Exception e) {
            events.add("failed");
            failure = e;
        }

        @Override
        public void cancelled() {
            events.add("cancelled");
        }
    }

    /**
     * A connection manager that never completes anything by itself. It captures the callback of the last lease so that a test
     * decides when and how the lease ends, and records which methods were called.
     */
    private static class CapturingConnectionManager implements AsyncClientConnectionManager {
        private final List<String> calls = new ArrayList<>();
        private final Future<AsyncConnectionEndpoint> leaseFuture = new BasicFuture<>(null);
        private final Future<AsyncConnectionEndpoint> connectFuture = new BasicFuture<>(null);
        private List<Object> leaseArguments;
        private FutureCallback<AsyncConnectionEndpoint> leaseCallback;

        @Override
        public Future<AsyncConnectionEndpoint> lease(
            String id,
            HttpRoute route,
            Object state,
            Timeout requestTimeout,
            FutureCallback<AsyncConnectionEndpoint> callback
        ) {
            calls.add("lease");
            // the state is null for connections that carry none
            leaseArguments = Arrays.asList(id, route, state, requestTimeout);
            leaseCallback = callback;
            return leaseFuture;
        }

        @Override
        public void release(AsyncConnectionEndpoint endpoint, Object newState, TimeValue validDuration) {
            calls.add("release");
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
            calls.add("connect");
            return connectFuture;
        }

        @Override
        public void upgrade(AsyncConnectionEndpoint endpoint, Object attachment, HttpContext context) {
            calls.add("upgrade");
        }

        @Override
        public void upgrade(
            AsyncConnectionEndpoint endpoint,
            Object attachment,
            HttpContext context,
            FutureCallback<AsyncConnectionEndpoint> callback
        ) {
            calls.add("upgradeWithCallback");
        }

        @Override
        public void close() {
            calls.add("close");
        }

        @Override
        public void close(CloseMode closeMode) {
            calls.add("close(" + closeMode + ")");
        }
    }
}
