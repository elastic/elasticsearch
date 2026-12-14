/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.operator.DriverTaskRunner;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.async.GetAsyncResultRequest;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryTimeoutException;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.asyncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The timeout of a query, on the three endpoints that run one. The queries block on the first document they read, until the test
 * releases them, so they run for as long as the test needs them to, and past their timeout.
 */
public class EsqlQueryTimeoutIT extends AbstractPausableIntegTestCase {
    private static final TimeValue TIMEOUT = TimeValue.timeValueMillis(500);
    private static final String QUERY = "from test | stats sum(pause_me)";

    @Before
    public void requireTheFeature() {
        assumeTrue("the query timeout is behind a feature flag", EsqlPlugin.QUERY_TIMEOUT_FEATURE_FLAG.isEnabled());
        assumeTrue("requires query pragmas", canUseQueryPragmas());
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        ArrayList<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        // The results of an async query are stored in an index, which needs the plugins of the x-pack.
        plugins.add(EsqlAsyncActionIT.LocalStateEsqlAsync.class);
        plugins.add(InternalExchangePlugin.class);
        return Collections.unmodifiableList(plugins);
    }

    public void testSyncQueryTimesOut() throws Exception {
        scriptPermits.drainPermits();
        try (Releasable ignored = releasePausedScriptsOnceTimedOut()) {
            Exception e = expectThrows(
                Exception.class,
                () -> client().execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT))
                    .actionGet(60, TimeUnit.SECONDS)
            );
            assertTimedOut(e);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    /**
     * The task that got the request is done when the id is returned, and the query goes on without it. The timeout is not the
     * {@code keep_alive}, so a request for the results that extends the {@code keep_alive} does not extend it.
     */
    public void testAsyncQueryTimesOutAfterItsIdIsReturned() throws Exception {
        scriptPermits.drainPermits();
        try {
            String id;
            try (
                EsqlQueryResponse initial = client().execute(
                    EsqlQueryAction.INSTANCE,
                    asyncEsqlQueryRequest(QUERY).pragmas(pragmas())
                        .timeout(TIMEOUT)
                        .waitForCompletionTimeout(TimeValue.timeValueMillis(10))
                        .keepAlive(TimeValue.timeValueMinutes(10))
                ).actionGet(60, TimeUnit.SECONDS)
            ) {
                assertThat(initial.isRunning(), is(true));
                id = initial.asyncExecutionId().get();
            }
            String asyncId = id;
            try (Releasable ignored = releasePausedScriptsOnceTimedOut()) {
                assertBusy(() -> assertStoredFailureIsATimeout(asyncId));
            }
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    /** A query that has not returned its id when it times out fails to return one. */
    public void testAsyncQueryTimesOutBeforeItsIdIsReturned() throws Exception {
        scriptPermits.drainPermits();
        try (Releasable ignored = releasePausedScriptsOnceTimedOut()) {
            Exception e = expectThrows(
                Exception.class,
                () -> client().execute(
                    EsqlQueryAction.INSTANCE,
                    asyncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT).waitForCompletionTimeout(TimeValue.timeValueMinutes(1))
                ).actionGet(60, TimeUnit.SECONDS)
            );
            assertTimedOut(e);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    public void testStreamQueryTimesOut() throws Exception {
        assumeTrue("streaming is available on snapshot builds only", RestEsqlStreamQueryAction.ENABLED);
        scriptPermits.drainPermits();
        try (Releasable ignored = releasePausedScriptsOnceTimedOut()) {
            List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
                client(),
                client(),
                internalCluster().getInstance(EscfBulkService.class),
                internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
                syncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT),
                StreamOptions.NONE
            );
            assertStreamEndsWithATimeout(lines);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    /**
     * A request that waits for a thread of the search pool counts that time against its timeout, and is failed when the time is up, not
     * when the pool has a thread for it. These keep the pool busy for as long as the request is expected to take to fail, and check that
     * it fails before the pool is free, and that it does not run when it is.
     */
    public void testQueuedSyncQueryTimesOutWhileStillQueued() throws Exception {
        String node = internalCluster().getRandomNodeName();
        scriptPermits.drainPermits();
        try (Releasable ignored = saturateSearchPool(node)) {
            Exception e = expectThrows(
                Exception.class,
                () -> client(node).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT))
                    .actionGet(30, TimeUnit.SECONDS)
            );
            // The request ran on the node of the client, so the failure was not sent over the wire and is the timeout itself.
            assertThat(ExceptionsHelper.unwrap(e, EsqlQueryTimeoutException.class), notNullValue());
            assertTimedOut(e);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    public void testQueuedAsyncQueryTimesOutWhileStillQueued() throws Exception {
        String node = internalCluster().getRandomNodeName();
        scriptPermits.drainPermits();
        try (Releasable ignored = saturateSearchPool(node)) {
            Exception e = expectThrows(
                Exception.class,
                () -> client(node).execute(
                    EsqlQueryAction.INSTANCE,
                    asyncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT).waitForCompletionTimeout(TimeValue.timeValueMinutes(1))
                ).actionGet(30, TimeUnit.SECONDS)
            );
            assertThat(ExceptionsHelper.unwrap(e, EsqlQueryTimeoutException.class), notNullValue());
            assertTimedOut(e);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    public void testQueuedStreamQueryTimesOutWhileStillQueued() throws Exception {
        assumeTrue("streaming is available on snapshot builds only", RestEsqlStreamQueryAction.ENABLED);
        String node = internalCluster().getRandomNodeName();
        scriptPermits.drainPermits();
        try (Releasable ignored = saturateSearchPool(node)) {
            List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
                client(node),
                client(node),
                internalCluster().getInstance(EscfBulkService.class, node),
                internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST),
                syncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TIMEOUT),
                StreamOptions.NONE
            );
            assertStreamEndsWithATimeout(lines);
        } finally {
            scriptPermits.release(numberOfDocs());
        }
        assertNoQueryTasks();
    }

    public void testTheDefaultTimeoutAppliesToARequestThatAsksForNone() throws Exception {
        updateClusterSettings(Settings.builder().put(EsqlPlugin.QUERY_DEFAULT_TIMEOUT.getKey(), TIMEOUT.getStringRep()));
        scriptPermits.drainPermits();
        try (Releasable ignored = releasePausedScriptsOnceTimedOut()) {
            Exception e = expectThrows(
                Exception.class,
                () -> client().execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(QUERY).pragmas(pragmas()))
                    .actionGet(60, TimeUnit.SECONDS)
            );
            assertTimedOut(e);
        } finally {
            scriptPermits.release(numberOfDocs());
            updateClusterSettings(Settings.builder().putNull(EsqlPlugin.QUERY_DEFAULT_TIMEOUT.getKey()));
        }
        assertNoQueryTasks();
    }

    public void testARequestAboveTheMaximumIsRejected() {
        updateClusterSettings(Settings.builder().put(EsqlPlugin.QUERY_MAX_TIMEOUT.getKey(), "1m"));
        try {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> client().execute(
                    EsqlQueryAction.INSTANCE,
                    syncEsqlQueryRequest(QUERY).pragmas(pragmas()).timeout(TimeValue.timeValueMinutes(5))
                ).actionGet(60, TimeUnit.SECONDS)
            );
            assertThat(e.getMessage(), containsString("too large"));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EsqlPlugin.QUERY_MAX_TIMEOUT.getKey()));
        }
    }

    /**
     * Releases the paused {@code pause_me} scripts once a query task has been cancelled, which in these tests only its timeout does.
     * The script does not see the cancellation, and a query ends only when its drivers return, so a query that timed out can only
     * report it once the script is released. Releasing it sooner would let the query finish before its timeout. This runs on its own
     * thread because the test thread is blocked waiting for the query.
     *
     * @return closed by the test when it has seen the outcome; waits for the release and fails the test if it could not happen
     */
    private Releasable releasePausedScriptsOnceTimedOut() {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread releaser = new Thread(() -> {
            try {
                assertBusy(() -> {
                    List<TaskInfo> tasks = client().admin()
                        .cluster()
                        .prepareListTasks()
                        .setActions(EsqlQueryAction.NAME + "*", EsqlStreamQueryAction.NAME + "*")
                        .get()
                        .getTasks();
                    assertThat(tasks.stream().anyMatch(TaskInfo::cancelled), is(true));
                }, 30, TimeUnit.SECONDS);
            } catch (Throwable t) {
                failure.set(t);
            } finally {
                scriptPermits.release(numberOfDocs());
            }
        }, "release-paused-scripts");
        releaser.start();
        return () -> {
            try {
                releaser.join(TimeUnit.SECONDS.toMillis(40));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for the paused scripts to be released", e);
            }
            Throwable t = failure.get();
            if (t != null) {
                throw new AssertionError("no query task was cancelled by its timeout", t);
            }
        };
    }

    /**
     * Keeps every thread of the search pool of {@code node} busy, so that what is submitted to it waits in its queue.
     *
     * @return what frees the threads, which the test closes when it has seen what it needs to
     */
    private Releasable saturateSearchPool(String node) {
        ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, node);
        int threads = threadPool.info(ThreadPool.Names.SEARCH).getMax();
        CountDownLatch running = new CountDownLatch(threads);
        CountDownLatch release = new CountDownLatch(1);
        for (int i = 0; i < threads; i++) {
            threadPool.executor(ThreadPool.Names.SEARCH).execute(() -> {
                running.countDown();
                safeAwait(release, TimeValue.timeValueSeconds(60));
            });
        }
        safeAwait(running);
        return release::countDown;
    }

    /** The last line of a stream that timed out says so: the status of the timeout, and an error that gives the reason. */
    private static void assertStreamEndsWithATimeout(List<String> lines) {
        Map<String, Object> footer = XContentHelper.convertToMap(JsonXContent.jsonXContent, lines.getLast(), false);
        assertThat(footer.get("status"), is(RestStatus.TOO_MANY_REQUESTS.getStatus()));
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) footer.get("error");
        assertThat(error, notNullValue());
        assertThat((String) error.get("reason"), containsString("timed out"));
    }

    private QueryPragmas pragmas() {
        return new QueryPragmas(Settings.builder().put("data_partitioning", "shard").put("page_size", pageSize()).build());
    }

    /** A timeout fails the query with the status of the other timeouts of Elasticsearch, and says what it is. */
    private static void assertTimedOut(Exception e) {
        assertThat(ExceptionsHelper.status(e), is(RestStatus.TOO_MANY_REQUESTS));
        assertThat(e.getMessage(), containsString("timed out"));
    }

    /**
     * The results of the async query are its failure, once it has timed out. Until it has, they are those of a query that is running,
     * which is not a failure of the test but of the time it takes, so this fails for the caller to try again.
     * The request extends the {@code keep_alive}, which must not move the timeout.
     */
    private void assertStoredFailureIsATimeout(String id) {
        EsqlQueryResponse response;
        try {
            response = client().execute(
                EsqlAsyncGetResultAction.INSTANCE,
                new GetAsyncResultRequest(id).setKeepAlive(TimeValue.timeValueMinutes(30))
            ).actionGet(60, TimeUnit.SECONDS);
        } catch (Exception e) {
            assertTimedOut(e);
            return;
        }
        response.close();
        fail("the query has not timed out yet");
    }

    private void assertNoQueryTasks() throws Exception {
        assertBusy(
            () -> assertThat(
                client().admin()
                    .cluster()
                    .prepareListTasks()
                    .setActions(EsqlQueryAction.NAME, DriverTaskRunner.ACTION_NAME)
                    .setDetailed(true)
                    .get()
                    .getTasks(),
                emptyIterable()
            )
        );
    }
}
