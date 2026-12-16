/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.junit.After;
import org.junit.Before;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

/**
 * The timeout of a query: what it resolves to from the request and the two cluster settings, the cancellation it schedules, and how the
 * failure of a query that was cancelled by it is reported.
 */
public class EsqlQueryTimeoutTests extends ESTestCase {
    private ThreadPool threadPool;
    private TaskManager taskManager;
    private final AtomicLong taskIds = new AtomicLong();

    @Before
    public void setUpTimeout() {
        threadPool = new TestThreadPool(getTestName());
        // Cancelling a task and its descendants goes through the cancellation service of a transport service, which is more than these
        // tests are about, so this cancels the task itself, as that service would, and nothing else.
        taskManager = new TaskManager(Settings.EMPTY, threadPool, Set.of()) {
            @Override
            public void cancelTaskAndDescendants(CancellableTask task, String reason, boolean waitForCompletion, ActionListener<Void> l) {
                TaskCancelHelper.cancel(task, reason);
                l.onResponse(null);
            }
        };
    }

    @After
    public void tearDownTimeout() {
        terminate(threadPool);
    }

    private static ClusterSettings clusterSettings(Settings settings) {
        return new ClusterSettings(
            settings,
            Sets.union(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, Set.of(EsqlPlugin.QUERY_DEFAULT_TIMEOUT, EsqlPlugin.QUERY_MAX_TIMEOUT))
        );
    }

    private static void assumeFeatureEnabled() {
        assumeTrue("the query timeout is behind a feature flag", EsqlPlugin.QUERY_TIMEOUT_FEATURE_FLAG.isEnabled());
    }

    private EsqlQueryTimeout timeoutWith(Settings settings) {
        ClusterService service = ClusterServiceUtils.createClusterService(threadPool, clusterSettings(settings));
        // The settings are read when it is made, and watched after, so the service is not needed again.
        EsqlQueryTimeout timeout = new EsqlQueryTimeout(service, threadPool, taskManager);
        service.close();
        return timeout;
    }

    private CancellableTask newTask(EsqlQueryRequest request) {
        TaskId id = new TaskId("node", taskIds.incrementAndGet());
        return (CancellableTask) request.createTask(id, "transport", EsqlQueryAction.NAME, TaskId.EMPTY_TASK_ID, Map.of());
    }

    public void testRequestedTimeoutWinsOverTheDefault() {
        assumeFeatureEnabled();
        EsqlQueryTimeout timeout = timeoutWith(Settings.builder().put("esql.query.default_timeout", "10s").build());

        assertThat(timeout.resolve(null), is(TimeValue.timeValueSeconds(10)));
        assertThat(timeout.resolve(TimeValue.timeValueSeconds(5)), is(TimeValue.timeValueSeconds(5)));
        assertThat(timeout.resolve(TimeValue.MINUS_ONE).millis(), is(-1L));
    }

    public void testThereIsNoTimeoutByDefault() {
        assumeFeatureEnabled();
        EsqlQueryTimeout timeout = timeoutWith(Settings.EMPTY);

        assertThat(timeout.resolve(null).millis(), is(-1L));
    }

    public void testTheMaximumLimitsWhatARequestAsksFor() {
        assumeFeatureEnabled();
        EsqlQueryTimeout timeout = timeoutWith(Settings.builder().put("esql.query.max_timeout", "1m").build());

        assertThat(timeout.resolve(TimeValue.timeValueSeconds(30)), is(TimeValue.timeValueSeconds(30)));
        assertThat(timeout.resolve(TimeValue.timeValueMinutes(1)), is(TimeValue.timeValueMinutes(1)));
        IllegalArgumentException tooLarge = expectThrows(
            IllegalArgumentException.class,
            () -> timeout.resolve(TimeValue.timeValueMinutes(2))
        );
        assertThat(tooLarge.getMessage(), containsString("too large"));
        // No timeout is the longest of them all.
        IllegalArgumentException none = expectThrows(IllegalArgumentException.class, () -> timeout.resolve(TimeValue.MINUS_ONE));
        assertThat(none.getMessage(), containsString("too large"));
    }

    public void testAQueryThatAsksForNothingGetsTheMaximumWhenThereIsNoDefault() {
        assumeFeatureEnabled();
        EsqlQueryTimeout timeout = timeoutWith(Settings.builder().put("esql.query.max_timeout", "1m").build());

        assertThat(timeout.resolve(null), is(TimeValue.timeValueMinutes(1)));
    }

    /** {@code -1} is no timeout in any unit; {@code -1nanos} must not be mistaken for a timeout of no milliseconds. */
    public void testMinusOneInAnyUnitMeansNoTimeout() {
        assumeFeatureEnabled();
        TimeValue minusOneNanos = TimeValue.timeValueNanos(-1);
        EsqlQueryTimeout timeout = timeoutWith(Settings.EMPTY);

        assertThat(timeout.resolve(minusOneNanos).nanos() < 0, is(true));
        assertThat(timeout.resolve(TimeValue.MINUS_ONE).nanos() < 0, is(true));

        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        request.timeout(minusOneNanos);
        CancellableTask task = newTask(request);
        timeout.start(task, request).close();
        safeSleep(50);
        assertThat(request.deadlineNanos(), is(EsqlQueryRequest.NO_DEADLINE));
        assertFalse(task.isCancelled());
    }

    public void testAMaximumOfMinusOneInAnyUnitIsNoMaximum() {
        assumeFeatureEnabled();
        EsqlQueryTimeout timeout = timeoutWith(Settings.builder().put("esql.query.max_timeout", "-1nanos").build());

        assertThat(timeout.resolve(TimeValue.timeValueMinutes(2)), is(TimeValue.timeValueMinutes(2)));
        assertThat(timeout.resolve(null).nanos() < 0, is(true));
    }

    public void testTheDefaultMayNotExceedTheMaximum() {
        assumeFeatureEnabled();
        Settings tooLong = Settings.builder().put("esql.query.default_timeout", "2m").put("esql.query.max_timeout", "1m").build();

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> clusterSettings(tooLong).validate(tooLong, true));
        assertThat(e.getMessage(), containsString("must not exceed"));

        Settings fine = Settings.builder().put("esql.query.default_timeout", "1m").put("esql.query.max_timeout", "1m").build();
        clusterSettings(fine).validate(fine, true);
    }

    public void testStartSchedulesTheCancellationOfTheTask() throws Exception {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(10));
        CancellableTask task = newTask(request);
        long before = threadPool.relativeTimeInNanos();

        try (Releasable ignored = timeoutWith(Settings.EMPTY).start(task, request)) {
            assertThat(request.deadlineNanos(), not(is(EsqlQueryRequest.NO_DEADLINE)));
            assertTrue("the deadline is after the start", request.deadlineNanos() - before >= TimeValue.timeValueMillis(10).nanos());
            assertBusy(() -> assertTrue(task.isCancelled()));
        }
        assertThat(task.getReasonCancelled(), startsWith(EsqlQueryTimeout.REASON_PREFIX));
    }

    public void testReleasingStopsTheCancellation() {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(50));
        CancellableTask task = newTask(request);

        timeoutWith(Settings.EMPTY).start(task, request).close();
        safeSleep(250);

        assertFalse(task.isCancelled());
    }

    public void testAQueryWithoutATimeoutHasNoDeadlineAndIsNotCancelled() {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx");
        CancellableTask task = newTask(request);

        timeoutWith(Settings.EMPTY).start(task, request).close();

        assertThat(request.deadlineNanos(), is(EsqlQueryRequest.NO_DEADLINE));
        assertFalse(task.isCancelled());
    }

    public void testStartFailsForATimeoutThatIsNotAllowed() {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMinutes(5));
        CancellableTask task = newTask(request);
        EsqlQueryTimeout timeout = timeoutWith(Settings.builder().put("esql.query.max_timeout", "1m").build());

        expectThrows(IllegalArgumentException.class, () -> timeout.start(task, request));
        assertThat(request.deadlineNanos(), is(EsqlQueryRequest.NO_DEADLINE));
    }

    /** The task that runs an async query is not the one that got its request, and it goes on after that one is done. */
    public void testContinueForCancelsAnotherTaskAtTheDeadlineOfTheRequest() throws Exception {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.asyncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(10));
        CancellableTask submitTask = newTask(request);
        CancellableTask asyncTask = newTask(request);
        EsqlQueryTimeout timeout = timeoutWith(Settings.EMPTY);

        // The task that got the request is done once its id is returned, and its cancellation stops.
        timeout.start(submitTask, request).close();
        try (Releasable ignored = timeout.continueFor(asyncTask, request)) {
            assertBusy(() -> assertTrue(asyncTask.isCancelled()));
        }
        assertThat(asyncTask.getReasonCancelled(), startsWith(EsqlQueryTimeout.REASON_PREFIX));
    }

    public void testContinueForDoesNothingForARequestWithoutADeadline() {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.asyncEsqlQueryRequest("FROM idx");
        CancellableTask asyncTask = newTask(request);

        timeoutWith(Settings.EMPTY).continueFor(asyncTask, request).close();
        safeSleep(50);

        assertFalse(asyncTask.isCancelled());
    }

    /** A request that waits for a thread is not running, and would not be completed until it gets one: it fails when its time is up. */
    public void testAQueuedRequestIsFailedWhenItsTimeoutPasses() throws Exception {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(10));
        CancellableTask task = newTask(request);
        EsqlQueryTimeout.Timeout timeout = timeoutWith(Settings.EMPTY).start(task, request);
        PlainActionFuture<String> future = new PlainActionFuture<>();

        // Never marked as started, as the request that is still in the queue is not.
        ActionListener<String> listener = timeout.wrap(future);

        ExecutionException e = expectThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
        assertThat(e.getCause(), instanceOf(EsqlQueryTimeoutException.class));
        assertTrue(task.isCancelled());
        // The thread that gets to the request later fails it too, which is not reported a second time.
        listener.onFailure(new TaskCancelledException("cancelled"));
    }

    public void testATimeoutThatPassedBeforeTheListenerWasWrappedStillFailsAQueuedRequest() throws Exception {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(1));
        CancellableTask task = newTask(request);
        EsqlQueryTimeout.Timeout timeout = timeoutWith(Settings.EMPTY).start(task, request);
        assertBusy(() -> assertTrue(task.isCancelled()));
        PlainActionFuture<String> future = new PlainActionFuture<>();

        timeout.wrap(future);

        ExecutionException e = expectThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
        assertThat(e.getCause(), instanceOf(EsqlQueryTimeoutException.class));
    }

    /** A request that started is ended by the cancellation of its task, which is what reports the query it ran. */
    public void testARequestThatStartedIsLeftToItsCancellation() throws Exception {
        assumeFeatureEnabled();
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(10));
        CancellableTask task = newTask(request);
        EsqlQueryTimeout.Timeout timeout = timeoutWith(Settings.EMPTY).start(task, request);
        PlainActionFuture<String> future = new PlainActionFuture<>();
        ActionListener<String> listener = timeout.wrap(future);

        timeout.markStarted();
        assertBusy(() -> assertTrue(task.isCancelled()));
        safeSleep(100);
        assertFalse("the query has not ended", future.isDone());

        listener.onFailure(new TaskCancelledException("cancelled"));
        ExecutionException e = expectThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
        assertThat(e.getCause(), instanceOf(EsqlQueryTimeoutException.class));
    }

    public void testWrapStopsTheCancellationWhenTheListenerCompletes() throws Exception {
        assumeFeatureEnabled();
        for (boolean fails : new boolean[] { false, true }) {
            EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest("FROM idx").timeout(TimeValue.timeValueMillis(100));
            CancellableTask task = newTask(request);
            EsqlQueryTimeout.Timeout timeout = timeoutWith(Settings.EMPTY).start(task, request);
            PlainActionFuture<String> future = new PlainActionFuture<>();
            timeout.markStarted();

            ActionListener<String> listener = timeout.wrap(future);
            if (fails) {
                listener.onFailure(new IllegalStateException("failed"));
            } else {
                listener.onResponse("done");
            }
            safeSleep(300);

            assertFalse(task.isCancelled());
        }
    }

    public void testTranslateTurnsTheFailureOfAQueryCancelledByItsTimeoutIntoATimeout() {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        String reason = EsqlQueryTimeout.REASON_PREFIX + "5s]";
        TaskCancelHelper.cancel(task, reason);
        TaskCancelledException cancelled = new TaskCancelledException("task cancelled [" + reason + "]");

        Exception translated = EsqlQueryTimeout.translate(task, cancelled);

        assertThat(translated, instanceOf(EsqlQueryTimeoutException.class));
        assertThat(translated.getMessage(), containsString(reason));
        assertThat(translated.getCause(), sameInstance(cancelled));
        assertThat(((EsqlQueryTimeoutException) translated).status(), is(RestStatus.TOO_MANY_REQUESTS));
        // It can be applied again, to the same failure, wherever a query ends.
        assertThat(EsqlQueryTimeout.translate(task, translated), sameInstance(translated));
    }

    public void testTranslateFindsTheCancellationUnderAnotherFailure() {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        TaskCancelHelper.cancel(task, EsqlQueryTimeout.REASON_PREFIX + "5s]");
        Exception wrapped = new RuntimeException("while running the query", new TaskCancelledException("cancelled"));

        assertThat(EsqlQueryTimeout.translate(task, wrapped), instanceOf(EsqlQueryTimeoutException.class));
    }

    public void testTranslateLeavesACancellationForAnotherReasonAlone() {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        TaskCancelHelper.cancel(task, "by user request");
        Exception cancelled = new TaskCancelledException("task cancelled [by user request]");

        assertThat(EsqlQueryTimeout.translate(task, cancelled), sameInstance(cancelled));
    }

    public void testTranslateLeavesAFailureThatIsNotACancellationAlone() {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        TaskCancelHelper.cancel(task, EsqlQueryTimeout.REASON_PREFIX + "5s]");
        Exception failure = new IllegalStateException("not a cancellation");

        assertThat(EsqlQueryTimeout.translate(task, failure), sameInstance(failure));
    }

    public void testTranslateLeavesTheFailureOfATaskThatWasNotCancelledAlone() {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        Exception cancelled = new TaskCancelledException("cancelled elsewhere");

        assertThat(EsqlQueryTimeout.translate(task, cancelled), sameInstance(cancelled));
        Task notCancellable = new Task(1, "transport", "action", "description", TaskId.EMPTY_TASK_ID, Map.of());
        assertThat(EsqlQueryTimeout.translate(notCancellable, cancelled), sameInstance(cancelled));
    }

    public void testEndingWithReportsATimeoutAndStopsTheCancellationOnFailure() throws Exception {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        TaskCancelHelper.cancel(task, EsqlQueryTimeout.REASON_PREFIX + "5s]");
        AtomicBoolean released = new AtomicBoolean();
        PlainActionFuture<String> future = new PlainActionFuture<>();

        ActionListener<String> listener = EsqlQueryTimeout.endingWith(task, () -> released.set(true), future);
        listener.onFailure(new TaskCancelledException("cancelled"));

        ExecutionException e = expectThrows(ExecutionException.class, future::get);
        assertThat(e.getCause(), instanceOf(EsqlQueryTimeoutException.class));
        assertTrue(released.get());
    }

    public void testEndingWithStopsTheCancellationOnResponse() throws Exception {
        CancellableTask task = newTask(EsqlQueryRequest.syncEsqlQueryRequest("FROM idx"));
        AtomicBoolean released = new AtomicBoolean();
        PlainActionFuture<String> future = new PlainActionFuture<>();

        EsqlQueryTimeout.endingWith(task, () -> released.set(true), future).onResponse("done");

        assertThat(future.get(), is("done"));
        assertTrue(released.get());
    }
}
