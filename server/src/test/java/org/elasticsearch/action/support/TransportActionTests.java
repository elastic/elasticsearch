/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class TransportActionTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void init() throws Exception {
        threadPool = new TestThreadPool("TransportActionTests");
    }

    @After
    public void shutdown() throws Exception {
        terminate(threadPool);
    }

    public void testDirectExecuteRunsOnCallingThread() throws ExecutionException, InterruptedException {

        String actionName = randomAlphaOfLength(randomInt(30));
        var testExecutor = new Executor() {
            @Override
            public void execute(Runnable command) {
                fail("executeDirect should not run a TransportAction on a different executor");
            }
        };

        var transportAction = getTestTransportAction(actionName, testExecutor);

        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        transportAction.executeDirect(null, new TestRequest(), future);

        var response = future.get();
        assertThat(response, notNullValue());
        assertThat(response.executingThreadName, equalTo(Thread.currentThread().getName()));
        assertThat(response.executingThreadId, equalTo(Thread.currentThread().getId()));
    }

    public void testExecuteRunsOnExecutor() throws ExecutionException, InterruptedException {

        String actionName = randomAlphaOfLength(randomInt(30));

        boolean[] executedOnExecutor = new boolean[1];
        var testExecutor = new Executor() {
            @Override
            public void execute(Runnable command) {
                command.run();
                executedOnExecutor[0] = true;
            }
        };

        var transportAction = getTestTransportAction(actionName, testExecutor);

        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        ActionTestUtils.execute(transportAction, null, new TestRequest(), future);

        var response = future.get();
        assertThat(response, notNullValue());
        assertTrue(executedOnExecutor[0]);
    }

    public void testExecuteWithGenericExecutorRunsOnDifferentThread() throws ExecutionException, InterruptedException {

        String actionName = randomAlphaOfLength(randomInt(30));
        var transportAction = getTestTransportAction(actionName, threadPool.executor(ThreadPool.Names.GENERIC));

        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        ActionTestUtils.execute(transportAction, null, new TestRequest(), future);

        var response = future.get();
        assertThat(response, notNullValue());
        assertThat(response.executingThreadName, not(equalTo(Thread.currentThread().getName())));
        assertThat(response.executingThreadName, containsString("[generic]"));
        assertThat(response.executingThreadId, not(equalTo(Thread.currentThread().getId())));
    }

    public void testExecuteWithDirectExecutorRunsOnCallingThread() throws ExecutionException, InterruptedException {

        String actionName = randomAlphaOfLength(randomInt(30));
        var transportAction = getTestTransportAction(actionName, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        ActionTestUtils.execute(transportAction, null, new TestRequest(), future);

        var response = future.get();
        assertThat(response, notNullValue());
        assertThat(response, notNullValue());
        assertThat(response.executingThreadName, equalTo(Thread.currentThread().getName()));
        assertThat(response.executingThreadId, equalTo(Thread.currentThread().getId()));
    }

    /**
     * Transport inbound path: already on the action executor, then {@code executeDirect}. If an action filter
     * resumes the chain on another pool (as {@code SecurityActionFilter} can on {@code generic}), {@code doExecute}
     * must still run on the action executor — see #166896.
     */
    public void testExecuteDirectReForksOntoActionExecutorAfterAsyncFilter() throws Exception {
        String actionName = randomAlphaOfLength(randomInt(30));
        var actionExecutor = threadPool.executor(ThreadPool.Names.MANAGEMENT);

        ActionFilter asyncFilter = new ActionFilter() {
            @Override
            public int order() {
                return 0;
            }

            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                Task task,
                String action,
                Request request,
                ActionListener<Response> listener,
                ActionFilterChain<Request, Response> chain
            ) {
                threadPool.generic().execute(() -> chain.proceed(task, action, request, listener));
            }
        };

        AtomicInteger actionExecutorSubmissions = new AtomicInteger();
        Executor countingActionExecutor = command -> {
            actionExecutorSubmissions.incrementAndGet();
            actionExecutor.execute(command);
        };

        var transportAction = getTestTransportAction(actionName, countingActionExecutor, new ActionFilters(Set.of(asyncFilter)));
        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        // Simulate HandledTransportAction: transport has already dispatched onto the action executor.
        actionExecutor.execute(() -> transportAction.executeDirect(null, new TestRequest(), future));

        var response = future.get();
        assertThat(response, notNullValue());
        assertThat(response.executingThreadName, containsString("[management]"));
        assertThat(
            "async filter resume on generic should cause a re-fork onto the action executor",
            actionExecutorSubmissions.get(),
            equalTo(1)
        );
    }

    public void testExecuteDirectDoesNotReForkWhenFilterStaysOnSamePool() throws Exception {
        String actionName = randomAlphaOfLength(randomInt(30));
        var actionExecutor = threadPool.executor(ThreadPool.Names.MANAGEMENT);

        // Sync proceed, or async resume on another thread of the same pool — neither should re-fork.
        ActionFilter filter = new ActionFilter() {
            @Override
            public int order() {
                return 0;
            }

            @Override
            public <Request extends ActionRequest, Response extends ActionResponse> void apply(
                Task task,
                String action,
                Request request,
                ActionListener<Response> listener,
                ActionFilterChain<Request, Response> chain
            ) {
                if (randomBoolean()) {
                    chain.proceed(task, action, request, listener);
                } else {
                    // Submit onto the real pool (not the counting wrapper) so this is not counted as a re-fork.
                    actionExecutor.execute(() -> chain.proceed(task, action, request, listener));
                }
            }
        };

        AtomicInteger actionExecutorSubmissions = new AtomicInteger();
        Executor countingActionExecutor = command -> {
            actionExecutorSubmissions.incrementAndGet();
            actionExecutor.execute(command);
        };

        var transportAction = getTestTransportAction(actionName, countingActionExecutor, new ActionFilters(Set.of(filter)));
        PlainActionFuture<TestResponse> future = new PlainActionFuture<>();

        actionExecutor.execute(() -> transportAction.executeDirect(null, new TestRequest(), future));

        var response = future.get();
        assertThat(response, notNullValue());
        assertThat(response.executingThreadName, containsString("[management]"));
        assertThat("staying on the action executor pool must not pay an extra executor hop", actionExecutorSubmissions.get(), equalTo(0));
    }

    private TransportAction<TestRequest, TestResponse> getTestTransportAction(String actionName, Executor executor) {
        return getTestTransportAction(actionName, executor, ActionFilters.EMPTY);
    }

    private TransportAction<TestRequest, TestResponse> getTestTransportAction(
        String actionName,
        Executor executor,
        ActionFilters actionFilters
    ) {
        return new TransportAction<>(
            actionName,
            actionFilters,
            new TaskManager(Settings.EMPTY, threadPool, Collections.emptySet()),
            executor
        ) {
            @Override
            protected void doExecute(Task task, TestRequest request, ActionListener<TestResponse> listener) {
                listener.onResponse(new TestResponse(Thread.currentThread().getName(), Thread.currentThread().getId()));
            }
        };
    }

    private static class TestRequest extends UntypedActionRequest {
        @Override
        public ActionRequestValidationException validate() {
            return null;
        }
    }

    private static class TestResponse extends ActionResponse {

        private final String executingThreadName;
        private final long executingThreadId;

        TestResponse(String executingThreadName, long executingThreadId) {
            this.executingThreadName = executingThreadName;
            this.executingThreadId = executingThreadId;
        }

        @Override
        public void writeTo(StreamOutput out) {}
    }
}
