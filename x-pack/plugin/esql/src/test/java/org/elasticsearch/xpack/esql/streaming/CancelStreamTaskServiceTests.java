/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * Cancelling the stream task of a stream, against the real {@link TaskManager} and tasks that stand for running stream tasks, without
 * the stream index. The {@code cancel_task} privilege lookup is a request to the security plugin, which is not loaded in unit tests: a
 * stub client answers it. The rest is the real {@link SecurityContext}.
 */
public class CancelStreamTaskServiceTests extends ESTestCase {

    private static final String NODE_ID = "node-of-the-test";

    private ThreadPool threadPool;
    private MockTransportService transportService;
    private TaskManager taskManager;
    private CancelStreamTaskService service;
    /** What the privilege lookup answers. */
    private volatile boolean cancelTaskPrivilege = false;
    /** How many times the privilege was looked up. */
    private final AtomicInteger privilegeLookups = new AtomicInteger();

    @Before
    public void setUpService() {
        threadPool = new TestThreadPool(getTestName());
        // Cancelling a task and waiting for it goes through the cancellation service, which a node sets up and a bare TaskManager has not.
        transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        taskManager = transportService.getTaskManager();
        taskManager.setTaskCancellationService(new TaskCancellationService(transportService));
        transportService.start();
        transportService.acceptIncomingRequests();
        StreamSearchSecurity security = new StreamSearchSecurity(
            new SecurityContext(Settings.EMPTY, threadPool.getThreadContext()),
            new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked") // the response type of HasPrivilegesAction is HasPrivilegesResponse
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertThat(action, equalTo(HasPrivilegesAction.INSTANCE));
                    privilegeLookups.incrementAndGet();
                    listener.onResponse((Response) new HasPrivilegesResponse("user", cancelTaskPrivilege, Map.of(), List.of(), Map.of()));
                }
            }
        );
        service = new CancelStreamTaskService(security, taskManager, noStoredStreamClient());
    }

    @After
    public void tearDownService() {
        transportService.close();
        terminate(threadPool);
    }

    // Which stream task is cancelled

    public void testNoStreamTaskRunning() throws IOException {
        StreamId unknown = StreamId.newStreamId(new TaskId(NODE_ID, randomNonNegativeLong()));
        assertThat(cancel(unknown), is(false));
        assertThat(runAs(realmAuthentication("user"), () -> cancel(unknown)), is(false));
        assertThat(privilegeLookups.get(), equalTo(0));
    }

    public void testTheOwnerCancelsTheStreamTaskAndItHasEnded() throws Exception {
        Authentication owner = realmAuthentication("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(owner), true);
        assertThat(runAs(owner, () -> cancel(task.streamId())), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(taskManager.getTask(task.getId()), nullValue());
    }

    public void testTheTaskIsFoundByTheWholeStreamId() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        StreamId ofAnotherStream = StreamId.newStreamId(task.streamId().taskId());
        assertThat(cancel(ofAnotherStream), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testTaskOfAnotherActionIsNotCancelled() {
        CancellableTask other = registerTask("indices:data/read/search", true);
        assertThat(cancel(StreamId.newStreamId(new TaskId(NODE_ID, other.getId()))), is(false));
        assertThat(other.isCancelled(), is(false));
    }

    public void testTaskNumberOnAnotherNodeMeansNothingHere() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        StreamId ofAnotherNode = new StreamId(new TaskId("another-node", task.getId()), UUIDs.randomBase64UUID(random()));
        assertThat(cancel(ofAnotherNode), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    // Who may cancel

    public void testAnotherUserGetsNotFound() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(realmAuthentication("owner")), true);
        runAs(realmAuthentication("other"), () -> {
            assertNotFound(task.streamId());
            return null;
        });
        assertThat(task.isCancelled(), is(false));
    }

    public void testACallerThatIsNotAuthenticatedGetsNotFound() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(realmAuthentication("owner")), true);
        assertNotFound(task.streamId());
        assertThat(task.isCancelled(), is(false));
    }

    public void testCancelTaskPrivilegeCancelsTheStreamTaskOfAnotherUser() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(realmAuthentication("owner")), true);
        cancelTaskPrivilege = true;
        assertThat(runAs(realmAuthentication("admin"), () -> cancel(task.streamId())), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testStreamTaskStartedWithSecurityOffIsCancelledByAnyone() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        assertThat(cancel(task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testTaskWithoutOwnerYetIsNotFoundWithoutThePrivilege() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(null, true);
        assertNotFound(task.streamId());
        assertThat(task.isCancelled(), is(false));
        cancelTaskPrivilege = true;
        assertThat(runAs(realmAuthentication("admin"), () -> cancel(task.streamId())), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    // Waiting for the task

    /** A stream task that has been cancelled and has not stopped yet: the cancel completes only when its task ends. */
    public void testWaitsForTheTaskToEnd() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(task.streamId(), result);
        assertBusy(() -> assertThat(task.isCancelled(), is(true)));
        assertThat(result.isDone(), is(false));
        taskManager.unregister(task);
        assertThat(result.actionGet(), is(true));
    }

    public void testWaitsForATaskThatIsAlreadyCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        taskManager.cancel(task, "cancelled by something else", () -> {});
        assertThat(task.isCancelled(), is(true));
        assertCancelWaitsForTheTaskToEnd(task);
    }

    // Test support

    /**
     * A client for the stream index that stores nothing: a get finds no document, so there is nothing to mark. What the cancel does to a
     * stored stream is tested in {@code CancelStreamTaskServiceIT}.
     */
    private Client noStoredStreamClient() {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked") // the response type of a get is GetResponse
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, equalTo(TransportGetAction.TYPE));
                GetRequest get = (GetRequest) request;
                GetResult notFound = new GetResult(
                    get.index(),
                    get.id(),
                    UNASSIGNED_SEQ_NO,
                    UNASSIGNED_PRIMARY_TERM,
                    -1,
                    false,
                    null,
                    null,
                    null
                );
                listener.onResponse((Response) new GetResponse(notFound));
            }
        };
    }

    private boolean cancel(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(streamId, result);
        return result.actionGet();
    }

    /** The caller gets a not found for the stream, whose message is its id. */
    private void assertNotFound(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(streamId, result);
        expectThrows(ResourceNotFoundException.class, equalTo(streamId.encoded()), result::actionGet);
    }

    /** Cancels the stream task that has been cancelled and has not stopped yet: the result is done only when the task ends. */
    private void assertCancelWaitsForTheTaskToEnd(EsqlStreamQueryRequestTask task) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(task.streamId(), result);
        assertThat(result.isDone(), is(false));
        taskManager.unregister(task);
        assertThat(result.actionGet(), is(true));
    }

    /**
     * Registers a stream task as the POST creates it, with the security headers of its sender, or {@code null} before its action has
     * started. If {@code finishWhenCancelled} is false it stands for a task that was cancelled and has not stopped yet.
     */
    private EsqlStreamQueryRequestTask registerStreamTask(@Nullable Map<String, String> originHeaders, boolean finishWhenCancelled) {
        EsqlStreamQueryRequestTask task = (EsqlStreamQueryRequestTask) registerTask(EsqlStreamQueryAction.NAME, finishWhenCancelled);
        if (originHeaders != null) {
            task.setOriginHeaders(originHeaders);
        }
        return task;
    }

    private CancellableTask registerTask(String action, boolean finishWhenCancelled) {
        CancellableTask task = (CancellableTask) taskManager.register("transport", action, new TaskAwareRequest() {
            @Override
            public void setParentTask(TaskId taskId) {}

            @Override
            public void setRequestId(long requestId) {}

            @Override
            public TaskId getParentTask() {
                return TaskId.EMPTY_TASK_ID;
            }

            @Override
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                if (EsqlStreamQueryAction.NAME.equals(action)) {
                    StreamId streamId = StreamId.newStreamId(new TaskId(NODE_ID, id));
                    return new EsqlStreamQueryRequestTask(
                        "a stream task of a test",
                        id,
                        type,
                        action,
                        parentTaskId,
                        headers,
                        new EsqlQueryStatus(new AsyncExecutionId(UUIDs.randomBase64UUID(random()), streamId.taskId()), null),
                        streamId
                    );
                }
                return new CancellableTask(id, type, action, "a task of a test", parentTaskId, headers);
            }
        });
        if (finishWhenCancelled) {
            task.addListener(() -> threadPool.generic().execute(() -> taskManager.unregister(task)));
        }
        return task;
    }

    private static Authentication realmAuthentication(String user) {
        return Authentication.newRealmAuthentication(new User(user, "role"), new Authentication.RealmRef("realm", "file", "node"));
    }

    /** The security headers a stream stores when it is created by this authentication. */
    private static Map<String, String> headers(Authentication authentication) throws IOException {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        authentication.writeToContext(context);
        return context.getHeaders();
    }

    /** Runs the body as a request that is authenticated as this. Outside of it the request is not authenticated. */
    private <T> T runAs(Authentication authentication, Supplier<T> body) throws IOException {
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            authentication.writeToContext(threadContext);
            return body.get();
        }
    }
}
