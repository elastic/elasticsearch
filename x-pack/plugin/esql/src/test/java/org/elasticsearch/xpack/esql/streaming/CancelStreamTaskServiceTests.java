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
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.AbstractProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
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
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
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
    private StreamSearchSecurity security;
    private CancelStreamTaskService service;
    /** What the privilege lookup answers. */
    private volatile boolean cancelTaskPrivilege = false;

    /**
     * The resolver of a node of several projects, not a stand-in: its {@code executeOnProject} refuses to run when the context carries a
     * project already, so a call that enters the project scope again from the request of a caller fails here as it does on a node.
     */
    private static ProjectResolver projectOfTheRequestHeader(ThreadContext threadContext) {
        return new AbstractProjectResolver(() -> threadContext) {
            @Override
            protected ProjectId getFallbackProjectId() {
                return Metadata.DEFAULT_PROJECT_ID;
            }

            @Override
            protected boolean allowAccessToAllProjects(ThreadContext context) {
                return false;
            }
        };
    }

    /** The project each read of the stream index was made in, as the request carries it. */
    private final List<String> readInProjects = new CopyOnWriteArrayList<>();
    /** The metadata the stream index holds for every stream id, or null for none. */
    private volatile StreamMetadata storedStream = null;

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
        security = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadPool.getThreadContext()), new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked") // the response type of HasPrivilegesAction is HasPrivilegesResponse
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, equalTo(HasPrivilegesAction.INSTANCE));
                listener.onResponse((Response) new HasPrivilegesResponse("user", cancelTaskPrivilege, Map.of(), List.of(), Map.of()));
            }
        });
        service = new CancelStreamTaskService(
            security,
            taskManager,
            storeClient(TestProjectResolvers.DEFAULT_PROJECT_ONLY),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY
        );
    }

    @After
    public void tearDownService() {
        transportService.close();
        terminate(threadPool);
    }

    // Which stream task is cancelled

    public void testNoStreamTaskRunningAndTheCallerHasTheCancelTaskPrivilege() throws Exception {
        // nothing is stored either: the privilege covers every stream
        assertThat(cancelAsAdmin(unknownStreamId()), is(false));
    }

    public void testNoStreamTaskRunningAndTheCallerOwnsTheStoredStream() throws Exception {
        Authentication owner = realmAuthentication("owner");
        storedStream = storedStreamOf(owner);
        assertThat(runAs(owner, () -> cancel(StreamId.decode(storedStream.streamId()))), is(false));
    }

    /** The answer {@code false} says that a stream exists, so another caller gets the not found of an unknown stream. */
    public void testNoStreamTaskRunningAndTheCallerIsNotTheOwnerOfTheStoredStream() throws Exception {
        storedStream = storedStreamOf(realmAuthentication("owner"));
        StreamId id = StreamId.decode(storedStream.streamId());
        assertNotFoundAs(realmAuthentication("other"), id);
        assertNotFound(id);
    }

    public void testNoStreamTaskRunningAndNothingStoredIsNotFoundWithoutThePrivilege() throws Exception {
        assertNotFoundAs(realmAuthentication("user"), unknownStreamId());
    }

    public void testTheOwnerCancelsTheStreamTaskAndItHasEnded() throws Exception {
        Authentication owner = realmAuthentication("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(owner), true);
        assertThat(runAs(owner, () -> cancel(task.streamId())), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(taskManager.getTask(task.getId()), nullValue());
    }

    public void testTheTaskIsFoundByTheWholeStreamId() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        StreamId ofAnotherStream = StreamId.newStreamId(task.streamId().taskId());
        assertThat(cancelAsAdmin(ofAnotherStream), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testTaskOfAnotherActionIsNotCancelled() throws Exception {
        CancellableTask other = registerTask("indices:data/read/search", true);
        assertThat(cancelAsAdmin(StreamId.newStreamId(new TaskId(NODE_ID, other.getId()))), is(false));
        assertThat(other.isCancelled(), is(false));
    }

    public void testTaskNumberOnAnotherNodeMeansNothingHere() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        StreamId ofAnotherNode = new StreamId(new TaskId("another-node", task.getId()), UUIDs.randomBase64UUID(random()));
        assertThat(cancelAsAdmin(ofAnotherNode), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    // Who may cancel

    public void testAnotherUserGetsNotFound() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTaskOf("owner");
        assertNotFoundAs(realmAuthentication("other"), task.streamId());
        assertThat(task.isCancelled(), is(false));
    }

    public void testACallerThatIsNotAuthenticatedGetsNotFound() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTaskOf("owner");
        assertNotFound(task.streamId());
        assertThat(task.isCancelled(), is(false));
    }

    public void testCancelTaskPrivilegeCancelsTheStreamTaskOfAnotherUser() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTaskOf("owner");
        assertThat(cancelAsAdmin(task.streamId()), is(true));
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
        assertThat(cancelAsAdmin(task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    // Projects

    /** The task manager serves every project of the node: a privilege in one project does not reach the stream task of another. */
    public void testStreamTaskOfAnotherProjectIsNotCancelledByACallerWithThePrivilege() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-a", Map.of());
        cancelTaskPrivilege = true;
        assertThat(cancelInProject("project-b", realmAuthentication("admin"), task.streamId()), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testStreamTaskOfAnotherProjectIsNotFoundForItsOwner() throws Exception {
        Authentication owner = realmAuthentication("owner");
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-a", headers(owner));
        // not stored in project-b, where this caller asks
        expectThrows(
            ResourceNotFoundException.class,
            equalTo(task.streamId().encoded()),
            () -> cancelInProject("project-b", owner, task.streamId())
        );
        assertThat(task.isCancelled(), is(false));
    }

    /** The stored stream is looked up in the project of the caller, the same one the stream task is checked against. */
    public void testStoredStreamIsReadInTheProjectOfTheCaller() throws Exception {
        Authentication owner = realmAuthentication("owner");
        storedStream = storedStreamOf(owner);
        assertThat(cancelInProject("project-b", owner, StreamId.decode(storedStream.streamId())), is(false));
        assertThat(readInProjects, equalTo(List.of("project-b")));
    }

    /** The tasks API treats a task that has no project header as one of the default project. */
    public void testStreamTaskWithoutProjectBelongsToTheDefaultProject() throws Exception {
        cancelTaskPrivilege = true;
        Authentication admin = realmAuthentication("admin");

        EsqlStreamQueryRequestTask other = registerStreamTaskInProject(null, Map.of());
        assertThat(cancelInProject("project-b", admin, other.streamId()), is(false));
        assertThat(other.isCancelled(), is(false));

        // the default project is the one of a request that has no project header, and the one a header can name
        EsqlStreamQueryRequestTask withoutHeader = registerStreamTaskInProject(null, Map.of());
        assertThat(cancelInProject(null, admin, withoutHeader.streamId()), is(true));
        assertThat(withoutHeader.isCancelled(), is(true));
        EsqlStreamQueryRequestTask named = registerStreamTaskInProject(null, Map.of());
        assertThat(cancelInProject(ProjectId.DEFAULT.id(), admin, named.streamId()), is(true));
        assertThat(named.isCancelled(), is(true));
    }

    public void testStreamTaskOfTheSameProjectIsCancelled() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-a", Map.of());
        cancelTaskPrivilege = true;
        assertThat(cancelInProject("project-a", realmAuthentication("admin"), task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    // Waiting for the task

    /** A stream task that has been cancelled and has not stopped yet: the cancel completes only when its task ends. */
    public void testWaitsForTheTaskToEnd() throws Exception {
        assertCancelWaitsForTheTaskToEnd(registerStreamTask(Map.of(), false));
    }

    public void testWaitsForATaskThatIsAlreadyCancelled() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        taskManager.cancel(task, "cancelled by something else", () -> {});
        assertCancelWaitsForTheTaskToEnd(task);
    }

    // Test support

    /**
     * A client for the stream index that holds {@link #storedStream}, or nothing: a get finds that document, and a stream task that is
     * running has none, so nothing is marked. What the cancel does to a stored stream is tested in {@code CancelStreamTaskServiceIT}.
     */
    private Client storeClient(ProjectResolver resolver) {
        return new NoOpClient(threadPool, resolver) {
            @Override
            @SuppressWarnings("unchecked") // the response type of a get is GetResponse
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, equalTo(TransportGetAction.TYPE));
                readInProjects.add(String.valueOf(threadPool.getThreadContext().getHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER)));
                GetRequest get = (GetRequest) request;
                StreamMetadata stored = storedStream;
                final GetResult result;
                try {
                    result = stored == null
                        ? new GetResult(get.index(), get.id(), UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM, -1, false, null, null, null)
                        : new GetResult(
                            get.index(),
                            get.id(),
                            1,
                            1,
                            1,
                            true,
                            StreamMetadataDocument.indexRequest(stored).source(),
                            null,
                            null
                        );
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                listener.onResponse((Response) new GetResponse(result));
            }
        };
    }

    /** Cancels as a caller with the {@code cancel_task} privilege, which covers every stream, so that only the stream task is looked up. */
    private boolean cancelAsAdmin(StreamId streamId) throws IOException {
        cancelTaskPrivilege = true;
        return runAs(realmAuthentication("admin"), () -> cancel(streamId));
    }

    private boolean cancel(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(streamId, result);
        return result.actionGet();
    }

    /** The metadata of a stream that the authentication started, with a stream id that has no stream task here. */
    private static StreamMetadata storedStreamOf(Authentication owner) throws IOException {
        StreamId streamId = unknownStreamId();
        return StreamMetadata.started(
            streamId.encoded(),
            streamId.taskId(),
            Instant.now().plusSeconds(3600),
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("a", "integer", null)),
            headers(owner),
            List.of()
        );
    }

    private EsqlStreamQueryRequestTask registerStreamTaskInProject(@Nullable String project, Map<String, String> originHeaders) {
        return registerStreamTask(originHeaders, true, project);
    }

    /** Cancels with a service for a cluster of several projects, as the request of this caller in the project. */
    private boolean cancelInProject(@Nullable String project, Authentication caller, StreamId streamId) throws IOException {
        ProjectResolver resolver = projectOfTheRequestHeader(threadPool.getThreadContext());
        CancelStreamTaskService multiProject = new CancelStreamTaskService(security, taskManager, storeClient(resolver), resolver);
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            caller.writeToContext(threadContext);
            if (project != null) {
                threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project);
            }
            PlainActionFuture<Boolean> result = new PlainActionFuture<>();
            multiProject.cancel(streamId, result);
            return result.actionGet();
        }
    }

    private void assertNotFoundAs(Authentication caller, StreamId streamId) throws IOException {
        runAs(caller, () -> {
            assertNotFound(streamId);
            return null;
        });
    }

    private static StreamId unknownStreamId() {
        return StreamId.newStreamId(new TaskId(NODE_ID, randomNonNegativeLong()));
    }

    /** A stream task that started by this user and ends when it is cancelled. */
    private EsqlStreamQueryRequestTask registerStreamTaskOf(String user) throws IOException {
        return registerStreamTask(headers(realmAuthentication(user)), true);
    }

    /** The caller gets a not found for the stream, whose message is its id. */
    private void assertNotFound(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(streamId, result);
        expectThrows(ResourceNotFoundException.class, equalTo(streamId.encoded()), result::actionGet);
    }

    /** Cancels a stream task that does not stop by itself: the result is done only when the task has ended and is unregistered. */
    private void assertCancelWaitsForTheTaskToEnd(EsqlStreamQueryRequestTask task) throws Exception {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(task.streamId(), result);
        assertBusy(() -> assertThat(task.isCancelled(), is(true)));
        assertThat(result.isDone(), is(false));
        taskManager.unregister(task);
        assertThat(result.actionGet(), is(true));
    }

    /**
     * Registers a stream task as the POST creates it, with the security headers of its sender, or {@code null} before its action has
     * started. If {@code finishWhenCancelled} is false it stands for a task that was cancelled and has not stopped yet.
     */
    private EsqlStreamQueryRequestTask registerStreamTask(@Nullable Map<String, String> originHeaders, boolean finishWhenCancelled) {
        return registerStreamTask(originHeaders, finishWhenCancelled, null);
    }

    private EsqlStreamQueryRequestTask registerStreamTask(
        @Nullable Map<String, String> originHeaders,
        boolean finishWhenCancelled,
        @Nullable String project
    ) {
        EsqlStreamQueryRequestTask task = (EsqlStreamQueryRequestTask) registerTask(
            EsqlStreamQueryAction.NAME,
            finishWhenCancelled,
            project
        );
        if (originHeaders != null) {
            task.setOriginHeaders(originHeaders);
        }
        return task;
    }

    private CancellableTask registerTask(String action, boolean finishWhenCancelled) {
        return registerTask(action, finishWhenCancelled, null);
    }

    /** The project is recorded in the headers of the task, as the node does for the request that started it. */
    private CancellableTask registerTask(String action, boolean finishWhenCancelled, @Nullable String project) {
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
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> requestHeaders) {
                Map<String, String> headers = project == null ? requestHeaders : Map.of(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project);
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
