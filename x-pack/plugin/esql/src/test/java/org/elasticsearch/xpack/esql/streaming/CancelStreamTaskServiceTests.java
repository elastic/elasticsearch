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
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

/**
 * Cancelling the stream task of a stream, against the real {@link TaskManager} and tasks that stand for running stream tasks. A client
 * stands for the stream index; the real one is in {@code CancelStreamTaskServiceIT}.
 */
public class CancelStreamTaskServiceTests extends ESTestCase {

    private static final String NODE_ID = "node-of-the-test";

    private ThreadPool threadPool;
    private MockTransportService transportService;
    private TaskManager taskManager;
    private CancelStreamTaskService service;
    /** Whether the caller has the {@code cancel_task} privilege; true by default. */
    private volatile boolean cancelTaskPrivilege = true;
    /** The project each read of the stream index was made in, as the request carries it. */
    private final List<String> readInProjects = new CopyOnWriteArrayList<>();
    /** The metadata the stream index holds for every stream id, or null for none. */
    private volatile StreamMetadata storedStream = null;
    /** Runs when the stream index is read, before the answer: what happens to the task while the service waits for the metadata. */
    private volatile Runnable onRead = () -> {};
    /** Fails every read of the stream index with it, if not null. */
    private volatile Exception readFailure = null;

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
        service = new CancelStreamTaskService(
            security(),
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

    // ---- no stream task to cancel ----

    public void testNoStreamTaskRunningGivesFalse() {
        assertThat(cancel(unknownStreamId()), is(false));
    }

    public void testNoStreamTaskRunningAndAStoredStreamGivesFalse() {
        storedStream = runningStreamWithoutTask();
        assertThat(cancel(StreamId.decode(storedStream.streamId())), is(false));
        assertThat(readInProjects, empty());
    }

    public void testTheTaskIsFoundByTheWholeStreamId() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        assertThat(cancel(StreamId.newStreamId(task.streamId().taskId())), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testTaskNumberOnAnotherNodeMeansNothingHere() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        assertThat(cancel(new StreamId(new TaskId("another-node", task.getId()), UUIDs.randomBase64UUID(random()))), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testTaskOfAnotherActionIsNotCancelled() {
        CancellableTask other = registerTask("indices:data/read/search", true, null);
        assertThat(cancel(StreamId.newStreamId(new TaskId(NODE_ID, other.getId()))), is(false));
        assertThat(other.isCancelled(), is(false));
    }

    // ---- the caller ----

    public void testNoStreamTaskRunningAndTheCallerOwnsTheStoredStream() throws Exception {
        cancelTaskPrivilege = false;
        Authentication owner = realmAuthentication("owner");
        storedStream = storedStreamOf(owner);
        assertThat(runAs(owner, () -> cancelAsCurrentUser(StreamId.decode(storedStream.streamId()))), is(false));
    }

    public void testNoStreamTaskRunningAndTheCallerIsNotTheOwnerOfTheStoredStream() throws Exception {
        storedStream = storedStreamOf(realmAuthentication("owner"));
        assertNotFoundAs(realmAuthentication("other"), StreamId.decode(storedStream.streamId()));
    }

    public void testNoStreamTaskRunningAndNothingStoredIsNotFoundWithoutThePrivilege() {
        assertNotFoundAs(realmAuthentication("user"), unknownStreamId());
    }

    public void testTheOwnerCancelsTheStreamTask() throws Exception {
        cancelTaskPrivilege = false;
        Authentication owner = realmAuthentication("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(owner), true);
        assertThat(runAs(owner, () -> cancelAsCurrentUser(task.streamId())), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testAnotherCallerDoesNotCancelTheStreamTask() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(realmAuthentication("owner")), true);
        assertNotFoundAs(realmAuthentication("other"), task.streamId());
        assertThat(task.isCancelled(), is(false));
    }

    public void testTaskThatHasNotStartedItsActionIsNotCancelledWithoutThePrivilege() {
        EsqlStreamQueryRequestTask task = registerStreamTask(null, true);
        assertNotFoundAs(realmAuthentication("user"), task.streamId());
        assertThat(task.isCancelled(), is(false));
    }

    // ---- cancelling the stream task ----

    public void testRunningStreamTaskIsCancelledAndHasEnded() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        assertThat(cancel(task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
        assertThat(taskManager.getTask(task.getId()), nullValue());
    }

    public void testTaskThatHasNotStartedItsActionIsCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTask(null, true);
        assertThat(cancel(task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testCancellingTheSameStreamAgainGivesFalse() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        assertThat(cancel(task.streamId()), is(true));
        assertThat(cancel(task.streamId()), is(false));
        assertThat(cancel(task.streamId()), is(false));
    }

    public void testTaskIsNotCancelledWhenTheStoredStatusCannotBeRead() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        readFailure = new IllegalStateException("simulated failure of the read");
        expectThrows(IllegalStateException.class, equalTo("simulated failure of the read"), () -> cancel(task.streamId()));
        assertThat(task.isCancelled(), is(false));
        assertThat(taskManager.getTask(task.getId()), is(task));
    }

    public void testTaskIsCancelledWhenNoMetadataIsStoredYet() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        storedStream = null;
        assertThat(cancel(task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testTaskThatEndsOnItsOwnWhileTheMetadataIsReadIsNotReportedAsCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), true);
        onRead = () -> taskManager.unregister(task);
        assertThat(cancel(task.streamId()), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    // ---- waiting for the task to end ----

    public void testWaitsForTheTaskToEnd() throws Exception {
        assertCancelWaitsForTheTaskToEnd(registerStreamTask(Map.of(), false));
    }

    public void testWaitsForATaskThatIsAlreadyCancelled() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        taskManager.cancel(task, "cancelled by something else", () -> {});
        assertCancelWaitsForTheTaskToEnd(task);
    }

    public void testResponseHeadersOfTheThreadThatEndsTheTaskDoNotReachTheCaller() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        PlainActionFuture<Map<String, List<String>>> responseHeaders = new PlainActionFuture<>();
        service.cancel(task.streamId(), responseHeaders.map(cancelled -> threadPool.getThreadContext().getResponseHeaders()));
        endTaskOnAThreadWith(task, context -> context.addResponseHeader("Warning", "a warning of the POST"));
        assertThat(responseHeaders.actionGet(), equalTo(Map.of()));
    }

    // ---- projects ----

    public void testStreamTaskOfTheSameProjectIsCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-a");
        assertThat(cancelInProject("project-a", task.streamId()), is(true));
        assertThat(task.isCancelled(), is(true));
    }

    public void testStreamTaskOfAnotherProjectIsNotCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-a");
        assertThat(cancelInProject("project-b", task.streamId()), is(false));
        assertThat(task.isCancelled(), is(false));
    }

    public void testStoredStreamIsReadInTheProjectOfTheCaller() {
        EsqlStreamQueryRequestTask task = registerStreamTaskInProject("project-b");
        storedStream = runningStreamWithoutTask().canceled(0, 0, 0);
        assertThat(cancelInProject("project-b", task.streamId()), is(false));
        assertThat(readInProjects, equalTo(List.of("project-b")));
        assertThat(task.isCancelled(), is(false));
    }

    public void testStreamTaskWithoutProjectBelongsToTheDefaultProject() {
        EsqlStreamQueryRequestTask ofAnotherProject = registerStreamTaskInProject(null);
        assertThat(cancelInProject("project-b", ofAnotherProject.streamId()), is(false));
        assertThat(ofAnotherProject.isCancelled(), is(false));
        // the default project is the one of a request that has no project header, and the one a header can name
        EsqlStreamQueryRequestTask withoutHeader = registerStreamTaskInProject(null);
        assertThat(cancelInProject(null, withoutHeader.streamId()), is(true));
        assertThat(withoutHeader.isCancelled(), is(true));
        EsqlStreamQueryRequestTask named = registerStreamTaskInProject(null);
        assertThat(cancelInProject(ProjectId.DEFAULT.id(), named.streamId()), is(true));
        assertThat(named.isCancelled(), is(true));
    }

    // ---- helpers ----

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
                onRead.run();
                if (readFailure != null) {
                    listener.onFailure(readFailure);
                    return;
                }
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

    /** Cancels as a user with the {@code cancel_task} privilege, who may cancel every stream. */
    private boolean cancel(StreamId streamId) {
        cancelTaskPrivilege = true;
        return runAs(realmAuthentication("admin"), () -> cancelAsCurrentUser(streamId));
    }

    private boolean cancelAsCurrentUser(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(streamId, result);
        return result.actionGet();
    }

    /** The privilege lookup is a request to the security plugin, which is not loaded in unit tests: a stub client answers it. */
    private StreamSearchSecurity security() {
        return new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadPool.getThreadContext()), new NoOpClient(threadPool) {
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
    }

    private static Authentication realmAuthentication(String username) {
        return Authentication.newRealmAuthentication(new User(username, "role"), new Authentication.RealmRef("realm", "file", "node"));
    }

    private static Map<String, String> headers(Authentication authentication) throws IOException {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        authentication.writeToContext(context);
        return context.getHeaders();
    }

    private <T> T runAs(Authentication authentication, Supplier<T> body) {
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            authentication.writeToContext(threadContext);
            return body.get();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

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

    private void assertNotFoundAs(Authentication caller, StreamId streamId) {
        cancelTaskPrivilege = false;
        runAs(caller, () -> {
            PlainActionFuture<Boolean> result = new PlainActionFuture<>();
            service.cancel(streamId, result);
            expectThrows(ResourceNotFoundException.class, equalTo(streamId.encoded()), result::actionGet);
            return null;
        });
    }

    private static StreamId unknownStreamId() {
        return StreamId.newStreamId(new TaskId(NODE_ID, randomNonNegativeLong()));
    }

    private static StreamMetadata runningStreamWithoutTask() {
        StreamId streamId = unknownStreamId();
        return StreamMetadata.started(
            streamId.encoded(),
            streamId.taskId(),
            Instant.now().plusSeconds(3600),
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("a", "integer", null)),
            Map.of(),
            List.of()
        );
    }

    /**
     * Registers a stream task as the POST creates it, with the origin headers of its sender, or {@code null} before its action has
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

    private void assertCancelWaitsForTheTaskToEnd(EsqlStreamQueryRequestTask task) throws Exception {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancel(task.streamId(), result);
        assertBusy(() -> assertThat(task.isCancelled(), is(true)));
        assertThat(result.isDone(), is(false));
        taskManager.unregister(task);
        assertThat(result.actionGet(), is(true));
    }

    private void endTaskOnAThreadWith(EsqlStreamQueryRequestTask task, Consumer<ThreadContext> context) throws InterruptedException {
        assertThat(task.isCancelled(), is(true));
        Thread endsTheTask = new Thread(() -> {
            context.accept(threadPool.getThreadContext());
            taskManager.unregister(task);
        });
        endsTheTask.start();
        endsTheTask.join();
    }

    private EsqlStreamQueryRequestTask registerStreamTaskInProject(@Nullable String project) {
        return registerStreamTask(Map.of(), true, project);
    }

    private boolean cancelInProject(@Nullable String project, StreamId streamId) {
        ThreadContext threadContext = threadPool.getThreadContext();
        ProjectResolver resolver = projectOfTheRequestHeader(threadContext);
        CancelStreamTaskService multiProject = new CancelStreamTaskService(security(), taskManager, storeClient(resolver), resolver);
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            if (project != null) {
                threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project);
            }
            cancelTaskPrivilege = true;
            try {
                realmAuthentication("admin").writeToContext(threadContext);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            multiProject.cancel(streamId, result);
        }
        return result.actionGet();
    }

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
}
