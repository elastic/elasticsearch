/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.AbstractProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.seqno.SequenceNumbers;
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
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryRequestTask;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Who may delete a stream: the owner check of {@link DeleteStreamResultsService}, the counterpart of the check of
 * {@code DeleteAsyncResultsService}. Cancelling, waiting for the writer and deleting what is stored are tested by
 * {@code DeleteStreamResultsServiceIT} against the real stream index.
 * <p>
 * The client answers only what the check asks: the {@code cancel_task} privilege and the read of the stream metadata. Any other request is
 * what a caller that passed the check does next, such as deleting what is stored, and fails with {@link #ALLOWED}. A refused caller sends
 * none of them, and cancels no stream task.
 */
public class DeleteStreamResultsServiceTests extends ESTestCase {

    private static final IllegalStateException ALLOWED = new IllegalStateException("the delete went on after the check");

    private ThreadPool threadPool;
    private ThreadContext threadContext;
    private NoOpClient client;
    private MockTransportService transportService;
    private TaskManager taskManager;
    private DeleteStreamResultsService service;

    /** What the privilege lookup answers. */
    private volatile boolean cancelTaskPrivilege;
    /** Whether the privilege lookup fails. */
    private volatile boolean privilegeLookupFails;
    /** Whether the privilege lookup answers on another thread of the pool, as the real one does. */
    private volatile boolean answerPrivilegeOnAnotherThread;
    /** The stream the read answers with, or {@code null} for no stored stream. */
    private volatile StreamMetadata stored;
    /** Whether the stored stream has a status this node does not know, as one written by a newer node does. */
    private volatile boolean storedWithUnknownStatus;
    /** When set, the read of the stored stream fails with it. */
    private volatile Exception readFailure;
    /** The requests other than the privilege lookup, in order. */
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void setUpService() {
        threadPool = new TestThreadPool(getTestName());
        threadContext = threadPool.getThreadContext();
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
        client = new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked") // the response type of each action is the one its branch builds
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == HasPrivilegesAction.INSTANCE) {
                    if (privilegeLookupFails) {
                        listener.onFailure(new ElasticsearchException("the privilege lookup failed"));
                        return;
                    }
                    HasPrivilegesRequest hasPrivileges = (HasPrivilegesRequest) request;
                    Response response = (Response) new HasPrivilegesResponse(
                        hasPrivileges.username(),
                        cancelTaskPrivilege,
                        Map.of(),
                        List.of(),
                        Map.of()
                    );
                    if (answerPrivilegeOnAnotherThread) {
                        // The pool runs this with the context of the thread that submits it, as it does for every task it is given.
                        threadPool.generic().execute(() -> listener.onResponse(response));
                    } else {
                        listener.onResponse(response);
                    }
                } else if (action == TransportGetAction.TYPE) {
                    requests.add(action.name());
                    if (readFailure != null) {
                        listener.onFailure(readFailure);
                        return;
                    }
                    listener.onResponse((Response) getResponse());
                } else {
                    requests.add(action.name());
                    listener.onFailure(ALLOWED);
                }
            }
        };
        service = newService(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
    }

    @After
    public void tearDownService() {
        transportService.close();
        terminate(threadPool);
    }

    // ---- the stream task runs on this node: the owner is read from its origin headers ----

    public void testOwnerOfARunningStreamMayDelete() throws IOException {
        Authentication owner = user("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(owner));
        owner.writeToContext(threadContext);
        assertThat(outcome(task.streamId()), nullValue());
        assertThat("the stream task was cancelled", task.isCancelled(), equalTo(true));
    }

    public void testOtherUserCannotDeleteARunningStream() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(user("owner")));
        user("other").writeToContext(threadContext);
        assertNotFound(task.streamId(), outcome(task.streamId()));
        assertThat("nothing was read, cancelled or deleted", requests, empty());
        assertThat(task.isCancelled(), equalTo(false));
    }

    public void testUnauthenticatedCallerCannotDeleteAStreamWithAnOwner() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(user("owner")));
        assertNotFound(task.streamId(), outcome(task.streamId()));
        assertThat(requests, empty());
        assertThat(task.isCancelled(), equalTo(false));
    }

    public void testTaskWithoutOriginHeadersHasNoOwner() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask(null);
        user("anyone").writeToContext(threadContext);
        assertNotFound(task.streamId(), outcome(task.streamId()));
        assertThat(requests, empty());
        assertThat(task.isCancelled(), equalTo(false));
    }

    public void testStreamStartedWithSecurityOffCanBeDeletedByAnyone() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of());
        assertThat(outcome(task.streamId()), nullValue());
        assertThat(task.isCancelled(), equalTo(true));
    }

    public void testCancelTaskPrivilegeMayDeleteAnyStream() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask(headers(user("owner")));
        user("admin").writeToContext(threadContext);
        cancelTaskPrivilege = true;
        assertThat(outcome(task.streamId()), nullValue());
        assertThat(task.isCancelled(), equalTo(true));
    }

    // ---- no stream task on this node: the owner is read from the stored metadata ----

    public void testOwnerMayDeleteAStoredStream() throws IOException {
        StreamId id = newStreamId();
        Authentication owner = user("owner");
        stored = finished(id, headers(owner));
        owner.writeToContext(threadContext);
        assertThat("it went on to delete what is stored", outcome(id), sameInstance(ALLOWED));
    }

    public void testOtherUserCannotDeleteAStoredStream() throws IOException {
        StreamId id = newStreamId();
        stored = finished(id, headers(user("owner")));
        user("other").writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat("only the read of the check", requests, contains(TransportGetAction.TYPE.name()));
    }

    public void testStreamThatIsNotStoredIsNotFoundForAnyCaller() throws IOException {
        StreamId id = newStreamId();
        stored = null;
        user("other").writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat(requests, contains(TransportGetAction.TYPE.name()));
    }

    public void testCancelTaskPrivilegeMayDeleteAStoredStreamOfAnotherUser() throws IOException {
        StreamId id = newStreamId();
        stored = finished(id, headers(user("owner")));
        user("admin").writeToContext(threadContext);
        cancelTaskPrivilege = true;
        assertThat(outcome(id), sameInstance(ALLOWED));
    }

    public void testExpiredStoredStreamIsNotFoundForItsOwnerToo() throws IOException {
        StreamId id = newStreamId();
        Authentication owner = user("owner");
        stored = expired(id, headers(owner));
        owner.writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat(requests, contains(TransportGetAction.TYPE.name(), TransportGetAction.TYPE.name()));
    }

    public void testOtherUserCannotDeleteAnExpiredStoredStream() throws IOException {
        StreamId id = newStreamId();
        stored = expired(id, headers(user("owner")));
        user("other").writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat(requests, contains(TransportGetAction.TYPE.name()));
    }

    // ---- a check that fails is the same 404 as a stream that is not stored, whoever asks ----

    public void testStoredStreamWithAnUnknownStatusIsNotFoundForAnyCaller() throws IOException {
        StreamId id = newStreamId();
        Authentication owner = user("owner");
        stored = finished(id, headers(owner));
        storedWithUnknownStatus = true;
        (randomBoolean() ? owner : user("other")).writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat(requests, contains(TransportGetAction.TYPE.name()));
    }

    public void testFailedReadOfAStoredStreamIsNotFoundForAnyCaller() throws IOException {
        StreamId id = newStreamId();
        Authentication owner = user("owner");
        stored = finished(id, headers(owner));
        // not a 404: a server that is overloaded, or one that failed
        readFailure = randomBoolean()
            ? new EsRejectedExecutionException("the read was rejected")
            : new ElasticsearchException("the read failed");
        (randomBoolean() ? owner : user("other")).writeToContext(threadContext);
        assertNotFound(id, outcome(id));
        assertThat(requests, contains(TransportGetAction.TYPE.name()));
    }

    public void testFailedPrivilegeLookupCountsAsNoPrivilege() throws IOException {
        StreamId id = newStreamId();
        Authentication owner = user("owner");
        stored = finished(id, headers(owner));
        privilegeLookupFails = true;
        owner.writeToContext(threadContext);
        assertThat("the owner may delete", outcome(id), sameInstance(ALLOWED));

        requests.clear();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            user("admin").writeToContext(threadContext);
            assertNotFound(id, outcome(id));
        }
        assertThat(requests, contains(TransportGetAction.TYPE.name()));
    }

    // ---- projects: the stream task is looked up in the callback of the privilege lookup ----

    public void testStreamTaskOfTheProjectOfTheRequestIsFoundWhenThePrivilegeLookupAnswersOnAnotherThread() throws IOException {
        answerPrivilegeOnAnotherThread = true;
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), "project-a");
        assertThat(outcomeInProject("project-a", task.streamId()), nullValue());
        assertThat("the stream task was cancelled", task.isCancelled(), equalTo(true));
    }

    public void testStreamTaskOfAnotherProjectIsNotFoundWhenThePrivilegeLookupAnswersOnAnotherThread() throws IOException {
        answerPrivilegeOnAnotherThread = true;
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), "project-a");
        stored = null;
        // no task in this project, and nothing stored: not found, and the task of the other project is left alone
        assertNotFound(task.streamId(), outcomeInProject("project-b", task.streamId()));
        assertThat(task.isCancelled(), equalTo(false));
    }

    public void testFailureInTheCallbackOfThePrivilegeLookupFailsTheDeleteOnce() throws IOException {
        cancelTaskPrivilege = randomBoolean();
        IllegalStateException noProject = new IllegalStateException("no project in the context");
        ProjectResolver resolver = new ProjectResolver() {
            @Override
            public ProjectId getProjectId() {
                throw noProject;
            }

            @Override
            public boolean supportsMultipleProjects() {
                return true;
            }

            @Override
            public <E extends Exception> void executeOnProject(ProjectId projectId, CheckedRunnable<E> body) throws E {
                body.run();
            }
        };
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of());
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger acknowledged = new AtomicInteger();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            user("caller").writeToContext(threadContext);
            newService(resolver).delete(
                task.streamId(),
                randomBoolean(),
                ActionListener.wrap(r -> acknowledged.incrementAndGet(), failures::add)
            );
        }
        assertThat(acknowledged.get(), equalTo(0));
        assertThat("the delete fails once, with the failure of the callback", failures, contains(sameInstance(noProject)));
        assertThat("nothing was cancelled", task.isCancelled(), equalTo(false));
        assertThat("nothing was read or deleted", requests, empty());
    }

    // ---- helpers ----

    private DeleteStreamResultsService newService(ProjectResolver projectResolver) {
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadContext), client),
            client,
            threadPool
        );
    }

    /** The failure of the delete, or {@code null} when it was acknowledged. */
    private Exception outcome(StreamId id) {
        PlainActionFuture<AcknowledgedResponse> future = new PlainActionFuture<>();
        service.delete(id, randomBoolean(), future);
        return failureOf(future);
    }

    private Exception outcomeInProject(String project, StreamId id) throws IOException {
        // not a stand-in: it reads the project from the header of the thread context, so a lookup that runs without the context of the
        // request cannot find it
        ProjectResolver resolver = new AbstractProjectResolver(() -> threadContext) {
            @Override
            protected ProjectId getFallbackProjectId() {
                return Metadata.DEFAULT_PROJECT_ID;
            }

            @Override
            protected boolean allowAccessToAllProjects(ThreadContext context) {
                return false;
            }
        };
        PlainActionFuture<AcknowledgedResponse> future = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project);
            user("caller").writeToContext(threadContext);
            newService(resolver).delete(id, false, future);
        }
        return failureOf(future);
    }

    private static Exception failureOf(PlainActionFuture<AcknowledgedResponse> future) {
        try {
            // a delete that is never completed fails the test, instead of waiting for the timeout of the suite
            future.actionGet(TimeValue.timeValueSeconds(30));
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    private static void assertNotFound(StreamId id, Exception e) {
        assertThat(e, instanceOf(ResourceNotFoundException.class));
        assertThat(e.getMessage(), equalTo(id.encoded()));
    }

    private EsqlStreamQueryRequestTask registerStreamTask(Map<String, String> originHeaders) {
        return registerStreamTask(originHeaders, null);
    }

    private EsqlStreamQueryRequestTask registerStreamTask(Map<String, String> originHeaders, @Nullable String project) {
        CancellableTask task = (CancellableTask) taskManager.register("transport", EsqlStreamQueryAction.NAME, new TaskAwareRequest() {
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
                return new EsqlStreamQueryRequestTask(
                    "a stream task of a test",
                    id,
                    type,
                    action,
                    parentTaskId,
                    project == null ? headers : Map.of(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project),
                    null,
                    StreamId.newStreamId(new TaskId("node", id))
                );
            }
        });
        // A real stream task ends on another thread shortly after it is cancelled, and the cancel waits for that.
        task.addListener(() -> threadPool.generic().execute(() -> taskManager.unregister(task)));
        EsqlStreamQueryRequestTask streamTask = (EsqlStreamQueryRequestTask) task;
        if (originHeaders != null) {
            streamTask.setOriginHeaders(originHeaders);
        }
        return streamTask;
    }

    private GetResponse getResponse() {
        if (stored == null) {
            return new GetResponse(
                new GetResult(
                    EsqlStreamResultsIndexDescriptor.INDEX,
                    "id",
                    SequenceNumbers.UNASSIGNED_SEQ_NO,
                    SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
                    -1,
                    false,
                    null,
                    null,
                    null
                )
            );
        }
        try {
            BytesReference source = StreamMetadataDocument.indexRequest(stored).source();
            if (storedWithUnknownStatus) {
                source = new BytesArray(source.utf8ToString().replace("\"" + stored.status().name() + "\"", "\"STATUS_OF_A_NEWER_NODE\""));
            }
            return new GetResponse(
                new GetResult(EsqlStreamResultsIndexDescriptor.INDEX, stored.streamId(), 0, 1, 1, true, source, Map.of(), Map.of())
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static StreamId newStreamId() {
        return StreamId.newStreamId(new TaskId("node", randomNonNegativeLong()));
    }

    private static Authentication user(String name) {
        return Authentication.newRealmAuthentication(new User(name, "role"), new Authentication.RealmRef("realm", "file", "node"));
    }

    private static Map<String, String> headers(Authentication authentication) throws IOException {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        authentication.writeToContext(context);
        return context.getHeaders();
    }

    private static StreamMetadata started(StreamId id, Map<String, String> headers) {
        return metadata(id, Instant.now().plusSeconds(3600), headers);
    }

    private static StreamMetadata finished(StreamId id, Map<String, String> headers) {
        return started(id, headers).complete(false, 10, 1, 1);
    }

    private static StreamMetadata expired(StreamId id, Map<String, String> headers) {
        return metadata(id, Instant.now().minusSeconds(60), headers).complete(false, 10, 1, 1);
    }

    private static StreamMetadata metadata(StreamId id, Instant expiration, Map<String, String> headers) {
        return StreamMetadata.started(
            id.encoded(),
            id.taskId(),
            expiration,
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("n", "long", null)),
            headers,
            List.of()
        );
    }
}
