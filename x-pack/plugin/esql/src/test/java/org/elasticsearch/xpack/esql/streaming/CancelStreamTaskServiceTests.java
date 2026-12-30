/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.AbstractProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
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
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks the forwarded cancellation request and cancellation against the real {@link TaskManager}. A client stands for the
 * stream index; the real one is in {@code CancelStreamTaskServiceIT}.
 */
public class CancelStreamTaskServiceTests extends AbstractWireSerializingTestCase<CancelStreamRequest> {

    private static final String NODE_ID = "node-of-the-test";

    private ThreadPool threadPool;
    private MockTransportService transportService;
    private TaskManager taskManager;
    private CancelStreamTaskService service;
    private StreamSearchSecurity security;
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
        Client client = storeClient(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        service = new CancelStreamTaskService(taskManager, client, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        security = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadPool.getThreadContext()), client);
    }

    @After
    public void tearDownService() {
        transportService.close();
        terminate(threadPool);
    }

    // ---- forwarded cancellation request ----

    @Override
    protected CancelStreamRequest createTestInstance() {
        return new CancelStreamRequest(StreamIdTests.randomStreamId().encoded());
    }

    @Override
    protected Writeable.Reader<CancelStreamRequest> instanceReader() {
        return CancelStreamRequest::new;
    }

    @Override
    protected CancelStreamRequest mutateInstance(CancelStreamRequest instance) {
        return randomValueOtherThan(instance, this::createTestInstance);
    }

    public void testIdIsRequired() {
        for (String missing : new String[] { null, "" }) {
            ActionRequestValidationException e = new CancelStreamRequest(missing).validate();
            assertThat(e, notNullValue());
            assertThat(e.getMessage(), containsString("id is required"));
        }
    }

    /** A malformed id should reach the action so that it can return the same 404 as for an unknown id. */
    public void testAnyNonEmptyIdIsValid() {
        assertThat(new CancelStreamRequest("not-a-stream-id!").validate(), nullValue());
        assertThat(createTestInstance().validate(), nullValue());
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

    public void testSynchronousStatusCheckFailureReachesListener() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        var failure = new IllegalStateException("failed to start the status check");
        // Fail before client execution: the client itself delivers execution failures to its listener.
        var resolver = TestProjectResolvers.DEFAULT_PROJECT_ONLY;
        var failing = new CancelStreamTaskService(taskManager, storeClient(resolver), resolver) {
            @Override
            void isRunning(EsqlStreamQueryRequestTask streamTask, ActionListener<Boolean> listener) {
                throw failure;
            }
        };
        PlainActionFuture<Boolean> response = new PlainActionFuture<>();
        failing.cancelTask(task.streamId(), response);
        assertTrue(response.isDone());
        assertSame(failure, expectThrows(IllegalStateException.class, response::actionGet));
        assertFalse(task.isCancelled());
        taskManager.unregister(task);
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
        service.cancelTask(task.streamId(), responseHeaders.map(cancelled -> threadPool.getThreadContext().getResponseHeaders()));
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
        storedStream = runningStream(task.streamId()).canceled(0, 0, 0);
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

    // ---- cancelling a stored stream ----

    /** The simulated clock controls only the deadline. Task cancellation still runs against the real task manager. */
    private CancelStreamTaskService serviceWithScheduler(ThreadPool scheduler) {
        var resolver = TestProjectResolvers.DEFAULT_PROJECT_ONLY;
        return new CancelStreamTaskService(taskManager, storeClient(resolver), resolver, scheduler, System::currentTimeMillis);
    }

    private static Authentication authentication(String user) {
        return Authentication.newRealmAuthentication(new User(user, "role"), new Authentication.RealmRef("realm", "file", "node"));
    }

    private static Map<String, String> ownerHeaders() throws IOException {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        authentication("owner").writeToContext(context);
        return context.getHeaders();
    }

    private PlainActionFuture<AcknowledgedResponse> cancelAs(String user, StreamId id) throws IOException {
        ThreadContext context = threadPool.getThreadContext();
        try (var ignored = context.stashContext()) {
            authentication(user).writeToContext(context);
            PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
            service.cancelStream(id, security, response);
            return response;
        }
    }

    /** A task with store: none has an internal id but no writer, even for a caller with cancel_task. */
    public void testCancelRequiresAttachedWriter() throws IOException {
        EsqlStreamQueryRequestTask task = registerStreamTask(ownerHeaders(), false);
        for (String user : List.of("owner", "operator")) {
            var response = cancelAs(user, task.streamId());
            assertFalse(task.isCancelled());
            expectThrows(ResourceNotFoundException.class, response::actionGet);
        }
        assertThat(readInProjects, empty());
        taskManager.unregister(task);
    }

    /** A live task is the source of ownership even before the first write or after expiry. */
    public void testCancelChecksLiveOwnerBeforeReadingMetadata() throws IOException {
        for (String user : List.of("owner", "operator")) {
            var headers = ownerHeaders();
            EsqlStreamQueryRequestTask task = registerStreamTask(headers, false);
            task.onWriterCreated(new SubscribableListener<>());
            StreamMetadata expired = runningStream(task.streamId(), headers).withExpiration(Instant.EPOCH);
            storedStream = user.equals("owner") ? null : expired;
            int reads = readInProjects.size();
            var denied = cancelAs("other", task.streamId());
            assertFalse(task.isCancelled());
            expectThrows(ResourceNotFoundException.class, denied::actionGet);
            assertThat(readInProjects, hasSize(reads));

            var response = cancelAs(user, task.streamId());
            assertTrue(task.isCancelled());
            assertThat(task.getReasonCancelled(), equalTo("cancelled by user"));
            taskManager.unregister(task);
            assertFalse(response.isDone());
            storedStream = expired.canceled(1, 2, 3);
            task.writerCompletion().onResponse(null);
            assertThat(response.actionGet(), is(AcknowledgedResponse.TRUE));
            assertThat(readInProjects, hasSize(reads + 2));
        }
    }

    /** Without a task, cancel_task overrides ownership but neither expiry nor the terminal status check. */
    public void testCancelChecksStoredOwnerExpiryAndStatus() throws IOException {
        StreamId id = unknownStreamId();
        StreamMetadata running = runningStream(id, ownerHeaders());
        StreamMetadata failed = running.failed(1, 2, 3, new IOException("query failed"));
        storedStream = failed;
        expectThrows(ResourceNotFoundException.class, cancelAs("other", id)::actionGet);
        for (String user : List.of("owner", "operator")) {
            int reads = readInProjects.size();
            storedStream = null;
            expectThrows(ResourceNotFoundException.class, cancelAs(user, id)::actionGet);
            storedStream = failed.withExpiration(Instant.EPOCH);
            expectThrows(ResourceNotFoundException.class, cancelAs(user, id)::actionGet);
            storedStream = running;
            assertThat(expectThrows(ElasticsearchStatusException.class, cancelAs(user, id)::actionGet).status(), is(RestStatus.CONFLICT));
            storedStream = failed;
            assertThat(cancelAs(user, id).actionGet(), is(AcknowledgedResponse.TRUE));
            assertThat("one metadata read per request", readInProjects, hasSize(reads + 4));
        }
    }

    public void testCancelMasksStoredReadFailureOnlyWhenCheckingOwnership() throws IOException {
        StreamId id = unknownStreamId();
        readFailure = new IllegalStateException("stored metadata unavailable");
        expectThrows(ResourceNotFoundException.class, cancelAs("owner", id)::actionGet);
        assertSame(readFailure, expectThrows(IllegalStateException.class, cancelAs("operator", id)::actionGet));
    }

    private EsqlStreamQueryRequestTask writingTask() {
        EsqlStreamQueryRequestTask task = registerStreamTask(Map.of(), false);
        task.onWriterCreated(new SubscribableListener<>());
        storedStream = runningStream(task.streamId());
        return task;
    }

    public void testCancelDeadlineCoversTaskAndWriterTogether() {
        assertDeadline(true);
        assertDeadline(false);
    }

    /** The deterministic queue retains cancelled entries until time advances, so inspect the timer handle itself. */
    public void testCancelReleasesDeadlineBeforeVerification() {
        var clock = new DeterministicTaskQueue() {
            Scheduler.ScheduledCancellable timer;

            @Override
            public ThreadPool getThreadPool() {
                return new DeterministicThreadPool(Function.identity()) {
                    @Override
                    public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor executor) {
                        timer = super.schedule(command, delay, executor);
                        return timer;
                    }
                };
            }
        };
        EsqlStreamQueryRequestTask task = writingTask();
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        serviceWithScheduler(clock.getThreadPool()).cancelStream(task.streamId(), security, response);
        taskManager.unregister(task);
        assertFalse(clock.timer.isCancelled());
        storedStream = storedStream.canceled(1, 2, 3);
        onRead = () -> assertTrue(clock.timer.isCancelled());
        task.writerCompletion().onResponse(null);
        assertThat(response.actionGet(), is(AcknowledgedResponse.TRUE));
        assertTrue(clock.timer.isCancelled());
    }

    private void assertDeadline(boolean taskEndsBeforeTimeout) {
        DeterministicTaskQueue clock = new DeterministicTaskQueue();
        EsqlStreamQueryRequestTask task = writingTask();
        CancelStreamTaskService timedService = serviceWithScheduler(clock.getThreadPool());
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        AtomicInteger completions = new AtomicInteger();
        int reads = readInProjects.size();
        timedService.cancelStream(task.streamId(), security, ActionListener.runBefore(response, completions::incrementAndGet));
        assertTrue(task.isCancelled());
        clock.runTasksUpToTimeInOrder(29_000);
        if (taskEndsBeforeTimeout) {
            taskManager.unregister(task);
        }
        clock.runTasksUpToTimeInOrder(29_999);
        assertFalse(response.isDone());
        clock.runTasksUpToTimeInOrder(30_000);
        assertTrue(response.isDone());
        assertThat(expectThrows(ElasticsearchStatusException.class, response::actionGet).status(), is(RestStatus.REQUEST_TIMEOUT));
        if (taskEndsBeforeTimeout == false) {
            taskManager.unregister(task);
        }
        storedStream = storedStream.canceled(1, 2, 3);
        task.writerCompletion().onResponse(null);
        clock.runAllTasks();
        assertThat("no verification after timeout", readInProjects, hasSize(reads + 1));
        assertThat(completions.get(), equalTo(1));
        PlainActionFuture<AcknowledgedResponse> retry = new PlainActionFuture<>();
        timedService.cancelStream(task.streamId(), security, retry);
        assertThat(retry.actionGet(), is(AcknowledgedResponse.TRUE));
    }

    public void testCancelDoesNotSignalIfDeadlineCannotBeScheduled() {
        EsqlStreamQueryRequestTask task = writingTask();
        // Reject just the scheduled timeout without shutting down the thread pool used by the task manager.
        ThreadPool rejecting = new DeterministicTaskQueue().getThreadPool(runnable -> {
            throw new EsRejectedExecutionException("deadline rejected");
        });
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        serviceWithScheduler(rejecting).cancelStream(task.streamId(), security, response);
        expectThrows(EsRejectedExecutionException.class, response::actionGet);
        assertFalse(task.isCancelled());
        taskManager.unregister(task);
        task.writerCompletion().onResponse(null);
    }

    public void testConcurrentCancelsWaitForWriterEvenWhenTaskEndedDuringLookup() {
        DeterministicTaskQueue clock = new DeterministicTaskQueue();
        CancelStreamTaskService timedService = serviceWithScheduler(clock.getThreadPool());
        EsqlStreamQueryRequestTask task = writingTask();
        PlainActionFuture<AcknowledgedResponse> first = new PlainActionFuture<>();
        PlainActionFuture<AcknowledgedResponse> second = new PlainActionFuture<>();
        timedService.cancelStream(task.streamId(), security, first);
        assertTrue(task.isCancelled());
        onRead = () -> taskManager.unregister(task);
        timedService.cancelStream(task.streamId(), security, second);
        onRead = () -> {};
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        storedStream = storedStream.canceled(1, 2, 3);
        task.writerCompletion().onResponse(null);
        assertThat(first.actionGet(), is(AcknowledgedResponse.TRUE));
        assertThat(second.actionGet(), is(AcknowledgedResponse.TRUE));
        clock.runAllTasks();
        assertThat(readInProjects, hasSize(4));
    }

    public void testNaturalCompletionDuringLookupIsNotOverwritten() {
        DeterministicTaskQueue clock = new DeterministicTaskQueue();
        EsqlStreamQueryRequestTask task = writingTask();
        onRead = () -> taskManager.unregister(task);
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        serviceWithScheduler(clock.getThreadPool()).cancelStream(task.streamId(), security, response);
        onRead = () -> {};
        assertFalse(task.isCancelled());
        assertFalse(response.isDone());
        storedStream = storedStream.complete(false, 1, 2, 3);
        task.writerCompletion().onResponse(null);
        assertThat(response.actionGet(), is(AcknowledgedResponse.TRUE));
        assertThat(readInProjects, hasSize(2));
        clock.runAllTasks();
    }

    /** A realtime GET can see the final status before the writer receives its update response. */
    public void testCancelWaitsForWriterWithoutSignallingWhenMetadataIsFinal() {
        EsqlStreamQueryRequestTask task = writingTask();
        storedStream = storedStream.complete(false, 1, 2, 3);
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        service.cancelStream(task.streamId(), security, response);
        assertFalse(response.isDone());
        assertFalse(task.isCancelled());
        assertThat(readInProjects, hasSize(1));
        task.writerCompletion().onResponse(null);
        assertTrue(response.isDone());
        assertThat(response.actionGet(), is(AcknowledgedResponse.TRUE));
        assertFalse(task.isCancelled());
        assertThat(readInProjects, hasSize(2));
        taskManager.unregister(task);
    }

    public void testCancelTimesOutWaitingForWriterWhenMetadataIsFinal() {
        DeterministicTaskQueue clock = new DeterministicTaskQueue();
        EsqlStreamQueryRequestTask task = writingTask();
        storedStream = storedStream.complete(false, 1, 2, 3);
        PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
        serviceWithScheduler(clock.getThreadPool()).cancelStream(task.streamId(), security, response);
        clock.runTasksUpToTimeInOrder(29_999);
        assertFalse(response.isDone());
        clock.runTasksUpToTimeInOrder(30_000);
        assertTrue(response.isDone());
        assertThat(expectThrows(ElasticsearchStatusException.class, response::actionGet).status(), is(RestStatus.REQUEST_TIMEOUT));
        assertFalse(task.isCancelled());
        taskManager.unregister(task);
        task.writerCompletion().onResponse(null);
        assertThat("no verification after timeout", readInProjects, hasSize(1));
    }

    /** A failed read is not a missing first write, and a failed verification is not an acknowledgement. */
    public void testCancelPropagatesReadFailuresBeforeAndAfterSignalling() {
        EsqlStreamQueryRequestTask task = writingTask();
        PlainActionFuture<AcknowledgedResponse> preflight = new PlainActionFuture<>();
        readFailure = new IllegalStateException("preflight failed");
        service.cancelStream(task.streamId(), security, preflight);
        assertSame(readFailure, expectThrows(IllegalStateException.class, preflight::actionGet));
        assertFalse(task.isCancelled());

        readFailure = null;
        PlainActionFuture<AcknowledgedResponse> retry = new PlainActionFuture<>();
        service.cancelStream(task.streamId(), security, retry);
        assertTrue(task.isCancelled());
        taskManager.unregister(task);
        readFailure = new IllegalStateException("verification failed");
        task.writerCompletion().onResponse(null);
        assertSame(readFailure, expectThrows(IllegalStateException.class, retry::actionGet));
        assertThat(readInProjects, hasSize(3));
    }

    public void testCancelRequiresStoredTerminalMetadataEvenWhenWriterFinished() {
        for (RestStatus status : List.of(RestStatus.CONFLICT, RestStatus.NOT_FOUND)) {
            DeterministicTaskQueue clock = new DeterministicTaskQueue();
            EsqlStreamQueryRequestTask task = writingTask();
            PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
            serviceWithScheduler(clock.getThreadPool()).cancelStream(task.streamId(), security, response);
            taskManager.unregister(task);
            assertFalse(response.isDone());
            if (status == RestStatus.NOT_FOUND) {
                storedStream = null;
            }
            task.writerCompletion().onResponse(null);
            if (status == RestStatus.NOT_FOUND) {
                expectThrows(ResourceNotFoundException.class, response::actionGet);
            } else {
                assertThat(expectThrows(ElasticsearchStatusException.class, response::actionGet).status(), is(status));
            }
            clock.runAllTasks();
        }
    }

    public void testCancelVerifiesInCallerContextEvenWhenExpiryPassesWhileWaiting() {
        EsqlStreamQueryRequestTask task = writingTask();
        PlainActionFuture<Map<String, List<String>>> headers = new PlainActionFuture<>();
        ThreadContext context = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            context.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, "caller");
            service.cancelStream(task.streamId(), security, headers.map(response -> context.getResponseHeaders()));
        }
        taskManager.unregister(task);
        assertFalse(headers.isDone());
        storedStream = storedStream.withExpiration(Instant.EPOCH).canceled(1, 2, 3);
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            context.addResponseHeader("Warning", "writer warning");
            task.writerCompletion().onResponse(null);
        }
        assertThat(headers.actionGet(), equalTo(Map.of()));
        assertThat(readInProjects, equalTo(List.of("caller", "caller")));
        PlainActionFuture<AcknowledgedResponse> retry = new PlainActionFuture<>();
        service.cancelStream(task.streamId(), security, retry);
        expectThrows(ResourceNotFoundException.class, retry::actionGet);
    }

    /** As for a reader, a stream is expired when its expiration is before the time of the call, not at it. */
    public void testStoredStreamExpiresAfterItsExpirationNotAtIt() {
        StreamId id = unknownStreamId();
        Instant expiration = Instant.ofEpochMilli(randomLongBetween(1, Long.MAX_VALUE - 1));
        storedStream = runningStream(id).withExpiration(expiration).failed(1, 2, 3, new IOException("query failed"));
        AtomicLong now = new AtomicLong();
        var resolver = TestProjectResolvers.DEFAULT_PROJECT_ONLY;
        var timedService = new CancelStreamTaskService(taskManager, storeClient(resolver), resolver, threadPool, now::get);
        for (long notExpiredAt : List.of(0L, expiration.toEpochMilli() - 1, expiration.toEpochMilli())) {
            now.set(notExpiredAt);
            PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
            timedService.cancelStream(id, security, response);
            assertThat("at [" + notExpiredAt + "]", response.actionGet(), is(AcknowledgedResponse.TRUE));
        }
        for (long expiredAt : List.of(expiration.toEpochMilli() + 1, Long.MAX_VALUE)) {
            now.set(expiredAt);
            PlainActionFuture<AcknowledgedResponse> response = new PlainActionFuture<>();
            timedService.cancelStream(id, security, response);
            expectThrows(ResourceNotFoundException.class, response::actionGet);
        }
    }

    /** The writer may still be storing the final status after the task ends. */
    public void testRunningStreamWithoutTaskSuggestsRetry() throws IOException {
        StreamId id = unknownStreamId();
        storedStream = runningStream(id, ownerHeaders());
        var e = expectThrows(ElasticsearchStatusException.class, cancelAs("owner", id)::actionGet);
        assertThat(e.status(), is(RestStatus.CONFLICT));
        assertThat(e.getMessage(), equalTo("stream [" + id.encoded() + "] has no final status yet, try again"));
    }

    // ---- helpers ----

    private Client storeClient(ProjectResolver resolver) {
        return new NoOpClient(threadPool, resolver) {
            @Override
            @SuppressWarnings("unchecked") // Each branch returns the response type of the checked action.
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                // The security plugin is absent. Supply only its privilege response; use the real authentication for ownership.
                if (action.equals(HasPrivilegesAction.INSTANCE)) {
                    HasPrivilegesRequest privileges = (HasPrivilegesRequest) request;
                    assertThat(privileges.clusterPrivileges(), arrayContaining("cancel_task"));
                    String user = privileges.username();
                    listener.onResponse((Response) new HasPrivilegesResponse(user, user.equals("operator"), Map.of(), List.of(), Map.of()));
                    return;
                }
                assertThat(action, equalTo(TransportGetAction.TYPE));
                assertEquals(ESQL_ORIGIN, threadPool.getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME));
                readInProjects.add(String.valueOf(threadPool.getThreadContext().getHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER)));
                onRead.run();
                if (readFailure != null) {
                    listener.onFailure(readFailure);
                    return;
                }
                GetRequest get = (GetRequest) request;
                StreamMetadata stored = storedStream;
                if (stored != null) {
                    assertThat(get.id(), equalTo(stored.streamId()));
                }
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

    private boolean cancel(StreamId streamId) {
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        service.cancelTask(streamId, result);
        return result.actionGet();
    }

    private static StreamId unknownStreamId() {
        return StreamId.newStreamId(new TaskId(NODE_ID, randomNonNegativeLong()));
    }

    private static StreamMetadata runningStreamWithoutTask() {
        return runningStream(unknownStreamId());
    }

    private static StreamMetadata runningStream(StreamId streamId) {
        return runningStream(streamId, Map.of());
    }

    private static StreamMetadata runningStream(StreamId streamId, Map<String, String> headers) {
        return StreamMetadata.started(
            streamId.encoded(),
            streamId.taskId(),
            Instant.now().plusSeconds(3600),
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("a", "integer", null)),
            headers,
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
        service.cancelTask(task.streamId(), result);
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
        CancelStreamTaskService multiProject = new CancelStreamTaskService(taskManager, storeClient(resolver), resolver);
        PlainActionFuture<Boolean> result = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            if (project != null) {
                threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, project);
            }
            multiProject.cancelTask(streamId, result);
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
