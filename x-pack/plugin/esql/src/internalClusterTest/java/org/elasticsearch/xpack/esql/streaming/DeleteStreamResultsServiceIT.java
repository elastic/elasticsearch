/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.AbstractProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link DeleteStreamResultsService} against the real stream index and the real {@link TaskManager} of one node. Streams are stored
 * directly and stream tasks are registered by hand; {@code CancelStreamTaskServiceIT} and {@code SystemIndexStreamDeleterIT} test the
 * cancel and the deleter on their own.
 */
public class DeleteStreamResultsServiceIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue SHORT_WAIT = TimeValue.timeValueMillis(300);

    private String nodeName;

    private String nodeId;

    private ThreadPool threadPool;

    private TaskManager taskManager;

    private final List<Runnable> cleanups = new ArrayList<>();

    /** The writers that {@link #scheduleWriter} scheduled and that have not run yet. */
    private final AtomicInteger scheduledWriters = new AtomicInteger();

    @Before
    public void chooseNode() {
        nodeName = randomFrom(internalCluster().getNodeNames());
        nodeId = internalCluster().getInstance(ClusterService.class, nodeName).localNode().getId();
        threadPool = internalCluster().getInstance(ThreadPool.class, nodeName);
        taskManager = internalCluster().getInstance(TransportService.class, nodeName).getTaskManager();
    }

    @After
    public void unregisterTasks() throws Exception {
        // A test that failed before its delete waited for the writer leaves that writer scheduled. It must run before the next test
        // starts, which would be blamed for what it throws.
        assertTrue("a scheduled writer did not run", waitUntil(() -> scheduledWriters.get() == 0));
        cleanups.forEach(Runnable::run);
    }

    // ---- which stream ----

    public void testUnknownIdIsNotFound() {
        assertDeleteIsNotFound(streamId().encoded());
    }

    public void testDeleteBeforeTheStreamIsStoredIsNotFoundAndCanBeRepeated() {
        // The stream task has ended already and the first write of its writer has not arrived: nothing is stored to delete yet.
        StreamId streamId = streamId();
        assertDeleteIsNotFound(streamId.encoded());

        int pages = randomIntBetween(0, 3);
        String id = store(started(streamId), pages, randomFrom(Final.values()));
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, pages);
    }

    public void testStoredStreamIsDeletedWithItsPagesAndASecondDeleteIsNotFound() {
        int pages = randomIntBetween(0, 5);
        String id = storeStream(pages, randomFrom(Final.values()));
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, pages);
        assertDeleteIsNotFound(id);
    }

    // ---- a stream without a stream task ----

    public void testRunningStreamWithoutStreamTaskIsAConflictUnlessForced() {
        // Its writer failed and dropped the final status, or is storing it right now: without a stream task the service cannot tell.
        String id = storeStream(2, null);
        ElasticsearchStatusException e = as(deleteFailure(id), ElasticsearchStatusException.class);
        assertThat(e.status(), is(RestStatus.CONFLICT));
        assertThat("the stream is not tombstoned", metadata(id).expiration().isAfter(Instant.now()), is(true));

        assertThat(delete(service(client(nodeName)), id, true), is(AcknowledgedResponse.TRUE));
        // The page count is stored with the final status, so the pages and the metadata stay for the reaper.
        assertTombstoned(id);
        assertThat(metadata(id).status(), is(StreamMetadata.Status.RUNNING));
        assertThat(pageExists(id, 0), is(true));
        // Readers no longer find it, and neither does another delete, forced or not.
        assertDeleteIsNotFound(id);
    }

    public void testForceDeletesAStreamWithAFinalStatusAsWithoutForce() {
        int pages = randomIntBetween(0, 3);
        String id = storeStream(pages, randomFrom(Final.values()));
        assertThat(delete(service(client(nodeName)), id, true), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, pages);
    }

    public void testExpiredStreamIsNotFoundAndStaysStored() {
        String id = storeStream(1, Final.COMPLETE, Instant.now().minusSeconds(3600));
        // The reader still finds an expired stream, the deleter does not delete it: what is stored is left for the reaper.
        assertDeleteIsNotFound(id);
        assertThat(metadata(id), notNullValue());
        assertThat(pageExists(id, 0), is(true));
    }

    // ---- a stream task that the delete cancels ----

    public void testStreamTaskIsCancelledAndItsWriterIsWaitedFor() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The stream may have completed or failed before the cancel reached it, so the final status is not always CANCELED.
        Final finalStatus = randomFrom(Final.values());
        AtomicBoolean finalStatusStored = new AtomicBoolean();
        writerFinishesAfterCancel(task, () -> {
            indexMetadata(finalStatus.of(metadata(id), 2));
            finalStatusStored.set(true);
        });

        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertThat("the delete waited for the final status", finalStatusStored.get(), is(true));
        assertThat(task.isCancelled(), is(true));
        assertNothingStored(id, 2);
    }

    public void testStreamTaskWhoseMetadataIsNotStoredYetIsCancelledAndWhatTheWriterStoresIsDeleted() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = task.streamId().encoded();
        writerFinishesAfterCancel(task, () -> {
            indexMetadata(started(task.streamId()));
            indexPage(id, 0);
            indexMetadata(metadata(id).canceled(10, 1, 1));
        });

        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    public void testCancelledStreamTaskWithoutWriterIsNotWaitedFor() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        assertThat(task.writerCompletion(), nullValue());
        assertThat(delete(service(client(nodeName), SHORT_WAIT), task.streamId().encoded()), is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
    }

    public void testCancelledStreamTaskWithAFailedWriterIsDeleted() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer failed: it completed without a final status.
        writerFinishesAfterCancel(task, () -> {});
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertTombstoned(id);
    }

    public void testStreamThatAnotherDeleteRemovedWhileWaitingIsAcknowledged() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 0, null);
        writerFinishesAfterCancel(task, () -> removeMetadata(id));
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
    }

    // ---- a stream task that ends on its own before the cancel ----

    public void testStreamTaskThatEndedOnItsOwnBeforeTheCancelHasItsWriterWaitedFor() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        AtomicBoolean finalStatusStored = new AtomicBoolean();
        Client endingTheStream = endsTheStreamWhenTheStatusIsRead(task, () -> {
            indexMetadata(metadata(id).complete(false, 10, 2, 2));
            finalStatusStored.set(true);
        });

        assertThat(delete(service(endingTheStream), id), is(AcknowledgedResponse.TRUE));
        assertThat("the delete waited for the final status", finalStatusStored.get(), is(true));
        assertThat("the stream task had ended, there was nothing to cancel", task.isCancelled(), is(false));
        assertNothingStored(id, 2);
    }

    // ---- the wait for the writer ----

    public void testWaitGivesUpWithARequestTimeoutAndDeletesNothing() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer never finishes.
        startWriter(task);
        Exception e = deleteFailure(service(client(nodeName), SHORT_WAIT), task.streamId().encoded());
        ElasticsearchStatusException elasticsearchStatusException = as(e, ElasticsearchStatusException.class);
        assertThat(elasticsearchStatusException.status(), is(RestStatus.REQUEST_TIMEOUT));
        assertThat(task.isCancelled(), is(true));
        assertThat(metadata(id).status(), is(StreamMetadata.Status.RUNNING));
        assertThat(pageExists(id, 0), is(true));
        // The writer finishes late. A retry finds no stream task and a stream that is final now, and deletes it.
        indexMetadata(metadata(id).canceled(10, 2, 2));
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 2);
    }

    public void testForcedDeleteTombstonesTheStreamWhenTheWaitGivesUp() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 2, null);
        // The writer never finishes.
        startWriter(task);
        assertThat(delete(service(client(nodeName), SHORT_WAIT), id, true), is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
        // What the writer has stored, and what it still stores, is left for the reaper.
        assertTombstoned(id);
        assertThat(metadata(id).status(), is(StreamMetadata.Status.RUNNING));
        assertThat(pageExists(id, 0), is(true));
        assertDeleteIsNotFound(id);
    }

    public void testForcedDeleteIsNotFoundWhenTheWaitGivesUpBeforeTheStreamIsStored() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = task.streamId().encoded();
        // The first write of the writer is still pending when the wait gives up: there is nothing to tombstone yet.
        startWriter(task);
        DeleteStreamResultsService service = service(client(nodeName), SHORT_WAIT);
        assertNotFound(id, safeAwaitFailure(AcknowledgedResponse.class, l -> service.delete(task.streamId(), true, l)));
        assertThat(task.isCancelled(), is(true));
        // The write arrives late and the stream is readable. The delete was not acknowledged, and repeating it tombstones the stream.
        indexMetadata(started(task.streamId()));
        assertThat(delete(service(client(nodeName)), id, true), is(AcknowledgedResponse.TRUE));
        assertTombstoned(id);
    }

    public void testDeleteContinuesInTheContextOfTheCallerAfterTheWriterFinished() throws Exception {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        ThreadContext threadContext = threadPool.getThreadContext();
        String header = "x-test-who";
        // The writer completes on its own thread, in the context of the POST, with the POST's warnings as response headers.
        SubscribableListener<Void> writerCompletion = startWriter(task);
        task.addListener(() -> {
            Thread writer = new Thread(() -> {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    threadContext.putHeader(header, "the POST");
                    indexMetadata(metadata(id).canceled(10, 1, 1));
                    threadContext.addResponseHeader("Warning", "a warning of the POST");
                    writerCompletion.onResponse(null);
                }
            });
            writer.start();
        });
        PlainActionFuture<String> seen = new PlainActionFuture<>();
        PlainActionFuture<Map<String, List<String>>> responseHeaders = new PlainActionFuture<>();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(header, "the caller of the delete");
            service(client(nodeName)).delete(task.streamId(), false, ActionListener.wrap(r -> {
                responseHeaders.onResponse(threadContext.getResponseHeaders());
                seen.onResponse(threadContext.getHeader(header));
            }, seen::onFailure));
        }
        assertThat(seen.get(30, TimeUnit.SECONDS), equalTo("the caller of the delete"));
        assertThat("the warnings of the POST are not for the caller of the delete", responseHeaders.get().get("Warning"), nullValue());
        assertNothingStored(id, 1);
    }

    // ---- projects ----

    public void testStreamTaskOfAnotherProjectIsNotCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTask("another-project");
        assertNotFound(task.streamId().encoded(), inDefaultProject(l -> multiProjectService().delete(task.streamId(), false, l)).failure);
        assertThat(task.isCancelled(), is(false));
    }

    public void testStreamTaskOfTheProjectOfTheRequestIsCancelled() {
        EsqlStreamQueryRequestTask task = registerStreamTask(randomFrom(ProjectId.DEFAULT.id(), null));
        String id = storeStream(task, 1, null);
        writerFinishesAfterCancel(task, () -> indexMetadata(metadata(id).canceled(10, 1, 1)));
        assertThat(inDefaultProject(l -> multiProjectService().delete(task.streamId(), false, l)).response, is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
        assertNothingStored(id, 1);
    }

    public void testStoredStreamIsDeletedInTheProjectOfTheRequest() {
        String id = storeStream(1, Final.COMPLETE);
        StreamId streamId = StreamId.decode(id);
        assertThat(inDefaultProject(l -> multiProjectService().delete(streamId, false, l)).response, is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    // ---- failures ----

    public void testFailedReadIsPassedOnAndNothingIsDeleted() {
        String id = storeStream(2, Final.COMPLETE);
        // A failure keeps its status, so that a rejection is a 429 and not a 500.
        Exception failure = randomBoolean()
            ? new IllegalStateException("simulated failure of the read")
            : new EsRejectedExecutionException("simulated rejection");
        Exception e = deleteFailure(service(failingGets(failure)), id);
        assertThat(e, equalTo(failure));
        assertThat(
            ExceptionsHelper.status(e),
            is(failure instanceof EsRejectedExecutionException ? RestStatus.TOO_MANY_REQUESTS : RestStatus.INTERNAL_SERVER_ERROR)
        );
        assertThat(metadata(id), notNullValue());
        // A retry works.
        assertThat(delete(id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 2);
    }

    public void testFailedReadAfterTheWriterFinishedFailsTheDelete() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = storeStream(task, 1, null);
        AtomicInteger gets = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("simulated failure of the read after the writer finished");
        // The first get is the cancel's, the second is the one after the writer finished.
        Client client = new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE && gets.incrementAndGet() == 2) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        writerFinishesAfterCancel(task, () -> {});
        assertThat(deleteFailure(service(client), task.streamId().encoded()), equalTo(failure));
        assertThat(metadata(id), notNullValue());
    }

    public void testPageFailureWithANotFoundStatusIsPassedOn() {
        String id = storeStream(2, Final.COMPLETE);
        ResourceNotFoundException pageFailure = new ResourceNotFoundException("simulated failure of a page");
        Client failingPages = new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportBulkAction.TYPE) {
                    BulkRequest bulk = (BulkRequest) request;
                    BulkItemResponse[] items = new BulkItemResponse[bulk.requests().size()];
                    for (int i = 0; i < items.length; i++) {
                        DocWriteRequest<?> item = bulk.requests().get(i);
                        items[i] = BulkItemResponse.failure(
                            i,
                            item.opType(),
                            new BulkItemResponse.Failure(item.index(), item.id(), pageFailure)
                        );
                    }
                    // the action is the bulk action, so the response of the listener is a bulk response
                    @SuppressWarnings("unchecked")
                    Response response = (Response) new BulkResponse(items, 1);
                    listener.onResponse(response);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        Exception e = deleteFailure(service(failingPages), id);
        // The stream is tombstoned and its pages are left: that is not the 404 of a stream that is not stored.
        assertThat(e.getMessage(), containsString("failed to delete [2] pages of stream [" + id + "]"));
        assertThat(e.getCause(), sameInstance(pageFailure));
        assertThat(pageExists(id, 0), is(true));
    }

    // ---- helpers: the service ----

    private DeleteStreamResultsService service(Client client) {
        return service(client, TimeValue.timeValueSeconds(30));
    }

    private DeleteStreamResultsService service(Client client, TimeValue writerTimeout) {
        ProjectResolver projectResolver = internalCluster().getInstance(ProjectResolver.class, nodeName);
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            securityOff(),
            client,
            threadPool,
            writerTimeout
        );
    }

    private AcknowledgedResponse delete(String id) {
        return delete(service(client(nodeName)), id, false);
    }

    private AcknowledgedResponse delete(DeleteStreamResultsService service, String id) {
        return delete(service, id, false);
    }

    private AcknowledgedResponse delete(DeleteStreamResultsService service, String id, boolean forceDelete) {
        return safeAwait(l -> service.delete(StreamId.decode(id), forceDelete, l));
    }

    private Exception deleteFailure(String id) {
        return deleteFailure(service(client(nodeName)), id);
    }

    private Exception deleteFailure(DeleteStreamResultsService service, String id) {
        return safeAwaitFailure(AcknowledgedResponse.class, l -> service.delete(StreamId.decode(id), false, l));
    }

    private record Outcome(AcknowledgedResponse response, Exception failure) {}

    /** Runs the delete with the default project in the header of the request, as on a node of several projects. */
    private Outcome inDefaultProject(Consumer<ActionListener<AcknowledgedResponse>> delete) {
        PlainActionFuture<AcknowledgedResponse> result = new PlainActionFuture<>();
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, ProjectId.DEFAULT.id());
            delete.accept(result);
        }
        try {
            return new Outcome(result.get(30, TimeUnit.SECONDS), null);
        } catch (ExecutionException e) {
            return new Outcome(null, (Exception) e.getCause());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The service of a node of several projects. The cluster has one project, so it gets the real resolver class, which reads the project
     * from the request and refuses to enter a project twice, as on such a node.
     */
    private DeleteStreamResultsService multiProjectService() {
        Client nodeClient = client(nodeName);
        ProjectResolver projectResolver = new AbstractProjectResolver(threadPool::getThreadContext) {
            @Override
            protected ProjectId getFallbackProjectId() {
                return ProjectId.DEFAULT;
            }

            @Override
            protected boolean allowAccessToAllProjects(ThreadContext context) {
                return false;
            }
        };
        Client client = new FilterClient(nodeClient.settings(), threadPool, projectResolver, nodeClient) {};
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            securityOff(),
            client,
            threadPool
        );
    }

    /**
     * These tests are about cancelling, waiting for the writer and deleting, so the caller is let through as a user with the
     * {@code cancel_task} privilege, which skips the owner check. The check would read the stored metadata of the stream first, which
     * these tests count and fail. The owner rules are covered by {@code DeleteStreamResultsServiceTests}.
     */
    private StreamSearchSecurity securityOff() {
        return new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadPool.getThreadContext()), client(nodeName)) {
            @Override
            public void currentUserHasCancelTaskPrivilege(Consumer<Boolean> consumer) {
                consumer.accept(true);
            }
        };
    }

    // ---- helpers: stream tasks and their writers ----

    /** Registers a stream task that ends on another thread shortly after it is cancelled, as a real one does. */
    private EsqlStreamQueryRequestTask registerStreamTask() {
        return registerStreamTask(null);
    }

    /** As {@link #registerStreamTask()}, with {@code project} in its project header, or no project header when it is null. */
    private EsqlStreamQueryRequestTask registerStreamTask(@Nullable String project) {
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
                    StreamId.newStreamId(new TaskId(nodeId, id))
                );
            }
        });
        task.addListener(() -> threadPool.generic().execute(() -> taskManager.unregister(task)));
        cleanups.add(() -> {
            if (taskManager.getTask(task.getId()) == task) {
                taskManager.unregister(task);
            }
        });
        return (EsqlStreamQueryRequestTask) task;
    }

    /** What the response listener of the POST does when it creates the writer of the stream. */
    private SubscribableListener<Void> startWriter(EsqlStreamQueryRequestTask task) {
        SubscribableListener<Void> writerCompletion = new SubscribableListener<>();
        task.onWriterCreated(writerCompletion);
        return writerCompletion;
    }

    /** Starts the writer of the stream task: a moment after the task ends, it runs {@code stores} and completes, as the POST's does. */
    private void writerFinishesAfterCancel(EsqlStreamQueryRequestTask task, Runnable stores) {
        SubscribableListener<Void> writerCompletion = startWriter(task);
        task.addListener(() -> scheduleWriter(() -> {
            stores.run();
            writerCompletion.onResponse(null);
        }));
    }

    /** Runs the writer of a stream a moment later on another thread, and lets the teardown wait for it. */
    private void scheduleWriter(Runnable writer) {
        scheduledWriters.incrementAndGet();
        threadPool.schedule(() -> {
            try {
                writer.run();
            } finally {
                scheduledWriters.decrementAndGet();
            }
        }, TimeValue.timeValueMillis(200), threadPool.generic());
    }

    /**
     * A client under which the stream task ends on its own right after the delete found it, when the cancel reads the status. Its writer
     * runs {@code writerDoes} a moment later and completes.
     */
    private Client endsTheStreamWhenTheStatusIsRead(EsqlStreamQueryRequestTask task, Runnable writerDoes) {
        SubscribableListener<Void> writerCompletion = startWriter(task);
        AtomicBoolean ended = new AtomicBoolean();
        return new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE && ended.compareAndSet(false, true)) {
                    taskManager.unregister(task);
                    scheduleWriter(() -> {
                        writerDoes.run();
                        writerCompletion.onResponse(null);
                    });
                }
                super.doExecute(action, request, listener);
            }
        };
    }

    // ---- helpers: clients ----

    /** A client of the node whose gets fail. */
    private Client failingGets(Exception failure) {
        return new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == TransportGetAction.TYPE) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    // ---- helpers: documents of the stream index ----

    private enum Final {
        COMPLETE,
        FAILED,
        CANCELED;

        /** The stream with this final status and that many pages. */
        StreamMetadata of(StreamMetadata started, int pages) {
            return switch (this) {
                case COMPLETE -> started.complete(false, 10, pages, pages);
                case FAILED -> started.failed(10, pages, pages, new RuntimeException("test"));
                case CANCELED -> started.canceled(10, pages, pages);
            };
        }
    }

    private StreamId streamId() {
        return StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong()));
    }

    private static StreamMetadata started(StreamId id) {
        return started(id, Instant.now().plusSeconds(3600));
    }

    private static StreamMetadata started(StreamId id, Instant expiration) {
        return StreamMetadata.started(
            id.encoded(),
            id.taskId(),
            expiration,
            ZoneOffset.UTC,
            List.of(new ColumnInfoImpl("n", "long", null)),
            Map.of(),
            List.of()
        );
    }

    private String storeStream(int pages, Final status) {
        return storeStream(pages, status, Instant.now().plusSeconds(3600));
    }

    private String storeStream(int pages, Final status, Instant expiration) {
        return store(started(streamId(), expiration), pages, status);
    }

    private String storeStream(EsqlStreamQueryRequestTask task, int pages, Final status) {
        return store(started(task.streamId()), pages, status);
    }

    /**
     * Stores a stream as the writer does: the pages, then the metadata, with the final status if there is one. It returns once every
     * copy of the shard, primary and replica, has the stream.
     */
    private String store(StreamMetadata started, int pages, Final status) {
        String id = started.streamId();
        indexMetadata(started);
        for (int seq = 0; seq < pages; seq++) {
            indexPage(id, seq);
        }
        if (status != null) {
            indexMetadata(status.of(started, pages));
        }
        // The first write creates the index, and its replica may not have started yet: wait for it, so every copy has the stream.
        ensureGreen(INDEX);
        return id;
    }

    /** Stores the metadata document of a stream, replacing the one that is there. */
    private void indexMetadata(StreamMetadata metadata) {
        try {
            client().index(StreamMetadataDocument.indexRequest(metadata)).actionGet();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Stores one page of a stream. A delete does not read it, so it holds no rows. */
    private void indexPage(String streamId, int seq) {
        client().index(
            new IndexRequest(INDEX).id(EsqlStreamResultsIndexDescriptor.pageId(streamId, seq))
                .routing(streamId)
                .source(
                    Map.of(
                        EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD,
                        streamId,
                        EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD,
                        seq,
                        EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD,
                        (long) seq,
                        EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD,
                        1
                    )
                )
        ).actionGet();
    }

    /** Removes the metadata document of a stream, as another delete of the stream would. */
    private void removeMetadata(String streamId) {
        client().delete(new DeleteRequest(INDEX).id(streamId).routing(streamId)).actionGet();
    }

    /** The stored metadata of a stream, or {@code null} when there is none. */
    private StreamMetadata metadata(String streamId) {
        GetResponse response = getDocument(streamId, streamId);
        if (response == null || response.isExists() == false) {
            return null;
        }
        try {
            return StreamMetadataDocument.fromSource(response.getSourceAsMap());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean pageExists(String streamId, int seq) {
        GetResponse response = getDocument(streamId, EsqlStreamResultsIndexDescriptor.pageId(streamId, seq));
        return response != null && response.isExists();
    }

    /** A document of the stream index, or {@code null} when the index does not exist. */
    private GetResponse getDocument(String streamId, String documentId) {
        try {
            return client().prepareGet(INDEX, documentId).setRouting(streamId).get();
        } catch (Exception e) {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                return null;
            }
            throw e;
        }
    }

    private void assertNothingStored(String id, int maxPages) {
        assertThat(metadata(id), nullValue());
        for (int seq = 0; seq < maxPages; seq++) {
            assertThat("page " + seq, pageExists(id, seq), is(false));
        }
    }

    /** A running stream that was deleted with force is only tombstoned: it has expired for readers, and what is stored stays. */
    private void assertTombstoned(String id) {
        StreamMetadata stored = metadata(id);
        assertThat(stored, notNullValue());
        assertThat(stored.expiration(), equalTo(Instant.EPOCH));
    }

    private void assertDeleteIsNotFound(String id) {
        assertNotFound(id, deleteFailure(id));
    }

    private static void assertNotFound(String id, Exception e) {
        ResourceNotFoundException resourceNotFoundException = as(e, ResourceNotFoundException.class);
        assertThat(resourceNotFoundException.getMessage(), equalTo(id));
    }
}
