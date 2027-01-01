/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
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
import org.elasticsearch.core.CheckedRunnable;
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
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.user.User;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link DeleteStreamResultsService} against the real stream index and the real {@link TaskManager} of one node. Streams are stored
 * directly and stream tasks are registered by hand; {@code CancelStreamTaskServiceIT} and {@code SystemIndexStreamDeleterIT} test the
 * cancel and the deleter on their own.
 * <p>
 * Most tests let the caller through as a user with the {@code cancel_task} privilege, see {@link #callerWithCancelTaskPrivilege()},
 * which skips the owner check. The tests of the owner check use the real {@link StreamSearchSecurity}.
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
        AbstractStoredStreamIntegTestCase.stopMaintenanceServices();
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

    // ---- the owner check, for a caller without the cancel_task privilege: a stored stream ----

    public void testOwnerDeletesTheirStoredStream() {
        Authentication owner = user("owner");
        int pages = randomIntBetween(0, 3);
        String id = store(started(streamId(), headersOf(owner)), pages, randomFrom(Final.values()));
        assertThat(deleteAs(owner, id).response, is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, pages);
    }

    public void testStoredStreamOfAnotherUserIsNotFoundAndStaysStored() {
        Authentication owner = user("owner");
        String id = store(started(streamId(), headersOf(owner)), 1, Final.COMPLETE);
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        assertNotFound(id, deleteAs(user("other"), ownerCheckingService(recording(requests)), id).failure);
        assertThat("only the read of the check", requests, contains(TransportGetAction.TYPE.name()));
        assertStillStored(id);
        // Its owner still finds it.
        assertThat(deleteAs(owner, id).response, is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    public void testStreamThatIsNotStoredIsNotFoundForACallerThatIsNotItsOwner() {
        String id = streamId().encoded();
        assertNotFound(id, deleteAs(user("other"), id).failure);
    }

    public void testStreamStoredWithSecurityOffIsDeletedByACallerThatIsNotAuthenticated() {
        String id = storeStream(2, Final.COMPLETE);
        assertThat(delete(ownerCheckingService(), id), is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 2);
    }

    public void testStoredStreamWithAnOwnerIsNotFoundForACallerThatIsNotAuthenticated() {
        String id = store(started(streamId(), headersOf(user("owner"))), 1, Final.COMPLETE);
        assertNotFound(id, deleteFailure(ownerCheckingService(), id));
        assertStillStored(id);
    }

    public void testExpiredStoredStreamIsNotFoundForItsOwnerAndForAnotherUser() {
        Authentication owner = user("owner");
        String id = store(started(streamId(), Instant.now().minusSeconds(3600), headersOf(owner)), 1, Final.COMPLETE);
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        DeleteStreamResultsService service = ownerCheckingService(recording(requests));
        assertNotFound(id, deleteAs(user("other"), service, id).failure);
        assertThat("refused by the check: only its read", requests, contains(TransportGetAction.TYPE.name()));

        requests.clear();
        // The owner passes the check, which does not look at the expiry, and the deleter then reads the stream and finds it expired.
        assertNotFound(id, deleteAs(owner, service, id).failure);
        assertThat(requests, contains(TransportGetAction.TYPE.name(), TransportGetAction.TYPE.name()));
        assertThat(metadata(id), notNullValue());
        assertThat(pageExists(id, 0), is(true));
    }

    // ---- the owner check: a stream task on this node ----

    public void testOwnerStopsAndDeletesTheirRunningStream() {
        Authentication owner = user("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask();
        task.setOriginHeaders(headersOf(owner));
        String id = store(started(task.streamId(), headersOf(owner)), 1, null);
        writerFinishesAfterCancel(task, () -> indexMetadata(metadata(id).canceled(10, 1, 1)));
        assertThat(deleteAs(owner, id).response, is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
        assertNothingStored(id, 1);
    }

    public void testRunningStreamOfAnotherUserIsNotFoundAndKeepsRunning() {
        Authentication owner = user("owner");
        EsqlStreamQueryRequestTask task = registerStreamTask();
        task.setOriginHeaders(headersOf(owner));
        String id = store(started(task.streamId(), headersOf(owner)), 1, null);
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        DeleteStreamResultsService service = ownerCheckingService(recording(requests));
        // also a caller that is not authenticated: a stream with an owner is not theirs
        Outcome outcome = randomBoolean() ? deleteAs(user("other"), service, id) : new Outcome(null, deleteFailure(service, id));
        assertNotFound(id, outcome.failure);
        assertThat("nothing was read, cancelled or deleted", requests, empty());
        assertThat(task.isCancelled(), is(false));
        assertThat(metadata(id).status(), is(StreamMetadata.Status.RUNNING));
        assertStillStored(id);
    }

    public void testStreamTaskWithoutOriginHeadersHasNoOwner() {
        // The stream POST sets the headers right after it registers the task: until then nobody but a privileged caller may delete.
        EsqlStreamQueryRequestTask task = registerStreamTask();
        String id = task.streamId().encoded();
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        assertNotFound(id, deleteAs(user("anyone"), ownerCheckingService(recording(requests)), id).failure);
        assertThat(requests, empty());
        assertThat(task.isCancelled(), is(false));
    }

    public void testRunningStreamStartedWithSecurityOffIsStoppedByACallerThatIsNotAuthenticated() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        task.setOriginHeaders(Map.of());
        assertThat(delete(ownerCheckingService(), task.streamId().encoded()), is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
    }

    // ---- the cancel_task privilege ----

    public void testCancelTaskPrivilegeDeletesTheStoredStreamOfAnotherUser() {
        String id = store(started(streamId(), headersOf(user("owner"))), 1, Final.COMPLETE);
        assertThat(deleteAs(user("admin"), service(client(nodeName)), id).response, is(AcknowledgedResponse.TRUE));
        assertNothingStored(id, 1);
    }

    public void testCancelTaskPrivilegeStopsTheRunningStreamOfAnotherUser() {
        EsqlStreamQueryRequestTask task = registerStreamTask();
        task.setOriginHeaders(headersOf(user("owner")));
        String id = task.streamId().encoded();
        assertThat(deleteAs(user("admin"), service(client(nodeName)), id).response, is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
    }

    public void testFailedPrivilegeLookupCountsAsNoPrivilege() {
        Authentication owner = user("owner");
        Client failingLookup = new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == HasPrivilegesAction.INSTANCE) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the privilege lookup"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
        String id = store(started(streamId(), headersOf(owner)), 1, Final.COMPLETE);
        assertNotFound(id, deleteAs(user("admin"), ownerCheckingService(failingLookup), id).failure);
        assertStillStored(id);
        assertThat(
            "the owner may delete",
            deleteAs(owner, ownerCheckingService(failingLookup), id).response,
            is(AcknowledgedResponse.TRUE)
        );
        assertNothingStored(id, 1);
    }

    // ---- a check that fails is the same 404 as a stream that is not stored, whoever asks ----

    public void testStoredStreamWithAnUnknownStatusIsNotFoundForAnyCaller() throws IOException {
        Authentication owner = user("owner");
        StreamMetadata stream = started(streamId(), headersOf(owner)).complete(false, 10, 0, 0);
        String id = stream.streamId();
        // as a newer node may have stored it
        IndexRequest request = StreamMetadataDocument.indexRequest(stream);
        Map<String, Object> source = new HashMap<>(request.sourceAsMap());
        source.put(EsqlStreamResultsIndexDescriptor.STREAM_STATUS, "STATUS_OF_A_NEWER_NODE");
        client().index(request.source(source)).actionGet();
        ensureGreen(INDEX);

        assertNotFound(id, deleteAs(randomBoolean() ? owner : user("other"), id).failure);
        assertThat("the stream stays stored", getDocument(id, id).isExists(), is(true));
    }

    public void testFailedReadOfTheOwnerCheckIsNotFoundForAnyCaller() {
        Authentication owner = user("owner");
        String id = store(started(streamId(), headersOf(owner)), 1, Final.COMPLETE);
        // not a 404: a server that is overloaded, or one that failed
        Exception failure = randomBoolean()
            ? new EsRejectedExecutionException("simulated rejection")
            : new IllegalStateException("simulated failure of the read");
        DeleteStreamResultsService service = ownerCheckingService(failingGets(failure));
        assertNotFound(id, deleteAs(randomBoolean() ? owner : user("other"), service, id).failure);
        assertStillStored(id);
    }

    // ---- the stream task is looked up in the callback of the privilege lookup ----

    public void testStreamTaskOfTheProjectOfTheRequestIsFoundWhenThePrivilegeLookupAnswersOnAnotherThread() {
        EsqlStreamQueryRequestTask task = registerStreamTask(randomFrom(ProjectId.DEFAULT.id(), null));
        task.setOriginHeaders(Map.of());
        DeleteStreamResultsService service = multiProjectService(noPrivilegeAnsweredOnAnotherThread());
        assertThat(inDefaultProject(l -> service.delete(task.streamId(), false, l)).response, is(AcknowledgedResponse.TRUE));
        assertThat(task.isCancelled(), is(true));
    }

    public void testStreamTaskOfAnotherProjectIsNotFoundWhenThePrivilegeLookupAnswersOnAnotherThread() {
        EsqlStreamQueryRequestTask task = registerStreamTask("another-project");
        task.setOriginHeaders(Map.of());
        DeleteStreamResultsService service = multiProjectService(noPrivilegeAnsweredOnAnotherThread());
        // no task in the project of the request, and nothing stored: not found, and the task of the other project is left alone
        assertNotFound(task.streamId().encoded(), inDefaultProject(l -> service.delete(task.streamId(), false, l)).failure);
        assertThat(task.isCancelled(), is(false));
    }

    public void testFailureInTheCallbackOfThePrivilegeLookupFailsTheDeleteOnce() {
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
        EsqlStreamQueryRequestTask task = registerStreamTask();
        task.setOriginHeaders(Map.of());
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        Client client = recording(requests);
        DeleteStreamResultsService service = new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, resolver),
            randomBoolean() ? callerWithCancelTaskPrivilege() : new StreamSearchSecurity(securityContext(), client),
            client,
            threadPool
        );
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger acknowledged = new AtomicInteger();
        service.delete(task.streamId(), randomBoolean(), ActionListener.wrap(r -> acknowledged.incrementAndGet(), failures::add));
        assertThat(acknowledged.get(), equalTo(0));
        assertThat("the delete fails once, with the failure of the callback", failures, contains(sameInstance(noProject)));
        assertThat("nothing was cancelled", task.isCancelled(), is(false));
        assertThat("nothing was read or deleted", requests, empty());
    }

    // ---- helpers: the owner check, in the order the tests above call them ----

    private static Authentication user(String name) {
        return Authentication.newRealmAuthentication(new User(name, "role"), new Authentication.RealmRef("realm", "file", "node"));
    }

    private Map<String, String> headersOf(Authentication user) {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        try {
            user.writeToContext(context);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return ClientHelper.getPersistableSafeSecurityHeaders(
            context,
            internalCluster().getInstance(ClusterService.class, nodeName).state()
        );
    }

    private static StreamMetadata started(StreamId id, Map<String, String> headers) {
        return started(id, Instant.now().plusSeconds(3600), headers);
    }

    private Outcome deleteAs(Authentication caller, String id) {
        return deleteAs(caller, ownerCheckingService(), id);
    }

    private DeleteStreamResultsService ownerCheckingService() {
        return ownerCheckingService(client(nodeName));
    }

    private DeleteStreamResultsService ownerCheckingService(Client client) {
        ProjectResolver projectResolver = internalCluster().getInstance(ProjectResolver.class, nodeName);
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            new StreamSearchSecurity(securityContext(), client),
            client,
            threadPool
        );
    }

    private SecurityContext securityContext() {
        return new SecurityContext(Settings.EMPTY, threadPool.getThreadContext());
    }

    private Outcome deleteAs(Authentication caller, DeleteStreamResultsService service, String id) {
        return inContext(threadContext -> {
            try {
                caller.writeToContext(threadContext);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, l -> service.delete(StreamId.decode(id), false, l));
    }

    private Outcome inContext(Consumer<ThreadContext> request, Consumer<ActionListener<AcknowledgedResponse>> delete) {
        PlainActionFuture<AcknowledgedResponse> result = new PlainActionFuture<>();
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            request.accept(threadContext);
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

    private Client recording(List<String> requests) {
        return new FilterClient(client(nodeName)) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action != HasPrivilegesAction.INSTANCE) {
                    requests.add(action.name());
                }
                super.doExecute(action, request, listener);
            }
        };
    }

    private void assertStillStored(String id) {
        assertThat("the stream is not tombstoned", metadata(id).expiration().isAfter(Instant.now()), is(true));
        assertThat(pageExists(id, 0), is(true));
    }

    private StreamSearchSecurity noPrivilegeAnsweredOnAnotherThread() {
        return new StreamSearchSecurity(securityContext(), client(nodeName)) {
            @Override
            public void currentUserHasCancelTaskPrivilege(Consumer<Boolean> consumer) {
                threadPool.generic().execute(() -> consumer.accept(false));
            }
        };
    }

    /**
     * Most tests are about cancelling, waiting for the writer and deleting, so the caller is let through as a user with the
     * {@code cancel_task} privilege, which skips the owner check. With the check they would fail: their stream tasks have no origin
     * headers, so no caller owns them, and for a stream without a stream task the check reads the stored metadata first, which turns a
     * failed read into a {@code 404}.
     */
    private StreamSearchSecurity callerWithCancelTaskPrivilege() {
        return new StreamSearchSecurity(securityContext(), client(nodeName)) {
            @Override
            public void currentUserHasCancelTaskPrivilege(Consumer<Boolean> consumer) {
                consumer.accept(true);
            }
        };
    }

    // ---- helpers: the service ----

    private DeleteStreamResultsService service(Client client) {
        return service(client, TimeValue.timeValueSeconds(30));
    }

    private DeleteStreamResultsService service(Client client, TimeValue writerTimeout) {
        ProjectResolver projectResolver = internalCluster().getInstance(ProjectResolver.class, nodeName);
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            callerWithCancelTaskPrivilege(),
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
        return inContext(threadContext -> threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, ProjectId.DEFAULT.id()), delete);
    }

    /**
     * The service of a node of several projects. The cluster has one project, so it gets the real resolver class, which reads the project
     * from the request and refuses to enter a project twice, as on such a node. It fails without the project header, so a lookup that
     * runs without the context of the request is noticed.
     */
    private DeleteStreamResultsService multiProjectService() {
        return multiProjectService(callerWithCancelTaskPrivilege());
    }

    private DeleteStreamResultsService multiProjectService(StreamSearchSecurity security) {
        Client nodeClient = client(nodeName);
        ProjectResolver projectResolver = new AbstractProjectResolver(threadPool::getThreadContext) {
            @Override
            protected ProjectId getFallbackProjectId() {
                // every request of these tests names its project: without the header, the context of the request was lost
                throw new IllegalStateException("no project header in the context of the request");
            }

            @Override
            protected boolean allowAccessToAllProjects(ThreadContext context) {
                return false;
            }
        };
        Client client = new FilterClient(nodeClient.settings(), threadPool, projectResolver, nodeClient) {};
        return new DeleteStreamResultsService(
            new CancelStreamTaskService(taskManager, client, projectResolver),
            security,
            client,
            threadPool
        );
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
        return started(id, expiration, Map.of());
    }

    private static StreamMetadata started(StreamId id, Instant expiration, Map<String, String> headers) {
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
