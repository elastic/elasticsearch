/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.http.HttpChannel;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.emptySet;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IncrementalBulkServiceTests extends ESTestCase {

    /**
     * Builds a service whose requests run on {@code threadPool}'s simulated clock. A null
     * {@code requestTimeout} configures the {@link IncrementalBulkService#REQUEST_TIMEOUT} setting to its
     * disabled default.
     *
     * <p>{@code taskManager} is a mock rather than a real {@link TaskManager} because the timeout's effect
     * is delivered through {@code cancelTaskAndDescendants}, which a bare {@code TaskManager} cannot service
     * without a transport-wired {@code TaskCancellationService}. Mocking it lets us verify the cancellation
     * call directly; {@code register()} is stubbed to return a real {@link CancellableTask} so the handler
     * can be constructed and parented. {@code Client} is mocked because these tests only exercise timeout
     * scheduling and never issue a bulk request.
     */
    private static IncrementalBulkService newService(ThreadPool threadPool, TimeValue requestTimeout, TaskManager taskManager) {
        return newService(threadPool, requestTimeout, taskManager, new IndexingPressure(Settings.EMPTY));
    }

    private static IncrementalBulkService newService(
        ThreadPool threadPool,
        TimeValue requestTimeout,
        TaskManager taskManager,
        IndexingPressure indexingPressure
    ) {
        return newService(threadPool, requestTimeout, taskManager, indexingPressure, mock(Client.class));
    }

    private static IncrementalBulkService newService(
        ThreadPool threadPool,
        TimeValue requestTimeout,
        TaskManager taskManager,
        IndexingPressure indexingPressure,
        Client client
    ) {
        Settings.Builder settings = Settings.builder();
        if (requestTimeout != null) {
            settings.put(IncrementalBulkService.REQUEST_TIMEOUT.getKey(), requestTimeout);
        }
        return newService(
            taskManager,
            indexingPressure,
            client,
            threadPool,
            ClusterSettings.createBuiltInClusterSettings(settings.build())
        );
    }

    private static IncrementalBulkService newService(
        TaskManager taskManager,
        IndexingPressure indexingPressure,
        Client client,
        ThreadPool threadPool,
        ClusterSettings clusterSettings
    ) {
        CancellableTask task = new CancellableTask(
            1L,
            IncrementalBulkService.BULK_SESSION_TASK_TYPE,
            IncrementalBulkService.BULK_SESSION_ACTION,
            "",
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        when(taskManager.register(anyString(), anyString(), any())).thenReturn(task);
        when(taskManager.getNodeId()).thenReturn("test-node");

        return new IncrementalBulkService(client, indexingPressure, MeterRegistry.NOOP, taskManager, threadPool, clusterSettings);
    }

    /**
     * The timeout fires on a context that {@link ThreadPool#schedule} preserved from the REST caller, but the
     * {@code internal:admin/tasks/ban} request that cancellation fans out to can never be granted to a user. So
     * {@code cancel} must stash and mark the context as the system context before calling into the
     * {@link TaskManager}, and must restore the caller's context afterwards.
     */
    public void testCancellationRunsInSystemContext() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        ThreadPool threadPool = taskQueue.getThreadPool();
        ThreadContext threadContext = threadPool.getThreadContext();
        TaskManager taskManager = mock(TaskManager.class);

        AtomicBoolean systemContextWhileCancelling = new AtomicBoolean();
        doAnswer(invocation -> {
            systemContextWhileCancelling.set(threadContext.isSystemContext());
            return null;
        }).when(taskManager).cancelTaskAndDescendants(any(), startsWith("request timed out"), eq(false), any());

        IncrementalBulkService service = newService(threadPool, TimeValue.timeValueSeconds(30), taskManager);
        try (var handler = newBulkRequest(service)) {
            assertFalse("the request itself must not run as the system user", threadContext.isSystemContext());

            taskQueue.runAllTasksInTimeOrder();

            assertTrue("cancellation must run as the system user", systemContextWhileCancelling.get());
            assertFalse("the system context must not leak past cancellation", threadContext.isSystemContext());
        }
    }

    public void testTimeoutTriggersCancellation() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        TaskManager taskManager = mock(TaskManager.class);
        IncrementalBulkService service = newService(taskQueue.getThreadPool(), TimeValue.timeValueSeconds(30), taskManager);

        try (var handler = newBulkRequest(service)) {
            assertTrue("a timeout task should be scheduled", taskQueue.hasDeferredTasks());

            taskQueue.runAllTasksInTimeOrder();

            verify(taskManager).cancelTaskAndDescendants(any(), startsWith("request timed out"), eq(false), any());
        }
    }

    public void testNoTimeoutWhenDisabled() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();

        // MINUS_ONE disables the timeout; a sub-millisecond value rounds down to a 0ms delay and must also be
        // treated as disabled rather than scheduling a task that cancels the request immediately.
        for (TimeValue timeout : new TimeValue[] { null, TimeValue.MINUS_ONE, TimeValue.timeValueNanos(500_000) }) {
            IncrementalBulkService service = newService(taskQueue.getThreadPool(), timeout, mock(TaskManager.class));
            try (var handler = newBulkRequest(service)) {
                assertFalse("no timeout task should be scheduled when disabled", taskQueue.hasDeferredTasks());
            }
        }
    }

    public void testCloseCancelsPendingTimeout() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        TaskManager taskManager = mock(TaskManager.class);
        IncrementalBulkService service = newService(taskQueue.getThreadPool(), TimeValue.timeValueSeconds(30), taskManager);

        var handler = newBulkRequest(service);
        assertTrue(taskQueue.hasDeferredTasks());
        handler.close();

        // close() cancelled the scheduled task, so advancing past the deadline must not fire the timeout
        taskQueue.runAllTasksInTimeOrder();
        verify(taskManager, never()).cancelTaskAndDescendants(any(), startsWith("request timed out"), anyBoolean(), any());
    }

    /**
     * The admission check must run before the session task is registered. A node that is over its coordinating
     * limit rejects every incoming request, so registering first and unwinding afterwards would leak a task per
     * rejected request for as long as the overload lasts.
     */
    public void testIndexingPressureRejectionRegistersNoTask() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        ThreadPool threadPool = taskQueue.getThreadPool();
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Task.HEADERS_TO_COPY);
        IndexingPressure indexingPressure = new IndexingPressure(
            Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), ByteSizeValue.ofKb(1)).build()
        );
        IncrementalBulkService service = new IncrementalBulkService(
            mock(Client.class),
            indexingPressure,
            MeterRegistry.NOOP,
            taskManager,
            threadPool,
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder().put(IncrementalBulkService.REQUEST_TIMEOUT.getKey(), TimeValue.timeValueSeconds(30)).build()
            )
        );

        // forceExecution so this operation itself is admitted, leaving the node over its coordinating limit
        try (Releasable ignored = indexingPressure.markCoordinatingOperationStarted(1, ByteSizeValue.ofKb(2).getBytes(), true)) {
            expectThrows(EsRejectedExecutionException.class, () -> newBulkRequest(service));
        }

        assertThat(taskManager.getTasks().values(), empty());
        assertFalse("no timeout task should be scheduled for a rejected request", taskQueue.hasDeferredTasks());
    }

    /**
     * The REST request's context (headers and, with security, the authentication) is retained until the handler closes, which is
     * longer than any single coordinating operation split off for a sub-request. It is therefore reserved once per handler and
     * released with it.
     */
    public void testRequestContextBytesReservedForHandlerLifetime() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        ThreadPool threadPool = taskQueue.getThreadPool();
        ThreadContext threadContext = threadPool.getThreadContext();
        IndexingPressure indexingPressure = new IndexingPressure(Settings.EMPTY);
        // the TaskManager is mocked for the reason given on newService: closing the handler unregisters its task
        IncrementalBulkService service = newService(threadPool, null, mock(TaskManager.class), indexingPressure);

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("large-header", randomAlphaOfLengthBetween(1024, 8192));
            final long requestContextBytes = threadContext.estimatedRequestContextBytes();
            assertThat(requestContextBytes, greaterThan(0L));
            try (IncrementalBulkService.Handler ignored2 = newBulkRequest(service)) {
                assertThat(indexingPressure.stats().getCurrentCoordinatingBytes(), equalTo(requestContextBytes));
            }
        }
        assertThat(indexingPressure.stats().getCurrentCoordinatingBytes(), equalTo(0L));
    }

    public void testRequestContextBytesCanRejectHandlerCreation() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        ThreadPool threadPool = taskQueue.getThreadPool();
        ThreadContext threadContext = threadPool.getThreadContext();
        TaskManager taskManager = new TaskManager(Settings.EMPTY, threadPool, Task.HEADERS_TO_COPY);
        IndexingPressure indexingPressure = new IndexingPressure(
            Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), ByteSizeValue.ofKb(1)).build()
        );
        IncrementalBulkService service = new IncrementalBulkService(
            mock(Client.class),
            indexingPressure,
            MeterRegistry.NOOP,
            taskManager,
            threadPool,
            ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY)
        );

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader("large-header", randomAlphaOfLength(Math.toIntExact(ByteSizeValue.ofKb(2).getBytes())));
            expectThrows(EsRejectedExecutionException.class, () -> newBulkRequest(service));
        }
        assertThat(indexingPressure.stats().getCoordinatingRejections(), equalTo(1L));
        assertThat(indexingPressure.stats().getCurrentCoordinatingBytes(), equalTo(0L));
        assertThat(taskManager.getTasks().values(), empty());
    }

    /**
     * When a later chunk fails as a whole after an earlier chunk succeeded, the final response is the combination of the chunks'
     * responses. Items of the failing chunk that had already failed individually (and were nulled out of the request) must still
     * get a failure entry so that the response keeps one entry per submitted item.
     */
    public void testLaterChunkFailureKeepsEntryForNulledItems() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        Client client = mock(Client.class);
        // split after every chunk so that the first chunk is submitted by addItems
        Settings settings = Settings.builder()
            .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "1b")
            .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1b")
            .build();
        IncrementalBulkService service = new IncrementalBulkService(
            client,
            new IndexingPressure(settings),
            MeterRegistry.NOOP,
            newTaskManager(taskQueue.getThreadPool()),
            taskQueue.getThreadPool(),
            ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY)
        );

        // first batch is successful; any later batch is marked as a failure
        AtomicBoolean first = new AtomicBoolean(false);
        RuntimeException failure = new RuntimeException("bulk failed");
        doAnswer(invocation -> {
            BulkRequest request = invocation.getArgument(0);
            List<DocWriteRequest<?>> requests = request.requests();
            ActionListener<BulkResponse> listener = invocation.getArgument(1);

            if (first.compareAndSet(false, true)) {
                BulkItemResponse[] itemResponses = new BulkItemResponse[requests.size()];
                for (int i = 0; i < requests.size(); i++) {
                    itemResponses[i] = BulkItemResponse.success(i, DocWriteRequest.OpType.INDEX, mock(DocWriteResponse.class));
                }
                listener.onResponse(new BulkResponse(itemResponses, 42L));
            } else {
                // remove all item requests, just as BulkOperation does
                Collections.fill(requests, null);
                listener.onFailure(failure);
            }
            return null;
        }).when(client).bulk(any(), any());

        PlainActionFuture<BulkResponse> future = new PlainActionFuture<>();
        try (var handler = newBulkRequest(service)) {
            handler.addItems(List.of(new IndexRequest("index").id("1").source("{}", XContentType.JSON)), () -> {}, () -> {});
            handler.lastItems(
                List.of(
                    new IndexRequest("index").id("2").source("{}", XContentType.JSON),
                    new IndexRequest("index").id("3").source("{}", XContentType.JSON)
                ),
                () -> {},
                retaining(future)
            );
        }

        BulkResponse response = future.actionGet();
        BulkItemResponse[] items = response.getItems();
        assertThat(items.length, equalTo(3));
        assertFalse(items[0].isFailed());
        assertThat(items[1].getFailure().getId(), equalTo("2"));
        // the causes are retained in their serialized form, so the cause is an equivalent of the original and not the same instance
        assertThat(items[1].getFailure().getCause().getMessage(), containsString("bulk failed"));
        assertThat(items[2].getFailure().getId(), equalTo("3"));
        assertThat(items[2].getFailure().getCause().getMessage(), containsString("bulk failed"));
        assertTrue(response.decRef());
    }

    private static IncrementalBulkService.Handler newBulkRequest(IncrementalBulkService service) {
        return service.newBulkRequest(null, null, null, emptySet(), new FakeRestRequest.FakeHttpChannel(null));
    }

    /**
     * What the responses of the channel retain. The reservation that is created to read it does not add anything.
     */
    private static long retainedBytes(IncrementalBulkService service, HttpChannel channel) {
        return service.newRetainedResponse(channel).retainedBytes();
    }

    /**
     * Acquires a reference to the response, which the caller must release. A response is only valid while the listener is called, as
     * the handler releases its own reference afterwards, and it must not be read after that.
     */
    private static ActionListener<BulkResponse> retaining(ActionListener<BulkResponse> listener) {
        return listener.map(response -> {
            response.mustIncRef();
            return response;
        });
    }

    /**
     * The response of a bulk request is retained until it has been written to the client, which is for as long as the client takes to
     * read it, and long after the handler has been closed and the request's own bytes released. Item failures must therefore be held
     * in their serialized form, and accounted for in what the connection retains until the last reference to the response is released.
     */
    public void testFailuresAreSerializedAndAccountedForUntilResponseIsReleased() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        Client client = mock(Client.class);
        HttpChannel channel = new FakeRestRequest.FakeHttpChannel(null);
        IncrementalBulkService service = new IncrementalBulkService(
            client,
            new IndexingPressure(Settings.EMPTY),
            MeterRegistry.NOOP,
            newTaskManager(taskQueue.getThreadPool()),
            taskQueue.getThreadPool(),
            ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY)
        );

        final int itemCount = between(2, 100);
        final BulkResponse actionResponse = new BulkResponse(randomItems(itemCount, 0), randomNonNegativeLong(), randomNonNegativeLong());
        final String expectedBody = Strings.toString(ChunkedToXContent.wrapAsToXContent(actionResponse));
        doAnswer(invocation -> {
            ActionListener<BulkResponse> listener = invocation.getArgument(1);
            listener.onResponse(actionResponse);
            return null;
        }).when(client).bulk(any(), any());

        // retains the response beyond the call to the listener, as the REST layer does while it writes the response to the channel
        final AtomicReference<BulkResponse> retained = new AtomicReference<>();
        try (var handler = service.newBulkRequest(null, null, null, emptySet(), channel)) {
            handler.lastItems(randomRequests(itemCount, 0), () -> {}, ActionTestUtils.assertNoFailureListener(response -> {
                response.mustIncRef();
                retained.set(response);
            }));
        }

        final BulkResponse response = retained.get();
        assertTrue(response.hasReferences());
        assertThat("failures must stay accounted for after the handler is closed", retainedBytes(service, channel), greaterThan(0L));

        assertTrue(response.hasFailures());
        assertThat(Strings.toString(ChunkedToXContent.wrapAsToXContent(response)), equalTo(expectedBody));
        int i = 0;
        for (BulkItemResponse item : response) {
            final BulkItemResponse expected = actionResponse.getItems()[i++];
            assertThat(item.getItemId(), equalTo(expected.getItemId()));
            assertThat(item.isFailed(), equalTo(expected.isFailed()));
            if (expected.isFailed()) {
                assertThat(item.getFailure(), not(sameInstance(expected.getFailure())));
                // the cause is a stand-in that holds the original serialized, and that unwraps to a copy of it
                assertThat(item.getFailure().getCause(), instanceOf(SerializedException.class));
                assertThat(
                    ExceptionsHelper.unwrapCause(item.getFailure().getCause()),
                    instanceOf(expected.getFailure().getCause().getClass())
                );
                assertThat(item.getFailure().getMessage(), equalTo(expected.getFailure().getMessage()));
                assertThat(item.getFailure().getStatus(), equalTo(expected.getFailure().getStatus()));
                // stack traces are never rendered for an item, and are most of the size of a serialized exception
                for (Throwable t = item.getFailure().getCause(); t != null; t = t.getCause()) {
                    assertThat(t.getStackTrace().length, equalTo(0));
                }
                assertThat(item.getFailure().getId(), equalTo(expected.getFailure().getId()));
                assertThat(item.getFailure().getIndex(), equalTo(expected.getFailure().getIndex()));
                assertThat(item.getFailure().getSeqNo(), equalTo(expected.getFailure().getSeqNo()));
                assertThat(item.getFailure().getTerm(), equalTo(expected.getFailure().getTerm()));
                assertThat(item.getFailure().isAborted(), equalTo(expected.getFailure().isAborted()));
                assertThat(item.getFailure().getFailureStoreStatus(), equalTo(expected.getFailure().getFailureStoreStatus()));
            } else {
                assertThat(item, sameInstance(expected));
            }
        }
        assertThat(i, equalTo(itemCount));

        assertTrue(response.decRef());
        assertThat(retainedBytes(service, channel), equalTo(0L));
        assertThat("a connection that retains nothing is not tracked", service.channelsWithRetainedResponses(), equalTo(0));
    }

    /**
     * The responses of the sub-requests of a streamed bulk are retained while the handler waits for more of the request. Their
     * failures add up in what the connection retains, and are released if the request ends without ever getting a response.
     */
    public void testFailuresOfEachChunkAreAccountedForAndReleasedOnClose() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        Client client = mock(Client.class);
        // split after every chunk so that each one is submitted by addItems
        IndexingPressure indexingPressure = new IndexingPressure(
            Settings.builder()
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "1b")
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1b")
                .build()
        );
        // the TaskManager is mocked for the reason given on newService: closing the handler early cancels its task
        IncrementalBulkService service = newService(taskQueue.getThreadPool(), null, mock(TaskManager.class), indexingPressure, client);

        final int itemsPerChunk = between(2, 20);
        final AtomicInteger chunks = new AtomicInteger();
        doAnswer(invocation -> {
            ActionListener<BulkResponse> listener = invocation.getArgument(1);
            listener.onResponse(new BulkResponse(randomItems(itemsPerChunk, chunks.getAndIncrement() * itemsPerChunk), 1L));
            return null;
        }).when(client).bulk(any(), any());

        final boolean complete = randomBoolean();
        final HttpChannel channel = new FakeRestRequest.FakeHttpChannel(null);
        final AtomicReference<BulkResponse> retained = new AtomicReference<>();
        try (var handler = service.newBulkRequest(null, null, null, emptySet(), channel)) {
            long previous = 0;
            final int chunkCount = between(2, 5);
            for (int chunk = 0; chunk < chunkCount; chunk++) {
                handler.addItems(randomRequests(itemsPerChunk, chunk * itemsPerChunk), () -> {}, () -> {});
                final long current = retainedBytes(service, channel);
                assertThat("each chunk's failures must be accounted for", current, greaterThan(previous));
                previous = current;
            }
            if (complete) {
                handler.lastItems(
                    randomRequests(itemsPerChunk, chunkCount * itemsPerChunk),
                    () -> {},
                    ActionTestUtils.assertNoFailureListener(response -> {
                        response.mustIncRef();
                        retained.set(response);
                    })
                );
                assertThat(retainedBytes(service, channel), greaterThan(previous));
            }
        }

        if (complete) {
            final BulkResponse response = retained.get();
            assertThat(retainedBytes(service, channel), greaterThan(0L));
            final BulkItemResponse[] items = response.getItems();
            assertThat(items.length, equalTo(chunks.get() * itemsPerChunk));
            for (int i = 0; i < items.length; i++) {
                assertThat(items[i].getItemId(), equalTo(i));
            }
            assertTrue(response.decRef());
        }
        assertThat(retainedBytes(service, channel), equalTo(0L));
    }

    /**
     * A connection that keeps accumulating the failures of its bulk requests, which it cannot read until the request is complete, is
     * closed once they retain too much, and what they retained is released when the request ends.
     */
    public void testConnectionIsClosedWhenFailuresRetainTooMuch() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        Client client = mock(Client.class);
        // split after every chunk so that each one is submitted by addItems
        IndexingPressure indexingPressure = new IndexingPressure(
            Settings.builder()
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "1b")
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1b")
                .build()
        );
        // the TaskManager is mocked for the reason given on newService: closing the handler early cancels its task
        ClusterSettings clusterSettings = ClusterSettings.createBuiltInClusterSettings(
            Settings.builder().put(IncrementalBulkService.MAX_RETAINED_RESPONSE_SIZE.getKey(), "-1").build()
        );
        IncrementalBulkService service = newService(
            mock(TaskManager.class),
            indexingPressure,
            client,
            taskQueue.getThreadPool(),
            clusterSettings
        );

        final int itemsPerChunk = between(2, 20);
        final AtomicInteger chunks = new AtomicInteger();
        doAnswer(invocation -> {
            ActionListener<BulkResponse> listener = invocation.getArgument(1);
            listener.onResponse(new BulkResponse(randomItems(itemsPerChunk, chunks.getAndIncrement() * itemsPerChunk), 1L));
            return null;
        }).when(client).bulk(any(), any());

        final AtomicInteger channelCloses = new AtomicInteger();
        final HttpChannel channel = new FakeRestRequest.FakeHttpChannel(null) {
            @Override
            public void close() {
                channelCloses.incrementAndGet();
            }
        };

        try (var handler = service.newBulkRequest(null, null, null, emptySet(), channel)) {
            handler.addItems(randomRequests(itemsPerChunk, 0), () -> {}, () -> {});
            final long retainedByFirstChunk = retainedBytes(service, channel);
            assertThat(retainedByFirstChunk, greaterThan(0L));
            assertThat("without a limit nothing is closed", channelCloses.get(), equalTo(0));

            // what has been retained so far is within the limit, and what the next chunk retains is not. The limit is dynamic.
            clusterSettings.applySettings(
                Settings.builder()
                    .put(IncrementalBulkService.MAX_RETAINED_RESPONSE_SIZE.getKey(), ByteSizeValue.ofBytes(retainedByFirstChunk))
                    .build()
            );
            handler.addItems(randomRequests(itemsPerChunk, itemsPerChunk), () -> {}, () -> {});
            assertThat(channelCloses.get(), equalTo(1));
            assertThat(retainedBytes(service, channel), greaterThan(retainedByFirstChunk));

            handler.addItems(randomRequests(itemsPerChunk, 2 * itemsPerChunk), () -> {}, () -> {});
            assertThat("the connection is only closed once", channelCloses.get(), equalTo(1));
        }
        assertThat("what the request retained is released once it ends", retainedBytes(service, channel), equalTo(0L));
        assertThat("a connection that retains nothing is not tracked", service.channelsWithRetainedResponses(), equalTo(0));
    }

    /**
     * The limit is per connection: what one connection retains neither counts against another one, nor closes it.
     */
    public void testRetainedResponsesAreAccountedPerConnection() {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        Client client = mock(Client.class);
        IndexingPressure indexingPressure = new IndexingPressure(
            Settings.builder()
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "1b")
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1b")
                .build()
        );
        ClusterSettings clusterSettings = ClusterSettings.createBuiltInClusterSettings(
            Settings.builder().put(IncrementalBulkService.MAX_RETAINED_RESPONSE_SIZE.getKey(), "-1").build()
        );
        IncrementalBulkService service = newService(
            mock(TaskManager.class),
            indexingPressure,
            client,
            taskQueue.getThreadPool(),
            clusterSettings
        );
        // every chunk gets the same response, so that every chunk retains the same
        final int itemsPerChunk = between(2, 20);
        final BulkResponse chunkResponse = new BulkResponse(randomItems(itemsPerChunk, 0), 1L);
        doAnswer(invocation -> {
            ActionListener<BulkResponse> listener = invocation.getArgument(1);
            listener.onResponse(chunkResponse);
            return null;
        }).when(client).bulk(any(), any());

        final AtomicInteger firstCloses = new AtomicInteger();
        final HttpChannel first = new FakeRestRequest.FakeHttpChannel(null) {
            @Override
            public void close() {
                firstCloses.incrementAndGet();
            }
        };
        final AtomicInteger secondCloses = new AtomicInteger();
        final HttpChannel second = new FakeRestRequest.FakeHttpChannel(null) {
            @Override
            public void close() {
                secondCloses.incrementAndGet();
            }
        };

        try (
            var firstHandler = service.newBulkRequest(null, null, null, emptySet(), first);
            var secondHandler = service.newBulkRequest(null, null, null, emptySet(), second)
        ) {
            firstHandler.addItems(randomRequests(itemsPerChunk, 0), () -> {}, () -> {});
            secondHandler.addItems(randomRequests(itemsPerChunk, 0), () -> {}, () -> {});
            assertThat(service.channelsWithRetainedResponses(), equalTo(2));
            final long chunkBytes = retainedBytes(service, first);
            assertThat(chunkBytes, greaterThan(0L));
            assertThat(retainedBytes(service, second), equalTo(chunkBytes));

            // a limit that one chunk is within, and two of them are not, and that the two connections together are over
            clusterSettings.applySettings(
                Settings.builder()
                    .put(IncrementalBulkService.MAX_RETAINED_RESPONSE_SIZE.getKey(), ByteSizeValue.ofBytes(chunkBytes))
                    .build()
            );

            firstHandler.addItems(randomRequests(itemsPerChunk, 0), () -> {}, () -> {});
            assertThat(firstCloses.get(), equalTo(1));
            assertThat(secondCloses.get(), equalTo(0));
        }
        assertThat(service.channelsWithRetainedResponses(), equalTo(0));
    }

    /**
     * Adding to the accounting of a response while it is released must not lose what is added: whatever the interleaving, once every
     * response has been released the connection retains nothing, and is no longer tracked.
     */
    public void testConcurrentAddAndReleaseOfRetainedResponsesLeavesNothingRetained() throws Exception {
        DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
        IncrementalBulkService service = newService(
            mock(TaskManager.class),
            new IndexingPressure(Settings.EMPTY),
            mock(Client.class),
            taskQueue.getThreadPool(),
            ClusterSettings.createBuiltInClusterSettings(
                Settings.builder().put(IncrementalBulkService.MAX_RETAINED_RESPONSE_SIZE.getKey(), "-1").build()
            )
        );
        final HttpChannel channel = new FakeRestRequest.FakeHttpChannel(null);

        final int threads = between(2, 8);
        final int rounds = between(100, 1000);
        final CyclicBarrier barrier = new CyclicBarrier(threads);
        final List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final Thread worker = new Thread(() -> {
                safeAwait(barrier);
                for (int round = 0; round < rounds; round++) {
                    final IncrementalBulkService.RetainedBytesPerResponse response = service.newRetainedResponse(channel);
                    // adds and the release race with each other, as each is done on a thread of its own
                    final Thread adder = new Thread(() -> {
                        for (int i = 0; i < 3; i++) {
                            response.addAndMaybeCloseChannel(10 + i);
                        }
                    });
                    adder.start();
                    response.close();
                    try {
                        adder.join();
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    // a release is idempotent
                    response.close();
                }
            });
            workers.add(worker);
            worker.start();
        }
        for (Thread worker : workers) {
            worker.join();
        }

        assertThat(retainedBytes(service, channel), equalTo(0L));
        assertThat(service.channelsWithRetainedResponses(), equalTo(0));
    }

    /**
     * Item responses where every other item, starting with the first, is a failure: either a version conflict, which has no stack
     * trace, or a parsing failure, which has a stack trace and a cause.
     */
    private static BulkItemResponse[] randomItems(int count, int firstItemId) {
        final ShardId shardId = new ShardId("index", randomUUID(), 0);
        final BulkItemResponse[] items = new BulkItemResponse[count];
        for (int i = 0; i < count; i++) {
            final int itemId = firstItemId + i;
            final String id = Integer.toString(itemId);
            if (i % 2 == 0) {
                items[i] = BulkItemResponse.failure(
                    itemId,
                    DocWriteRequest.OpType.CREATE,
                    new BulkItemResponse.Failure(
                        "index",
                        id,
                        randomBoolean()
                            ? new VersionConflictEngineException(shardId, id, "document already exists (current version [1])")
                            : new DocumentParsingException(
                                XContentLocation.UNKNOWN,
                                "failed to parse [" + id + "]",
                                new IllegalArgumentException("malformed value")
                            ),
                        randomNonNegativeLong(),
                        randomNonNegativeLong(),
                        randomBoolean(),
                        randomFrom(IndexDocFailureStoreStatus.values())
                    )
                );
            } else {
                items[i] = BulkItemResponse.success(
                    itemId,
                    DocWriteRequest.OpType.CREATE,
                    new IndexResponse(shardId, id, itemId, 1, 1, true)
                );
            }
        }
        return items;
    }

    private static List<DocWriteRequest<?>> randomRequests(int count, int firstItemId) {
        final List<DocWriteRequest<?>> requests = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            requests.add(new IndexRequest("index").id(Integer.toString(firstItemId + i)).create(true).source("{}", XContentType.JSON));
        }
        return requests;
    }

    private static TaskManager newTaskManager(ThreadPool threadPool) {
        return new TaskManager(Settings.EMPTY, threadPool, Task.HEADERS_TO_COPY);
    }
}
