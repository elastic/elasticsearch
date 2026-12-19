/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchTask;
import org.elasticsearch.index.reindex.PaginatedSearchFailure;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.index.reindex.RemoteInfo;
import org.elasticsearch.index.reindex.ResumeBulkByPaginatedSearchRequest;
import org.elasticsearch.index.reindex.ResumeBulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.ResumeInfo;
import org.elasticsearch.index.reindex.ResumeReindexAction;
import org.elasticsearch.index.reindex.TaskRelocatedException;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.slice.SliceBuilder;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.tasks.TaskResult;
import org.elasticsearch.tasks.TaskResultsService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Consumer;

import static java.util.Collections.emptyMap;
import static org.apache.logging.log4j.Level.INFO;
import static org.apache.logging.log4j.Level.WARN;
import static org.elasticsearch.common.util.concurrent.EsExecutors.DIRECT_EXECUTOR_SERVICE;
import static org.elasticsearch.core.TimeValue.timeValueMillis;
import static org.elasticsearch.rest.RestStatus.INTERNAL_SERVER_ERROR;
import static org.elasticsearch.rest.RestStatus.TOO_MANY_REQUESTS;
import static org.elasticsearch.test.ActionListenerUtils.neverCalledListener;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@SuppressForbidden(reason = "use a http server")
public class ReindexerTests extends ESTestCase {

    // --- wrapWithMetrics tests ---

    public void testWrapWithMetricsSuccess() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        verify(listener).onResponse(response);
        // relocated boolean is driven by task.isRelocatedTask(); existing helpers use a random origin so accept any value here
        verify(metrics).recordSuccess(eq(false), any(), anyBoolean());
        verify(metrics, never()).recordFailure(anyBoolean(), any(), anyBoolean(), any());
        verify(metrics).recordTookTime(anyLong(), eq(false), any(), anyBoolean());
    }

    public void testWrapWithMetricsFailure() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        Exception exception = new Exception("random failure");
        wrapped.onFailure(exception);

        verify(listener).onFailure(exception);
        verify(metrics, never()).recordSuccess(anyBoolean(), any(), anyBoolean());
        verify(metrics).recordFailure(eq(false), any(), anyBoolean(), eq(exception));
        verify(metrics).recordTookTime(anyLong(), eq(false), any(), anyBoolean());
    }

    public void testWrapWithMetricsBulkFailure() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        Exception exception = new Exception("random failure");
        Exception anotherException = new Exception("another failure");
        BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(
            List.of(new BulkItemResponse.Failure("0", "0", exception), new BulkItemResponse.Failure("1", "1", anotherException)),
            null
        );
        wrapped.onResponse(response);

        verify(listener).onResponse(response);
        verify(metrics, never()).recordSuccess(anyBoolean(), any(), anyBoolean());
        verify(metrics).recordFailure(eq(false), any(), anyBoolean(), eq(exception));
        verify(metrics).recordTookTime(anyLong(), eq(false), any(), anyBoolean());
    }

    public void testWrapWithMetricsSearchFailure() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        Exception exception = new Exception("random failure");
        Exception anotherException = new Exception("another failure");
        BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(
            null,
            List.of(new PaginatedSearchFailure(exception), new PaginatedSearchFailure(anotherException))
        );
        wrapped.onResponse(response);

        verify(listener).onResponse(response);
        verify(metrics, never()).recordSuccess(anyBoolean(), any(), anyBoolean());
        verify(metrics).recordFailure(eq(false), any(), anyBoolean(), eq(exception));
        verify(metrics).recordTookTime(anyLong(), eq(false), any(), anyBoolean());
    }

    public void testWrapWithMetricsSkipsSliceWorker() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createSliceWorkerTask();

        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        assertSame(listener, wrapped);
        verifyNoMoreInteractions(metrics);
    }

    public void testWrapWithMetricsWrapsLeader() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createLeaderTask();

        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        assertNotSame(listener, wrapped);

        BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        verify(metrics).recordSuccess(eq(false), any(), anyBoolean());
        verify(metrics).recordTookTime(anyLong(), eq(false), any(), anyBoolean());
    }

    public void testWrapWithMetricsSkipsMetricsWhenRelocating() {
        ReindexMetrics metrics = mock();
        ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();

        var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest());

        BulkByPaginatedSearchResponse response = reindexResponseWithResumeInfo();
        wrapped.onResponse(response);

        verify(listener).onResponse(response);
        verifyNoMoreInteractions(metrics);
    }

    public void testWrapWithMetricsRecordsDurationFromRelocationOrigin() {
        final long taskStartTimeMillis = TimeUnit.SECONDS.toMillis(randomLongBetween(0, 100));
        final long currentTimeMillis = taskStartTimeMillis + TimeUnit.SECONDS.toMillis(randomIntBetween(0, 100));
        final long expectedElapsedSeconds = TimeUnit.MILLISECONDS.toSeconds(currentTimeMillis - taskStartTimeMillis);

        final ReindexMetrics metrics = mock();
        final ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        final ResumeInfo.RelocationOrigin origin = new ResumeInfo.RelocationOrigin(randomTaskId(), taskStartTimeMillis);
        final BulkByPaginatedSearchTask task = nonSlicedWorkerTaskWithOrigin(origin);

        final var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest(), () -> currentTimeMillis);

        final BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        final ArgumentCaptor<Long> captor = ArgumentCaptor.forClass(Long.class);
        // origin set => task.isRelocatedTask() is true, so relocated=true must propagate
        verify(metrics).recordTookTime(captor.capture(), eq(false), any(), eq(true));
        assertThat(captor.getValue(), equalTo(expectedElapsedSeconds));
    }

    public void testWrapWithMetricsRecordsDurationForNewTask() {
        final ReindexMetrics metrics = mock();
        final ActionListener<BulkByPaginatedSearchResponse> listener = spy(ActionListener.noop());
        final BulkByPaginatedSearchTask task = nonSlicedWorkerTaskWithOrigin(null);
        final long taskStartTime = task.getStartTime();
        final long currentTimeMillis = taskStartTime + TimeUnit.SECONDS.toMillis(randomIntBetween(0, 100));
        final long expectedElapsedSeconds = TimeUnit.MILLISECONDS.toSeconds(currentTimeMillis - taskStartTime);

        final var wrapped = Reindexer.wrapWithMetrics(listener, metrics, task, reindexRequest(), () -> currentTimeMillis);

        final BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        final ArgumentCaptor<Long> captor = ArgumentCaptor.forClass(Long.class);
        // origin null => task.isRelocatedTask() is false, so relocated=false must propagate
        verify(metrics).recordTookTime(captor.capture(), eq(false), any(), eq(false));
        assertThat(captor.getValue(), equalTo(expectedElapsedSeconds));
    }

    // listenerWithRelocations tests

    public void testListenerWithRelocationsPassesThroughForWorkerWithLeaderParent() {
        final long parentTaskId = 99;
        final BulkByPaginatedSearchTask leaderTask = new BulkByPaginatedSearchTask(
            new TaskId(randomAlphaOfLength(10), parentTaskId),
            "test_type",
            "test_action",
            "test",
            TaskId.EMPTY_TASK_ID,
            Collections.emptyMap(),
            true,
            randomOrigin()
        );
        leaderTask.setWorkerCount(2, Float.POSITIVE_INFINITY);

        final TaskManager taskManager = mock(TaskManager.class);
        when(taskManager.getCancellableTasks()).thenReturn(Map.of(parentTaskId, leaderTask));
        final TransportService transportService = mock(TransportService.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);

        final Reindexer reindexer = reindexerWithRelocation(mock(ClusterService.class), transportService);
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(new TaskId("node", parentTaskId));
        task.setWorker(Float.POSITIVE_INFINITY, null);

        final ActionListener<BulkByPaginatedSearchResponse> original = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            neverCalledListener(),
            original
        );

        assertSame(original, wrapped);
        verifyNoMoreInteractions(original);
    }

    public void testListenerWithRelocationsPassesThroughWhenNoRelocationRequested() {
        final Reindexer reindexer = reindexerWithRelocation();
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        // do NOT call task.requestRelocation()

        final ActionListener<BulkByPaginatedSearchResponse> original = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            neverCalledListener(),
            original
        );

        final BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        verify(original).onResponse(response);
        verify(original).delegateFailureAndWrap(any());
        verifyNoMoreInteractions(original);
    }

    public void testListenerWithRelocationsPassesThroughWhenNoResumeInfo() {
        final Reindexer reindexer = reindexerWithRelocation();
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final ActionListener<BulkByPaginatedSearchResponse> original = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            neverCalledListener(),
            original
        );

        // response without ResumeInfo
        final BulkByPaginatedSearchResponse response = reindexResponseWithBulkAndSearchFailures(null, null);
        wrapped.onResponse(response);

        verify(original).onResponse(response);
        verify(original).delegateFailureAndWrap(any());
        verifyNoMoreInteractions(original);
    }

    public void testRetryResumeAfterShutdownRejectionWithStaleClusterState() {
        var source = dataNode("source");
        var first = dataNode("first");
        var second = dataNode("second");
        var nodes = DiscoveryNodes.builder().add(source).add(first).add(second).localNodeId(source.getId()).build();
        var cluster = mock(ClusterService.class);
        when(cluster.state()).thenReturn(clusterState(nodes, NodesShutdownMetadata.EMPTY));
        when(cluster.localNode()).thenReturn(source);
        // Deliver the rejection before the shutdown marker reaches the source.
        var transport = mock(TransportService.class);
        var attempts = new ArrayList<String>();
        doAnswer(invocation -> {
            DiscoveryNode target = invocation.getArgument(0);
            attempts.add(target.getId());
            TransportResponseHandler<ResumeBulkByPaginatedSearchResponse> handler = invocation.getArgument(3);
            if (target.equals(first)) {
                handler.handleException(
                    new RemoteTransportException("resume", AbstractResumeBulkByPaginatedSearchAction.shutdownRejection(first.getId()))
                );
            } else {
                handler.handleResponse(new ResumeBulkByPaginatedSearchResponse(new TaskId(second.getId(), 123)));
            }
            return null;
        }).when(transport)
            .sendRequest(any(DiscoveryNode.class), eq(ResumeReindexAction.NAME), any(ResumeBulkByPaginatedSearchRequest.class), any());
        var reindexer = reindexerWithRelocation(
            cluster,
            transport,
            (available, shutdowns) -> Optional.of(available.get(first.getId()) != null ? first.getId() : second.getId())
        );
        var task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();
        var future = new PlainActionFuture<BulkByPaginatedSearchResponse>();
        var origin = new ResumeInfo.RelocationOrigin(new TaskId(source.getId(), 987), randomNonNegativeLong());
        reindexer.listenerWithRelocations(task, reindexRequest(), ActionListener.noop(), future)
            .onResponse(reindexResponseWithResumeInfo(origin));
        assertEquals(List.of(first.getId(), second.getId()), attempts);
        var relocated = expectThrows(TaskRelocatedException.class, future::actionGet);
        assertEquals(List.of("second:123"), relocated.getMetadata("es.relocated_task_id"));
    }

    public void testListenerWithRelocationsTriggersRelocationWhenResumeInfoPresent() {
        final TransportService transportService = mock(TransportService.class);
        doAnswer(invocation -> {
            TransportResponseHandler<ResumeBulkByPaginatedSearchResponse> handler = invocation.getArgument(3);
            handler.handleResponse(new ResumeBulkByPaginatedSearchResponse(new TaskId("target-node:123")));
            return null;
        }).when(transportService)
            .sendRequest(eq(RELOCATION_TARGET_NODE), eq(ResumeReindexAction.NAME), any(ResumeBulkByPaginatedSearchRequest.class), any());

        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), transportService);
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final ResumeInfo.RelocationOrigin origin = new ResumeInfo.RelocationOrigin(new TaskId("source-node", 987), randomNonNegativeLong());
        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> relocationListener = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            relocationListener,
            future
        );

        wrapped.onResponse(reindexResponseWithResumeInfo(origin));

        assertTrue(future.isDone());
        verify(relocationListener).onResponse(any());
        verifyNoMoreInteractions(relocationListener);
        TaskRelocatedException exception = expectThrows(TaskRelocatedException.class, future::actionGet);
        assertThat(exception.getMessage(), equalTo("Task was relocated"));
        assertThat(exception.getMetadataKeys(), equalTo(Set.of("es.original_task_id", "es.relocated_task_id")));
        assertThat(exception.getMetadata("es.original_task_id"), equalTo(List.of("source-node:987")));
        assertThat(exception.getMetadata("es.relocated_task_id"), equalTo(List.of("target-node:123")));
    }

    public void testRelocationLoggingListenerLogsSuccess() {
        // Dashboards depend on this exact WARN/INFO wording;
        final BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> listener = Reindexer.relocationResponseLoggingListener(task);
        final ResumeBulkByPaginatedSearchResponse response = new ResumeBulkByPaginatedSearchResponse(new TaskId("target-node:123"));

        try (var mockLog = MockLog.capture(Reindexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "relocation succeeded info",
                    Reindexer.class.getCanonicalName(),
                    INFO,
                    "reindex task [" + task.getId() + "] relocation succeeded on source node"
                )
            );
            // Failure log must not fire on the success path.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no failure log on success",
                    Reindexer.class.getCanonicalName(),
                    WARN,
                    "*relocation failed*"
                )
            );
            listener.onResponse(response);
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRelocationLoggingListenerLogsFailure() {
        // Dashboards depend on this exact WARN wording;
        final BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> listener = Reindexer.relocationResponseLoggingListener(task);
        final Exception e = new IllegalStateException(randomAlphaOfLength(5));

        try (var mockLog = MockLog.capture(Reindexer.class)) {
            mockLog.addExpectation(
                new MockLog.ExceptionSeenEventExpectation(
                    "relocation failed warn",
                    Reindexer.class.getCanonicalName(),
                    WARN,
                    "reindex task [" + task.getId() + "] relocation failed on source node",
                    IllegalStateException.class,
                    e.getMessage()
                )
            );
            // Success log must not fire on the failure path.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no success log on failure",
                    Reindexer.class.getCanonicalName(),
                    INFO,
                    "*relocation succeeded*"
                )
            );
            listener.onFailure(e);
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRelocationLoggingListenerDoesNotLogForTaskCancelledException() {
        // Cancellation is expected user action, not a relocation failure — neither the warn nor the info should fire.
        final BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> listener = Reindexer.relocationResponseLoggingListener(task);

        try (var mockLog = MockLog.capture(Reindexer.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no warn for cancellation", Reindexer.class.getCanonicalName(), WARN, "*")
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no info for cancellation",
                    Reindexer.class.getCanonicalName(),
                    INFO,
                    "*relocation succeeded*"
                )
            );
            listener.onFailure(new TaskCancelledException("task cancelled before relocation could begin"));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRelocationLoggingListenerCalledForBothSuccessAndFailureFails() {
        // assertOnce wrapping still applies: calling both onResponse and onFailure must throw.
        final BulkByPaginatedSearchTask task = createNonSlicedWorkerTask();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> listener = Reindexer.relocationResponseLoggingListener(task);
        final ResumeBulkByPaginatedSearchResponse response = new ResumeBulkByPaginatedSearchResponse(new TaskId("target-node:123"));
        final Exception e = new IllegalStateException(randomAlphaOfLength(5));
        if (randomBoolean()) {
            listener.onResponse(response);
            assertThrows(AssertionError.class, () -> listener.onFailure(e));
        } else {
            listener.onFailure(e);
            assertThrows(AssertionError.class, () -> listener.onResponse(response));
        }
    }

    public void testListenerWithRelocationsSendsSourceTaskResultInResumeRequest() {
        final TransportService transportService = mock(TransportService.class);
        doAnswer(invocation -> {
            ResumeBulkByPaginatedSearchRequest resumeRequest = invocation.getArgument(2);
            TaskResult sourceTaskResult = resumeRequest.getDelegate().getResumeInfo().get().sourceTaskResult();
            assertNotNull("source task result should be set on the resume request", sourceTaskResult);
            assertThat(sourceTaskResult.getTask().taskId(), equalTo(new TaskId("source-node", 987)));
            assertTrue("source task result should be completed", sourceTaskResult.isCompleted());

            TransportResponseHandler<ResumeBulkByPaginatedSearchResponse> handler = invocation.getArgument(3);
            handler.handleResponse(new ResumeBulkByPaginatedSearchResponse(new TaskId("target-node:123")));
            return null;
        }).when(transportService)
            .sendRequest(eq(RELOCATION_TARGET_NODE), eq(ResumeReindexAction.NAME), any(ResumeBulkByPaginatedSearchRequest.class), any());

        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), transportService);
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> resumeListener = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            resumeListener,
            future
        );
        wrapped.onResponse(reindexResponseWithResumeInfo());

        assertTrue(future.isDone());
        verify(transportService).sendRequest(
            eq(RELOCATION_TARGET_NODE),
            eq(ResumeReindexAction.NAME),
            any(ResumeBulkByPaginatedSearchRequest.class),
            any()
        );
        verify(resumeListener).onResponse(any());
        verifyNoMoreInteractions(resumeListener);
    }

    public void testRelocationSetsRequestRpsFromWorkerTask() {
        final float workerRps = randomFloatBetween(0.1f, 1000f, true);
        final AtomicReference<ResumeBulkByPaginatedSearchRequest> capturedRequest = new AtomicReference<>();

        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), relocationTransportService(capturedRequest));
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(workerRps, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            ActionListener.noop(),
            future
        );
        wrapped.onResponse(reindexResponseWithResumeInfo());

        assertTrue(future.isDone());
        assertNotNull(capturedRequest.get());
        final ReindexRequest delegateRequest = (ReindexRequest) capturedRequest.get().getDelegate();
        assertThat(delegateRequest.getRequestsPerSecond(), equalTo(workerRps));
    }

    public void testRelocationSetsRequestRpsFromLeaderTask() {
        final float leaderRps = randomFloatBetween(1f, 1000f, true);
        final int totalSlices = randomIntBetween(3, 6);
        final int completedSliceCount = randomIntBetween(1, totalSlices - 1);
        final AtomicReference<ResumeBulkByPaginatedSearchRequest> capturedRequest = new AtomicReference<>();

        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), relocationTransportService(capturedRequest));
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorkerCount(totalSlices, leaderRps);
        task.getLeaderState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final Map<Integer, ResumeInfo.SliceStatus> slices = new LinkedHashMap<>();
        for (int i = 0; i < completedSliceCount; i++) {
            final BulkByPaginatedSearchResponse sliceResponse = new BulkByPaginatedSearchResponse(
                TimeValue.ZERO,
                new BulkByPaginatedSearchTask.Status(i, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
                List.of(),
                List.of(),
                false
            );
            slices.put(i, new ResumeInfo.SliceStatus(i, null, new ResumeInfo.WorkerResult(sliceResponse, null)));
        }
        for (int i = completedSliceCount; i < totalSlices; i++) {
            final var workerResumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(
                randomAlphaOfLength(10),
                System.currentTimeMillis(),
                new BulkByPaginatedSearchTask.Status(
                    i,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    timeValueMillis(0),
                    randomFloat(),
                    null,
                    timeValueMillis(0)
                ),
                null
            );
            slices.put(i, new ResumeInfo.SliceStatus(i, workerResumeInfo, null));
        }

        final BulkByPaginatedSearchResponse response = new BulkByPaginatedSearchResponse(
            TimeValue.MINUS_ONE,
            new BulkByPaginatedSearchTask.Status(List.of(), null, 0f),
            List.of(),
            List.of(),
            false,
            new ResumeInfo(randomOrigin(), null, slices)
        );

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            ActionListener.noop(),
            future
        );
        wrapped.onResponse(response);

        assertTrue(future.isDone());
        assertNotNull(capturedRequest.get());
        final ReindexRequest delegateRequest = (ReindexRequest) capturedRequest.get().getDelegate();
        assertThat(delegateRequest.getRequestsPerSecond(), equalTo(leaderRps));
    }

    public void testExecuteStoresSourceTaskResult() throws Exception {
        final TaskId sourceTaskId = new TaskId("source-node", 42);
        final ResumeInfo.RelocationOrigin origin = new ResumeInfo.RelocationOrigin(sourceTaskId, System.currentTimeMillis());
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);

        final TaskResultsService taskResultsService = mock(TaskResultsService.class);
        doAnswer(invocation -> {
            TaskResult stored = invocation.getArgument(0);
            assertThat(stored.getTask().taskId(), equalTo(new TaskId("source-node", task.getId())));
            assertThat(stored.getTask().action(), equalTo("test_action"));
            final Map<String, Object> errorMap = stored.getErrorAsMap();
            assertThat(errorMap.get("type"), equalTo("task_relocated_exception"));
            assertThat(errorMap.get("original_task_id"), equalTo(sourceTaskId.toString()));
            assertThat(errorMap.get("relocated_task_id"), equalTo("dest-node:" + task.getId()));
            invocation.<ActionListener<Void>>getArgument(1).onResponse(null);
            return null;
        }).when(taskResultsService).storeResult(any(TaskResult.class), any());

        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.localNode()).thenReturn(DiscoveryNodeUtils.builder("dest-node").build());
        final Reindexer reindexer = reindexerWithRelocation(clusterService, mock(TransportService.class), taskResultsService);

        final TaskResult sourceTaskResult = task.result(DiscoveryNodeUtils.builder("source-node").build(), new TaskRelocatedException());
        final var workerResumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(
            "test-scroll-id",
            System.currentTimeMillis(),
            new BulkByPaginatedSearchTask.Status(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
            null
        );
        final ReindexRequest request = reindexRequest();
        request.setResumeInfo(new ResumeInfo(origin, workerResumeInfo, null, sourceTaskResult));

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        reindexer.execute(task, request, mock(Client.class), future);

        assertTrue(future.isDone());
        verify(taskResultsService).storeResult(any(TaskResult.class), any());
    }

    public void testRelocationsSetsHandoffFlag() {
        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), mock(TransportService.class));
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        assertFalse("handoff flag should not be set before relocation", task.useCreateSemanticsForResultStorage());

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            ActionListener.noop(),
            future
        );
        wrapped.onResponse(reindexResponseWithResumeInfo());

        assertTrue("handoff flag should be set after relocation", task.useCreateSemanticsForResultStorage());
    }

    /**
     * Verifies that if a cancellation wins the CAS race before relocation handoff is initiated, the handoff is
     * aborted with a {@link TaskCancelledException} and the task state reflects the
     * cancellation (no resumed task is created on the destination node).
     */
    public void testRelocationAbortedWhenCancellationWonTheRace() {
        final TransportService transportService = mock(TransportService.class);
        final Reindexer reindexer = reindexerWithRelocation(relocationClusterService(), transportService);
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();
        // Simulate cancellation winning the race: flip the state to CANCELLED before the handoff can fire.
        task.ensureCancellable();

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final PlainActionFuture<ResumeBulkByPaginatedSearchResponse> onRelocationFuture = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            onRelocationFuture,
            future
        );
        wrapped.onResponse(reindexResponseWithResumeInfo());

        // Handoff flag must NOT be set because cancellation won the race.
        assertFalse("handoff flag must not be set after cancellation won", task.useCreateSemanticsForResultStorage());
        // No resume request must have been sent to the target node.
        verify(transportService, never()).sendRequest(
            any(DiscoveryNode.class),
            any(String.class),
            any(TransportRequest.class),
            Mockito.<org.elasticsearch.transport.TransportResponseHandler<?>>any()
        );
        // The listener fails with a TaskCancelledException
        Exception exception = expectThrows(Exception.class, future::actionGet);
        assertThat(exception, instanceOf(TaskCancelledException.class));
        assertThat(exception.getMessage(), containsString("task cancelled before relocation handoff could begin"));
        Exception onRelocationException = expectThrows(Exception.class, onRelocationFuture::actionGet);
        assertThat(onRelocationException, instanceOf(TaskCancelledException.class));
        assertThat(onRelocationException.getMessage(), containsString("task cancelled before relocation handoff could begin"));
    }

    /**
     * The destination is picked when the hand-off request is sent, not when the slices decided to stop. If no node is
     * available at that point the relocation fails without claiming the handoff or sending anything.
     */
    public void testListenerWithRelocationsFailsWhenNoNodeAvailableAtSendTime() {
        final TransportService transportService = mock(TransportService.class);
        final Reindexer reindexer = reindexerWithRelocation(
            relocationClusterService(),
            transportService,
            (nodes, nodeShutdowns) -> Optional.empty()
        );
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final PlainActionFuture<ResumeBulkByPaginatedSearchResponse> onRelocationFuture = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            onRelocationFuture,
            future
        );
        wrapped.onResponse(reindexResponseWithResumeInfo());

        assertFalse("handoff flag must not be set when no node is available", task.useCreateSemanticsForResultStorage());
        verify(transportService, never()).sendRequest(
            any(DiscoveryNode.class),
            any(String.class),
            any(TransportRequest.class),
            Mockito.<org.elasticsearch.transport.TransportResponseHandler<?>>any()
        );
        final String expectedMessage = "no node available to relocate reindex task [" + task.getId() + "] to";
        final Exception exception = expectThrows(IllegalStateException.class, future::actionGet);
        assertThat(exception.getMessage(), equalTo(expectedMessage));
        final Exception onRelocationException = expectThrows(IllegalStateException.class, onRelocationFuture::actionGet);
        assertThat(onRelocationException.getMessage(), equalTo(expectedMessage));
    }

    /**
     * When every eligible node is marked for shutdown at send time, the relocation falls back to a pick that ignores shutdown
     * markers and sends to a marked node rather than failing outright.
     */
    public void testListenerWithRelocationsFallsBackToNodeMarkedForShutdownAtSendTime() {
        final NodesShutdownMetadata targetMarkedForShutdown = NodesShutdownMetadata.EMPTY.putSingleNodeMetadata(
            shutdownMarker(RELOCATION_TARGET_NODE.getId())
        );
        final AtomicReference<ResumeBulkByPaginatedSearchRequest> capturedRequest = new AtomicReference<>();
        final Reindexer reindexer = reindexerWithRelocation(
            relocationClusterService(targetMarkedForShutdown),
            relocationTransportService(capturedRequest),
            // only yields a node when shutdown markers are ignored
            (nodes, nodeShutdowns) -> nodeShutdowns.getAll().isEmpty() ? Optional.of(RELOCATION_TARGET_NODE.getId()) : Optional.empty()
        );
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);
        task.getWorkerState().setHasNodeToRelocateToSupplier(() -> true);
        task.requestRelocation();

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<ResumeBulkByPaginatedSearchResponse> relocationListener = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            reindexRequest(),
            relocationListener,
            future
        );
        try (var mockLog = MockLog.capture(Reindexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "fallback warning",
                    Reindexer.class.getCanonicalName(),
                    WARN,
                    "no node available to relocate reindex task ["
                        + task.getId()
                        + "] to, relocating to node ["
                        + RELOCATION_TARGET_NODE.getId()
                        + "] marked for shutdown"
                )
            );
            wrapped.onResponse(reindexResponseWithResumeInfo());
            mockLog.assertAllExpectationsMatched();
        }

        assertTrue(future.isDone());
        assertNotNull("resume request should have been sent to the node marked for shutdown", capturedRequest.get());
        verify(relocationListener).onResponse(any());
        expectThrows(TaskRelocatedException.class, future::actionGet);
    }

    /// Through the real picker and supplier: slices stop because node A is available, but by the time the leader hands off, A is
    /// marked for shutdown and B has joined. The hand-off must go to B, the node available at send time, not to A.
    public void testRelocationHandsOffToNodeAvailableAtSendTimeNotAtSliceStop() {
        final DiscoveryNode sourceNode = dataNode("source-node");
        final DiscoveryNode nodeA = dataNode("node-a");
        final DiscoveryNode nodeB = dataNode("node-b");
        final ClusterState stateA = clusterState(
            DiscoveryNodes.builder().add(sourceNode).add(nodeA).localNodeId(sourceNode.getId()).build(),
            NodesShutdownMetadata.EMPTY
        );
        final ClusterState stateB = clusterState(
            DiscoveryNodes.builder().add(sourceNode).add(nodeA).add(nodeB).localNodeId(sourceNode.getId()).build(),
            NodesShutdownMetadata.EMPTY.putSingleNodeMetadata(shutdownMarker(nodeA.getId()))
        );
        final AtomicReference<ClusterState> stateRef = new AtomicReference<>(stateA);
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenAnswer(invocation -> stateRef.get());
        when(clusterService.localNode()).thenReturn(sourceNode);

        final AtomicReference<DiscoveryNode> targetNode = new AtomicReference<>();
        final TransportService transportService = nodeCapturingRelocationTransportService(targetNode);
        final Reindexer reindexer = reindexerWithRelocation(clusterService, transportService, new StatefulReindexRelocationNodePicker());

        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        final ReindexRequest request = reindexRequest();
        final int totalSlices = randomIntBetween(2, 5);
        request.setSlices(totalSlices);
        final PlainActionFuture<Void> initFuture = new PlainActionFuture<>();
        reindexer.initTask(task, request, initFuture);
        initFuture.actionGet();
        task.requestRelocation();

        // first slice stops: A is the only candidate and it is not marked for shutdown
        assertTrue(task.getLeaderState().hasNodeToRelocateTo());

        stateRef.set(stateB);

        final Map<Integer, ResumeInfo.SliceStatus> slices = new LinkedHashMap<>();
        for (int i = 0; i < totalSlices; i++) {
            final var status = new BulkByPaginatedSearchTask.Status(
                i,
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomTimeValue(),
                randomFloat(),
                randomBoolean() ? randomAlphaOfLength(5) : null,
                randomTimeValue()
            );
            final var resumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(randomAlphaOfLength(10), System.currentTimeMillis(), status, null);
            slices.put(i, new ResumeInfo.SliceStatus(i, resumeInfo, null));
        }
        final BulkByPaginatedSearchResponse response = new BulkByPaginatedSearchResponse(
            TimeValue.MINUS_ONE,
            new BulkByPaginatedSearchTask.Status(List.of(), null, 0f),
            List.of(),
            List.of(),
            false,
            new ResumeInfo(randomOrigin(), null, slices)
        );

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = reindexer.listenerWithRelocations(
            task,
            request,
            ActionListener.noop(),
            future
        );
        wrapped.onResponse(response);

        assertThat(targetNode.get(), equalTo(nodeB));
        verify(transportService, never()).sendRequest(
            eq(nodeA),
            any(String.class),
            any(TransportRequest.class),
            Mockito.<TransportResponseHandler<?>>any()
        );
        expectThrows(TaskRelocatedException.class, future::actionGet);
    }

    /**
     * Once a node to relocate to has been seen the decision sticks, so every slice reaches the same stop decision even if the
     * cluster changes afterwards. An empty pick does not stick, so the next batch retries.
     */
    public void testHasNodeToRelocateToSupplierLatchesOnFirstNode() {
        final AtomicReference<Optional<String>> pickedNode = new AtomicReference<>(Optional.empty());
        final Reindexer reindexer = reindexerWithRelocation(
            relocationClusterService(),
            mock(TransportService.class),
            (nodes, nodeShutdowns) -> pickedNode.get()
        );
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);

        final PlainActionFuture<Void> initFuture = new PlainActionFuture<>();
        reindexer.initTask(task, reindexRequest(), initFuture);
        initFuture.actionGet();

        assertFalse(task.getWorkerState().hasNodeToRelocateTo());
        assertFalse("empty pick must not stick", task.getWorkerState().hasNodeToRelocateTo());

        pickedNode.set(Optional.of(randomAlphaOfLength(10)));
        assertTrue(task.getWorkerState().hasNodeToRelocateTo());

        pickedNode.set(Optional.empty());
        assertTrue("non-empty pick must stick", task.getWorkerState().hasNodeToRelocateTo());
    }

    public void testExecuteFailsWhenSourceTaskResultStorageFails() throws Exception {
        final TaskResultsService taskResultsService = mock(TaskResultsService.class);
        final Exception storageFailure = new RuntimeException("simulated .tasks write failure");
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onFailure(storageFailure);
            return null;
        }).when(taskResultsService).storeResult(any(TaskResult.class), any());

        final TaskId sourceTaskId = new TaskId("source-node", 42);
        final ResumeInfo.RelocationOrigin origin = new ResumeInfo.RelocationOrigin(sourceTaskId, System.currentTimeMillis());
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.localNode()).thenReturn(DiscoveryNodeUtils.builder("dest-node").build());
        final Reindexer reindexer = reindexerWithRelocation(clusterService, mock(TransportService.class), taskResultsService);
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, null);

        final TaskResult sourceTaskResult = task.result(DiscoveryNodeUtils.builder("source-node").build(), new TaskRelocatedException());
        final var workerResumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(
            "test-scroll-id",
            System.currentTimeMillis(),
            new BulkByPaginatedSearchTask.Status(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
            null
        );
        final ReindexRequest request = reindexRequest();
        request.setResumeInfo(new ResumeInfo(origin, workerResumeInfo, null, sourceTaskResult));

        final PlainActionFuture<BulkByPaginatedSearchResponse> future = new PlainActionFuture<>();
        reindexer.execute(task, request, mock(Client.class), future);

        assertTrue(future.isDone());
        ExecutionException e = expectThrows(ExecutionException.class, future::get);
        assertSame(storageFailure, e.getCause());
    }

    /**
     * When the response has TaskResumeInfo (relocation), wrapListenerWithClosePit must not close the PIT.
     */
    public void testWrapListenerWithClosePitDoesNotCloseOnResponseWithResumeInfo() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        });

        wrapped.onResponse(reindexResponseWithResumeInfo());

        verify(delegate).onResponse(any());
        assertThat(closeCount.get(), equalTo(0));
    }

    /**
     * When the failure is TaskRelocatedException, wrapListenerWithClosePit must not close the PIT.
     */
    public void testWrapListenerWithClosePitDoesNotCloseOnTaskRelocatedException() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        });

        wrapped.onFailure(new TaskRelocatedException());

        verify(delegate).onFailure(any());
        assertThat(closeCount.get(), equalTo(0));
    }

    /**
     * When the response has no TaskResumeInfo, wrapListenerWithClosePit must close the PIT.
     */
    public void testWrapListenerWithClosePitClosesOnNormalResponse() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        });

        wrapped.onResponse(reindexResponseWithBulkAndSearchFailures(null, null));

        verify(delegate).onResponse(any());
        assertThat(closeCount.get(), equalTo(1));
    }

    /**
     * When shutdown requested relocation but the task completes in place (empty resume info), the PIT must still close.
     */
    public void testWrapListenerWithClosePitClosesOnNormalCompletionWhileRelocationRequested() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(TaskId.EMPTY_TASK_ID);
        task.setWorker(Float.POSITIVE_INFINITY, 0);
        task.requestRelocation();

        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        }, task, () -> false);

        wrapped.onResponse(reindexResponseWithBulkAndSearchFailures(null, null));

        verify(delegate).onResponse(any());
        assertThat(closeCount.get(), equalTo(1));
    }

    /**
     * When the response has a pitId, wrapListenerWithClosePit must close using the response's pitId (latest).
     */
    public void testWrapListenerWithClosePitUsesResponsePitIdWhenPresent() {
        final BytesReference initialPitId = new BytesArray("initial-pit-id");
        final BytesReference latestPitId = new BytesArray("latest-pit-id");
        final BytesReference[] closedPitId = new BytesReference[1];
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(
            initialPitId,
            delegate,
            (id, done) -> {
                closedPitId[0] = id;
                done.onResponse(null);
            }
        );

        wrapped.onResponse(reindexResponseWithPitId(latestPitId));

        verify(delegate).onResponse(any());
        assertThat(closedPitId[0], equalTo(latestPitId));
    }

    /**
     * When the response has no pitId, wrapListenerWithClosePit must fall back to the initial pitId.
     */
    public void testWrapListenerWithClosePitFallsBackToInitialPitIdWhenResponseHasNone() {
        final BytesReference initialPitId = new BytesArray("initial-pit-id");
        final BytesReference[] closedPitId = new BytesReference[1];
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(
            initialPitId,
            delegate,
            (id, done) -> {
                closedPitId[0] = id;
                done.onResponse(null);
            }
        );

        wrapped.onResponse(reindexResponseWithBulkAndSearchFailures(null, null));

        verify(delegate).onResponse(any());
        assertThat(closedPitId[0], equalTo(initialPitId));
    }

    /**
     * When shouldNotCloseOnResponse returns true (e.g. sliced worker), wrapListenerWithClosePit must not close the PIT on response.
     */
    public void testWrapListenerWithClosePitDoesNotCloseOnResponseWhenShouldNotClose() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        }, null, () -> true);

        wrapped.onResponse(reindexResponseWithBulkAndSearchFailures(null, null));

        verify(delegate).onResponse(any());
        assertThat(closeCount.get(), equalTo(0));
    }

    /**
     * When the failure is not TaskRelocatedException, wrapListenerWithClosePit must close the PIT.
     */
    public void testWrapListenerWithClosePitClosesOnOtherFailure() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        });

        wrapped.onFailure(new RuntimeException("other failure"));

        verify(delegate).onFailure(any());
        assertThat(closeCount.get(), equalTo(1));
    }

    /**
     * When the task is non-null but does not have relocation requested, wrapListenerWithClosePit must close the PIT on failure.
     */
    public void testWrapListenerWithClosePitClosesOnFailureWhenTaskHasNoRelocationRequested() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(new TaskId("node", 1));
        task.setWorker(Float.POSITIVE_INFINITY, 0);
        // Do not call requestRelocation() - task.isRelocationRequested() is false

        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        }, task, () -> false);

        wrapped.onFailure(new RuntimeException("other failure"));

        verify(delegate).onFailure(any());
        assertThat(closeCount.get(), equalTo(1));
    }

    /**
     * When the task has relocation requested but the handoff has not yet committed, a cancellation failure must
     * close the PIT.
     */
    public void testWrapListenerWithClosePitClosesOnCancellationWhenHandoffNotCommitted() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(new TaskId("node", 1));
        task.setWorker(Float.POSITIVE_INFINITY, 0);
        task.requestRelocation();

        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        }, task, () -> true);

        wrapped.onFailure(new TaskCancelledException("cancelled before handoff committed"));

        verify(delegate).onFailure(any());
        assertThat(closeCount.get(), equalTo(1));
    }

    /**
     * When the task has relocation handoff initiated and the failure is TaskCancelledException,
     * wrapListenerWithClosePit must not close the PIT (relocated task will use it).
     */
    public void testWrapListenerWithClosePitDoesNotCloseAfterHandoffCommitted() {
        final AtomicInteger closeCount = new AtomicInteger(0);
        final ActionListener<BulkByPaginatedSearchResponse> delegate = spy(ActionListener.noop());
        final BytesReference pitId = new BytesArray("pit-id");
        final BulkByPaginatedSearchTask task = createTaskWithParentIdAndRelocationEnabled(new TaskId("node", 1));
        task.setWorker(Float.POSITIVE_INFINITY, 0);
        task.requestRelocation();
        assertTrue(task.tryInitiateRelocationHandoff());

        final ActionListener<BulkByPaginatedSearchResponse> wrapped = Reindexer.wrapListenerWithClosePit(pitId, delegate, (id, done) -> {
            closeCount.incrementAndGet();
            done.onResponse(null);
        }, task, () -> true);

        wrapped.onFailure(new TaskCancelledException("cancelled during relocation"));

        verify(delegate).onFailure(any());
        assertThat(closeCount.get(), equalTo(0));
    }

    /**
     * When a worker with PIT already set completes normally, the PIT must be closed.
     */
    public void testWorkerWithPitAlreadySetClosesPitOnCompletion() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                // Simulate a worker request: PIT already set by leader, slice info from leader
                final int sliceMax = randomIntBetween(2, 10);
                final ReindexRequest request = new ReindexRequest();
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().indices(Strings.EMPTY_ARRAY);
                request.getSearchRequest()
                    .source(
                        new SearchSourceBuilder().pointInTimeBuilder(
                            new PointInTimeBuilder(new BytesArray(randomAlphaOfLengthBetween(4, 16))).setKeepAlive(
                                TimeValue.timeValueMinutes(randomIntBetween(1, 15))
                            )
                        ).slice(new SliceBuilder(IdFieldMapper.NAME, 0, sliceMax))
                    );

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                assertNull("Worker with PIT already set must not open a new PIT", client.getCapturedPitRequest());
                assertNotNull(initFuture.actionGet());
                assertThat("PIT must be closed when worker completes", client.getCloseCount(), equalTo(1));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * When the remote version lookup fails in lookupRemoteVersionAndExecute
     * (e.g. server returns 500), the failure propagates to the listener.
     * Uses MockHttpServer instead of a non-connectable host to avoid unreliable connection timeouts.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingRequestFailsWhenVersionLookupFails() throws Exception {

        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(INTERNAL_SERVER_ERROR.getStatus(), -1);
            exchange.close();
        });
        server.start();
        try {
            runRemotePitTestWithMockServer(server, request -> request.setMaxRetries(0), initFuture -> {
                ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, initFuture::actionGet);
                assertThat(e.status(), equalTo(INTERNAL_SERVER_ERROR));
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * The {@link RemoteInfo} credentials are owned by {@link Reindexer}, not the hit sources, and are zeroed exactly once when the
     * operation terminates normally. This guards the contract that hit sources no longer close the credentials (they must survive a
     * relocation handoff serialization).
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexClosesRemoteInfoOnNormalCompletion() throws Exception {
        HttpServer server = createRemotePitMockServer((path, method) -> false, exchange -> {});
        server.start();
        final SecureString password = new SecureString(randomAlphaOfLength(12).toCharArray());
        try {
            runRemotePitTestWithMockServer(
                server,
                request -> request.setRemoteInfo(remoteInfoWithPassword(server, password)),
                initFuture -> {
                    assertNotNull(initFuture.actionGet());
                    assertBusy(
                        () -> assertThat(
                            expectThrows(IllegalStateException.class, password::getChars).getMessage(),
                            containsString("SecureString has already been closed")
                        )
                    );
                }
            );
        } finally {
            server.stop(0);
        }
    }

    /**
     * When a remote reindex fails before any hit source is built (here the version lookup returns 500), {@link Reindexer} still zeroes
     * the {@link RemoteInfo} credentials via its terminal listener. This guards against the latent credential leak on the early-failure
     * path, where previously only a built hit source would have closed them.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexClosesRemoteInfoOnEarlyFailure() throws Exception {
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(INTERNAL_SERVER_ERROR.getStatus(), -1);
            exchange.close();
        });
        server.start();
        final SecureString password = new SecureString(randomAlphaOfLength(12).toCharArray());
        try {
            runRemotePitTestWithMockServer(server, request -> {
                request.setMaxRetries(0);
                request.setRemoteInfo(remoteInfoWithPassword(server, password));
            }, initFuture -> {
                expectThrows(ElasticsearchStatusException.class, initFuture::actionGet);
                assertBusy(
                    () -> assertThat(
                        expectThrows(IllegalStateException.class, password::getChars).getMessage(),
                        containsString("SecureString has already been closed")
                    )
                );
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * When the remote version lookup is rejected (429), the failure propagates to the listener
     * after retries are exhausted.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingRequestFailsWhenVersionLookupRejected() throws Exception {

        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(TOO_MANY_REQUESTS.getStatus(), -1);
            exchange.close();
        });
        server.start();
        try {
            runRemotePitTestWithMockServer(server, request -> request.setMaxRetries(0), initFuture -> {
                ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, initFuture::actionGet);
                assertThat(e.status(), equalTo(TOO_MANY_REQUESTS));
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * When opening the remote PIT fails in openRemotePitAndExecute, the failure propagates to the listener.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingRequestFailsToOpenPit() throws Exception {

        AtomicInteger requestCount = new AtomicInteger(0);
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            int count = requestCount.getAndIncrement();
            if (count == 0) {
                respondJson(exchange, 200, REMOTE_PIT_TEST_VERSION_JSON);
            } else {
                exchange.sendResponseHeaders(500, -1);
            }
            exchange.close();
        });
        server.start();
        try {
            runRemotePitTestWithMockServer(server, request -> {}, initFuture -> {
                ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, initFuture::actionGet);
                assertThat(e.status(), equalTo(INTERNAL_SERVER_ERROR));
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * When closing the remote PIT fails in openRemotePitAndExecute, the failure is logged
     * but the main listener still receives success.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingRequestFailsToClosePit() throws Exception {

        HttpServer server = createRemotePitMockServer((path, method) -> path.contains("_pit") && "DELETE".equals(method), exchange -> {
            try {
                exchange.sendResponseHeaders(500, -1);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        server.start();
        try {
            MockLog.awaitLogger(() -> {
                try {
                    runRemotePitTestWithMockServer(server, request -> {}, initFuture -> {
                        BulkByPaginatedSearchResponse response = initFuture.actionGet();
                        assertNotNull(response);
                    });
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            },
                Reindexer.class,
                new MockLog.SeenEventExpectation(
                    "Failed to close remote PIT should be logged",
                    Reindexer.class.getCanonicalName(),
                    WARN,
                    "Failed to close remote PIT"
                )
            );
        } finally {
            server.stop(0);
        }
    }

    /**
     * When closing the remote PIT is rejected (429) in openRemotePitAndExecute,
     * the rejection is logged but the main listener still receives success.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingRequestFailsWhenClosePitIsRejected() throws Exception {

        HttpServer server = createRemotePitMockServer((path, method) -> path.contains("_pit") && "DELETE".equals(method), exchange -> {
            try {
                exchange.sendResponseHeaders(TOO_MANY_REQUESTS.getStatus(), -1);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        server.start();
        try {
            MockLog.awaitLogger(() -> {
                try {
                    runRemotePitTestWithMockServer(server, request -> {}, initFuture -> {
                        BulkByPaginatedSearchResponse response = initFuture.actionGet();
                        assertNotNull(response);
                    });
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            },
                Reindexer.class,
                new MockLog.SeenEventExpectation(
                    "Failed to close remote PIT (rejected) should be logged",
                    Reindexer.class.getCanonicalName(),
                    WARN,
                    "Failed to close remote PIT (rejected)"
                )
            );
        } finally {
            server.stop(0);
        }
    }

    /**
     * When TransportOpenPointInTimeAction fails in openPitAndExecute, the failure propagates to the listener.
     * We use a custom Client that fails on OpenPointInTimeRequest; the listener receives that failure.
     */
    public void testLocalReindexingRequestFailsToOpenPit() {

        final String expectedMessage = "open-pit-failure-" + randomAlphaOfLength(8);
        final OpenPitFailingClient client = new OpenPitFailingClient(getTestName(), expectedMessage);
        try {
            final ThreadPool threadPool = mock(ThreadPool.class);
            when(threadPool.generic()).thenReturn(DIRECT_EXECUTOR_SERVICE);

            final ClusterService clusterService = mock(ClusterService.class);
            final DiscoveryNode localNode = DiscoveryNodeUtils.builder("local-node").build();
            when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
            when(clusterService.localNode()).thenReturn(localNode);
            when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
            when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(Settings.EMPTY));

            final ProjectResolver projectResolver = mock(ProjectResolver.class);
            when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

            FeatureService featureService = mock(FeatureService.class);
            when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

            final Reindexer reindexer = new Reindexer(
                clusterService,
                reindexSettingsFor(clusterService),
                projectResolver,
                client,
                threadPool,
                mock(ScriptService.class),
                mock(ReindexSslConfig.class),
                null,
                null,
                mock(TransportService.class),
                mock(ReindexRelocationNodePicker.class),
                featureService,
                mock(TaskResultsService.class),
                noopCircuitBreakerService()
            );

            final ReindexRequest request = new ReindexRequest();
            request.setSourceIndices("source");
            request.setDestIndex("dest");
            request.setSlices(1);

            final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                randomTaskId(),
                "reindex",
                "reindex",
                "test",
                TaskId.EMPTY_TASK_ID,
                Collections.emptyMap(),
                false,
                randomOrigin()
            );

            final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
            reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
            initFuture.actionGet();

            fail("expected listener to receive failure");
        } catch (Exception e) {
            assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString(expectedMessage));
        } finally {
            client.shutdown();
        }
    }

    /**
     * When PIT search is enabled and the local PIT close fails, the failure is logged but the main listener
     * still receives success. This verifies that close failures are handled gracefully and don't propagate.
     */
    public void testLocalReindexingRequestFailsToClosePit() {

        final String closeFailureMessage = "close-pit-failure-" + randomAlphaOfLength(8);
        final ClosePitFailingClient client = new ClosePitFailingClient(getTestName(), closeFailureMessage);
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                MockLog.awaitLogger(() -> {
                    final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                    reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                    final BulkByPaginatedSearchResponse response = initFuture.actionGet();
                    assertNotNull(response);
                },
                    Reindexer.class,
                    new MockLog.SeenEventExpectation(
                        "Failed to close local PIT should be logged",
                        Reindexer.class.getCanonicalName(),
                        WARN,
                        "Failed to close local PIT"
                    )
                );
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * Verifies that the OpenPointInTimeRequest built in openPitAndExecute has routing and preference unset,
     * and allowPartialSearchResults explicitly set to false.
     */
    public void testLocalOpenPitRequestHasExpectedProperties() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull("Expected OpenPointInTimeRequest to have been captured", pitRequest);
                assertNull("routing should not be set", pitRequest.routing());
                assertNull("preference should not be set", pitRequest.preference());
                assertFalse("allowPartialSearchResults should be false", pitRequest.allowPartialSearchResults());
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * This tests that when a source query is provided, the open pit request includes an index filter.
     * The case when the source query is null is tested in {@link #testLocalOpenPitRequestHasExpectedProperties} above
     */
    public void testLocalOpenPitSetsIndexFilterFromSourceQuery() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ClusterService clusterService = clusterServiceMock();

                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final var termQuery = QueryBuilders.termQuery("field", "value");
                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().source().query(termQuery);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull(pitRequest);
                assertSame(termQuery, pitRequest.indexFilter());
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * Cross-project reindex: project routing must be applied when opening the PIT, then cleared on the search request
     * so PIT searches validate (see {@link org.elasticsearch.action.search.SearchRequest#validate()}).
     */
    public void testLocalOpenPitCopiesProjectRoutingAndClearsSearchRequest() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final String projectRouting = "_alias:linked";
                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().setProjectRouting(projectRouting);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull(pitRequest);
                assertEquals(projectRouting, pitRequest.getProjectRouting());
                assertNull(request.getSearchRequest().getProjectRouting());
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * When a worker receives a sliced request from the leader, the request already has PIT set.
     * The worker must skip openPitAndExecute and go straight to executePaginatedSearch.
     * Verifies that no OpenPointInTimeRequest is sent in this case.
     */
    public void testWorkerWithPitAlreadySetSkipsOpenPit() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                // Simulate a worker request: PIT already set by leader, slice info from leader
                final int sliceMax = randomIntBetween(2, 10);
                final ReindexRequest request = new ReindexRequest();
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().indices(Strings.EMPTY_ARRAY);
                request.getSearchRequest()
                    .source(
                        new SearchSourceBuilder().pointInTimeBuilder(
                            new PointInTimeBuilder(new BytesArray(randomAlphaOfLengthBetween(4, 16))).setKeepAlive(
                                TimeValue.timeValueMinutes(randomIntBetween(1, 15))
                            )
                        ).slice(new SliceBuilder(IdFieldMapper.NAME, 0, sliceMax))
                    );

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                assertNull("Worker with PIT already set must not open a new PIT", client.getCapturedPitRequest());
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * Verifies that openPitAndExecute throws AssertionError when the SearchRequest has routing set.
     */
    public void testLocalOpenPitFailsWhenRoutingSet() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().routing("r1");

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                Throwable e = expectThrows(
                    Throwable.class,
                    () -> reindexer.initTask(
                        task,
                        request,
                        initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l))
                    )
                );
                assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("Routing is set in the search request"));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * Verifies that openPitAndExecute throws AssertionError when the SearchRequest has preference set.
     */
    public void testLocalOpenPitFailsWhenPreferenceSet() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().preference("_local");

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                Throwable e = expectThrows(
                    Throwable.class,
                    () -> reindexer.initTask(
                        task,
                        request,
                        initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l))
                    )
                );
                assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), containsString("Preference is set in the search request"));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * Verifies that openPitAndExecute throws AssertionError when the SearchRequest has allowPartialSearchResults set to true.
     */
    public void testLocalOpenPitFailsWhenAllowPartialSearchResultsTrue() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final ClusterService clusterService = clusterServiceMock();
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().allowPartialSearchResults(true);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                Throwable e = expectThrows(
                    Throwable.class,
                    () -> reindexer.initTask(
                        task,
                        request,
                        initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l))
                    )
                );
                assertThat(
                    ExceptionsHelper.unwrapCause(e).getMessage(),
                    containsString("allow_partial_search_results must be false when opening a PIT")
                );
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * When PIT search is enabled and reindex uses multiple slices, the leader opens a single point-in-time context and slice workers
     * share it. Verifies there is exactly one {@code OpenPointInTime} and one {@code ClosePointInTime} request on the local client
     */
    public void testLocalSlicedReindexOpensPitOnceAndClosesOnce() {

        final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
            @Override
            public ExecutorService executor(String name) {
                return DIRECT_EXECUTOR_SERVICE;
            }
        };
        try {
            final ClusterService clusterService = clusterServiceMock();

            final ProjectResolver projectResolver = mock(ProjectResolver.class);
            when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

            final FeatureService featureService = mock(FeatureService.class);
            when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

            final long leaderTaskId = randomLongBetween(1_000L, Long.MAX_VALUE / 4);
            final long firstChildTaskId = leaderTaskId + randomIntBetween(1, 10_000);
            final int numSlices = randomIntBetween(2, 5);

            final BulkByPaginatedSearchTask leaderTask = new BulkByPaginatedSearchTask(
                new TaskId("local-node", leaderTaskId),
                "reindex",
                ReindexAction.NAME,
                "test",
                TaskId.EMPTY_TASK_ID,
                Collections.emptyMap(),
                false,
                randomOrigin()
            );

            final TaskManager taskManager = mock(TaskManager.class);
            when(taskManager.getCancellableTasks()).thenReturn(Map.of(leaderTaskId, leaderTask));
            final TransportService transportService = mock(TransportService.class);
            when(transportService.getTaskManager()).thenReturn(taskManager);

            final AtomicReference<Reindexer> reindexerRef = new AtomicReference<>();
            final SlicedLocalPitReindexClient client = new SlicedLocalPitReindexClient(
                getTestName(),
                clusterService,
                reindexerRef,
                firstChildTaskId
            );
            try {
                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    transportService,
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );
                reindexerRef.set(reindexer);

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(numSlices);

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(
                    leaderTask,
                    request,
                    initFuture.delegateFailure((l, v) -> reindexer.execute(leaderTask, request, client, l))
                );
                initFuture.actionGet();

                assertThat("one shared PIT open for the leader", client.getOpenPitCount(), equalTo(1));
                assertThat("leader closes PIT once after all " + numSlices + " slices", client.getCloseCount(), equalTo(1));
            } finally {
                client.shutdown();
            }
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * Remote clusters before PIT support (below 7.10) must use scroll-based pagination. Verifies the mock server receives no
     * {@code POST} to open a point-in-time while a 7.9-style version response still allows reindex to complete using scroll.
     * Also verifies on every matching request (inside the mock handler) that the {@code scroll} query parameter on the remote
     * initial {@code _search} and on {@code _search/scroll} equals the reindex scroll keep-alive.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexUsesScrollWhenVersionBeforePitSupport() throws Exception {

        final TimeValue expectedScroll = TimeValue.timeValueMinutes(randomIntBetween(1, 8));
        final long expectedScrollNanos = expectedScroll.nanos();
        final AtomicInteger pitPostCount = new AtomicInteger();
        final String version79 = "{\"version\":{\"number\":\"7.9.0\"},\"tagline\":\"You Know, for Search\"}";
        final String scrollBody = "{\"_scroll_id\":\"fake-scroll\",\"timed_out\":false,\"hits\":{\"total\":0,\"hits\":[]}"
            + ",\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0}}";

        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if (path.contains("_pit") && "POST".equals(method)) {
                    pitPostCount.incrementAndGet();
                    respondJson(exchange, 500, "{\"error\":\"unexpected pit\"}");
                    return;
                }
                if (path.equals("/") || path.isEmpty()) {
                    respondJson(exchange, 200, version79);
                    return;
                }
                if (path.contains("/_search") && "POST".equals(method) && path.contains("scroll") == false) {
                    String scrollParam = parseRawQueryParam(exchange.getRequestURI().getRawQuery(), "scroll");
                    assertNotNull(scrollParam);
                    assertThat(TimeValue.parseTimeValue(scrollParam, "scroll").nanos(), equalTo(expectedScrollNanos));
                    respondJson(exchange, 200, scrollBody);
                    return;
                }
                if (path.contains("_search/scroll") && "POST".equals(method)) {
                    String scrollParam = parseRawQueryParam(exchange.getRequestURI().getRawQuery(), "scroll");
                    assertNotNull(scrollParam);
                    assertThat(TimeValue.parseTimeValue(scrollParam, "scroll").nanos(), equalTo(expectedScrollNanos));
                    respondJson(exchange, 200, scrollBody);
                    return;
                }
                if (path.contains("_search/scroll") && "DELETE".equals(method)) {
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                exchange.sendResponseHeaders(404, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            runRemotePitTestWithMockServer(server, r -> r.setScroll(expectedScroll), initFuture -> {
                BulkByPaginatedSearchResponse response = initFuture.actionGet();
                assertNotNull(response);
                assertThat(pitPostCount.get(), equalTo(0));
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * Remote open-PIT uses {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING} for {@code keep_alive}. The reindex {@code scroll}
     * parameter does not affect PIT.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteOpenPitUsesClusterPitKeepAliveSetting() throws Exception {

        final TimeValue expected = TimeValue.timeValueMinutes(randomIntBetween(5, 20));
        final AtomicReference<String> capturedKeepAlive = new AtomicReference<>();
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if (path.contains("_pit") && "POST".equals(method)) {
                    String query = exchange.getRequestURI().getRawQuery();
                    if (query != null) {
                        for (String part : query.split("&")) {
                            int eq = part.indexOf('=');
                            if (eq > 0 && "keep_alive".equals(part.substring(0, eq))) {
                                capturedKeepAlive.set(URLDecoder.decode(part.substring(eq + 1), StandardCharsets.UTF_8));
                                break;
                            }
                        }
                    }
                    respondJson(exchange, 200, REMOTE_PIT_OPEN_RESPONSE);
                } else if (path.equals("/") || path.isEmpty()) {
                    respondJson(exchange, 200, REMOTE_PIT_TEST_VERSION_JSON);
                } else if (path.contains("_search") && "POST".equals(method)) {
                    respondJson(exchange, 200, REMOTE_PIT_EMPTY_SEARCH_RESPONSE);
                } else if (path.contains("_search/scroll") && "DELETE".equals(method)) {
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    exchange.sendResponseHeaders(404, -1);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            Settings pitSettings = Settings.builder()
                .put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), expected.getStringRep())
                .build();
            runRemotePitTestWithMockServer(server, r -> r.setScroll(TimeValue.timeValueHours(4)), initFuture -> {
                assertNotNull(initFuture.actionGet());
                assertThat(capturedKeepAlive.get(), equalTo(expected.getStringRep()));
            }, pitSettings);
        } finally {
            server.stop(0);
        }
    }

    /**
     * Local PIT open uses {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING} for keep-alive. The reindex {@code scroll} parameter
     * does not affect PIT.
     */
    public void testLocalOpenPitUsesClusterPitKeepAliveSetting() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final TimeValue pitKeepAlive = TimeValue.timeValueMinutes(randomIntBetween(3, 20));
                final ClusterService clusterService = clusterServiceMockWithReindexPitKeepAlive(pitKeepAlive);

                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                final FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.setScroll(TimeValue.timeValueHours(2));

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull(pitRequest);
                assertThat(pitRequest.keepAlive(), equalTo(pitKeepAlive));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * When the search request has no scroll keep-alive, local PIT open still uses the default from
     * {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING} (five minutes).
     */
    public void testLocalOpenPitUsesDefaultKeepAliveWhenScrollTimeUnset() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ClusterService clusterService = clusterServiceMock();

                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                final FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().scroll((TimeValue) null);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull(pitRequest);
                assertThat(pitRequest.keepAlive(), equalTo(TimeValue.timeValueMinutes(15)));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * {@link OpenPointInTimeRequest} must carry the same source index names and
     * {@link IndicesOptions} as the reindex search request so PIT resolution matches the user's source selection.
     */
    public void testLocalOpenPitRequestCopiesIndicesAndIndicesOptions() {

        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ClusterService clusterService = clusterServiceMock();

                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                final FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final IndicesOptions indicesOptions = IndicesOptions.lenientExpandOpen();
                final ReindexRequest request = new ReindexRequest();
                request.setDestIndex("dest");
                request.setSlices(1);
                request.getSearchRequest().indices("idx-a", "idx-b");
                request.getSearchRequest().indicesOptions(indicesOptions);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                OpenPointInTimeRequest pitRequest = client.getCapturedPitRequest();
                assertNotNull(pitRequest);
                assertThat(pitRequest.indices(), equalTo(new String[] { "idx-a", "idx-b" }));
                assertThat(pitRequest.indicesOptions(), equalTo(indicesOptions));
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * If the cluster does not advertise {@link ReindexPlugin#REINDEX_PIT_SEARCH_FEATURE}, reindex stays on the scroll path and
     * must not invoke local open-PIT transport actions.
     */
    public void testLocalReindexDoesNotOpenPitWhenClusterFeatureDisabled() {
        final OpenPitCapturingClient client = new OpenPitCapturingClient(getTestName());
        try {
            final TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                final ClusterService clusterService = clusterServiceMock();

                final ProjectResolver projectResolver = mock(ProjectResolver.class);
                when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

                final FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(false);

                final Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    client,
                    threadPool,
                    mock(ScriptService.class),
                    mock(ReindexSslConfig.class),
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                final ReindexRequest request = new ReindexRequest();
                request.setSourceIndices("source");
                request.setDestIndex("dest");
                request.setSlices(1);

                final BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                final PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(task, request, initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, client, l)));
                initFuture.actionGet();

                assertThat(client.getOpenPitCount(), equalTo(0));
                assertNull(client.getCapturedPitRequest());
            } finally {
                terminate(threadPool);
            }
        } finally {
            client.shutdown();
        }
    }

    /**
     * After version negotiation, if the search request already contains a point-in-time id (e.g. resume or internal injection),
     * remote reindex must not send an extra {@code POST} to open PIT on the remote cluster.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexSkipsOpenPitWhenPointInTimeAlreadySet() throws Exception {

        final AtomicInteger pitOpenPostCount = new AtomicInteger();
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if (path.contains("_pit") && "POST".equals(method)) {
                    pitOpenPostCount.incrementAndGet();
                    respondJson(exchange, 200, REMOTE_PIT_OPEN_RESPONSE);
                    return;
                }
                if (path.equals("/") || path.isEmpty()) {
                    respondJson(exchange, 200, REMOTE_PIT_TEST_VERSION_JSON);
                    return;
                }
                if (path.contains("_search") && "POST".equals(method)) {
                    respondJson(exchange, 200, REMOTE_PIT_EMPTY_SEARCH_RESPONSE);
                    return;
                }
                if (path.contains("_pit") && "DELETE".equals(method)) {
                    respondJson(exchange, 200, "{}");
                    return;
                }
                exchange.sendResponseHeaders(404, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            BytesArray matchAll = new BytesArray("{\"match_all\":{}}");
            RemoteInfo remoteInfo = new RemoteInfo(
                "http",
                server.getAddress().getHostString(),
                server.getAddress().getPort(),
                null,
                matchAll,
                null,
                null,
                emptyMap(),
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(5)
            );

            ClusterService clusterService = mock(ClusterService.class);
            DiscoveryNode localNode = DiscoveryNodeUtils.builder("local-node").build();
            when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
            when(clusterService.localNode()).thenReturn(localNode);
            when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
            when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(Settings.EMPTY));

            ProjectResolver projectResolver = mock(ProjectResolver.class);
            when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

            TestThreadPool threadPool = new TestThreadPool(getTestName()) {
                @Override
                public ExecutorService executor(String name) {
                    return DIRECT_EXECUTOR_SERVICE;
                }
            };
            try {
                Environment environment = TestEnvironment.newEnvironment(Settings.builder().put("path.home", createTempDir()).build());
                ReindexSslConfig sslConfig = new ReindexSslConfig(environment.settings(), environment, mock(ResourceWatcherService.class));

                FeatureService featureService = mock(FeatureService.class);
                when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

                Reindexer reindexer = new Reindexer(
                    clusterService,
                    reindexSettingsFor(clusterService),
                    projectResolver,
                    mock(Client.class),
                    threadPool,
                    mock(ScriptService.class),
                    sslConfig,
                    null,
                    null,
                    mock(TransportService.class),
                    mock(ReindexRelocationNodePicker.class),
                    featureService,
                    mock(TaskResultsService.class),
                    noopCircuitBreakerService()
                );

                ReindexRequest request = new ReindexRequest();
                request.setDestIndex("dest");
                request.setRemoteInfo(remoteInfo);
                request.setSlices(1);
                request.getSearchRequest().indices(Strings.EMPTY_ARRAY);
                request.getSearchRequest()
                    .source(
                        new SearchSourceBuilder().pointInTimeBuilder(
                            new PointInTimeBuilder(new BytesArray("c29tZXBpdGlk")).setKeepAlive(TimeValue.timeValueMinutes(5))
                        )
                    );
                // ReindexRequest applies default scroll; PIT and scroll cannot both be set.
                request.getSearchRequest().scroll(null);
                assertNull(request.validate());

                BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                    randomTaskId(),
                    "reindex",
                    "reindex",
                    "test",
                    TaskId.EMPTY_TASK_ID,
                    Collections.emptyMap(),
                    false,
                    randomOrigin()
                );

                PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
                reindexer.initTask(
                    task,
                    request,
                    initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, mock(Client.class), l))
                );
                assertNotNull(initFuture.actionGet());
                assertThat("remote open PIT must be skipped when id already on request", pitOpenPostCount.get(), equalTo(0));
            } finally {
                terminate(threadPool);
            }
        } finally {
            server.stop(0);
        }
    }

    /**
     * When the remote cluster returns HTTP 429 (too many requests) for open PIT, the reindex request fails with that status
     * after retries are exhausted.
     */
    @SuppressForbidden(reason = "use http server for testing")
    public void testRemoteReindexingFailsWhenOpenPitIsRejected() throws Exception {

        AtomicInteger requestSeq = new AtomicInteger();
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                int seq = requestSeq.getAndIncrement();
                if (path.equals("/") || path.isEmpty()) {
                    respondJson(exchange, 200, REMOTE_PIT_TEST_VERSION_JSON);
                    return;
                }
                if (path.contains("_pit") && "POST".equals(method)) {
                    if (seq >= 1) {
                        exchange.sendResponseHeaders(TOO_MANY_REQUESTS.getStatus(), -1);
                        return;
                    }
                }
                exchange.sendResponseHeaders(404, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            runRemotePitTestWithMockServer(server, r -> r.setMaxRetries(0), initFuture -> {
                ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, initFuture::actionGet);
                assertThat(e.status(), equalTo(TOO_MANY_REQUESTS));
            });
        } finally {
            server.stop(0);
        }
    }

    /**
     * If {@link RestClient#close()} throws while shutting down after remote version or reindex work, the failure is logged at WARN
     * and the completion runnable still runs, so callers are not left hanging.
     */
    public void testCloseRestClientAndRunLogsWhenCloseThrows() throws IOException {
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(DIRECT_EXECUTOR_SERVICE);
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(Settings.EMPTY));
        Reindexer reindexer = new Reindexer(
            clusterService,
            reindexSettingsFor(clusterService),
            mock(ProjectResolver.class),
            mock(Client.class),
            threadPool,
            mock(ScriptService.class),
            mock(ReindexSslConfig.class),
            null,
            null,
            mock(TransportService.class),
            mock(ReindexRelocationNodePicker.class),
            mock(FeatureService.class),
            mock(TaskResultsService.class),
            noopCircuitBreakerService()
        );
        RestClient restClient = mock(RestClient.class);
        IOException ioException = new IOException("simulated close failure");
        doThrow(ioException).when(restClient).close();
        AtomicBoolean completion = new AtomicBoolean(false);
        MockLog.awaitLogger(
            () -> reindexer.closeRestClientAndRun(restClient, () -> completion.set(true)),
            Reindexer.class,
            new MockLog.SeenEventExpectation(
                "Failed to close RestClient after version lookup should be logged",
                Reindexer.class.getCanonicalName(),
                WARN,
                "Failed to close RestClient after version lookup"
            )
        );
        assertTrue(completion.get());
    }

    /**
     * Client that succeeds on OpenPointInTime and Search (empty results) but fails on ClosePointInTime.
     * Used to verify that PIT close failures are logged but don't propagate to the main listener.
     */
    private static final class ClosePitFailingClient extends NoOpClient {
        private final String closeFailureMessage;
        private final TestThreadPool threadPool;

        ClosePitFailingClient(String threadPoolName, String closeFailureMessage) {
            super(new TestThreadPool(threadPoolName), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
            this.threadPool = (TestThreadPool) super.threadPool();
            this.closeFailureMessage = closeFailureMessage;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportOpenPointInTimeAction.TYPE && request instanceof OpenPointInTimeRequest) {
                OpenPointInTimeResponse response = new OpenPointInTimeResponse(
                    new BytesArray("pit-id"),
                    1,
                    1,
                    0,
                    0,
                    SearchResponse.Clusters.EMPTY
                );
                listener.onResponse((Response) response);
                return;
            }
            if (action == TransportSearchAction.TYPE && request instanceof SearchRequest) {
                SearchResponse response = SearchResponseUtils.successfulResponse(
                    SearchHits.empty(new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0)
                );
                listener.onResponse((Response) response);
                response.decRef();
                return;
            }
            if (action == TransportClosePointInTimeAction.TYPE && request instanceof ClosePointInTimeRequest) {
                listener.onFailure(new RuntimeException(closeFailureMessage));
                return;
            }
            super.doExecute(action, request, listener);
        }

        void shutdown() {
            terminate(threadPool);
        }
    }

    /**
     * Client that fails when it receives an OpenPointInTimeRequest. Used to verify the local PIT path is taken.
     */
    private static final class OpenPitFailingClient extends NoOpClient {
        private final String failureMessage;
        private final TestThreadPool threadPool;

        OpenPitFailingClient(String threadPoolName, String failureMessage) {
            super(new TestThreadPool(threadPoolName), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
            this.threadPool = (TestThreadPool) super.threadPool();
            this.failureMessage = failureMessage;
        }

        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportOpenPointInTimeAction.TYPE && request instanceof OpenPointInTimeRequest) {
                listener.onFailure(new RuntimeException(failureMessage));
            } else {
                super.doExecute(action, request, listener);
            }
        }

        void shutdown() {
            terminate(threadPool);
        }
    }

    /**
     * Client that captures the OpenPointInTimeRequest when received and returns success.
     * Counts ClosePointInTimeRequest invocations. Used to verify PIT close behavior.
     */
    private static class OpenPitCapturingClient extends NoOpClient {
        private final AtomicInteger closeCount = new AtomicInteger(0);
        private final AtomicInteger openPitCount = new AtomicInteger(0);

        int getCloseCount() {
            return closeCount.get();
        }

        int getOpenPitCount() {
            return openPitCount.get();
        }

        private final TestThreadPool threadPool;
        private volatile OpenPointInTimeRequest capturedPitRequest;

        OpenPitCapturingClient(String threadPoolName) {
            super(new TestThreadPool(threadPoolName), TestProjectResolvers.DEFAULT_PROJECT_ONLY);
            this.threadPool = (TestThreadPool) super.threadPool();
        }

        OpenPointInTimeRequest getCapturedPitRequest() {
            return capturedPitRequest;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == TransportOpenPointInTimeAction.TYPE && request instanceof OpenPointInTimeRequest pitRequest) {
                openPitCount.incrementAndGet();
                capturedPitRequest = pitRequest;
                OpenPointInTimeResponse response = new OpenPointInTimeResponse(
                    new BytesArray("pit-id"),
                    1,
                    1,
                    0,
                    0,
                    SearchResponse.Clusters.EMPTY
                );
                listener.onResponse((Response) response);
                return;
            }
            if (action == TransportSearchAction.TYPE && request instanceof SearchRequest) {
                SearchResponse response = SearchResponseUtils.successfulResponse(
                    SearchHits.empty(new TotalHits(0, TotalHits.Relation.EQUAL_TO), 0)
                );
                listener.onResponse((Response) response);
                response.decRef();
                return;
            }
            if (action == TransportClosePointInTimeAction.TYPE && request instanceof ClosePointInTimeRequest) {
                closeCount.incrementAndGet();
                listener.onResponse((Response) new ClosePointInTimeResponse(true, 1));
                return;
            }
            super.doExecute(action, request, listener);
        }

        void shutdown() {
            terminate(threadPool);
        }
    }

    /**
     * Runs slice child {@link ReindexAction} requests by delegating to the same {@link Reindexer} (see {@code reindexerRef}).
     */
    private static final class SlicedLocalPitReindexClient extends OpenPitCapturingClient {
        private final ClusterService clusterService;
        private final AtomicReference<Reindexer> reindexerRef;
        private final AtomicLong nextChildTaskId;

        SlicedLocalPitReindexClient(
            String threadPoolName,
            ClusterService clusterService,
            AtomicReference<Reindexer> reindexerRef,
            long firstChildTaskId
        ) {
            super(threadPoolName);
            this.clusterService = clusterService;
            this.reindexerRef = reindexerRef;
            this.nextChildTaskId = new AtomicLong(firstChildTaskId);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (action == ReindexAction.INSTANCE && request instanceof ReindexRequest rr && rr.getParentTask().isSet()) {
                Reindexer reindexer = reindexerRef.get();
                assertNotNull("Reindexer must be set before slice execution", reindexer);
                long childId = nextChildTaskId.getAndIncrement();
                TaskId workerTaskId = new TaskId(clusterService.localNode().getId(), childId);
                BulkByPaginatedSearchTask workerTask = new BulkByPaginatedSearchTask(
                    workerTaskId,
                    "reindex",
                    ReindexAction.NAME,
                    rr.getDescription(),
                    rr.getParentTask(),
                    Collections.emptyMap(),
                    false,
                    new ResumeInfo.RelocationOrigin(workerTaskId, System.currentTimeMillis())
                );
                ActionListener<BulkByPaginatedSearchResponse> bulkListener = (ActionListener<BulkByPaginatedSearchResponse>) listener;
                reindexer.initTask(
                    workerTask,
                    rr,
                    ActionListener.wrap(v -> reindexer.execute(workerTask, rr, this, bulkListener), bulkListener::onFailure)
                );
                return;
            }
            super.doExecute(action, request, listener);
        }
    }

    // --- helpers ---

    private static final String REMOTE_PIT_TEST_VERSION_JSON = "{\"version\":{\"number\":\"7.10.0\"},\"tagline\":\"You Know, for Search\"}";
    private static final String REMOTE_PIT_OPEN_RESPONSE = "{\"id\":\"c29tZXBpdGlk\"}";
    private static final String REMOTE_PIT_EMPTY_SEARCH_RESPONSE = "{"
        + "\"_scroll_id\":\"scroll1\","
        + "\"timed_out\":false,"
        + "\"hits\":{"
        + "\"total\":0,"
        + "\"hits\":[]"
        + "},"
        + "\"_shards\":{"
        + "\"total\":1,"
        + "\"successful\":1,"
        + "\"failed\":0"
        + "}"
        + "}";

    /**
     * Creates a MockHttpServer that handles the full remote PIT flow (version, open PIT, search, close PIT).
     * For requests matching the predicate, the customHandler is used; otherwise standard success responses are returned.
     */
    @SuppressForbidden(reason = "use http server for testing")
    private HttpServer createRemotePitMockServer(BiPredicate<String, String> useCustomHandler, Consumer<HttpExchange> customHandler)
        throws IOException {
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            if (useCustomHandler.test(path, method)) {
                customHandler.accept(exchange);
            } else if (path.equals("/") || path.isEmpty()) {
                respondJson(exchange, 200, REMOTE_PIT_TEST_VERSION_JSON);
            } else if (path.contains("_pit") && "POST".equals(method)) {
                respondJson(exchange, 200, REMOTE_PIT_OPEN_RESPONSE);
            } else if (path.contains("_search") && "POST".equals(method)) {
                respondJson(exchange, 200, REMOTE_PIT_EMPTY_SEARCH_RESPONSE);
            } else if (path.contains("_search/scroll") && "DELETE".equals(method)) {
                exchange.sendResponseHeaders(200, -1);
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
            exchange.close();
        });
        return server;
    }

    /**
     * Returns the first value for {@code paramName} in a raw HTTP query string, URL-decoded, or {@code null} if absent.
     */
    @Nullable
    private static String parseRawQueryParam(String rawQuery, String paramName) {
        if (rawQuery == null) {
            return null;
        }
        for (String part : rawQuery.split("&")) {
            int eq = part.indexOf('=');
            if (eq > 0 && paramName.equals(part.substring(0, eq))) {
                return URLDecoder.decode(part.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static void respondJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    /**
     * Builds a {@link RemoteInfo} pointing at {@code server} that carries a password-bearing {@link SecureString}, so tests can assert
     * the credential's lifecycle (owned and closed by {@link Reindexer}).
     */
    @SuppressForbidden(reason = "use http server for testing")
    private static RemoteInfo remoteInfoWithPassword(HttpServer server, SecureString password) {
        return new RemoteInfo(
            "http",
            server.getAddress().getHostString(),
            server.getAddress().getPort(),
            null,
            new BytesArray("{\"match_all\":{}}"),
            randomAlphaOfLength(8),
            password,
            emptyMap(),
            TimeValue.timeValueSeconds(5),
            TimeValue.timeValueSeconds(5)
        );
    }

    /**
     * Runs a remote PIT reindex test against a MockHttpServer. The server must already be started.
     */
    @SuppressForbidden(reason = "use http server for testing")
    private void runRemotePitTestWithMockServer(
        HttpServer server,
        Consumer<ReindexRequest> requestConfigurer,
        CheckedConsumer<PlainActionFuture<BulkByPaginatedSearchResponse>, Exception> assertions
    ) throws Exception {
        runRemotePitTestWithMockServer(server, requestConfigurer, assertions, Settings.EMPTY);
    }

    /**
     * @param pitKeepAliveLayerSettings settings layer passed to {@link #clusterSettingsForReindexPit} for
     *                                   {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING}
     */
    @SuppressForbidden(reason = "use http server for testing")
    private void runRemotePitTestWithMockServer(
        HttpServer server,
        Consumer<ReindexRequest> requestConfigurer,
        CheckedConsumer<PlainActionFuture<BulkByPaginatedSearchResponse>, Exception> assertions,
        Settings pitKeepAliveLayerSettings
    ) throws Exception {
        BytesArray matchAll = new BytesArray("{\"match_all\":{}}");
        RemoteInfo remoteInfo = new RemoteInfo(
            "http",
            server.getAddress().getHostString(),
            server.getAddress().getPort(),
            null,
            matchAll,
            null,
            null,
            emptyMap(),
            TimeValue.timeValueSeconds(5),
            TimeValue.timeValueSeconds(5)
        );

        ReindexRequest request = new ReindexRequest();
        request.setSourceIndices("source");
        request.setDestIndex("dest");
        request.setRemoteInfo(remoteInfo);
        request.setSlices(1);
        requestConfigurer.accept(request);

        ClusterService clusterService = mock(ClusterService.class);
        DiscoveryNode localNode = DiscoveryNodeUtils.builder("local-node").build();
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(pitKeepAliveLayerSettings));

        ProjectResolver projectResolver = mock(ProjectResolver.class);
        when(projectResolver.getProjectState(any())).thenReturn(ClusterState.EMPTY_STATE.projectState(Metadata.DEFAULT_PROJECT_ID));

        TestThreadPool threadPool = new TestThreadPool(getTestName()) {
            @Override
            public ExecutorService executor(String name) {
                return DIRECT_EXECUTOR_SERVICE;
            }
        };
        try {
            Environment environment = TestEnvironment.newEnvironment(Settings.builder().put("path.home", createTempDir()).build());
            ReindexSslConfig sslConfig = new ReindexSslConfig(environment.settings(), environment, mock(ResourceWatcherService.class));

            FeatureService featureService = mock(FeatureService.class);
            when(featureService.clusterHasFeature(any(), eq(ReindexPlugin.REINDEX_PIT_SEARCH_FEATURE))).thenReturn(true);

            Reindexer reindexer = new Reindexer(
                clusterService,
                reindexSettingsFor(clusterService),
                projectResolver,
                mock(Client.class),
                threadPool,
                mock(ScriptService.class),
                sslConfig,
                null,
                null,
                mock(TransportService.class),
                mock(ReindexRelocationNodePicker.class),
                featureService,
                mock(TaskResultsService.class),
                noopCircuitBreakerService()
            );

            BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
                randomTaskId(),
                "reindex",
                "reindex",
                "test",
                TaskId.EMPTY_TASK_ID,
                Collections.emptyMap(),
                false,
                randomOrigin()
            );

            PlainActionFuture<BulkByPaginatedSearchResponse> initFuture = new PlainActionFuture<>();
            reindexer.initTask(
                task,
                request,
                initFuture.delegateFailure((l, v) -> reindexer.execute(task, request, mock(Client.class), l))
            );
            assertions.accept(initFuture);
        } finally {
            terminate(threadPool);
        }
    }

    private BulkByPaginatedSearchResponse reindexResponseWithBulkAndSearchFailures(
        final List<BulkItemResponse.Failure> bulkFailures,
        List<PaginatedSearchFailure> searchFailures
    ) {
        return new BulkByPaginatedSearchResponse(
            TimeValue.ZERO,
            new BulkByPaginatedSearchTask.Status(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
            bulkFailures,
            searchFailures,
            false
        );
    }

    private BulkByPaginatedSearchResponse reindexResponseWithPitId(BytesReference pitId) {
        return new BulkByPaginatedSearchResponse(
            TimeValue.ZERO,
            new BulkByPaginatedSearchTask.Status(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
            List.of(),
            List.of(),
            false,
            null,
            pitId
        );
    }

    private BulkByPaginatedSearchResponse reindexResponseWithResumeInfo() {
        return reindexResponseWithResumeInfo(randomOrigin());
    }

    private BulkByPaginatedSearchResponse reindexResponseWithResumeInfo(ResumeInfo.RelocationOrigin origin) {
        final var workerResumeInfo = new ResumeInfo.ScrollWorkerResumeInfo(
            "test-scroll-id",
            System.nanoTime(),
            new BulkByPaginatedSearchTask.Status(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, timeValueMillis(0), 0f, null, timeValueMillis(0)),
            null
        );
        return new BulkByPaginatedSearchResponse(
            TimeValue.MINUS_ONE,
            new BulkByPaginatedSearchTask.Status(List.of(), null, 0f),
            List.of(),
            List.of(),
            false,
            new ResumeInfo(origin, workerResumeInfo, null)
        );
    }

    private static BulkByPaginatedSearchTask createNonSlicedWorkerTask() {
        return nonSlicedWorkerTaskWithOrigin(randomOrigin());
    }

    private static BulkByPaginatedSearchTask nonSlicedWorkerTaskWithOrigin(ResumeInfo.RelocationOrigin origin) {
        BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
            randomTaskId(),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            TaskId.EMPTY_TASK_ID,
            Map.of(),
            randomBoolean(),
            origin
        );
        task.setWorker(Float.POSITIVE_INFINITY, null);
        return task;
    }

    private static BulkByPaginatedSearchTask createSliceWorkerTask() {
        BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
            randomTaskId(),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            new TaskId("node", 1),
            Map.of(),
            randomBoolean(),
            randomOrigin()
        );
        task.setWorker(randomFloat(), 0);
        return task;
    }

    private static BulkByPaginatedSearchTask createLeaderTask() {
        BulkByPaginatedSearchTask task = new BulkByPaginatedSearchTask(
            randomTaskId(),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            TaskId.EMPTY_TASK_ID,
            Map.of(),
            randomBoolean(),
            randomOrigin()
        );
        task.setWorkerCount(randomIntBetween(2, 10), Float.POSITIVE_INFINITY);
        return task;
    }

    private static BulkByPaginatedSearchTask createTaskWithParentIdAndRelocationEnabled(final TaskId parentTaskId) {
        return new BulkByPaginatedSearchTask(
            new TaskId(randomAlphaOfLength(10), 987),
            "test_type",
            "test_action",
            "test",
            parentTaskId,
            Collections.emptyMap(),
            true,
            randomOrigin()
        );
    }

    private static CircuitBreakerService noopCircuitBreakerService() {
        CircuitBreakerService service = mock(CircuitBreakerService.class);
        when(service.getBreaker(CircuitBreaker.REQUEST)).thenReturn(NoopCircuitBreaker.INSTANCE);
        return service;
    }

    private static Reindexer reindexerWithRelocation() {
        final TaskManager taskManager = mock(TaskManager.class);
        final TransportService transportService = mock(TransportService.class);
        when(transportService.getTaskManager()).thenReturn(taskManager);
        return reindexerWithRelocation(mock(ClusterService.class), transportService);
    }

    private static Reindexer reindexerWithRelocation(ClusterService clusterService, TransportService transportService) {
        return reindexerWithRelocation(clusterService, transportService, mock(TaskResultsService.class));
    }

    private static Reindexer reindexerWithRelocation(
        ClusterService clusterService,
        TransportService transportService,
        TaskResultsService taskResultsService
    ) {
        return reindexerWithRelocation(clusterService, transportService, taskResultsService, mock(Client.class));
    }

    private static Reindexer reindexerWithRelocation(
        ClusterService clusterService,
        TransportService transportService,
        TaskResultsService taskResultsService,
        Client searchClient
    ) {
        return reindexerWithRelocation(clusterService, transportService, taskResultsService, searchClient, relocationNodePicker());
    }

    private static Reindexer reindexerWithRelocation(
        ClusterService clusterService,
        TransportService transportService,
        ReindexRelocationNodePicker relocationNodePicker
    ) {
        return reindexerWithRelocation(
            clusterService,
            transportService,
            mock(TaskResultsService.class),
            mock(Client.class),
            relocationNodePicker
        );
    }

    private static Reindexer reindexerWithRelocation(
        ClusterService clusterService,
        TransportService transportService,
        TaskResultsService taskResultsService,
        Client searchClient,
        ReindexRelocationNodePicker relocationNodePicker
    ) {
        final ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(mock(ExecutorService.class));
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(Settings.EMPTY));
        return new Reindexer(
            clusterService,
            reindexSettingsFor(clusterService),
            mock(ProjectResolver.class),
            searchClient,
            threadPool,
            mock(ScriptService.class),
            mock(ReindexSslConfig.class),
            null,
            null,
            transportService,
            relocationNodePicker,
            // Will default REINDEX_PIT_SEARCH_FEATURE to false
            mock(FeatureService.class),
            taskResultsService,
            noopCircuitBreakerService()
        );
    }

    private static final DiscoveryNode RELOCATION_TARGET_NODE = DiscoveryNodeUtils.builder("target-node").build();

    private static ReindexRelocationNodePicker relocationNodePicker() {
        return (nodes, nodeShutdowns) -> Optional.of(RELOCATION_TARGET_NODE.getId());
    }

    private static ClusterService relocationClusterService() {
        return relocationClusterService(NodesShutdownMetadata.EMPTY);
    }

    private static ClusterService relocationClusterService(NodesShutdownMetadata nodeShutdowns) {
        final ClusterService clusterService = mock(ClusterService.class);
        final ClusterState clusterState = mock(ClusterState.class);
        final DiscoveryNodes discoveryNodes = mock(DiscoveryNodes.class);
        final Metadata metadata = mock(Metadata.class);
        final DiscoveryNode sourceNode = DiscoveryNodeUtils.builder("source-node").build();
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterService.localNode()).thenReturn(sourceNode);
        when(clusterState.nodes()).thenReturn(discoveryNodes);
        when(clusterState.metadata()).thenReturn(metadata);
        when(metadata.nodeShutdowns()).thenReturn(nodeShutdowns);
        when(discoveryNodes.get(RELOCATION_TARGET_NODE.getId())).thenReturn(RELOCATION_TARGET_NODE);
        return clusterService;
    }

    private static TransportService relocationTransportService(AtomicReference<ResumeBulkByPaginatedSearchRequest> capturedRequest) {
        final TransportService transportService = mock(TransportService.class);
        doAnswer(invocation -> {
            capturedRequest.set(invocation.getArgument(2));
            TransportResponseHandler<ResumeBulkByPaginatedSearchResponse> handler = invocation.getArgument(3);
            handler.handleResponse(new ResumeBulkByPaginatedSearchResponse(new TaskId("target-node:123")));
            return null;
        }).when(transportService)
            .sendRequest(eq(RELOCATION_TARGET_NODE), eq(ResumeReindexAction.NAME), any(ResumeBulkByPaginatedSearchRequest.class), any());
        return transportService;
    }

    /// Like [#relocationTransportService] but accepts any target node and records which one was sent to.
    private static TransportService nodeCapturingRelocationTransportService(AtomicReference<DiscoveryNode> targetNode) {
        final TransportService transportService = mock(TransportService.class);
        doAnswer(invocation -> {
            final DiscoveryNode target = invocation.getArgument(0);
            targetNode.set(target);
            TransportResponseHandler<ResumeBulkByPaginatedSearchResponse> handler = invocation.getArgument(3);
            handler.handleResponse(new ResumeBulkByPaginatedSearchResponse(new TaskId(target.getId(), randomNonNegativeLong())));
            return null;
        }).when(transportService)
            .sendRequest(any(DiscoveryNode.class), eq(ResumeReindexAction.NAME), any(ResumeBulkByPaginatedSearchRequest.class), any());
        return transportService;
    }

    private static DiscoveryNode dataNode(String nodeId) {
        return DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.DATA_ROLE)).build();
    }

    private static ClusterState clusterState(DiscoveryNodes nodes, NodesShutdownMetadata nodeShutdowns) {
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().putCustom(NodesShutdownMetadata.TYPE, nodeShutdowns))
            .build();
    }

    private static SingleNodeShutdownMetadata shutdownMarker(String nodeId) {
        return SingleNodeShutdownMetadata.builder()
            .setNodeId(nodeId)
            .setStartedAtMillis(randomMillisUpToYear9999())
            .setType(SingleNodeShutdownMetadata.Type.SIGTERM)
            .setReason(randomAlphaOfLengthBetween(5, 20))
            .setGracePeriod(randomPositiveTimeValue())
            .build();
    }

    private static ReindexRequest reindexRequest() {
        return new ReindexRequest();
    }

    private static ResumeInfo.RelocationOrigin randomOrigin() {
        return new ResumeInfo.RelocationOrigin(randomRealTaskId(), randomNonNegativeLong());
    }

    private static TaskId randomTaskId() {
        return randomBoolean() ? TaskId.EMPTY_TASK_ID : randomRealTaskId();
    }

    private static TaskId randomRealTaskId() {
        return new TaskId(randomAlphaOfLength(10), randomNonNegativeLong());
    }

    private static ClusterService clusterServiceMock() {
        final ClusterService clusterService = mock(ClusterService.class);
        final DiscoveryNode localNode = DiscoveryNodeUtils.builder("local-node").build();
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(Settings.EMPTY));
        return clusterService;
    }

    private static ClusterSettings clusterSettingsForReindexPit(Settings nodeSettings) {
        return new ClusterSettings(
            nodeSettings,
            Set.of(
                ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING,
                ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING,
                ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING
            )
        );
    }

    private static ReindexSettings reindexSettingsFor(ClusterService clusterService) {
        return new ReindexSettings(clusterService.getClusterSettings());
    }

    private static ClusterService clusterServiceMockWithReindexPitKeepAlive(TimeValue keepAlive) {
        final Settings clusterLayerSettings = Settings.builder()
            .put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), keepAlive.getStringRep())
            .build();
        final ClusterService clusterService = mock(ClusterService.class);
        final DiscoveryNode localNode = DiscoveryNodeUtils.builder("local-node").build();
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettingsForReindexPit(clusterLayerSettings));
        return clusterService;
    }
}
