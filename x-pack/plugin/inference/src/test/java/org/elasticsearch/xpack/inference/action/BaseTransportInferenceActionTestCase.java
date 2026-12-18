/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.inference.InferenceService;
import org.elasticsearch.inference.InferenceServiceRegistry;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.Model;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.telemetry.InferenceStats;
import org.elasticsearch.license.MockLicenseState;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.inference.InferenceCaller;
import org.elasticsearch.xpack.core.inference.InferenceContext;
import org.elasticsearch.xpack.core.inference.InferenceContextTests;
import org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.inference.InferencePlugin;
import org.elasticsearch.xpack.inference.action.task.StreamingTaskManager;
import org.elasticsearch.xpack.inference.registry.InferenceEndpointRegistry;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Flow;
import java.util.function.Consumer;

import static org.elasticsearch.inference.telemetry.InferenceStats.INFERENCE_SOURCE_ATTRIBUTE;
import static org.elasticsearch.inference.telemetry.InferenceStats.SERVICE_ATTRIBUTE;
import static org.elasticsearch.inference.telemetry.InferenceStats.STATUS_CODE_ATTRIBUTE;
import static org.elasticsearch.inference.telemetry.InferenceStats.TASK_TYPE_ATTRIBUTE;
import static org.elasticsearch.telemetry.metric.MetricAttributes.ERROR_TYPE;
import static org.elasticsearch.telemetry.metric.MetricAttributes.ES_PRODUCT_ORIGIN;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.isA;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.assertArg;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public abstract class BaseTransportInferenceActionTestCase<Request extends BaseInferenceActionRequest> extends ESTestCase {
    private MockLicenseState licenseState;
    private InferenceEndpointRegistry inferenceEndpointRegistry;
    private StreamingTaskManager streamingTaskManager;
    private BaseTransportInferenceAction<Request> action;
    private ThreadPool threadPool;

    protected static final String serviceId = "serviceId";
    protected final TaskType taskType;
    protected static final String inferenceId = "inferenceEntityId";
    protected InferenceServiceRegistry serviceRegistry;
    protected InferenceStats inferenceStats;
    protected LongCounter mockRequestCountCounter;
    protected LongHistogram mockInferenceDurationHistogram;
    protected TransportService transportService;

    public BaseTransportInferenceActionTestCase(TaskType taskType) {
        this.taskType = taskType;
    }

    @Before
    public void initMocks() throws Exception {
        ActionFilters actionFilters = mock();
        threadPool = mock();
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        transportService = mock();
        when(transportService.getLocalNode()).thenReturn(DiscoveryNodeUtils.create("local_node"));
        licenseState = mock();
        inferenceEndpointRegistry = mock();
        serviceRegistry = mock();
        mockRequestCountCounter = mock(LongCounter.class);
        mockInferenceDurationHistogram = mock(LongHistogram.class);
        inferenceStats = new InferenceStats(mockRequestCountCounter, mockInferenceDurationHistogram, mock(LongHistogram.class), Map.of());
        streamingTaskManager = mock();

        action = createAction(
            transportService,
            actionFilters,
            licenseState,
            inferenceEndpointRegistry,
            serviceRegistry,
            inferenceStats,
            streamingTaskManager,
            threadPool
        );

        mockValidLicenseState();
    }

    protected abstract BaseTransportInferenceAction<Request> createAction(
        TransportService transportService,
        ActionFilters actionFilters,
        MockLicenseState licenseState,
        InferenceEndpointRegistry inferenceEndpointRegistry,
        InferenceServiceRegistry serviceRegistry,
        InferenceStats inferenceStats,
        StreamingTaskManager streamingTaskManager,
        ThreadPool threadPool
    );

    protected abstract Request createRequest();

    public void testMetricsAfterModelRegistryError() {
        var expectedException = new IllegalStateException("hello");
        var expectedError = expectedException.getClass().getSimpleName();

        doAnswer(ans -> {
            ActionListener<?> listener = ans.getArgument(1);
            listener.onFailure(expectedException);
            return null;
        }).when(inferenceEndpointRegistry).getEndpoint(any(), any());

        doExecute(taskType);

        verify(mockInferenceDurationHistogram).record(anyLong(), eq(Map.of(ERROR_TYPE, expectedError)));
    }

    protected ActionListener<InferenceAction.Response> doExecute(TaskType taskType) {
        return doExecute(taskType, false);
    }

    protected ActionListener<InferenceAction.Response> doExecute(TaskType taskType, boolean stream) {
        Request request = createRequest();
        when(request.getInferenceEntityId()).thenReturn(inferenceId);
        when(request.getTaskType()).thenReturn(taskType);
        when(request.isStreaming()).thenReturn(stream);
        when(request.getContext()).thenReturn(InferenceContext.EMPTY_INSTANCE);
        ActionListener<InferenceAction.Response> listener = spy(new ActionListener<>() {
            @Override
            public void onResponse(InferenceAction.Response o) {}

            @Override
            public void onFailure(Exception e) {}
        });
        action.doExecute(mock(), request, listener);
        return listener;
    }

    public void testMetricsAfterMissingService() {
        mockInferenceEndpointRegistry(taskType);

        when(serviceRegistry.getService(any())).thenReturn(Optional.empty());

        var listener = doExecute(taskType);

        verify(listener).onFailure(assertArg(e -> {
            assertThat(e, isA(ElasticsearchException.class));
            assertThat(e.getMessage(), is("Unknown service [" + serviceId + "] for model [" + inferenceId + "]"));
            assertThat(((ElasticsearchException) e).status(), is(RestStatus.BAD_REQUEST));
        }));
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(
                Map.of(
                    SERVICE_ATTRIBUTE,
                    serviceId,
                    TASK_TYPE_ATTRIBUTE,
                    taskType.toString(),
                    STATUS_CODE_ATTRIBUTE,
                    RestStatus.BAD_REQUEST.getStatus(),
                    ERROR_TYPE,
                    String.valueOf(RestStatus.BAD_REQUEST.getStatus())
                )
            )
        );
    }

    protected void mockInferenceEndpointRegistry(TaskType expectedTaskType) {
        doAnswer(ans -> {
            ActionListener<Model> listener = ans.getArgument(1);
            listener.onResponse(mockModel(expectedTaskType));
            return null;
        }).when(inferenceEndpointRegistry).getEndpoint(any(), any());
    }

    public void testMetricsAfterUnknownTaskType() {
        var modelTaskType = TaskType.RERANK;
        var requestTaskType = TaskType.SPARSE_EMBEDDING;
        mockInferenceEndpointRegistry(modelTaskType);
        when(serviceRegistry.getService(any())).thenReturn(Optional.of(mock()));

        var listener = doExecute(requestTaskType);

        verify(listener).onFailure(assertArg(e -> {
            assertThat(e, isA(ElasticsearchException.class));
            assertThat(
                e.getMessage(),
                is(
                    "Incompatible task_type, the requested type ["
                        + requestTaskType
                        + "] does not match the model type ["
                        + modelTaskType
                        + "]"
                )
            );
            assertThat(((ElasticsearchException) e).status(), is(RestStatus.BAD_REQUEST));
        }));
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(
                Map.of(
                    SERVICE_ATTRIBUTE,
                    serviceId,
                    TASK_TYPE_ATTRIBUTE,
                    modelTaskType.toString(),
                    STATUS_CODE_ATTRIBUTE,
                    RestStatus.BAD_REQUEST.getStatus(),
                    ERROR_TYPE,
                    String.valueOf(RestStatus.BAD_REQUEST.getStatus())
                )
            )
        );
    }

    public void testMetricsAfterInferError() {
        var expectedException = new IllegalStateException("hello");
        var expectedError = expectedException.getClass().getSimpleName();
        mockService(listener -> listener.onFailure(expectedException));

        var listener = doExecute(taskType);

        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString(), ERROR_TYPE, expectedError))
        );
    }

    public void testMetricsAfterStreamUnsupported() {
        var expectedStatus = RestStatus.METHOD_NOT_ALLOWED;
        var expectedError = String.valueOf(expectedStatus.getStatus());
        mockService(l -> {});

        var listener = doExecute(taskType, true);

        verify(listener).onFailure(assertArg(e -> {
            assertThat(e, isA(ElasticsearchException.class));
            var ese = (ElasticsearchException) e;
            assertThat(ese.getMessage(), is("Streaming is not allowed for service [" + serviceId + "]."));
            assertThat(ese.status(), is(expectedStatus));
        }));
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(
                Map.of(
                    SERVICE_ATTRIBUTE,
                    serviceId,
                    TASK_TYPE_ATTRIBUTE,
                    taskType.toString(),
                    STATUS_CODE_ATTRIBUTE,
                    expectedStatus.getStatus(),
                    ERROR_TYPE,
                    expectedError
                )
            )
        );
    }

    public void testMetricsAfterInferSuccess() {
        mockService(listener -> listener.onResponse(mock()));

        var listener = doExecute(taskType);

        verify(listener).onResponse(any());
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString(), STATUS_CODE_ATTRIBUTE, 200))
        );
    }

    public void testRequestCountMetricsHaveNoStatusCode() {
        mockService(listener -> listener.onResponse(mock()));

        doExecute(taskType);

        verify(mockRequestCountCounter).incrementBy(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString()))
        );
    }

    public void testMetricsAfterStreamInferSuccess() {
        mockStreamResponse(Flow.Subscriber::onComplete).subscribe(mock());
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString(), STATUS_CODE_ATTRIBUTE, 200))
        );
    }

    public void testMetricsAfterStreamInferFailure() {
        var expectedException = new IllegalStateException("hello");
        var expectedError = expectedException.getClass().getSimpleName();
        mockStreamResponse(subscriber -> subscriber.onError(expectedException)).subscribe(mock());
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString(), ERROR_TYPE, expectedError))
        );
    }

    public void testMetricsAfterStreamCancel() {
        var response = mockStreamResponse(s -> s.onSubscribe(mock()));
        response.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.cancel();
            }

            @Override
            public void onNext(InferenceServiceResults.Result item) {

            }

            @Override
            public void onError(Throwable throwable) {

            }

            @Override
            public void onComplete() {

            }
        });

        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString(), STATUS_CODE_ATTRIBUTE, 200))
        );
    }

    public void testStoresTheCallerInTheThreadContext() {
        var threadContext = new ThreadContext(Settings.EMPTY);
        when(threadPool.getThreadContext()).thenReturn(threadContext);
        mockInferenceEndpointRegistry(taskType);
        mockService(listener -> listener.onResponse(mock()));

        var caller = new InferenceCaller("alice", "alice@example.com");
        Request request = createRequest();
        when(request.getContext()).thenReturn(InferenceContext.EMPTY_INSTANCE);
        when(request.getCaller()).thenReturn(caller);
        when(request.getInferenceEntityId()).thenReturn(inferenceId);
        when(request.getTaskType()).thenReturn(taskType);

        action.doExecute(mock(), request, ActionListener.noop());

        assertThat(InferenceCaller.get(threadContext), is(caller));
    }

    public void testAttributionHeadersPresentInThreadContextIfPresent() {
        String productUseCase = "product-use-case";
        String interactionId = "interaction-id";
        String productSolution = "security";
        String productFeature = "attack_discovery";
        String traceId = "trace-id";
        String userId = "user-id";
        String spaceId = "space-id";

        InferenceContext context = InferenceContextTests.context(
            productUseCase,
            productSolution,
            productFeature,
            interactionId,
            traceId,
            userId,
            spaceId
        );
        ThreadContext threadContext = executeWithInferenceContext(context, new ThreadContext(Settings.EMPTY));

        assertThat(threadContext.getHeader("X-elastic-product-use-case"), is(productUseCase));
        assertThat(threadContext.getHeader("X-Elastic-Inference-Interaction-Id"), is(interactionId));
        assertThat(threadContext.getHeader("X-elastic-product-solution"), is(productSolution));
        assertThat(threadContext.getHeader("X-elastic-product-feature"), is(productFeature));
        assertThat(threadContext.getHeader("X-Elastic-Trace-Id"), is(traceId));
        assertThat(threadContext.getHeader("X-Elastic-User-Id"), is(userId));
        assertThat(threadContext.getHeader("X-Elastic-Space-Id"), is(spaceId));
    }

    public void testExistingThreadContextHeadersTakePrecedenceOverInferenceContext() {
        InferenceContext context = InferenceContextTests.context(
            "context-use-case",
            "context-solution",
            "context-feature",
            "context-interaction"
        );
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader("X-elastic-product-use-case", "existing-use-case");
        threadContext.putHeader("X-Elastic-Inference-Interaction-Id", "existing-interaction");
        threadContext.putHeader("X-elastic-product-solution", "existing-solution");
        threadContext.putHeader("X-elastic-product-feature", "existing-feature");

        executeWithInferenceContext(context, threadContext);

        assertThat(threadContext.getHeader("X-elastic-product-use-case"), is("existing-use-case"));
        assertThat(threadContext.getHeader("X-Elastic-Inference-Interaction-Id"), is("existing-interaction"));
        assertThat(threadContext.getHeader("X-elastic-product-solution"), is("existing-solution"));
        assertThat(threadContext.getHeader("X-elastic-product-feature"), is("existing-feature"));
    }

    public void testExistingEmptyThreadContextHeaderIsNotReplaced() {
        InferenceContext context = InferenceContextTests.context(
            "context-use-case",
            "context-solution",
            "context-feature",
            "context-interaction"
        );
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader("X-elastic-product-use-case", "");
        threadContext.putHeader("X-elastic-product-solution", "");

        executeWithInferenceContext(context, threadContext);

        assertThat(threadContext.getHeader("X-elastic-product-use-case"), is(""));
        assertThat(threadContext.getHeader("X-elastic-product-solution"), is(""));
        assertThat(threadContext.getHeader("X-elastic-product-feature"), is("context-feature"));
        assertThat(threadContext.getHeader("X-Elastic-Inference-Interaction-Id"), is("context-interaction"));
        verify(mockRequestCountCounter).incrementBy(
            anyLong(),
            eq(Map.of(SERVICE_ATTRIBUTE, serviceId, TASK_TYPE_ATTRIBUTE, taskType.toString()))
        );
    }

    public void testMetricsUseOnlyUseCaseAndOriginFromRestoredAttribution() {
        var context = InferenceContextTests.context(
            "Security_AI_Assistant",
            "security",
            "attack_discovery",
            "interaction",
            "trace",
            "user",
            ""
        );
        var threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "Kibana");

        executeWithInferenceContext(context, threadContext);

        var expected = Map.<String, Object>of(
            SERVICE_ATTRIBUTE,
            serviceId,
            TASK_TYPE_ATTRIBUTE,
            taskType.toString(),
            INFERENCE_SOURCE_ATTRIBUTE,
            "security_ai_assistant",
            ES_PRODUCT_ORIGIN,
            "kibana"
        );
        verify(mockRequestCountCounter).incrementBy(anyLong(), eq(expected));
        var withStatus = new HashMap<>(expected);
        withStatus.put(STATUS_CODE_ATTRIBUTE, 200);
        verify(mockInferenceDurationHistogram).record(anyLong(), eq(withStatus));
    }

    public void testMetricsUseTheAttributionSnapshotTakenBeforeInference() {
        var threadContext = new ThreadContext(Settings.EMPTY);

        executeWithInferenceContext(new InferenceContext("security_ai_assistant"), threadContext, listener -> {
            threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "kibana");
            listener.onResponse(mock());
        });

        assertThat(threadContext.getHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER), is("kibana"));
        verify(mockInferenceDurationHistogram).record(
            anyLong(),
            eq(
                Map.of(
                    SERVICE_ATTRIBUTE,
                    serviceId,
                    TASK_TYPE_ATTRIBUTE,
                    taskType.toString(),
                    INFERENCE_SOURCE_ATTRIBUTE,
                    "security_ai_assistant",
                    STATUS_CODE_ATTRIBUTE,
                    200
                )
            )
        );
    }

    private ThreadContext executeWithInferenceContext(InferenceContext context, ThreadContext threadContext) {
        return executeWithInferenceContext(context, threadContext, listener -> listener.onResponse(mock()));
    }

    private ThreadContext executeWithInferenceContext(
        InferenceContext context,
        ThreadContext threadContext,
        Consumer<ActionListener<InferenceServiceResults>> serviceAction
    ) {
        when(threadPool.getThreadContext()).thenReturn(threadContext);

        mockInferenceEndpointRegistry(taskType);
        mockService(serviceAction);

        Request request = createRequest();
        when(request.getContext()).thenReturn(context);
        when(request.getInferenceEntityId()).thenReturn(inferenceId);
        when(request.getTaskType()).thenReturn(taskType);
        when(request.isStreaming()).thenReturn(false);

        action.doExecute(mock(), request, ActionListener.noop());
        return threadContext;
    }

    protected Flow.Publisher<InferenceServiceResults.Result> mockStreamResponse(Consumer<Flow.Subscriber<?>> action) {
        mockService(true, Set.of(), listener -> {
            Flow.Processor<ChunkedToXContent, ChunkedToXContent> taskProcessor = mock();
            doAnswer(innerAns -> {
                action.accept(innerAns.getArgument(0));
                return null;
            }).when(taskProcessor).subscribe(any());
            when(streamingTaskManager.<ChunkedToXContent>create(any(), any())).thenReturn(taskProcessor);
            var inferenceServiceResults = mock(InferenceServiceResults.class);
            when(inferenceServiceResults.publisher()).thenReturn(mock());
            listener.onResponse(inferenceServiceResults);
        });

        var listener = doExecute(taskType, true);
        var captor = ArgumentCaptor.forClass(InferenceAction.Response.class);
        verify(listener).onResponse(captor.capture());
        assertTrue(captor.getValue().isStreaming());
        assertNotNull(captor.getValue().publisher());
        return captor.getValue().publisher();
    }

    protected void mockService(Consumer<ActionListener<InferenceServiceResults>> listenerAction) {
        mockService(false, Set.of(), listenerAction);
    }

    protected void mockService(
        boolean stream,
        Set<TaskType> supportedStreamingTasks,
        Consumer<ActionListener<InferenceServiceResults>> listenerAction
    ) {
        InferenceService service = mock();
        Model model = mockModel();
        when(service.parsePersistedConfig(any())).thenReturn(model);
        when(service.name()).thenReturn(serviceId);

        when(service.canStream(any())).thenReturn(stream);
        when(service.supportedStreamingTasks()).thenReturn(supportedStreamingTasks);
        when(service.supportsNonStreamingChatCompletion()).thenReturn(true);
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(7));
            return null;
        }).when(service).infer(any(), any(), anyBoolean(), any(), any(), any(), any(), any());
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(4));
            return null;
        }).when(service).unifiedCompletionInfer(any(), any(), any(), any(), any());
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(4));
            return null;
        }).when(service).embeddingInfer(any(), any(), any(), any(), any());
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(4));
            return null;
        }).when(service).rerankInfer(any(), any(), any(), any(), any());
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(4));
            return null;
        }).when(service).decisionInfer(any(), any(), any(), any(), any());
        doAnswer(ans -> {
            listenerAction.accept(ans.getArgument(3));
            return null;
        }).when(service).documentExtractionInfer(any(), any(), any(), any());
        mockInferenceEndpointRegistry(taskType);
        when(serviceRegistry.getService(any())).thenReturn(Optional.of(service));
    }

    protected Model mockModel() {
        return mockModel(taskType);
    }

    protected Model mockModel(TaskType expectedTaskType) {
        Model model = mock();
        ModelConfigurations modelConfigurations = mock();
        when(modelConfigurations.getService()).thenReturn(serviceId);
        when(model.getConfigurations()).thenReturn(modelConfigurations);
        when(model.getTaskType()).thenReturn(expectedTaskType);
        when(model.getServiceSettings()).thenReturn(mock());
        when(model.getInferenceEntityId()).thenReturn(inferenceId);
        return model;
    }

    protected void mockValidLicenseState() {
        when(licenseState.isAllowed(InferencePlugin.INFERENCE_API_FEATURE)).thenReturn(true);
    }
}
