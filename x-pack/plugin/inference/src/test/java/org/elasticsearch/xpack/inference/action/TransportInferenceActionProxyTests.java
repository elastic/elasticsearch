/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TestPlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.UnparsedModel;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.InferenceCaller;
import org.elasticsearch.xpack.core.inference.InferenceContext;
import org.elasticsearch.xpack.core.inference.InferenceContextTests;
import org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest;
import org.elasticsearch.xpack.core.inference.action.DecisionAction;
import org.elasticsearch.xpack.core.inference.action.DocumentExtractionAction;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.action.InferenceActionProxy;
import org.elasticsearch.xpack.core.inference.action.RerankAction;
import org.elasticsearch.xpack.core.inference.action.UnifiedCompletionAction;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.junit.After;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.core.ClientHelper.INFERENCE_ORIGIN;
import static org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest.TIMEOUT_NOT_DETERMINED;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportInferenceActionProxyTests extends ESTestCase {
    private Client client;
    private ThreadPool threadPool;
    private TransportInferenceActionProxy action;
    private ModelRegistry modelRegistry;

    @Before
    public void createAction() throws Exception {
        client = mock(Client.class);
        threadPool = new TestThreadPool("test");
        when(client.threadPool()).thenReturn(threadPool);
        modelRegistry = mock(ModelRegistry.class);

        action = new TransportInferenceActionProxy(mock(TransportService.class), mock(ActionFilters.class), modelRegistry, client);
    }

    @After
    public void shutdownThreadPool() throws Exception {
        terminate(threadPool);
    }

    public void testSetsTheCallerOnTheRequest() throws Exception {
        var user = new User("alice", Strings.EMPTY_ARRAY, null, "alice@example.com", Map.of(), true);
        assertThat(callerSetOnRequest(user), is(new InferenceCaller("alice", "alice@example.com")));
    }

    public void testSetsNoCaller_WhenThereIsNoAuthentication() throws Exception {
        assertThat(callerSetOnRequest(null), nullValue());
    }

    private InferenceCaller callerSetOnRequest(@Nullable User user) throws Exception {
        var threadContext = threadPool.getThreadContext();

        try (var ignored = threadContext.stashContext()) {
            if (user != null) {
                AuthenticationTestHelper.builder().realm().user(user).build(false).writeToContext(threadContext);
            }
            var request = new InferenceActionProxy.Request(
                TaskType.CHAT_COMPLETION,
                "id",
                new BytesArray("{\"messages\": [{\"role\": \"user\", \"content\": \"hello\"}]}"),
                XContentType.JSON,
                null,
                true,
                InferenceContext.EMPTY_INSTANCE
            );
            action.doExecute(mock(Task.class), request, new TestPlainActionFuture<>());
        }
        var captor = ArgumentCaptor.forClass(UnifiedCompletionAction.Request.class);
        verify(client).execute(eq(UnifiedCompletionAction.INSTANCE), captor.capture(), any());
        return captor.getValue().getCaller();
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest_TimeoutSpecified() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest_NullTimeout() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest_TimeoutNotDetermined() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_InRequest(
        TimeValue timeout,
        TimeValue expectedTimeout
    ) {
        String requestJson = """
            {
                "model": "gpt-4o",
                "messages": [
                    {
                       "role": "user",
                       "content": [
                            {
                                "text": "some text",
                                "type": "text"
                            }
                        ]
                    }
                ]
            }
            """;

        @SuppressWarnings("unchecked")
        ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
        var request = new InferenceActionProxy.Request(
            TaskType.CHAT_COMPLETION,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            true,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(UnifiedCompletionAction.Request.class);
        verify(client, times(1)).execute(eq(UnifiedCompletionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage_TimeoutSpecified() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage_NullTimeout() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage_TimeoutNotDetermined() {
        testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesAUnifiedCompletionRequest_WhenTaskTypeIsChatCompletion_FromStorage(
        TimeValue timeout,
        TimeValue expectedTimeout
    ) {
        String requestJson = """
            {
                "model": "gpt-4o",
                "messages": [
                    {
                       "role": "user",
                       "content": [
                            {
                                "text": "some text",
                                "type": "text"
                            }
                        ]
                    }
                ]
            }
            """;

        doAnswer(invocation -> {
            ActionListener<UnparsedModel> listener = invocation.getArgument(1);
            listener.onResponse(
                new UnparsedModel("id", TaskType.CHAT_COMPLETION, "service", Collections.emptyMap(), Collections.emptyMap())
            );

            return Void.TYPE;
        }).when(modelRegistry).getModelWithSecrets(any(), any());

        var listener = new TestPlainActionFuture<InferenceAction.Response>();
        var request = new InferenceActionProxy.Request(
            TaskType.ANY,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            true,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(UnifiedCompletionAction.Request.class);
        verify(client, times(1)).execute(eq(UnifiedCompletionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesAnInferenceAction_TaskTypeInRequest_TimeoutSpecified() {
        testExecutesAnInferenceAction_TaskTypeInRequest(
            TimeValue.ONE_MINUTE,
            TimeValue.ONE_MINUTE,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    public void testExecutesAnInferenceAction_TaskTypeInRequest_NullTimeout() {
        testExecutesAnInferenceAction_TaskTypeInRequest(
            null,
            TIMEOUT_NOT_DETERMINED,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    public void testExecutesAnInferenceAction_TaskTypeInRequest_TimeoutNotDetermined() {
        testExecutesAnInferenceAction_TaskTypeInRequest(
            TIMEOUT_NOT_DETERMINED,
            TIMEOUT_NOT_DETERMINED,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    private void testExecutesAnInferenceAction_TaskTypeInRequest(TimeValue timeout, TimeValue expectedTimeout, List<TaskType> taskTypes) {
        for (int i = 0; i < taskTypes.size(); i++) {
            String requestJson = """
                {
                    "input": ["some text"]
                }
                """;

            @SuppressWarnings("unchecked")
            ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
            var request = new InferenceActionProxy.Request(
                taskTypes.get(i),
                "id",
                new BytesArray(requestJson),
                XContentType.JSON,
                timeout,
                true,
                InferenceContext.EMPTY_INSTANCE
            );

            action.doExecute(mock(Task.class), request, listener);

            var captor = ArgumentCaptor.forClass(InferenceAction.Request.class);
            verify(client, times(1 + i)).execute(eq(InferenceAction.INSTANCE), captor.capture(), any());
            assertThat(captor.getValue().getInferenceTimeout(), is(expectedTimeout));
        }
    }

    public void testExecutesAnInferenceAction_TaskTypeFromStorage_TimeoutSpecified() {
        testExecutesAnInferenceAction_TaskTypeFromStorage(
            TimeValue.ONE_MINUTE,
            TimeValue.ONE_MINUTE,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    public void testExecutesAnInferenceAction_TaskTypeFromStorage_NullTimeout() {
        testExecutesAnInferenceAction_TaskTypeFromStorage(
            null,
            TIMEOUT_NOT_DETERMINED,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    public void testExecutesAnInferenceAction_TaskTypeFromStorage_TimeoutNotDetermined() {
        testExecutesAnInferenceAction_TaskTypeFromStorage(
            TIMEOUT_NOT_DETERMINED,
            TIMEOUT_NOT_DETERMINED,
            List.of(TaskType.TEXT_EMBEDDING, TaskType.SPARSE_EMBEDDING, TaskType.COMPLETION)
        );
    }

    private void testExecutesAnInferenceAction_TaskTypeFromStorage(TimeValue timeout, TimeValue expectedTimeout, List<TaskType> taskTypes) {
        for (int i = 0; i < taskTypes.size(); i++) {
            String requestJson = """
                {
                    "input": ["some text"]
                }
                """;

            var taskType = taskTypes.get(i);
            doAnswer(invocation -> {
                ActionListener<UnparsedModel> listener = invocation.getArgument(1);
                listener.onResponse(new UnparsedModel("id", taskType, "service", Collections.emptyMap(), Collections.emptyMap()));

                return Void.TYPE;
            }).when(modelRegistry).getModelWithSecrets(any(), any());

            var listener = new TestPlainActionFuture<InferenceAction.Response>();
            var request = new InferenceActionProxy.Request(
                TaskType.ANY,
                "id",
                new BytesArray(requestJson),
                XContentType.JSON,
                timeout,
                true,
                InferenceContext.EMPTY_INSTANCE
            );

            action.doExecute(mock(Task.class), request, listener);

            var captor = ArgumentCaptor.forClass(InferenceAction.Request.class);
            verify(client, times(1 + i)).execute(eq(InferenceAction.INSTANCE), captor.capture(), any());
            assertThat(captor.getValue().getInferenceTimeout(), is(expectedTimeout));
        }
    }

    public void testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest_TimeoutSpecified() {
        testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest_NullTimeout() {
        testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest_TimeoutNotDetermined() {
        testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesAnEmbeddingAction_WhenTaskTypeIsEmbedding_InRequest(TimeValue timeout, TimeValue expectedTimeout) {
        String requestJson = """
            {
                "input": [
                    {
                       "content": {
                            "value": "some text",
                            "type": "text"
                        }
                    }
                ]
            }
            """;

        @SuppressWarnings("unchecked")
        ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
        var request = new InferenceActionProxy.Request(
            TaskType.EMBEDDING,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(EmbeddingAction.Request.class);
        verify(client, times(1)).execute(eq(EmbeddingAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage_TimeoutSpecified() {
        testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage_NullTimeout() {
        testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage_TimeoutNotDetermined() {
        testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesAnEmbeddingRequest_WhenTaskTypeIsEmbedding_FromStorage(TimeValue timeout, TimeValue expectedTimeout) {
        String requestJson = """
            {
                "input": [
                    {
                       "content": {
                            "value": "some text",
                            "type": "text"
                        }
                    }
                ]
            }
            """;

        doAnswer(invocation -> {
            ActionListener<UnparsedModel> listener = invocation.getArgument(1);
            listener.onResponse(new UnparsedModel("id", TaskType.EMBEDDING, "service", Collections.emptyMap(), Collections.emptyMap()));

            return Void.TYPE;
        }).when(modelRegistry).getModelWithSecrets(any(), any());

        var listener = new TestPlainActionFuture<InferenceAction.Response>();
        var request = new InferenceActionProxy.Request(
            TaskType.ANY,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(EmbeddingAction.Request.class);
        verify(client, times(1)).execute(eq(EmbeddingAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest_TimeoutSpecified() {
        testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest_NullTimeout() {
        testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest_TimeoutNotDetermined() {
        testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesARerankAction_WhenTaskTypeIsRerank_InRequest(TimeValue timeout, TimeValue expectedTimeout) {
        String requestJson = """
            {
                "input": ["doc1","doc2","doc3"],
                "query": "some query"
            }
            """;

        @SuppressWarnings("unchecked")
        ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
        var request = new InferenceActionProxy.Request(
            TaskType.RERANK,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(RerankAction.Request.class);
        verify(client, times(1)).execute(eq(RerankAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage_TimeoutSpecified() {
        testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage_NullTimeout() {
        testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage_TimeoutNotDetermined() {
        testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesARerankRequest_WhenTaskTypeIsRerank_FromStorage(TimeValue timeout, TimeValue expectedTimeout) {
        String requestJson = """
            {
                "input": ["doc1","doc2","doc3"],
                "query": "some query"
            }
            """;

        doAnswer(invocation -> {
            ActionListener<UnparsedModel> listener = invocation.getArgument(1);
            listener.onResponse(new UnparsedModel("id", TaskType.RERANK, "service", Collections.emptyMap(), Collections.emptyMap()));

            return Void.TYPE;
        }).when(modelRegistry).getModelWithSecrets(any(), any());

        var listener = new TestPlainActionFuture<InferenceAction.Response>();
        var request = new InferenceActionProxy.Request(
            TaskType.ANY,
            "id",
            new BytesArray(requestJson),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(RerankAction.Request.class);
        verify(client, times(1)).execute(eq(RerankAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest_TimeoutSpecified() {
        testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest_NullTimeout() {
        testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest_TimeoutNotDetermined() {
        testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesADecisionAction_WhenTaskTypeIsDecision_InRequest(TimeValue timeout, TimeValue expectedTimeout) {
        @SuppressWarnings("unchecked")
        ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
        var request = new InferenceActionProxy.Request(
            TaskType.DECISION,
            "id",
            new BytesArray(DECISION_REQUEST_JSON),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(DecisionAction.Request.class);
        verify(client, times(1)).execute(eq(DecisionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage_TimeoutSpecified() {
        testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage_NullTimeout() {
        testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage_TimeoutNotDetermined() {
        testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesADecisionRequest_WhenTaskTypeIsDecision_FromStorage(TimeValue timeout, TimeValue expectedTimeout) {
        doAnswer(invocation -> {
            ActionListener<UnparsedModel> listener = invocation.getArgument(1);
            listener.onResponse(new UnparsedModel("id", TaskType.DECISION, "service", Collections.emptyMap(), Collections.emptyMap()));

            return Void.TYPE;
        }).when(modelRegistry).getModelWithSecrets(any(), any());

        var listener = new TestPlainActionFuture<InferenceAction.Response>();
        var request = new InferenceActionProxy.Request(
            TaskType.ANY,
            "id",
            new BytesArray(DECISION_REQUEST_JSON),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(DecisionAction.Request.class);
        verify(client, times(1)).execute(eq(DecisionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testOriginSwitchPreservesRequestMetadataAndRestoresCallerContext() {
        var context = InferenceContextTests.context("use", "solution", "feature", "interaction", "trace", "user", "space");
        record Case(TaskType taskType, String json, boolean streaming) {}
        var cases = List.of(
            new Case(TaskType.COMPLETION, """
                {"input":["some text"]}
                """, false),
            new Case(TaskType.CHAT_COMPLETION, """
                {
                    "model": "gpt-4o",
                    "messages": [
                        {"role": "user", "content": [{"text": "some text", "type": "text"}]}
                    ]
                }
                """, true),
            new Case(TaskType.EMBEDDING, """
                {"input":[{"content":{"value":"some text","type":"text"}}]}
                """, false),
            new Case(TaskType.RERANK, """
                {"input":["doc1","doc2"],"query":"some query"}
                """, false),
            new Case(TaskType.DOCUMENT_EXTRACTION, DOCUMENT_EXTRACTION_REQUEST_JSON, false),
            new Case(TaskType.DECISION, DECISION_REQUEST_JSON, false)
        );

        doAnswer(invocation -> {
            var threadContext = threadPool.getThreadContext();
            assertThat(threadContext.getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME), equalTo(INFERENCE_ORIGIN));
            assertThat(threadContext.getHeader("X-Custom-Caller"), nullValue());
            ActionRequest dispatched = invocation.getArgument(1);
            assertThat(((BaseInferenceActionRequest) dispatched).getContext(), equalTo(context));
            return null;
        }).when(client).execute(any(), any(), any());

        for (var testCase : cases) {
            try (var ignored = threadPool.getThreadContext().stashContext()) {
                threadPool.getThreadContext().putHeader("X-Custom-Caller", "caller");
                var request = new InferenceActionProxy.Request(
                    testCase.taskType(),
                    "id",
                    new BytesArray(testCase.json()),
                    XContentType.JSON,
                    TimeValue.ONE_MINUTE,
                    testCase.streaming(),
                    context
                );

                var listener = new TestPlainActionFuture<InferenceAction.Response>();
                action.doExecute(mock(Task.class), request, listener);
                assertFalse(listener.isDone());

                assertThat(threadPool.getThreadContext().getHeader("X-Custom-Caller"), equalTo("caller"));
                assertThat(threadPool.getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME), nullValue());
            }
        }
    }

    public void testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest_TimeoutSpecified() {
        testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest_NullTimeout() {
        testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest_TimeoutNotDetermined() {
        testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesADocumentExtractionAction_WhenTaskTypeIsDocumentExtraction_InRequest(
        TimeValue timeout,
        TimeValue expectedTimeout
    ) {
        @SuppressWarnings("unchecked")
        ActionListener<InferenceAction.Response> listener = (ActionListener<InferenceAction.Response>) mock(ActionListener.class);
        var request = new InferenceActionProxy.Request(
            TaskType.DOCUMENT_EXTRACTION,
            "id",
            new BytesArray(DOCUMENT_EXTRACTION_REQUEST_JSON),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(DocumentExtractionAction.Request.class);
        verify(client, times(1)).execute(eq(DocumentExtractionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    public void testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage_TimeoutSpecified() {
        testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage(TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE);
    }

    public void testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage_NullTimeout() {
        testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage(null, TIMEOUT_NOT_DETERMINED);
    }

    public void testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage_TimeoutNotDetermined() {
        testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage(TIMEOUT_NOT_DETERMINED, TIMEOUT_NOT_DETERMINED);
    }

    private void testExecutesADocumentExtractionRequest_WhenTaskTypeIsDocumentExtraction_FromStorage(
        TimeValue timeout,
        TimeValue expectedTimeout
    ) {
        doAnswer(invocation -> {
            ActionListener<UnparsedModel> listener = invocation.getArgument(1);
            listener.onResponse(
                new UnparsedModel("id", TaskType.DOCUMENT_EXTRACTION, "service", Collections.emptyMap(), Collections.emptyMap())
            );

            return Void.TYPE;
        }).when(modelRegistry).getModelWithSecrets(any(), any());

        var listener = new TestPlainActionFuture<InferenceAction.Response>();
        var request = new InferenceActionProxy.Request(
            TaskType.ANY,
            "id",
            new BytesArray(DOCUMENT_EXTRACTION_REQUEST_JSON),
            XContentType.JSON,
            timeout,
            false,
            InferenceContext.EMPTY_INSTANCE
        );

        action.doExecute(mock(Task.class), request, listener);

        var captor = ArgumentCaptor.forClass(DocumentExtractionAction.Request.class);
        verify(client, times(1)).execute(eq(DocumentExtractionAction.INSTANCE), captor.capture(), any());
        assertThat(captor.getValue().getTimeout(), is(expectedTimeout));
    }

    private static final String DECISION_REQUEST_JSON = """
        {
            "input": "I was charged twice for my order."
        }
        """;

    private static final String DOCUMENT_EXTRACTION_REQUEST_JSON = """
        {
            "input": [
                {
                   "content": {
                        "value": "data:application/pdf;base64,abcd",
                        "type": "pdf"
                    }
                }
            ]
        }
        """;
}
