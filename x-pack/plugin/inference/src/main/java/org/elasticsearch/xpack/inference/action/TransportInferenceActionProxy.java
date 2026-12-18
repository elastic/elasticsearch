/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.inference.UnparsedModel;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.inference.InferenceCaller;
import org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest;
import org.elasticsearch.xpack.core.inference.action.DecisionAction;
import org.elasticsearch.xpack.core.inference.action.DocumentExtractionAction;
import org.elasticsearch.xpack.core.inference.action.EmbeddingAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.action.InferenceActionProxy;
import org.elasticsearch.xpack.core.inference.action.RerankAction;
import org.elasticsearch.xpack.core.inference.action.UnifiedCompletionAction;
import org.elasticsearch.xpack.core.inference.results.UnifiedChatCompletionException;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;

import java.io.IOException;

import static org.elasticsearch.xpack.core.ClientHelper.INFERENCE_ORIGIN;

public class TransportInferenceActionProxy extends HandledTransportAction<InferenceActionProxy.Request, InferenceAction.Response> {
    private final ModelRegistry modelRegistry;
    private final Client client;

    @Inject
    public TransportInferenceActionProxy(
        TransportService transportService,
        ActionFilters actionFilters,
        ModelRegistry modelRegistry,
        Client client
    ) {
        super(
            InferenceActionProxy.NAME,
            transportService,
            actionFilters,
            InferenceActionProxy.Request::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );

        this.modelRegistry = modelRegistry;
        this.client = client;
    }

    @Override
    protected void doExecute(Task task, InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener) {
        try {
            ActionListener<UnparsedModel> getModelListener = listener.delegateFailureAndWrap((l, unparsedModel) -> {
                switch (unparsedModel.taskType()) {
                    case CHAT_COMPLETION -> sendUnifiedCompletionRequest(request, l);
                    case EMBEDDING -> sendEmbeddingRequest(request, l);
                    case RERANK -> sendRerankRequest(request, l);
                    case DECISION -> sendDecisionRequest(request, l);
                    case DOCUMENT_EXTRACTION -> sendDocumentExtractionRequest(request, l);
                    default -> sendInferenceActionRequest(request, l);
                }
            });

            var taskType = request.getTaskType();
            switch (taskType) {
                case ANY -> modelRegistry.getModelWithSecrets(request.getInferenceEntityId(), getModelListener);
                case CHAT_COMPLETION -> sendUnifiedCompletionRequest(request, listener);
                case EMBEDDING -> sendEmbeddingRequest(request, listener);
                case RERANK -> sendRerankRequest(request, listener);
                case DECISION -> sendDecisionRequest(request, listener);
                case DOCUMENT_EXTRACTION -> sendDocumentExtractionRequest(request, listener);
                default -> sendInferenceActionRequest(request, listener);
            }
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    private void sendUnifiedCompletionRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener) {
        // format any validation exceptions from the rest -> transport path as UnifiedChatCompletionException
        var unifiedErrorFormatListener = listener.delegateResponse((l, e) -> l.onFailure(UnifiedChatCompletionException.fromThrowable(e)));

        try {
            UnifiedCompletionAction.Request unifiedRequest;
            try (
                var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())
            ) {
                unifiedRequest = UnifiedCompletionAction.Request.parseRequest(
                    request.getInferenceEntityId(),
                    request.getTaskType(),
                    request.isStreaming(),
                    request.getTimeout(),
                    request.getContext(),
                    parser
                );
            }

            execute(UnifiedCompletionAction.INSTANCE, unifiedRequest, listener);
        } catch (Exception e) {
            unifiedErrorFormatListener.onFailure(e);
        }
    }

    private void sendEmbeddingRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener)
        throws IOException {
        EmbeddingAction.Request embeddingRequest;
        try (var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())) {
            embeddingRequest = EmbeddingAction.Request.parseRequest(
                request.getInferenceEntityId(),
                request.getTaskType(),
                request.getTimeout(),
                request.getContext(),
                parser
            );
        }

        execute(EmbeddingAction.INSTANCE, embeddingRequest, listener);
    }

    private void sendRerankRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener)
        throws IOException {
        RerankAction.Request rerankRequest;
        try (var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())) {
            rerankRequest = RerankAction.Request.parseRequest(
                request.getInferenceEntityId(),
                request.getTimeout(),
                request.getContext(),
                parser
            );
        }

        execute(RerankAction.INSTANCE, rerankRequest, listener);
    }

    private void sendDecisionRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener)
        throws IOException {
        DecisionAction.Request decisionRequest;
        try (var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())) {
            decisionRequest = DecisionAction.Request.parseRequest(
                request.getInferenceEntityId(),
                request.getTimeout(),
                request.getContext(),
                parser
            );
        }

        execute(DecisionAction.INSTANCE, decisionRequest, listener);
    }

    private void sendDocumentExtractionRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener)
        throws IOException {
        DocumentExtractionAction.Request documentExtractionRequest;
        try (var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())) {
            documentExtractionRequest = DocumentExtractionAction.Request.parseRequest(
                request.getInferenceEntityId(),
                request.getTimeout(),
                request.getContext(),
                parser
            );
        }

        execute(DocumentExtractionAction.INSTANCE, documentExtractionRequest, listener);
    }

    private void sendInferenceActionRequest(InferenceActionProxy.Request request, ActionListener<InferenceAction.Response> listener)
        throws IOException {
        InferenceAction.Request.Builder inferenceActionRequestBuilder;
        try (var parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, request.getContent(), request.getContentType())) {
            inferenceActionRequestBuilder = InferenceAction.Request.parseRequest(
                request.getInferenceEntityId(),
                request.getTaskType(),
                request.getContext(),
                parser
            );
            inferenceActionRequestBuilder.setInferenceTimeout(request.getTimeout()).setStream(request.isStreaming());
        }

        execute(InferenceAction.INSTANCE, inferenceActionRequestBuilder.build(), listener);
    }

    private <Request extends BaseInferenceActionRequest, Response extends ActionResponse> void execute(
        ActionType<Response> action,
        Request request,
        ActionListener<Response> listener
    ) {
        var threadContext = client.threadPool().getThreadContext();
        // read this before the stash, which clears it
        request.setCaller(InferenceCaller.fromAuthentication(threadContext));
        // stash the context so we clear the user's security headers, then restore and copy the response headers
        var supplier = threadContext.newRestorableContext(true);
        try (ThreadContext.StoredContext ignore = threadContext.stashWithOrigin(INFERENCE_ORIGIN)) {
            client.execute(action, request, new ContextPreservingActionListener<>(supplier, listener));
        }
    }
}
