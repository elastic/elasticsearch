/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.googlevertexai;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.util.LazyInitializable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.ChunkInferenceInput;
import org.elasticsearch.inference.ChunkedInference;
import org.elasticsearch.inference.InferenceServiceConfiguration;
import org.elasticsearch.inference.InferenceServiceExtension;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.Model;
import org.elasticsearch.inference.RerankRequest;
import org.elasticsearch.inference.RerankingInferenceService;
import org.elasticsearch.inference.SettingsConfiguration;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.configuration.SettingsConfigurationFieldType;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.inference.chunking.EmbeddingRequestChunker;
import org.elasticsearch.xpack.inference.external.action.SenderExecutableAction;
import org.elasticsearch.xpack.inference.external.http.sender.EmbeddingsInput;
import org.elasticsearch.xpack.inference.external.http.sender.GenericRequestManager;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSender;
import org.elasticsearch.xpack.inference.external.http.sender.InferenceInputs;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;
import org.elasticsearch.xpack.inference.services.ModelCreator;
import org.elasticsearch.xpack.inference.services.SenderService;
import org.elasticsearch.xpack.inference.services.ServiceComponents;
import org.elasticsearch.xpack.inference.services.ServiceUtils;
import org.elasticsearch.xpack.inference.services.googlevertexai.action.GoogleVertexAiActionCreator;
import org.elasticsearch.xpack.inference.services.googlevertexai.completion.GoogleVertexAiChatCompletionModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.completion.GoogleVertexAiChatCompletionModelCreator;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsModelCreator;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsServiceSettings;
import org.elasticsearch.xpack.inference.services.googlevertexai.request.completion.GoogleVertexAiUnifiedChatCompletionRequest;
import org.elasticsearch.xpack.inference.services.googlevertexai.rerank.GoogleVertexAiRerankModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.rerank.GoogleVertexAiRerankModelCreator;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.inference.external.action.ActionUtils.constructFailedToSendRequestMessage;
import static org.elasticsearch.xpack.inference.external.http.sender.QueryAndDocsInputs.fromRerankRequest;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createInvalidModelException;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.throwUnsupportedReasoningUnifiedCompletionOperation;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.EMBEDDING_MAX_BATCH_SIZE;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.LOCATION;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.PROJECT_ID;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.STREAMING_URL_SETTING_NAME;
import static org.elasticsearch.xpack.inference.services.googlevertexai.action.GoogleVertexAiActionCreator.COMPLETION_ERROR_PREFIX;

public class GoogleVertexAiService extends SenderService<GoogleVertexAiModel> implements RerankingInferenceService {

    public static final String NAME = "googlevertexai";

    private static final String SERVICE_NAME = "Google Vertex AI";
    private static final EnumSet<TaskType> SUPPORTED_TASK_TYPES = EnumSet.of(
        TaskType.TEXT_EMBEDDING,
        TaskType.RERANK,
        TaskType.CHAT_COMPLETION,
        TaskType.COMPLETION
    );

    public static final EnumSet<InputType> VALID_INPUT_TYPE_VALUES = EnumSet.of(
        InputType.INGEST,
        InputType.SEARCH,
        InputType.CLASSIFICATION,
        InputType.CLUSTERING,
        InputType.INTERNAL_INGEST,
        InputType.INTERNAL_SEARCH
    );
    private static final GoogleVertexAiChatCompletionModelCreator CHAT_COMPLETION_MODEL_CREATOR =
        new GoogleVertexAiChatCompletionModelCreator();
    private static final Map<TaskType, ModelCreator<? extends GoogleVertexAiModel>> MODEL_CREATORS = Map.of(
        TaskType.TEXT_EMBEDDING,
        new GoogleVertexAiEmbeddingsModelCreator(),
        TaskType.COMPLETION,
        CHAT_COMPLETION_MODEL_CREATOR,
        TaskType.CHAT_COMPLETION,
        CHAT_COMPLETION_MODEL_CREATOR,
        TaskType.RERANK,
        new GoogleVertexAiRerankModelCreator()
    );

    @Override
    public Set<TaskType> supportedStreamingTasks() {
        return EnumSet.of(TaskType.CHAT_COMPLETION, TaskType.COMPLETION);
    }

    public GoogleVertexAiService(
        HttpRequestSender.Factory factory,
        ServiceComponents serviceComponents,
        InferenceServiceExtension.InferenceServiceFactoryContext context
    ) {
        this(factory, serviceComponents, context.clusterService());
    }

    public GoogleVertexAiService(HttpRequestSender.Factory factory, ServiceComponents serviceComponents, ClusterService clusterService) {
        super(factory, serviceComponents, clusterService, MODEL_CREATORS);
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public InferenceServiceConfiguration getConfiguration() {
        return Configuration.get();
    }

    @Override
    public EnumSet<TaskType> supportedTaskTypes() {
        return SUPPORTED_TASK_TYPES;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    @Override
    protected void doInfer(
        Model model,
        InferenceInputs inputs,
        Map<String, Object> taskSettings,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        if (model instanceof GoogleVertexAiModel == false) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }

        GoogleVertexAiModel googleVertexAiModel = (GoogleVertexAiModel) model;

        var actionCreator = new GoogleVertexAiActionCreator(getSender(), getServiceComponents());

        var action = googleVertexAiModel.accept(actionCreator, taskSettings);
        action.execute(inputs, timeout, listener);
    }

    @Override
    protected void validateInputType(InputType inputType, Model model, ValidationException validationException) {
        ServiceUtils.validateInputTypeAgainstAllowlist(inputType, VALID_INPUT_TYPE_VALUES, SERVICE_NAME, validationException);
    }

    @Override
    protected void doUnifiedCompletionInfer(
        Model model,
        UnifiedChatInput inputs,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        if (model instanceof GoogleVertexAiChatCompletionModel == false) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }
        var chatCompletionModel = (GoogleVertexAiChatCompletionModel) model;
        var requestModelId = inputs.getRequest().model();
        if (isRequestModelIgnoredByUrls(chatCompletionModel, requestModelId)) {
            listener.onFailure(
                new ElasticsearchStatusException(
                    Strings.format(
                        "The [%s] service does not support overriding the model to [%s] in the request when [%s] and [%s] are configured "
                            + "for Google models, as the model is part of the configured URLs. Omit [model] from the request or create "
                            + "an inference endpoint with URLs for model [%s]",
                        NAME,
                        requestModelId,
                        URL,
                        STREAMING_URL_SETTING_NAME,
                        requestModelId
                    ),
                    RestStatus.BAD_REQUEST
                )
            );
            return;
        }
        var updatedChatCompletionModel = GoogleVertexAiChatCompletionModel.of(chatCompletionModel, inputs.getRequest());
        try {
            // Reasoning is translated to Gemini's thinkingConfig and thought signatures, which only apply to Google's
            // own models. The other Model Garden providers have their own request entities and would ignore the reasoning. When we've
            // implemented the translation for those providers we can remove this check
            if (updatedChatCompletionModel.getServiceSettings().provider() != GoogleModelGardenProvider.GOOGLE
                && inputs.getRequest().containsChatCompletionReasoning()) {
                throwUnsupportedReasoningUnifiedCompletionOperation(name());
            }

            var manager = createRequestManager(updatedChatCompletionModel, inputs.getRequest().excludeReasoning());
            var errorMessage = constructFailedToSendRequestMessage(COMPLETION_ERROR_PREFIX);
            var action = new SenderExecutableAction(getSender(), manager, errorMessage);
            action.execute(inputs, timeout, listener);
        } catch (ElasticsearchException e) {
            listener.onFailure(e);
        }
    }

    /**
     * For Google models the model is part of the request URL, not the request body. When the URLs are configured directly,
     * a different model requested per request can't be applied and would silently be ignored, so it's rejected instead.
     * Requesting the configured model is fine. Model Garden partner providers send the model in the request body, so they
     * honor the requested model and aren't affected.
     */
    private static boolean isRequestModelIgnoredByUrls(GoogleVertexAiChatCompletionModel model, @Nullable String requestModelId) {
        var serviceSettings = model.getServiceSettings();
        boolean isGoogleProvider = serviceSettings.provider() == null || serviceSettings.provider() == GoogleModelGardenProvider.GOOGLE;
        boolean hasUrls = serviceSettings.uri() != null || serviceSettings.streamingUri() != null;
        return isGoogleProvider && hasUrls && requestModelId != null && requestModelId.equals(serviceSettings.modelId()) == false;
    }

    /**
     * Gemini exposes reasoning through {@code generationConfig.thinkingConfig} and thought signatures, both of which
     * this service translates. Model Garden providers other than {@link GoogleModelGardenProvider#GOOGLE} are rejected
     * in {@link #doUnifiedCompletionInfer} instead, since this hook cannot see the model.
     */
    @Override
    protected boolean supportsChatCompletionReasoning() {
        return true;
    }

    /**
     * Helper method to create a GenericRequestManager with a specified response handler.
     * @param model The GoogleVertexAiChatCompletionModel to be used for requests.
     * @param excludeReasoning whether to suppress reasoning blocks in the response.
     * @return A GenericRequestManager configured with the provided response handler.
     */
    private GenericRequestManager<UnifiedChatInput> createRequestManager(
        GoogleVertexAiChatCompletionModel model,
        boolean excludeReasoning
    ) {
        return new GenericRequestManager<>(
            getServiceComponents().threadPool(),
            model,
            model.getServiceSettings().provider().getChatCompletionResponseHandler(excludeReasoning),
            unifiedChatInput -> new GoogleVertexAiUnifiedChatCompletionRequest(unifiedChatInput, model),
            UnifiedChatInput.class
        );
    }

    @Override
    protected void doRerankInfer(Model model, RerankRequest request, TimeValue timeout, ActionListener<InferenceServiceResults> listener) {
        if (!(model instanceof GoogleVertexAiRerankModel googleVertexAiRerankModel)) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }
        var actionCreator = new GoogleVertexAiActionCreator(getSender(), getServiceComponents());

        var action = googleVertexAiRerankModel.accept(actionCreator, request.taskSettings());
        action.execute(fromRerankRequest(request), timeout, listener);
    }

    @Override
    protected void doChunkedInfer(
        Model model,
        List<ChunkInferenceInput> inputs,
        Map<String, Object> taskSettings,
        InputType inputType,
        TimeValue timeout,
        ActionListener<List<ChunkedInference>> listener
    ) {
        GoogleVertexAiModel googleVertexAiModel = (GoogleVertexAiModel) model;
        GoogleVertexAiEmbeddingsServiceSettings serviceSettings = (GoogleVertexAiEmbeddingsServiceSettings) googleVertexAiModel
            .getServiceSettings();
        var actionCreator = new GoogleVertexAiActionCreator(getSender(), getServiceComponents());

        List<EmbeddingRequestChunker.BatchRequestAndListener> batchedRequests = new EmbeddingRequestChunker<>(
            inputs,
            serviceSettings.maxBatchSize() == null ? EMBEDDING_MAX_BATCH_SIZE : serviceSettings.maxBatchSize(),
            getRegexReadLimitFactor(),
            googleVertexAiModel.getConfigurations().getChunkingSettings()
        ).batchRequestsWithListeners(listener);

        for (var request : batchedRequests) {
            var action = googleVertexAiModel.accept(actionCreator, taskSettings);
            action.execute(
                new EmbeddingsInput(request.batch().inputs(), request.batch().ramBytesUsed(), inputType),
                timeout,
                request.listener()
            );
        }
    }

    @Override
    public Model updateModelWithEmbeddingDetails(Model model, int embeddingSize) {
        if (model instanceof GoogleVertexAiEmbeddingsModel embeddingsModel) {
            var serviceSettings = embeddingsModel.getServiceSettings();

            var similarityFromModel = serviceSettings.similarity();
            var similarityToUse = SimilarityMeasure.similarityOrDefault(similarityFromModel);
            var updatedServiceSettings = new GoogleVertexAiEmbeddingsServiceSettings(
                serviceSettings.location(),
                serviceSettings.projectId(),
                serviceSettings.modelId(),
                serviceSettings.dimensionsSetByUser(),
                serviceSettings.maxInputTokens(),
                embeddingSize,
                serviceSettings.maxBatchSize(),
                similarityToUse,
                serviceSettings.rateLimitSettings()
            );

            return new GoogleVertexAiEmbeddingsModel(embeddingsModel, updatedServiceSettings);
        } else {
            throw ServiceUtils.invalidModelTypeForUpdateModelWithEmbeddingDetails(model.getClass());
        }
    }

    @Override
    public int rerankerWindowSize(String modelId) {
        // The -003 version rerankers have a content window of 512 tokens,
        // the later -004 models support 1024 tokens.
        // https://cloud.google.com/generative-ai-app-builder/docs/ranking
        // TODO make the rerank window size configurable

        if (modelId != null && modelId.endsWith("-004")) {
            return 600;
        } else {
            return RerankingInferenceService.CONSERVATIVE_DEFAULT_WINDOW_SIZE;
        }
    }

    public static class Configuration {
        public static InferenceServiceConfiguration get() {
            return CONFIGURATION.getOrCompute();
        }

        private static final LazyInitializable<InferenceServiceConfiguration, RuntimeException> CONFIGURATION = new LazyInitializable<>(
            () -> {
                var configurationMap = new HashMap<String, SettingsConfiguration>();

                // TODO whether the model ID is required or not depends on the task type
                // For rerank it is optional, for text_embedding it is required
                configurationMap.put(
                    MODEL_ID,
                    new SettingsConfiguration.Builder(SUPPORTED_TASK_TYPES).setDescription("""
                        ID of the LLM you're using. For completion and chat completion with a URL and streaming URL, \
                        set it to the model targeted by the URLs, as requests may only override the model with this value.""")
                        .setLabel("Model ID")
                        .setRequired(true)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    LOCATION,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.CHAT_COMPLETION, TaskType.COMPLETION))
                        .setDescription("""
                            Please provide the GCP region where the Vertex AI API(s) is enabled. \
                            Omit this field to target the Vertex AI global endpoint. \
                            For more information, refer to the {geminiVertexAIDocs}.""")
                        .setLabel("GCP Region")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    PROJECT_ID,
                    new SettingsConfiguration.Builder(SUPPORTED_TASK_TYPES).setDescription("""
                        The GCP Project ID which has Vertex AI API(s) enabled. For more information on the URL, \
                        refer to the {geminiVertexAIDocs}. \
                        Ignored for completion and chat completion if a URL and streaming URL are provided.""")
                        .setLabel("GCP Project")
                        .setRequired(true)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                // Only the completion task types accept URLs. They allow targeting endpoints which can't be built from
                // project_id, location and model_id, such as multi-region endpoints or Model Garden deployments.
                configurationMap.put(
                    URL,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.CHAT_COMPLETION, TaskType.COMPLETION)).setDescription("""
                        The URL for non-streaming requests. Use it to target endpoints which can't be built from the GCP project, \
                        region and model ID, such as multi-region endpoints. For Google models, both URLs must be provided, \
                        and they take precedence over the GCP project, region and model ID.""")
                        .setLabel("URL")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    STREAMING_URL_SETTING_NAME,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.CHAT_COMPLETION, TaskType.COMPLETION)).setDescription("""
                        The URL for streaming requests. Use it to target endpoints which can't be built from the GCP project, \
                        region and model ID, such as multi-region endpoints. For Google models, both URLs must be provided, \
                        and they take precedence over the GCP project, region and model ID.""")
                        .setLabel("Streaming URL")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.putAll(GoogleVertexAiSecretSettings.Configuration.get());
                configurationMap.putAll(RateLimitSettings.toSettingsConfiguration(SUPPORTED_TASK_TYPES));

                return new InferenceServiceConfiguration.Builder().setService(NAME)
                    .setName(SERVICE_NAME)
                    .setTaskTypes(SUPPORTED_TASK_TYPES)
                    .setConfigurations(configurationMap)
                    .build();
            }
        );
    }
}
