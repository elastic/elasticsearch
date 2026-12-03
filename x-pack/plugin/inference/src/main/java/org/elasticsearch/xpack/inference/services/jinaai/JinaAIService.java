/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.util.LazyInitializable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.ChunkInferenceInput;
import org.elasticsearch.inference.ChunkedInference;
import org.elasticsearch.inference.DataType;
import org.elasticsearch.inference.EmbeddingInferenceService;
import org.elasticsearch.inference.EmbeddingRequest;
import org.elasticsearch.inference.InferenceServiceConfiguration;
import org.elasticsearch.inference.InferenceServiceExtension;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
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
import org.elasticsearch.xpack.inference.external.action.ExecutableAction;
import org.elasticsearch.xpack.inference.external.http.sender.EmbeddingsInput;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSender;
import org.elasticsearch.xpack.inference.external.http.sender.InferenceInputs;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;
import org.elasticsearch.xpack.inference.services.ModelCreator;
import org.elasticsearch.xpack.inference.services.SenderService;
import org.elasticsearch.xpack.inference.services.ServiceComponents;
import org.elasticsearch.xpack.inference.services.ServiceUtils;
import org.elasticsearch.xpack.inference.services.jinaai.action.JinaAIActionCreator;
import org.elasticsearch.xpack.inference.services.jinaai.embeddings.BaseJinaAIEmbeddingsServiceSettings;
import org.elasticsearch.xpack.inference.services.jinaai.embeddings.JinaAIEmbeddingType;
import org.elasticsearch.xpack.inference.services.jinaai.embeddings.JinaAIEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.jinaai.embeddings.JinaAIEmbeddingsModelCreator;
import org.elasticsearch.xpack.inference.services.jinaai.embeddings.JinaAIEmbeddingsTaskSettings;
import org.elasticsearch.xpack.inference.services.jinaai.rerank.JinaAIRerankModel;
import org.elasticsearch.xpack.inference.services.jinaai.rerank.JinaAIRerankModelCreator;
import org.elasticsearch.xpack.inference.services.settings.DefaultSecretSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.inference.InferenceStringGroup.containsNonTextEntry;
import static org.elasticsearch.xpack.inference.external.http.sender.QueryAndDocsInputs.fromRerankRequest;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.EMBEDDING_TYPE;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.SIMILARITY;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createInvalidModelException;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.throwUnsupportedUnifiedCompletionOperation;
import static org.elasticsearch.xpack.inference.services.jinaai.embeddings.BaseJinaAIEmbeddingsServiceSettings.updateEmbeddingDetails;

public class JinaAIService extends SenderService<JinaAIModel> implements EmbeddingInferenceService, RerankingInferenceService {

    public static final TransportVersion JINA_AI_EMBEDDING_REFACTOR = TransportVersion.fromName("jina_ai_embedding_refactor");
    public static final TransportVersion JINA_AI_CUSTOM_URL_SUPPORT_ADDED = TransportVersion.fromName("jina_ai_custom_url_support_added");

    public static final String NAME = "jinaai";

    private static final int EMBEDDING_MAX_BATCH_SIZE = 2048;
    private static final String SERVICE_NAME = "Jina AI";
    private static final EnumSet<TaskType> SUPPORTED_TASK_TYPES = EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.RERANK, TaskType.EMBEDDING);
    private static final JinaAIEmbeddingsModelCreator EMBEDDINGS_MODEL_CREATOR = new JinaAIEmbeddingsModelCreator();
    private static final Map<TaskType, ModelCreator<? extends JinaAIModel>> MODEL_CREATORS = Map.of(
        TaskType.TEXT_EMBEDDING,
        EMBEDDINGS_MODEL_CREATOR,
        TaskType.EMBEDDING,
        EMBEDDINGS_MODEL_CREATOR,
        TaskType.RERANK,
        new JinaAIRerankModelCreator()
    );
    public static final EnumSet<InputType> VALID_INPUT_TYPE_VALUES = EnumSet.of(
        InputType.INGEST,
        InputType.SEARCH,
        InputType.CLASSIFICATION,
        InputType.CLUSTERING,
        InputType.INTERNAL_INGEST,
        InputType.INTERNAL_SEARCH
    );

    private final ClusterService clusterService;

    public JinaAIService(
        HttpRequestSender.Factory factory,
        ServiceComponents serviceComponents,
        InferenceServiceExtension.InferenceServiceFactoryContext context
    ) {
        this(factory, serviceComponents, context.clusterService());
    }

    public JinaAIService(HttpRequestSender.Factory factory, ServiceComponents serviceComponents, ClusterService clusterService) {
        super(factory, serviceComponents, clusterService, MODEL_CREATORS);
        this.clusterService = clusterService;
    }

    /**
     * Rejects creating an endpoint with a custom {@code url} until every node in the cluster supports it. Without this, during a rolling
     * upgrade an older node that loads the persisted endpoint would ignore the unknown {@code url} field and send the inference inputs
     * and API key to the default JinaAI endpoint instead of the configured one.
     */
    @Override
    public void parseRequestConfig(
        String inferenceEntityId,
        TaskType taskType,
        Map<String, Object> config,
        ActionListener<Model> parsedModelListener
    ) {
        super.parseRequestConfig(inferenceEntityId, taskType, config, parsedModelListener.delegateFailureAndWrap((listener, model) -> {
            var usesCustomUrl = model.getServiceSettings() instanceof BaseJinaAIEmbeddingsServiceSettings settings
                && settings.url() != null;
            if (usesCustomUrl && clusterService.state().getMinTransportVersion().supports(JINA_AI_CUSTOM_URL_SUPPORT_ADDED) == false) {
                listener.onFailure(
                    new ElasticsearchStatusException(
                        "Not all nodes in the cluster support the [url] service setting for the [{}] service. "
                            + "Wait for the cluster to finish upgrading and try again.",
                        RestStatus.BAD_REQUEST,
                        NAME
                    )
                );
                return;
            }
            listener.onResponse(model);
        }));
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public boolean usesParserForServiceSettings() {
        return true;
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
    protected void doUnifiedCompletionInfer(
        Model model,
        UnifiedChatInput inputs,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        throwUnsupportedUnifiedCompletionOperation(NAME);
    }

    @Override
    public void doInfer(
        Model model,
        InferenceInputs inputs,
        Map<String, Object> taskSettings,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        if (model instanceof JinaAIModel == false) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }

        JinaAIModel jinaaiModel = (JinaAIModel) model;
        var actionCreator = new JinaAIActionCreator(getSender(), getServiceComponents());

        var action = jinaaiModel.accept(actionCreator, taskSettings);
        action.execute(inputs, timeout, listener);
    }

    @Override
    protected void validateInputType(InputType inputType, Model model, ValidationException validationException) {
        ServiceUtils.validateInputTypeAgainstAllowlist(inputType, VALID_INPUT_TYPE_VALUES, SERVICE_NAME, validationException);
    }

    @Override
    protected void doRerankInfer(Model model, RerankRequest request, TimeValue timeout, ActionListener<InferenceServiceResults> listener) {
        if (!(model instanceof JinaAIRerankModel jinaAIRerankModel)) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }
        var actionCreator = new JinaAIActionCreator(getSender(), getServiceComponents());

        var action = jinaAIRerankModel.accept(actionCreator, request.taskSettings());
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
        if (model instanceof JinaAIModel == false) {
            listener.onFailure(createInvalidModelException(model));
            return;
        }

        JinaAIModel jinaaiModel = (JinaAIModel) model;
        var actionCreator = new JinaAIActionCreator(getSender(), getServiceComponents());

        boolean batchChunksAcrossInputs = true;
        if (jinaaiModel.getTaskSettings() instanceof JinaAIEmbeddingsTaskSettings jinaAIEmbeddingsTaskSettings) {
            batchChunksAcrossInputs = jinaAIEmbeddingsTaskSettings.getLateChunking() == null
                || jinaAIEmbeddingsTaskSettings.getLateChunking() == false
                || inputs.stream().anyMatch(c -> c.input().containsNonTextEntry());
        }

        List<EmbeddingRequestChunker.BatchRequestAndListener> batchedRequests = new EmbeddingRequestChunker<>(
            inputs,
            EMBEDDING_MAX_BATCH_SIZE,
            batchChunksAcrossInputs,
            getRegexReadLimitFactor(),
            jinaaiModel.getConfigurations().getChunkingSettings()
        ).batchRequestsWithListeners(listener);

        for (var request : batchedRequests) {
            var action = jinaaiModel.accept(actionCreator, taskSettings);
            action.execute(
                new EmbeddingsInput(request.batch().inputs(), request.batch().ramBytesUsed(), inputType),
                timeout,
                request.listener()
            );
        }
    }

    @Override
    protected void doEmbeddingInfer(
        Model model,
        EmbeddingRequest request,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        if (model instanceof JinaAIEmbeddingsModel jinaAIModel) {
            if (model.getServiceSettings().isMultimodal() == false && containsNonTextEntry(request.inputs())) {
                listener.onFailure(new ElasticsearchStatusException("Non-text input provided for text-only model", RestStatus.BAD_REQUEST));
            } else {
                if (arePdfInputsInvalid(request.inputs())) {
                    listener.onFailure(
                        new ElasticsearchStatusException(
                            Strings.format(
                                "[%s] service does not support specifying more than one input if any inputs are of type [%s]",
                                name(),
                                DataType.PDF
                            ),
                            RestStatus.BAD_REQUEST
                        )
                    );
                } else {
                    var actionCreator = new JinaAIActionCreator(getSender(), getServiceComponents());

                    ExecutableAction action = jinaAIModel.accept(actionCreator, request.taskSettings());
                    action.execute(new EmbeddingsInput(request.inputs(), request.inputType()), timeout, listener);
                }
            }
        } else {
            listener.onFailure(createInvalidModelException(model));
        }
    }

    /**
     * Jina only supports specifying a single PDF as an input. A request cannot contain more than one PDF, or a PDF plus any other input.
     * See <a href="https://api.jina.ai/scalar#tag/search-foundation-models/POST/v1/embeddings">Jina docs</a>
     * @param inputs the list of {@link InferenceStringGroup} inputs
     * @return {@code true} if the provided inputs are invalid in terms of how PDFs are specified
     */
    private static boolean arePdfInputsInvalid(List<InferenceStringGroup> inputs) {
        boolean containsMultipleInputs = inputs.size() > 1 || inputs.getFirst().containsMultipleInferenceStrings();
        return containsMultipleInputs && inputs.stream().anyMatch(InferenceStringGroup::containsPdfEntry);
    }

    @Override
    public boolean supportsNonTextEmbeddingContent() {
        return true;
    }

    @Override
    public boolean requiresSingleInputEmbeddingRequest(Model model, InferenceString input) {
        return input.dataType() == DataType.PDF;
    }

    @Override
    protected boolean supportsMultipleItemsPerContent() {
        return true;
    }

    @Override
    public Model updateModelWithEmbeddingDetails(Model model, int embeddingSize) {
        if (model instanceof JinaAIEmbeddingsModel embeddingsModel) {
            var serviceSettings = embeddingsModel.getServiceSettings();
            var similarityFromModel = serviceSettings.similarity();
            var similarityToUse = similarityFromModel == null ? defaultSimilarity(serviceSettings.getEmbeddingType()) : similarityFromModel;

            var updatedServiceSettings = updateEmbeddingDetails(serviceSettings, embeddingSize, similarityToUse);

            if (updatedServiceSettings.equals(serviceSettings)) {
                return model;
            }

            return new JinaAIEmbeddingsModel(embeddingsModel, updatedServiceSettings);
        } else {
            throw ServiceUtils.invalidModelTypeForUpdateModelWithEmbeddingDetails(model.getClass());
        }
    }

    /**
     * Return the default similarity measure for the embedding type.
     * Float embeddings default to cosine similarity since we cannot guarantee third-party providers
     * return unit-length vectors. BIT and BINARY embeddings use l2_norm.
     *
     * @param embeddingType the Jina AI embedding type
     * @return The default similarity.
     */
    static SimilarityMeasure defaultSimilarity(JinaAIEmbeddingType embeddingType) {
        if (embeddingType == JinaAIEmbeddingType.BINARY || embeddingType == JinaAIEmbeddingType.BIT) {
            return SimilarityMeasure.L2_NORM;
        }
        return SimilarityMeasure.COSINE;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    /**
     * The {@code jina-reranker-m0} model <a href="https://jina.ai/models/jina-reranker-m0">has a 10,000 token input length</a>, which is
     * the smallest of the non-deprecated Jina reranker models, so that value is used here.
     * <p>
     * Using 1 token = 0.75 words as a rough estimate, we get 7500 words. Allowing for some headroom, we set the window size to 7000 words
     * @param modelId The model ID
     * @return the max input size for the model, in words
     */
    @Override
    public int rerankerWindowSize(String modelId) {
        return 7000;
    }

    public static class Configuration {
        public static InferenceServiceConfiguration get() {
            return CONFIGURATION.getOrCompute();
        }

        private static final LazyInitializable<InferenceServiceConfiguration, RuntimeException> CONFIGURATION = new LazyInitializable<>(
            () -> {
                var configurationMap = new HashMap<String, SettingsConfiguration>();

                configurationMap.put(
                    MODEL_ID,
                    new SettingsConfiguration.Builder(SUPPORTED_TASK_TYPES).setDescription(
                        "The name of the model to use for the inference task."
                    )
                        .setLabel("Model ID")
                        .setRequired(true)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    DIMENSIONS,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.EMBEDDING)).setDescription(
                        "The number of dimensions the resulting embeddings should have. For more information refer to "
                            + "https://api.jina.ai/docs#tag/embeddings/operation/create_embedding_v1_embeddings_post."
                    )
                        .setLabel("Dimensions")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.INTEGER)
                        .build()
                );

                configurationMap.put(
                    EMBEDDING_TYPE,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.EMBEDDING)).setDescription(
                        Strings.format(
                            "The type of embedding to return. One of %s. bit and binary are equivalent and are encoded as "
                                + "bytes with signed int8 precision.",
                            EnumSet.allOf(JinaAIEmbeddingType.class)
                        )
                    )
                        .setLabel("Embedding type")
                        .setDefaultValue("float")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    SIMILARITY,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.EMBEDDING)).setDescription(
                        Strings.format(
                            "The similarity measure. One of %s. For float embeddings, the default similarity "
                                + "is cosine. For bit and binary embeddings, the default similarity is l2_norm.",
                            EnumSet.allOf(SimilarityMeasure.class)
                        )
                    )
                        .setLabel("Similarity")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.put(
                    URL,
                    new SettingsConfiguration.Builder(EnumSet.of(TaskType.TEXT_EMBEDDING, TaskType.EMBEDDING)).setDescription(
                        "The full URL of the embeddings endpoint, for example https://my-host/v1/embeddings. Use this to send requests "
                            + "to a self-hosted server that implements the JinaAI embeddings API instead of the default JinaAI endpoint."
                    )
                        .setLabel("URL")
                        .setRequired(false)
                        .setSensitive(false)
                        .setUpdatable(false)
                        .setType(SettingsConfigurationFieldType.STRING)
                        .build()
                );

                configurationMap.putAll(DefaultSecretSettings.toSettingsConfiguration(SUPPORTED_TASK_TYPES));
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
