/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.elastic;

import org.apache.hc.core5.http.HttpHeaders;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.TestPlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.inference.ChunkInferenceInput;
import org.elasticsearch.inference.ChunkedInference;
import org.elasticsearch.inference.DataFormat;
import org.elasticsearch.inference.DataType;
import org.elasticsearch.inference.DecisionQuestion;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.inference.DecisionRequest;
import org.elasticsearch.inference.DocumentExtractionRequest;
import org.elasticsearch.inference.EmbeddingRequest;
import org.elasticsearch.inference.EmptySecretSettings;
import org.elasticsearch.inference.InferenceService;
import org.elasticsearch.inference.InferenceServiceConfiguration;
import org.elasticsearch.inference.InferenceServiceConfigurationTests;
import org.elasticsearch.inference.InferenceServiceExtension;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.InferenceStringGroupTests;
import org.elasticsearch.inference.InferenceStringTests;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.Model;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ModelSecrets;
import org.elasticsearch.inference.RerankRequest;
import org.elasticsearch.inference.RerankingInferenceService;
import org.elasticsearch.inference.ServiceSettings;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.UnifiedCompletionRequest;
import org.elasticsearch.inference.UnifiedCompletionRequestBody;
import org.elasticsearch.inference.UnparsedModel;
import org.elasticsearch.inference.completion.ContentObject;
import org.elasticsearch.inference.completion.ContentObject.ContentObjectImage;
import org.elasticsearch.inference.completion.ContentObject.ContentObjectImage.ContentObjectImageUrl;
import org.elasticsearch.inference.completion.ContentObjects;
import org.elasticsearch.inference.completion.ContentString;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.inference.completion.Reasoning;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.inference.completion.Template;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.chunking.ChunkingSettingsOptions;
import org.elasticsearch.xpack.core.inference.chunking.EmbeddingRequestChunker;
import org.elasticsearch.xpack.core.inference.chunking.WordBoundaryChunkingSettings;
import org.elasticsearch.xpack.core.inference.results.ChunkedInferenceEmbedding;
import org.elasticsearch.xpack.core.inference.results.CompletionResults;
import org.elasticsearch.xpack.core.inference.results.DecisionResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingFloatResultsTests;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResultsTests;
import org.elasticsearch.xpack.core.inference.results.RankedDocsResultsTests;
import org.elasticsearch.xpack.core.inference.results.SparseEmbeddingResultsTests;
import org.elasticsearch.xpack.core.inference.results.UnifiedChatCompletionException;
import org.elasticsearch.xpack.inference.InferenceFeatures;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.common.InferencePreferencesCache;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSender;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSenderTests;
import org.elasticsearch.xpack.inference.external.http.sender.InferenceInputs;
import org.elasticsearch.xpack.inference.external.http.sender.UnifiedChatInput;
import org.elasticsearch.xpack.inference.services.InferenceEventsAssertion;
import org.elasticsearch.xpack.inference.services.InferenceServiceTestCase;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceChatCompletionTaskSettings;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceCompletionModelTests;
import org.elasticsearch.xpack.inference.services.elastic.completion.ElasticInferenceServiceCompletionServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.decision.ElasticInferenceServiceDecisionModel;
import org.elasticsearch.xpack.inference.services.elastic.decision.ElasticInferenceServiceDecisionModelTests;
import org.elasticsearch.xpack.inference.services.elastic.decision.ElasticInferenceServiceDecisionTaskSettings;
import org.elasticsearch.xpack.inference.services.elastic.denseembeddings.ElasticInferenceServiceDenseEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.elastic.denseembeddings.ElasticInferenceServiceDenseEmbeddingsModelTests;
import org.elasticsearch.xpack.inference.services.elastic.denseembeddings.ElasticInferenceServiceDenseEmbeddingsServiceSettings;
import org.elasticsearch.xpack.inference.services.elastic.documentextraction.ElasticInferenceServiceDocumentExtractionModel;
import org.elasticsearch.xpack.inference.services.elastic.documentextraction.ElasticInferenceServiceDocumentExtractionModelTests;
import org.elasticsearch.xpack.inference.services.elastic.documentextraction.ElasticInferenceServiceDocumentExtractionTaskSettings;
import org.elasticsearch.xpack.inference.services.elastic.rerank.ElasticInferenceServiceRerankModel;
import org.elasticsearch.xpack.inference.services.elastic.rerank.ElasticInferenceServiceRerankModelTests;
import org.elasticsearch.xpack.inference.services.elastic.sparseembeddings.ElasticInferenceServiceSparseEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.elasticsearch.ElserModels;
import org.elasticsearch.xpack.inference.services.settings.EnforcingEmptyTaskSettings;
import org.elasticsearch.xpack.inference.services.settings.ImmutableEmptyTaskSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.validation.ModelValidatorBuilder;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.ExceptionsHelper.unwrapCause;
import static org.elasticsearch.common.xcontent.XContentHelper.stripWhitespace;
import static org.elasticsearch.common.xcontent.XContentHelper.toXContent;
import static org.elasticsearch.inference.DataFormat.BASE64;
import static org.elasticsearch.inference.DataFormat.URL;
import static org.elasticsearch.inference.DataType.IMAGE;
import static org.elasticsearch.inference.InferenceString.ofText;
import static org.elasticsearch.inference.InferenceStringTests.TEST_DATA_URI;
import static org.elasticsearch.inference.InferenceStringTests.inferenceStringToMap;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.elasticsearch.xcontent.ToXContent.EMPTY_PARAMS;
import static org.elasticsearch.xpack.core.inference.results.CompletionResultsTests.buildExpectationCompletion;
import static org.elasticsearch.xpack.inference.Utils.getInvalidModel;
import static org.elasticsearch.xpack.inference.Utils.getPersistedConfigMap;
import static org.elasticsearch.xpack.inference.Utils.getRequestConfigMap;
import static org.elasticsearch.xpack.inference.Utils.mockClusterServiceEmpty;
import static org.elasticsearch.xpack.inference.external.http.Utils.entityAsMap;
import static org.elasticsearch.xpack.inference.external.http.Utils.getUrl;
import static org.elasticsearch.xpack.inference.services.SenderServiceTests.createMockSender;
import static org.elasticsearch.xpack.inference.services.ServiceComponentsTests.createWithEmptySettings;
import static org.elasticsearch.xpack.inference.services.elastic.ccm.CCMAuthenticationApplierFactoryTests.createNoopApplierFactory;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.isA;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class ElasticInferenceServiceTests extends InferenceServiceTestCase {

    private static final String URL_VALUE = "http://eis-gateway.com";
    private static final String INFERENCE_ENTITY_ID = "id";
    private static final String MODEL_ID_VALUE = "some model id";

    private static final FeatureService FEATURE_SERVICE = new FeatureService(List.of(new InferenceFeatures()));

    public void testParseRequestConfig_CreatesASparseEmbeddingsModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.SPARSE_EMBEDDING,
                getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL), Map.of(), Map.of()),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);
            assertThat(model, instanceOf(ElasticInferenceServiceSparseEmbeddingsModel.class));

            var sparseEmbeddingsModel = (ElasticInferenceServiceSparseEmbeddingsModel) model;
            assertThat(sparseEmbeddingsModel.getServiceSettings().modelId(), is(ElserModels.ELSER_V2_MODEL));
        }
    }

    public void testParseRequestConfig_CreatesADenseEmbeddingsModel_TextEmbedding() throws IOException {
        testParseRequestConfig_CreatesADenseEmbeddingsModel(TaskType.TEXT_EMBEDDING);
    }

    public void testParseRequestConfig_CreatesADenseEmbeddingsModel_Embedding() throws IOException {
        testParseRequestConfig_CreatesADenseEmbeddingsModel(TaskType.EMBEDDING);
    }

    private void testParseRequestConfig_CreatesADenseEmbeddingsModel(TaskType taskType) throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelId = "embedding_model";
            var dimensions = 1024;
            var similarity = "cosine";
            var maxInputTokens = 2048;
            var chunkingStrategy = "word";
            var maxChunkSize = 24;
            var overlap = maxChunkSize / 4;
            var modelListener = new TestPlainActionFuture<Model>();

            Map<String, Object> chunkingSettingsMap = new HashMap<>();
            chunkingSettingsMap.put(ChunkingSettingsOptions.STRATEGY.toString(), chunkingStrategy);
            chunkingSettingsMap.put(ChunkingSettingsOptions.MAX_CHUNK_SIZE.toString(), maxChunkSize);
            chunkingSettingsMap.put(ChunkingSettingsOptions.OVERLAP.toString(), overlap);
            service.parseRequestConfig(
                "id",
                taskType,
                getRequestConfigMap(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        ServiceFields.DIMENSIONS,
                        dimensions,
                        ServiceFields.SIMILARITY,
                        similarity,
                        ServiceFields.MAX_INPUT_TOKENS,
                        maxInputTokens
                    ),
                    Map.of(),
                    chunkingSettingsMap,
                    Map.of()
                ),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);

            assertThat(model, instanceOf(ElasticInferenceServiceDenseEmbeddingsModel.class));
            assertThat(model.getTaskSettings(), is(EnforcingEmptyTaskSettings.INSTANCE));
            assertThat(model.getSecretSettings(), is(EmptySecretSettings.INSTANCE));
            assertThat(model.getConfigurations().getTaskType(), is(taskType));
            assertThat(model.getConfigurations().getChunkingSettings(), is(new WordBoundaryChunkingSettings(maxChunkSize, overlap)));

            var serviceSettings = ((ElasticInferenceServiceDenseEmbeddingsModel) model).getServiceSettings();
            assertThat(serviceSettings.modelId(), is(modelId));
            assertThat(serviceSettings.dimensions(), is(dimensions));
            assertThat(serviceSettings.similarity(), is(SimilarityMeasure.fromString(similarity)));
            assertThat(serviceSettings.maxInputTokens(), is(maxInputTokens));
        }
    }

    public void testParseRequestConfig_CreatesARerankModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.RERANK,
                getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, "my-rerank-model-id"), Map.of(), Map.of()),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);

            assertThat(model, instanceOf(ElasticInferenceServiceRerankModel.class));
            ElasticInferenceServiceRerankModel rerankModel = (ElasticInferenceServiceRerankModel) model;
            assertThat(rerankModel.getServiceSettings().modelId(), is("my-rerank-model-id"));
        }
    }

    public void testParseRequestConfig_CreatesADocumentExtractionModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.DOCUMENT_EXTRACTION,
                getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, "my-document-extraction-model-id"), Map.of(), Map.of()),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);

            assertThat(model, instanceOf(ElasticInferenceServiceDocumentExtractionModel.class));
            ElasticInferenceServiceDocumentExtractionModel documentExtractionModel = (ElasticInferenceServiceDocumentExtractionModel) model;
            assertThat(documentExtractionModel.getServiceSettings().modelId(), is("my-document-extraction-model-id"));
            assertThat(documentExtractionModel.getTaskSettings(), is(ElasticInferenceServiceDocumentExtractionTaskSettings.EMPTY_SETTINGS));
        }
    }

    public void testParseRequestConfig_CreatesADocumentExtractionModel_WithTaskSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.DOCUMENT_EXTRACTION,
                getRequestConfigMap(
                    Map.of(ServiceFields.MODEL_ID, "my-document-extraction-model-id"),
                    new HashMap<>(Map.of(ElasticInferenceServiceDocumentExtractionTaskSettings.OUTPUT_FORMAT, "markdown")),
                    Map.of()
                ),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);

            assertThat(model, instanceOf(ElasticInferenceServiceDocumentExtractionModel.class));
            ElasticInferenceServiceDocumentExtractionModel documentExtractionModel = (ElasticInferenceServiceDocumentExtractionModel) model;
            assertThat(documentExtractionModel.getTaskSettings().outputFormat(), is("markdown"));
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInConfig() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var config = getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL), Map.of(), Map.of());
            config.put("extra_key", "value");

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [elastic] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID, TaskType.SPARSE_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInServiceSettingsMap() throws IOException {
        try (var service = createServiceWithMockSender()) {
            Map<String, Object> serviceSettings = new HashMap<>(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL));
            serviceSettings.put("extra_key", "value");

            var config = getRequestConfigMap(serviceSettings, Map.of(), Map.of());

            var failureListener = getModelListenerForException(
                XContentParseException.class,
                "[service_settings] unknown field [extra_key]"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID, TaskType.SPARSE_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenRateLimitFieldExistsInServiceSettingsMap() throws IOException {
        try (var service = createServiceWithMockSender()) {
            Map<String, Object> serviceSettings = new HashMap<>(
                Map.of(
                    ServiceFields.MODEL_ID,
                    ElserModels.ELSER_V2_MODEL,
                    RateLimitSettings.FIELD_NAME,
                    new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, 100))
                )
            );

            var config = getRequestConfigMap(serviceSettings, Map.of(), Map.of());

            var failureListener = ActionListener.<Model>wrap(model -> fail("Model parsing should have failed"), e -> {
                assertThat(e, instanceOf(XContentParseException.class));
                assertThat(e.getCause(), instanceOf(ElasticsearchParseException.class));
                assertThat(
                    e.getCause().getMessage(),
                    containsString(
                        "[service_settings] rate limit settings are not permitted for service [elastic] and task type [sparse_embedding]"
                    )
                );
            });
            service.parseRequestConfig(INFERENCE_ENTITY_ID, TaskType.SPARSE_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInTaskSettingsMap() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var taskSettings = Map.of("extra_key", (Object) "value");

            var config = getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL), taskSettings, Map.of());

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [elastic] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID, TaskType.SPARSE_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInSecretSettingsMap() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var secretSettings = Map.of("extra_key", (Object) "value");

            var config = getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL), Map.of(), secretSettings);

            var failureListener = getModelListenerForException(
                XContentParseException.class,
                "[service_settings] unknown field [extra_key]"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID, TaskType.SPARSE_EMBEDDING, config, failureListener);
        }
    }

    /**
     * Like {@link org.elasticsearch.xpack.inference.Utils#getModelListenerForException} but matches the message with
     * {@code containsString}, since {@link XContentParseException} messages are prefixed with a parse location.
     */
    private static ActionListener<Model> getModelListenerForException(Class<?> exceptionClass, String expectedMessage) {
        return ActionListener.wrap(model -> fail("Model parsing should have failed"), e -> {
            assertThat(e, Matchers.instanceOf(exceptionClass));
            assertThat(e.getMessage(), Matchers.containsString(expectedMessage));
        });
    }

    public void testParseStoredConfig_CreatesASparseEmbeddingModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getBaseSparseEmbeddingConfig();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    public void testParseStoredConfig_CreatesADenseEmbeddingsModel_TextEmbedding() throws IOException {
        testParseStoredConfig_CreatesADenseEmbeddingsModel(TaskType.TEXT_EMBEDDING);
    }

    public void testParseStoredConfig_CreatesADenseEmbeddingsModel_Embedding() throws IOException {
        testParseStoredConfig_CreatesADenseEmbeddingsModel(TaskType.EMBEDDING);
    }

    private void testParseStoredConfig_CreatesADenseEmbeddingsModel(TaskType taskType) throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelId = "embedding_model";
            var dimensions = 1024;
            var similarity = "cosine";
            var maxInputTokens = 2048;
            var chunkingStrategy = "word";
            var maxChunkSize = 24;
            var overlap = maxChunkSize / 4;

            Map<String, Object> chunkingSettingsMap = new HashMap<>();
            chunkingSettingsMap.put(ChunkingSettingsOptions.STRATEGY.toString(), chunkingStrategy);
            chunkingSettingsMap.put(ChunkingSettingsOptions.MAX_CHUNK_SIZE.toString(), maxChunkSize);
            chunkingSettingsMap.put(ChunkingSettingsOptions.OVERLAP.toString(), overlap);
            var config = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        ServiceFields.DIMENSIONS,
                        dimensions,
                        ServiceFields.SIMILARITY,
                        similarity,
                        ServiceFields.MAX_INPUT_TOKENS,
                        maxInputTokens
                    )
                ),
                Map.of(),
                chunkingSettingsMap,
                Map.of()
            );
            var model = service.parsePersistedConfig(
                new UnparsedModel("id", taskType, ElasticInferenceService.NAME, config.config(), config.secrets())
            );

            assertThat(model, instanceOf(ElasticInferenceServiceDenseEmbeddingsModel.class));
            assertThat(model.getTaskSettings(), is(EnforcingEmptyTaskSettings.INSTANCE));
            assertThat(model.getSecretSettings(), is(EmptySecretSettings.INSTANCE));
            assertThat(model.getConfigurations().getTaskType(), is(taskType));
            assertThat(model.getConfigurations().getChunkingSettings(), is(new WordBoundaryChunkingSettings(maxChunkSize, overlap)));

            var serviceSettings = ((ElasticInferenceServiceDenseEmbeddingsModel) model).getServiceSettings();
            assertThat(serviceSettings.modelId(), is(modelId));
            assertThat(serviceSettings.dimensions(), is(dimensions));
            assertThat(serviceSettings.similarity(), is(SimilarityMeasure.fromString(similarity)));
            assertThat(serviceSettings.maxInputTokens(), is(maxInputTokens));
        }
    }

    public void testParsePersistedConfig_DoesNotThrowWhenAnExtraKeyExistsInConfig() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getExtraKeyInConfig();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    private static Utils.PersistedConfig getBaseSparseEmbeddingConfig() {
        return getPersistedConfigMap(new HashMap<>(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL)), Map.of(), Map.of());
    }

    private static Utils.PersistedConfig getExtraKeyInConfig() {
        var persistedConfig = getBaseSparseEmbeddingConfig();
        persistedConfig.config().put("extra_key", "value");
        return persistedConfig;
    }

    public void testParseStoredConfig_DoesNotThrowWhenAnExtraKeyExistsInServiceSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getExtraKeyInServiceSettings();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    private static Utils.PersistedConfig getExtraKeyInServiceSettings() {
        Map<String, Object> serviceSettingsMap = new HashMap<>(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL));
        serviceSettingsMap.put("extra_key", "value");
        return getPersistedConfigMap(serviceSettingsMap, Map.of(), Map.of());
    }

    public void testParseStoredConfig_DoesNotThrowWhenRateLimitFieldExistsInServiceSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getRateLimitInServiceSettings();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    private static Utils.PersistedConfig getRateLimitInServiceSettings() {
        Map<String, Object> serviceSettingsMap = new HashMap<>(
            Map.of(
                ServiceFields.MODEL_ID,
                ElserModels.ELSER_V2_MODEL,
                RateLimitSettings.FIELD_NAME,
                new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, 100))
            )
        );
        return getPersistedConfigMap(serviceSettingsMap, Map.of(), Map.of());
    }

    public void testParseStoredConfig_DoesNotThrowWhenAnExtraKeyExistsInTaskSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getExtraKeyInTaskSettings();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    private static Utils.PersistedConfig getExtraKeyInTaskSettings() {
        var taskSettings = Map.of("extra_key", (Object) "value");
        return getPersistedConfigMap(new HashMap<>(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL)), taskSettings, Map.of());
    }

    public void testParseStoredConfig_DoesNotThrowWhenAnExtraKeyExistsInSecretsSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var mockedPersistedConfig = getExtraKeyInSecretsSettings();

            assertSparseEmbeddingModelFromPersistedConfig(
                service.parsePersistedConfig(
                    new UnparsedModel(
                        INFERENCE_ENTITY_ID,
                        TaskType.SPARSE_EMBEDDING,
                        ElasticInferenceService.NAME,
                        mockedPersistedConfig.config(),
                        mockedPersistedConfig.secrets()
                    )
                ),
                ElserModels.ELSER_V2_MODEL
            );
        }
    }

    private static Utils.PersistedConfig getExtraKeyInSecretsSettings() {
        var secretSettingsMap = Map.of("extra_key", (Object) "value");
        return getPersistedConfigMap(
            new HashMap<>(Map.of(ServiceFields.MODEL_ID, ElserModels.ELSER_V2_MODEL)),
            Map.of(),
            secretSettingsMap
        );
    }

    private static void assertSparseEmbeddingModelFromPersistedConfig(Model model, String expectedModelId) {
        assertThat(model, instanceOf(ElasticInferenceServiceSparseEmbeddingsModel.class));
        var sparseEmbeddingsModel = (ElasticInferenceServiceSparseEmbeddingsModel) model;
        assertThat(sparseEmbeddingsModel.getServiceSettings().modelId(), is(expectedModelId));
        assertThat(sparseEmbeddingsModel.getTaskSettings(), is(EnforcingEmptyTaskSettings.INSTANCE));
        assertThat(sparseEmbeddingsModel.getSecretSettings(), is(EmptySecretSettings.INSTANCE));
    }

    public void testParseRequestConfig_CreatesADecisionModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.DECISION,
                getRequestConfigMap(
                    Map.of(ServiceFields.MODEL_ID, "my-decision-model-id"),
                    Map.of(
                        DecisionQuestions.QUESTIONS_FIELD,
                        Map.of("is_complaint", Map.of("type", "predicate", "instructions", "Is the customer complaining?"))
                    ),
                    Map.of()
                ),
                modelListener
            );

            var model = modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT);
            assertThat(model, instanceOf(ElasticInferenceServiceDecisionModel.class));

            var decisionModel = (ElasticInferenceServiceDecisionModel) model;
            assertThat(decisionModel.getServiceSettings().modelId(), is("my-decision-model-id"));
            assertThat(
                decisionModel.getTaskSettings(),
                is(
                    new ElasticInferenceServiceDecisionTaskSettings(
                        new DecisionQuestions(Map.of("is_complaint", new DecisionQuestion.Predicate("Is the customer complaining?")))
                    )
                )
            );
            assertThat(decisionModel.getSecretSettings(), is(EmptySecretSettings.INSTANCE));
        }
    }

    public void testParseRequestConfig_DecisionModel_RejectsUnknownTaskSettings() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var modelListener = new TestPlainActionFuture<Model>();

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID,
                TaskType.DECISION,
                getRequestConfigMap(Map.of(ServiceFields.MODEL_ID, "my-decision-model-id"), Map.of("unknown_field", "value"), Map.of()),
                modelListener
            );

            var exception = expectThrows(Exception.class, () -> modelListener.actionGet(ESTestCase.TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), containsString("unknown field [unknown_field]"));
        }
    }

    public void testDecisionInfer_SendsDecisionRequest_WithStoredQuestions() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody("""
                {
                    "answers": [
                        {"type": "predicate", "name": "is_complaint", "probability": 0.92},
                        {
                            "type": "choice",
                            "name": "team",
                            "choice": "billing",
                            "confidence": 0.9,
                            "probabilities": [{"value": "billing", "probability": 0.95}, {"value": "other", "probability": 0.05}]
                        }
                    ]
                }
                """));

            var choices = new LinkedHashMap<String, String>();
            choices.put("billing", "Charges, refunds, invoices");
            choices.put("other", null);
            var questions = new LinkedHashMap<String, DecisionQuestion>();
            questions.put("is_complaint", new DecisionQuestion.Predicate("Is the customer complaining?"));
            questions.put("team", new DecisionQuestion.Choice("Which team should handle this?", choices));
            var model = ElasticInferenceServiceDecisionModelTests.createModel(
                elasticInferenceServiceURL,
                "my-model-id",
                new DecisionQuestions(questions)
            );

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            var input = ofText("I was charged twice.");
            service.decisionInfer(model, new DecisionRequest(new InferenceStringGroup(input), null), null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(result, instanceOf(DecisionResults.class));
            var answers = ((DecisionResults) result).answers();
            assertThat(answers.get("is_complaint"), is(new DecisionResults.PredicateAnswer(0.92)));
            assertThat(answers.get("team"), is(new DecisionResults.ChoiceAnswer("billing", Map.of("billing", 0.95, "other", 0.05), 0.9)));

            var request = webServer.requests().getFirst();
            assertThat(request.getUri().getPath(), is("/api/v1/decide"));
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), equalTo("application/json; charset=UTF-8"));
            assertThat(
                entityAsMap(request.getBody()),
                is(
                    Map.of(
                        "model",
                        "my-model-id",
                        "input",
                        inferenceStringToMap(input),
                        "questions",
                        List.of(
                            Map.of("type", "predicate", "name", "is_complaint", "instructions", "Is the customer complaining?"),
                            Map.of(
                                "type",
                                "choice",
                                "name",
                                "team",
                                "instructions",
                                "Which team should handle this?",
                                "choices",
                                List.of(Map.of("value", "billing", "description", "Charges, refunds, invoices"), Map.of("value", "other"))
                            )
                        )
                    )
                )
            );
        }
    }

    public void testDecisionInfer_RequestQuestionsReplaceStoredQuestions_ImageInput() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody("""
                {
                    "answers": [
                        {
                            "type": "score",
                            "name": "severity",
                            "score": 0.3,
                            "confidence": 0.7,
                            "probabilities": [
                                {"value": 0, "label": "cosmetic", "probability": 0.7},
                                {"value": 1, "label": "blocking", "probability": 0.3}
                            ]
                        }
                    ]
                }
                """));

            var model = ElasticInferenceServiceDecisionModelTests.createModel(
                elasticInferenceServiceURL,
                "my-model-id",
                new DecisionQuestions(Map.of("stored", new DecisionQuestion.Predicate("Stored question?")))
            );
            Map<String, Object> taskSettings = new HashMap<>();
            taskSettings.put(
                DecisionQuestions.QUESTIONS_FIELD,
                Map.of(
                    "severity",
                    Map.of("type", "score", "instructions", "How severe is the damage?", "levels", List.of("cosmetic", "blocking"))
                )
            );
            var input = randomFrom(
                new InferenceString(IMAGE, BASE64, TEST_DATA_URI),
                new InferenceString(IMAGE, URL, "https://example.com/image.png")
            );
            var decisionRequest = new DecisionRequest(new InferenceStringGroup(input), taskSettings);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.decisionInfer(model, decisionRequest, null, listener);

            var result = (DecisionResults) listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(
                result.answers(),
                is(Map.of("severity", new DecisionResults.ScoreAnswer(0.3, Map.of("cosmetic", 0.7, "blocking", 0.3), 0.7)))
            );

            assertThat(
                entityAsMap(webServer.requests().getFirst().getBody()),
                is(
                    Map.of(
                        "model",
                        "my-model-id",
                        "input",
                        inferenceStringToMap(input),
                        "questions",
                        List.of(
                            Map.of(
                                "type",
                                "score",
                                "name",
                                "severity",
                                "instructions",
                                "How severe is the damage?",
                                "levels",
                                List.of(Map.of("label", "cosmetic"), Map.of("label", "blocking"))
                            )
                        )
                    )
                )
            );
        }
    }

    public void testDecisionInfer_MultiPartInput_IsSentAsContentInOrder() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody("""
                {
                    "answers": [{"type": "predicate", "name": "matches", "probability": 0.8}]
                }
                """));

            var model = ElasticInferenceServiceDecisionModelTests.createModel(
                elasticInferenceServiceURL,
                "my-model-id",
                new DecisionQuestions(Map.of("matches", new DecisionQuestion.Predicate("Does the receipt match the order?")))
            );
            var parts = List.of(
                ofText("Is this receipt for the order below?"),
                new InferenceString(IMAGE, BASE64, TEST_DATA_URI),
                ofText("Order 1234")
            );

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.decisionInfer(model, new DecisionRequest(new InferenceStringGroup(parts), null), null, listener);

            // One answer per question, however many parts the input has
            var result = (DecisionResults) listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(result.answers(), is(Map.of("matches", new DecisionResults.PredicateAnswer(0.8))));

            assertThat(webServer.requests(), hasSize(1));
            assertThat(
                entityAsMap(webServer.requests().getFirst().getBody()),
                is(
                    Map.of(
                        "model",
                        "my-model-id",
                        "input",
                        Map.of("content", parts.stream().map(InferenceStringTests::inferenceStringToMap).toList()),
                        "questions",
                        List.of(Map.of("type", "predicate", "name", "matches", "instructions", "Does the receipt match the order?"))
                    )
                )
            );
        }
    }

    public void testDecisionInfer_ThrowsValidationError_WhenNoQuestions() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var model = ElasticInferenceServiceDecisionModelTests.createModel(getUrl(webServer), "my-model-id");
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.decisionInfer(model, DecisionRequest.of("some input"), null, listener);

            var exception = expectThrows(ValidationException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(
                exception.getMessage(),
                is(
                    "Validation Failed: 1: No questions to answer, "
                        + "specify [questions] in the [task_settings] of the inference endpoint or the request;"
                )
            );
        }
    }

    public void testDecisionInfer_ThrowsForNonDecisionModel() throws IOException {
        try (var service = createServiceWithMockSender()) {
            var model = ElasticInferenceServiceRerankModelTests.createModel(getUrl(webServer), "my-model-id");
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.decisionInfer(model, DecisionRequest.of("some input"), null, listener);

            var exception = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), containsString("The internal model was invalid"));
        }
    }

    public void testChatCompletionValidation_SendsTextAndImageProbeForImageOnlyModel() throws IOException {
        var sender = createMockSender();
        var factory = mock(HttpRequestSender.Factory.class);
        when(factory.createSender()).thenReturn(sender);

        // jina-ocr-v1 rejects text-only requests, so the probe must include an image
        var model = ElasticInferenceServiceCompletionModelTests.createModel(
            "http://localhost",
            "inference-id",
            ElasticInferenceService.IMAGE_ONLY_CHAT_COMPLETION_MODEL_ID,
            TaskType.CHAT_COMPLETION,
            ImmutableEmptyTaskSettings.INSTANCE
        );

        try (var service = createService(factory)) {
            var validator = ModelValidatorBuilder.buildModelValidator(TaskType.CHAT_COMPLETION, service);
            validator.validate(service, model, TEST_REQUEST_TIMEOUT, new TestPlainActionFuture<>());

            var inputsCaptor = ArgumentCaptor.forClass(InferenceInputs.class);
            verify(sender, times(1)).send(any(), inputsCaptor.capture(), any(), any());
            var inputs = (UnifiedChatInput) inputsCaptor.getValue();
            var content = inputs.getRequest().messages().getFirst().content();
            assertTrue(content.containsMultimodalContent());
            assertThat(content, instanceOf(ContentObjects.class));
            var types = ((ContentObjects) content).contentObjects().stream().map(ContentObject::type).toList();
            assertThat(types, is(List.of(ContentObject.ContentObjectType.TEXT, ContentObject.ContentObjectType.IMAGE_URL)));
        }
    }

    public void testChatCompletionValidation_SendsProbeForOtherModels() throws IOException {
        var sender = createMockSender();
        var factory = mock(HttpRequestSender.Factory.class);
        when(factory.createSender()).thenReturn(sender);

        var model = ElasticInferenceServiceCompletionModelTests.createModel(
            "http://localhost",
            "inference-id",
            "rainbow-sprinkles",
            TaskType.CHAT_COMPLETION,
            ImmutableEmptyTaskSettings.INSTANCE
        );

        try (var service = createService(factory)) {
            assertNull(service.getServiceIntegrationValidator(TaskType.TEXT_EMBEDDING));

            var validator = ModelValidatorBuilder.buildModelValidator(TaskType.CHAT_COMPLETION, service);
            validator.validate(service, model, TEST_REQUEST_TIMEOUT, new TestPlainActionFuture<>());

            var inputsCaptor = ArgumentCaptor.forClass(InferenceInputs.class);
            verify(sender, times(1)).send(any(), inputsCaptor.capture(), any(), any());
            var inputs = (UnifiedChatInput) inputsCaptor.getValue();
            assertFalse(inputs.getRequest().messages().getFirst().content().containsMultimodalContent());
        }
    }

    public void testInfer_ThrowsErrorWhenTaskTypeIsNotValid_ChatCompletion() throws IOException {
        var sender = createMockSender();

        var factory = mock(HttpRequestSender.Factory.class);
        when(factory.createSender()).thenReturn(sender);

        var mockModel = getInvalidModel("model_id", "service_name", TaskType.CHAT_COMPLETION);

        try (var service = createService(factory)) {
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.infer(mockModel, List.of(""), false, new HashMap<>(), InputType.INGEST, null, listener);

            var thrownException = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            MatcherAssert.assertThat(
                thrownException.getMessage(),
                is(
                    "Inference entity [model_id] does not support task type [chat_completion] "
                        + "for inference, the task type must be one of [text_embedding, sparse_embedding, completion]. "
                        + "The task type for the inference entity is chat_completion, "
                        + "please use the _inference/chat_completion/model_id/_stream URL."
                )
            );

            verify(factory, times(1)).createSender();
        }

        verify(sender, times(1)).close();
        verifyNoMoreInteractions(factory);
        verifyNoMoreInteractions(sender);
    }

    public void testInfer_SendsSparseEmbeddingsRequest() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            String responseJson = """
                {
                    "data": [
                        {
                            "hello": 2.1259406,
                            "greet": 1.7073475
                        }
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var model = ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(elasticInferenceServiceURL, "my-model-id");
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.infer(model, List.of("input text"), false, new HashMap<>(), InputType.SEARCH, null, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(
                result.asMap(),
                Matchers.is(
                    SparseEmbeddingResultsTests.buildExpectationSparseEmbeddings(
                        List.of(
                            new SparseEmbeddingResultsTests.EmbeddingExpectation(Map.of("hello", 2.1259406f, "greet", 1.7073475f), false)
                        )
                    )
                )
            );
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            var requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(Map.of("input", List.of("input text"), "model", "my-model-id", "usage_context", "search")));
        }
    }

    /**
     * Covers the seam that {@link org.elasticsearch.xpack.inference.services.elastic.action.ModelStrategyFactoryTests} cannot: that
     * {@code doInfer} accepts a {@link TaskType#COMPLETION} model, converts the {@code CompletionInput} into a non-streaming
     * {@code UnifiedChatInput}, and returns {@link CompletionResults} rather than the unified chat-completion shape.
     */
    public void testInfer_SendsCompletionRequest() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            String responseJson = """
                {
                    "id": "chatcmpl-123",
                    "object": "chat.completion",
                    "created": 1677652288,
                    "model": "my-model-id",
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": "Hello there, how may I assist you today?"
                            },
                            "finish_reason": "stop"
                        }
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                elasticInferenceServiceURL,
                MODEL_ID_VALUE,
                TaskType.COMPLETION
            );
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.infer(model, List.of("input text"), false, new HashMap<>(), InputType.UNSPECIFIED, null, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(result, instanceOf(CompletionResults.class));
            assertThat(result.asMap(), is(buildExpectationCompletion(List.of("Hello there, how may I assist you today?"))));

            var requestMap = entityAsMap(webServer.requests().getFirst().getBody());
            assertThat(requestMap.get("model"), is(MODEL_ID_VALUE));
            assertFalse((Boolean) requestMap.get("stream"));
        }
    }

    public void testInfer_SendsTextEmbeddingsRequest() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            float[] embeddings = { 0.123f, 0.456f };
            String responseJson = Strings.format("""
                {
                    "data": [%s]
                }
                """, Arrays.toString(embeddings));

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = "my-model-id";
            var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createModel(
                TaskType.TEXT_EMBEDDING,
                elasticInferenceServiceURL,
                modelId
            );
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            var input = "input text";
            var inputType = "search";
            service.infer(model, List.of(input), false, new HashMap<>(), InputType.fromString(inputType), null, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(result, instanceOf(DenseEmbeddingFloatResults.class));
            assertThat(result.asMap(), Matchers.is(DenseEmbeddingFloatResultsTests.buildExpectationFloat(List.of(embeddings))));

            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            var requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(Map.of("input", List.of(input), "model", modelId, "usage_context", inputType)));
        }
    }

    @SuppressWarnings("unchecked")
    public void testRerankInfer_SendsRerankRequest() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            String responseJson = """
                {
                    "results": [
                        {"index": 0, "relevance_score": 0.95},
                        {"index": 1, "relevance_score": 0.85},
                        {"index": 2, "relevance_score": 0.75}
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = randomAlphaOfLength(8);
            var model = ElasticInferenceServiceRerankModelTests.createModel(elasticInferenceServiceURL, modelId);

            var docs = InferenceString.fromStringList(List.of(randomAlphaOfLength(8), randomAlphaOfLength(8), randomAlphaOfLength(8)));
            var query = ofText(randomAlphaOfLength(8));
            var topN = randomNonNegativeIntOrNull();

            var rerankRequest = new RerankRequest(docs, query, topN, null, Map.of());

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.rerankInfer(model, rerankRequest, null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            var resultMap = result.asMap();
            var rerankResults = (List<Map<String, Object>>) resultMap.get("rerank");
            assertThat(rerankResults.size(), Matchers.is(3));

            Map<String, Object> rankedDocOne = (Map<String, Object>) rerankResults.getFirst().get("ranked_doc");
            Map<String, Object> rankedDocTwo = (Map<String, Object>) rerankResults.get(1).get("ranked_doc");
            Map<String, Object> rankedDocThree = (Map<String, Object>) rerankResults.get(2).get("ranked_doc");

            assertThat(rankedDocOne.get("index"), equalTo(0));
            assertThat(rankedDocOne.get("relevance_score"), equalTo(0.95f));
            assertThat(rankedDocTwo.get("index"), equalTo(1));
            assertThat(rankedDocThree.get("index"), equalTo(2));

            // Verify the outgoing HTTP request
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            // Verify the outgoing request body
            Map<String, Object> requestMap = entityAsMap(request.getBody());
            Map<String, Object> expectedRequestMap = new HashMap<>(
                Map.of(
                    "query",
                    inferenceStringToMap(query),
                    "model",
                    modelId,
                    "documents",
                    docs.stream().map(InferenceStringTests::inferenceStringToMap).toList()
                )
            );
            if (topN != null) {
                expectedRequestMap.put("top_n", topN);
            }
            assertThat(requestMap, is(expectedRequestMap));
        }
    }

    public void testDocumentExtractionInfer_SendsDocumentExtractionRequest_WithoutTaskSettings() throws IOException {
        assertDocumentExtractionInferSendsRequest(ElasticInferenceServiceDocumentExtractionTaskSettings.EMPTY_SETTINGS, Map.of(), null);
    }

    public void testDocumentExtractionInfer_SendsDocumentExtractionRequest_WithStoredTaskSettings() throws IOException {
        assertDocumentExtractionInferSendsRequest(
            new ElasticInferenceServiceDocumentExtractionTaskSettings("markdown", Map.of("preset", "ocr", "page", 2)),
            Map.of(),
            Map.of("output_format", "markdown", "parameters", Map.of("preset", "ocr", "page", 2))
        );
    }

    public void testDocumentExtractionInfer_SendsDocumentExtractionRequest_WithRequestTaskSettings() throws IOException {
        assertDocumentExtractionInferSendsRequest(
            ElasticInferenceServiceDocumentExtractionTaskSettings.EMPTY_SETTINGS,
            Map.of("output_format", "text", "parameters", Map.of("preset", "pdf", "page", 2, "retain_images", "none")),
            Map.of("output_format", "text", "parameters", Map.of("preset", "pdf", "page", 2, "retain_images", "none"))
        );
    }

    public void testDocumentExtractionInfer_SendsDocumentExtractionRequest_RequestTaskSettingsOverrideStoredOnesPerField()
        throws IOException {
        assertDocumentExtractionInferSendsRequest(
            new ElasticInferenceServiceDocumentExtractionTaskSettings(
                "markdown",
                Map.of("preset", "pdf", "page", 1, "retain_images", "none")
            ),
            Map.of("parameters", Map.of("preset", "ocr", "page", 3)),
            // the preset and page parameters come from the request, output_format and the other parameters are kept from the stored
            // settings
            Map.of("output_format", "markdown", "parameters", Map.of("preset", "ocr", "page", 3, "retain_images", "none"))
        );
    }

    /**
     * The parameters are made-up values only demonstrating the pass-through; they are not valid parameters.
     * <p>
     * Parameters are passed through to the Elastic Inference Service as they are, including embedded objects, arrays and arrays of
     * objects. Stored and request parameters are merged per top-level parameter, so an object in the request replaces the stored one.
     */
    public void testDocumentExtractionInfer_SendsEmbeddedParameterObjects() throws IOException {
        assertDocumentExtractionInferSendsRequest(
            new ElasticInferenceServiceDocumentExtractionTaskSettings(
                null,
                Map.of("ocr", Map.of("preferEndToEnd", true, "inlineFormula", true), "targetSelector", List.of("main", "article"))
            ),
            Map.of(
                "parameters",
                Map.of(
                    "ocr",
                    Map.of("preferEndToEnd", false),
                    "layout",
                    Map.of("regions", List.of(Map.of("name", "header", "order", 1), Map.of("name", "body", "order", 2)))
                )
            ),
            Map.of(
                "parameters",
                Map.of(
                    "ocr",
                    Map.of("preferEndToEnd", false),
                    "targetSelector",
                    List.of("main", "article"),
                    "layout",
                    Map.of("regions", List.of(Map.of("name", "header", "order", 1), Map.of("name", "body", "order", 2)))
                )
            )
        );
    }

    public void testDocumentExtractionInfer_WithUnknownRequestTaskSetting_Fails() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            var model = ElasticInferenceServiceDocumentExtractionModelTests.createModel(elasticInferenceServiceURL, randomAlphaOfLength(8));
            var documents = List.of(
                new InferenceString(DataType.PDF, DataFormat.BASE64, "data:application/pdf;base64," + randomAlphanumericOfLength(16))
            );
            var documentExtractionRequest = new DocumentExtractionRequest(documents, Map.of("unknown_field", "value"));

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.documentExtractionInfer(model, documentExtractionRequest, null, listener);

            var exception = expectThrows(XContentParseException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), containsString("[task_settings] unknown field [unknown_field]"));
            assertThat(webServer.requests(), empty());
        }
    }

    /**
     * Runs a document extraction inference against a model carrying {@code storedTaskSettings} with {@code requestTaskSettings} in the
     * request body and asserts that the request sent to the Elastic Inference Service carries each entry of
     * {@code expectedTaskSettings} as a top-level field (or no such fields at all when null), as the settings are not forwarded as a
     * nested {@code task_settings} object.
     */
    @SuppressWarnings("unchecked")
    private void assertDocumentExtractionInferSendsRequest(
        ElasticInferenceServiceDocumentExtractionTaskSettings storedTaskSettings,
        Map<String, Object> requestTaskSettings,
        @Nullable Map<String, Object> expectedTaskSettings
    ) throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            String responseJson = """
                {
                    "results": [
                        {
                            "content": "# Annual Report 2025",
                            "format": "markdown",
                            "metadata": {"title": "Annual Report 2025"}
                        }
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = randomAlphaOfLength(8);
            var model = ElasticInferenceServiceDocumentExtractionModelTests.createModel(
                elasticInferenceServiceURL,
                modelId,
                storedTaskSettings
            );

            var documents = List.of(
                new InferenceString(DataType.PDF, DataFormat.BASE64, "data:application/pdf;base64," + randomAlphanumericOfLength(16))
            );
            var documentExtractionRequest = new DocumentExtractionRequest(documents, requestTaskSettings);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.documentExtractionInfer(model, documentExtractionRequest, null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            var resultMap = result.asMap();
            var documentExtractionResults = (List<Map<String, Object>>) resultMap.get("document_extraction");
            assertThat(documentExtractionResults.size(), Matchers.is(1));
            assertThat(documentExtractionResults.getFirst().get("content"), is("# Annual Report 2025"));
            assertThat(documentExtractionResults.getFirst().get("format"), is("markdown"));
            assertThat(documentExtractionResults.getFirst().get("metadata"), is(Map.of("title", "Annual Report 2025")));

            // The per-request model copy must not leak the request task settings into the stored model
            assertThat(model.getTaskSettings(), is(storedTaskSettings));

            // Verify the outgoing HTTP request
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getUri().getPath(), is("/api/v1/document-extraction"));
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            // Verify the outgoing request body
            var expectedRequestMap = new HashMap<String, Object>();
            expectedRequestMap.put("model", modelId);
            expectedRequestMap.put("input", documents.stream().map(document -> Map.of("content", inferenceStringToMap(document))).toList());
            if (expectedTaskSettings != null) {
                expectedRequestMap.putAll(expectedTaskSettings);
            }
            Map<String, Object> requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(expectedRequestMap));
        }
    }

    public void testRerankInfer_SendsReturnDocuments_AndReturnsDocuments() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            var docOne = randomAlphaOfLength(8);
            var docTwo = randomAlphaOfLength(8);
            String responseJson = Strings.format("""
                {
                    "results": [
                        {"index": 1, "relevance_score": 0.95, "text": "%s"},
                        {"index": 0, "relevance_score": 0.85, "text": "%s"}
                    ]
                }
                """, docTwo, docOne);

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = randomAlphaOfLength(8);
            var model = ElasticInferenceServiceRerankModelTests.createModel(elasticInferenceServiceURL, modelId);

            var docs = InferenceString.fromStringList(List.of(docOne, docTwo));
            var query = ofText(randomAlphaOfLength(8));

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.rerankInfer(model, new RerankRequest(docs, query, null, true, Map.of()), null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(
                result.asMap(),
                is(
                    RankedDocsResultsTests.buildExpectationRerank(
                        List.of(
                            new RankedDocsResultsTests.RerankExpectation(Map.of("index", 1, "relevance_score", 0.95f, "text", docTwo)),
                            new RankedDocsResultsTests.RerankExpectation(Map.of("index", 0, "relevance_score", 0.85f, "text", docOne))
                        )
                    )
                )
            );

            Map<String, Object> requestMap = entityAsMap(webServer.requests().getFirst().getBody());
            assertThat(
                requestMap,
                is(
                    Map.of(
                        "query",
                        inferenceStringToMap(query),
                        "model",
                        modelId,
                        "documents",
                        docs.stream().map(InferenceStringTests::inferenceStringToMap).toList(),
                        "return_documents",
                        true
                    )
                )
            );
        }
    }

    @SuppressWarnings("unchecked")
    public void testRerankInfer_SendsMultimodalRerankRequest() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            String responseJson = """
                {
                    "results": [
                        {"index": 0, "relevance_score": 0.95},
                        {"index": 1, "relevance_score": 0.85},
                        {"index": 2, "relevance_score": 0.75}
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = randomAlphaOfLength(8);
            var model = ElasticInferenceServiceRerankModelTests.createModel(elasticInferenceServiceURL, modelId);

            var docs = List.of(
                ofText(randomAlphaOfLength(8)),
                new InferenceString(IMAGE, BASE64, InferenceStringTests.randomDataURI()),
                ofText(randomAlphaOfLength(8))
            );
            var query = new InferenceString(IMAGE, BASE64, InferenceStringTests.randomDataURI());
            var topN = randomNonNegativeIntOrNull();

            var rerankRequest = new RerankRequest(docs, query, topN, null, Map.of());

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.rerankInfer(model, rerankRequest, null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            var resultMap = result.asMap();
            var rerankResults = (List<Map<String, Object>>) resultMap.get("rerank");
            assertThat(rerankResults.size(), Matchers.is(3));

            // Verify the outgoing HTTP request
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            // Verify the outgoing request body preserves the image type/format/value objects
            Map<String, Object> requestMap = entityAsMap(request.getBody());
            Map<String, Object> expectedRequestMap = new HashMap<>(
                Map.of(
                    "query",
                    inferenceStringToMap(query),
                    "model",
                    modelId,
                    "documents",
                    docs.stream().map(InferenceStringTests::inferenceStringToMap).toList()
                )
            );
            if (topN != null) {
                expectedRequestMap.put("top_n", topN);
            }
            assertThat(requestMap, is(expectedRequestMap));
        }
    }

    public void testRerankInfer_PropagatesProductUseCaseHeader() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            String responseJson = """
                {
                    "results": [
                        {"index": 0, "relevance_score": 0.95},
                        {"index": 1, "relevance_score": 0.85},
                        {"index": 2, "relevance_score": 0.75}
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            String productUseCase = "test-product-use-case";
            String productSolution = "security";
            String productFeature = "attack_discovery";
            String interactionId = "interaction-id";
            String traceId = "trace-id";
            String userId = "user-id";
            String spaceId = "space-id";
            threadPool.getThreadContext().putHeader("X-elastic-product-use-case", productUseCase);
            threadPool.getThreadContext().putHeader("X-elastic-product-solution", productSolution);
            threadPool.getThreadContext().putHeader("X-elastic-product-feature", productFeature);
            threadPool.getThreadContext().putHeader("X-Elastic-Inference-Interaction-Id", interactionId);
            threadPool.getThreadContext().putHeader("X-Elastic-Trace-Id", traceId);
            threadPool.getThreadContext().putHeader("X-Elastic-User-Id", userId);
            threadPool.getThreadContext().putHeader("X-Elastic-Space-Id", spaceId);

            var model = ElasticInferenceServiceRerankModelTests.createModel(elasticInferenceServiceURL, "my-model-id");
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.rerankInfer(
                model,
                new RerankRequest(
                    InferenceString.fromStringList(List.of("doc1")),
                    InferenceString.ofText("search query"),
                    randomNonNegativeIntOrNull(),
                    null,
                    Map.of()
                ),
                null,
                listener
            );

            listener.actionGet(TEST_REQUEST_TIMEOUT);

            // Verify the header was sent in the request
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            // Check that the product use case header was set correctly
            var productUseCaseHeaders = request.getHeaders().get("X-elastic-product-use-case");
            assertThat(productUseCaseHeaders, contains(productUseCase));
            assertThat(request.getHeaders().get("X-elastic-product-solution"), contains(productSolution));
            assertThat(request.getHeaders().get("X-elastic-product-feature"), contains(productFeature));
            assertThat(request.getHeaders().get("X-Elastic-Inference-Interaction-Id"), contains(interactionId));
            assertThat(request.getHeaders().get("X-Elastic-Trace-Id"), contains(traceId));
            assertThat(request.getHeaders().get("X-Elastic-User-Id"), contains(userId));
            assertThat(request.getHeaders().get("X-Elastic-Space-Id"), contains(spaceId));
        }
    }

    public void testInfer_PropagatesProductUseCaseHeader() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        var elasticInferenceServiceURL = getUrl(webServer);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            String responseJson = """
                {
                    "data": [
                        {
                            "hello": 2.1259406,
                            "greet": 1.7073475
                        }
                    ]
                }
                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            // Set up the product use case in the thread context
            String productUseCase = "test-product-use-case";
            threadPool.getThreadContext().putHeader("X-elastic-product-use-case", productUseCase);

            var model = ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(elasticInferenceServiceURL, "my-model-id");
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.infer(model, List.of("input text"), false, new HashMap<>(), InputType.SEARCH, null, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            // Verify the response was processed correctly
            assertThat(
                result.asMap(),
                Matchers.is(
                    SparseEmbeddingResultsTests.buildExpectationSparseEmbeddings(
                        List.of(
                            new SparseEmbeddingResultsTests.EmbeddingExpectation(Map.of("hello", 2.1259406f, "greet", 1.7073475f), false)
                        )
                    )
                )
            );

            // Verify the header was sent in the request
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), Matchers.equalTo("application/json; charset=UTF-8"));

            // Check that the product use case header was set correctly
            var productUseCaseHeaders = request.getHeaders().get("X-elastic-product-use-case");
            assertThat(productUseCaseHeaders, contains("internal_search", productUseCase));

            // Verify request body
            var requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(Map.of("input", List.of("input text"), "model", "my-model-id", "usage_context", "search")));
        }
    }

    public void testUnifiedCompletionInfer_PropagatesProductUseCaseHeader() throws IOException {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            // Mock a successful streaming response
            String responseJson = """
                data: {"id":"1","object":"completion","created":1677858242,"model":"my-model-id",
                "choices":[{"finish_reason":null,"index":0,"delta":{"role":"assistant","content":"Hello"}}]}

                data: {"id":"2","object":"completion","created":1677858242,"model":"my-model-id",
                "choices":[{"finish_reason":"stop","index":0,"delta":{"content":" world!"}}]}

                data: [DONE]

                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            String productUseCase = "test-product-use-case";
            threadPool.getThreadContext().putHeader("X-elastic-product-use-case", productUseCase);

            // Create completion model
            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                INFERENCE_ENTITY_ID,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceCompletionServiceSettings("my-model-id"),
                ElasticInferenceServiceComponents.of(elasticInferenceServiceURL)
            );

            var request = UnifiedCompletionRequestBody.of(List.of(new Message(new ContentString("Hello"), "user", null, null)));

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(request), null, listener);

            // We don't need to check the actual response as we're only testing header propagation
            listener.actionGet(TEST_REQUEST_TIMEOUT);

            // Verify the request was sent
            assertThat(webServer.requests(), hasSize(1));
            var httpRequest = webServer.requests().getFirst();

            // Check that the product use case header was set correctly
            assertThat(httpRequest.getHeader("X-elastic-product-use-case"), is(productUseCase));
        }
    }

    public void testUnifiedCompletionInfer_SupportsMultimodalInputs() throws IOException {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            // Mock a successful streaming response
            String responseJson = """
                data: {"id":"1","object":"completion","created":1677858242,"model":"my-model-id",
                "choices":[{"finish_reason":null,"index":0,"delta":{"role":"assistant","content":"Hello"}}]}

                data: {"id":"2","object":"completion","created":1677858242,"model":"my-model-id",
                "choices":[{"finish_reason":"stop","index":0,"delta":{"content":" world!"}}]}

                data: [DONE]

                """;

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            // Create completion model
            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                INFERENCE_ENTITY_ID,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceCompletionServiceSettings("my-model-id"),
                ElasticInferenceServiceComponents.of(elasticInferenceServiceURL)
            );

            var request = UnifiedCompletionRequestBody.of(
                List.of(
                    new Message(
                        new ContentObjects(List.of(new ContentObjectImage(new ContentObjectImageUrl("image data", null)))),
                        "user",
                        null,
                        null
                    )
                )
            );

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(request), null, listener);

            // We don't need to check the actual response as we're only testing header propagation
            listener.actionGet(TEST_REQUEST_TIMEOUT);

            // Verify the request was sent
            assertThat(webServer.requests(), hasSize(1));
            var requestBody = webServer.requests().getFirst().getBody();

            // Check that the image content was included in the request
            String expectedJson = stripWhitespace("""
                {
                    "messages":[
                        {
                            "content":[
                                {"image_url":{"url":"image data"},"type":"image_url"}
                            ],
                            "role":"user"
                        }
                    ],
                    "model":"my-model-id",
                    "stream":true,
                    "stream_options":{"include_usage":true}
                }
                """);
            assertThat(requestBody, is(expectedJson));
        }
    }

    public void testUnifiedCompletionInfer_ForwardsTemplate() throws Exception {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(templateMockedStreamingResponse()));

            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                INFERENCE_ENTITY_ID,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceCompletionServiceSettings(MODEL_ID_VALUE),
                ElasticInferenceServiceComponents.of(elasticInferenceServiceURL)
            );

            var request = templateOnlyRequest(0.1f);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(request), null, listener);
            InferenceServiceResults inferenceServiceResults = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(webServer.requests(), hasSize(1));
            var requestBody = webServer.requests().getFirst().getBody();

            String expectedRequestJson = stripWhitespace("""
                {
                    "temperature": 0.1,
                    "model": "some model id",
                    "template": {
                        "id": ".attack-discovery",
                        "version": 2,
                        "variables": {
                            "time_range": "24h"
                        }
                    },
                    "stream": true,
                    "stream_options": {
                        "include_usage": true
                    }
                }
                """);
            assertThat(requestBody, is(expectedRequestJson));
            InferenceEventsAssertion.assertThat(inferenceServiceResults).hasFinishedStream().hasNoErrors();
        }
    }

    /**
     * The reasoning merge in {@code ElasticInferenceService#getUnifiedInputs} rebuilds the request body, so this checks the
     * template survives that rebuild.
     */
    public void testUnifiedCompletionInfer_KeepsTemplateWhenMergingStoredReasoning() throws Exception {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(templateMockedStreamingResponse()));

            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                elasticInferenceServiceURL,
                INFERENCE_ENTITY_ID,
                MODEL_ID_VALUE,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceChatCompletionTaskSettings(new Reasoning(Reasoning.ReasoningEffort.LOW, null, null, null))
            );

            var request = templateOnlyRequest(null);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(request), null, listener);
            listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(webServer.requests(), hasSize(1));
            var requestBody = webServer.requests().getFirst().getBody();

            String expectedRequestJson = stripWhitespace("""
                {
                    "model": "some model id",
                    "reasoning": {
                        "effort": "low"
                    },
                    "template": {
                        "id": ".attack-discovery",
                        "version": 2,
                        "variables": {
                            "time_range": "24h"
                        }
                    },
                    "stream": true,
                    "stream_options": {
                        "include_usage": true
                    }
                }
                """);
            assertThat(requestBody, is(expectedRequestJson));
        }
    }

    private static UnifiedCompletionRequestBody templateOnlyRequest(@Nullable Float temperature) {
        return new UnifiedCompletionRequestBody(
            null,
            null,
            null,
            null,
            temperature,
            null,
            null,
            null,
            null,
            null,
            null,
            new Template(".attack-discovery", 2, Map.of("time_range", "24h"))
        );
    }

    private static String templateMockedStreamingResponse() throws IOException {
        return Strings.format("""
            data: %s

            data: [DONE]

            """, XContentHelper.stripWhitespace("""
            {
                "id": "1",
                "object": "completion",
                "created": 1677858242,
                "model": "some model id",
                "choices": [{
                        "finish_reason": "stop",
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "content": "Hello"
                        }
                    }
                ]
            }
            """));
    }

    public void testUnifiedCompletionInfer_SupportsReasoning() throws Exception {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (
            var service = createService(senderFactory, elasticInferenceServiceURL);
            var ignored = threadPool.getThreadContext().stashContext()
        ) {
            // Mock a successful streaming response with reasoning
            String mockedResponseJson = Strings.format("""
                data: %s

                data: %s

                data: [DONE]

                """, XContentHelper.stripWhitespace("""
                {
                    "id": "1",
                    "object": "completion",
                    "created": 1677858242,
                    "model": "some model id",
                    "choices": [{
                            "finish_reason": null,
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "Hello",
                                "reasoning": "some_reasoning",
                                "reasoning_details": [{
                                        "type": "reasoning.encrypted",
                                        "format": "some_encrypted_reasoning_detail_format",
                                        "id": "some_id_0",
                                        "index": 0,
                                        "data": "some_encrypted_data"
                                    }, {
                                        "type": "reasoning.summary",
                                        "format": "some_summary_reasoning_detail_format",
                                        "id": "some_id_1",
                                        "index": 1,
                                        "summary": "some_summary"
                                    }, {
                                        "type": "reasoning.text",
                                        "format": "some_text_reasoning_detail_format",
                                        "id": "some_id_2",
                                        "index": 2,
                                        "text": "some_text",
                                        "signature": "some_signature"
                                    }
                                ]
                            }
                        }
                    ]
                }
                """), XContentHelper.stripWhitespace("""
                {
                    "id": "2",
                    "object": "completion",
                    "created": 1677858242,
                    "model": "some model id",
                    "choices": [{
                            "finish_reason": "stop",
                            "index": 0,
                            "delta": {
                                "content": " world!"
                            }
                        }
                    ],
                    "usage": {
                        "completion_tokens": 15,
                        "prompt_tokens": 5,
                        "total_tokens": 30,
                        "prompt_tokens_details": {
                            "cached_tokens": 0
                        },
                        "completion_tokens_details": {
                            "reasoning_tokens": 10
                        }
                    }
                }
                """));

            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(mockedResponseJson));

            // Create completion model
            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                INFERENCE_ENTITY_ID,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceCompletionServiceSettings(MODEL_ID_VALUE),
                ElasticInferenceServiceComponents.of(elasticInferenceServiceURL)
            );

            var request = new UnifiedCompletionRequestBody(
                List.of(
                    new Message(
                        new ContentString("Say `Hello world!`"),
                        "user",
                        null,
                        null,
                        "some_reasoning",
                        List.of(
                            new ReasoningDetail.EncryptedReasoningDetail(
                                "some_encrypted_reasoning_detail_format",
                                "some_id_0",
                                0L,
                                "some_encrypted_data"
                            ),
                            new ReasoningDetail.SummaryReasoningDetail(
                                "some_summary_reasoning_detail_format",
                                "some_id_1",
                                1L,
                                "some_summary"
                            ),
                            new ReasoningDetail.TextReasoningDetail(
                                "some_text_reasoning_detail_format",
                                "some_id_2",
                                2L,
                                "some_text",
                                "some_signature"
                            )
                        )
                    )
                ),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.MEDIUM, Reasoning.ReasoningSummary.DETAILED, false, false),
                null,
                null
            );

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(request), null, listener);

            // Receiving results for validation
            InferenceServiceResults inferenceServiceResults = listener.actionGet(TEST_REQUEST_TIMEOUT);

            // Verify the request was sent
            assertThat(webServer.requests(), hasSize(1));
            var requestBody = webServer.requests().getFirst().getBody();

            // Check that reasoning was included in request
            String expectedRequestJson = stripWhitespace("""
                {
                    "messages": [{
                            "content": "Say `Hello world!`",
                            "role": "user",
                            "reasoning": "some_reasoning",
                            "reasoning_details": [{
                                    "type": "reasoning.encrypted",
                                    "format": "some_encrypted_reasoning_detail_format",
                                    "id": "some_id_0",
                                    "index": 0,
                                    "data": "some_encrypted_data"
                                }, {
                                    "type": "reasoning.summary",
                                    "format": "some_summary_reasoning_detail_format",
                                    "id": "some_id_1",
                                    "index": 1,
                                    "summary": "some_summary"
                                }, {
                                    "type": "reasoning.text",
                                    "format": "some_text_reasoning_detail_format",
                                    "id": "some_id_2",
                                    "index": 2,
                                    "text": "some_text",
                                    "signature": "some_signature"
                                }
                            ]
                        }
                    ],
                    "model": "some model id",
                    "reasoning": {
                        "effort": "medium",
                        "summary": "detailed",
                        "exclude": false,
                        "enabled": false
                    },
                    "stream": true,
                    "stream_options": {
                        "include_usage": true
                    }
                }

                """);
            assertThat(requestBody, is(expectedRequestJson));
            // Check that reasoning details were mapped correctly
            InferenceEventsAssertion.assertThat(inferenceServiceResults)
                .hasFinishedStream()
                .hasNoErrors()
                .hasEvent(XContentHelper.stripWhitespace("""
                    {
                        "id": "1",
                        "choices": [{
                                "delta": {
                                    "content": "Hello",
                                    "role": "assistant",
                                    "reasoning": "some_reasoning",
                                    "reasoning_details": [{
                                            "type": "reasoning.encrypted",
                                            "format": "some_encrypted_reasoning_detail_format",
                                            "id": "some_id_0",
                                            "index": 0,
                                            "data": "some_encrypted_data"
                                        }, {
                                            "type": "reasoning.summary",
                                            "format": "some_summary_reasoning_detail_format",
                                            "id": "some_id_1",
                                            "index": 1,
                                            "summary": "some_summary"
                                        }, {
                                            "type": "reasoning.text",
                                            "format": "some_text_reasoning_detail_format",
                                            "id": "some_id_2",
                                            "index": 2,
                                            "text": "some_text",
                                            "signature": "some_signature"
                                        }
                                    ]
                                },
                                "index": 0
                            }
                        ],
                        "model": "some model id",
                        "object": "completion"
                    }
                    """))
                .hasEvent(XContentHelper.stripWhitespace("""
                    {
                        "id": "2",
                        "choices": [{
                                "delta": {
                                    "content": " world!"
                                },
                                "finish_reason": "stop",
                                "index": 0
                            }
                        ],
                        "model": "some model id",
                        "object": "completion",
                        "usage": {
                            "completion_tokens": 15,
                            "prompt_tokens": 5,
                            "total_tokens": 30,
                            "prompt_tokens_details": {
                                "cached_tokens": 0
                            },
                            "completion_tokens_details": {
                                "reasoning_tokens": 10
                            }
                        }
                    }
                    """));
        }
    }

    public void testChunkedInfer_PropagatesProductUseCaseHeader() throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer)); var ignored = threadPool.getThreadContext().stashContext()) {

            // Batching will call the service with 2 inputs
            String responseJson = """
                {
                    "data": [
                        [
                            0.123,
                            -0.456,
                            0.789
                        ],
                        [
                            0.987,
                            -0.654,
                            0.321
                        ]
                    ],
                    "meta": {
                        "usage": {
                            "total_tokens": 10
                        }
                    }
                }
                """;
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));
            var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createTextEmbeddingModel(getUrl(webServer), "my-dense-model-id");

            String productUseCase = "test-product-use-case";
            threadPool.getThreadContext().putHeader("X-elastic-product-use-case", productUseCase);

            TestPlainActionFuture<List<ChunkedInference>> listener = new TestPlainActionFuture<>();
            // 2 inputs
            service.chunkedInfer(
                model,
                List.of(new ChunkInferenceInput("hello world"), new ChunkInferenceInput("dense embedding")),
                new HashMap<>(),
                InputType.INGEST,
                null,
                listener
            );

            var results = listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(results, hasSize(2));

            // Verify the response was processed correctly
            ChunkedInference inferenceResult = results.getFirst();
            assertThat(inferenceResult, instanceOf(ChunkedInferenceEmbedding.class));

            // Verify the request was sent and contains expected headers
            assertThat(webServer.requests(), hasSize(1));
            var request = webServer.requests().getFirst();
            assertNull(request.getUri().getQuery());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), equalTo("application/json; charset=UTF-8"));

            // Check that the product use case header was set correctly
            var productUseCaseHeaders = request.getHeaders().get("X-elastic-product-use-case");
            assertThat(productUseCaseHeaders, contains("internal_ingest", productUseCase));

        }
    }

    public void testEmbeddingInfer_PropagatesProductUseCaseHeader() throws IOException {
        var modelId = "my-dense-model-id";
        var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createEmbeddingModel(getUrl(webServer), modelId);

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer)); var ignored = threadPool.getThreadContext().stashContext()) {
            String responseJson = """
                {
                    "data": [
                        [
                            0.123,
                            0.456
                        ]
                    ],
                    "meta": {
                        "usage": {
                            "total_tokens": 10
                        }
                    }
                }
                """;
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            String productUseCase = "test-product-use-case";
            threadPool.getThreadContext().putHeader("X-elastic-product-use-case", productUseCase);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.embeddingInfer(
                model,
                new EmbeddingRequest(List.of(new InferenceStringGroup("first_input")), InputType.INGEST, Map.of()),
                null,
                listener
            );

            listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(webServer.requests(), hasSize(1));

            // Check that the product use case header was set correctly
            var productUseCaseHeaders = webServer.requests().getFirst().getHeaders().get("X-elastic-product-use-case");
            assertThat(productUseCaseHeaders, contains("internal_ingest", productUseCase));
        }

    }

    public void testChunkedInfer_BatchesCalls_DefaultChunkingSettings_TextEmbedding() throws IOException {
        testChunkedInfer_BatchesCalls_DefaultChunkingSettings(TaskType.TEXT_EMBEDDING);
    }

    public void testChunkedInfer_BatchesCalls_DefaultChunkingSettings_Embedding() throws IOException {
        testChunkedInfer_BatchesCalls_DefaultChunkingSettings(TaskType.EMBEDDING);
    }

    private void testChunkedInfer_BatchesCalls_DefaultChunkingSettings(TaskType taskType) throws IOException {
        var modelId = "my-dense-model-id";
        var url = getUrl(webServer);
        var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createModel(taskType, url, modelId);

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, url)) {

            // Batching will call the service with 2 inputs
            float[] firstEmbedding = { 0.123f, -0.456f, 0.789f };
            float[] secondEmbedding = { 0.987f, -0.654f, 0.321f };
            String responseJson = Strings.format("""
                {
                    "data": [
                        %s,
                        %s
                    ],
                    "meta": {
                        "usage": {
                            "total_tokens": 10
                        }
                    }
                }
                """, Arrays.toString(firstEmbedding), Arrays.toString(secondEmbedding));
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            TestPlainActionFuture<List<ChunkedInference>> listener = new TestPlainActionFuture<>();
            // 2 inputs
            var firstInput = "hello world";
            var secondInput = "dense embedding";
            var inputType = "ingest";
            service.chunkedInfer(
                model,
                List.of(new ChunkInferenceInput(firstInput), new ChunkInferenceInput(secondInput)),
                new HashMap<>(),
                InputType.fromString(inputType),
                null,
                listener
            );

            var results = listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(results, hasSize(2));

            // First result
            {
                assertThat(results.getFirst(), instanceOf(ChunkedInferenceEmbedding.class));
                var denseResult = (ChunkedInferenceEmbedding) results.getFirst();
                assertThat(denseResult.chunks(), hasSize(1));
                assertThat(denseResult.chunks().getFirst().offset(), is(new ChunkedInference.TextOffset(0, firstInput.length())));
                if (taskType == TaskType.TEXT_EMBEDDING) {
                    assertThat(denseResult.chunks().getFirst().embedding(), instanceOf(DenseEmbeddingFloatResults.Embedding.class));
                } else if (taskType == TaskType.EMBEDDING) {
                    assertThat(denseResult.chunks().getFirst().embedding(), instanceOf(GenericDenseEmbeddingFloatResults.Embedding.class));
                }

                var embedding = (EmbeddingFloatResults.Embedding) denseResult.chunks().getFirst().embedding();
                assertThat(embedding.values(), is(firstEmbedding));
            }

            // Second result
            {
                assertThat(results.get(1), instanceOf(ChunkedInferenceEmbedding.class));
                var denseResult = (ChunkedInferenceEmbedding) results.get(1);
                assertThat(denseResult.chunks(), hasSize(1));
                assertThat(denseResult.chunks().getFirst().offset(), is(new ChunkedInference.TextOffset(0, secondInput.length())));
                if (taskType == TaskType.TEXT_EMBEDDING) {
                    assertThat(denseResult.chunks().getFirst().embedding(), instanceOf(DenseEmbeddingFloatResults.Embedding.class));
                } else if (taskType == TaskType.EMBEDDING) {
                    assertThat(denseResult.chunks().getFirst().embedding(), instanceOf(GenericDenseEmbeddingFloatResults.Embedding.class));
                }

                var embedding = (EmbeddingFloatResults.Embedding) denseResult.chunks().getFirst().embedding();
                assertThat(embedding.values(), is(secondEmbedding));
            }

            assertThat(webServer.requests(), hasSize(1));
            var request = webServer.requests().getFirst();
            if (taskType == TaskType.TEXT_EMBEDDING) {
                assertThat(request.getUri().getPath(), endsWith("/embed/text/dense"));
            } else {
                assertThat(request.getUri().getPath(), endsWith("/embed/dense"));
            }
            assertThat(request.getUri().getQuery(), nullValue());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), equalTo("application/json; charset=UTF-8"));

            List<Object> expectedInputs;
            if (taskType == TaskType.TEXT_EMBEDDING) {
                expectedInputs = List.of(firstInput, secondInput);
            } else {
                expectedInputs = List.of(
                    InferenceStringGroupTests.toRequestMap(new InferenceStringGroup(firstInput)),
                    InferenceStringGroupTests.toRequestMap(new InferenceStringGroup(secondInput))
                );
            }

            var requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(Map.of("input", expectedInputs, "model", modelId, "usage_context", inputType)));
        }
    }

    public void testChunkedInfer_noInputs() throws IOException {
        var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createTextEmbeddingModel(getUrl(webServer), "my-dense-model-id");

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            TestPlainActionFuture<List<ChunkedInference>> listener = new TestPlainActionFuture<>();
            service.chunkedInfer(model, List.of(), new HashMap<>(), InputType.INGEST, null, listener);

            var results = listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(results, empty());
            assertThat(webServer.requests(), empty());
        }
    }

    public void testEmbeddingInfer() throws IOException {
        var modelId = "my-dense-model-id";
        var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createEmbeddingModel(getUrl(webServer), modelId);

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            float[] firstEmbedding = { 0.123f, -0.456f, 0.789f };
            float[] secondEmbedding = { 0.987f, -0.654f, 0.321f };
            String responseJson = Strings.format("""
                {
                    "data": [
                        %s,
                        %s
                    ],
                    "meta": {
                        "usage": {
                            "total_tokens": 10
                        }
                    }
                }
                """, Arrays.toString(firstEmbedding), Arrays.toString(secondEmbedding));
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            // Inputs containing non-text, and multiple items per content object
            var inputs = List.of(
                new InferenceStringGroup("first_text_input"),
                new InferenceStringGroup(
                    List.of(new InferenceString(IMAGE, BASE64, TEST_DATA_URI), InferenceString.ofText("second_text_input"))
                )
            );

            var inputType = randomFrom(InputType.INGEST, InputType.SEARCH);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.embeddingInfer(model, new EmbeddingRequest(inputs, inputType, Map.of()), null, listener);

            var results = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(
                results.asMap(),
                is(GenericDenseEmbeddingFloatResultsTests.buildExpectationFloat(List.of(firstEmbedding, secondEmbedding)))
            );

            assertThat(webServer.requests(), hasSize(1));
            var request = webServer.requests().getFirst();
            assertThat(request.getUri().getPath(), endsWith("/embed/dense"));
            assertThat(request.getUri().getQuery(), nullValue());
            assertThat(request.getHeader(HttpHeaders.CONTENT_TYPE), equalTo("application/json; charset=UTF-8"));

            var expectedInputs = inputs.stream().map(InferenceStringGroupTests::toRequestMap).toList();
            var requestMap = entityAsMap(request.getBody());
            assertThat(requestMap, is(Map.of("input", expectedInputs, "model", modelId, "usage_context", inputType.toString())));
        }
    }

    public void testEmbeddingInfer_WithNonEmbeddingModel_Throws() throws IOException {
        var modelId = "my-dense-model-id";
        var model = ElasticInferenceServiceDenseEmbeddingsModelTests.createTextEmbeddingModel(getUrl(webServer), modelId);

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            var inputs = List.of(new InferenceStringGroup("first_input"));

            var inputType = randomFrom(InputType.INGEST, InputType.SEARCH);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.embeddingInfer(model, new EmbeddingRequest(inputs, inputType, Map.of()), null, listener);

            var exception = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(
                exception.getMessage(),
                is(
                    "Inference entity [id] does not support task type [text_embedding] for inference,"
                        + " the task type must be one of [embedding]."
                )
            );
        }

    }

    public void testBatching_GivenSparseAndMultipleChunksFittingInSingleBatch() throws IOException {
        var model = ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(
            getUrl(webServer),
            "my-sparse-model-id",
            null,
            10,
            new WordBoundaryChunkingSettings(1, 0)
        );

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            EmbeddingRequestChunker<?> embeddingRequestChunker = service.createEmbeddingRequestChunker(
                model,
                List.of(new ChunkInferenceInput("hello world plus"))
            );
            List<EmbeddingRequestChunker.BatchRequestAndListener> batches = embeddingRequestChunker.batchRequestsWithListeners(null);
            assertThat(batches, hasSize(1));
            assertThatBatchContains(batches.getFirst(), List.of(List.of("hello"), List.of(" world"), List.of(" plus")));
        }
    }

    public void testBatching_GivenSparseAndBatchSizeOfOne() throws IOException {
        var model = ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(
            getUrl(webServer),
            "my-sparse-model-id",
            null,
            1,
            new WordBoundaryChunkingSettings(1, 0)
        );

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            EmbeddingRequestChunker<?> embeddingRequestChunker = service.createEmbeddingRequestChunker(
                model,
                List.of(new ChunkInferenceInput("hello world"))
            );
            List<EmbeddingRequestChunker.BatchRequestAndListener> batches = embeddingRequestChunker.batchRequestsWithListeners(null);
            assertThat(batches, hasSize(2));
            assertThatBatchContains(batches.getFirst(), List.of(List.of("hello")));
            assertThatBatchContains(batches.get(1), List.of(List.of(" world")));
        }
    }

    public void testBatching_GivenSparseAndBatchSizeOfTwo() throws IOException {
        var model = ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(
            getUrl(webServer),
            "my-sparse-model-id",
            null,
            2,
            new WordBoundaryChunkingSettings(1, 0)
        );

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);

        try (var service = createService(senderFactory, getUrl(webServer))) {
            EmbeddingRequestChunker<?> embeddingRequestChunker = service.createEmbeddingRequestChunker(
                model,
                List.of(new ChunkInferenceInput("hello world plus"))
            );
            List<EmbeddingRequestChunker.BatchRequestAndListener> batches = embeddingRequestChunker.batchRequestsWithListeners(null);
            assertThat(batches, hasSize(2));
            assertThatBatchContains(batches.getFirst(), List.of(List.of("hello"), List.of(" world")));
            assertThatBatchContains(batches.get(1), List.of(List.of(" plus")));
        }
    }

    private static void assertThatBatchContains(EmbeddingRequestChunker.BatchRequestAndListener batch, List<List<String>> expectedChunks) {
        List<InferenceStringGroup> inferenceStringGroups = batch.batch().inputs().get();
        assertThat(inferenceStringGroups, hasSize(expectedChunks.size()));
        for (int i = 0; i < expectedChunks.size(); i++) {
            assertThat(
                inferenceStringGroups.get(i).inferenceStrings().stream().map(InferenceString::value).toList(),
                equalTo(expectedChunks.get(i))
            );
        }
    }

    public void testHideFromConfigurationApi_ThrowsUnsupported() throws Exception {
        try (var service = createServiceWithMockSender()) {
            expectThrows(UnsupportedOperationException.class, service::hideFromConfigurationApi);
        }
    }

    public void testCreateConfiguration() throws Exception {
        String content = XContentHelper.stripWhitespace("""
            {
                   "service": "elastic",
                   "name": "Elastic",
                   "task_types": ["sparse_embedding", "chat_completion", "text_embedding", "embedding"],
                   "features": {
                       "non_streaming_chat": {
                           "supported": true
                       }
                   },
                   "configurations": {
                       "model_id": {
                           "description": "The name of the model to use for the inference task.",
                           "label": "Model ID",
                           "required": true,
                           "sensitive": false,
                           "updatable": false,
                           "type": "str",
                           "supported_task_types": [
                               "text_embedding", "sparse_embedding" , "rerank", "chat_completion", "embedding",
                               "document_extraction", "decision"
                           ]
                       },
                       "max_input_tokens": {
                           "description": "Allows you to specify the maximum number of tokens per input.",
                           "label": "Maximum Input Tokens",
                           "required": false,
                           "sensitive": false,
                           "updatable": false,
                           "type": "int",
                           "supported_task_types": ["text_embedding", "sparse_embedding", "embedding"]
                       },
                       "max_batch_size": {
                           "description": "Allows you to specify the maximum number of chunks per batch.",
                           "label": "Maximum Batch Size",
                           "required": false,
                           "sensitive": false,
                           "updatable": true,
                           "type": "int",
                           "supported_task_types": ["sparse_embedding"]
                       }
                   }
               }
            """);
        InferenceServiceConfiguration configuration = InferenceServiceConfigurationTests.fromXContentBytes(
            new BytesArray(content),
            XContentType.JSON
        );
        boolean humanReadable = true;
        BytesReference originalBytes = toShuffledXContent(configuration, XContentType.JSON, ToXContent.EMPTY_PARAMS, humanReadable);
        InferenceServiceConfiguration serviceConfiguration = ElasticInferenceService.createConfiguration(
            EnumSet.of(TaskType.SPARSE_EMBEDDING, TaskType.CHAT_COMPLETION, TaskType.TEXT_EMBEDDING, TaskType.EMBEDDING)
        );
        assertToXContentEquivalent(originalBytes, toXContent(serviceConfiguration, XContentType.JSON, humanReadable), XContentType.JSON);
    }

    public void testGetConfiguration_WithoutSupportedTaskTypes() throws Exception {
        String content = XContentHelper.stripWhitespace("""
            {
                   "service": "elastic",
                   "name": "Elastic",
                   "task_types": [],
                   "features": {
                       "non_streaming_chat": {
                           "supported": true
                       }
                   },
                   "configurations": {
                       "model_id": {
                           "description": "The name of the model to use for the inference task.",
                           "label": "Model ID",
                           "required": true,
                           "sensitive": false,
                           "updatable": false,
                           "type": "str",
                           "supported_task_types": [
                               "text_embedding", "sparse_embedding" , "rerank", "chat_completion", "embedding",
                               "document_extraction", "decision"
                           ]
                       },
                       "max_input_tokens": {
                           "description": "Allows you to specify the maximum number of tokens per input.",
                           "label": "Maximum Input Tokens",
                           "required": false,
                           "sensitive": false,
                           "updatable": false,
                           "type": "int",
                           "supported_task_types": ["text_embedding", "sparse_embedding", "embedding"]
                       },
                       "max_batch_size": {
                           "description": "Allows you to specify the maximum number of chunks per batch.",
                           "label": "Maximum Batch Size",
                           "required": false,
                           "sensitive": false,
                           "updatable": true,
                           "type": "int",
                           "supported_task_types": ["sparse_embedding"]
                       }
                   }
               }
            """);
        InferenceServiceConfiguration configuration = InferenceServiceConfigurationTests.fromXContentBytes(
            new BytesArray(content),
            XContentType.JSON
        );
        var humanReadable = true;
        BytesReference originalBytes = toShuffledXContent(configuration, XContentType.JSON, ToXContent.EMPTY_PARAMS, humanReadable);
        InferenceServiceConfiguration serviceConfiguration = ElasticInferenceService.createConfiguration(EnumSet.noneOf(TaskType.class));
        assertToXContentEquivalent(originalBytes, toXContent(serviceConfiguration, XContentType.JSON, humanReadable), XContentType.JSON);
    }

    public void testGetConfiguration_ThrowsUnsupported() throws Exception {
        try (var service = createServiceWithMockSender()) {
            expectThrows(UnsupportedOperationException.class, service::getConfiguration);
        }
    }

    public void testDefaultConfigs_ReturnsEmptyLists() throws Exception {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        try (var service = createService(senderFactory)) {
            assertTrue(service.defaultConfigIds().isEmpty());

            TestPlainActionFuture<List<Model>> listener = new TestPlainActionFuture<>();
            service.defaultConfigs(listener);
            assertTrue(listener.actionGet(TEST_REQUEST_TIMEOUT).isEmpty());
        }
    }

    public void testSupportedTaskTypes_ThrowsUnsupported() throws Exception {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        try (var service = createService(senderFactory)) {
            expectThrows(UnsupportedOperationException.class, service::supportedTaskTypes);
        }
    }

    public void testUnifiedCompletionError() {
        var e = assertThrows(UnifiedChatCompletionException.class, () -> testUnifiedStream(404, """
            {
                "error": "The model `rainbow-sprinkles` does not exist or you do not have access to it."
            }"""));
        assertThat(
            e.getMessage(),
            equalTo(
                "Received an unsuccessful status code for request from inference entity id [id] status "
                    + "[404]. Error message: [The model `rainbow-sprinkles` does not exist or you do not have access to it.]"
            )
        );
    }

    public void testUnifiedCompletionErrorMidStream() throws Exception {
        testUnifiedStreamError(200, """
            data: { "error": "some error" }

            """, """
            {\
            "error":{\
            "code":"stream_error",\
            "message":"Received an error response for request from inference entity id [id]. Error message: [some error]",\
            "type":"error"\
            }}""");
    }

    public void testUnifiedCompletionMalformedError() throws Exception {
        testUnifiedStreamError(200, """
            data: { i am not json }

            """, """
            {\
            "error":{\
            "code":"bad_request",\
            "message":"[1:3] Unexpected character ('i' (code 105)): was expecting double-quote to start field name\\n\
             at [Source: (String)\\"{ i am not json }\\"; line: 1, column: 3]",\
            "type":"x_content_parse_exception"\
            }}""");
    }

    private void testUnifiedStreamError(int responseCode, String responseJson, String expectedJson) throws Exception {
        testUnifiedStream(responseCode, responseJson).hasNoEvents().hasErrorMatching(e -> {
            e = unwrapCause(e);
            assertThat(e, isA(UnifiedChatCompletionException.class));
            try (var builder = XContentFactory.jsonBuilder()) {
                ((UnifiedChatCompletionException) e).toXContentChunked(EMPTY_PARAMS).forEachRemaining(xContent -> {
                    try {
                        xContent.toXContent(builder, EMPTY_PARAMS);
                    } catch (IOException ex) {
                        throw new RuntimeException(ex);
                    }
                });
                var json = XContentHelper.convertToJson(BytesReference.bytes(builder), false, builder.contentType());

                assertThat(json, is(expectedJson));
            }
        });
    }

    private InferenceEventsAssertion testUnifiedStream(int responseCode, String responseJson) throws Exception {
        var elasticInferenceServiceURL = getUrl(webServer);
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        try (var service = createService(senderFactory, elasticInferenceServiceURL)) {
            webServer.enqueue(new MockResponse().setResponseCode(responseCode).setBody(responseJson));
            var model = ElasticInferenceServiceCompletionModelTests.createModel(
                INFERENCE_ENTITY_ID,
                TaskType.CHAT_COMPLETION,
                new ElasticInferenceServiceCompletionServiceSettings(MODEL_ID_VALUE),
                ElasticInferenceServiceComponents.of(elasticInferenceServiceURL)
            );
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            service.unifiedCompletionInfer(
                model,
                UnifiedCompletionRequest.streaming(
                    UnifiedCompletionRequestBody.of(List.of(new Message(new ContentString("hello"), "user", null, null)))
                ),
                null,
                listener
            );

            return InferenceEventsAssertion.assertThat(listener.actionGet(TEST_REQUEST_TIMEOUT)).hasFinishedStream();
        }
    }

    private ElasticInferenceService createServiceWithMockSender() {
        var sender = createMockSender();

        var factory = mock(HttpRequestSender.Factory.class);
        when(factory.createSender()).thenReturn(sender);
        var service = ElasticInferenceService.create(
            factory,
            createWithEmptySettings(threadPool),
            new ElasticInferenceServiceSettings(Settings.EMPTY),
            createFactoryContext(),
            createNoopApplierFactory(),
            createInferencePreferencesCache()
        );
        service.init();
        return service;
    }

    private ElasticInferenceService createService(HttpRequestSender.Factory senderFactory) {
        return createService(senderFactory, URL_VALUE);
    }

    private ElasticInferenceService createService(HttpRequestSender.Factory senderFactory, String elasticInferenceServiceURL) {
        var service = ElasticInferenceService.create(
            senderFactory,
            createWithEmptySettings(threadPool),
            ElasticInferenceServiceSettingsTests.create(elasticInferenceServiceURL),
            createFactoryContext(),
            createNoopApplierFactory(),
            createInferencePreferencesCache()
        );
        service.init();
        return service;
    }

    private InferenceServiceExtension.InferenceServiceFactoryContext createFactoryContext() {
        var clusterService = mockClusterServiceEmpty();
        return new InferenceServiceExtension.InferenceServiceFactoryContext(
            mock(),
            threadPool,
            clusterService,
            Settings.EMPTY,
            mock(),
            FEATURE_SERVICE
        );
    }

    private static InferencePreferencesCache createInferencePreferencesCache() {
        var clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        var featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), eq(InferenceFeatures.INFERENCE_CLEAR_PREFERENCES_CACHE))).thenReturn(true);
        return new InferencePreferencesCache(
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            mock(Client.class),
            clusterService,
            featureService,
            listener -> listener.onResponse(null)
        );
    }

    public void testBuildModelFromConfigAndSecrets_TextEmbedding() throws IOException {
        var model = createTestModel(TaskType.TEXT_EMBEDDING);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_SparseEmbedding() throws IOException {
        var model = createTestModel(TaskType.SPARSE_EMBEDDING);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_Completion() throws IOException {
        var model = createTestModel(TaskType.COMPLETION);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_ChatCompletion() throws IOException {
        var model = createTestModel(TaskType.CHAT_COMPLETION);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_Rerank() throws IOException {
        var model = createTestModel(TaskType.RERANK);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_Decision() throws IOException {
        var model = createTestModel(TaskType.DECISION);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_DocumentExtraction() throws IOException {
        var model = createTestModel(TaskType.DOCUMENT_EXTRACTION);
        validateModelBuilding(model);
    }

    public void testBuildModelFromConfigAndSecrets_UnsupportedTaskType() throws IOException {
        // Need to use a mock here because ModelConfigurations does not accept TaskType.ANY as a valid argument
        var modelConfigurationsMock = mock(ModelConfigurations.class);
        when(modelConfigurationsMock.getInferenceEntityId()).thenReturn(INFERENCE_ENTITY_ID);
        when(modelConfigurationsMock.getTaskType()).thenReturn(TaskType.ANY);
        when(modelConfigurationsMock.getService()).thenReturn(ElasticInferenceService.NAME);
        when(modelConfigurationsMock.getServiceSettings()).thenReturn(mock(ServiceSettings.class));

        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        try (var inferenceService = createService(senderFactory)) {
            var thrownException = expectThrows(
                ElasticsearchStatusException.class,
                () -> inferenceService.buildModelFromConfigAndSecrets(modelConfigurationsMock, mock(ModelSecrets.class))
            );
            assertThat(
                thrownException.getMessage(),
                is(Strings.format("The [%s] service does not support task type [%s]", ElasticInferenceService.NAME, TaskType.ANY))

            );
        }
    }

    private Model createTestModel(TaskType taskType) {
        return switch (taskType) {
            case TEXT_EMBEDDING -> ElasticInferenceServiceDenseEmbeddingsModelTests.createTextEmbeddingModel(URL_VALUE, MODEL_ID_VALUE);
            case EMBEDDING -> ElasticInferenceServiceDenseEmbeddingsModelTests.createEmbeddingModel(URL_VALUE, MODEL_ID_VALUE);
            case SPARSE_EMBEDDING -> ElasticInferenceServiceSparseEmbeddingsModelTests.createModel(URL_VALUE, MODEL_ID_VALUE);
            case COMPLETION -> ElasticInferenceServiceCompletionModelTests.createModel(URL_VALUE, MODEL_ID_VALUE, TaskType.COMPLETION);
            case CHAT_COMPLETION -> ElasticInferenceServiceCompletionModelTests.createModel(
                URL_VALUE,
                MODEL_ID_VALUE,
                TaskType.CHAT_COMPLETION
            );
            case RERANK -> ElasticInferenceServiceRerankModelTests.createModel(URL_VALUE, MODEL_ID_VALUE);
            case DECISION -> ElasticInferenceServiceDecisionModelTests.createModel(
                URL_VALUE,
                MODEL_ID_VALUE,
                new DecisionQuestions(Map.of("is_complaint", new DecisionQuestion.Predicate("Is the customer complaining?")))
            );
            case DOCUMENT_EXTRACTION -> ElasticInferenceServiceDocumentExtractionModelTests.createModel(URL_VALUE, MODEL_ID_VALUE);
            default -> throw new IllegalArgumentException("Unsupported task type: " + taskType);
        };
    }

    private void validateModelBuilding(Model model) throws IOException {
        var senderFactory = HttpRequestSenderTests.createSenderFactory(threadPool, clientManager);
        try (var inferenceService = createService(senderFactory)) {
            var resultModel = inferenceService.buildModelFromConfigAndSecrets(model.getConfigurations(), model.getSecrets());
            assertThat(resultModel, is(model));
        }
    }

    @Override
    public InferenceService createInferenceService() {
        return createService(HttpRequestSenderTests.createSenderFactory(threadPool, clientManager));
    }

    @Override
    public Model createEmbeddingModel(SimilarityMeasure similarity) {
        var settings = new ElasticInferenceServiceDenseEmbeddingsServiceSettings(randomAlphaOfLength(8), similarity, null, null);
        return ElasticInferenceServiceDenseEmbeddingsModelTests.createTextEmbeddingModel(randomAlphaOfLength(8), settings, null);
    }

    @Override
    public EnumSet<TaskType> expectedStreamingTasks() {
        return EnumSet.of(TaskType.COMPLETION, TaskType.CHAT_COMPLETION);
    }

    @Override
    protected void assertRerankerWindowSize(RerankingInferenceService rerankingInferenceService) {
        assertThat(rerankingInferenceService.rerankerWindowSize("any model"), is(7000));
    }
}
