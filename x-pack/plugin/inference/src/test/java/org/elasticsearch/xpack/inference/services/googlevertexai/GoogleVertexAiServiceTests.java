/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.googlevertexai;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpHeaders;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.TestPlainActionFuture;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.ChunkedInference;
import org.elasticsearch.inference.ChunkingSettings;
import org.elasticsearch.inference.DataType;
import org.elasticsearch.inference.InferenceService;
import org.elasticsearch.inference.InferenceServiceConfiguration;
import org.elasticsearch.inference.InferenceServiceConfigurationTests;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.InferenceString;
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
import org.elasticsearch.inference.completion.ContentString;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.inference.completion.Reasoning;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.results.RankedDocsResults;
import org.elasticsearch.xpack.inference.external.http.sender.HttpRequestSenderTests;
import org.elasticsearch.xpack.inference.services.InferenceEventsAssertion;
import org.elasticsearch.xpack.inference.services.InferenceServiceTestCase;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.googlevertexai.completion.GoogleVertexAiChatCompletionModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.completion.GoogleVertexAiChatCompletionModelTests;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsModelTests;
import org.elasticsearch.xpack.inference.services.googlevertexai.embeddings.GoogleVertexAiEmbeddingsTaskSettings;
import org.elasticsearch.xpack.inference.services.googlevertexai.rerank.GoogleVertexAiRerankModel;
import org.elasticsearch.xpack.inference.services.googlevertexai.rerank.GoogleVertexAiRerankModelTests;
import org.elasticsearch.xpack.inference.services.googlevertexai.rerank.GoogleVertexAiRerankTaskSettings;
import org.hamcrest.CoreMatchers;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.elasticsearch.common.xcontent.XContentHelper.toXContent;
import static org.elasticsearch.inference.InferenceStringTests.createRandomUsingDataTypes;
import static org.elasticsearch.inference.TaskType.CHAT_COMPLETION;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.elasticsearch.xpack.core.inference.chunking.ChunkingSettingsTests.createRandomChunkingSettingsMap;
import static org.elasticsearch.xpack.inference.Utils.getPersistedConfigMap;
import static org.elasticsearch.xpack.inference.Utils.mockClusterServiceEmpty;
import static org.elasticsearch.xpack.inference.Utils.randomSimilarityMeasure;
import static org.elasticsearch.xpack.inference.external.http.Utils.entityAsMap;
import static org.elasticsearch.xpack.inference.external.http.Utils.getUrl;
import static org.elasticsearch.xpack.inference.services.ServiceComponentsTests.createWithEmptySettings;
import static org.elasticsearch.xpack.inference.services.cohere.embeddings.CohereEmbeddingsTaskSettingsTests.getTaskSettingsMapEmpty;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleModelGardenProvider.GOOGLE;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;

public class GoogleVertexAiServiceTests extends InferenceServiceTestCase {

    private static final String INFERENCE_ENTITY_ID_VALUE = "id";
    private static final String API_KEY_VALUE = "api-key";
    private static final TimeValue TIMEOUT = new TimeValue(30, TimeUnit.SECONDS);
    private static final String THOUGHT_SIGNATURE = "El4KXAERTTIPHPmb/yri/Qyy9cz7xqWoMPh394Dk3bIAt2jgXMJoP2cOWRyqxOs";
    private static final String AUTH_HEADER_VALUE = "Bearer test-auth";

    public void testParseRequestConfig_CreateGoogleVertexAiChatCompletionModel() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var provider = GoogleModelGardenProvider.ANTHROPIC.name();
        var url = "https://non-streaming.url";
        var streamingUrl = "https://streaming.url";
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            ActionListener<Model> modelListener = ActionListener.wrap(model -> {
                assertThat(model, instanceOf(GoogleVertexAiChatCompletionModel.class));

                var vertexAIModel = (GoogleVertexAiChatCompletionModel) model;

                assertThat(vertexAIModel.getServiceSettings().modelId(), is(modelId));
                assertThat(vertexAIModel.getServiceSettings().location(), is(location));
                assertThat(vertexAIModel.getServiceSettings().projectId(), is(projectId));

                assertThat(vertexAIModel.getServiceSettings().provider(), is(GoogleModelGardenProvider.ANTHROPIC));
                assertThat(vertexAIModel.getServiceSettings().uri(), is(new URI(url)));
                assertThat(vertexAIModel.getServiceSettings().streamingUri(), is(new URI(streamingUrl)));

                assertThat(vertexAIModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
                assertThat(vertexAIModel.getConfigurations().getTaskType(), equalTo(CHAT_COMPLETION));
                assertThat(vertexAIModel.getServiceSettings().rateLimitSettings().requestsPerTimeUnit(), equalTo(1000L));
                assertThat(vertexAIModel.getServiceSettings().rateLimitSettings().timeUnit(), equalTo(MINUTES));

            }, e -> fail("Model parsing should succeeded, but failed: " + e.getMessage()));

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.CHAT_COMPLETION,
                getRequestConfigMap(
                    new HashMap<>(
                        Map.of(
                            ServiceFields.MODEL_ID,
                            modelId,
                            GoogleVertexAiServiceFields.LOCATION,
                            location,
                            GoogleVertexAiServiceFields.PROJECT_ID,
                            projectId,
                            GoogleVertexAiServiceFields.PROVIDER_SETTING_NAME,
                            provider,
                            ServiceFields.URL,
                            url,
                            GoogleVertexAiServiceFields.STREAMING_URL_SETTING_NAME,
                            streamingUrl
                        )
                    ),
                    getTaskSettingsMapEmpty(),
                    getSecretSettingsMap(serviceAccountJson)
                ),
                modelListener
            );
        }
    }

    public void testParseRequestConfig_CreatesGoogleVertexAiEmbeddingsModel() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            ActionListener<Model> modelListener = ActionListener.wrap(model -> {
                assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

                var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;

                assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
                assertThat(embeddingsModel.getServiceSettings().location(), is(location));
                assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
                assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
            }, e -> fail("Model parsing should succeeded, but failed: " + e.getMessage()));

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.TEXT_EMBEDDING,
                getRequestConfigMap(
                    new HashMap<>(
                        Map.of(
                            ServiceFields.MODEL_ID,
                            modelId,
                            GoogleVertexAiServiceFields.LOCATION,
                            location,
                            GoogleVertexAiServiceFields.PROJECT_ID,
                            projectId
                        )
                    ),
                    getTaskSettingsMap(true, InputType.INGEST),
                    getSecretSettingsMap(serviceAccountJson)
                ),
                modelListener
            );
        }
    }

    public void testParseRequestConfig_CreatesAGoogleVertexAiEmbeddingsModelWhenChunkingSettingsProvided() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            ActionListener<Model> modelListener = ActionListener.wrap(model -> {
                assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

                var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;

                assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
                assertThat(embeddingsModel.getServiceSettings().location(), is(location));
                assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
                assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
                assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
            }, e -> fail("Model parsing should succeeded, but failed: " + e.getMessage()));

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.TEXT_EMBEDDING,
                getRequestConfigMap(
                    new HashMap<>(
                        Map.of(
                            ServiceFields.MODEL_ID,
                            modelId,
                            GoogleVertexAiServiceFields.LOCATION,
                            location,
                            GoogleVertexAiServiceFields.PROJECT_ID,
                            projectId
                        )
                    ),
                    getTaskSettingsMap(true, InputType.INGEST),
                    createRandomChunkingSettingsMap(),
                    getSecretSettingsMap(serviceAccountJson)
                ),
                modelListener
            );
        }
    }

    public void testParseRequestConfig_CreatesAGoogleVertexAiEmbeddingsModelWhenChunkingSettingsNotProvided() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            ActionListener<Model> modelListener = ActionListener.wrap(model -> {
                assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

                var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;

                assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
                assertThat(embeddingsModel.getServiceSettings().location(), is(location));
                assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
                assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
                assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
            }, e -> fail("Model parsing should succeeded, but failed: " + e.getMessage()));

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.TEXT_EMBEDDING,
                getRequestConfigMap(
                    new HashMap<>(
                        Map.of(
                            ServiceFields.MODEL_ID,
                            modelId,
                            GoogleVertexAiServiceFields.LOCATION,
                            location,
                            GoogleVertexAiServiceFields.PROJECT_ID,
                            projectId
                        )
                    ),
                    getTaskSettingsMap(false, InputType.SEARCH),
                    getSecretSettingsMap(serviceAccountJson)
                ),
                modelListener
            );
        }
    }

    public void testParseRequestConfig_CreatesGoogleVertexAiRerankModel() throws IOException {
        var projectId = "project";
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            ActionListener<Model> modelListener = ActionListener.wrap(model -> {
                assertThat(model, instanceOf(GoogleVertexAiRerankModel.class));

                var rerankModel = (GoogleVertexAiRerankModel) model;

                assertThat(rerankModel.getServiceSettings().projectId(), is(projectId));
                assertThat(rerankModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
            }, e -> fail("Model parsing should succeeded, but failed: " + e.getMessage()));

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.RERANK,
                getRequestConfigMap(
                    new HashMap<>(Map.of(GoogleVertexAiServiceFields.PROJECT_ID, projectId)),
                    new HashMap<>(),
                    getSecretSettingsMap(serviceAccountJson)
                ),
                modelListener
            );
        }
    }

    public void testParseRequestConfig_ThrowsUnsupportedModelType() throws IOException {
        try (var service = createInferenceService()) {
            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "The [googlevertexai] service does not support task type [sparse_embedding]"
            );

            service.parseRequestConfig(
                INFERENCE_ENTITY_ID_VALUE,
                TaskType.SPARSE_EMBEDDING,
                getRequestConfigMap(
                    new HashMap<>(
                        Map.of(
                            ServiceFields.MODEL_ID,
                            "model",
                            GoogleVertexAiServiceFields.LOCATION,
                            "location",
                            GoogleVertexAiServiceFields.PROJECT_ID,
                            "project"
                        )
                    ),
                    new HashMap<>(),
                    getSecretSettingsMap("{}")
                ),
                failureListener
            );
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInConfig() throws IOException {
        try (var service = createInferenceService()) {
            var config = getRequestConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        "model",
                        GoogleVertexAiServiceFields.LOCATION,
                        "location",
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        "project"
                    )
                ),
                getTaskSettingsMap(true, InputType.SEARCH),
                getSecretSettingsMap("{}")
            );
            config.put("extra_key", "value");

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [googlevertexai] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID_VALUE, TaskType.TEXT_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInServiceSettingsMap() throws IOException {
        try (var service = createInferenceService()) {
            Map<String, Object> serviceSettings = new HashMap<>(
                Map.of(
                    ServiceFields.MODEL_ID,
                    "model",
                    GoogleVertexAiServiceFields.LOCATION,
                    "location",
                    GoogleVertexAiServiceFields.PROJECT_ID,
                    "project"
                )
            );
            serviceSettings.put("extra_key", "value");

            var config = getRequestConfigMap(serviceSettings, getTaskSettingsMap(true, InputType.CLUSTERING), getSecretSettingsMap("{}"));

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [googlevertexai] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID_VALUE, TaskType.TEXT_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInTaskSettingsMap() throws IOException {
        try (var service = createInferenceService()) {
            Map<String, Object> taskSettingsMap = new HashMap<>();
            taskSettingsMap.put("extra_key", "value");

            var config = getRequestConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        "model",
                        GoogleVertexAiServiceFields.LOCATION,
                        "location",
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        "project"
                    )
                ),
                taskSettingsMap,
                getSecretSettingsMap("{}")
            );

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [googlevertexai] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID_VALUE, TaskType.TEXT_EMBEDDING, config, failureListener);
        }
    }

    public void testParseRequestConfig_ThrowsWhenAnExtraKeyExistsInSecretSettingsMap() throws IOException {
        try (var service = createInferenceService()) {
            Map<String, Object> secretSettings = getSecretSettingsMap("{}");
            secretSettings.put("extra_key", "value");

            var config = getRequestConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        "model",
                        GoogleVertexAiServiceFields.LOCATION,
                        "location",
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        "project"
                    )
                ),
                getTaskSettingsMap(true, null),
                secretSettings
            );

            var failureListener = getModelListenerForException(
                ElasticsearchStatusException.class,
                "Configuration contains settings [{extra_key=value}] unknown to the [googlevertexai] service"
            );
            service.parseRequestConfig(INFERENCE_ENTITY_ID_VALUE, TaskType.TEXT_EMBEDDING, config, failureListener);
        }
    }

    public void testParsePersistedConfig_WithSecrets_CreatesGoogleVertexAiEmbeddingsModel() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, InputType.SEARCH),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, InputType.SEARCH)));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_CreatesGoogleVertexAiChatCompletionModel() throws IOException, URISyntaxException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var provider = GoogleModelGardenProvider.ANTHROPIC.name();
        var url = "https://non-streaming.url";
        var streamingUrl = "https://streaming.url";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        GoogleVertexAiServiceFields.PROVIDER_SETTING_NAME,
                        provider,
                        ServiceFields.URL,
                        url,
                        GoogleVertexAiServiceFields.STREAMING_URL_SETTING_NAME,
                        streamingUrl
                    )
                ),
                getTaskSettingsMap(autoTruncate, InputType.INGEST),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    CHAT_COMPLETION,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiChatCompletionModel.class));

            var chatCompletionModel = (GoogleVertexAiChatCompletionModel) model;
            assertThat(chatCompletionModel.getServiceSettings().modelId(), is(modelId));
            assertThat(chatCompletionModel.getServiceSettings().location(), is(location));
            assertThat(chatCompletionModel.getServiceSettings().projectId(), is(projectId));
            assertThat(chatCompletionModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
            assertThat(chatCompletionModel.getConfigurations().getTaskType(), equalTo(CHAT_COMPLETION));
            assertThat(chatCompletionModel.getServiceSettings().rateLimitSettings().requestsPerTimeUnit(), equalTo(1000L));
            assertThat(chatCompletionModel.getServiceSettings().rateLimitSettings().timeUnit(), equalTo(MINUTES));

            assertThat(chatCompletionModel.getServiceSettings().provider(), is(GoogleModelGardenProvider.ANTHROPIC));
            assertThat(chatCompletionModel.getServiceSettings().uri(), is(new URI(url)));
            assertThat(chatCompletionModel.getServiceSettings().streamingUri(), is(new URI(streamingUrl)));
        }
    }

    public void testParsePersistedConfig_WithSecrets_CreatesAGoogleVertexAiEmbeddingsModelWhenChunkingSettingsProvided()
        throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, null),
                createRandomChunkingSettingsMap(),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, null)));
            assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_CreatesAnEmbeddingsModelWhenChunkingSettingsNotProvided() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, null),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, null)));
            assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_CreatesGoogleVertexAiRerankModel() throws IOException {
        var projectId = "project";
        var topN = 1;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(Map.of(GoogleVertexAiServiceFields.PROJECT_ID, projectId)),
                getTaskSettingsMap(topN),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.RERANK,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiRerankModel.class));

            var rerankModel = (GoogleVertexAiRerankModel) model;
            assertThat(rerankModel.getServiceSettings().projectId(), is(projectId));
            assertThat(rerankModel.getTaskSettings(), is(new GoogleVertexAiRerankTaskSettings(topN)));
            assertThat(rerankModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_DoesNotThrowWhenAnExtraKeyExistsInConfig() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, InputType.INGEST),
                getSecretSettingsMap(serviceAccountJson)
            );
            persistedConfig.config().put("extra_key", "value");

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, InputType.INGEST)));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_DoesNotThrowWhenAnExtraKeyExistsInSecretsSettings() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var secretSettingsMap = getSecretSettingsMap(serviceAccountJson);
            secretSettingsMap.put("extra_key", "value");

            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        "model",
                        GoogleVertexAiServiceFields.LOCATION,
                        "location",
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        "project",
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, null),
                secretSettingsMap
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, null)));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_DoesNotThrowWhenAnExtraKeyExistsInServiceSettings() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var serviceSettingsMap = new HashMap<String, Object>(
                Map.of(
                    ServiceFields.MODEL_ID,
                    "model",
                    GoogleVertexAiServiceFields.LOCATION,
                    "location",
                    GoogleVertexAiServiceFields.PROJECT_ID,
                    "project",
                    ServiceFields.DIMENSIONS_SET_BY_USER,
                    true
                )
            );
            serviceSettingsMap.put("extra_key", "value");

            var persistedConfig = getPersistedConfigMap(
                serviceSettingsMap,
                getTaskSettingsMap(autoTruncate, InputType.CLUSTERING),
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, InputType.CLUSTERING)));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_WithSecrets_DoesNotThrowWhenAnExtraKeyExistsInTaskSettings() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;
        var serviceAccountJson = """
            {
                "some json"
            }
            """;

        try (var service = createInferenceService()) {
            var taskSettings = getTaskSettingsMap(autoTruncate, InputType.SEARCH);
            taskSettings.put("extra_key", "value");

            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        "model",
                        GoogleVertexAiServiceFields.LOCATION,
                        "location",
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        "project",
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                taskSettings,
                getSecretSettingsMap(serviceAccountJson)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    persistedConfig.secrets()
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, InputType.SEARCH)));
            assertThat(embeddingsModel.getSecretSettings().serviceAccountJson().toString(), is(serviceAccountJson));
        }
    }

    public void testParsePersistedConfig_CreatesAGoogleVertexAiEmbeddingsModelWhenChunkingSettingsProvided() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, null),
                createRandomChunkingSettingsMap()
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    null
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, null)));
            assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
        }
    }

    public void testParsePersistedConfig_CreatesAnEmbeddingsModelWhenChunkingSettingsNotProvided() throws IOException {
        var projectId = "project";
        var location = "location";
        var modelId = "model";
        var autoTruncate = true;

        try (var service = createInferenceService()) {
            var persistedConfig = getPersistedConfigMap(
                new HashMap<>(
                    Map.of(
                        ServiceFields.MODEL_ID,
                        modelId,
                        GoogleVertexAiServiceFields.LOCATION,
                        location,
                        GoogleVertexAiServiceFields.PROJECT_ID,
                        projectId,
                        ServiceFields.DIMENSIONS_SET_BY_USER,
                        true
                    )
                ),
                getTaskSettingsMap(autoTruncate, null)
            );

            var model = service.parsePersistedConfig(
                new UnparsedModel(
                    INFERENCE_ENTITY_ID_VALUE,
                    TaskType.TEXT_EMBEDDING,
                    GoogleVertexAiService.NAME,
                    persistedConfig.config(),
                    null
                )
            );

            assertThat(model, instanceOf(GoogleVertexAiEmbeddingsModel.class));

            var embeddingsModel = (GoogleVertexAiEmbeddingsModel) model;
            assertThat(embeddingsModel.getServiceSettings().modelId(), is(modelId));
            assertThat(embeddingsModel.getServiceSettings().location(), is(location));
            assertThat(embeddingsModel.getServiceSettings().projectId(), is(projectId));
            assertThat(embeddingsModel.getServiceSettings().dimensionsSetByUser(), is(Boolean.TRUE));
            assertThat(embeddingsModel.getTaskSettings(), is(new GoogleVertexAiEmbeddingsTaskSettings(autoTruncate, null)));
            assertThat(embeddingsModel.getConfigurations().getChunkingSettings(), instanceOf(ChunkingSettings.class));
        }
    }

    public void testRerankInfer() throws IOException {
        var responseJson = """
            {
                 "records": [
                     {
                         "id": "2",
                         "title": "title 2",
                         "content": "content 2",
                         "score": 0.97
                     },
                     {
                         "id": "1",
                         "title": "title 1",
                         "content": "content 1",
                         "score": 0.90
                     }
                ]
            }
            """;
        try (var service = createInferenceService()) {
            webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

            var modelId = randomAlphaOfLengthOrNull(8);
            var authHeaderValue = "auth header value";
            var model = GoogleVertexAiRerankModelTests.createModel(getUrl(webServer), modelId, null, authHeaderValue);

            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
            var inputOne = "abc";
            var inputTwo = "def";
            var query = "some query";
            var topN = randomNonNegativeIntOrNull();
            var returnDocuments = randomOptionalBoolean();
            var request = new RerankRequest(
                List.of(InferenceString.ofText(inputOne), InferenceString.ofText(inputTwo)),
                InferenceString.ofText(query),
                topN,
                returnDocuments,
                new HashMap<>()
            );
            service.rerankInfer(model, request, null, listener);

            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(result, CoreMatchers.instanceOf(RankedDocsResults.class));

            var rankedDocsResults = (RankedDocsResults) result;
            var rankedDocs = rankedDocsResults.getRankedDocs();
            assertThat(rankedDocs.size(), is(2));
            assertThat(rankedDocs.get(0).relevanceScore(), is(0.97f));
            assertThat(rankedDocs.get(0).index(), is(2));
            assertThat(rankedDocs.get(1).relevanceScore(), is(0.90f));
            assertThat(rankedDocs.get(1).index(), is(1));

            assertThat(webServer.requests(), hasSize(1));
            assertNull(webServer.requests().getFirst().getUri().getQuery());
            assertThat(
                webServer.requests().getFirst().getHeader(HttpHeaders.CONTENT_TYPE),
                equalTo(ContentType.APPLICATION_JSON.toString())
            );
            assertThat(webServer.requests().getFirst().getHeader(HttpHeaders.AUTHORIZATION), is(authHeaderValue));

            var requestMap = entityAsMap(webServer.requests().getFirst().getBody());
            Map<String, Object> expectedRequestMap = new HashMap<>(
                Map.of("query", query, "records", List.of(Map.of("id", "0", "content", inputOne), Map.of("id", "1", "content", inputTwo)))
            );
            if (modelId != null) {
                expectedRequestMap.put("model", modelId);
            }
            if (topN != null) {
                expectedRequestMap.put("topN", topN);
            }
            if (returnDocuments != null) {
                expectedRequestMap.put("ignoreRecordDetailsInResponse", returnDocuments == false);
            }
            assertThat(requestMap, is(expectedRequestMap));
        }
    }

    public void testRerankInfer_ThrowsError_WithNonTextQuery() throws IOException {
        var textInputs = randomList(1, 5, () -> createRandomUsingDataTypes(EnumSet.of(DataType.TEXT)));
        var nonTextQuery = createRandomUsingDataTypes(EnumSet.complementOf(EnumSet.of(DataType.TEXT)));
        testRerankInfer_ThrowsError_WithNonTextInputOrQuery(textInputs, nonTextQuery);
    }

    public void testRerankInfer_ThrowsError_WithNonTextInputs() throws IOException {
        var nonTextInputs = randomList(1, 5, () -> createRandomUsingDataTypes(EnumSet.complementOf(EnumSet.of(DataType.TEXT))));
        var textQuery = createRandomUsingDataTypes(EnumSet.of(DataType.TEXT));
        testRerankInfer_ThrowsError_WithNonTextInputOrQuery(nonTextInputs, textQuery);
    }

    public void testRerankInfer_ThrowsError_WithNonTextInputsAndQuery() throws IOException {
        var nonTextInputs = randomList(1, 5, () -> createRandomUsingDataTypes(EnumSet.complementOf(EnumSet.of(DataType.TEXT))));
        var nonTextQuery = createRandomUsingDataTypes(EnumSet.complementOf(EnumSet.of(DataType.TEXT)));
        testRerankInfer_ThrowsError_WithNonTextInputOrQuery(nonTextInputs, nonTextQuery);
    }

    private void testRerankInfer_ThrowsError_WithNonTextInputOrQuery(List<InferenceString> inputs, InferenceString query)
        throws IOException {

        var model = mock(GoogleVertexAiRerankModel.class);

        try (var service = createInferenceService()) {
            TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();

            service.rerankInfer(model, new RerankRequest(inputs, query, null, null, new HashMap<>()), null, listener);

            var thrownException = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(thrownException.status(), is(RestStatus.BAD_REQUEST));
            assertThat(
                thrownException.getMessage(),
                is("The googlevertexai service does not support rerank with non-text inputs or queries")
            );
        }
    }

    @SuppressWarnings("checkstyle:LineLength")
    public void testGetConfiguration() throws Exception {
        try (var service = createInferenceService()) {
            String content = XContentHelper.stripWhitespace(
                """
                    {
                           "service": "googlevertexai",
                           "name": "Google Vertex AI",
                           "task_types": ["text_embedding", "rerank", "completion", "chat_completion"],
                           "configurations": {
                               "service_account_json": {
                                   "description": "API Key for the provider you're connecting to.",
                                   "label": "Credentials JSON",
                                   "required": true,
                                   "sensitive": true,
                                   "updatable": true,
                                   "type": "str",
                                   "supported_task_types": ["text_embedding", "rerank", "completion", "chat_completion"]
                               },
                               "project_id": {
                                   "description": "The GCP Project ID which has Vertex AI API(s) enabled. For more information on the URL, refer to the {geminiVertexAIDocs}. Ignored for completion and chat completion if a URL and streaming URL are provided.",
                                   "label": "GCP Project",
                                   "required": true,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "str",
                                   "supported_task_types": ["text_embedding", "rerank", "completion", "chat_completion"]
                               },
                               "location": {
                                   "description": "Please provide the GCP region where the Vertex AI API(s) is enabled. Omit this field to target the Vertex AI global endpoint. For more information, refer to the {geminiVertexAIDocs}.",
                                   "label": "GCP Region",
                                   "required": false,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "str",
                                   "supported_task_types": ["text_embedding", "completion", "chat_completion"]
                               },
                               "rate_limit.requests_per_minute": {
                                   "description": "Minimize the number of rate limit errors.",
                                   "label": "Rate Limit",
                                   "required": false,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "int",
                                   "supported_task_types": ["text_embedding", "rerank", "completion", "chat_completion"]
                               },
                               "url": {
                                   "description": "The URL for non-streaming requests. Use it to target endpoints which can't be built from the GCP project, region and model ID, such as multi-region endpoints. For Google models, both URLs must be provided, and they take precedence over the GCP project, region and model ID.",
                                   "label": "URL",
                                   "required": false,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "str",
                                   "supported_task_types": ["completion", "chat_completion"]
                               },
                               "streaming_url": {
                                   "description": "The URL for streaming requests. Use it to target endpoints which can't be built from the GCP project, region and model ID, such as multi-region endpoints. For Google models, both URLs must be provided, and they take precedence over the GCP project, region and model ID.",
                                   "label": "Streaming URL",
                                   "required": false,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "str",
                                   "supported_task_types": ["completion", "chat_completion"]
                               },
                               "model_id": {
                                   "description": "ID of the LLM you're using. For completion and chat completion with a URL and streaming URL, set it to the model targeted by the URLs, as requests may only override the model with this value.",
                                   "label": "Model ID",
                                   "required": true,
                                   "sensitive": false,
                                   "updatable": false,
                                   "type": "str",
                                   "supported_task_types": ["text_embedding", "rerank", "completion", "chat_completion"]
                               }
                           }
                       }
                    """
            );
            InferenceServiceConfiguration configuration = InferenceServiceConfigurationTests.fromXContentBytes(
                new BytesArray(content),
                XContentType.JSON
            );
            boolean humanReadable = true;
            BytesReference originalBytes = toShuffledXContent(configuration, XContentType.JSON, ToXContent.EMPTY_PARAMS, humanReadable);
            InferenceServiceConfiguration serviceConfiguration = service.getConfiguration();
            assertToXContentEquivalent(
                originalBytes,
                toXContent(serviceConfiguration, XContentType.JSON, humanReadable),
                XContentType.JSON
            );
        }
    }

    public void testChunkedInfer_noInputs() throws IOException {
        try (var service = createInferenceService()) {

            PlainActionFuture<List<ChunkedInference>> listener = new PlainActionFuture<>();
            service.chunkedInfer(
                GoogleVertexAiEmbeddingsModelTests.createModel(randomAlphaOfLength(10), randomBoolean(), randomSimilarityMeasure()),
                List.of(),
                new HashMap<>(),
                InputType.INTERNAL_INGEST,
                null,
                listener
            );

            var results = listener.actionGet(TIMEOUT);
            assertThat(results, empty());
            assertThat(webServer.requests(), empty());
        }
    }

    @Override
    public InferenceService createInferenceService() {
        return new GoogleVertexAiService(
            HttpRequestSenderTests.createSenderFactory(threadPool, clientManager),
            createWithEmptySettings(threadPool),
            mockClusterServiceEmpty()
        );
    }

    @Override
    public Model createEmbeddingModel(SimilarityMeasure similarity) {
        return GoogleVertexAiEmbeddingsModelTests.createModel(randomAlphaOfLength(8), null, similarity);
    }

    @Override
    protected void assertRerankerWindowSize(RerankingInferenceService rerankingInferenceService) {
        assertThat(
            rerankingInferenceService.rerankerWindowSize("semantic-ranker-default-003"),
            is(RerankingInferenceService.CONSERVATIVE_DEFAULT_WINDOW_SIZE)
        );
        assertThat(rerankingInferenceService.rerankerWindowSize("semantic-ranker-default-004"), is(600));
        assertThat(
            rerankingInferenceService.rerankerWindowSize("any other"),
            is(RerankingInferenceService.CONSERVATIVE_DEFAULT_WINDOW_SIZE)
        );
    }

    private Map<String, Object> getRequestConfigMap(
        Map<String, Object> serviceSettings,
        Map<String, Object> taskSettings,
        Map<String, Object> chunkingSettings,
        Map<String, Object> secretSettings
    ) {
        var requestConfigMap = getRequestConfigMap(serviceSettings, taskSettings, secretSettings);
        requestConfigMap.put(ModelConfigurations.CHUNKING_SETTINGS, chunkingSettings);

        return requestConfigMap;
    }

    private Map<String, Object> getRequestConfigMap(
        Map<String, Object> serviceSettings,
        Map<String, Object> taskSettings,
        Map<String, Object> secretSettings
    ) {
        var builtServiceSettings = new HashMap<>();
        builtServiceSettings.putAll(serviceSettings);
        builtServiceSettings.putAll(secretSettings);

        return new HashMap<>(
            Map.of(ModelConfigurations.SERVICE_SETTINGS, builtServiceSettings, ModelConfigurations.TASK_SETTINGS, taskSettings)
        );
    }

    private static Map<String, Object> getSecretSettingsMap(String serviceAccountJson) {
        return new HashMap<>(Map.of(GoogleVertexAiSecretSettings.SERVICE_ACCOUNT_JSON, serviceAccountJson));
    }

    private static ActionListener<Model> getModelListenerForException(Class<?> exceptionClass, String expectedMessage) {
        return ActionListener.<Model>wrap(model -> fail("Model parsing should have failed"), e -> {
            assertThat(e, Matchers.instanceOf(exceptionClass));
            assertThat(e.getMessage(), is(expectedMessage));
        });
    }

    private static Map<String, Object> getTaskSettingsMap(Boolean autoTruncate, @Nullable InputType inputType) {
        var taskSettings = new HashMap<String, Object>();

        taskSettings.put(GoogleVertexAiEmbeddingsTaskSettings.AUTO_TRUNCATE, autoTruncate);

        if (inputType != null) {
            taskSettings.put(GoogleVertexAiEmbeddingsTaskSettings.INPUT_TYPE, inputType.toString());
        }

        return taskSettings;
    }

    private static Map<String, Object> getTaskSettingsMap(Integer topN) {
        var taskSettings = new HashMap<String, Object>();

        taskSettings.put(GoogleVertexAiRerankTaskSettings.TOP_N, topN);

        return taskSettings;
    }

    public void testUnifiedCompletionInfer_RejectsReasoningForNonGoogleProviders() throws Exception {
        var nonGoogleProvider = randomValueOtherThan(GOOGLE, () -> randomFrom(GoogleModelGardenProvider.values()));
        var model = GoogleVertexAiChatCompletionModelTests.createGoogleModelGardenChatCompletionModel(
            API_KEY_VALUE,
            null,
            null,
            nonGoogleProvider,
            new URI(getUrl(webServer)),
            new URI(getUrl(webServer)),
            123
        );

        try (var inferenceService = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            inferenceService.unifiedCompletionInfer(model, reasoningCompletionRequest(), TEST_REQUEST_TIMEOUT, listener);

            var exception = expectThrows(UnsupportedOperationException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), is("The googlevertexai service does not support unified completion with reasoning inputs"));
            assertThat(webServer.requests(), empty());
        }
    }

    public void testUnifiedCompletionInfer_RejectsMessageLevelReasoningForNonGoogleProviders() throws Exception {
        var nonGoogleProvider = randomValueOtherThan(GOOGLE, () -> randomFrom(GoogleModelGardenProvider.values()));
        var model = GoogleVertexAiChatCompletionModelTests.createGoogleModelGardenChatCompletionModel(
            API_KEY_VALUE,
            null,
            null,
            nonGoogleProvider,
            new URI(getUrl(webServer)),
            new URI(getUrl(webServer)),
            123
        );
        // message-level reasoning only — no request-level reasoning field
        var assistantMessage = new Message(new ContentString("I thought about it"), "assistant", null, null, "some reasoning", null);
        var body = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("Hello"), "user", null, null), assistantMessage),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        );

        try (var inferenceService = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            inferenceService.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(body), TEST_REQUEST_TIMEOUT, listener);

            var exception = expectThrows(UnsupportedOperationException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), is("The googlevertexai service does not support unified completion with reasoning inputs"));
            assertThat(webServer.requests(), empty());
        }
    }

    public void testUnifiedCompletionInfer_RejectsMessageLevelReasoningDetailsForNonGoogleProviders() throws Exception {
        var nonGoogleProvider = randomValueOtherThan(GOOGLE, () -> randomFrom(GoogleModelGardenProvider.values()));
        var model = GoogleVertexAiChatCompletionModelTests.createGoogleModelGardenChatCompletionModel(
            API_KEY_VALUE,
            null,
            null,
            nonGoogleProvider,
            new URI(getUrl(webServer)),
            new URI(getUrl(webServer)),
            123
        );
        // message-level reasoning_details only — no request-level reasoning field
        var detail = new ReasoningDetail.TextReasoningDetail("google-vertex-ai-v1", null, 0L, "some reasoning", null);
        var assistantMessage = new Message(new ContentString("Here"), "assistant", null, null, null, List.of(detail));
        var body = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("Hello"), "user", null, null), assistantMessage),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        );

        try (var inferenceService = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            inferenceService.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(body), TEST_REQUEST_TIMEOUT, listener);

            var exception = expectThrows(UnsupportedOperationException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.getMessage(), is("The googlevertexai service does not support unified completion with reasoning inputs"));
            assertThat(webServer.requests(), empty());
        }
    }

    public void testSupportsChatCompletionReasoning() throws IOException {
        try (var inferenceService = createInferenceService()) {
            assertTrue(((GoogleVertexAiService) inferenceService).supportsChatCompletionReasoning());
        }
    }

    @SuppressWarnings("checkstyle:LineLength")
    public void testUnifiedCompletionInfer_GoogleProvider_StreamsReasoningAndSignedToolCall() throws Exception {
        var responseJson = Strings.format(
            """
                data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Thinking hard.","thought":true,"thoughtSignature":"%s"},{"text":"Here is my answer."}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":10,"totalTokenCount":15,"thoughtsTokenCount":4},"modelVersion":"gemini-3.5-flash","responseId":"resp-123"}

                """,
            THOUGHT_SIGNATURE
        );
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

        var model = GoogleVertexAiChatCompletionModelTests.createCompletionModel(
            null,
            null,
            null,
            API_KEY_VALUE,
            null,
            null,
            GoogleModelGardenProvider.GOOGLE,
            new URI(getUrl(webServer)),
            null,
            AUTH_HEADER_VALUE
        );
        var body = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("Hello"), "user", null, null)),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            new Reasoning(Reasoning.ReasoningEffort.HIGH, null, null, null),
            null,
            null
        );

        TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
        try (var service = createInferenceService()) {
            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(body), TEST_REQUEST_TIMEOUT, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(webServer.requests(), hasSize(1));
            assertThat(webServer.requests().getFirst().getHeader(HttpHeaders.AUTHORIZATION), is(AUTH_HEADER_VALUE));

            @SuppressWarnings("unchecked")
            var generationConfig = (Map<String, Object>) entityAsMap(webServer.requests().getFirst().getBody()).get("generationConfig");
            @SuppressWarnings("unchecked")
            var thinkingConfig = (Map<String, Object>) generationConfig.get("thinkingConfig");
            assertThat(thinkingConfig.get("thinkingLevel"), is("HIGH"));
            assertThat(thinkingConfig.get("includeThoughts"), is(true));

            InferenceEventsAssertion.assertThat(result)
                .hasFinishedStream()
                .hasNoErrors()
                .hasEvent(XContentHelper.stripWhitespace(Strings.format("""
                    {
                      "id": "resp-123",
                      "choices": [{
                        "delta": {
                          "content": "Here is my answer.",
                          "role": "assistant",
                          "reasoning": "Thinking hard.",
                          "reasoning_details": [{
                            "type": "reasoning.text",
                            "format": "google-vertex-ai-v1",
                            "index": 0,
                            "text": "Thinking hard.",
                            "signature": "%s"
                          }]
                        },
                        "finish_reason": "stop",
                        "index": 0
                      }],
                      "model": "gemini-3.5-flash",
                      "object": "chat.completion.chunk",
                      "usage": {
                        "completion_tokens": 14,
                        "prompt_tokens": 5,
                        "total_tokens": 15,
                        "completion_tokens_details": {"reasoning_tokens": 4}
                      }
                    }
                    """, THOUGHT_SIGNATURE)));
        }
    }

    /**
     * Verifies that {@code reasoning.exclude=true} propagates through the service gate to the
     * streaming processor: the outbound request has {@code includeThoughts: false}, and the
     * streamed event omits reasoning text while still parsing the response successfully.
     */
    @SuppressWarnings("checkstyle:LineLength")
    public void testUnifiedCompletionInfer_GoogleProvider_ExcludeReasoning_DropsThoughtsKeepsSignature() throws Exception {
        var responseJson = Strings.format(
            """
                data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Thinking hard.","thought":true,"thoughtSignature":"%s"},{"text":"Here is my answer."}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":10,"totalTokenCount":15,"thoughtsTokenCount":4},"modelVersion":"gemini-3.5-flash","responseId":"resp-123"}

                """,
            THOUGHT_SIGNATURE
        );
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody(responseJson));

        var model = GoogleVertexAiChatCompletionModelTests.createCompletionModel(
            null,
            null,
            null,
            API_KEY_VALUE,
            null,
            null,
            GoogleModelGardenProvider.GOOGLE,
            new URI(getUrl(webServer)),
            null,
            AUTH_HEADER_VALUE
        );
        var body = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("Hello"), "user", null, null)),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            new Reasoning(null, null, true, null),
            null,
            null
        );

        TestPlainActionFuture<InferenceServiceResults> listener = new TestPlainActionFuture<>();
        try (var service = createInferenceService()) {
            service.unifiedCompletionInfer(model, UnifiedCompletionRequest.streaming(body), TEST_REQUEST_TIMEOUT, listener);
            var result = listener.actionGet(TEST_REQUEST_TIMEOUT);

            assertThat(webServer.requests(), hasSize(1));

            @SuppressWarnings("unchecked")
            var generationConfig = (Map<String, Object>) entityAsMap(webServer.requests().getFirst().getBody()).get("generationConfig");
            @SuppressWarnings("unchecked")
            var thinkingConfig = (Map<String, Object>) generationConfig.get("thinkingConfig");
            assertNull(thinkingConfig.get("thinkingLevel"));
            assertThat(thinkingConfig.get("includeThoughts"), is(false));

            // Thought text is excluded; the content part is still present with no reasoning field
            InferenceEventsAssertion.assertThat(result).hasFinishedStream().hasNoErrors().hasEvent(XContentHelper.stripWhitespace("""
                {
                  "id": "resp-123",
                  "choices": [{
                    "delta": {
                      "content": "Here is my answer.",
                      "role": "assistant"
                    },
                    "finish_reason": "stop",
                    "index": 0
                  }],
                  "model": "gemini-3.5-flash",
                  "object": "chat.completion.chunk",
                  "usage": {
                    "completion_tokens": 14,
                    "prompt_tokens": 5,
                    "total_tokens": 15,
                    "completion_tokens_details": {"reasoning_tokens": 4}
                  }
                }
                """));
        }
    }

    public void testUnifiedCompletionInfer_GoogleProviderWithUrls_RejectsDifferentRequestModel() throws Exception {
        var model = createChatCompletionModelWithUrls(randomFrom(GoogleModelGardenProvider.GOOGLE, null), "configured-model");

        try (var service = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            service.unifiedCompletionInfer(model, completionRequestWithModel("other-model"), TEST_REQUEST_TIMEOUT, listener);

            var exception = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
            assertThat(
                exception.getMessage(),
                is(
                    "The [googlevertexai] service does not support overriding the model to [other-model] in the request when [url] and "
                        + "[streaming_url] are configured for Google models, as the model is part of the configured URLs. Omit [model] "
                        + "from the request or create an inference endpoint with URLs for model [other-model]"
                )
            );
            assertThat(webServer.requests(), empty());
        }
    }

    public void testUnifiedCompletionInfer_GoogleProviderWithUrlsWithoutModelId_RejectsRequestModel() throws Exception {
        var model = createChatCompletionModelWithUrls(GoogleModelGardenProvider.GOOGLE, null);

        try (var service = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            service.unifiedCompletionInfer(model, completionRequestWithModel("other-model"), TEST_REQUEST_TIMEOUT, listener);

            var exception = expectThrows(ElasticsearchStatusException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
            assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
            assertThat(webServer.requests(), empty());
        }
    }

    public void testUnifiedCompletionInfer_GoogleProviderWithUrls_AllowsConfiguredOrNoRequestModel() throws Exception {
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody(MINIMAL_GOOGLE_STREAMING_RESPONSE));
        var model = createChatCompletionModelWithUrls(GoogleModelGardenProvider.GOOGLE, "configured-model");

        try (var service = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            service.unifiedCompletionInfer(
                model,
                completionRequestWithModel(randomFrom("configured-model", null)),
                TEST_REQUEST_TIMEOUT,
                listener
            );

            listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(webServer.requests(), hasSize(1));
        }
    }

    /**
     * Model Garden partner providers send the model in the request body, so overriding it per request is honored and not rejected.
     */
    public void testUnifiedCompletionInfer_NonGoogleProviderWithUrls_AllowsDifferentRequestModel() throws Exception {
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody("data: [DONE]\n\n"));
        var nonGoogleProvider = randomValueOtherThan(GOOGLE, () -> randomFrom(GoogleModelGardenProvider.values()));
        var model = createChatCompletionModelWithUrls(nonGoogleProvider, "configured-model");

        try (var service = createInferenceService()) {
            var listener = new TestPlainActionFuture<InferenceServiceResults>();
            service.unifiedCompletionInfer(model, completionRequestWithModel("other-model"), TEST_REQUEST_TIMEOUT, listener);

            listener.actionGet(TEST_REQUEST_TIMEOUT);
            assertThat(webServer.requests(), hasSize(1));
        }
    }

    private static final String MINIMAL_GOOGLE_STREAMING_RESPONSE = """
        data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Hi"}]},"finishReason":"STOP"}],"responseId":"resp-1"}

        """;

    private GoogleVertexAiChatCompletionModel createChatCompletionModelWithUrls(
        @Nullable GoogleModelGardenProvider provider,
        @Nullable String modelId
    ) throws URISyntaxException {
        return GoogleVertexAiChatCompletionModelTests.createCompletionModel(
            null,
            null,
            modelId,
            API_KEY_VALUE,
            null,
            null,
            provider,
            new URI(getUrl(webServer)),
            null,
            AUTH_HEADER_VALUE
        );
    }

    private static UnifiedCompletionRequest completionRequestWithModel(@Nullable String model) {
        return UnifiedCompletionRequest.streaming(
            new UnifiedCompletionRequestBody(
                List.of(new Message(new ContentString("Hello"), "user", null, null)),
                model,
                null,
                null,
                null,
                null,
                null,
                null
            )
        );
    }

    private static UnifiedCompletionRequest reasoningCompletionRequest() {
        return new UnifiedCompletionRequest(
            new UnifiedCompletionRequestBody(
                List.of(new Message(new ContentString("Hello"), "user", null, null)),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                new Reasoning(Reasoning.ReasoningEffort.HIGH, null, null, null),
                null,
                null
            ),
            true
        );
    }

    public void testBuildModelFromConfigAndSecrets_TextEmbedding() throws IOException {
        var model = createTestModel(TaskType.TEXT_EMBEDDING);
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

    public void testBuildModelFromConfigAndSecrets_UnsupportedTaskType() throws IOException {
        var modelConfigurations = new ModelConfigurations(
            INFERENCE_ENTITY_ID_VALUE,
            TaskType.SPARSE_EMBEDDING,
            GoogleVertexAiService.NAME,
            mock(ServiceSettings.class)
        );
        try (var inferenceService = createInferenceService()) {
            var thrownException = expectThrows(
                ElasticsearchStatusException.class,
                () -> inferenceService.buildModelFromConfigAndSecrets(modelConfigurations, mock(ModelSecrets.class))
            );
            assertThat(
                thrownException.getMessage(),
                is(
                    Strings.format(
                        "The [%s] service does not support task type [%s]",
                        GoogleVertexAiService.NAME,
                        TaskType.SPARSE_EMBEDDING
                    )
                )
            );
        }
    }

    private Model createTestModel(TaskType taskType) {
        return switch (taskType) {
            case TEXT_EMBEDDING -> GoogleVertexAiEmbeddingsModelTests.createModel(
                randomAlphaOfLength(10),
                randomBoolean(),
                randomSimilarityMeasure()
            );
            case COMPLETION -> GoogleVertexAiChatCompletionModelTests.createCompletionModel(
                null,
                null,
                null,
                API_KEY_VALUE,
                null,
                null,
                GoogleModelGardenProvider.GOOGLE,
                null,
                123
            );
            case CHAT_COMPLETION -> GoogleVertexAiChatCompletionModelTests.createGoogleModelGardenChatCompletionModel(
                API_KEY_VALUE,
                null,
                null,
                GoogleModelGardenProvider.ANTHROPIC,
                null,
                null,
                123
            );
            case RERANK -> GoogleVertexAiRerankModelTests.createModel(null, null);
            default -> throw new IllegalArgumentException("Unsupported task type: " + taskType);
        };
    }

    private void validateModelBuilding(Model model) throws IOException {
        try (var inferenceService = createInferenceService()) {
            var resultModel = inferenceService.buildModelFromConfigAndSecrets(model.getConfigurations(), model.getSecrets());
            assertThat(resultModel, is(model));
        }
    }
}
