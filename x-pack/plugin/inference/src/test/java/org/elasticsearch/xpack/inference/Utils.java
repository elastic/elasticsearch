/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.AcknowledgedRequest;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.DataFormat;
import org.elasticsearch.inference.DataType;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.inference.Model;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ModelSecrets;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.results.CompletionResults;
import org.elasticsearch.xpack.inference.common.oauth2.OAuth2ClusterSettings;
import org.elasticsearch.xpack.inference.external.http.HttpSettings;
import org.elasticsearch.xpack.inference.mock.TestDenseInferenceServiceExtension;
import org.elasticsearch.xpack.inference.mock.TestRerankingServiceExtension;
import org.elasticsearch.xpack.inference.mock.TestSparseInferenceServiceExtension;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.xpack.inference.InferencePlugin.INFERENCE_RESPONSE_THREAD_POOL_NAME;
import static org.elasticsearch.xpack.inference.InferencePlugin.UTILITY_THREAD_POOL_NAME;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class Utils {

    public static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);
    private static final int MAX_THREADS = 4;

    private Utils() {
        throw new UnsupportedOperationException("Utils is a utility class and should not be instantiated");
    }

    /**
     * Returns an {@link InferenceIndexMappingManager} stub whose {@code withUpToDateMappings}
     * immediately notifies the listener with success. Tests that construct a {@link
     * org.elasticsearch.xpack.inference.registry.ModelRegistry} (or the region policy actions)
     * without exercising real index I/O must use this instead of a bare Mockito mock: an unstubbed
     * mock never invokes the listener, so any code path that reaches a write would hang forever
     * instead of failing.
     */
    @SuppressWarnings("unchecked")
    public static InferenceIndexMappingManager noopInferenceIndexMappingManager() {
        var manager = mock(InferenceIndexMappingManager.class);
        doAnswer(invocation -> {
            ((ActionListener<Void>) invocation.getArgument(1)).onResponse(null);
            return null;
        }).when(manager).withUpToDateMappings(any(), any());
        return manager;
    }

    public static ClusterService mockClusterServiceEmpty() {
        return mockClusterService(Settings.EMPTY);
    }

    public static HttpSettings mockHttpSettings() {
        return mock(HttpSettings.class);
    }

    public static HttpSettings.ProxySettings createProxySettings() {
        return new HttpSettings.ProxySettings("localhost", 3128);
    }

    public static ClusterService mockClusterService(Settings settings) {
        var clusterService = mock(ClusterService.class);

        var registeredSettings = InferencePlugin.getClusterSettings();

        var cSettings = new ClusterSettings(settings, registeredSettings);
        when(clusterService.getClusterSettings()).thenReturn(cSettings);

        return clusterService;
    }

    /**
     * Returns an {@link OAuth2ClusterSettings} built from {@link Settings#EMPTY} and a mock cluster service.
     * Suitable for tests that construct OpenAI models but do not exercise OAuth2 token fetching.
     */
    public static OAuth2ClusterSettings mockOAuth2ClusterSettings() {
        return new OAuth2ClusterSettings(Settings.EMPTY, mockClusterServiceEmpty());
    }

    public static ScalingExecutorBuilder[] inferenceUtilityExecutors() {
        return inferenceUtilityExecutors(MAX_THREADS, MAX_THREADS);
    }

    /**
     * Encode a {@code float[]} the same way OpenAI and Azure OpenAI emit
     * embeddings on the wire when the request carries
     * {@code encoding_format=base64}: packed little-endian {@code float32},
     * then base64. Suitable for splicing into mock JSON response bodies.
     */
    public static String encodeFloatsAsOpenAiBase64(float... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float v : values) {
            buf.putFloat(v);
        }
        return Base64.getEncoder().encodeToString(buf.array());
    }

    public static ScalingExecutorBuilder[] inferenceUtilityExecutors(int maxUtilityThreads, int maxResponseThreads) {
        return new ScalingExecutorBuilder[] {
            new ScalingExecutorBuilder(
                UTILITY_THREAD_POOL_NAME,
                1,
                maxUtilityThreads,
                TimeValue.timeValueMinutes(10),
                false,
                "xpack.inference.utility_thread_pool"
            ),
            new ScalingExecutorBuilder(
                INFERENCE_RESPONSE_THREAD_POOL_NAME,
                1,
                maxResponseThreads,
                TimeValue.timeValueMinutes(10),
                false,
                "xpack.inference.inference_response_thread_pool"
            ) };
    }

    public static void storeSparseModel(String inferenceId, ModelRegistry modelRegistry) throws Exception {
        Model model = new TestSparseInferenceServiceExtension.TestSparseModel(
            inferenceId,
            new TestSparseInferenceServiceExtension.TestServiceSettings("sparse_model", null, false)
        );
        storeModel(modelRegistry, model);
    }

    public static void storeDenseModel(
        String inferenceId,
        ModelRegistry modelRegistry,
        int dimensions,
        SimilarityMeasure similarityMeasure,
        DenseVectorFieldMapper.ElementType elementType
    ) throws Exception {
        Model model = new TestDenseInferenceServiceExtension.TestDenseModel(
            inferenceId,
            TaskType.TEXT_EMBEDDING,
            new TestDenseInferenceServiceExtension.TestServiceSettings("dense_model", dimensions, similarityMeasure, elementType)
        );
        storeModel(modelRegistry, model);
    }

    public static void storeEmbeddingModel(
        String inferenceId,
        ModelRegistry modelRegistry,
        int dimensions,
        SimilarityMeasure similarityMeasure,
        DenseVectorFieldMapper.ElementType elementType
    ) throws Exception {
        Model model = new TestDenseInferenceServiceExtension.TestDenseModel(
            inferenceId,
            TaskType.EMBEDDING,
            new TestDenseInferenceServiceExtension.TestServiceSettings("embedding_model", dimensions, similarityMeasure, elementType)
        );
        storeModel(modelRegistry, model);
    }

    public static void storeRerankModel(String inferenceId, ModelRegistry modelRegistry) throws Exception {
        Model model = new TestRerankingServiceExtension.TestRerankingModel(
            inferenceId,
            new TestRerankingServiceExtension.TestServiceSettings("rerank-model")
        );
        storeModel(modelRegistry, model);
    }

    public static void storeModel(ModelRegistry modelRegistry, Model model) throws Exception {
        PlainActionFuture<Boolean> listener = new PlainActionFuture<>();
        modelRegistry.storeModel(model, listener, AcknowledgedRequest.DEFAULT_ACK_TIMEOUT);
        assertTrue(listener.actionGet(TimeValue.THIRTY_SECONDS));
    }

    public static Model getInvalidModel(String inferenceEntityId, String serviceName, TaskType taskType) {
        var mockConfigs = mock(ModelConfigurations.class);
        when(mockConfigs.getInferenceEntityId()).thenReturn(inferenceEntityId);
        when(mockConfigs.getService()).thenReturn(serviceName);
        when(mockConfigs.getTaskType()).thenReturn(taskType);

        var mockModel = mock(Model.class);
        when(mockModel.getInferenceEntityId()).thenReturn(inferenceEntityId);
        when(mockModel.getConfigurations()).thenReturn(mockConfigs);
        when(mockModel.getTaskType()).thenReturn(taskType);

        return mockModel;
    }

    public static Model getInvalidModel(String inferenceEntityId, String serviceName) {
        return getInvalidModel(inferenceEntityId, serviceName, TaskType.TEXT_EMBEDDING);
    }

    public static SimilarityMeasure randomSimilarityMeasure() {
        return randomFrom(SimilarityMeasure.values());
    }

    public static InferenceStringGroup randomInferenceStringGroup() {
        return switch (ESTestCase.between(0, 2)) {
            case 0 -> new InferenceStringGroup(ESTestCase.randomAlphaOfLengthBetween(5, 10));
            case 1 -> new InferenceStringGroup(new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/jpeg;base64,aGVsbG8="));
            case 2 -> new InferenceStringGroup(
                ESTestCase.randomList(
                    2,
                    4,
                    () -> ESTestCase.randomBoolean()
                        ? InferenceString.ofText(ESTestCase.randomAlphaOfLengthBetween(5, 10))
                        : new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/jpeg;base64,aGVsbG8=")
                )
            );
            default -> throw new AssertionError("Invalid value");
        };
    }

    public record PersistedConfig(Map<String, Object> config, Map<String, Object> secrets) {}

    public record ModelConfigAndSecrets(ModelConfigurations config, ModelSecrets secrets) {}

    public static PersistedConfig getPersistedConfigMap(
        Map<String, Object> serviceSettings,
        Map<String, Object> taskSettings,
        @Nullable Map<String, Object> chunkingSettings,
        @Nullable Map<String, Object> secretSettings
    ) {
        var secrets = secretSettings == null ? null : new HashMap<String, Object>(Map.of(ModelSecrets.SECRET_SETTINGS, secretSettings));

        var persistedConfigMap = new PersistedConfig(
            new HashMap<>(Map.of(ModelConfigurations.SERVICE_SETTINGS, serviceSettings, ModelConfigurations.TASK_SETTINGS, taskSettings)),
            secrets
        );

        if (chunkingSettings != null) {
            persistedConfigMap.config.put(ModelConfigurations.CHUNKING_SETTINGS, chunkingSettings);
        }

        return persistedConfigMap;
    }

    public static PersistedConfig getPersistedConfigMap(
        Map<String, Object> serviceSettings,
        Map<String, Object> taskSettings,
        @Nullable Map<String, Object> secretSettings
    ) {
        return getPersistedConfigMap(serviceSettings, taskSettings, null, secretSettings);
    }

    public static PersistedConfig getPersistedConfigMap(Map<String, Object> serviceSettings, Map<String, Object> taskSettings) {
        return Utils.getPersistedConfigMap(serviceSettings, taskSettings, null);
    }

    public static PersistedConfig getPersistedConfigMap(Map<String, Object> serviceSettings) {
        return Utils.getPersistedConfigMap(serviceSettings, new HashMap<>(), null);
    }

    public static Map<String, Object> getRequestConfigMap(
        Map<String, Object> serviceSettings,
        Map<String, Object> taskSettings,
        Map<String, Object> chunkingSettings,
        Map<String, Object> secretSettings
    ) {
        var requestConfigMap = getRequestConfigMap(serviceSettings, taskSettings, secretSettings);
        requestConfigMap.put(ModelConfigurations.CHUNKING_SETTINGS, chunkingSettings);

        return requestConfigMap;
    }

    public static Map<String, Object> getRequestConfigMap(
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

    public static Map<String, Object> buildExpectationCompletions(List<String> completions) {
        return Map.of(
            CompletionResults.COMPLETION,
            completions.stream().map(completion -> Map.of(CompletionResults.Result.RESULT, completion)).collect(Collectors.toList())
        );
    }

    public static ActionListener<Model> getModelListenerForException(Class<?> exceptionClass, String expectedMessage) {
        return ActionListener.<Model>wrap(model -> fail("Model parsing should have failed"), e -> {
            assertThat(e, Matchers.instanceOf(exceptionClass));
            assertThat(e.getMessage(), is(expectedMessage));
        });
    }

    public static void assertJsonEquals(String actual, String expected) throws IOException {
        var parserConfig = XContentParserConfiguration.EMPTY.withDeprecationHandler(LoggingDeprecationHandler.INSTANCE);
        try (
            var actualParser = XContentFactory.xContent(XContentType.JSON).createParser(parserConfig, actual);
            var expectedParser = XContentFactory.xContent(XContentType.JSON).createParser(parserConfig, expected);
        ) {
            assertThat(actualParser.map().entrySet(), containsInAnyOrder(expectedParser.map().entrySet().toArray()));
        }
    }

    public static <K, V> Map<K, V> modifiableMap(Map<K, V> aMap) {
        return new HashMap<>(aMap);
    }

    public static Releasable noopReleasable() {
        return () -> {/* no op */};
    }
}
