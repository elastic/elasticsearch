/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai.embeddings;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ChunkingSettings;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.inference.services.settings.DefaultSecretSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.net.URI;
import java.util.Map;

import static org.elasticsearch.inference.TaskType.EMBEDDING;
import static org.elasticsearch.xpack.inference.TaskTypeTests.randomEmbeddingTaskType;
import static org.elasticsearch.xpack.inference.services.jinaai.JinaAIService.VALID_INPUT_TYPE_VALUES;
import static org.elasticsearch.xpack.inference.services.jinaai.embeddings.JinaAIEmbeddingsTaskSettingsTests.getTaskSettingsMap;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class JinaAIEmbeddingsModelTests extends ESTestCase {

    public void testConstructor_usesDefaultUrlWhenNull() {
        var model = createTextEmbeddingModel(null, randomAlphaOfLength(10), randomAlphaOfLength(10));
        assertThat(model.uri().toString(), is("https://api.jina.ai/v1/embeddings"));
    }

    public void testConstructor_usesUrlWhenSpecified() {
        String url = "some_URL";
        var model = createTextEmbeddingModel(url, randomAlphaOfLength(10), randomAlphaOfLength(10));
        assertThat(model.uri().toString(), is(url));
    }

    public void testConstructor_usesUrlFromServiceSettings() {
        var url = "https://my-host.example.com/v1/embeddings";
        var serviceSettings = new JinaAIEmbeddingServiceSettings("modelName", null, null, null, null, false, true, URI.create(url), null);
        var model = new JinaAIEmbeddingsModel(
            "inferenceId",
            serviceSettings,
            new JinaAIEmbeddingsTaskSettings(null, null),
            null,
            new DefaultSecretSettings(new SecureString("api_key".toCharArray())),
            null,
            EMBEDDING
        );

        assertThat(model.uri().toString(), is(url));
    }

    public void testConstructor_fromModelConfigurations_usesUrlFromServiceSettings() {
        var url = "https://my-host.example.com/v1/embeddings";
        var serviceSettings = new JinaAIEmbeddingServiceSettings("modelName", null, null, null, null, false, true, URI.create(url), null);
        var original = new JinaAIEmbeddingsModel(
            "inferenceId",
            serviceSettings,
            new JinaAIEmbeddingsTaskSettings(null, null),
            null,
            new DefaultSecretSettings(new SecureString("api_key".toCharArray())),
            null,
            EMBEDDING
        );

        var rebuilt = new JinaAIEmbeddingsModel(original.getConfigurations(), original.getSecrets());

        assertThat(rebuilt.uri().toString(), is(url));
    }

    public void testRateLimitGroupingHash_withoutCustomUrl_groupsByApiKeyOnly() {
        var apiKey = randomAlphaOfLength(10);
        var model = createTextEmbeddingModel(null, randomAlphaOfLength(10), apiKey);
        var otherModel = createTextEmbeddingModel(null, randomAlphaOfLength(10), apiKey);

        assertThat(model.rateLimitGroupingHash(), is(model.apiKey().hashCode()));
        assertThat(model.rateLimitGroupingHash(), is(otherModel.rateLimitGroupingHash()));
    }

    public void testRateLimitGroupingHash_withCustomUrl_groupsByApiKeyAndUrl() {
        var apiKey = randomAlphaOfLength(10);
        var defaultEndpointModel = createTextEmbeddingModel(null, "modelName", apiKey);
        var model = createModelWithCustomUrl("https://host-a.example.com/v1/embeddings", apiKey);
        var sameUrlModel = createModelWithCustomUrl("https://host-a.example.com/v1/embeddings", apiKey);
        var otherUrlModel = createModelWithCustomUrl("https://host-b.example.com/v1/embeddings", apiKey);
        var otherApiKeyModel = createModelWithCustomUrl("https://host-a.example.com/v1/embeddings", apiKey + "-other");

        assertThat(model.rateLimitGroupingHash(), is(sameUrlModel.rateLimitGroupingHash()));
        assertThat(model.rateLimitGroupingHash(), not(otherUrlModel.rateLimitGroupingHash()));
        assertThat(model.rateLimitGroupingHash(), not(otherApiKeyModel.rateLimitGroupingHash()));
        assertThat(model.rateLimitGroupingHash(), not(defaultEndpointModel.rateLimitGroupingHash()));
    }

    private static JinaAIEmbeddingsModel createModelWithCustomUrl(String url, String apiKey) {
        return new JinaAIEmbeddingsModel(
            "inferenceId",
            new JinaAIEmbeddingServiceSettings("modelName", null, null, null, null, false, true, URI.create(url), null),
            new JinaAIEmbeddingsTaskSettings(null, null),
            null,
            new DefaultSecretSettings(new SecureString(apiKey.toCharArray())),
            null,
            EMBEDDING
        );
    }

    public void testOf_DoesNotOverrideAndModelRemainsEqual_WhenSettingsAreEmpty() {
        var model = createModel(
            null,
            "modelName",
            new JinaAIEmbeddingsTaskSettings(randomFrom(VALID_INPUT_TYPE_VALUES), randomBoolean()),
            "api_key",
            randomEmbeddingTaskType()
        );

        var overriddenModel = JinaAIEmbeddingsModel.of(model, Map.of());
        assertThat(overriddenModel, sameInstance(model));
    }

    public void testOf_DoesNotOverrideAndModelRemainsEqual_WhenSettingsAreNull() {
        var model = createModel(
            null,
            "modelName",
            new JinaAIEmbeddingsTaskSettings(randomFrom(VALID_INPUT_TYPE_VALUES), randomBoolean()),
            "api_key",
            randomEmbeddingTaskType()
        );

        var overriddenModel = JinaAIEmbeddingsModel.of(model, null);
        assertThat(overriddenModel, sameInstance(model));
    }

    public void testOf_DoesNotOverrideAndModelRemainsEqual_WhenSettingsAreEqual() {
        JinaAIEmbeddingsTaskSettings taskSettings = new JinaAIEmbeddingsTaskSettings(randomFrom(VALID_INPUT_TYPE_VALUES), randomBoolean());
        var model = createModel(null, "modelName", taskSettings, "api_key", randomEmbeddingTaskType());

        var overriddenModel = JinaAIEmbeddingsModel.of(
            model,
            getTaskSettingsMap(taskSettings.getInputType(), taskSettings.getLateChunking())
        );
        assertThat(overriddenModel, sameInstance(model));
    }

    public void testOf_SetsInputType_FromRequestTaskSettings_IfValid_OverridingStoredTaskSettings() {
        String modelName = "modelName";
        String apiKey = "api_key";
        TaskType taskType = randomEmbeddingTaskType();
        var model = createModel(null, modelName, new JinaAIEmbeddingsTaskSettings(InputType.INGEST, true), apiKey, taskType);

        var overriddenModel = JinaAIEmbeddingsModel.of(model, getTaskSettingsMap(InputType.SEARCH));
        var expectedModel = createModel(null, modelName, new JinaAIEmbeddingsTaskSettings(InputType.SEARCH, true), apiKey, taskType);
        assertThat(overriddenModel, is(expectedModel));
    }

    public void testOf_SetsLateChunking_FromRequestTaskSettings() {
        String modelName = "modelName";
        String apiKey = "api_key";
        TaskType taskType = randomEmbeddingTaskType();
        var model = createModel(null, modelName, new JinaAIEmbeddingsTaskSettings(InputType.INGEST, true), apiKey, taskType);

        var overriddenModel = JinaAIEmbeddingsModel.of(model, getTaskSettingsMap(InputType.INGEST, false));
        var expectedModel = createModel(null, modelName, new JinaAIEmbeddingsTaskSettings(InputType.INGEST, false), apiKey, taskType);
        assertThat(overriddenModel, is(expectedModel));
    }

    /**
     * Returns a model with empty task settings, service settings and chunking settings, using the {@link TaskType#TEXT_EMBEDDING} task type
     */
    public static JinaAIEmbeddingsModel createTextEmbeddingModel(String url, String modelName, String apiKey) {
        return createModel(url, modelName, JinaAIEmbeddingsTaskSettings.EMPTY_SETTINGS, apiKey, TaskType.TEXT_EMBEDDING);
    }

    /**
     * Returns a model with empty task settings, service settings and chunking settings, using the {@link TaskType#EMBEDDING} task type
     */
    public static JinaAIEmbeddingsModel createEmbeddingModel(String url, String modelName, String apiKey) {
        return createModel(url, modelName, JinaAIEmbeddingsTaskSettings.EMPTY_SETTINGS, apiKey, EMBEDDING);
    }

    /**
    * Returns a model with empty service settings and chunking settings
    */
    public static JinaAIEmbeddingsModel createModel(
        @Nullable String url,
        String modelName,
        JinaAIEmbeddingsTaskSettings taskSettings,
        String apiKey,
        TaskType taskType
    ) {
        var serviceSettings = getEmbeddingServiceSettings(modelName, null, null, null, null, null, false, taskType, taskType == EMBEDDING);
        return createModel(url, serviceSettings, taskSettings, null, apiKey, taskType);
    }

    /**
     * Returns a model with empty service settings
     */
    public static JinaAIEmbeddingsModel createModel(
        @Nullable String url,
        String modelName,
        JinaAIEmbeddingsTaskSettings taskSettings,
        @Nullable ChunkingSettings chunkingSettings,
        String apiKey,
        TaskType taskType
    ) {
        var serviceSettings = getEmbeddingServiceSettings(modelName, null, null, null, null, null, false, taskType, taskType == EMBEDDING);
        return createModel(url, serviceSettings, taskSettings, chunkingSettings, apiKey, taskType);
    }

    /**
     * Convenience method that only sets fields used in constructing the request sent to Jina
     */
    public static JinaAIEmbeddingsModel createModel(
        @Nullable String url,
        String modelName,
        @Nullable JinaAIEmbeddingType embeddingType,
        JinaAIEmbeddingsTaskSettings taskSettings,
        String apiKey,
        @Nullable Integer dimensions,
        TaskType taskType,
        boolean multimodalModel
    ) {
        var serviceSettings = getEmbeddingServiceSettings(
            modelName,
            null,
            null,
            dimensions,
            null,
            embeddingType,
            dimensions != null,
            taskType,
            multimodalModel
        );
        return createModel(url, serviceSettings, taskSettings, null, apiKey, taskType);
    }

    public static JinaAIEmbeddingsModel createModel(
        @Nullable String url,
        String modelName,
        @Nullable RateLimitSettings rateLimitSettings,
        @Nullable SimilarityMeasure similarity,
        @Nullable Integer dimensions,
        @Nullable Integer maxInputTokens,
        @Nullable JinaAIEmbeddingType embeddingType,
        JinaAIEmbeddingsTaskSettings taskSettings,
        @Nullable ChunkingSettings chunkingSettings,
        String apiKey,
        boolean dimensionsSetByUser,
        TaskType taskType,
        boolean multimodalModel
    ) {
        var serviceSettings = getEmbeddingServiceSettings(
            modelName,
            rateLimitSettings,
            similarity,
            dimensions,
            maxInputTokens,
            embeddingType,
            dimensionsSetByUser,
            taskType,
            multimodalModel
        );
        return createModel(url, serviceSettings, taskSettings, chunkingSettings, apiKey, taskType);
    }

    public static JinaAIEmbeddingsModel createModel(
        @Nullable String url,
        BaseJinaAIEmbeddingsServiceSettings serviceSettings,
        JinaAIEmbeddingsTaskSettings taskSettings,
        @Nullable ChunkingSettings chunkingSettings,
        String apiKey,
        TaskType taskType
    ) {
        return new JinaAIEmbeddingsModel(
            "id",
            serviceSettings,
            taskSettings,
            chunkingSettings,
            new DefaultSecretSettings(new SecureString(apiKey.toCharArray())),
            url,
            taskType
        );
    }

    public static BaseJinaAIEmbeddingsServiceSettings getEmbeddingServiceSettings(
        String modelName,
        @Nullable RateLimitSettings rateLimitSettings,
        @Nullable SimilarityMeasure similarity,
        @Nullable Integer dimensions,
        @Nullable Integer maxInputTokens,
        @Nullable JinaAIEmbeddingType embeddingType,
        boolean dimensionsSetByUser,
        TaskType taskType,
        boolean multimodalModel
    ) {
        if (taskType == TaskType.TEXT_EMBEDDING) {
            return new JinaAITextEmbeddingServiceSettings(
                modelName,
                similarity,
                dimensions,
                maxInputTokens,
                embeddingType,
                dimensionsSetByUser,
                rateLimitSettings
            );
        } else if (taskType == EMBEDDING) {
            return new JinaAIEmbeddingServiceSettings(
                modelName,
                similarity,
                dimensions,
                maxInputTokens,
                embeddingType,
                dimensionsSetByUser,
                multimodalModel,
                rateLimitSettings
            );
        } else {
            throw new IllegalArgumentException("Invalid taskType: " + taskType);
        }
    }
}
