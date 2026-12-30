/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.UnifiedCompletionRequestBody;
import org.elasticsearch.inference.completion.ContentString;
import org.elasticsearch.inference.completion.Message;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.common.oauth2.NoopTokenCache;
import org.elasticsearch.xpack.inference.services.openai.OpenAiApiType;
import org.elasticsearch.xpack.inference.services.settings.DefaultSecretSettings;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.ServiceUtils.createUri;
import static org.elasticsearch.xpack.inference.services.openai.OpenAiTaskSettingsTests.getOpenAiTaskSettingsMap;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;

public class OpenAiChatCompletionModelTests extends ESTestCase {

    public void testOverrideWith_OverridesUser() {
        var model = createCompletionModel("url", "org", "api_key", "model_name", null);
        var requestTaskSettingsMap = getOpenAiTaskSettingsMap("user_override");

        var overriddenModel = OpenAiChatCompletionModel.of(model, requestTaskSettingsMap);

        assertThat(overriddenModel, is(createCompletionModel("url", "org", "api_key", "model_name", "user_override")));
    }

    public void testOverrideWith_EmptyMap() {
        var model = createCompletionModel("url", "org", "api_key", "model_name", null);

        var requestTaskSettingsMap = Map.<String, Object>of();

        var overriddenModel = OpenAiChatCompletionModel.of(model, requestTaskSettingsMap);
        assertThat(overriddenModel, sameInstance(model));
    }

    public void testOverrideWith_NullMap() {
        var model = createCompletionModel("url", "org", "api_key", "model_name", null);

        var overriddenModel = OpenAiChatCompletionModel.of(model, (Map<String, Object>) null);
        assertThat(overriddenModel, sameInstance(model));
    }

    public void testOverrideWith_UnifiedCompletionRequest_OverridesModelId() {
        var model = createCompletionModel("url", "org", "api_key", "model_name", "user");
        var request = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("hello"), "role", null, null)),
            "different_model",
            null,
            null,
            null,
            null,
            null,
            null
        );

        assertThat(of(model, request), is(createCompletionModel("url", "org", "api_key", "different_model", "user")));
    }

    private static OpenAiChatCompletionModel of(OpenAiChatCompletionModel model, UnifiedCompletionRequestBody request) {
        return OpenAiChatCompletionModel.of(
            model,
            request,
            mock(ThreadPool.class),
            NoopTokenCache.INSTANCE,
            Utils.mockOAuth2ClusterSettings()
        );
    }

    public void testOverrideWith_UnifiedCompletionRequest_UsesModelFields_WhenRequestDoesNotOverride() {
        var model = createCompletionModel("url", "org", "api_key", "model_name", "user");
        var request = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("hello"), "role", null, null)),
            null, // not overriding model
            null,
            null,
            null,
            null,
            null,
            null
        );

        assertThat(of(model, request), is(createCompletionModel("url", "org", "api_key", "model_name", "user")));
    }

    public void testOverrideWith_UnifiedCompletionRequest_KeepsResponsesApiType() {
        var model = createResponsesChatCompletionModel(null, "model_name");
        var request = new UnifiedCompletionRequestBody(
            List.of(new Message(new ContentString("hello"), "user", null, null)),
            "different_model",
            null,
            null,
            null,
            null,
            null,
            null
        );

        var overridden = of(model, request);
        assertThat(overridden.getServiceSettings().apiType(), is(OpenAiApiType.RESPONSES));
        assertThat(overridden.getServiceSettings().modelId(), is("different_model"));
        assertThat(overridden.uri().toString(), is("https://api.openai.com/v1/responses"));
    }

    public void testDefaultUri_DependsOnApiType() {
        assertThat(createResponsesChatCompletionModel(null, "model").uri().toString(), is("https://api.openai.com/v1/responses"));
        assertThat(
            createChatCompletionModel(null, null, "api_key", "model", null).uri().toString(),
            is("https://api.openai.com/v1/chat/completions")
        );
    }

    public void testCustomUrl_WinsOverApiType() {
        assertThat(
            createResponsesChatCompletionModel("https://proxy.example/v1/responses", "model").uri().toString(),
            is("https://proxy.example/v1/responses")
        );
    }

    public static OpenAiChatCompletionModel createResponsesChatCompletionModel(@Nullable String url, String modelName) {
        return new OpenAiChatCompletionModel(
            "id",
            TaskType.CHAT_COMPLETION,
            "service",
            new OpenAiChatCompletionServiceSettings(
                modelName,
                url == null ? null : createUri(url),
                null,
                null,
                null,
                null,
                OpenAiApiType.RESPONSES
            ),
            new OpenAiChatCompletionTaskSettings(null, null),
            new DefaultSecretSettings(new SecureString("api_key".toCharArray())),
            mock(ThreadPool.class),
            NoopTokenCache.INSTANCE,
            Utils.mockOAuth2ClusterSettings()
        );
    }

    public static OpenAiChatCompletionModel createCompletionModel(
        String url,
        @Nullable String org,
        String apiKey,
        String modelName,
        @Nullable String user
    ) {
        return createModelWithTaskType(url, org, apiKey, modelName, user, TaskType.COMPLETION);
    }

    public static OpenAiChatCompletionModel createChatCompletionModel(
        String url,
        @Nullable String org,
        String apiKey,
        String modelName,
        @Nullable String user
    ) {
        return createModelWithTaskType(url, org, apiKey, modelName, user, TaskType.CHAT_COMPLETION);
    }

    public static OpenAiChatCompletionModel createModelWithTaskType(
        String url,
        @Nullable String org,
        String apiKey,
        String modelName,
        @Nullable String user,
        TaskType taskType
    ) {
        return new OpenAiChatCompletionModel(
            "id",
            taskType,
            "service",
            new OpenAiChatCompletionServiceSettings(modelName, url, org, null, null),
            new OpenAiChatCompletionTaskSettings(user, null),
            new DefaultSecretSettings(new SecureString(apiKey.toCharArray())),
            mock(ThreadPool.class),
            NoopTokenCache.INSTANCE,
            Utils.mockOAuth2ClusterSettings()
        );
    }

    public static OpenAiChatCompletionModel createModelWithTaskType(
        String endpointId,
        String url,
        @Nullable String org,
        String apiKey,
        String modelName,
        @Nullable String user,
        TaskType taskType
    ) {
        return new OpenAiChatCompletionModel(
            endpointId,
            taskType,
            "service",
            new OpenAiChatCompletionServiceSettings(modelName, url, org, null, null),
            new OpenAiChatCompletionTaskSettings(user, null),
            new DefaultSecretSettings(new SecureString(apiKey.toCharArray())),
            mock(ThreadPool.class),
            NoopTokenCache.INSTANCE,
            Utils.mockOAuth2ClusterSettings()
        );
    }
}
