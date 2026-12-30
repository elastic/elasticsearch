/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ChunkingSettings;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ModelSecrets;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.inference.common.oauth2.OAuth2ClusterSettings;
import org.elasticsearch.xpack.inference.common.oauth2.TokenCache;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.openai.OpenAiApiType;
import org.elasticsearch.xpack.inference.services.openai.OpenAiModelCreator;
import org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields;

import java.util.Map;

/**
 * Creates {@link OpenAiChatCompletionModel} instances from config maps
 * or {@link ModelConfigurations} and {@link ModelSecrets} objects.
 */
public class OpenAiChatCompletionModelCreator extends OpenAiModelCreator<OpenAiChatCompletionModel> {

    public OpenAiChatCompletionModelCreator(ThreadPool threadPool, TokenCache tokenCache, OAuth2ClusterSettings oauth2ClusterSettings) {
        super(threadPool, tokenCache, oauth2ClusterSettings);
    }

    @Override
    public OpenAiChatCompletionModel createFromMaps(
        String inferenceId,
        TaskType taskType,
        String service,
        Map<String, Object> serviceSettings,
        @Nullable Map<String, Object> taskSettings,
        @Nullable ChunkingSettings chunkingSettings,
        @Nullable Map<String, Object> secretSettings,
        ConfigurationParseContext context
    ) {
        var model = new OpenAiChatCompletionModel(
            inferenceId,
            taskType,
            service,
            serviceSettings,
            taskSettings,
            secretSettings,
            threadPool,
            tokenCache,
            oauth2ClusterSettings,
            context
        );
        if (context == ConfigurationParseContext.REQUEST
            && taskType != TaskType.CHAT_COMPLETION
            && model.getServiceSettings().apiType() == OpenAiApiType.RESPONSES) {
            // Only the unified chat_completion path translates requests to the Responses API.
            throw new ValidationException().addValidationError(
                Strings.format(
                    "[%s] [%s] is only supported for the [%s] task type",
                    OpenAiServiceFields.API_TYPE,
                    OpenAiApiType.RESPONSES,
                    TaskType.CHAT_COMPLETION
                )
            );
        }
        return model;
    }

    @Override
    public OpenAiChatCompletionModel createFromModelConfigurationsAndSecrets(ModelConfigurations config, ModelSecrets secrets) {
        return new OpenAiChatCompletionModel(config, secrets, threadPool, tokenCache, oauth2ClusterSettings);
    }
}
