/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.common.oauth2.NoopTokenCache;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.openai.OpenAiApiType;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;

public class OpenAiChatCompletionModelCreatorTests extends ESTestCase {

    private final OpenAiChatCompletionModelCreator creator = new OpenAiChatCompletionModelCreator(
        mock(ThreadPool.class),
        NoopTokenCache.INSTANCE,
        Utils.mockOAuth2ClusterSettings()
    );

    public void testResponsesApiType_IsAcceptedForChatCompletion() {
        var model = create(TaskType.CHAT_COMPLETION, ConfigurationParseContext.REQUEST);
        assertThat(model.getServiceSettings().apiType(), is(OpenAiApiType.RESPONSES));
    }

    public void testResponsesApiType_IsRejectedForCompletionRequests() {
        var e = expectThrows(ValidationException.class, () -> create(TaskType.COMPLETION, ConfigurationParseContext.REQUEST));
        assertThat(e.getMessage(), containsString("[api_type] [responses] is only supported for the [chat_completion] task type"));
    }

    public void testResponsesApiType_IsNotRevalidatedWhenReadFromPersistedConfig() {
        var model = create(TaskType.COMPLETION, ConfigurationParseContext.PERSISTENT);
        assertThat(model.getServiceSettings().apiType(), is(OpenAiApiType.RESPONSES));
    }

    private OpenAiChatCompletionModel create(TaskType taskType, ConfigurationParseContext context) {
        return creator.createFromMaps(
            "id",
            taskType,
            "openai",
            new HashMap<>(Map.of("model_id", "gpt-6", "api_type", "responses")),
            new HashMap<>(),
            null,
            new HashMap<>(Map.of("api_key", "secret")),
            context
        );
    }
}
