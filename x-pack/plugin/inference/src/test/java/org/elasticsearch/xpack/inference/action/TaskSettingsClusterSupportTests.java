/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.inference.Model;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ServiceSettings;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.inference.services.amazonbedrock.embeddings.AmazonBedrockEmbeddingsTaskSettings;
import org.elasticsearch.xpack.inference.services.openai.completion.OpenAiChatCompletionModel;
import org.elasticsearch.xpack.inference.services.openai.completion.OpenAiChatCompletionTaskSettings;

import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.openai.completion.OpenAiChatCompletionModelTests.createCompletionModel;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TaskSettingsClusterSupportTests extends ESTestCase {

    public void testRejectsMaxTokens_WhenClusterContainsOldNode() {
        var e = expectThrows(
            ElasticsearchStatusException.class,
            () -> TaskSettingsClusterSupport.ensureAllNodesSupportTaskSettings(
                modelWithMaxTokens(),
                stateWithMinTransportVersion(TransportVersion.minimumCompatible())
            )
        );
        assertThat(e.status(), is(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("not supported by all nodes"));
    }

    public void testAllowsMaxTokens_WhenAllNodesSupportIt() {
        TaskSettingsClusterSupport.ensureAllNodesSupportTaskSettings(
            modelWithMaxTokens(),
            stateWithMinTransportVersion(OpenAiChatCompletionTaskSettings.INFERENCE_API_OPENAI_MAX_TOKENS)
        );
    }

    public void testAllowsModelsWithoutNewSettings_WhenClusterContainsOldNode() {
        TaskSettingsClusterSupport.ensureAllNodesSupportTaskSettings(
            createCompletionModel("url", "org", "api_key", "model", "user"),
            stateWithMinTransportVersion(TransportVersion.minimumCompatible())
        );
    }

    /**
     * Bedrock task settings assert that getMinimalSupportedVersion is never called (they override supportsVersion instead), so this
     * fails with an AssertionError if the guard ever calls it.
     */
    public void testBedrockTaskSettings_AreCheckedViaSupportsVersionOnly() {
        var model = new Model(
            new ModelConfigurations(
                "id",
                TaskType.TEXT_EMBEDDING,
                "service",
                mock(ServiceSettings.class),
                AmazonBedrockEmbeddingsTaskSettings.EMPTY
            )
        );
        TaskSettingsClusterSupport.ensureAllNodesSupportTaskSettings(model, stateWithMinTransportVersion(TransportVersion.current()));
    }

    private static OpenAiChatCompletionModel modelWithMaxTokens() {
        return OpenAiChatCompletionModel.of(
            createCompletionModel("url", "org", "api_key", "model", "user"),
            new HashMap<String, Object>(Map.of("max_tokens", 100))
        );
    }

    /**
     * A real {@link ClusterState} with mixed node versions is heavyweight to build; only the minimum transport version is relevant here.
     */
    private static ClusterState stateWithMinTransportVersion(TransportVersion version) {
        var state = mock(ClusterState.class);
        when(state.getMinTransportVersion()).thenReturn(version);
        return state;
    }
}
