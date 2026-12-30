/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields;
import org.elasticsearch.xpack.inference.services.openai.OpenAiTaskSettingsTests;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class OpenAiChatCompletionTaskSettingsTests extends OpenAiTaskSettingsTests<OpenAiChatCompletionTaskSettings> {

    private static final TransportVersion INFERENCE_API_OPENAI_HEADERS = TransportVersion.fromName("inference_api_openai_headers");

    @Override
    protected Writeable.Reader<OpenAiChatCompletionTaskSettings> instanceReader() {
        return OpenAiChatCompletionTaskSettings::new;
    }

    @Override
    protected OpenAiChatCompletionTaskSettings createTestInstance() {
        var base = createRandom();
        return new OpenAiChatCompletionTaskSettings(base.user(), base.headers(), randomBoolean() ? null : randomIntBetween(1, 100_000));
    }

    @Override
    protected OpenAiChatCompletionTaskSettings mutateInstanceForVersion(
        OpenAiChatCompletionTaskSettings instance,
        TransportVersion version
    ) {
        var headers = version.supports(INFERENCE_API_OPENAI_HEADERS) ? instance.headers() : null;
        var maxTokens = version.supports(OpenAiChatCompletionTaskSettings.INFERENCE_API_OPENAI_MAX_TOKENS) ? instance.maxTokens() : null;
        return new OpenAiChatCompletionTaskSettings(instance.user(), headers, maxTokens);
    }

    @Override
    protected OpenAiChatCompletionTaskSettings mutateInstance(OpenAiChatCompletionTaskSettings instance) throws IOException {
        if (randomBoolean()) {
            // change only max_tokens, so that equals/hashCode and serialization are exercised for it in isolation
            Integer newMaxTokens = instance.maxTokens() == null ? randomIntBetween(1, 100_000) : instance.maxTokens() + 1;
            return new OpenAiChatCompletionTaskSettings(instance.user(), instance.headers(), newMaxTokens);
        }

        // the inherited mutation goes through create(user, headers), which has no max_tokens, so carry it over
        var mutated = super.mutateInstance(instance);
        return new OpenAiChatCompletionTaskSettings(mutated.user(), mutated.headers(), instance.maxTokens());
    }

    /**
     * The update action skips the update when the merged model equals the existing one, so {@code max_tokens} must take part in equals.
     */
    public void testEquals_DiffersWhenOnlyMaxTokensDiffers() {
        var a = new OpenAiChatCompletionTaskSettings("user", null, 10);
        assertNotEquals(a, new OpenAiChatCompletionTaskSettings("user", null, 11));
        assertNotEquals(a, new OpenAiChatCompletionTaskSettings("user", null, null));
        assertEquals(a, new OpenAiChatCompletionTaskSettings("user", null, 10));
        assertEquals(a.hashCode(), new OpenAiChatCompletionTaskSettings("user", null, 10).hashCode());
    }

    public void testFromMap_ParsesMaxTokens() {
        var settings = new OpenAiChatCompletionTaskSettings(new HashMap<>(Map.of(OpenAiServiceFields.MAX_TOKENS, 256)));
        assertThat(settings.maxTokens(), is(256));
        assertFalse(settings.isEmpty());
    }

    public void testFromMap_MaxTokensNotSet() {
        assertThat(new OpenAiChatCompletionTaskSettings(new HashMap<>(Map.of("user", "u"))).maxTokens(), nullValue());
    }

    public void testFromMap_RejectsNonPositiveMaxTokens() {
        for (var invalid : new int[] { 0, -1 }) {
            var e = expectThrows(
                ValidationException.class,
                () -> new OpenAiChatCompletionTaskSettings(new HashMap<>(Map.of(OpenAiServiceFields.MAX_TOKENS, invalid)))
            );
            assertThat(e.getMessage(), containsString("max_tokens"));
        }
    }

    public void testUpdatedTaskSettings_OverridesMaxTokens() {
        var initial = new OpenAiChatCompletionTaskSettings("user", null, 10);
        var updated = initial.updatedTaskSettings(new HashMap<>(Map.of(OpenAiServiceFields.MAX_TOKENS, 20)));
        assertThat(updated, is(new OpenAiChatCompletionTaskSettings("user", null, 20)));
    }

    public void testUpdatedTaskSettings_KeepsMaxTokens_WhenNotProvided() {
        var initial = new OpenAiChatCompletionTaskSettings("user", null, 10);
        var updated = initial.updatedTaskSettings(new HashMap<>(Map.of("user", "other")));
        assertThat(updated, is(new OpenAiChatCompletionTaskSettings("other", null, 10)));
    }

    public void testSupportsVersion_OnlyRequiresNewVersionWhenMaxTokensIsSet() {
        var oldVersion = TransportVersion.minimumCompatible();
        assertTrue(new OpenAiChatCompletionTaskSettings("user", null, null).supportsVersion(oldVersion));
        assertFalse(new OpenAiChatCompletionTaskSettings("user", null, 5).supportsVersion(oldVersion));
        assertTrue(
            new OpenAiChatCompletionTaskSettings("user", null, 5).supportsVersion(
                OpenAiChatCompletionTaskSettings.INFERENCE_API_OPENAI_MAX_TOKENS
            )
        );
    }

    /**
     * An old transport version cannot carry the field, so it is dropped on the wire; this is why endpoint creation is guarded.
     */
    public void testSerialization_DropsMaxTokens_ForOldTransportVersion() throws IOException {
        var settings = new OpenAiChatCompletionTaskSettings("user", null, 5);
        var oldVersion = TransportVersion.minimumCompatible();
        assertFalse(oldVersion.supports(OpenAiChatCompletionTaskSettings.INFERENCE_API_OPENAI_MAX_TOKENS));
        try (var out = new BytesStreamOutput()) {
            out.setTransportVersion(oldVersion);
            settings.writeTo(out);
            var in = out.bytes().streamInput();
            in.setTransportVersion(oldVersion);
            assertThat(new OpenAiChatCompletionTaskSettings(in).maxTokens(), nullValue());
        }
    }

    @Override
    protected OpenAiChatCompletionTaskSettings create(@Nullable String user, @Nullable Map<String, String> headers) {
        return new OpenAiChatCompletionTaskSettings(user, headers);
    }

    @Override
    protected OpenAiChatCompletionTaskSettings createFromMap(@Nullable Map<String, Object> map) {
        return new OpenAiChatCompletionTaskSettings(map);
    }
}
