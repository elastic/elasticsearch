/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields;
import org.elasticsearch.xpack.inference.services.openai.OpenAiTaskSettingsTests;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.openai.completion.OpenAiChatCompletionTaskSettings.INFERENCE_API_OPENAI_USER_SOURCE;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

public class OpenAiChatCompletionTaskSettingsTests extends OpenAiTaskSettingsTests<OpenAiChatCompletionTaskSettings> {

    private static final TransportVersion INFERENCE_API_OPENAI_HEADERS = TransportVersion.fromName("inference_api_openai_headers");

    private static OpenAiUserSource randomUserSource() {
        return randomBoolean() ? null : randomFrom(OpenAiUserSource.values());
    }

    @Override
    protected Writeable.Reader<OpenAiChatCompletionTaskSettings> instanceReader() {
        return OpenAiChatCompletionTaskSettings::new;
    }

    @Override
    protected OpenAiChatCompletionTaskSettings createTestInstance() {
        var settings = createRandom();
        return new OpenAiChatCompletionTaskSettings(settings.user(), settings.headers(), randomUserSource());
    }

    @Override
    protected OpenAiChatCompletionTaskSettings mutateInstance(OpenAiChatCompletionTaskSettings instance) throws IOException {
        if (randomBoolean()) {
            var userSource = randomValueOtherThan(instance.userSource(), OpenAiChatCompletionTaskSettingsTests::randomUserSource);
            return new OpenAiChatCompletionTaskSettings(instance.user(), instance.headers(), userSource);
        }
        var mutated = super.mutateInstance(instance);
        return new OpenAiChatCompletionTaskSettings(mutated.user(), mutated.headers(), instance.userSource());
    }

    @Override
    protected OpenAiChatCompletionTaskSettings mutateInstanceForVersion(
        OpenAiChatCompletionTaskSettings instance,
        TransportVersion version
    ) {
        return new OpenAiChatCompletionTaskSettings(
            instance.user(),
            version.supports(INFERENCE_API_OPENAI_HEADERS) ? instance.headers() : null,
            version.supports(INFERENCE_API_OPENAI_USER_SOURCE) ? instance.userSource() : null
        );
    }

    @Override
    protected OpenAiChatCompletionTaskSettings create(@Nullable String user, @Nullable Map<String, String> headers) {
        return new OpenAiChatCompletionTaskSettings(user, headers);
    }

    @Override
    protected OpenAiChatCompletionTaskSettings createFromMap(@Nullable Map<String, Object> map) {
        return new OpenAiChatCompletionTaskSettings(map);
    }

    public void testFromMap_ParsesUserSource() {
        for (var userSource : OpenAiUserSource.values()) {
            var map = new HashMap<String, Object>(
                Map.of(OpenAiServiceFields.USER, "user", OpenAiServiceFields.USER_SOURCE, userSource.toString())
            );

            assertThat(createFromMap(map), is(new OpenAiChatCompletionTaskSettings("user", null, userSource)));
            assertTrue(map.isEmpty());
        }
    }

    public void testFromMap_ThrowsWhenUserSourceIsUnknown() {
        var exception = expectThrows(
            ValidationException.class,
            () -> createFromMap(new HashMap<>(Map.of(OpenAiServiceFields.USER_SOURCE, "full_name")))
        );

        assertThat(
            exception.getMessage(),
            containsString("Invalid value [full_name] received. [user_source] must be one of [email, profile_id, username]")
        );
    }

    public void testIsEmpty_UserSource() {
        assertFalse(new OpenAiChatCompletionTaskSettings(null, null, randomFrom(OpenAiUserSource.values())).isEmpty());
    }

    public void testToXContent_WritesUserSource() {
        assertThat(
            Strings.toString(new OpenAiChatCompletionTaskSettings("user", null, OpenAiUserSource.PROFILE_ID)),
            is("{\"user\":\"user\",\"user_source\":\"profile_id\"}")
        );
    }

    public void testUpdatedTaskSettings_UserSource() {
        var settings = new OpenAiChatCompletionTaskSettings("user", null, OpenAiUserSource.USERNAME);

        assertThat(
            settings.updatedTaskSettings(new HashMap<>(Map.of(OpenAiServiceFields.USER, "user2"))),
            is(new OpenAiChatCompletionTaskSettings("user2", null, OpenAiUserSource.USERNAME))
        );
        assertThat(
            settings.updatedTaskSettings(new HashMap<>(Map.of(OpenAiServiceFields.USER_SOURCE, "email"))),
            is(new OpenAiChatCompletionTaskSettings("user", null, OpenAiUserSource.EMAIL))
        );
    }

    public void testWithRequestUser() {
        var headers = Map.of("key", "value");
        var settings = new OpenAiChatCompletionTaskSettings("user", headers, OpenAiUserSource.EMAIL);

        assertThat(
            settings.withRequestUser("alice@example.com"),
            is(new OpenAiChatCompletionTaskSettings("alice@example.com", headers, OpenAiUserSource.EMAIL))
        );
        assertThat(settings.withRequestUser(null), sameInstance(settings));
        assertThat(settings.withRequestUser(" "), sameInstance(settings));
    }
}
