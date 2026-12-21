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
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.inference.services.openai.OpenAiTaskSettings;

import java.io.IOException;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalEnum;
import static org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields.USER_SOURCE;

public class OpenAiChatCompletionTaskSettings extends OpenAiTaskSettings<OpenAiChatCompletionTaskSettings> {

    public static final String NAME = "openai_completion_task_settings";

    private static final TransportVersion INFERENCE_API_OPENAI_HEADERS = TransportVersion.fromName("inference_api_openai_headers");
    static final TransportVersion INFERENCE_API_OPENAI_USER_SOURCE = TransportVersion.fromName("inference_api_openai_user_source");

    /**
     * Which identifier of the user making the request replaces {@link #user()}. Null means that {@link #user()} is always sent.
     */
    @Nullable
    private final OpenAiUserSource userSource;

    public OpenAiChatCompletionTaskSettings(Map<String, Object> map) {
        super(map);
        this.userSource = userSourceFromMap(map);
    }

    public OpenAiChatCompletionTaskSettings(@Nullable String user, @Nullable Map<String, String> headers) {
        this(user, headers, null);
    }

    public OpenAiChatCompletionTaskSettings(
        @Nullable String user,
        @Nullable Map<String, String> headers,
        @Nullable OpenAiUserSource userSource
    ) {
        super(user, headers);
        this.userSource = userSource;
    }

    public OpenAiChatCompletionTaskSettings(StreamInput in) throws IOException {
        super(readTaskSettingsFromStream(in));
        this.userSource = in.getTransportVersion().supports(INFERENCE_API_OPENAI_USER_SOURCE)
            ? in.readOptionalEnum(OpenAiUserSource.class)
            : null;
    }

    private static Settings readTaskSettingsFromStream(StreamInput in) throws IOException {
        var user = in.readOptionalString();

        Map<String, String> headers;

        if (in.getTransportVersion().supports(INFERENCE_API_OPENAI_HEADERS)) {
            headers = in.readOptionalImmutableMap(StreamInput::readString, StreamInput::readString);
        } else {
            headers = null;
        }

        return createSettings(user, headers);
    }

    @Nullable
    private static OpenAiUserSource userSourceFromMap(Map<String, Object> map) {
        if (map.isEmpty()) {
            return null;
        }

        var validationException = new ValidationException();
        var userSource = extractOptionalEnum(
            map,
            USER_SOURCE,
            ModelConfigurations.TASK_SETTINGS,
            OpenAiUserSource::fromString,
            EnumSet.allOf(OpenAiUserSource.class),
            validationException
        );
        validationException.throwIfValidationErrorsExist();
        return userSource;
    }

    @Nullable
    public OpenAiUserSource userSource() {
        return userSource;
    }

    /**
     * Returns settings that send {@code requestUser} as the OpenAI {@code user}. The configured {@link #user()} is kept if the request
     * didn't have one.
     */
    OpenAiChatCompletionTaskSettings withRequestUser(@Nullable String requestUser) {
        return Strings.isNullOrBlank(requestUser) ? this : new OpenAiChatCompletionTaskSettings(requestUser, headers(), userSource);
    }

    @Override
    public boolean isEmpty() {
        return super.isEmpty() && userSource == null;
    }

    @Override
    protected void writeAdditionalFields(XContentBuilder builder) throws IOException {
        if (userSource != null) {
            builder.field(USER_SOURCE, userSource.toString());
        }
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(user());
        if (out.getTransportVersion().supports(INFERENCE_API_OPENAI_HEADERS)) {
            out.writeOptionalMap(headers(), StreamOutput::writeString, StreamOutput::writeString);
        }
        if (out.getTransportVersion().supports(INFERENCE_API_OPENAI_USER_SOURCE)) {
            out.writeOptionalEnum(userSource);
        }
    }

    @Override
    public OpenAiChatCompletionTaskSettings updatedTaskSettings(Map<String, Object> newSettings) {
        var updatedSettings = super.updatedTaskSettings(newSettings);
        var updatedUserSource = userSourceFromMap(newSettings);
        return new OpenAiChatCompletionTaskSettings(
            updatedSettings.user(),
            updatedSettings.headers(),
            updatedUserSource == null ? userSource : updatedUserSource
        );
    }

    @Override
    protected OpenAiChatCompletionTaskSettings create(@Nullable String user, @Nullable Map<String, String> headers) {
        return new OpenAiChatCompletionTaskSettings(user, headers, userSource);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && Objects.equals(userSource, ((OpenAiChatCompletionTaskSettings) o).userSource);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), userSource);
    }
}
