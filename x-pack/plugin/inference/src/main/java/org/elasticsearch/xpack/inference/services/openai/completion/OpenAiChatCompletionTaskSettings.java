/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.inference.services.TaskSettingsRequiringTransportVersion;
import org.elasticsearch.xpack.inference.services.openai.OpenAiTaskSettings;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalPositiveInteger;
import static org.elasticsearch.xpack.inference.services.SettingsScope.TASK_SETTINGS;
import static org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields.MAX_TOKENS;

/**
 * Task settings for OpenAI chat completion endpoints.
 * <p>
 * In addition to {@code user} and {@code headers}, an endpoint can define a default {@code max_tokens} that is sent to the
 * (OpenAI compatible) model. A {@code max_tokens} passed in the unified completion request itself takes precedence.
 */
public class OpenAiChatCompletionTaskSettings extends OpenAiTaskSettings<OpenAiChatCompletionTaskSettings>
    implements
        TaskSettingsRequiringTransportVersion {

    public static final String NAME = "openai_completion_task_settings";

    private static final TransportVersion INFERENCE_API_OPENAI_HEADERS = TransportVersion.fromName("inference_api_openai_headers");

    public static final TransportVersion INFERENCE_API_OPENAI_MAX_TOKENS = TransportVersion.fromName("inference_api_openai_max_tokens");

    @Nullable
    private final Integer maxTokens;

    public OpenAiChatCompletionTaskSettings(Map<String, Object> map) {
        super(map);
        if (map.isEmpty()) {
            // callers may pass an immutable empty map, and extracting from it would attempt a removal
            this.maxTokens = null;
            return;
        }
        var validationException = new ValidationException();
        this.maxTokens = extractOptionalPositiveInteger(map, MAX_TOKENS, TASK_SETTINGS, validationException);
        validationException.throwIfValidationErrorsExist();
    }

    public OpenAiChatCompletionTaskSettings(@Nullable String user, @Nullable Map<String, String> headers) {
        this(user, headers, null);
    }

    public OpenAiChatCompletionTaskSettings(@Nullable String user, @Nullable Map<String, String> headers, @Nullable Integer maxTokens) {
        super(user, headers);
        this.maxTokens = maxTokens;
    }

    public OpenAiChatCompletionTaskSettings(StreamInput in) throws IOException {
        this(readFields(in));
    }

    private OpenAiChatCompletionTaskSettings(StreamFields fields) {
        super(createSettings(fields.user(), fields.headers()));
        this.maxTokens = fields.maxTokens();
    }

    private record StreamFields(@Nullable String user, @Nullable Map<String, String> headers, @Nullable Integer maxTokens) {}

    private static StreamFields readFields(StreamInput in) throws IOException {
        var user = in.readOptionalString();

        Map<String, String> headers = null;
        if (in.getTransportVersion().supports(INFERENCE_API_OPENAI_HEADERS)) {
            headers = in.readOptionalImmutableMap(StreamInput::readString, StreamInput::readString);
        }

        Integer maxTokens = null;
        if (in.getTransportVersion().supports(INFERENCE_API_OPENAI_MAX_TOKENS)) {
            maxTokens = in.readOptionalVInt();
        }

        return new StreamFields(user, headers, maxTokens);
    }

    @Nullable
    public Integer maxTokens() {
        return maxTokens;
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    /**
     * Nodes that do not know about {@code max_tokens} would silently drop it when reading this object, so an endpoint that sets it must
     * only be created or updated once every node in the cluster supports it.
     */
    @Override
    public TransportVersion requiredTransportVersion() {
        return maxTokens == null ? TransportVersion.minimumCompatible() : INFERENCE_API_OPENAI_MAX_TOKENS;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(user());
        if (out.getTransportVersion().supports(INFERENCE_API_OPENAI_HEADERS)) {
            out.writeOptionalMap(headers(), StreamOutput::writeString, StreamOutput::writeString);
        }
        if (out.getTransportVersion().supports(INFERENCE_API_OPENAI_MAX_TOKENS)) {
            out.writeOptionalVInt(maxTokens);
        }
    }

    @Override
    public boolean isEmpty() {
        return super.isEmpty() && maxTokens == null;
    }

    @Override
    protected void addAdditionalFields(XContentBuilder builder) throws IOException {
        if (maxTokens != null) {
            builder.field(MAX_TOKENS, maxTokens);
        }
    }

    @Override
    public OpenAiChatCompletionTaskSettings updatedTaskSettings(Map<String, Object> newSettings) {
        var updated = new OpenAiChatCompletionTaskSettings(newSettings);
        return new OpenAiChatCompletionTaskSettings(
            updated.user() == null ? user() : updated.user(),
            updated.headers() == null ? headers() : updated.headers(),
            updated.maxTokens() == null ? maxTokens : updated.maxTokens()
        );
    }

    @Override
    protected OpenAiChatCompletionTaskSettings create(@Nullable String user, @Nullable Map<String, String> headers) {
        return new OpenAiChatCompletionTaskSettings(user, headers, maxTokens);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && Objects.equals(maxTokens, ((OpenAiChatCompletionTaskSettings) o).maxTokens);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), maxTokens);
    }
}
