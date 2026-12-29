/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.openai.OpenAiApiType;
import org.elasticsearch.xpack.inference.services.openai.OpenAiOAuth2Settings;
import org.elasticsearch.xpack.inference.services.openai.OpenAiServiceSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.io.IOException;
import java.net.URI;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.common.oauth2.OAuth2Settings.WAIT_FOR_UPGRADE_TO_COMPLETE_ERROR_MESSAGE;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MAX_INPUT_TOKENS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createOptionalUri;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalEnum;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalPositiveInteger;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalString;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractOptionalUri;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.extractRequiredString;
import static org.elasticsearch.xpack.inference.services.SettingsScope.SERVICE_SETTINGS;
import static org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields.API_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.OpenAiServiceFields.ORGANIZATION;

/**
 * Defines the service settings for interacting with OpenAI's chat completion models.
 */
public class OpenAiChatCompletionServiceSettings extends OpenAiServiceSettings {

    public static final String NAME = "openai_completion_service_settings";

    // The rate limit for usage tier 1 is 500 request per minute for most of the completion models
    // To find this information you need to access your account's limits https://platform.openai.com/account/limits
    // 500 requests per minute
    public static final RateLimitSettings DEFAULT_RATE_LIMIT_SETTINGS = new RateLimitSettings(500);

    public static final TransportVersion OPENAI_RESPONSES_API_TYPE = TransportVersion.fromName("openai_responses_api_type");
    public static final String RESPONSES_API_TYPE_UPGRADE_ERROR_MESSAGE = "Cannot send ["
        + API_TYPE
        + "] ["
        + OpenAiApiType.RESPONSES
        + "] to an older node. Please wait until all nodes are upgraded before using the Responses API.";

    public static OpenAiChatCompletionServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        var validationException = new ValidationException();

        var modelId = extractRequiredString(map, MODEL_ID, SERVICE_SETTINGS, validationException);
        var organizationId = extractOptionalString(map, ORGANIZATION, SERVICE_SETTINGS, validationException);
        var uri = extractOptionalUri(map, URL, validationException);
        var maxInputTokens = extractOptionalPositiveInteger(map, MAX_INPUT_TOKENS, SERVICE_SETTINGS, validationException);
        var rateLimitSettings = RateLimitSettings.of(map, DEFAULT_RATE_LIMIT_SETTINGS, validationException, context);
        var apiType = extractOptionalEnum(
            map,
            API_TYPE,
            SERVICE_SETTINGS,
            OpenAiApiType::fromString,
            EnumSet.allOf(OpenAiApiType.class),
            validationException
        );
        var commonSettings = parseCommonSettings(map, validationException);

        validationException.throwIfValidationErrorsExist();

        return new OpenAiChatCompletionServiceSettings(
            modelId,
            uri,
            organizationId,
            maxInputTokens,
            rateLimitSettings,
            commonSettings.oAuth2Settings(),
            apiType
        );
    }

    @Override
    public OpenAiChatCompletionServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
        var validationException = new ValidationException();

        var extractedOrganizationId = extractOptionalString(serviceSettings, ORGANIZATION, SERVICE_SETTINGS, validationException);
        var extractedMaxInputTokens = extractOptionalPositiveInteger(
            serviceSettings,
            MAX_INPUT_TOKENS,
            SERVICE_SETTINGS,
            validationException
        );
        var extractedRateLimitSettings = RateLimitSettings.of(
            serviceSettings,
            rateLimitSettings,
            validationException,
            ConfigurationParseContext.REQUEST
        );

        var commonSettings = updateCommonSettings(serviceSettings, validationException);

        validationException.throwIfValidationErrorsExist();

        return new OpenAiChatCompletionServiceSettings(
            modelId,
            uri,
            extractedOrganizationId != null ? extractedOrganizationId : organizationId,
            extractedMaxInputTokens != null ? extractedMaxInputTokens : maxInputTokens,
            extractedRateLimitSettings,
            commonSettings.oAuth2Settings(),
            apiType
        );
    }

    private final String modelId;
    private final URI uri;
    private final String organizationId;
    private final Integer maxInputTokens;
    private final RateLimitSettings rateLimitSettings;
    // Null when the endpoint was created without an api_type, which means CHAT. Kept null rather than defaulted so stored
    // configurations and GET responses of existing endpoints do not change.
    @Nullable
    private final OpenAiApiType apiType;

    public OpenAiChatCompletionServiceSettings(
        String modelId,
        @Nullable URI uri,
        @Nullable String organizationId,
        @Nullable Integer maxInputTokens,
        @Nullable RateLimitSettings ratelimitSettings
    ) {
        this(modelId, uri, organizationId, maxInputTokens, ratelimitSettings, null);
    }

    public OpenAiChatCompletionServiceSettings(
        String modelId,
        @Nullable URI uri,
        @Nullable String organizationId,
        @Nullable Integer maxInputTokens,
        @Nullable RateLimitSettings ratelimitSettings,
        @Nullable OpenAiOAuth2Settings oAuth2Settings
    ) {
        this(modelId, uri, organizationId, maxInputTokens, ratelimitSettings, oAuth2Settings, null);
    }

    public OpenAiChatCompletionServiceSettings(
        String modelId,
        @Nullable URI uri,
        @Nullable String organizationId,
        @Nullable Integer maxInputTokens,
        @Nullable RateLimitSettings ratelimitSettings,
        @Nullable OpenAiOAuth2Settings oAuth2Settings,
        @Nullable OpenAiApiType apiType
    ) {
        super(oAuth2Settings);
        this.modelId = modelId;
        this.uri = uri;
        this.organizationId = organizationId;
        this.maxInputTokens = maxInputTokens;
        this.rateLimitSettings = Objects.requireNonNullElse(ratelimitSettings, DEFAULT_RATE_LIMIT_SETTINGS);
        this.apiType = apiType;
    }

    OpenAiChatCompletionServiceSettings(
        String modelId,
        @Nullable String uri,
        @Nullable String organizationId,
        @Nullable Integer maxInputTokens,
        @Nullable RateLimitSettings rateLimitSettings
    ) {
        this(modelId, createOptionalUri(uri), organizationId, maxInputTokens, rateLimitSettings, null);
    }

    public OpenAiChatCompletionServiceSettings(StreamInput in) throws IOException {
        this(
            in.readString(),
            createOptionalUri(in.readOptionalString()),
            in.readOptionalString(),
            in.readOptionalVInt(),
            new RateLimitSettings(in),
            in.getTransportVersion().supports(OpenAiOAuth2Settings.OPENAI_OAUTH2_SETTINGS)
                ? in.readOptionalWriteable(OpenAiOAuth2Settings::new)
                : null,
            in.getTransportVersion().supports(OPENAI_RESPONSES_API_TYPE) ? in.readOptionalEnum(OpenAiApiType.class) : null
        );
    }

    @Override
    public RateLimitSettings rateLimitSettings() {
        return rateLimitSettings;
    }

    @Override
    public String modelId() {
        return modelId;
    }

    @Override
    public URI uri() {
        return uri;
    }

    @Override
    public String organizationId() {
        return organizationId;
    }

    public Integer maxInputTokens() {
        return maxInputTokens;
    }

    /**
     * The API surface requests are sent to, {@link OpenAiApiType#CHAT} unless the endpoint set one.
     */
    public OpenAiApiType apiType() {
        return apiType == null ? OpenAiApiType.CHAT : apiType;
    }

    /**
     * The {@code api_type} the endpoint was created with, or null when it was not set.
     */
    @Nullable
    public OpenAiApiType configuredApiType() {
        return apiType;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();

        toXContentFragmentOfExposedFields(builder, params);

        builder.endObject();
        return builder;
    }

    @Override
    protected XContentBuilder toXContentFragmentOfExposedFields(XContentBuilder builder, Params params) throws IOException {
        super.toXContentFragmentOfExposedFields(builder, params);
        builder.field(MODEL_ID, modelId);
        if (uri != null) {
            builder.field(URL, uri.toString());
        }
        if (organizationId != null) {
            builder.field(ORGANIZATION, organizationId);
        }
        if (maxInputTokens != null) {
            builder.field(MAX_INPUT_TOKENS, maxInputTokens);
        }
        rateLimitSettings.toXContent(builder, params);
        if (apiType != null) {
            builder.field(API_TYPE, apiType);
        }
        return builder;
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
        out.writeString(modelId);
        out.writeOptionalString(uri != null ? uri.toString() : null);
        out.writeOptionalString(organizationId);
        out.writeOptionalVInt(maxInputTokens);
        rateLimitSettings.writeTo(out);
        if (out.getTransportVersion().supports(OpenAiOAuth2Settings.OPENAI_OAUTH2_SETTINGS)) {
            out.writeOptionalWriteable(oAuth2Settings);
        } else if (oAuth2Settings != null) {
            throw new ElasticsearchStatusException(WAIT_FOR_UPGRADE_TO_COMPLETE_ERROR_MESSAGE, RestStatus.BAD_REQUEST);
        }
        if (out.getTransportVersion().supports(OPENAI_RESPONSES_API_TYPE)) {
            out.writeOptionalEnum(apiType);
        } else if (apiType == OpenAiApiType.RESPONSES) {
            // An older node would send this endpoint's requests to Chat Completions.
            throw new ElasticsearchStatusException(RESPONSES_API_TYPE_UPGRADE_ERROR_MESSAGE, RestStatus.BAD_REQUEST);
        }
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) return true;
        if (super.equals(object) == false) return false;
        OpenAiChatCompletionServiceSettings that = (OpenAiChatCompletionServiceSettings) object;
        return Objects.equals(modelId, that.modelId)
            && Objects.equals(uri, that.uri)
            && Objects.equals(organizationId, that.organizationId)
            && Objects.equals(maxInputTokens, that.maxInputTokens)
            && Objects.equals(rateLimitSettings, that.rateLimitSettings)
            && Objects.equals(apiType, that.apiType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), modelId, uri, organizationId, maxInputTokens, rateLimitSettings, apiType);
    }
}
