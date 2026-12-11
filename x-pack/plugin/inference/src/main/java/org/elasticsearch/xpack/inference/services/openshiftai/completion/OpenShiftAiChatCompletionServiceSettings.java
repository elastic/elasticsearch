/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openshiftai.completion;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.inference.common.parser.ServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.common.parser.StatefulValue;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.openshiftai.OpenShiftAiServiceSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.common.parser.StatefulValue.applyUpdate;
import static org.elasticsearch.xpack.inference.common.parser.StringParser.validateStringIsNotNullOrEmpty;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createUri;

/**
 * Represents the settings for an OpenShift AI chat completion service.
 * The user-supplied fields are {@code url} (required, immutable), {@code model_id} (optional, immutable) and {@code rate_limit}
 * (optional, updatable).
 */
public class OpenShiftAiChatCompletionServiceSettings extends OpenShiftAiServiceSettings {
    public static final String NAME = "openshift_ai_completion_service_settings";

    private static final ObjectParser<Builder, ConfigurationParseContext> REQUEST_PARSER = createParser(false);
    private static final ObjectParser<Builder, ConfigurationParseContext> PERSISTENT_PARSER = createParser(true);

    /**
     * Creates an {@link ObjectParser} for the OpenShift AI chat completion service settings.
     *
     * @param ignoreUnknownFields whether the parser should tolerate unknown fields. This is {@code false} for request parsing (so that
     *                            unexpected fields are rejected) and {@code true} for persisted configuration (so that fields written by
     *                            other versions are tolerated).
     * @return the parser
     */
    static ObjectParser<Builder, ConfigurationParseContext> createParser(boolean ignoreUnknownFields) {
        var parser = ServiceSettingsOPBuilder.of(
            ignoreUnknownFields,
            Builder::new,
            DEFAULT_RATE_LIMIT_SETTINGS,
            Builder::setRateLimitSettings
        ).build();
        parser.declareStringOrNull(Builder::setModelId, new ParseField(MODEL_ID));
        parser.declareString(Builder::setUrl, new ParseField(URL));
        return parser;
    }

    /**
     * Creates a new instance of OpenShiftAiChatCompletionServiceSettings from a map of settings.
     *
     * @param map the map containing the service settings
     * @param context the context for parsing configuration settings
     * @return a new instance of OpenShiftAiChatCompletionServiceSettings
     */
    public static OpenShiftAiChatCompletionServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        var parser = context == ConfigurationParseContext.REQUEST ? REQUEST_PARSER : PERSISTENT_PARSER;
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, map)) {
            var builder = parser.apply(xParser, context);
            // TODO: remove once all OpenShift AI service settings are parser-based and usesParserForServiceSettings can be enabled on
            // OpenShiftAiService, which also creates embeddings and rerank models. The object parser reads the map through an XContent
            // view without consuming its entries, so the parsed fields must be removed explicitly to satisfy the caller's check that no
            // unknown settings remain in the map.
            map.remove(MODEL_ID);
            map.remove(URL);
            map.remove(RateLimitSettings.FIELD_NAME);
            return builder.build();
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
        }
    }

    /**
     * Constructs a new OpenShiftAiChatCompletionServiceSettings from a StreamInput.
     *
     * @param in the StreamInput to read from
     * @throws IOException if an I/O error occurs during reading
     */
    public OpenShiftAiChatCompletionServiceSettings(StreamInput in) throws IOException {
        super(in);
    }

    /**
     * Constructs a new OpenShiftAiChatCompletionServiceSettings.
     *
     * @param modelId the ID of the model
     * @param uri the URI of the service
     * @param rateLimitSettings the rate limit settings for the service
     */
    public OpenShiftAiChatCompletionServiceSettings(@Nullable String modelId, URI uri, @Nullable RateLimitSettings rateLimitSettings) {
        super(modelId, uri, rateLimitSettings);
    }

    /**
     * Constructs a new OpenShiftAiChatCompletionServiceSettings.
     *
     * @param modelId the ID of the model
     * @param url the URL of the OpenShift AI service
     * @param rateLimitSettings the rate limit settings for the service
     */
    public OpenShiftAiChatCompletionServiceSettings(@Nullable String modelId, String url, @Nullable RateLimitSettings rateLimitSettings) {
        super(modelId, createUri(url), rateLimitSettings);
    }

    @Override
    public OpenShiftAiChatCompletionServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
            var update = Update.PARSER.apply(xParser, null);
            // TODO: remove once all OpenShift AI service settings are parser-based and usesParserForServiceSettings can be enabled on
            // OpenShiftAiService, which also creates embeddings and rerank models. The object parser reads the map through an XContent
            // view without consuming its entries, so the parsed field must be removed explicitly to satisfy the caller's check that no
            // unknown settings remain in the map.
            serviceSettings.remove(RateLimitSettings.FIELD_NAME);
            return update.mergeInto(this);
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse OpenShift AI chat completion service settings update", e);
        }
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        OpenShiftAiChatCompletionServiceSettings that = (OpenShiftAiChatCompletionServiceSettings) o;
        return Objects.equals(modelId, that.modelId)
            && Objects.equals(uri, that.uri)
            && Objects.equals(rateLimitSettings, that.rateLimitSettings);
    }

    @Override
    public int hashCode() {
        return Objects.hash(modelId, uri, rateLimitSettings);
    }

    /**
     * Accumulates the parsed fields and assembles an {@link OpenShiftAiChatCompletionServiceSettings}, enforcing that the required
     * {@code url} field is present and a valid URI.
     */
    public static class Builder {

        private String modelId;
        private String url;
        private RateLimitSettings rateLimitSettings;

        public void setModelId(String modelId) {
            this.modelId = modelId;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public void setRateLimitSettings(RateLimitSettings rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        public OpenShiftAiChatCompletionServiceSettings build() {
            validateStringIsNotNullOrEmpty(url, URL);
            return new OpenShiftAiChatCompletionServiceSettings(modelId, createUri(url, URL), rateLimitSettings);
        }
    }

    /**
     * Parses an update request, which may only contain the mutable {@code rate_limit} field. Including any immutable field (such as
     * {@code url} or {@code model_id}) causes the strict parser to reject the request.
     */
    private static class Update {

        private static final ObjectParser<Update, Void> PARSER = UpdateServiceSettingsOPBuilder.of(
            Update::new,
            Update::setRateLimitSettings
        ).build();

        private StatefulValue<RateLimitSettings> rateLimitSettings = StatefulValue.undefined();

        private void setRateLimitSettings(StatefulValue<RateLimitSettings> rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        public OpenShiftAiChatCompletionServiceSettings mergeInto(OpenShiftAiChatCompletionServiceSettings existing) {
            return new OpenShiftAiChatCompletionServiceSettings(
                existing.modelId,
                existing.uri,
                applyUpdate(rateLimitSettings, existing.rateLimitSettings, DEFAULT_RATE_LIMIT_SETTINGS)
            );
        }
    }
}
