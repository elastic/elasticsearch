/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ServiceSettings;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.inference.common.parser.ServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.common.parser.StatefulValue;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.settings.FilteredXContentObject;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.inference.common.parser.StatefulValue.applyUpdate;
import static org.elasticsearch.xpack.inference.common.parser.StringParser.validateStringIsNotNullOrEmpty;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createUri;
import static org.elasticsearch.xpack.inference.services.jinaai.JinaAIService.JINA_AI_CUSTOM_URL_SUPPORT_ADDED;
import static org.elasticsearch.xpack.inference.services.jinaai.JinaAIService.JINA_AI_EMBEDDING_REFACTOR;

/**
 * Abstract base for all JinaAI task-specific service settings. Holds the fields shared across every JinaAI task (model identity, an
 * optional custom endpoint url and rate limiting) together with the parsing, serialization, and update machinery that would otherwise
 * be duplicated. Task-specific subclasses contribute only their own additional fields.
 */
public abstract class JinaAIServiceSettings extends FilteredXContentObject implements ServiceSettings {

    // See https://jina.ai/contact-sales/#rate-limit
    public static final RateLimitSettings DEFAULT_RATE_LIMIT_SETTINGS = new RateLimitSettings(2_000);

    /**
     * Builds an {@link ObjectParser} for JinaAI service settings, wiring the common fields (model_id, url, rate_limit) and the
     * {@code api_key} no-op.
     */
    public static <B extends Builder<? extends JinaAIServiceSettings>> ObjectParser<B, ConfigurationParseContext> buildCommonParser(
        boolean ignoreUnknownFields,
        ConfigurationParseContext context,
        Supplier<B> builderSupplier
    ) {
        var parser = ServiceSettingsOPBuilder.of(
            ignoreUnknownFields,
            builderSupplier,
            DEFAULT_RATE_LIMIT_SETTINGS,
            Builder::setRateLimitSettings
        ).build();
        parser.declareString(Builder::setModelId, new ParseField(MODEL_ID));
        parser.declareString(Builder::setUrl, new ParseField(URL));
        return parser;
    }

    /**
     * Builds an {@link ObjectParser} for JinaAI update requests, wiring the {@code rate_limit} tri-state field and the
     * {@code api_key} no-op. Immutable fields (such as {@code model_id} and {@code url}) are intentionally not declared so that a strict
     * update parser rejects attempts to change them.
     */
    public static <U extends CommonUpdate> ObjectParser<U, Void> buildCommonUpdateParser(Supplier<U> updateSupplier) {
        return UpdateServiceSettingsOPBuilder.of(updateSupplier, CommonUpdate::setRateLimitSettings).build();
    }

    private final String modelId;
    @Nullable
    private final URI url;
    private final RateLimitSettings rateLimitSettings;

    protected JinaAIServiceSettings(String modelId, @Nullable URI url, @Nullable RateLimitSettings rateLimitSettings) {
        this.modelId = Objects.requireNonNull(modelId);
        this.url = url;
        this.rateLimitSettings = Objects.requireNonNullElse(rateLimitSettings, DEFAULT_RATE_LIMIT_SETTINGS);
    }

    protected JinaAIServiceSettings(StreamInput in) throws IOException {
        if (in.getTransportVersion().supports(JINA_AI_EMBEDDING_REFACTOR) == false) {
            // Before the refactor the url was serialized here. This slot is left unused; the url is serialized after the rate limit
            // settings for versions that support JINA_AI_CUSTOM_URL_SUPPORT_ADDED.
            in.readOptionalString();
            // ModelID was incorrectly being serialized as optional
            modelId = in.readOptionalString();
        } else {
            modelId = in.readString();
        }
        rateLimitSettings = new RateLimitSettings(in);
        if (in.getTransportVersion().supports(JINA_AI_CUSTOM_URL_SUPPORT_ADDED)) {
            var urlString = in.readOptionalString();
            url = urlString != null ? createUri(urlString) : null;
        } else {
            url = null;
        }
    }

    @Override
    public String modelId() {
        return modelId;
    }

    /**
     * The full endpoint URL to send requests to, overriding the default JinaAI endpoint for the task. Allows pointing the service at a
     * self-hosted server that implements the JinaAI API.
     *
     * @return the custom URL, or {@code null} if the default JinaAI endpoint should be used
     */
    @Nullable
    public URI url() {
        return url;
    }

    public RateLimitSettings rateLimitSettings() {
        return rateLimitSettings;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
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
        builder.field(MODEL_ID, modelId);
        if (url != null) {
            builder.field(URL, url.toString());
        }
        rateLimitSettings.toXContent(builder, params);
        return builder;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(JINA_AI_EMBEDDING_REFACTOR) == false) {
            // Before the refactor the url was serialized here. This slot is left unused; the url is serialized after the rate limit
            // settings for versions that support JINA_AI_CUSTOM_URL_SUPPORT_ADDED.
            out.writeOptionalString(null);
            // ModelID was incorrectly being serialized as optional
            out.writeOptionalString(modelId);
        } else {
            out.writeString(modelId);
        }
        rateLimitSettings.writeTo(out);
        if (out.getTransportVersion().supports(JINA_AI_CUSTOM_URL_SUPPORT_ADDED)) {
            out.writeOptionalString(url != null ? url.toString() : null);
        }
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        JinaAIServiceSettings that = (JinaAIServiceSettings) o;
        return Objects.equals(modelId, that.modelId)
            && Objects.equals(url, that.url)
            && Objects.equals(rateLimitSettings, that.rateLimitSettings);
    }

    @Override
    public int hashCode() {
        return Objects.hash(modelId, url, rateLimitSettings);
    }

    /**
     * Accumulates the parsed common fields and assembles a {@link JinaAIServiceSettings}, enforcing that the required {@code model_id}
     * field is present. Task-specific builders extend this and contribute their own fields. The {@link ConfigurationParseContext} is
     * captured so subclasses can resolve context-dependent fields at build time.
     *
     * @param <T> the task-specific settings type produced by {@link #build(String, URI, RateLimitSettings)}
     */
    public abstract static class Builder<T extends JinaAIServiceSettings> {

        protected final ConfigurationParseContext context;

        private String modelId;
        @Nullable
        private URI url;
        protected RateLimitSettings rateLimitSettings;

        protected Builder(ConfigurationParseContext context) {
            this.context = Objects.requireNonNull(context);
        }

        public void setModelId(String modelId) {
            this.modelId = modelId;
        }

        /**
         * Only the syntax of the url is checked. Releases that accepted {@code url} before it was removed validated it the same way, so
         * anything stricter could fail to parse an endpoint persisted by one of them.
         */
        public void setUrl(String url) {
            this.url = createUri(url, URL);
        }

        public void setRateLimitSettings(RateLimitSettings rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        protected abstract T build(String modelId, @Nullable URI url, RateLimitSettings rateLimitSettings);

        public final T build() {
            validateStringIsNotNullOrEmpty(modelId, MODEL_ID);
            return build(modelId, url, rateLimitSettings);
        }
    }

    /**
     * Creates a task-specific settings instance from a map of settings using the given parser.
     *
     * @param map     the map to parse
     * @param context the context in which the parsing is done
     * @param parser  the parser to use for parsing the settings
     * @return the created settings instance
     */
    public static <T extends JinaAIServiceSettings> T fromMap(
        Map<String, Object> map,
        ConfigurationParseContext context,
        ObjectParser<? extends Builder<T>, ConfigurationParseContext> parser
    ) {
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, map)) {
            return parser.apply(xParser, context).build();
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
        }
    }

    /**
     * Common fields parsed from an update request. Because settings are immutable, each subclass builds the new instance itself,
     * calling {@link #mergedRateLimitSettings(JinaAIServiceSettings)} to resolve the shared fields.
     */
    public static class CommonUpdate {

        protected StatefulValue<RateLimitSettings> rateLimitSettings = StatefulValue.undefined();

        protected void setRateLimitSettings(StatefulValue<RateLimitSettings> rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        /**
         * Resolves the rate limit settings to use after applying the update following the tri-state convention: an omitted field keeps
         * the current value, an explicit null resets the field to the default rate limit, and a present value replaces the current one.
         */
        protected RateLimitSettings mergedRateLimitSettings(JinaAIServiceSettings existing) {
            return applyUpdate(rateLimitSettings, existing.rateLimitSettings(), DEFAULT_RATE_LIMIT_SETTINGS);
        }
    }
}
