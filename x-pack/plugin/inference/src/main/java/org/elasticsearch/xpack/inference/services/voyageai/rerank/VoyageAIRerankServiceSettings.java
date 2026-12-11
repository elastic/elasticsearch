/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.voyageai.rerank;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.inference.common.parser.ServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.common.parser.StatefulValue;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.voyageai.VoyageAIServiceSettings;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.common.parser.StatefulValue.applyUpdate;
import static org.elasticsearch.xpack.inference.common.parser.StringParser.validateStringIsNotNullOrEmpty;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;

public class VoyageAIRerankServiceSettings extends VoyageAIServiceSettings {
    public static final String NAME = "voyageai_rerank_service_settings";

    private static final TransportVersion VOYAGE_AI_INTEGRATION_ADDED = TransportVersion.fromName("voyage_ai_integration_added");

    private static final ObjectParser<Builder, ConfigurationParseContext> REQUEST_PARSER = createParser(false);
    private static final ObjectParser<Builder, ConfigurationParseContext> PERSISTENT_PARSER = createParser(true);

    /**
     * Creates an {@link ObjectParser} for the VoyageAI rerank service settings. Unknown fields are rejected for
     * {@link ConfigurationParseContext#REQUEST} and tolerated for {@link ConfigurationParseContext#PERSISTENT} (so that fields
     * written by other versions are tolerated).
     *
     * @param ignoreUnknownFields whether unknown fields are ignored
     * @return the parser
     */
    static ObjectParser<Builder, ConfigurationParseContext> createParser(boolean ignoreUnknownFields) {
        var parser = ServiceSettingsOPBuilder.of(
            ignoreUnknownFields,
            Builder::new,
            DEFAULT_RATE_LIMIT_SETTINGS,
            Builder::setRateLimitSettings
        ).build();
        parser.declareString(Builder::setModelId, new ParseField(MODEL_ID));
        return parser;
    }

    public static VoyageAIRerankServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        var parser = context == ConfigurationParseContext.REQUEST ? REQUEST_PARSER : PERSISTENT_PARSER;
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, map)) {
            var builder = parser.apply(xParser, context);
            // TODO: remove once all VoyageAI service settings (embeddings and rerank) are parser-based and usesParserForServiceSettings
            // can be enabled on VoyageAIService. The object parser reads the map through an XContent view without consuming its entries,
            // so the parsed fields must be removed explicitly to satisfy the caller's check that no unknown settings remain in the map.
            map.remove(MODEL_ID);
            map.remove(RateLimitSettings.FIELD_NAME);
            return builder.build();
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
        }
    }

    public VoyageAIRerankServiceSettings(String modelId, @Nullable RateLimitSettings rateLimitSettings) {
        super(modelId, rateLimitSettings);
    }

    public VoyageAIRerankServiceSettings(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public VoyageAIRerankServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
            var update = Update.PARSER.apply(xParser, null);
            // TODO: remove once all VoyageAI service settings are parser-based and usesParserForServiceSettings can be enabled on
            // VoyageAIService (see fromMap). The parsed fields must be removed explicitly to satisfy the caller's check that no unknown
            // settings remain in the map.
            serviceSettings.remove(RateLimitSettings.FIELD_NAME);
            return update.mergeInto(this);
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse VoyageAI rerank service settings update", e);
        }
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        toXContentFragmentOfExposedFields(builder, params);
        builder.endObject();
        return builder;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        assert false : "should never be called when supportsVersion is used";
        return VOYAGE_AI_INTEGRATION_ADDED;
    }

    @Override
    public boolean supportsVersion(TransportVersion version) {
        return version.supports(VOYAGE_AI_INTEGRATION_ADDED);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        VoyageAIRerankServiceSettings that = (VoyageAIRerankServiceSettings) o;
        return Objects.equals(modelId(), that.modelId()) && Objects.equals(rateLimitSettings(), that.rateLimitSettings());
    }

    @Override
    public int hashCode() {
        return Objects.hash(modelId(), rateLimitSettings());
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    /**
     * Accumulates the parsed fields and assembles a {@link VoyageAIRerankServiceSettings}, enforcing that the required
     * {@code model_id} is present.
     */
    static class Builder {
        private String modelId;
        private RateLimitSettings rateLimitSettings;

        public void setModelId(String modelId) {
            this.modelId = modelId;
        }

        public void setRateLimitSettings(RateLimitSettings rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        public VoyageAIRerankServiceSettings build() {
            validateStringIsNotNullOrEmpty(modelId, MODEL_ID);
            return new VoyageAIRerankServiceSettings(modelId, rateLimitSettings);
        }
    }

    /**
     * Parses an update request, which may only contain the mutable {@code rate_limit} field. Including any immutable field (such as
     * {@code model_id}) causes the strict parser to reject the request.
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

        VoyageAIRerankServiceSettings mergeInto(VoyageAIRerankServiceSettings existing) {
            return new VoyageAIRerankServiceSettings(
                existing.modelId(),
                applyUpdate(rateLimitSettings, existing.rateLimitSettings(), DEFAULT_RATE_LIMIT_SETTINGS)
            );
        }
    }
}
