/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.voyageai.embeddings;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.inference.common.parser.EnumParser;
import org.elasticsearch.xpack.inference.common.parser.ServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.common.parser.StatefulValue;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.voyageai.VoyageAIServiceSettings;

import java.io.IOException;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.inference.common.parser.NumberParser.validatePositiveInteger;
import static org.elasticsearch.xpack.inference.common.parser.StatefulValue.applyUpdate;
import static org.elasticsearch.xpack.inference.common.parser.StringParser.validateStringIsNotNullOrEmpty;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS_SET_BY_USER;
import static org.elasticsearch.xpack.inference.services.ServiceFields.EMBEDDING_TYPE;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MAX_INPUT_TOKENS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.SIMILARITY;

public class VoyageAIEmbeddingsServiceSettings extends VoyageAIServiceSettings {
    public static final String NAME = "voyageai_embeddings_service_settings";

    private static final TransportVersion VOYAGE_AI_INTEGRATION_ADDED = TransportVersion.fromName("voyage_ai_integration_added");
    private static final TransportVersion VOYAGE_AI_EMBEDDING_TYPE_NON_NULLABLE = TransportVersion.fromName(
        "voyage_ai_embedding_type_non_nullable"
    );

    private static final ObjectParser<Builder, ConfigurationParseContext> REQUEST_PARSER = createParser(ConfigurationParseContext.REQUEST);
    private static final ObjectParser<Builder, ConfigurationParseContext> PERSISTENT_PARSER = createParser(
        ConfigurationParseContext.PERSISTENT
    );

    /**
     * Creates an {@link ObjectParser} for the VoyageAI embeddings service settings. Unknown fields are rejected for
     * {@link ConfigurationParseContext#REQUEST} (so that unexpected fields are reported to the user) and tolerated for
     * {@link ConfigurationParseContext#PERSISTENT} (so that fields written by other versions are tolerated). The internal
     * {@code dimensions_set_by_user} field is only declared for persistent parsing; in a request it is derived from whether
     * {@code dimensions} was supplied.
     *
     * @param context the context the parser is used in
     * @return the parser
     */
    static ObjectParser<Builder, ConfigurationParseContext> createParser(ConfigurationParseContext context) {
        var parser = ServiceSettingsOPBuilder.of(
            context == ConfigurationParseContext.PERSISTENT,
            () -> new Builder(context),
            DEFAULT_RATE_LIMIT_SETTINGS,
            Builder::setRateLimitSettings
        ).build();
        parser.declareString(Builder::setModelId, new ParseField(MODEL_ID));
        // An explicit null for an optional creation setting is treated as absent, so the setting stays unset or uses its default.
        declareNullable(
            parser,
            Builder::setEmbeddingType,
            p -> parseEmbeddingType(p.text()),
            EMBEDDING_TYPE,
            ObjectParser.ValueType.STRING_OR_NULL
        );
        declareNullable(
            parser,
            Builder::setSimilarity,
            p -> EnumParser.parseSimilarity(p.text()),
            SIMILARITY,
            ObjectParser.ValueType.STRING_OR_NULL
        );
        declareNullable(parser, Builder::setDimensions, XContentParser::intValue, DIMENSIONS, ObjectParser.ValueType.INT_OR_NULL);
        declareNullable(parser, Builder::setMaxInputTokens, XContentParser::intValue, MAX_INPUT_TOKENS, ObjectParser.ValueType.INT_OR_NULL);
        if (context == ConfigurationParseContext.PERSISTENT) {
            declareNullable(
                parser,
                Builder::setDimensionsSetByUser,
                XContentParser::booleanValue,
                DIMENSIONS_SET_BY_USER,
                ObjectParser.ValueType.BOOLEAN_OR_NULL
            );
        }
        return parser;
    }

    private static <T> void declareNullable(
        ObjectParser<Builder, ConfigurationParseContext> parser,
        BiConsumer<Builder, T> setter,
        CheckedFunction<XContentParser, T, IOException> reader,
        String field,
        ObjectParser.ValueType type
    ) {
        parser.declareField(
            setter,
            p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? null : reader.apply(p),
            new ParseField(field),
            type
        );
    }

    static VoyageAIEmbeddingType parseEmbeddingType(String value) {
        return EnumParser.parseFromStringInObjectParserContext(
            value,
            VoyageAIEmbeddingType::fromString,
            EnumSet.allOf(VoyageAIEmbeddingType.class),
            EnumSet.noneOf(VoyageAIEmbeddingType.class)
        );
    }

    public static VoyageAIEmbeddingsServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        var parser = context == ConfigurationParseContext.REQUEST ? REQUEST_PARSER : PERSISTENT_PARSER;
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, map)) {
            var builder = parser.apply(xParser, context);
            // TODO: remove once all VoyageAI service settings (embeddings and rerank) are parser-based and usesParserForServiceSettings
            // can be enabled on VoyageAIService. The object parser reads the map through an XContent view without consuming its entries,
            // so the parsed fields must be removed explicitly to satisfy the caller's check that no unknown settings remain in the map.
            map.remove(MODEL_ID);
            map.remove(RateLimitSettings.FIELD_NAME);
            map.remove(EMBEDDING_TYPE);
            map.remove(SIMILARITY);
            map.remove(DIMENSIONS);
            map.remove(MAX_INPUT_TOKENS);
            map.remove(DIMENSIONS_SET_BY_USER);
            return builder.build();
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
        }
    }

    private final VoyageAIEmbeddingType embeddingType;
    private final SimilarityMeasure similarity;
    private final Integer dimensions;
    private final Integer maxInputTokens;
    private final boolean dimensionsSetByUser;

    public VoyageAIEmbeddingsServiceSettings(
        String modelId,
        @Nullable RateLimitSettings rateLimitSettings,
        VoyageAIEmbeddingType embeddingType,
        @Nullable SimilarityMeasure similarity,
        @Nullable Integer dimensions,
        @Nullable Integer maxInputTokens,
        boolean dimensionsSetByUser
    ) {
        super(modelId, rateLimitSettings);
        this.similarity = similarity;
        this.dimensions = dimensions;
        this.maxInputTokens = maxInputTokens;
        this.embeddingType = Objects.requireNonNull(embeddingType);
        this.dimensionsSetByUser = dimensionsSetByUser;
    }

    public VoyageAIEmbeddingsServiceSettings(StreamInput in) throws IOException {
        super(in);
        this.similarity = in.readOptionalEnum(SimilarityMeasure.class);
        this.dimensions = in.readOptionalVInt();
        this.maxInputTokens = in.readOptionalVInt();
        if (VOYAGE_AI_EMBEDDING_TYPE_NON_NULLABLE.supports(in.getTransportVersion())) {
            this.embeddingType = in.readEnum(VoyageAIEmbeddingType.class);
        } else {
            this.embeddingType = Objects.requireNonNullElse(in.readOptionalEnum(VoyageAIEmbeddingType.class), VoyageAIEmbeddingType.FLOAT);
        }
        this.dimensionsSetByUser = in.readBoolean();
    }

    @Override
    public SimilarityMeasure similarity() {
        return similarity;
    }

    @Override
    public Integer dimensions() {
        return dimensions;
    }

    public Integer maxInputTokens() {
        return maxInputTokens;
    }

    @Override
    public VoyageAIEmbeddingsServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
            var update = Update.PARSER.apply(xParser, null);
            // TODO: remove once all VoyageAI service settings are parser-based and usesParserForServiceSettings can be enabled on
            // VoyageAIService (see fromMap). The parsed fields must be removed explicitly to satisfy the caller's check that no unknown
            // settings remain in the map.
            serviceSettings.remove(RateLimitSettings.FIELD_NAME);
            serviceSettings.remove(MAX_INPUT_TOKENS);
            return update.mergeInto(this);
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse VoyageAI embeddings service settings update", e);
        }
    }

    public VoyageAIEmbeddingType embeddingType() {
        return embeddingType;
    }

    @Override
    public DenseVectorFieldMapper.ElementType elementType() {
        return embeddingType.toElementType();
    }

    @Override
    public Boolean dimensionsSetByUser() {
        return this.dimensionsSetByUser;
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        toXContentFragmentOfExposedFields(builder, params);
        builder.field(DIMENSIONS_SET_BY_USER, dimensionsSetByUser);
        builder.endObject();
        return builder;
    }

    @Override
    protected XContentBuilder toXContentFragmentOfExposedFields(XContentBuilder builder, Params params) throws IOException {
        super.toXContentFragmentOfExposedFields(builder, params);
        if (similarity != null) {
            builder.field(SIMILARITY, similarity);
        }
        if (dimensions != null) {
            builder.field(DIMENSIONS, dimensions);
        }
        if (maxInputTokens != null) {
            builder.field(MAX_INPUT_TOKENS, maxInputTokens);
        }
        builder.field(ServiceFields.EMBEDDING_TYPE, embeddingType);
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
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeOptionalEnum(similarity);
        out.writeOptionalVInt(dimensions);
        out.writeOptionalVInt(maxInputTokens);
        if (VOYAGE_AI_EMBEDDING_TYPE_NON_NULLABLE.supports(out.getTransportVersion())) {
            out.writeEnum(embeddingType);
        } else {
            out.writeOptionalEnum(embeddingType);
        }
        out.writeBoolean(dimensionsSetByUser);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        VoyageAIEmbeddingsServiceSettings that = (VoyageAIEmbeddingsServiceSettings) o;
        return Objects.equals(modelId(), that.modelId())
            && Objects.equals(rateLimitSettings(), that.rateLimitSettings())
            && Objects.equals(similarity, that.similarity)
            && Objects.equals(dimensions, that.dimensions)
            && Objects.equals(maxInputTokens, that.maxInputTokens)
            && Objects.equals(embeddingType, that.embeddingType)
            && Objects.equals(dimensionsSetByUser, that.dimensionsSetByUser);
    }

    @Override
    public int hashCode() {
        return Objects.hash(modelId(), rateLimitSettings(), similarity, dimensions, maxInputTokens, embeddingType, dimensionsSetByUser);
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    /**
     * Accumulates the parsed fields and assembles a {@link VoyageAIEmbeddingsServiceSettings}, enforcing that the required
     * {@code model_id} is present and that {@code dimensions} and {@code max_input_tokens} are positive. The
     * {@link ConfigurationParseContext} is captured so that {@code dimensions_set_by_user} can be resolved at build time.
     */
    static class Builder {
        private final ConfigurationParseContext context;
        private String modelId;
        private RateLimitSettings rateLimitSettings;
        private VoyageAIEmbeddingType embeddingType;
        private SimilarityMeasure similarity;
        private Integer dimensions;
        private Integer maxInputTokens;
        private Boolean dimensionsSetByUser;

        Builder(ConfigurationParseContext context) {
            this.context = Objects.requireNonNull(context);
        }

        public void setModelId(String modelId) {
            this.modelId = modelId;
        }

        public void setRateLimitSettings(RateLimitSettings rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        public void setEmbeddingType(VoyageAIEmbeddingType embeddingType) {
            this.embeddingType = embeddingType;
        }

        public void setSimilarity(SimilarityMeasure similarity) {
            this.similarity = similarity;
        }

        public void setDimensions(Integer dimensions) {
            validatePositiveInteger(dimensions, DIMENSIONS);
            this.dimensions = dimensions;
        }

        public void setMaxInputTokens(Integer maxInputTokens) {
            validatePositiveInteger(maxInputTokens, MAX_INPUT_TOKENS);
            this.maxInputTokens = maxInputTokens;
        }

        public void setDimensionsSetByUser(@Nullable Boolean dimensionsSetByUser) {
            this.dimensionsSetByUser = dimensionsSetByUser;
        }

        public VoyageAIEmbeddingsServiceSettings build() {
            validateStringIsNotNullOrEmpty(modelId, MODEL_ID);
            // In a request the flag is derived from whether dimensions were provided; in a persisted config it is read back from the
            // stored value, defaulting to false when absent.
            var resolvedDimensionsSetByUser = context == ConfigurationParseContext.PERSISTENT
                ? Boolean.TRUE.equals(dimensionsSetByUser)
                : dimensions != null;
            return new VoyageAIEmbeddingsServiceSettings(
                modelId,
                rateLimitSettings,
                Objects.requireNonNullElse(embeddingType, VoyageAIEmbeddingType.FLOAT),
                similarity,
                dimensions,
                maxInputTokens,
                resolvedDimensionsSetByUser
            );
        }
    }

    /**
     * Parses an update request, which may only contain the mutable {@code max_input_tokens} and {@code rate_limit} fields. Including any
     * immutable field (such as {@code model_id}, {@code embedding_type}, {@code similarity} or {@code dimensions}) causes the strict
     * parser to reject the request.
     */
    private static class Update {

        private static final ObjectParser<Update, Void> PARSER = createUpdateParser();

        private static ObjectParser<Update, Void> createUpdateParser() {
            var parser = UpdateServiceSettingsOPBuilder.of(Update::new, Update::setRateLimitSettings).build();
            StatefulValue.declareNullable(parser, (update, value) -> update.maxInputTokens = value, p -> {
                Integer value = p.intValue();
                validatePositiveInteger(value, MAX_INPUT_TOKENS);
                return value;
            }, new ParseField(MAX_INPUT_TOKENS), ObjectParser.ValueType.INT_OR_NULL);
            return parser;
        }

        private StatefulValue<RateLimitSettings> rateLimitSettings = StatefulValue.undefined();
        private StatefulValue<Integer> maxInputTokens = StatefulValue.undefined();

        private void setRateLimitSettings(StatefulValue<RateLimitSettings> rateLimitSettings) {
            this.rateLimitSettings = rateLimitSettings;
        }

        VoyageAIEmbeddingsServiceSettings mergeInto(VoyageAIEmbeddingsServiceSettings existing) {
            return new VoyageAIEmbeddingsServiceSettings(
                existing.modelId(),
                applyUpdate(rateLimitSettings, existing.rateLimitSettings(), DEFAULT_RATE_LIMIT_SETTINGS),
                existing.embeddingType,
                existing.similarity,
                existing.dimensions,
                applyUpdate(maxInputTokens, existing.maxInputTokens),
                existing.dimensionsSetByUser
            );
        }
    }
}
