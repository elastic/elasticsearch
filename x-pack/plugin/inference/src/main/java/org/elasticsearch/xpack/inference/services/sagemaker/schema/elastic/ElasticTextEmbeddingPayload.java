/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.schema.elastic;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.sagemakerruntime.model.InvokeEndpointResponse;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.inference.InferenceUtils;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingBitResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.DenseEmbeddingResults;
import org.elasticsearch.xpack.core.inference.results.EmbeddingResults;
import org.elasticsearch.xpack.inference.common.parser.EnumParser;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.sagemaker.SageMakerInferenceRequest;
import org.elasticsearch.xpack.inference.services.sagemaker.model.SageMakerModel;
import org.elasticsearch.xpack.inference.services.sagemaker.schema.SageMakerStoredServiceSchema;

import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.json.JsonXContent.jsonXContent;
import static org.elasticsearch.xpack.inference.common.parser.NumberParser.validatePositiveInteger;
import static org.elasticsearch.xpack.inference.services.SettingsScope.SERVICE_SETTINGS;
import static org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockConstants.ACCESS_KEY_FIELD;
import static org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockConstants.SECRET_KEY_FIELD;

/**
 * TextEmbedding needs to differentiate between Bit, Byte, and Float types. Users must specify the
 * {@link org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType} in the Service Settings,
 * and Elastic will use that to parse the request/response. {@link SimilarityMeasure} and Dimensions are also needed, though Dimensions can
 * be guessed and set during the validation call.
 * At the very least, Service Settings must look like:
 * {
 *     "element_type": "bit|byte|float",
 *     "similarity": "cosine|dot_product|l2_norm"
 * }
 */
public class ElasticTextEmbeddingPayload implements ElasticPayload {
    private static final EnumSet<TaskType> SUPPORTED_TASKS = EnumSet.of(TaskType.TEXT_EMBEDDING);
    private static final ParseField EMBEDDING = new ParseField(EmbeddingResults.EMBEDDING);

    private static final TransportVersion ML_INFERENCE_SAGEMAKER_ELASTIC = TransportVersion.fromName("ml_inference_sagemaker_elastic");
    private static final TransportVersion INFERENCE_SAGEMAKER_SIMILARITY_REQUIRED = TransportVersion.fromName(
        "inference_sagemaker_similarity_required"
    );

    @Override
    public EnumSet<TaskType> supportedTasks() {
        return SUPPORTED_TASKS;
    }

    @Override
    public SageMakerStoredServiceSchema apiServiceSettings(
        Map<String, Object> serviceSettings,
        ConfigurationParseContext context,
        ValidationException validationException
    ) {
        return ApiServiceSettings.fromMap(serviceSettings, context);
    }

    @Override
    public SdkBytes requestBytes(SageMakerModel model, SageMakerInferenceRequest request) throws Exception {
        if (model.apiServiceSettings() instanceof ApiServiceSettings) {
            return ElasticPayload.super.requestBytes(model, request);
        } else {
            throw createUnsupportedSchemaException(model);
        }
    }

    @Override
    public Stream<NamedWriteableRegistry.Entry> namedWriteables() {
        return Stream.concat(
            ElasticPayload.super.namedWriteables(),
            Stream.of(
                new NamedWriteableRegistry.Entry(SageMakerStoredServiceSchema.class, ApiServiceSettings.NAME, ApiServiceSettings::new)
            )
        );
    }

    @Override
    public DenseEmbeddingResults<?> responseBody(SageMakerModel model, InvokeEndpointResponse response) throws Exception {
        try (var p = jsonXContent.createParser(XContentParserConfiguration.EMPTY, response.body().asInputStream())) {
            return switch (model.apiServiceSettings().elementType()) {
                case BIT -> TextEmbeddingBinary.PARSER.apply(p, null);
                case BYTE -> TextEmbeddingBytes.PARSER.apply(p, null);
                case FLOAT -> TextEmbeddingFloat.PARSER.apply(p, null);
                case BFLOAT16 -> throw new UnsupportedOperationException("Bfloat16 not supported");
            };
        }
    }

    /**
     * Reads binary format
     * {
     *     "text_embedding_bits": [
     *         {
     *             "embedding": [
     *                 23
     *             ]
     *         },
     *         {
     *             "embedding": [
     *                 -23
     *             ]
     *         }
     *     ]
     * }
     */
    private static class TextEmbeddingBinary {
        private static final ParseField TEXT_EMBEDDING_BITS = new ParseField(DenseEmbeddingBitResults.TEXT_EMBEDDING_BITS);
        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<DenseEmbeddingBitResults, Void> PARSER = new ConstructingObjectParser<>(
            DenseEmbeddingBitResults.class.getSimpleName(),
            IGNORE_UNKNOWN_FIELDS,
            args -> new DenseEmbeddingBitResults((List<DenseEmbeddingByteResults.Embedding>) args[0])
        );

        static {
            PARSER.declareObjectArray(constructorArg(), TextEmbeddingBytes.BYTE_PARSER::apply, TEXT_EMBEDDING_BITS);
        }
    }

    /**
     * Reads byte format from
     * {
     *     "text_embedding_bytes": [
     *         {
     *             "embedding": [
     *                 23
     *             ]
     *         },
     *         {
     *             "embedding": [
     *                 -23
     *             ]
     *         }
     *     ]
     * }
     */
    private static class TextEmbeddingBytes {
        private static final ParseField TEXT_EMBEDDING_BYTES = new ParseField(DenseEmbeddingByteResults.TEXT_EMBEDDING_BYTES);
        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<DenseEmbeddingByteResults, Void> PARSER = new ConstructingObjectParser<>(
            DenseEmbeddingByteResults.class.getSimpleName(),
            IGNORE_UNKNOWN_FIELDS,
            args -> new DenseEmbeddingByteResults((List<DenseEmbeddingByteResults.Embedding>) args[0])
        );

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<DenseEmbeddingByteResults.Embedding, Void> BYTE_PARSER =
            new ConstructingObjectParser<>(
                DenseEmbeddingByteResults.Embedding.class.getSimpleName(),
                IGNORE_UNKNOWN_FIELDS,
                args -> DenseEmbeddingByteResults.Embedding.of((List<Byte>) args[0])
            );

        static {
            BYTE_PARSER.declareObjectArray(constructorArg(), (p, c) -> {
                var byteVal = p.shortValue();
                if (byteVal < Byte.MIN_VALUE || byteVal > Byte.MAX_VALUE) {
                    throw new IllegalArgumentException("Value [" + byteVal + "] is out of range for a byte");
                }
                return (byte) byteVal;
            }, EMBEDDING);
            PARSER.declareObjectArray(constructorArg(), BYTE_PARSER::apply, TEXT_EMBEDDING_BYTES);
        }
    }

    /**
     * Reads float format from
     * {
     *     "text_embedding": [
     *         {
     *             "embedding": [
     *                 0.1
     *             ]
     *         },
     *         {
     *             "embedding": [
     *                 0.2
     *             ]
     *         }
     *     ]
     * }
     */
    private static class TextEmbeddingFloat {
        private static final ParseField TEXT_EMBEDDING_FLOAT = new ParseField(DenseEmbeddingFloatResults.TEXT_EMBEDDING);
        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<DenseEmbeddingFloatResults, Void> PARSER = new ConstructingObjectParser<>(
            DenseEmbeddingFloatResults.class.getSimpleName(),
            IGNORE_UNKNOWN_FIELDS,
            args -> new DenseEmbeddingFloatResults((List<DenseEmbeddingFloatResults.Embedding>) args[0])
        );

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<DenseEmbeddingFloatResults.Embedding, Void> FLOAT_PARSER =
            new ConstructingObjectParser<>(
                DenseEmbeddingFloatResults.Embedding.class.getSimpleName(),
                IGNORE_UNKNOWN_FIELDS,
                args -> DenseEmbeddingFloatResults.Embedding.of((List<Float>) args[0])
            );

        static {
            FLOAT_PARSER.declareFloatArray(constructorArg(), EMBEDDING);
            PARSER.declareObjectArray(constructorArg(), FLOAT_PARSER::apply, TEXT_EMBEDDING_FLOAT);
        }
    }

    /**
     * Element Type is required. It is used to disambiguate between binary embeddings and byte embeddings.
     */
    record ApiServiceSettings(
        @Nullable Integer dimensions,
        Boolean dimensionsSetByUser,
        SimilarityMeasure similarity,
        DenseVectorFieldMapper.ElementType elementType
    ) implements SageMakerStoredServiceSchema {

        private static final String NAME = "sagemaker_elastic_text_embeddings_service_settings";
        private static final String DIMENSIONS_FIELD = "dimensions";
        private static final String DIMENSIONS_SET_BY_USER_FIELD = "dimensions_set_by_user";
        private static final String SIMILARITY_FIELD = ServiceFields.SIMILARITY;
        static final String ELEMENT_TYPE_FIELD = "element_type";
        private static final ObjectParser<Builder, ConfigurationParseContext> PARSER = createParser();
        private static final ObjectParser<Object, Void> UPDATE_PARSER = createUpdateParser();

        ApiServiceSettings(StreamInput in) throws IOException {
            this(
                in.readOptionalVInt(),
                in.readBoolean(),
                in.getTransportVersion().supports(INFERENCE_SAGEMAKER_SIMILARITY_REQUIRED)
                    ? in.readEnum(SimilarityMeasure.class)
                    : in.readOptionalEnum(SimilarityMeasure.class),
                in.readEnum(DenseVectorFieldMapper.ElementType.class)
            );
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            assert false : "should never be called when supportsVersion is used";
            return ML_INFERENCE_SAGEMAKER_ELASTIC;
        }

        @Override
        public boolean supportsVersion(TransportVersion version) {
            return version.supports(ML_INFERENCE_SAGEMAKER_ELASTIC);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalVInt(dimensions);
            out.writeBoolean(dimensionsSetByUser);
            if (out.getTransportVersion().supports(INFERENCE_SAGEMAKER_SIMILARITY_REQUIRED)) {
                out.writeEnum(similarity);
            } else {
                out.writeOptionalEnum(similarity);
            }
            out.writeEnum(elementType);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            if (dimensions != null) {
                builder.field(DIMENSIONS_FIELD, dimensions);
            }
            builder.field(DIMENSIONS_SET_BY_USER_FIELD, dimensionsSetByUser);
            builder.field(SIMILARITY_FIELD, similarity);
            builder.field(ELEMENT_TYPE_FIELD, elementType);
            return builder;
        }

        @Override
        public ToXContentObject getFilteredXContentObject() {
            // dimensions_set_by_user is internal: it is persisted by toXContent but must not be returned in the GET response.
            return new ToXContentObject() {
                @Override
                public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
                    if (dimensions != null) {
                        builder.field(DIMENSIONS_FIELD, dimensions);
                    }
                    builder.field(SIMILARITY_FIELD, similarity);
                    builder.field(ELEMENT_TYPE_FIELD, elementType);
                    return builder;
                }

                @Override
                public boolean isFragment() {
                    return true;
                }
            };
        }

        @Override
        public ApiServiceSettings updateModelWithEmbeddingDetails(Integer dimensions) {
            return new ApiServiceSettings(dimensions, false, similarity, elementType);
        }

        /**
         * Parses the Elastic text embedding settings out of the shared service settings map.
         * <p>
         * The parser tolerates unknown fields because the common SageMaker settings, the AWS credentials and anything unrecognized live in
         * the same map; the caller verifies that nothing unknown remains in the map afterward. The object parser reads the map through an
         * XContent view without consuming its entries, so the fields handled here are removed explicitly.
         */
        static ApiServiceSettings fromMap(Map<String, Object> serviceSettings, ConfigurationParseContext context) {
            Builder builder;
            try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
                builder = PARSER.apply(xParser, context);
            } catch (IOException e) {
                throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
            }

            // dimensions_set_by_user is internal and not user-settable. In a request we intentionally do not consume it, so that a
            // user-supplied value is rejected as an unknown setting; the flag is derived from whether dimensions were provided.
            // Persisted configs have always contained the field for this class, so a missing value is an error.
            boolean dimensionsSetByUser;
            if (ConfigurationParseContext.isRequestContext(context)) {
                dimensionsSetByUser = builder.dimensions != null;
            } else {
                if (builder.dimensionsSetByUser == null) {
                    throw new IllegalArgumentException(
                        InferenceUtils.missingSettingErrorMsg(DIMENSIONS_SET_BY_USER_FIELD, SERVICE_SETTINGS.toString())
                    );
                }
                dimensionsSetByUser = builder.dimensionsSetByUser;
                serviceSettings.remove(DIMENSIONS_SET_BY_USER_FIELD);
            }

            var settings = builder.build(dimensionsSetByUser);
            serviceSettings.remove(DIMENSIONS_FIELD);
            serviceSettings.remove(SIMILARITY_FIELD);
            serviceSettings.remove(ELEMENT_TYPE_FIELD);
            return settings;
        }

        /**
         * Applies an update request. None of the Elastic text embedding settings are updatable, so the current settings are returned
         * unchanged. The strict parser rejects every field except the AWS credentials, which share the service settings block and are
         * extracted separately.
         */
        @Override
        public ApiServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
            try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
                UPDATE_PARSER.apply(xParser, null);
            } catch (IOException e) {
                throw new ElasticsearchParseException("Failed to parse SageMaker service settings update", e);
            }
            return this;
        }

        private static ObjectParser<Builder, ConfigurationParseContext> createParser() {
            var parser = new ObjectParser<Builder, ConfigurationParseContext>(SERVICE_SETTINGS.toString(), true, Builder::new);
            // An explicit null is treated the same as an omitted dimensions field.
            parser.declareField(
                Builder::setDimensions,
                p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? null : p.intValue(),
                new ParseField(DIMENSIONS_FIELD),
                ObjectParser.ValueType.INT_OR_NULL
            );
            parser.declareBoolean(Builder::setDimensionsSetByUser, new ParseField(DIMENSIONS_SET_BY_USER_FIELD));
            parser.declareString(Builder::setSimilarity, EnumParser::parseSimilarity, new ParseField(SIMILARITY_FIELD));
            parser.declareString(
                Builder::setElementType,
                value -> EnumParser.parseFromStringInObjectParserContext(
                    value,
                    DenseVectorFieldMapper.ElementType::fromString,
                    EnumSet.allOf(DenseVectorFieldMapper.ElementType.class),
                    EnumSet.noneOf(DenseVectorFieldMapper.ElementType.class)
                ),
                new ParseField(ELEMENT_TYPE_FIELD)
            );
            return parser;
        }

        private static ObjectParser<Object, Void> createUpdateParser() {
            return new UpdateServiceSettingsOPBuilder<>(Object::new).allowSecretFields(ACCESS_KEY_FIELD, SECRET_KEY_FIELD).build();
        }

        /**
         * Accumulates the parsed fields and enforces the required and positive constraints.
         */
        private static class Builder {
            private Integer dimensions;
            private Boolean dimensionsSetByUser;
            private SimilarityMeasure similarity;
            private DenseVectorFieldMapper.ElementType elementType;

            private void setDimensions(Integer dimensions) {
                this.dimensions = dimensions;
            }

            private void setDimensionsSetByUser(Boolean dimensionsSetByUser) {
                this.dimensionsSetByUser = dimensionsSetByUser;
            }

            private void setSimilarity(SimilarityMeasure similarity) {
                this.similarity = similarity;
            }

            private void setElementType(DenseVectorFieldMapper.ElementType elementType) {
                this.elementType = elementType;
            }

            private ApiServiceSettings build(boolean dimensionsSetByUser) {
                validatePositiveInteger(dimensions, DIMENSIONS_FIELD);
                validateRequired(similarity, SIMILARITY_FIELD);
                validateRequired(elementType, ELEMENT_TYPE_FIELD);
                return new ApiServiceSettings(dimensions, dimensionsSetByUser, similarity, elementType);
            }

            private static void validateRequired(Object value, String settingName) {
                if (value == null) {
                    throw new IllegalArgumentException(InferenceUtils.missingSettingErrorMsg(settingName, SERVICE_SETTINGS.toString()));
                }
            }
        }
    }
}
