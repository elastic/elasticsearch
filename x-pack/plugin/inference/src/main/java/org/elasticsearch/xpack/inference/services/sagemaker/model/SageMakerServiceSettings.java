/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.model;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ServiceSettings;
import org.elasticsearch.inference.SettingsConfiguration;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.configuration.SettingsConfigurationFieldType;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.inference.common.amazon.AwsSecretSettings;
import org.elasticsearch.xpack.inference.common.parser.ServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.common.parser.StatefulValue;
import org.elasticsearch.xpack.inference.common.parser.UpdateServiceSettingsOPBuilder;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.sagemaker.schema.SageMakerSchemas;
import org.elasticsearch.xpack.inference.services.sagemaker.schema.SageMakerStoredServiceSchema;

import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.inference.common.parser.NumberParser.validatePositiveInteger;
import static org.elasticsearch.xpack.inference.common.parser.StatefulValue.applyUpdate;
import static org.elasticsearch.xpack.inference.common.parser.StringParser.validateStringIsNotNullOrEmpty;
import static org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockConstants.ACCESS_KEY_FIELD;
import static org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockConstants.SECRET_KEY_FIELD;

/**
 * Maintains the settings for SageMaker that cannot be changed without impacting semantic search and AI assistants.
 * Model-specific settings are stored in {@link SageMakerStoredServiceSchema}.
 */
public record SageMakerServiceSettings(
    String endpointName,
    String region,
    String api,
    @Nullable String targetModel,
    @Nullable String targetContainerHostname,
    @Nullable String inferenceComponentName,
    @Nullable Integer batchSize,
    SageMakerStoredServiceSchema apiServiceSettings
) implements ServiceSettings {

    static final String NAME = "sage_maker_service_settings";
    static final String API = "api";
    static final String ENDPOINT_NAME = "endpoint_name";
    static final String REGION = "region";
    static final String TARGET_MODEL = "target_model";
    static final String TARGET_CONTAINER_HOSTNAME = "target_container_hostname";
    static final String INFERENCE_COMPONENT_NAME = "inference_component_name";
    static final String BATCH_SIZE = "batch_size";
    private static final List<String> COMMON_FIELDS = List.of(
        ENDPOINT_NAME,
        REGION,
        API,
        TARGET_MODEL,
        TARGET_CONTAINER_HOSTNAME,
        INFERENCE_COMPONENT_NAME,
        BATCH_SIZE
    );
    private static final ObjectParser<Builder, ConfigurationParseContext> COMMON_PARSER = createCommonParser();
    private static final TransportVersion ML_INFERENCE_SAGEMAKER = TransportVersion.fromName("ml_inference_sagemaker");

    public SageMakerServiceSettings {
        Objects.requireNonNull(endpointName);
        Objects.requireNonNull(region);
        Objects.requireNonNull(api);
        Objects.requireNonNull(apiServiceSettings);
    }

    SageMakerServiceSettings(StreamInput in) throws IOException {
        this(
            in.readString(),
            in.readString(),
            in.readString(),
            in.readOptionalString(),
            in.readOptionalString(),
            in.readOptionalString(),
            in.readOptionalInt(),
            in.readNamedWriteable(SageMakerStoredServiceSchema.class)
        );
    }

    @Override
    public String modelId() {
        return apiServiceSettings.modelId();
    }

    @Override
    public SimilarityMeasure similarity() {
        return apiServiceSettings.similarity();
    }

    @Override
    public Integer dimensions() {
        return apiServiceSettings.dimensions();
    }

    @Override
    public Boolean dimensionsSetByUser() {
        return apiServiceSettings.dimensionsSetByUser();
    }

    @Override
    public DenseVectorFieldMapper.ElementType elementType() {
        return apiServiceSettings.elementType();
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        assert false : "should never be called when supportsVersion is used";
        return ML_INFERENCE_SAGEMAKER;
    }

    @Override
    public boolean supportsVersion(TransportVersion version) {
        return version.supports(ML_INFERENCE_SAGEMAKER);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(endpointName());
        out.writeString(region());
        out.writeString(api());
        out.writeOptionalString(targetModel());
        out.writeOptionalString(targetContainerHostname());
        out.writeOptionalString(inferenceComponentName());
        out.writeOptionalInt(batchSize());
        out.writeNamedWriteable(apiServiceSettings);
    }

    @Override
    public ToXContentObject getFilteredXContentObject() {
        return (builder, params) -> {
            builder.startObject();
            writeCommonFields(builder);
            // Render the api-specific settings' exposed view so internal-only fields (e.g. dimensions_set_by_user) are not returned.
            apiServiceSettings.getFilteredXContentObject().toXContent(builder, params);
            return builder.endObject();
        };
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        writeCommonFields(builder);
        apiServiceSettings.toXContent(builder, params);
        return builder.endObject();
    }

    private void writeCommonFields(XContentBuilder builder) throws IOException {
        builder.field(ENDPOINT_NAME, endpointName());
        builder.field(REGION, region());
        builder.field(API, api());
        optionalField(TARGET_MODEL, targetModel(), builder);
        optionalField(TARGET_CONTAINER_HOSTNAME, targetContainerHostname(), builder);
        optionalField(INFERENCE_COMPONENT_NAME, inferenceComponentName(), builder);
        optionalField(BATCH_SIZE, batchSize(), builder);
    }

    private static <T> void optionalField(String name, T value, XContentBuilder builder) throws IOException {
        if (value != null) {
            builder.field(name, value);
        }
    }

    /**
     * Parses the common SageMaker fields and then the API specific fields.
     * <p>
     * The common fields are read with an {@link ObjectParser} that tolerates unknown fields: the API specific fields live in the same map
     * and are extracted by {@link SageMakerSchemas}, and the caller verifies that nothing unknown remains in the map afterward.
     */
    static SageMakerServiceSettings fromMap(
        SageMakerSchemas schemas,
        TaskType taskType,
        Map<String, Object> serviceSettingsMap,
        ConfigurationParseContext context
    ) {
        var validationException = new ValidationException();

        Builder builder;
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettingsMap)) {
            builder = COMMON_PARSER.apply(xParser, context);
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse [{}]", e, ModelConfigurations.SERVICE_SETTINGS);
        }
        builder.validate();
        // TODO: remove once SageMakerService and the API specific service settings are parser-based and usesParserForServiceSettings can
        // be enabled. The object parser reads the map through an XContent view without consuming its entries, so the parsed fields must
        // be removed explicitly to satisfy the caller's check that no unknown settings remain in the map.
        COMMON_FIELDS.forEach(serviceSettingsMap::remove);

        var schema = schemas.schemaFor(taskType, builder.api);
        var apiServiceSettings = schema.apiServiceSettings(serviceSettingsMap, context, validationException);

        validationException.throwIfValidationErrorsExist();

        return new SageMakerServiceSettings(
            builder.endpointName,
            builder.region,
            builder.api,
            builder.targetModel,
            builder.targetContainerHostname,
            builder.inferenceComponentName,
            builder.batchSize,
            apiServiceSettings
        );
    }

    /**
     * Applies an update request. Only {@code batch_size} is updatable: omitting it keeps the current value, an explicit {@code null}
     * clears it and a value replaces it. Any other field (other than the credentials, which are extracted separately) is rejected.
     */
    @Override
    public SageMakerServiceSettings updateServiceSettings(Map<String, Object> serviceSettings) {
        Update update;
        try (var xParser = XContentHelper.mapToXContentParser(XContentParserConfiguration.EMPTY, serviceSettings)) {
            update = Update.PARSER.apply(xParser, null);
        } catch (IOException e) {
            throw new ElasticsearchParseException("Failed to parse SageMaker service settings update", e);
        }
        // TODO: remove once SageMakerService is parser-based and usesParserForServiceSettings can be enabled. The object parser does not
        // consume the map entries, so the parsed field must be removed explicitly to satisfy the caller's check for unknown settings.
        serviceSettings.remove(BATCH_SIZE);

        var updatedApiServiceSettings = this.apiServiceSettings().updateServiceSettings(serviceSettings);

        return new SageMakerServiceSettings(
            this.endpointName(),
            this.region(),
            this.api(),
            this.targetModel(),
            this.targetContainerHostname(),
            this.inferenceComponentName(),
            applyUpdate(update.batchSize, this.batchSize()),
            updatedApiServiceSettings
        );
    }

    /**
     * Explicit {@code null} values are accepted and treated as unset, as they were before the parser refactor. For the required fields
     * this surfaces as the usual missing-setting error from {@link Builder#validate()}.
     */
    private static ObjectParser<Builder, ConfigurationParseContext> createCommonParser() {
        var parser = new ServiceSettingsOPBuilder<>(true, Builder::new).build();
        parser.declareStringOrNull(Builder::setEndpointName, new ParseField(ENDPOINT_NAME));
        parser.declareStringOrNull(Builder::setRegion, new ParseField(REGION));
        parser.declareStringOrNull(Builder::setApi, new ParseField(API));
        parser.declareStringOrNull(Builder::setTargetModel, new ParseField(TARGET_MODEL));
        parser.declareStringOrNull(Builder::setTargetContainerHostname, new ParseField(TARGET_CONTAINER_HOSTNAME));
        parser.declareStringOrNull(Builder::setInferenceComponentName, new ParseField(INFERENCE_COMPONENT_NAME));
        parser.declareField(
            Builder::setBatchSize,
            p -> p.currentToken() == XContentParser.Token.VALUE_NULL ? null : p.intValue(),
            new ParseField(BATCH_SIZE),
            ObjectParser.ValueType.INT_OR_NULL
        );
        return parser;
    }

    /**
     * Accumulates the common fields and enforces the required and non-empty constraints.
     */
    private static class Builder {
        private String endpointName;
        private String region;
        private String api;
        private String targetModel;
        private String targetContainerHostname;
        private String inferenceComponentName;
        private Integer batchSize;

        private void setEndpointName(String endpointName) {
            this.endpointName = endpointName;
        }

        private void setRegion(String region) {
            this.region = region;
        }

        private void setApi(String api) {
            this.api = api;
        }

        private void setTargetModel(String targetModel) {
            this.targetModel = targetModel;
        }

        private void setTargetContainerHostname(String targetContainerHostname) {
            this.targetContainerHostname = targetContainerHostname;
        }

        private void setInferenceComponentName(String inferenceComponentName) {
            this.inferenceComponentName = inferenceComponentName;
        }

        private void setBatchSize(Integer batchSize) {
            this.batchSize = batchSize;
        }

        private void validate() {
            validateStringIsNotNullOrEmpty(endpointName, ENDPOINT_NAME);
            validateStringIsNotNullOrEmpty(region, REGION);
            validateStringIsNotNullOrEmpty(api, API);
            validateOptionalStringIsNotEmpty(targetModel, TARGET_MODEL);
            validateOptionalStringIsNotEmpty(targetContainerHostname, TARGET_CONTAINER_HOSTNAME);
            validateOptionalStringIsNotEmpty(inferenceComponentName, INFERENCE_COMPONENT_NAME);
            validatePositiveInteger(batchSize, BATCH_SIZE);
        }

        private static void validateOptionalStringIsNotEmpty(String value, String settingName) {
            if (value != null) {
                validateStringIsNotNullOrEmpty(value, settingName);
            }
        }
    }

    /**
     * Parses an update request. The strict parser rejects every immutable or unknown field; the AWS credentials share the service
     * settings block and are declared as no-ops because they are extracted by {@link AwsSecretSettings#newSecretSettings(Map)}.
     */
    private static class Update {
        private static final ObjectParser<Update, Void> PARSER = createUpdateParser();

        private StatefulValue<Integer> batchSize = StatefulValue.undefined();

        private void setBatchSize(StatefulValue<Integer> batchSize) {
            this.batchSize = batchSize;
        }

        private static ObjectParser<Update, Void> createUpdateParser() {
            var parser = new UpdateServiceSettingsOPBuilder<>(Update::new).allowSecretFields(ACCESS_KEY_FIELD, SECRET_KEY_FIELD).build();
            StatefulValue.declareNullable(parser, Update::setBatchSize, p -> {
                var value = p.intValue();
                validatePositiveInteger(value, BATCH_SIZE);
                return value;
            }, new ParseField(BATCH_SIZE), ObjectParser.ValueType.INT_OR_NULL);
            return parser;
        }
    }

    static Stream<Map.Entry<String, SettingsConfiguration>> configuration(EnumSet<TaskType> supportedTaskTypes) {
        return Stream.of(
            Map.entry(
                API,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription("The API format that your SageMaker Endpoint expects.")
                    .setLabel("API")
                    .setRequired(true)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.STRING)
                    .build()
            ),
            Map.entry(
                ENDPOINT_NAME,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription(
                    "The name specified when creating the SageMaker Endpoint."
                )
                    .setLabel("Endpoint Name")
                    .setRequired(true)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.STRING)
                    .build()
            ),
            Map.entry(
                REGION,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription(
                    "The AWS region that your model or ARN is deployed in."
                )
                    .setLabel("Region")
                    .setRequired(true)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.STRING)
                    .build()
            ),
            Map.entry(
                TARGET_MODEL,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription(
                    "The model to request when calling a SageMaker multi-model Endpoint."
                )
                    .setLabel("Target Model")
                    .setRequired(false)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.STRING)
                    .build()
            ),
            Map.entry(
                TARGET_CONTAINER_HOSTNAME,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription(
                    "The hostname of the container when calling a SageMaker multi-container Endpoint."
                )
                    .setLabel("Target Container Hostname")
                    .setRequired(false)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.STRING)
                    .build()
            ),
            Map.entry(
                BATCH_SIZE,
                new SettingsConfiguration.Builder(supportedTaskTypes).setDescription(
                    "The maximum size a single chunk of input can be when chunking input for semantic text."
                )
                    .setLabel("Batch Size")
                    .setRequired(false)
                    .setSensitive(false)
                    .setUpdatable(false)
                    .setType(SettingsConfigurationFieldType.INTEGER)
                    .build()
            )
        );
    }
}
