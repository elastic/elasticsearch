/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.transform.transforms;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.SimpleDiffable;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.common.time.TimeUtils;
import org.elasticsearch.xpack.core.common.validation.SourceDestValidator.SourceDestValidation;
import org.elasticsearch.xpack.core.deprecation.DeprecationIssue;
import org.elasticsearch.xpack.core.deprecation.DeprecationIssue.Level;
import org.elasticsearch.xpack.core.security.xcontent.XContentUtils;
import org.elasticsearch.xpack.core.transform.TransformConfigVersion;
import org.elasticsearch.xpack.core.transform.TransformDeprecations;
import org.elasticsearch.xpack.core.transform.TransformField;
import org.elasticsearch.xpack.core.transform.TransformMessages;
import org.elasticsearch.xpack.core.transform.transforms.latest.LatestConfig;
import org.elasticsearch.xpack.core.transform.transforms.pivot.PivotConfig;
import org.elasticsearch.xpack.core.transform.utils.ExceptionsHelper;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * This class holds the configuration details of a data frame transform
 */
public final class TransformConfig implements SimpleDiffable<TransformConfig>, Writeable, ToXContentObject {

    /**
     * Version of the last time the config defaults have been changed.
     * Whenever defaults change, we must re-write the config on update in a way it
     * does not change behavior.
     */
    public static final TransformConfigVersion CONFIG_VERSION_LAST_DEFAULTS_CHANGED = TransformConfigVersion.V_7_15_0;
    public static final String NAME = "data_frame_transform_config";
    public static final ParseField HEADERS = new ParseField("headers");
    public static final ParseField CREDENTIAL_ID = new ParseField("credential_id");

    public static final FeatureFlag TRANSFORM_CROSS_PROJECT = new FeatureFlag("transform_cross_project");

    public static final TransportVersion TRANSFORM_CLOUD_TOKEN = TransportVersion.fromName("transform_cloud_token");

    /**
     * Gates the {@code cloudCredential} field carried on {@code PutTransformAction.Request},
     * {@code UpdateTransformAction.Request}, {@code StartTransformAction.Request},
     * {@code PreviewTransformAction.Request}, {@code ResetTransformAction.Request}, and
     * {@code UpgradeTransformsAction.Request}. Extracted on the coordinating node so it survives
     * forwarding to the master node, where the {@code AUTHENTICATING_CLOUD_TOKEN_THREAD_CONTEXT}
     * transient is no longer present.
     */
    public static final TransportVersion TRANSFORM_CLOUD_CREDENTIAL_ON_REQUEST = TransportVersion.fromName(
        "transform_cloud_credential_on_request"
    );

    /**
     * Gates {@code _force_rekeying} on {@link TransformConfigUpdate} (wire + presence on older nodes).
     */
    public static final TransportVersion TRANSFORM_FORCE_REKEYING = TransportVersion.fromName("transform_force_rekeying");

    public static final String FORCE_REKEYING_REQUIRES_CPS_AND_CLOUD_AUTH_MESSAGE =
        "_force_rekeying requires a cloud-authenticated caller and an environment that supports cross-project calls";

    public static ElasticsearchStatusException forceRekeyingRequiresCpsAndCloudAuthException() {
        return new ElasticsearchStatusException(FORCE_REKEYING_REQUIRES_CPS_AND_CLOUD_AUTH_MESSAGE, RestStatus.BAD_REQUEST);
    }

    /** Specifies all the possible transform functions. */
    public enum Function {
        PIVOT,
        LATEST;

        private final ParseField parseField;

        Function() {
            this.parseField = new ParseField(name().toLowerCase(Locale.ROOT));
        }

        public ParseField getParseField() {
            return parseField;
        }
    }

    private static final ConstructingObjectParser<TransformConfig, ParserContext> STRICT_PARSER = createParser(false);
    private static final ConstructingObjectParser<TransformConfig, ParserContext> LENIENT_PARSER = createParser(true);
    static final int MAX_DESCRIPTION_LENGTH = 1_000;

    private final String id;
    private final SourceConfig source;
    private final DestConfig dest;
    private final TimeValue frequency;
    private final SyncConfig syncConfig;
    private final SettingsConfig settings;
    private final Map<String, Object> metadata;
    private final RetentionPolicyConfig retentionPolicyConfig;
    private final String description;
    // headers store the user context from the creating user, which allows us to run the transform as this user
    // the header only contains name, groups and other context but no authorization keys
    private Map<String, String> headers;
    private TransformConfigVersion transformVersion;
    private Instant createTime;
    // id of the UIAM cloud credential associated with this transform, or null when the cross-project
    // feature is off or the transform has no associated credential. The credential doc itself is
    // keyed by this id in the .transform-internal-* system index.
    @Nullable
    private final String credentialId;

    private final PivotConfig pivotConfig;
    private final LatestConfig latestConfig;

    private static void validateStrictParsingParams(Object arg, String parameterName) {
        if (arg != null) {
            throw new IllegalArgumentException("Found [" + parameterName + "], not allowed for strict parsing");
        }
    }

    private static ConstructingObjectParser<TransformConfig, ParserContext> createParser(boolean lenient) {
        ConstructingObjectParser<TransformConfig, ParserContext> parser = new ConstructingObjectParser<>(NAME, lenient, (args, context) -> {
            String id = (String) args[0];

            // if the id has been specified in the body and the path, they must match
            var optionalId = context.optionalTransformId();
            if (id == null) {
                id = optionalId;
            } else if (optionalId != null && id.equals(optionalId) == false) {
                throw new IllegalArgumentException(
                    TransformMessages.getMessage(TransformMessages.REST_PUT_TRANSFORM_INCONSISTENT_ID, id, optionalId)
                );
            }

            SourceConfig source = (SourceConfig) args[1];
            DestConfig dest = (DestConfig) args[2];

            TimeValue frequency = args[3] == null
                ? null
                : TimeValue.parseTimeValue((String) args[3], TransformField.FREQUENCY.getPreferredName());

            SyncConfig syncConfig = (SyncConfig) args[4];
            // ignored, only for internal storage: String docType = (String) args[5];

            if (lenient == false) {
                // on strict parsing do not allow injection of headers, transform version, create time, or credential id
                validateStrictParsingParams(args[6], HEADERS.getPreferredName());
                validateStrictParsingParams(args[13], TransformField.CREATE_TIME.getPreferredName());
                validateStrictParsingParams(args[14], TransformField.VERSION.getPreferredName());
                validateStrictParsingParams(args[15], CREDENTIAL_ID.getPreferredName());
                // exactly one function must be defined
                if ((args[7] == null) == (args[8] == null)) {
                    throw new IllegalArgumentException(TransformMessages.TRANSFORM_CONFIGURATION_BAD_FUNCTION_COUNT);
                }

            }

            @SuppressWarnings("unchecked")
            Map<String, String> headers = (Map<String, String>) args[6];

            PivotConfig pivotConfig = (PivotConfig) args[7];
            LatestConfig latestConfig = (LatestConfig) args[8];
            String description = (String) args[9];
            SettingsConfig settings = (SettingsConfig) args[10];

            @SuppressWarnings("unchecked")
            Map<String, Object> metadata = (Map<String, Object>) args[11];

            RetentionPolicyConfig retentionPolicyConfig = (RetentionPolicyConfig) args[12];
            Instant createTime = (Instant) args[13];
            String version = (String) args[14];
            String credentialId = (String) args[15];

            return new TransformConfig(
                id,
                source,
                dest,
                frequency,
                syncConfig,
                headers,
                pivotConfig,
                latestConfig,
                description,
                settings,
                metadata,
                retentionPolicyConfig,
                createTime,
                version,
                credentialId
            );
        });

        parser.declareString(optionalConstructorArg(), TransformField.ID);
        parser.declareObject(
            constructorArg(),
            (p, c) -> SourceConfig.fromXContent(p, lenient, c.transformParsingContext()),
            TransformField.SOURCE
        );
        parser.declareObject(constructorArg(), (p, c) -> DestConfig.fromXContent(p, lenient), TransformField.DESTINATION);
        parser.declareString(optionalConstructorArg(), TransformField.FREQUENCY);
        parser.declareNamedObject(optionalConstructorArg(), (p, c, n) -> p.namedObject(SyncConfig.class, n, c), TransformField.SYNC);
        parser.declareString(optionalConstructorArg(), TransformField.INDEX_DOC_TYPE);
        parser.declareObject(optionalConstructorArg(), (p, c) -> p.mapStrings(), HEADERS);
        parser.declareObject(optionalConstructorArg(), (p, c) -> PivotConfig.fromXContent(p, lenient), Function.PIVOT.getParseField());
        parser.declareObject(optionalConstructorArg(), (p, c) -> LatestConfig.fromXContent(p, lenient), Function.LATEST.getParseField());
        parser.declareString(optionalConstructorArg(), TransformField.DESCRIPTION);
        parser.declareObject(optionalConstructorArg(), (p, c) -> SettingsConfig.fromXContent(p, lenient), TransformField.SETTINGS);
        parser.declareObject(optionalConstructorArg(), (p, c) -> p.mapOrdered(), TransformField.METADATA);
        parser.declareNamedObject(
            optionalConstructorArg(),
            (p, c, n) -> p.namedObject(RetentionPolicyConfig.class, n, c),
            TransformField.RETENTION_POLICY
        );
        parser.declareField(
            optionalConstructorArg(),
            p -> TimeUtils.parseTimeFieldToInstant(p, TransformField.CREATE_TIME.getPreferredName()),
            TransformField.CREATE_TIME,
            ObjectParser.ValueType.VALUE
        );
        parser.declareString(optionalConstructorArg(), TransformField.VERSION);
        parser.declareString(optionalConstructorArg(), CREDENTIAL_ID);
        return parser;
    }

    public static String documentId(String transformId) {
        return NAME + "-" + transformId;
    }

    public TransformConfig(
        final String id,
        final SourceConfig source,
        final DestConfig dest,
        final TimeValue frequency,
        final SyncConfig syncConfig,
        final Map<String, String> headers,
        final PivotConfig pivotConfig,
        final LatestConfig latestConfig,
        final String description,
        final SettingsConfig settings,
        final Map<String, Object> metadata,
        final RetentionPolicyConfig retentionPolicyConfig,
        final Instant createTime,
        final String version
    ) {
        this(
            id,
            source,
            dest,
            frequency,
            syncConfig,
            headers,
            pivotConfig,
            latestConfig,
            description,
            settings,
            metadata,
            retentionPolicyConfig,
            createTime,
            version,
            null
        );
    }

    public TransformConfig(
        final String id,
        final SourceConfig source,
        final DestConfig dest,
        final TimeValue frequency,
        final SyncConfig syncConfig,
        final Map<String, String> headers,
        final PivotConfig pivotConfig,
        final LatestConfig latestConfig,
        final String description,
        final SettingsConfig settings,
        final Map<String, Object> metadata,
        final RetentionPolicyConfig retentionPolicyConfig,
        final Instant createTime,
        final String version,
        @Nullable final String credentialId
    ) {
        this.id = ExceptionsHelper.requireNonNull(id, TransformField.ID.getPreferredName());
        this.source = ExceptionsHelper.requireNonNull(source, TransformField.SOURCE.getPreferredName());
        this.dest = ExceptionsHelper.requireNonNull(dest, TransformField.DESTINATION.getPreferredName());
        this.frequency = frequency;
        this.syncConfig = syncConfig;
        this.setHeaders(headers == null ? Collections.emptyMap() : headers);
        this.pivotConfig = pivotConfig;
        this.latestConfig = latestConfig;
        this.description = description;
        this.settings = settings == null ? SettingsConfig.EMPTY : settings;
        this.metadata = metadata;
        this.retentionPolicyConfig = retentionPolicyConfig;
        if (this.description != null && this.description.length() > MAX_DESCRIPTION_LENGTH) {
            throw new IllegalArgumentException("[description] must be less than 1000 characters in length.");
        }
        this.createTime = createTime == null ? null : Instant.ofEpochMilli(createTime.toEpochMilli());
        this.transformVersion = version == null ? null : TransformConfigVersion.fromString(version);
        this.credentialId = credentialId;
    }

    public TransformConfig(final StreamInput in) throws IOException {
        id = in.readString();
        source = new SourceConfig(in);
        dest = new DestConfig(in);
        frequency = in.readOptionalTimeValue();
        setHeaders(in.readMap(StreamInput::readString));
        pivotConfig = in.readOptionalWriteable(PivotConfig::new);
        latestConfig = in.readOptionalWriteable(LatestConfig::new);
        description = in.readOptionalString();
        syncConfig = in.readOptionalNamedWriteable(SyncConfig.class);
        createTime = in.readOptionalInstant();
        transformVersion = in.readBoolean() ? TransformConfigVersion.readVersion(in) : null;
        settings = new SettingsConfig(in);
        metadata = in.readGenericMap();
        retentionPolicyConfig = in.readOptionalNamedWriteable(RetentionPolicyConfig.class);
        credentialId = in.getTransportVersion().supports(TRANSFORM_CLOUD_TOKEN) ? in.readOptionalString() : null;
    }

    public String getId() {
        return id;
    }

    public SourceConfig getSource() {
        return source;
    }

    /**
     * Returns IndicesOptions based on what security scope this transform is likely able to access.
     * In CPS environments, if the transform has a UIAM cloud token, then we will likely have CPS-enabled IndicesOptions.
     * In all other cases, we likely do not have CPS-enabled IndicesOptions.
     */
    public IndicesOptions getScopedIndicesOptions() {
        return getSource().indicesOptions(credentialId != null);
    }

    public DestConfig getDestination() {
        return dest;
    }

    public TimeValue getFrequency() {
        return frequency;
    }

    public SyncConfig getSyncConfig() {
        return syncConfig;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public TransformConfig setHeaders(Map<String, String> headers) {
        this.headers = headers;
        return this;
    }

    public TransformConfigVersion getVersion() {
        return transformVersion;
    }

    public TransformConfig setVersion(TransformConfigVersion version) {
        this.transformVersion = version;
        return this;
    }

    public Instant getCreateTime() {
        return createTime;
    }

    public TransformConfig setCreateTime(Instant createTime) {
        ExceptionsHelper.requireNonNull(createTime, TransformField.CREATE_TIME.getPreferredName());
        this.createTime = Instant.ofEpochMilli(createTime.toEpochMilli());
        return this;
    }

    public PivotConfig getPivotConfig() {
        return pivotConfig;
    }

    public LatestConfig getLatestConfig() {
        return latestConfig;
    }

    @Nullable
    public String getDescription() {
        return description;
    }

    public SettingsConfig getSettings() {
        return settings;
    }

    public Map<String, Object> getMetadata() {
        return metadata;
    }

    @Nullable
    public RetentionPolicyConfig getRetentionPolicyConfig() {
        return retentionPolicyConfig;
    }

    @Nullable
    public String getCredentialId() {
        return credentialId;
    }

    public boolean hasStoredCredentials() {
        return credentialId != null || (headers != null && ClientHelper.filterSecurityHeaders(headers).isEmpty() == false);
    }

    /**
     * Returns a copy of this config with the given {@code credentialId} set. Used by PUT/UPDATE flows
     * after minting a new UIAM cloud credential, before writing the config to storage.
     */
    public TransformConfig withCredentialId(@Nullable String credentialId) {
        return new TransformConfig(
            id,
            source,
            dest,
            frequency,
            syncConfig,
            headers,
            pivotConfig,
            latestConfig,
            description,
            settings,
            metadata,
            retentionPolicyConfig,
            createTime,
            transformVersion == null ? null : transformVersion.toString(),
            credentialId
        );
    }

    /**
     * Determines the minimum version of a cluster in multi-cluster setup that is needed to successfully run this transform config.
     *
     * @return version
     */
    public List<SourceDestValidation> getAdditionalSourceDestValidations() {
        return List.of();
    }

    public ActionRequestValidationException validate(ActionRequestValidationException validationException) {
        validationException = source.validate(validationException);
        validationException = dest.validate(validationException);
        validationException = settings.validate(validationException);
        if (pivotConfig != null) {
            validationException = pivotConfig.validate(validationException);
        }
        if (latestConfig != null) {
            validationException = latestConfig.validate(validationException);
        }
        if (retentionPolicyConfig != null) {
            validationException = retentionPolicyConfig.validate(validationException);
        }
        return validationException;
    }

    public ActionRequestValidationException validateNoCrossProjectWhenCrossProjectIsDisabled(
        CrossProjectModeDecider crossProjectModeDecider,
        ActionRequestValidationException validationException
    ) {
        if (crossProjectModeDecider.crossProjectEnabled()) {
            return validateNoCrossProjectWhenCrossProjectFeatureIsDisabled(TRANSFORM_CROSS_PROJECT.isEnabled(), validationException);
        }
        return validationException;
    }

    // visible for testing
    // remove both this and validateNoCrossProjectWhenCrossProjectIsDisabled when the feature is launched
    ActionRequestValidationException validateNoCrossProjectWhenCrossProjectFeatureIsDisabled(
        boolean featureEnabled,
        ActionRequestValidationException validationException
    ) {
        if (featureEnabled == false) {
            // verify there are no remote indices
            var indices = getSource().getIndex();
            var remoteIndices = RemoteClusterAware.getRemoteIndexExpressions(indices);
            if (remoteIndices.isEmpty() == false) {
                validationException = addValidationError(
                    "Cross-project calls are not supported, but remote indices were requested: " + remoteIndices,
                    validationException
                );
            }
        }
        return validationException;
    }

    /**
     * Parses the transform configuration for deprecations
     *
     * @param namedXContentRegistry XContent registry required for aggregations and query DSL
     * @return The deprecations of this transform
     */
    public List<DeprecationIssue> checkForDeprecations(NamedXContentRegistry namedXContentRegistry) throws IOException {

        List<DeprecationIssue> deprecations = new ArrayList<>();

        // deprecate beta transforms
        if (getVersion() == null || getVersion().before(TransformDeprecations.MIN_TRANSFORM_VERSION)) {
            deprecations.add(
                new DeprecationIssue(
                    Level.CRITICAL,
                    "Transform [" + id + "] uses an obsolete configuration format",
                    TransformDeprecations.UPGRADE_TRANSFORM_URL,
                    TransformDeprecations.ACTION_UPGRADE_TRANSFORMS_API,
                    false,
                    null
                )
            );
        }

        source.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        dest.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        settings.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        if (pivotConfig != null) {
            pivotConfig.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        }
        if (latestConfig != null) {
            latestConfig.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        }
        if (retentionPolicyConfig != null) {
            retentionPolicyConfig.checkForDeprecations(getId(), namedXContentRegistry, deprecations::add);
        }

        return deprecations;
    }

    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        out.writeString(id);
        source.writeTo(out);
        dest.writeTo(out);
        out.writeOptionalTimeValue(frequency);
        out.writeMap(headers, StreamOutput::writeString);
        out.writeOptionalWriteable(pivotConfig);
        out.writeOptionalWriteable(latestConfig);
        out.writeOptionalString(description);
        out.writeOptionalNamedWriteable(syncConfig);
        out.writeOptionalInstant(createTime);
        if (transformVersion != null) {
            out.writeBoolean(true);
            TransformConfigVersion.writeVersion(transformVersion, out);
        } else {
            out.writeBoolean(false);
        }
        settings.writeTo(out);
        out.writeGenericMap(metadata);
        out.writeOptionalNamedWriteable(retentionPolicyConfig);
        if (out.getTransportVersion().supports(TRANSFORM_CLOUD_TOKEN)) {
            out.writeOptionalString(credentialId);
        }
    }

    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        final boolean excludeGenerated = params.paramAsBoolean(TransformField.EXCLUDE_GENERATED, false);
        final boolean forInternalStorage = params.paramAsBoolean(TransformField.FOR_INTERNAL_STORAGE, false);
        assert (forInternalStorage && excludeGenerated) == false
            : "unsupported behavior, exclude_generated is true and for_internal_storage is true";
        builder.startObject();
        builder.field(TransformField.ID.getPreferredName(), id);
        if (excludeGenerated == false) {
            if (forInternalStorage) {
                if (headers.isEmpty() == false) {
                    builder.field(HEADERS.getPreferredName(), headers);
                }
            } else if (credentialId != null) {
                XContentUtils.addCloudApiKeyAuthorization(builder, credentialId);
            } else if (headers.isEmpty() == false) {
                XContentUtils.addAuthorizationInfo(builder, headers);
            }
            if (transformVersion != null) {
                builder.field(TransformField.VERSION.getPreferredName(), transformVersion);
            }
            if (createTime != null) {
                builder.timestampFieldsFromUnixEpochMillis(
                    TransformField.CREATE_TIME.getPreferredName(),
                    TransformField.CREATE_TIME.getPreferredName() + "_string",
                    createTime.toEpochMilli()
                );
            }
            if (forInternalStorage) {
                builder.field(TransformField.INDEX_DOC_TYPE.getPreferredName(), NAME);
            }
        }
        builder.field(TransformField.SOURCE.getPreferredName(), source, params);
        builder.field(TransformField.DESTINATION.getPreferredName(), dest);
        if (frequency != null) {
            builder.field(TransformField.FREQUENCY.getPreferredName(), frequency.getStringRep());
        }
        if (syncConfig != null) {
            builder.startObject(TransformField.SYNC.getPreferredName());
            builder.field(syncConfig.getWriteableName(), syncConfig);
            builder.endObject();
        }
        if (pivotConfig != null) {
            builder.field(Function.PIVOT.getParseField().getPreferredName(), pivotConfig);
        }
        if (latestConfig != null) {
            builder.field(Function.LATEST.getParseField().getPreferredName(), latestConfig);
        }
        if (description != null) {
            builder.field(TransformField.DESCRIPTION.getPreferredName(), description);
        }
        builder.field(TransformField.SETTINGS.getPreferredName(), settings);
        if (metadata != null) {
            builder.field(TransformField.METADATA.getPreferredName(), metadata);
        }
        if (retentionPolicyConfig != null) {
            builder.startObject(TransformField.RETENTION_POLICY.getPreferredName());
            builder.field(retentionPolicyConfig.getWriteableName(), retentionPolicyConfig);
            builder.endObject();
        }
        if (forInternalStorage && credentialId != null) {
            builder.field(CREDENTIAL_ID.getPreferredName(), credentialId);
        }
        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (other == null || getClass() != other.getClass()) {
            return false;
        }

        final TransformConfig that = (TransformConfig) other;

        return Objects.equals(this.id, that.id)
            && Objects.equals(this.source, that.source)
            && Objects.equals(this.dest, that.dest)
            && Objects.equals(this.frequency, that.frequency)
            && Objects.equals(this.syncConfig, that.syncConfig)
            && Objects.equals(this.headers, that.headers)
            && Objects.equals(this.pivotConfig, that.pivotConfig)
            && Objects.equals(this.latestConfig, that.latestConfig)
            && Objects.equals(this.description, that.description)
            && Objects.equals(this.settings, that.settings)
            && Objects.equals(this.metadata, that.metadata)
            && Objects.equals(this.retentionPolicyConfig, that.retentionPolicyConfig)
            && Objects.equals(this.createTime, that.createTime)
            && Objects.equals(this.transformVersion, that.transformVersion)
            && Objects.equals(this.credentialId, that.credentialId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            id,
            source,
            dest,
            frequency,
            syncConfig,
            headers,
            pivotConfig,
            latestConfig,
            description,
            settings,
            metadata,
            retentionPolicyConfig,
            createTime,
            transformVersion,
            credentialId
        );
    }

    @Override
    public String toString() {
        return Strings.toString(this, true, true);
    }

    public static TransformConfig fromXContent(
        final XContentParser parser,
        @Nullable final String optionalTransformId,
        boolean lenient,
        TransformParsingContext transformParsingContext
    ) {
        var context = new ParserContext(optionalTransformId, transformParsingContext);
        return lenient ? LENIENT_PARSER.apply(parser, context) : STRICT_PARSER.apply(parser, context);
    }

    /**
     * Rewrites the transform config according to the latest format.
     *
     * Operations cover:
     *
     *  - move deprecated settings to its new place
     *  - change configuration options so it stays compatible (given a newer version)
     *
     * @param transformConfig original config
     * @return a rewritten transform config if a rewrite was necessary, otherwise the given transformConfig
     */
    public static TransformConfig rewriteForUpdate(final TransformConfig transformConfig) {

        // quick check if a rewrite is required, if none found just return the original
        // a failing quick check, does not mean a rewrite is necessary
        if (transformConfig.getVersion() != null
            && transformConfig.getVersion().onOrAfter(CONFIG_VERSION_LAST_DEFAULTS_CHANGED)
            && (transformConfig.getPivotConfig() == null || transformConfig.getPivotConfig().getMaxPageSearchSize() == null)) {
            return transformConfig;
        }

        Builder builder = new Builder(transformConfig);

        // call apply rewrite without config, to only allow reading from the builder
        return applyRewriteForUpdate(builder);
    }

    private static TransformConfig applyRewriteForUpdate(Builder builder) {
        // 1. Move pivot.max_page_size_search to settings.max_page_size_search
        migrateMaxPageSearchSize(builder);

        // 2. set dates_as_epoch_millis to true for transforms < 7.11 to keep BWC
        if (builder.getVersion() != null && builder.getVersion().before(TransformConfigVersion.V_7_11_0)) {
            builder.setSettings(
                new SettingsConfig(
                    builder.getSettings().getMaxPageSearchSize(),
                    builder.getSettings().getDocsPerSecond(),
                    true,
                    builder.getSettings().getAlignCheckpoints(),
                    builder.getSettings().getUsePit(),
                    builder.getSettings().getDeduceMappings(),
                    builder.getSettings().getNumFailureRetries(),
                    builder.getSettings().getUnattended(),
                    builder.getSettings().getIndexerRequestTimeout()
                )
            );
        }

        // 3. set align_checkpoints to false for transforms < 7.15 to keep BWC
        if (builder.getVersion() != null && builder.getVersion().before(TransformConfigVersion.V_7_15_0)) {
            builder.setSettings(
                new SettingsConfig(
                    builder.getSettings().getMaxPageSearchSize(),
                    builder.getSettings().getDocsPerSecond(),
                    builder.getSettings().getDatesAsEpochMillis(),
                    false,
                    builder.getSettings().getUsePit(),
                    builder.getSettings().getDeduceMappings(),
                    builder.getSettings().getNumFailureRetries(),
                    builder.getSettings().getUnattended(),
                    builder.getSettings().getIndexerRequestTimeout()
                )
            );
        }

        return builder.setVersion(TransformConfigVersion.CURRENT).build();
    }

    public boolean shouldAutoMigrateMaxPageSearchSize() {
        return getPivotConfig() != null && getPivotConfig().getMaxPageSearchSize() != null;
    }

    public static Builder migrateMaxPageSearchSize(Builder builder) {
        if (builder.getPivotConfig() != null && builder.getPivotConfig().getMaxPageSearchSize() != null) {

            // find maxPageSearchSize value
            Integer maxPageSearchSizeDeprecated = builder.getPivotConfig().getMaxPageSearchSize();
            Integer maxPageSearchSize = builder.getSettings().getMaxPageSearchSize() != null
                ? builder.getSettings().getMaxPageSearchSize()
                : maxPageSearchSizeDeprecated;

            // create a new pivot config but set maxPageSearchSize to null
            builder.setPivotConfig(
                new PivotConfig(builder.getPivotConfig().getGroupConfig(), builder.getPivotConfig().getAggregationConfig(), null)
            );
            // create new settings with maxPageSearchSize
            builder.setSettings(
                new SettingsConfig(
                    maxPageSearchSize,
                    builder.getSettings().getDocsPerSecond(),
                    builder.getSettings().getDatesAsEpochMillis(),
                    builder.getSettings().getAlignCheckpoints(),
                    builder.getSettings().getUsePit(),
                    builder.getSettings().getDeduceMappings(),
                    builder.getSettings().getNumFailureRetries(),
                    builder.getSettings().getUnattended(),
                    builder.getSettings().getIndexerRequestTimeout()
                )
            );
        }
        return builder;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String id;
        private SourceConfig source;
        private DestConfig dest;
        private TimeValue frequency;
        private SyncConfig syncConfig;
        private String description;
        private Map<String, String> headers;
        private TransformConfigVersion transformVersion;
        private Instant createTime;
        private PivotConfig pivotConfig;
        private LatestConfig latestConfig;
        private SettingsConfig settings;
        private Map<String, Object> metadata;
        private RetentionPolicyConfig retentionPolicyConfig;
        private String credentialId;

        public Builder() {}

        public Builder(TransformConfig config) {
            this.id = config.id;
            this.source = config.source;
            this.dest = config.dest;
            this.frequency = config.frequency;
            this.syncConfig = config.syncConfig;
            this.description = config.description;
            this.headers = config.headers;
            this.transformVersion = config.transformVersion;
            this.createTime = config.createTime;
            this.pivotConfig = config.pivotConfig;
            this.latestConfig = config.latestConfig;
            this.settings = config.settings;
            this.metadata = config.metadata;
            this.retentionPolicyConfig = config.retentionPolicyConfig;
            this.credentialId = config.credentialId;
        }

        public Builder setId(String id) {
            this.id = id;
            return this;
        }

        String getId() {
            return id;
        }

        public Builder setSource(SourceConfig source) {
            this.source = source;
            return this;
        }

        SourceConfig getSource() {
            return source;
        }

        public Builder setDest(DestConfig dest) {
            this.dest = dest;
            return this;
        }

        DestConfig getDest() {
            return dest;
        }

        public Builder setFrequency(TimeValue frequency) {
            this.frequency = frequency;
            return this;
        }

        TimeValue getFrequency() {
            return frequency;
        }

        public Builder setSyncConfig(SyncConfig syncConfig) {
            this.syncConfig = syncConfig;
            return this;
        }

        SyncConfig getSyncConfig() {
            return syncConfig;
        }

        public Builder setDescription(String description) {
            this.description = description;
            return this;
        }

        String getDescription() {
            return description;
        }

        public Builder setSettings(SettingsConfig settings) {
            this.settings = settings;
            return this;
        }

        SettingsConfig getSettings() {
            return settings;
        }

        public Builder setMetadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        Map<String, Object> getMetadata() {
            return metadata;
        }

        public Builder setHeaders(Map<String, String> headers) {
            this.headers = headers;
            return this;
        }

        public Map<String, String> getHeaders() {
            return headers;
        }

        public Builder setPivotConfig(PivotConfig pivotConfig) {
            this.pivotConfig = pivotConfig;
            return this;
        }

        PivotConfig getPivotConfig() {
            return pivotConfig;
        }

        public Builder setLatestConfig(LatestConfig latestConfig) {
            this.latestConfig = latestConfig;
            return this;
        }

        public LatestConfig getLatestConfig() {
            return latestConfig;
        }

        Builder setVersion(TransformConfigVersion version) {
            this.transformVersion = version;
            return this;
        }

        TransformConfigVersion getVersion() {
            return transformVersion;
        }

        public Builder setRetentionPolicyConfig(RetentionPolicyConfig retentionPolicyConfig) {
            this.retentionPolicyConfig = retentionPolicyConfig;
            return this;
        }

        public Builder setCredentialId(String credentialId) {
            this.credentialId = credentialId;
            return this;
        }

        public TransformConfig build() {
            return new TransformConfig(
                id,
                source,
                dest,
                frequency,
                syncConfig,
                headers,
                pivotConfig,
                latestConfig,
                description,
                settings,
                metadata,
                retentionPolicyConfig,
                createTime,
                transformVersion == null ? null : transformVersion.toString(),
                credentialId
            );
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }

            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final TransformConfig.Builder that = (TransformConfig.Builder) other;

            return Objects.equals(this.id, that.id)
                && Objects.equals(this.source, that.source)
                && Objects.equals(this.dest, that.dest)
                && Objects.equals(this.frequency, that.frequency)
                && Objects.equals(this.syncConfig, that.syncConfig)
                && Objects.equals(this.headers, that.headers)
                && Objects.equals(this.pivotConfig, that.pivotConfig)
                && Objects.equals(this.latestConfig, that.latestConfig)
                && Objects.equals(this.description, that.description)
                && Objects.equals(this.settings, that.settings)
                && Objects.equals(this.metadata, that.metadata)
                && Objects.equals(this.retentionPolicyConfig, that.retentionPolicyConfig)
                && Objects.equals(this.createTime, that.createTime)
                && Objects.equals(this.transformVersion, that.transformVersion)
                && Objects.equals(this.credentialId, that.credentialId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                id,
                source,
                dest,
                frequency,
                syncConfig,
                headers,
                pivotConfig,
                latestConfig,
                description,
                settings,
                metadata,
                retentionPolicyConfig,
                createTime,
                transformVersion,
                credentialId
            );
        }
    }

    private record ParserContext(String optionalTransformId, TransformParsingContext transformParsingContext) {}
}
