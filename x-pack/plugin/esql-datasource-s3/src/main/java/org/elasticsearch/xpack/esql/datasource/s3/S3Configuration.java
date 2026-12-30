/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasource.s3;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceConfiguration;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition.plaintext;
import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition.secret;

/**
 * Configuration for S3 access including credentials and endpoint settings.
 * <p>
 * The {@code auth} setting selects the mode explicitly — {@code auto}, {@code anonymous},
 * {@code static_credentials}, {@code federated_identity}, or {@code managed_identity}. When omitted it defaults to
 * {@code auto}, which infers the mode from the fields present. Supported modes:
 * <ul>
 *   <li>{@code auth=static_credentials} — access_key + secret_key (optionally session_token for STS temporary credentials)</li>
 *   <li>{@code auth=federated_identity} workload-identity federation via {@code role_arn} (and optionally
 *       {@code jwt_audience}, {@code role_session_name} and {@code sts_endpoint})</li>
 *   <li>{@code auth=anonymous} — anonymous access to public buckets</li>
 *   <li>{@code auth=managed_identity} — the node's instance credentials via the IMDS-family chain
 *       (ECS task role, then EC2 instance profile). Requires the
 *       {@code esql.external.managed_identity.enabled} cluster setting.</li>
 * </ul>
 */
public class S3Configuration extends FileDataSourceConfiguration {

    private static final DataSourceConfigDefinition ACCESS_KEY = secret("access_key");
    private static final DataSourceConfigDefinition SECRET_KEY = secret("secret_key");
    private static final DataSourceConfigDefinition SESSION_TOKEN = secret("session_token");
    private static final DataSourceConfigDefinition ENDPOINT = plaintext("endpoint");
    private static final DataSourceConfigDefinition REGION = plaintext("region");
    private static final DataSourceConfigDefinition ADDRESSING_STYLE = plaintext("addressing_style").asCaseInsensitive();
    private static final DataSourceConfigDefinition ROLE_ARN = plaintext("role_arn").asFederatedAuth();
    private static final DataSourceConfigDefinition ROLE_SESSION_NAME = plaintext("role_session_name").asFederatedAuth();
    private static final DataSourceConfigDefinition JWT_AUDIENCE = plaintext("jwt_audience").asFederatedAuth();
    private static final DataSourceConfigDefinition STS_ENDPOINT = plaintext("sts_endpoint").asFederatedAuth();
    private static final DataSourceConfigDefinition STS_REGION = plaintext("sts_region").asFederatedAuth();

    /** Typed resolved form of the {@code addressing_style} setting, for provider-side switching. */
    public enum AddressingStyleMode {
        /** Path-style when an endpoint override is set; SDK default (virtual-hosted) otherwise. */
        AUTO("auto"),
        /** Always path-style. */
        PATH("path"),
        /** SDK decides; bare-IP endpoints fall back to path-style. */
        VIRTUAL_HOSTED("virtual_hosted");

        private final String wireValue;

        AddressingStyleMode(String wireValue) {
            this.wireValue = wireValue;
        }

        /** Returns the mode for {@code value}, or {@code null} if the value is not recognised. */
        static AddressingStyleMode fromWireValue(String value) {
            for (AddressingStyleMode mode : values()) {
                if (mode.wireValue.equals(value)) {
                    return mode;
                }
            }
            return null;
        }

        /** Accepted wire values in declaration order, for use in error messages. */
        static List<String> canonicalValues() {
            return Arrays.stream(values()).map(m -> m.wireValue).toList();
        }
    }

    // Fields accepted on a data-source PUT. region is kept here for backward-compat storage;
    // the storage provider never reads a data-source-level region (DatasetRewriter.mergeSettings
    // removes it from the _datasource contribution before query time).
    private static final Map<String, DataSourceConfigDefinition> DATA_SOURCE_FIELDS = DataSourceConfigDefinition.mapOf(
        ACCESS_KEY,
        SECRET_KEY,
        SESSION_TOKEN,
        ENDPOINT,
        REGION,
        ADDRESSING_STYLE,
        ROLE_ARN,
        ROLE_SESSION_NAME,
        JWT_AUDIENCE,
        STS_ENDPOINT,
        STS_REGION,
        AUTH
    );

    // Fields consumed at query time. Same set for now; can diverge if region is eventually
    // retired from the data-source vocabulary.
    private static final Map<String, DataSourceConfigDefinition> QUERY_FIELDS = DATA_SOURCE_FIELDS;

    private S3Configuration(Map<String, Object> raw) {
        super(raw, DATA_SOURCE_FIELDS);
    }

    private S3Configuration(Map<String, Object> raw, Set<String> preexistingSecretKeys) {
        super(raw, DATA_SOURCE_FIELDS, preexistingSecretKeys);
    }

    @Override
    protected void validateCredentials(ValidationException errors) {
        // role_session_name, sts_endpoint, and jwt_audience are optional; role_arn is the minimum
        // needed to mint an OIDC token and exchange it for credentials via STS AssumeRoleWithWebIdentity.
        if (hasFederatedAuth()) {
            if (roleArn() == null) {
                errors.addValidationError("role_arn is required when federated authentication settings are configured");
            }
        }
    }

    @Override
    protected void validateSettings(ValidationException errors) {
        String style = addressingStyle();
        if (style != null && AddressingStyleMode.fromWireValue(style) == null) {
            errors.addValidationError(
                "Unsupported addressing_style value ["
                    + style
                    + "]; supported values: ["
                    + String.join(", ", AddressingStyleMode.canonicalValues())
                    + "]"
            );
        }
        DataSourceValidationUtils.validateHttpUrl(endpoint(), ENDPOINT.name(), errors);
        DataSourceValidationUtils.validateHttpUrl(stsEndpoint(), STS_ENDPOINT.name(), errors);
    }

    /** Names of credential (secret) settings accepted on a data source PUT, derived from the field definitions. */
    public static Set<String> secretFieldNames() {
        return secretFieldNamesFrom(DATA_SOURCE_FIELDS);
    }

    /** Names of every setting accepted on a data source PUT. Package-private so the docs coverage test can check them. */
    static Set<String> dataSourceFieldNames() {
        return DATA_SOURCE_FIELDS.keySet();
    }

    /** Names of every query-time storage configuration setting consumed by {@link #fromQueryConfig(Map)}. */
    public static Set<String> queryFieldNames() {
        return QUERY_FIELDS.keySet();
    }

    /** For callers building from a plain map, such as {@code fromFields}: returns {@code null} for null or empty input. */
    public static S3Configuration fromMap(Map<String, Object> raw) {
        return raw == null || raw.isEmpty() ? null : new S3Configuration(raw);
    }

    /** For validating a data source PUT: empty input is not special-cased, so a config with no resolvable auth is rejected. */
    public static S3Configuration fromMap(Map<String, Object> raw, Set<String> preexistingSecretKeys) {
        return new S3Configuration(raw == null ? Map.of() : raw, preexistingSecretKeys);
    }

    /**
     * Lenient factory for query-time configuration maps, which may carry format-level options
     * (e.g. {@code header_row}) alongside storage-level options. Filters unknown keys
     * before construction; cross-field validation (auth/credential conflicts) and the endpoint
     * URL check (which accepts everything the query path accepts, see
     * {@link DataSourceValidationUtils#validateHttpUrl}) still run.
     */
    public static Configured<S3Configuration> fromQueryConfig(Map<String, Object> raw) {
        return filterAndConstruct(raw, QUERY_FIELDS, S3Configuration::new);
    }

    public static S3Configuration fromFields(String accessKey, String secretKey, String endpoint, String region) {
        return fromFields(accessKey, secretKey, endpoint, region, null);
    }

    public static S3Configuration fromFields(String accessKey, String secretKey, String endpoint, String region, String auth) {
        return fromFields(accessKey, secretKey, null, endpoint, region, auth);
    }

    public static S3Configuration fromFields(
        String accessKey,
        String secretKey,
        String sessionToken,
        String endpoint,
        String region,
        String auth
    ) {
        var raw = buildRawMap(
            ACCESS_KEY,
            accessKey,
            SECRET_KEY,
            secretKey,
            SESSION_TOKEN,
            sessionToken,
            ENDPOINT,
            endpoint,
            REGION,
            region,
            AUTH,
            auth
        );
        return raw != null ? fromMap(raw) : null;
    }

    /**
     * Builds a federated workload-identity configuration. {@code roleSessionName}, {@code stsEndpoint}, and
     * {@code stsRegion} are optional.
     */
    public static S3Configuration fromFederatedFields(
        String roleArn,
        String roleSessionName,
        String jwtAudience,
        String stsEndpoint,
        String stsRegion,
        String endpoint,
        String region
    ) {
        var raw = buildRawMap(
            ROLE_ARN,
            roleArn,
            ROLE_SESSION_NAME,
            roleSessionName,
            JWT_AUDIENCE,
            jwtAudience,
            STS_ENDPOINT,
            stsEndpoint,
            STS_REGION,
            stsRegion,
            ENDPOINT,
            endpoint,
            REGION,
            region
        );
        return raw != null ? fromMap(raw) : null;
    }

    public String accessKey() {
        return get(ACCESS_KEY.name());
    }

    public String secretKey() {
        return get(SECRET_KEY.name());
    }

    public String sessionToken() {
        return get(SESSION_TOKEN.name());
    }

    public String endpoint() {
        return get(ENDPOINT.name());
    }

    public String region() {
        return get(REGION.name());
    }

    /**
     * The raw {@code addressing_style} string, or {@code null} when absent. Prefer
     * {@link #resolveAddressingStyle()} in provider code that switches on the result.
     */
    public String addressingStyle() {
        return get(ADDRESSING_STYLE.name());
    }

    /**
     * Resolves the {@code addressing_style} setting to a typed enum for provider-side switching.
     * Both absent ({@code null}) and the explicit value {@code "auto"} map to {@link AddressingStyleMode#AUTO}.
     */
    public AddressingStyleMode resolveAddressingStyle() {
        String style = addressingStyle();
        if (style == null) {
            return AddressingStyleMode.AUTO;
        }
        AddressingStyleMode mode = AddressingStyleMode.fromWireValue(style);
        return mode != null ? mode : AddressingStyleMode.AUTO;
    }

    /** The IAM role ARN to assume via STS {@code AssumeRoleWithWebIdentity} on the federated auth path. */
    public String roleArn() {
        return get(ROLE_ARN.name());
    }

    /** Optional session name for the assumed-role session; a default is used when absent. */
    public String roleSessionName() {
        return get(ROLE_SESSION_NAME.name());
    }

    /** Optional override for audience passed to the workload-identity issuer when minting the OIDC token
     *  presented to STS; defaults to {@code sts.amazonaws.com}. */
    public String jwtAudience() {
        return get(JWT_AUDIENCE.name());
    }

    /** Optional STS endpoint override (e.g. a regional endpoint or test fixture); defaults to the SDK resolution. */
    public String stsEndpoint() {
        return get(STS_ENDPOINT.name());
    }

    /**
     * Optional region for the STS client, independent of the dataset {@link #region()}. STS uses regional endpoints
     * ({@code sts.<region>.amazonaws.com}), so this allows assuming the role through a different region than the
     * dataset. When unset, the dataset region is used (which also keeps STS in the dataset's AWS partition).
     */
    public String stsRegion() {
        return get(STS_REGION.name());
    }

    @Override
    public boolean hasCredentials() {
        return hasStoredSecret(ACCESS_KEY.name()) && hasStoredSecret(SECRET_KEY.name());
    }

    static final String UNRESOLVED_AUTH_MESSAGE = "S3 data source requires credentials: set access_key and secret_key "
        + "(optionally session_token for STS temporary credentials); "
        + "set auth=anonymous for public buckets; "
        + "set auth=managed_identity to use the node's instance role "
        + "(requires the esql.external.managed_identity.enabled cluster setting); "
        + "or configure federated authentication with role_arn";

    @Override
    public String unresolvedAuthMessage() {
        return UNRESOLVED_AUTH_MESSAGE;
    }
}
