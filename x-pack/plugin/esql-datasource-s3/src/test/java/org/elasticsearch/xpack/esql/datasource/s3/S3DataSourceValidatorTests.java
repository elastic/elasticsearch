/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.endpoints.S3EndpointParams;
import software.amazon.awssdk.services.s3.endpoints.S3EndpointProvider;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.datasources.DecompressionCodecRegistry;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractDataSourceValidatorTests;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.io.InputStream;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class S3DataSourceValidatorTests extends AbstractDataSourceValidatorTests {

    private final DataSourceValidator validator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
        .withResourceCheck(S3ResourceCheck::validate)
        .withDatasourceCheck((config, errors) -> S3EndpointCheck.validate((S3Configuration) config, hostAndPort -> false, errors));

    @Override
    protected DataSourceValidator validator() {
        return validator;
    }

    @Override
    protected String expectedType() {
        return "s3";
    }

    @Override
    protected Map<String, Object> sampleConfigWithAllSecrets() {
        return Map.of("access_key", "AKIA_sample", "secret_key", "wJal_sample", "session_token", "FwoG_sample", "region", "us-east-1");
    }

    @Override
    protected Set<String> expectedSecretFieldNames() {
        return Set.of("access_key", "secret_key", "session_token");
    }

    @Override
    protected String sampleResource() {
        return "s3://bucket/path/*.parquet";
    }

    @Override
    protected String wrongSchemeResource() {
        return "gs://bucket/path";
    }

    @Override
    protected Map<String, DataSourceSetting> storedSettingsFromSampleConfig() {
        return S3Configuration.fromMap(sampleConfigWithAllSecrets()).toStoredSettings();
    }

    @Override
    protected Map<String, Object> datasetSettingsWithMultipleErrors() {
        return Map.of("error_mode", "banana", "schema_sample_size", "abc");
    }

    // Must stay in sync with CsvDataSourcePlugin.FORMAT_CONFIG_KEYS. Direct reference is not
    // possible due to cross-plugin test dependency constraints; CsvFormatReaderRecognizedKeysTests
    // enforces the canonical set against the reader's RECOGNIZED_KEYS.
    private static final Set<String> CSV_CONFIG_KEYS = Set.of(
        "delimiter",
        "quote",
        "escape",
        "comment",
        "null_value",
        "encoding",
        "datetime_format",
        "max_field_size",
        "multi_value_syntax",
        "header_row",
        "column_prefix",
        "trim_spaces",
        "schema_sample_size",
        "skip_rows"
    );

    // The real production resolver (FormatConfigKeyResolver.of, the same factory EsqlPlugin uses),
    // wired here with a single known format: csv, mapped from the ".csv" extension, with
    // CSV_CONFIG_KEYS as its config keys. Only CSV_CONFIG_KEYS is a local copy, because cross-plugin
    // test deps forbid importing the CSV plugin; the resolver behavior itself is the production code.
    private static final FileDataSourceValidator.FormatConfigKeyResolver CSV_RESOLVER = FileDataSourceValidator.FormatConfigKeyResolver.of(
        Map.of("csv", CSV_CONFIG_KEYS),
        Map.of(".csv", "csv")
    );

    // Expected known-format set for unknown-format error assertions; matches CSV_RESOLVER.knownFormats().
    private static final Set<String> KNOWN_FORMATS = Set.of("csv");

    private final DataSourceValidator formatAwareValidator = new FileDataSourceValidator(
        "s3",
        S3Configuration::fromMap,
        Set.of("s3", "s3a", "s3n")
    ).withFormatConfigKeyResolver(CSV_RESOLVER).withFormatReaderRegistry(csvGzipRegistry());

    /**
     * Registry the production validator uses for compound-extension inference. Mockito stub: only
     * {@link FormatReader#formatName()}, {@link FormatReader#fileExtensions()}, and
     * {@link FormatReader#supportsWholeFileCompression()} are consulted.
     */
    private static FormatReaderRegistry csvGzipRegistry() {
        FormatReader csv = mock(FormatReader.class);
        when(csv.formatName()).thenReturn("csv");
        when(csv.fileExtensions()).thenReturn(List.of(".csv"));
        when(csv.supportsWholeFileCompression()).thenReturn(true);
        DecompressionCodecRegistry codecs = new DecompressionCodecRegistry();
        codecs.register(new DecompressionCodec() {
            @Override
            public String name() {
                return "gzip";
            }

            @Override
            public List<String> extensions() {
                return List.of(".gz");
            }

            @Override
            public InputStream decompress(InputStream raw) {
                return raw;
            }
        });
        FormatReaderRegistry registry = new FormatReaderRegistry(codecs);
        registry.registerLazy("csv", (s, bf) -> csv, Settings.EMPTY, null);
        registry.registerExtension(".csv", "csv");
        return registry;
    }

    public void testValidateDatasourceWithCredentials() {
        var result = validator.validateDatasource(Map.of("access_key", "AKIA123", "secret_key", "secret", "region", "us-east-1"));
        assertTrue(result.get("access_key").secret());
        assertEquals("AKIA123", result.get("access_key").rawValue());
        assertTrue(result.get("secret_key").secret());
        assertEquals("us-east-1", result.get("region").nonSecretValue());
        assertFalse(result.get("region").secret());
    }

    @Override
    protected String emptySettingsRejectionMessage() {
        return S3Configuration.UNRESOLVED_AUTH_MESSAGE;
    }

    public void testValidateDatasourceEmptyAcceptedWhenSecretsCarriedForward() {
        var result = validator.validateDatasource(Map.of(), Set.of("access_key", "secret_key"));
        assertTrue(result.isEmpty());
    }

    public void testValidateDatasourceRejectsUnknown() {
        expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("bucket", "x")));
    }

    public void testValidateDatasourceRejectsInvalidAuth() {
        expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("auth", "oauth2")));
    }

    public void testValidateDatasourceRejectsInvalidAddressingStyle() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "ftp_style"))
        );
        assertThat(e.getMessage(), containsString("Unsupported addressing_style value [ftp_style]"));
    }

    public void testValidateDatasourceAuthCaseInsensitive() {
        var result = validator.validateDatasource(Map.of("auth", "ANONYMOUS"));
        assertEquals("anonymous", result.get("auth").nonSecretValue());  // case-insensitive fields normalized to lowercase
        assertFalse(result.get("auth").secret());
    }

    public void testValidateDatasourceAnonymousNeedsNoCredentials() {
        var result = validator.validateDatasource(Map.of("auth", "anonymous"));
        assertEquals(Set.of("auth"), result.keySet());
        assertEquals("anonymous", result.get("auth").nonSecretValue());
        assertFalse(result.get("auth").secret());
    }

    public void testValidateDatasourceCanonicalizesDeprecatedAuthNone() {
        // The CRUD store path canonicalizes a deprecated alias and warns: the stored (GET-returned) value is canonical.
        var result = validator.validateDatasource(Map.of("auth", "none"));
        assertEquals("anonymous", result.get("auth").nonSecretValue());
        assertWarnings("auth value [none] is deprecated; the canonical value is [anonymous]");
    }

    public void testValidateDatasourceCanonicalizesDeprecatedWorkloadIdentity() {
        var enabledValidator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withManagedIdentityEnabled(() -> true);
        var result = enabledValidator.validateDatasource(Map.of("auth", "workload_identity", "region", "us-east-1"));
        assertEquals("managed_identity", result.get("auth").nonSecretValue());
        assertWarnings("auth value [workload_identity] is deprecated; the canonical value is [managed_identity]");
    }

    public void testValidateDatasourceAnonymousConflict() {
        expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("auth", "anonymous", "access_key", "AKIA123", "secret_key", "secret"))
        );
    }

    public void testValidateDatasourceRejectsManagedIdentityWhenDisabled() {
        // default validator has managed identity disabled
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("auth", "managed_identity", "region", "us-east-1"))
        );
        assertThat(e.getMessage(), containsString("esql.external.managed_identity.enabled"));
    }

    public void testValidateDatasourceRejectsDeprecatedWorkloadIdentityWhenDisabled() {
        // The deprecated alias canonicalizes to managed_identity, so the disabled-gate still catches it (and warns).
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("auth", "workload_identity", "region", "us-east-1"))
        );
        assertThat(e.getMessage(), containsString("esql.external.managed_identity.enabled"));
        assertWarnings("auth value [workload_identity] is deprecated; the canonical value is [managed_identity]");
    }

    public void testValidateDatasourceAcceptsManagedIdentityWhenEnabled() {
        var managedIdentityValidator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withManagedIdentityEnabled(() -> true);
        var result = managedIdentityValidator.validateDatasource(Map.of("auth", "managed_identity", "region", "us-east-1"));
        assertEquals("managed_identity", result.get("auth").nonSecretValue());
        assertFalse(result.get("auth").secret());
    }

    public void testValidateDatasourceManagedIdentityConflictWithCredentials() {
        var managedIdentityValidator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withManagedIdentityEnabled(() -> true);
        expectThrows(
            ValidationException.class,
            () -> managedIdentityValidator.validateDatasource(
                Map.of("auth", "managed_identity", "access_key", "AKIA123", "secret_key", "secret")
            )
        );
    }

    public void testValidateDatasourceRejectsExplicitFederatedWhenDisabled() {
        // default validator has federated authentication disabled
        var federatedConfig = Map.<String, Object>of(
            "auth",
            "federated_identity",
            "role_arn",
            "arn:aws:iam::123456789012:role/example",
            "jwt_audience",
            "sts.amazonaws.com",
            "region",
            "us-east-1"
        );
        var e = expectThrows(ValidationException.class, () -> validator.validateDatasource(federatedConfig));
        assertThat(e.getMessage(), containsString("esql.external.federated_identity.enabled"));
    }

    public void testValidateDatasourceRejectsImplicitFederatedWhenDisabled() {
        // default validator has federated authentication disabled
        var federatedConfig = Map.<String, Object>of(
            "role_arn",
            "arn:aws:iam::123456789012:role/example",
            "jwt_audience",
            "sts.amazonaws.com",
            "region",
            "us-east-1"
        );
        var e = expectThrows(ValidationException.class, () -> validator.validateDatasource(federatedConfig));
        assertThat(e.getMessage(), containsString("esql.external.federated_identity.enabled"));
    }

    public void testValidateDatasourceAcceptsFederatedWhenEnabled() {
        var federatedValidator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withFederatedIdentityEnabled(() -> true);
        var result = federatedValidator.validateDatasource(
            Map.of(
                "auth",
                "federated_identity",
                "role_arn",
                "arn:aws:iam::123456789012:role/example",
                "jwt_audience",
                "sts.amazonaws.com",
                "region",
                "us-east-1"
            )
        );
        assertEquals("arn:aws:iam::123456789012:role/example", result.get("role_arn").nonSecretValue());
        assertFalse(result.get("role_arn").secret());
    }

    public void testValidateDatasourceWithSessionToken() {
        var result = validator.validateDatasource(
            Map.of("access_key", "AKIA123", "secret_key", "secret", "session_token", "FwoGZXIvYXdz", "region", "us-east-1")
        );
        assertTrue(result.get("session_token").secret());
        assertEquals("FwoGZXIvYXdz", result.get("session_token").rawValue());
        assertTrue(result.get("access_key").secret());
    }

    public void testValidateDatasourceSessionTokenConflictsWithAuthNone() {
        expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("auth", "anonymous", "session_token", "FwoGZXIvYXdz"))
        );
    }

    public void testValidateDatasourceAccumulatesMultipleErrors() {
        // Complete credentials keep auto resolvable, so the only accumulated errors are the two distinct unknown fields.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("unknown_field", "x", "also_unknown", "y", "access_key", "ak", "secret_key", "sk"))
        );
        assertEquals(2, e.validationErrors().size());
    }

    public void testValidateDatasourceSkipsNullValues() {
        var settings = new HashMap<String, Object>();
        // auth=anonymous makes the credential-less config resolvable; the null-skipping behavior is what's under test.
        settings.put("auth", "anonymous");
        settings.put("region", "us-east-1");
        settings.put("endpoint", null);
        var result = validator.validateDatasource(settings);
        assertEquals("us-east-1", result.get("region").nonSecretValue());
        assertNull(result.get("endpoint"));
    }

    // Dataset settings return plain values, not DataSourceSetting — datasets never contain secrets.
    // Credentials are inherited from the parent datasource at query time. The return type enforces this
    // at compile time: validateDataset() returns Map<String, Object>, not Map<String, DataSourceSetting>.
    public void testValidateDatasetValid() {
        Map<String, Object> result = validator.validateDataset(
            Map.of(),
            "s3://bucket/path/*.parquet",
            Map.of("partition_detection", "hive")
        );
        assertEquals("hive", result.get("partition_detection"));
    }

    public void testValidateDatasetExclusionSettingsValid() {
        Map<String, Object> result = validator.validateDataset(
            Map.of(),
            "s3://bucket/path/*.parquet",
            Map.of("file_exclusions", List.of("**/_*", "**/.*", "**/_temporary/**"))
        );
        assertEquals(
            "stored verbatim, since patterns are case-sensitive user data",
            List.of("**/_*", "**/.*", "**/_temporary/**"),
            result.get("file_exclusions")
        );
    }

    /** The empty list is a legitimate value: exclude nothing. */
    public void testValidateDatasetExclusionSettingsAcceptEmptyList() {
        Map<String, Object> result = validator.validateDataset(Map.of(), "s3://b/p", Map.of("file_exclusions", List.of()));
        assertEquals(List.of(), result.get("file_exclusions"));
    }

    /** Entries are ordinary resource patterns, so a directory pattern is legal rather than refused. */
    public void testValidateDatasetExclusionAcceptsADirectoryPattern() {
        Map<String, Object> result = validator.validateDataset(
            Map.of(),
            "s3://b/p",
            Map.of("file_exclusions", List.of("**/_temporary/**"))
        );
        assertEquals(List.of("**/_temporary/**"), result.get("file_exclusions"));
    }

    public void testValidateDatasetExclusionRejectsAnUnparseablePattern() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("file_exclusions", List.of("a[b")))
        );
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.getMessage(), containsString("must contain only valid patterns"));
        assertThat(e.getMessage(), containsString("unterminated character class"));
    }

    /** A shape problem is reported once, by the list validator, not twice by the owning parser as well. */
    public void testValidateDatasetExclusionRejectsNonListWithOneMessage() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("file_exclusions", "**/_*"))
        );
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.getMessage(), containsString("must be a JSON array of strings"));
    }

    public void testValidateDatasetExclusionRejectsNonStringElementWithOneMessage() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("file_exclusions", List.of(42)))
        );
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.getMessage(), containsString("must be a JSON array of non-empty strings"));
    }

    public void testValidateDatasetPartitionDetectionInvalid() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "banana"))
        );
        // One actionable message, not that message plus Enum.valueOf's raw "No enum constant ...".
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.getMessage(), not(containsString("No enum constant")));
    }

    public void testValidateDatasetPartitionDetectionAllValues() {
        for (String strategy : new String[] { "auto", "hive", "none", "AUTO", "HIVE", "NONE" }) {
            assertEquals(
                strategy,
                validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", strategy)).get("partition_detection")
            );
        }
        // template carries its path template with it; on its own it would be a strategy that detects nothing.
        for (String strategy : new String[] { "template", "TEMPLATE" }) {
            assertEquals(
                strategy,
                validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", strategy, "partition_path", "{year}"))
                    .get("partition_detection")
            );
        }
    }

    /**
     * The combinations in which one of the partition settings would be silently ignored. Rejected at registration
     * only — {@code PartitionConfig.fromConfig} still resolves them leniently so datasets stored before this
     * validation existed keep reading.
     */
    public void testValidateDatasetRejectsSilentlyIgnoredPartitionSettings() {
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "template"))
        );
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "none", "partition_path", "{year}"))
        );
        // hive never reads a path template, so storing one would store a setting that does nothing.
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_path", "{year}"))
        );
    }

    /**
     * {@code hive_partitioning} is a deprecated no-op: any value alongside any {@code partition_detection} is
     * accepted without error, and a deprecation warning is emitted. The message is value-aware: {@code false} names
     * the canonical replacement; any other value tells the user to simply remove the key.
     */
    public void testValidateDatasetAcceptsHivePartitioningWithAnyStrategy() {
        // false: names the replacement setting
        for (Object value : List.of("false", false)) {
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "hive_partitioning", value));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "none", "hive_partitioning", value));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
            // alongside a partition_path (formerly rejected when hive_partitioning:false)
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("hive_partitioning", value, "partition_path", "{year}"));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
        }
        // non-false: tells the user to remove the key (canonical booleans plus junk values)
        for (Object value : List.of("true", true, "yes", "banana")) {
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "hive_partitioning", value));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE);
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "none", "hive_partitioning", value));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE);
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("hive_partitioning", value, "partition_path", "{year}"));
            assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE);
        }
    }

    public void testValidateDatasetSchemeCaseInsensitive() {
        // URI schemes are case-insensitive, consistent with DataSourceCapabilities.supportsScheme()
        assertNotNull(validator.validateDataset(Map.of(), "S3://bucket/path", Map.of()));
    }

    public void testValidateDatasetAllSchemes() {
        for (String uri : new String[] { "s3://b/p", "s3a://b/p", "s3n://b/p" }) {
            assertNotNull(validator.validateDataset(Map.of(), uri, Map.of()));
        }
    }

    public void testValidateDatasetRejectsSchemePrefixCollision() {
        // The validator must compare against the full "scheme://" form, not just the scheme name,
        // so that resources whose names begin with a known scheme but are not actually that scheme
        // (e.g. "s3foo://...") are correctly rejected.
        for (String uri : new String[] { "s3foo://b/p", "s3abc://b/p", "s3n123://b/p" }) {
            expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), uri, Map.of()));
        }
    }

    public void testValidateDatasetSchemeIsCaseInsensitive() {
        for (String uri : new String[] { "S3://b/p", "S3A://b/p", "S3N://b/p", "S3a://b/p" }) {
            assertNotNull(validator.validateDataset(Map.of(), uri, Map.of()));
        }
    }

    public void testValidateDatasetRejectsUnknown() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("format", "parquet")));
    }

    public void testValidateDatasetErrorModeAllValues() {
        for (String mode : new String[] { "fail_fast", "skip_row", "null_field", "FAIL_FAST", "SKIP_ROW", "NULL_FIELD" }) {
            assertEquals(mode, validator.validateDataset(Map.of(), "s3://b/p", Map.of("error_mode", mode)).get("error_mode"));
        }
    }

    public void testValidateDatasetErrorModeInvalid() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("error_mode", "banana")));
    }

    public void testValidateDatasetErrorModeEmpty() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("error_mode", "")));
    }

    public void testValidateDatasetPartitionDetectionEmpty() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "")));
    }

    public void testValidateDatasetSchemaSampleSize() {
        assertEquals(50, validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", 50)).get("schema_sample_size"));
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", 0)));
        // The bound must admit the readers' own default (20000); it used to stop at 1000, which made every value
        // from 1001 up -- including the default -- unregisterable. See FileDataSourceValidatorSampleSizeBoundTests.
        assertEquals(1001, validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", 1001)).get("schema_sample_size"));
        // The bound must admit CSV's default (40000, raised from 20000 when its two sampling windows were
        // merged into one); NDJSON's own default (20000) sits well under it
        // either way. See FileDataSourceValidatorSampleSizeBoundTests.
        assertEquals(
            40_000,
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", 40_000)).get("schema_sample_size")
        );
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", 40_001))
        );
    }

    public void testValidateDatasetSchemaSampleSizeNonNumber() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_sample_size", "abc")));
    }

    public void testValidateDatasetAccumulatesResourceAndFieldErrors() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "gs://wrong-scheme", Map.of("error_mode", "banana"))
        );
        assertEquals(2, e.validationErrors().size());
    }

    public void testSchemeFailureDoesNotAlsoReportFormatKeysUnknown() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "gs://wrong-scheme/data.csv", Map.of("delimiter", "|"))
        );
        // One error only: the scheme. `delimiter` is real CSV vocabulary; it must not appear as unknown.
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.validationErrors().get(0), containsString("must use one of the supported URI schemes"));
    }

    public void testSchemeFailureDoesNotAlsoReportSchemaSampleSizeUnknown() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "/tmp/fixtures/simple.csv", Map.of("schema_sample_size", 500))
        );
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.validationErrors().get(0), containsString("must use one of the supported URI schemes"));
    }

    public void testSchemeFailureStillAccumulatesInvalidCoordinatorValue() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "gs://wrong-scheme/data.csv", Map.of("error_mode", "banana"))
        );
        assertThat(e.validationErrors(), hasSize(2));
        assertThat(e.validationErrors(), hasItem(containsString("must use one of the supported URI schemes")));
        // The second error is a value error, not an unknown-setting error: error_mode is a coordinator
        // key and its value is independently validated regardless of the resource scheme.
        assertThat(e.validationErrors(), hasItem(containsString("Invalid value for [error_mode]")));
    }

    // --- Coordinator data-shape key validation (strict, via the owning query-path parsers) ---

    public void testValidateDatasetSchemaResolutionAllValues() {
        for (String v : new String[] { "first_file_wins", "strict", "union_by_name", "FIRST_FILE_WINS", "Union_By_Name" }) {
            assertEquals(v, validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_resolution", v)).get("schema_resolution"));
        }
    }

    public void testValidateDatasetSchemaResolutionInvalid() {
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_resolution", "banana"))
        );
    }

    public void testValidateDatasetFileSortByRequiresFirstFileWins() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_resolution", "union_by_name", "file_sort_by", "list"))
        );
        assertThat(e.getMessage(), containsString("file_sort_by"));
        assertThat(e.getMessage(), containsString("file_order"));
        assertThat(e.getMessage(), containsString("first_file_wins"));
    }

    public void testValidateDatasetFileOrderRequiresFirstFileWins() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("schema_resolution", "strict", "file_order", "desc"))
        );
        assertThat(e.getMessage(), containsString("file_sort_by"));
        assertThat(e.getMessage(), containsString("file_order"));
        assertThat(e.getMessage(), containsString("first_file_wins"));
    }

    public void testValidateDatasetOmittedSchemaResolutionMaterializesFirstFileWins() {
        Map<String, Object> first = validator.validateDataset(Map.of(), "s3://b/p", Map.of());
        Map<String, Object> second = validator.validateDataset(Map.of(), "s3://b/p", Map.of());
        assertEquals("first_file_wins", first.get("schema_resolution"));
        assertEquals(first, second);
    }

    public void testValidateDatasetFileSortByAcceptedWhenSchemaResolutionOmitted() {
        Map<String, Object> result = validator.validateDataset(Map.of(), "s3://b/p", Map.of("file_sort_by", "name"));
        assertEquals("first_file_wins", result.get("schema_resolution"));
        assertEquals("name", result.get("file_sort_by"));
    }

    public void testValidateDatasetFileSortByAcceptedWithFirstFileWins() {
        Map<String, Object> result = validator.validateDataset(
            Map.of(),
            "s3://b/p",
            Map.of("schema_resolution", "first_file_wins", "file_sort_by", "mtime", "file_order", "desc")
        );
        assertEquals("first_file_wins", result.get("schema_resolution"));
        assertEquals("mtime", result.get("file_sort_by"));
        assertEquals("desc", result.get("file_order"));
    }

    public void testValidateDatasetUnknownFileSortByRejected() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("schema_resolution", "first_file_wins", "file_sort_by", "created_time")
            )
        );
        assertThat(e.getMessage(), containsString("Unknown file_sort_by value [created_time]"));
        assertThat(e.getMessage(), containsString("list, name, mtime"));
    }

    public void testValidateDatasetLegacySortByAndOrderAreUnknownSettings() {
        var sortBy = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("sort_by", "name"))
        );
        assertThat(sortBy.getMessage(), containsString("unknown setting [sort_by]"));
        var order = expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("order", "desc")));
        assertThat(order.getMessage(), containsString("unknown setting [order]"));
    }

    public void testValidateDatasetMaxErrors() {
        // A bare budget without error_mode is refused — the mode is the user's decision.
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_errors", "100")));
    }

    public void testValidateDatasetMaxErrorsWithExplicitMode() {
        assertEquals(
            "100",
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_errors", "100", "error_mode", "skip_row")).get("max_errors")
        );
    }

    public void testValidateDatasetMaxErrorsNonNumber() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_errors", "abc")));
    }

    public void testValidateDatasetMaxErrorRatio() {
        // A bare budget without error_mode is refused — the mode is the user's decision.
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_error_ratio", "0.1")));
    }

    public void testValidateDatasetMaxErrorRatioWithExplicitMode() {
        assertEquals(
            "0.1",
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_error_ratio", "0.1", "error_mode", "null_field"))
                .get("max_error_ratio")
        );
    }

    public void testValidateDatasetMaxErrorRatioOutOfRange() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_error_ratio", "2.0")));
    }

    public void testValidateDatasetErrorBudgetConflictsWithFailFast() {
        // fail_fast always aborts on the first error, so a budget key is a contradiction the parser rejects.
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("error_mode", "fail_fast", "max_errors", "10"))
        );
    }

    public void testValidateDatasetPartitionPath() {
        assertEquals(
            "{year}/{month}",
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "{year}/{month}")).get("partition_path")
        );
        assertEquals(
            "dt={year}-{month}-{day}",
            validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("partition_detection", "template", "partition_path", "dt={year}-{month}-{day}")
            ).get("partition_path")
        );
    }

    public void testValidateDatasetRejectsPlaceholderlessPartitionPath() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "year/month"))
        );
        assertThat(e.getMessage(), containsString("partition_path"));
        assertThat(e.getMessage(), containsString("names no columns"));

        ValidationException autoComposite = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "year={year}"))
        );
        assertThat(autoComposite.getMessage(), containsString("partition_path"));
        assertThat(autoComposite.getMessage(), containsString("template"));
    }

    public void testValidateDatasetRejectsGlobShapedPartitionPath() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "{year}/{month}/*.csv"))
        );
        assertThat(e.getMessage(), containsString("partition_path"));
        assertThat(e.getMessage(), containsString("*.csv"));
    }

    public void testValidateDatasetRejectsDuplicatePlaceholderPartitionPath() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "{year}/junk/{year}"))
        );
        assertThat(e.getMessage(), containsString("partition_path"));
        assertThat(e.getMessage(), containsString("more than once"));
    }

    public void testValidateDatasetPartitionSpec() {
        assertEquals(
            "year(ts), month(ts), day(ts)",
            validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("partition_detection", "hive", "partition_spec", "year(ts), month(ts), day(ts)")
            ).get("partition_spec")
        );
        assertEquals(
            "aws-region=region",
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_spec", "aws-region=region"))
                .get("partition_spec")
        );
        assertEquals(
            "year(ts)",
            validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("partition_detection", "template", "partition_path", "{year}/{month}", "partition_spec", "year(ts)")
            ).get("partition_spec")
        );
        assertEquals(
            "year(ts), month(ts), day(ts), hour(ts), lag(ts, 15m)",
            validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("partition_detection", "hive", "partition_spec", "year(ts), month(ts), day(ts), hour(ts), lag(ts, 15m)")
            ).get("partition_spec")
        );
    }

    public void testValidateDatasetPartitionSpecRejectsLagWithoutBind() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_spec", "lag(nope, 15m)"))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("nope"));
        e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://b/p",
                Map.of("partition_detection", "hive", "partition_spec", "year(ts), key=lag(ts, 15m)")
            )
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("lag"));
    }

    public void testValidateDatasetPartitionSpecRejectsUnknownTransform() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_spec", "bucket(ts)"))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("bucket"));
        assertThat(e.getMessage(), containsString("identity, year, month, day, hour"));
    }

    public void testValidateDatasetPartitionSpecRejectsNonePlusSpec() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "none", "partition_spec", "year(ts)"))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("remove [partition_spec]"));
        assertThat(e.getMessage(), containsString("enable partition detection"));
    }

    public void testValidateDatasetPartitionSpecNonePlusUnparseableReportsContradiction() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "none", "partition_spec", "bucket(ts)"))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("remove [partition_spec]"));
        assertThat(e.getMessage(), not(containsString("unknown transform")));
    }

    public void testValidateDatasetPartitionSpecRejectsTemplateKeyMismatch() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_path", "{yyy}/{mo}", "partition_spec", "year(ts)"))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("year"));
        assertThat(e.getMessage(), containsString("partition_path"));
    }

    public void testValidateDatasetPartitionSpecRejectsNonString() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_spec", 42))
        );
        assertThat(e.getMessage(), containsString("partition_spec"));
        assertThat(e.getMessage(), containsString("non-empty string"));
    }

    public void testValidateDatasetPartitionSpecRejectsLegacyUnits() {
        for (String unit : List.of("second", "millis", "micros")) {
            ValidationException e = expectThrows(
                ValidationException.class,
                () -> validator.validateDataset(
                    Map.of(),
                    "s3://b/p",
                    Map.of("partition_detection", "hive", "partition_spec", "year(start, " + unit + ")")
                )
            );
            assertThat(e.getMessage(), containsString("partition_spec"));
            assertThat(e.getMessage(), containsString("unknown unit [" + unit + "]"));
            assertThat(e.getMessage(), containsString("epoch_second"));
            assertThat(e.getMessage(), containsString("epoch_millis"));
        }
    }

    public void testValidateDatasetPartitionSpecHiveUnknownKeyIsAccepted() {
        // Hive keys are not known until list time; PUT must not reject them.
        assertEquals(
            "yyy=year(ts)",
            validator.validateDataset(Map.of(), "s3://b/p", Map.of("partition_detection", "hive", "partition_spec", "yyy=year(ts)"))
                .get("partition_spec")
        );
    }

    /**
     * The raw value is stored as-is (so stored datasets round-trip correctly), and a deprecation warning is emitted.
     *
     * <p>Note: {@code assertWarnings} captures the deprecation-log stream, not the HTTP response header.
     * In production, {@code DatasetService.validatePutDataset} calls {@code validateDataset} twice per PUT (pre-CAS
     * and inside the CAS task), so the warning fires twice; {@code ThreadContext.putResponse} then deduplicates it to
     * a single response header. That dedup is not exercised here — it requires a full REST integration test.
     */
    public void testValidateDatasetHivePartitioning() {
        assertEquals(false, validator.validateDataset(Map.of(), "s3://b/p", Map.of("hive_partitioning", false)).get("hive_partitioning"));
        assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE);
        assertEquals(true, validator.validateDataset(Map.of(), "s3://b/p", Map.of("hive_partitioning", true)).get("hive_partitioning"));
        assertWarnings(FileDataSourceValidator.HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE);
    }

    public void testValidateDatasetTargetSplitSize() {
        assertEquals("64mb", validator.validateDataset(Map.of(), "s3://b/p", Map.of("target_split_size", "64mb")).get("target_split_size"));
    }

    public void testValidateDatasetTargetSplitSizeInvalid() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("target_split_size", "abc")));
    }

    public void testValidateDatasetTargetSplitSizeUnitlessRejected() {
        // ByteSizeValue requires a unit suffix; a bare number is rejected.
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("target_split_size", "1024")));
    }

    public void testValidateDatasetMaxSplitProbesAboveTheCeilingRejected() {
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_split_probes", "10001")));
    }

    /**
     * A window that fits the budget against the default probe count, and one that does not. The absent key has to
     * be resolved to its default for the second to be caught here rather than at query time.
     */
    public void testValidateDatasetProbeBudgetCountsTheAbsentKeysDefault() {
        assertEquals("4mb", validator.validateDataset(Map.of(), "s3://b/p", Map.of("split_probe_window", "4mb")).get("split_probe_window"));
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("split_probe_window", "8mb")));
    }

    /** Two values each acceptable alone, rejected for the reads they ask for together. */
    public void testValidateDatasetProbeBudgetRejectsTheProductOfTwoValidKeys() {
        assertEquals("1mb", validator.validateDataset(Map.of(), "s3://b/p", Map.of("split_probe_window", "1mb")).get("split_probe_window"));
        assertEquals("8000", validator.validateDataset(Map.of(), "s3://b/p", Map.of("max_split_probes", "8000")).get("max_split_probes"));
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("split_probe_window", "1mb", "max_split_probes", "8000"))
        );
    }

    public void testReaderStaysExternalOnly() {
        // reader remains an EXTERNAL-only dev knob: it is never accepted as a dataset setting, with or
        // without a format-aware validator.
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("reader", "java")));
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://b/data.csv", Map.of("reader", "java"))
        );
    }

    public void testNoResolverRejectsFormat() {
        // Without a FormatConfigKeyResolver the validator cannot validate a format value, so format
        // (and any format-specific key) is rejected, preserving pre-feature behavior.
        expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://b/p", Map.of("format", "csv")));
    }

    // --- Format-aware validation tests ---

    public void testFormatAwareValidatorAcceptsCsvDelimiter() {
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorAcceptsMultipleCsvOptions() {
        var result = formatAwareValidator.validateDataset(
            Map.of(),
            "s3://bucket/data.csv",
            Map.of("delimiter", "|", "quote", "'", "header_row", false)
        );
        assertEquals("|", result.get("delimiter"));
        assertEquals("'", result.get("quote"));
        assertEquals(false, result.get("header_row"));
    }

    public void testFormatAwareValidatorAcceptsMixOfBaseAndFormatFields() {
        var result = formatAwareValidator.validateDataset(
            Map.of(),
            "s3://bucket/data.csv",
            Map.of("partition_detection", "hive", "delimiter", ";")
        );
        assertEquals("hive", result.get("partition_detection"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorRejectsCsvFieldOnNonCsvResource() {
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.parquet", Map.of("delimiter", ";"))
        );
    }

    public void testFormatAwareValidatorRejectsUnknownFieldOnCsvResource() {
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("nonexistent_field", "value"))
        );
    }

    public void testFormatAwareValidatorHandlesCompoundExtension() {
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.csv.gz", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorBaseFieldsStillWork() {
        var result = formatAwareValidator.validateDataset(
            Map.of(),
            "s3://bucket/data.csv",
            Map.of("partition_detection", "hive", "error_mode", "skip_row", "schema_sample_size", 50)
        );
        assertEquals("hive", result.get("partition_detection"));
        assertEquals("skip_row", result.get("error_mode"));
        assertEquals(50, result.get("schema_sample_size"));
    }

    public void testFormatAwareValidatorResourceWithoutExtension() {
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data", Map.of("delimiter", ";"))
        );
    }

    public void testFormatAwareValidatorCaseInsensitiveExtension() {
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.CSV", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testWithoutResolverRejectsFormatFields() {
        expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("delimiter", ";"))
        );
    }

    // --- Explicit `format` setting + resolved-format validation ---

    public void testExplicitFormatEnablesFormatSettingOnBarePrefix() {
        // The headline bug fix: a bare prefix (no extension) carries no format, but an explicit
        // `format` lets it accept that format's settings.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "csv", "delimiter", "|"));
        assertEquals("csv", result.get("format"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testExplicitFormatStored() {
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "csv"));
        assertEquals("csv", result.get("format"));
    }

    public void testExplicitFormatIsCaseInsensitive() {
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "CSV", "delimiter", "|"));
        // "CSV" resolves case-insensitively to the csv format and is stored in its canonical lowercase form.
        assertEquals("csv", result.get("format"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testExplicitFormatOverridesExtension() {
        // Explicit format wins over the resource extension.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.parquet", Map.of("format", "csv", "delimiter", "|"));
        assertEquals("csv", result.get("format"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testExplicitFormatRejectsForeignSetting() {
        // csv accepts `delimiter`; use a key no registered format recognises to prove that a setting
        // foreign to the resolved format is rejected.
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "csv", "not_a_csv_key", "x"))
        );
    }

    public void testWhitespacePaddedFormatAccepted() {
        // format is normalized (trim, then lowercase) identically at create and query time, so
        // surrounding whitespace is tolerated rather than rejected.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", " CSV ", "delimiter", "|"));
        assertEquals("|", result.get("delimiter"));
        // The stored format value is normalized so round-trip and SchemaCacheKey agree on "csv".
        assertEquals("csv", result.get("format"));
    }

    public void testExplicitFormatStoredNormalized() {
        // format is normalized to lowercase before storage so "CSV" and "csv" produce the same
        // cluster-state representation and the same SchemaCacheKey string at query time.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "CSV", "delimiter", "|"));
        assertEquals("csv", result.get("format"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testFormatAutoStoredNormalized() {
        // format=auto is stored as the canonical "auto" string so it round-trips cleanly and
        // FormatNameResolver treats it as the extension-inference sentinel at query time.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("format", "AUTO", "delimiter", "|"));
        assertEquals("auto", result.get("format"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testNullResourceWithFormatSpecificSettingNoNullInError() {
        // A missing resource yields exactly two errors: the required-resource error and a generic
        // unknown-setting error for the format-specific key. The targeted "set format" hint only fires
        // when a resource URI is present to anchor it, so there is no "cannot determine the format of [null]".
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), null, Map.of("delimiter", "|"))
        );
        assertThat(e.validationErrors(), hasSize(2));
        assertThat(e.validationErrors(), hasItem("[resource] is required"));
        // The "known settings: [...]" suffix is sorted, so it is stable across JVM runs and can be matched
        // in full. Matching only the prefix would let the list go back to Set.of iteration order unnoticed.
        assertThat(e.validationErrors(), hasItem(containsString("unknown setting [delimiter]")));
        assertThat(
            e.validationErrors(),
            hasItem(
                containsString(
                    "known settings: [error_mode, file_exclusions, file_order, file_sort_by, format, hive_partitioning, "
                        + "max_error_ratio, max_errors, max_split_probes, partition_detection, partition_path, partition_sample_size, "
                        + "partition_spec, partition_types, schema_resolution, split_probe_window, target_split_size]"
                )
            )
        );
    }

    public void testUnknownExplicitFormatRejected() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "bogus"))
        );
        assertEquals(List.of(FileDataSourceValidator.unknownFormatError("bogus", KNOWN_FORMATS)), e.validationErrors());
    }

    public void testUnknownExplicitFormatWithFormatKeyYieldsSingleError() {
        // A bad explicit format short-circuits: exactly one error, no extra "set format"/unknown-setting noise.
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "bogus", "delimiter", "|"))
        );
        assertEquals(List.of(FileDataSourceValidator.unknownFormatError("bogus", KNOWN_FORMATS)), e.validationErrors());
    }

    public void testUnknownFormatWithFormatSettingGivesSetFormatHint() {
        // No explicit format, unknown extension: fail closed. Format-specific keys are not diagnosed
        // separately once the pattern itself cannot imply a format.
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("delimiter", "|"))
        );
        assertEquals(List.of(FormatNameResolver.ambiguousDatasetFormatMessage()), e.validationErrors());
    }

    public void testUnknownFormatGenuineTypoReportedAsUnknownSetting() {
        // Prefix without format is refused before per-key checks, so a typo is not reported as unknown setting.
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("not_a_setting", "x"))
        );
        assertEquals(List.of(FormatNameResolver.ambiguousDatasetFormatMessage()), e.validationErrors());
    }

    public void testUnknownFormatMixedKeysReportBothDiagnoses() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("delimiter", "|", "not_a_setting", "x"))
        );
        assertEquals(List.of(FormatNameResolver.ambiguousDatasetFormatMessage()), e.validationErrors());
    }

    public void testUnknownFormatBaseSettingsOnlyAccepted() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("partition_detection", "hive"))
        );
        assertEquals(List.of(FormatNameResolver.ambiguousDatasetFormatMessage()), e.validationErrors());
    }

    public void testFormatAutoFallsBackToExtension() {
        // `auto` means "infer from extension": a .csv resource then accepts CSV settings.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("format", "auto", "delimiter", "|"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testFormatAutoOnBarePrefixWithFormatSettingRejected() {
        // `auto` + no extension cannot resolve a format, so a format-specific setting is rejected.
        expectThrows(
            ValidationException.class,
            () -> formatAwareValidator.validateDataset(Map.of(), "s3://test", Map.of("format", "auto", "delimiter", "|"))
        );
    }

    // --- Endpoint URL validation ---

    public void testValidateDatasourceRejectsBareWordEndpoint() {
        var e = expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("endpoint", "notaurl")));
        assertThat(e.getMessage(), containsString("endpoint [notaurl]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceRejectsEndpointWithEmbeddedSpace() {
        var e = expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("endpoint", "not a url")));
        assertThat(e.getMessage(), containsString("endpoint [not a url]"));
    }

    public void testValidateDatasourceRejectsMissingSchemeEndpoint() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "//bucket.s3.amazonaws.com"))
        );
        assertThat(e.getMessage(), containsString("endpoint [//bucket.s3.amazonaws.com]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceRejectsNonHttpEndpoint() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "ftp://s3-proxy.example.com"))
        );
        assertThat(e.getMessage(), containsString("endpoint [ftp://s3-proxy.example.com]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceRejectsHttpEndpoint() {
        // A host rule rests on the certificate presented for that name, so plain http is refused even when
        // the host itself would be permitted.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "http://s3.us-east-1.amazonaws.com", "auth", "anonymous"))
        );
        assertThat(e.getMessage(), containsString("must use https"));
    }

    public void testValidateDatasourceRejectsThirdPartyEndpoint() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "https://s3-proxy.example.com:9000", "auth", "anonymous"))
        );
        assertThat(e.getMessage(), containsString("endpoint [https://s3-proxy.example.com:9000]"));
        assertThat(e.getMessage(), containsString("not a supported AWS S3 endpoint"));
    }

    public void testValidateDatasourceAcceptsAwsS3Endpoint() {
        var result = validator.validateDatasource(Map.of("endpoint", "https://s3.us-east-1.amazonaws.com", "auth", "anonymous"));
        assertEquals("https://s3.us-east-1.amazonaws.com", result.get("endpoint").nonSecretValue());
    }

    public void testValidateDatasourceAbsentEndpointAccepted() {
        // No endpoint: accepted — the SDK uses the default regional endpoint.
        var result = validator.validateDatasource(Map.of("access_key", "AKIA123", "secret_key", "sk", "region", "us-east-1"));
        assertNull(result.get("endpoint"));
    }

    public void testValidateDatasourceRejectsSchemeOnlyEndpoint() {
        // "http:" has an empty scheme-specific part; URI.create throws, landing in the catch branch.
        var e = expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("endpoint", "http:")));
        assertThat(e.getMessage(), containsString("endpoint [http:]"));
        assertThat(e.getMessage(), containsString("is not a valid URL"));
    }

    public void testValidateDatasourceRejectsUnderscoreHostEndpoint() {
        // Java's URI leaves getHost() null for non-RFC hostnames like minio_s3, and the AWS SDK's
        // endpointOverride throws URISyntaxException on them, so they must be rejected at PUT time.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "http://minio_s3:9000", "auth", "anonymous"))
        );
        assertThat(e.getMessage(), containsString("endpoint [http://minio_s3:9000]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceRejectsJunkPortEndpoint() {
        // http://localhost:abc — URI.create parses fine; getHost() returns null for non-RFC-3986 ports, caught by the null check.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "http://localhost:abc", "auth", "anonymous"))
        );
        assertThat(e.getMessage(), containsString("endpoint [http://localhost:abc]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceRejectsNoAuthorityEndpoint() {
        // http:/path — valid URI with a path but no authority; getHost() returns null.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("endpoint", "http:/path", "auth", "anonymous"))
        );
        assertThat(e.getMessage(), containsString("endpoint [http:/path]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    public void testValidateDatasourceAcceptsUppercaseSchemeEndpoint() {
        // URI schemes are case-insensitive (RFC 3986), and the host normalises to lower case before matching.
        var result = validator.validateDatasource(Map.of("endpoint", "HTTPS://S3.US-EAST-1.AMAZONAWS.COM", "auth", "anonymous"));
        assertEquals("HTTPS://S3.US-EAST-1.AMAZONAWS.COM", result.get("endpoint").nonSecretValue());
    }

    public void testValidateDatasourceRejectsInvalidStsEndpoint() {
        // sts_endpoint is an endpoint override too and gets the same URL validation as endpoint.
        var federatedValidator = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withFederatedIdentityEnabled(() -> true);
        var e = expectThrows(
            ValidationException.class,
            () -> federatedValidator.validateDatasource(
                Map.of("role_arn", "arn:aws:iam::123456789012:role/example", "sts_endpoint", "notaurl")
            )
        );
        assertThat(e.getMessage(), containsString("sts_endpoint [notaurl]"));
        assertThat(e.getMessage(), containsString("must be an absolute http"));
    }

    private static DataSourceValidator federatedValidator() {
        return new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n")).withFederatedIdentityEnabled(
            () -> true
        ).withDatasourceCheck((config, errors) -> S3EndpointCheck.validate((S3Configuration) config, hostAndPort -> false, errors));
    }

    public void testValidateDatasourceRejectsThirdPartyStsEndpoint() {
        // sts_endpoint receives the node's own OIDC token as the whole credential, so a host outside AWS
        // is a credential disclosure rather than a misrouted read.
        var e = expectThrows(
            ValidationException.class,
            () -> federatedValidator().validateDatasource(
                Map.of("role_arn", "arn:aws:iam::123456789012:role/example", "sts_endpoint", "https://attacker.example.com")
            )
        );
        assertThat(e.getMessage(), containsString("sts_endpoint [https://attacker.example.com]"));
        assertThat(e.getMessage(), containsString("not a supported AWS STS endpoint"));
    }

    public void testValidateDatasourceAcceptsValidStsEndpoint() {
        var result = federatedValidator().validateDatasource(
            Map.of("role_arn", "arn:aws:iam::123456789012:role/example", "sts_endpoint", "https://sts.us-east-1.amazonaws.com")
        );
        assertEquals("https://sts.us-east-1.amazonaws.com", result.get("sts_endpoint").nonSecretValue());
    }

    // --- Format value validation at PUT time (via format-aware validator with validator wired) ---

    /**
     * A resolver identical to CSV_RESOLVER but wiring a test-local strict-char validator for delimiter.
     *
     * <p>The rule and the message below are a hand-copy of {@code CsvFormatReader.parseChar}: this module
     * cannot depend on esql-datasource-csv, so the real validator is out of reach here. The copy is
     * therefore NOT covered by the validator/reader message-parity guarantee — if the real message
     * changes, this stub silently diverges and these tests keep passing. That is acceptable because what
     * they pin is the <em>dispatch</em> ({@code FileDataSourceValidator} resolves the format, forwards
     * only format-specific keys, and folds the throw into the ValidationException), not the CSV rule
     * itself. The rule and its message are owned by
     * {@code CsvFormatReaderRecognizedKeysTests#testValidatorAndReaderAgreeCsvFormat}, and the real
     * wiring end to end by {@code DataSourceCrudRestIT#testPutDatasetRejectsMultiCharDelimiterOnCsvResource}.
     */
    private static final FileDataSourceValidator.FormatConfigKeyResolver CSV_RESOLVER_WITH_VALIDATOR =
        FileDataSourceValidator.FormatConfigKeyResolver.of(Map.of("csv", CSV_CONFIG_KEYS), Map.of(".csv", "csv"), Map.of("csv", config -> {
            // Mirror parseChar: reject multi-char values not in the two known escapes.
            Object delimiter = config.get("delimiter");
            if (delimiter != null) {
                String s = delimiter.toString();
                if (s.isEmpty() == false && s.length() > 1 && "\\t".equals(s) == false && "\\\\".equals(s) == false) {
                    throw new IllegalArgumentException(
                        "Invalid character value for [delimiter] [" + delimiter + "]: expected a single character or one of \\t, \\\\"
                    );
                }
            }
        }));

    private final DataSourceValidator formatAwareValidatorWithValueValidation = new FileDataSourceValidator(
        "s3",
        S3Configuration::fromMap,
        Set.of("s3", "s3a", "s3n")
    ).withFormatConfigKeyResolver(CSV_RESOLVER_WITH_VALIDATOR).withFormatReaderRegistry(csvGzipRegistry());

    public void testFormatValueValidationRejectsMultiCharDelimiter() {
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidatorWithValueValidation.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("delimiter", "||"))
        );
        assertThat(e.getMessage(), containsString("delimiter"));
        assertThat(e.getMessage(), containsString("||"));
    }

    public void testFormatValueValidationAcceptsSingleCharDelimiter() {
        var result = formatAwareValidatorWithValueValidation.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("delimiter", "|"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testFormatValueValidationAcceptsTabEscapeAsDelimiter() {
        var result = formatAwareValidatorWithValueValidation.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("delimiter", "\\t"));
        assertEquals("\\t", result.get("delimiter"));
    }

    public void testBaseAndFormatErrorsBothAppear() {
        // A bad base-level value and a bad format-specific value both appear in the ValidationException.
        // Note: if both values are format-specific, only the first error is reported (the format validator is fail-fast).
        var e = expectThrows(
            ValidationException.class,
            () -> formatAwareValidatorWithValueValidation.validateDataset(
                Map.of(),
                "s3://bucket/data.csv",
                Map.of("delimiter", "||", "error_mode", "bogus")
            )
        );
        assertThat(e.validationErrors(), hasSize(2));
    }

    /** A resolver whose format validator trips if it is ever handed a base dataset field. */
    private static final FileDataSourceValidator.FormatConfigKeyResolver BASE_FIELD_TRIPWIRE_RESOLVER =
        FileDataSourceValidator.FormatConfigKeyResolver.of(Map.of("csv", CSV_CONFIG_KEYS), Map.of(".csv", "csv"), Map.of("csv", config -> {
            if (config.containsKey("schema_sample_size")) {
                throw new IllegalArgumentException("format validator must never receive base field [schema_sample_size]");
            }
        }));

    private final DataSourceValidator baseFieldTripwireValidator = new FileDataSourceValidator(
        "s3",
        S3Configuration::fromMap,
        Set.of("s3", "s3a", "s3n")
    ).withFormatConfigKeyResolver(BASE_FIELD_TRIPWIRE_RESOLVER).withFormatReaderRegistry(csvGzipRegistry());

    /**
     * {@code schema_sample_size} is in the CSV reader's recognised keys (the reader consumes it), but at
     * PUT it is owned by the base bounded-int check — the format validator must not see it, or one bad
     * value reports twice with two different messages.
     */
    public void testBaseFieldsAreNotForwardedToTheFormatValidator() {
        var result = baseFieldTripwireValidator.validateDataset(
            Map.of(),
            "s3://bucket/data.csv",
            Map.of("schema_sample_size", 50, "delimiter", "|")
        );
        assertEquals(50, result.get("schema_sample_size"));
        assertEquals("|", result.get("delimiter"));
    }

    public void testBadBaseFieldReportsExactlyOnce() {
        var e = expectThrows(
            ValidationException.class,
            () -> baseFieldTripwireValidator.validateDataset(Map.of(), "s3://bucket/data.csv", Map.of("schema_sample_size", 0))
        );
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.validationErrors().get(0), containsString("[schema_sample_size] must be between"));
    }

    // --- ARN and MRAP resource rejection ---

    public void testValidateDatasetRejectsMrapHost() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://mfzwi23gnjvgw.mrap/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("looks like a multi-region access point, which is not supported"));
        assertThat(e.getMessage(), containsString("s3://mfzwi23gnjvgw.mrap/data/f.parquet"));
    }

    public void testValidateDatasetRejectsMrapArn() {
        // ARN whose first path segment ends with .mrap — gets MRAP message, not generic ARN message.
        // The not() assertion catches a missing return after the MRAP branch.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://arn:aws:s3::444732909647:accesspoint/mfzwi23gnjvgw.mrap/data/f.parquet",
                Map.of()
            )
        );
        assertThat(e.getMessage(), containsString("looks like a multi-region access point, which is not supported"));
        assertThat(e.getMessage(), not(containsString("does not accept an ARN")));
    }

    public void testValidateDatasetRejectsMrapFqdn() {
        // Full AWS global endpoint hostname that MRAP aliases resolve to — must get the MRAP message.
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://mfzwi23gnjvgw.mrap.accesspoint.s3-global.amazonaws.com/data/f.parquet",
                Map.of()
            )
        );
        assertThat(e.getMessage(), containsString("looks like a multi-region access point, which is not supported"));
        assertThat(e.getMessage(), not(containsString("does not accept an ARN")));
    }

    public void testValidateDatasetRejectsDirectoryBucket() {
        // With no endpoint set, the name alone routes to an s3express host; refused beside the MRAP refusal.
        // Both spellings the SDK routes into S3 Express are refused; --xa-s3 does not end in --x-s3.
        for (String bucket : List.of("mybucket--use1-az4--x-s3", "mybucket--use1-az4--xa-s3")) {
            var e = expectThrows(
                ValidationException.class,
                () -> validator.validateDataset(Map.of(), "s3://" + bucket + "/data/f.parquet", Map.of())
            );
            assertThat(bucket, e.getMessage(), containsString("looks like an S3 Express directory bucket, which is not supported"));
            assertThat(bucket, e.getMessage(), not(containsString("does not accept an ARN")));
        }
    }

    public void testValidateDatasetAcceptsBucketNamesThatMerelyResembleDirectoryBuckets() {
        // These resolve to the ordinary regional host, so refusing them would take away a legitimate
        // bucket name. Asserted rather than assumed, because the boundary is what the Outposts test below
        // turns on.
        for (String bucket : List.of(
            "mybucket--use1-az4--x-s3-suffix",
            "mybucket--use1-az4--xa-s3-suffix",
            "mybucket--use1-az4--op-s3",
            "my-x-s3"
        )) {
            assertEquals(bucket, "s3.us-east-1.amazonaws.com", resolvedHostOf(bucket));
        }
        validator.validateDataset(Map.of(), "s3://mybucket--use1-az4--x-s3-suffix/data/f.parquet", Map.of());
        validator.validateDataset(Map.of(), "s3://mybucket--use1-az4--xa-s3-suffix/data/f.parquet", Map.of());
        validator.validateDataset(Map.of(), "s3://mybucket--use1-az4--op-s3/data/f.parquet", Map.of());
        validator.validateDataset(Map.of(), "s3://my-x-s3/data/f.parquet", Map.of());
    }

    /** The bucket is what {@code StoragePath} leaves once a port or userInfo is stripped, and here that is nothing. */
    public void testValidateDatasetRejectsEmptyBucketBehindAPortOrUserInfo() {
        for (String resource : List.of("s3://:443/data/f.parquet", "s3://@/data/f.parquet", "s3://user@:443/data/f.parquet")) {
            var e = expectThrows(ValidationException.class, resource, () -> validator.validateDataset(Map.of(), resource, Map.of()));
            assertThat(resource, e.getMessage(), containsString("is not a complete object location"));
        }
    }

    public void testValidateDatasetRejectsEmptyLocation() {
        // s3:// matches the scheme check but names no bucket. Must fail as an incomplete location,
        // not as "cannot determine a format" — that message is for a complete URI whose pattern
        // implies no registered format.
        var e = expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3://", Map.of()));
        assertThat(e.getMessage(), containsString("is not a complete object location"));
        assertThat(e.getMessage(), not(containsString("cannot determine")));
        var withSlash = expectThrows(ValidationException.class, () -> validator.validateDataset(Map.of(), "s3:///", Map.of()));
        assertThat(withSlash.getMessage(), containsString("is not a complete object location"));
    }

    public void testFormatAwareValidatorEmptyLocationIsIncompleteNotFormat() {
        FileDataSourceValidator v = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withResourceCheck(S3ResourceCheck::validate)
            .withFormatConfigKeyResolver(CSV_RESOLVER)
            .withFormatReaderRegistry(csvGzipRegistry());
        var e = expectThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "s3://", Map.of()));
        assertThat(e.getMessage(), containsString("is not a complete object location"));
        assertThat(e.getMessage(), not(containsString("cannot determine")));
        assertEquals(1, e.validationErrors().size());
    }

    public void testResourceCheckFailureWithNoExtensionDoesNotAlsoReportFormatKeyUnknown() {
        // s3:// has a valid scheme but fails the resourceCheck (no bucket). The resource has no
        // extension, so the format cannot be inferred. The format-inference error is suppressed
        // (it is a consequence of the broken resource, not an independent finding), and a
        // format-specific key must not appear as an unknown setting either.
        FileDataSourceValidator v = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withResourceCheck(S3ResourceCheck::validate)
            .withFormatConfigKeyResolver(CSV_RESOLVER)
            .withFormatReaderRegistry(csvGzipRegistry());
        var e = expectThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "s3://", Map.of("delimiter", "|")));
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.validationErrors().get(0), containsString("is not a complete object location"));
    }

    public void testValidateDatasetRejectsAccessPointArn() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://arn:aws:s3:us-east-1:444732909647:accesspoint/my-ap/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
        assertThat(e.getMessage(), containsString("Use a bucket name, or an access point alias"));
    }

    public void testValidateDatasetRejectsObjectLambdaArn() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://arn:aws:s3-object-lambda:us-east-1:444732909647:accesspoint/olap/data/f.parquet",
                Map.of()
            )
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    public void testValidateDatasetRejectsOutpostsArn() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://arn:aws:s3-outposts:us-east-1:444732909647:outpost/op-x/accesspoint/ap/data/f.parquet",
                Map.of()
            )
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    public void testValidateDatasetRejectsS3TablesArn() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://arn:aws:s3tables:us-east-1:444732909647:bucket/tb/ns/tbl", Map.of())
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    public void testValidateDatasetRejectsAccessGrantsArn() {
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(
                Map.of(),
                "s3://arn:aws:s3:us-east-1:444732909647:access-grants/default/data/f.parquet",
                Map.of()
            )
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    public void testValidateDatasetArnCheckIsCaseInsensitive() {
        // ARN prefix matching must be case-insensitive
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://ARN:aws:s3:us-east-1:123:accesspoint/x/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    public void testValidateDatasetMrapCheckIsCaseInsensitive() {
        // .mrap suffix matching must be case-insensitive
        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://mfzwi23gnjvgw.MRAP/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("looks like a multi-region access point, which is not supported"));
    }

    public void testValidateDatasetAcceptsNormalBucket() {
        // control — must not be rejected
        assertNotNull(validator.validateDataset(Map.of(), "s3://my-bucket/data/f.parquet", Map.of()));
    }

    public void testValidateDatasetAcceptsMrapInKey() {
        // .mrap appears in the key path, not the host — legal bucket + key, must be accepted
        assertNotNull(validator.validateDataset(Map.of(), "s3://my-bucket/archive.mrap/data.parquet", Map.of()));
    }

    public void testValidateDatasetAccessPointAlias() {
        assertNotNull(validator.validateDataset(Map.of(), "s3://my-ap-a1b2c3d4e-s3alias/data/f.parquet", Map.of()));
    }

    public void testValidateDatasetObjectLambdaAlias() {
        assertNotNull(validator.validateDataset(Map.of(), "s3://myolap-1a4n8t--ol-s3/data/f.parquet", Map.of()));
    }

    public void testValidateDatasetOutpostsAlias() {
        // Too short for the ruleset to read an outpost id out of, so an ordinary bucket name.
        assertEquals("s3.us-east-1.amazonaws.com", resolvedHostOf("my-access-po-o01ac--op-s3"));
        assertNotNull(validator.validateDataset(Map.of(), "s3://my-access-po-o01ac--op-s3/data/f.parquet", Map.of()));
    }

    /** Long enough to carry an outpost id, so it reaches {@code s3-outposts}; resolved here rather than trusted. */
    public void testValidateDatasetRefusesBucketNameThatRoutesToOutposts() {
        String bucket = "oop-01234567890123aaaaaaaaaaaaaaaaaaaaaaaaa--op-s3";
        assertThat(resolvedHostOf(bucket), containsString(".s3-outposts.us-east-1.amazonaws.com"));

        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://" + bucket + "/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("which is not a supported AWS S3 endpoint"));
        assertThat(e.getMessage(), containsString("s3-outposts"));
        assertThat(e.getMessage(), not(containsString("looks like an S3 Express directory bucket")));
    }

    /** One longer again and the outpost id is malformed, so the ruleset throws and the name is refused too. */
    public void testValidateDatasetRefusesBucketNameTheSdkCannotRoute() {
        String bucket = "oop-01234567890123aaaaaaaaaaaaaaaaaaaaaaaaaaa--op-s3";
        expectThrows(CompletionException.class, () -> resolvedHostOf(bucket));

        var e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(Map.of(), "s3://" + bucket + "/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("cannot route to any endpoint"));
    }

    /** {@code StoragePath.of} strips a port, so a refusal reading the raw authority is bypassed by {@code :443}. */
    public void testValidateDatasetRefusesSteeredBucketsWithAPort() {
        for (String bucket : List.of(
            "mybucket--use1-az4--x-s3",
            "mybucket--use1-az4--xa-s3",
            "oop-01234567890123aaaaaaaaaaaaaaaaaaaaaaaaa--op-s3",
            "my-ap.mrap"
        )) {
            var e = expectThrows(
                ValidationException.class,
                bucket,
                () -> validator.validateDataset(Map.of(), "s3://" + bucket + ":443/data/f.parquet", Map.of())
            );
            assertThat(
                bucket,
                e.getMessage(),
                anyOf(containsString("S3 Express"), containsString("routes to"), containsString("multi-region"))
            );
        }
    }

    /** The mirror: a {@code userInfo} must not turn an ordinary bucket into a refusal. */
    public void testValidateDatasetAcceptsOrdinaryBucketBehindUserInfo() {
        String bucket = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb--op-s3";
        assertEquals("s3.us-east-1.amazonaws.com", resolvedHostOf(bucket));
        validator.validateDataset(Map.of(), "s3://" + bucket + "/data/f.parquet", Map.of());
        validator.validateDataset(Map.of(), "s3://abcdef@" + bucket + "/data/f.parquet", Map.of());
    }

    /** The same question {@code S3ResourceCheck} asks, so a fixture cannot drift out of its branch unnoticed. */
    private static String resolvedHostOf(String bucket) {
        URI url = S3EndpointProvider.defaultProvider()
            .resolveEndpoint(
                S3EndpointParams.builder()
                    .bucket(bucket)
                    .region(Region.US_EAST_1)
                    .useFips(false)
                    .useDualStack(false)
                    .accelerate(false)
                    .forcePathStyle(true)
                    .build()
            )
            .join()
            .url();
        return url.getHost();
    }

    public void testValidateDatasetDottedBucketName() {
        assertNotNull(validator.validateDataset(Map.of(), "s3://my.dotted.bucket/data/f.parquet", Map.of()));
    }

    public void testValidateDatasetMrapInsideNameNotRejected() {
        // ends-with check: ".mrap" must appear at the end, not as a substring in the middle
        assertNotNull(validator.validateDataset(Map.of(), "s3://bucket-with.mrap-inside/data/f.parquet", Map.of()));
    }

    public void testValidateDatasetArnPrefixWithoutColonNotRejected() {
        // "arn" without the colon is a legal bucket name prefix — only "arn:" triggers the check
        assertNotNull(validator.validateDataset(Map.of(), "s3://arnold-bucket/data/f.parquet", Map.of()));
    }

    /**
     * The load-bearing rewrap-survival test: the S3 resource check must survive all EsqlPlugin
     * withers. If the resourceCheck field is missing from any wither's private-constructor call, it is
     * silently dropped and ARN/MRAP resources pass validation after the re-wrap.
     */
    public void testResourceCheckSurvivesAllWithers() {
        FileDataSourceValidator v = new FileDataSourceValidator("s3", S3Configuration::fromMap, Set.of("s3", "s3a", "s3n"))
            .withResourceCheck(S3ResourceCheck::validate)
            .withManagedIdentityEnabled(() -> false)
            .withFederatedIdentityEnabled(() -> false)
            .withFormatReaderRegistry(csvGzipRegistry())
            .withFormatConfigKeyResolver(CSV_RESOLVER);

        var e = expectThrows(
            ValidationException.class,
            () -> v.validateDataset(Map.of(), "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-ap/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));

        var e2 = expectThrows(
            ValidationException.class,
            () -> v.validateDataset(Map.of(), "s3://mfzwi23gnjvgw.mrap/data/f.parquet", Map.of())
        );
        assertThat(e2.getMessage(), containsString("looks like a multi-region access point, which is not supported"));
    }

    /**
     * Verifies that {@link S3DataSourcePlugin#datasourceValidators} wires the S3 resource check.
     * If {@code .withResourceCheck(...)} were dropped from the plugin, this test would fail while
     * unit tests that construct {@link FileDataSourceValidator} directly would still pass.
     */
    public void testDatasourceValidatorsIncludesResourceCheck() {
        DataSourceValidator v = new S3DataSourcePlugin().datasourceValidators(Settings.EMPTY).get("s3");
        var e = expectThrows(
            ValidationException.class,
            () -> v.validateDataset(Map.of(), "s3://arn:aws:s3:us-east-1:123456789012:accesspoint/my-ap/data/f.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("does not accept an ARN"));
    }

    // --- Glob metacharacter and object-key special-character tests ---
    // '?' is a first-class glob metacharacter (StoragePath.GLOB_METACHARACTERS). Every object matched by
    // "day?.csv" ends in ".csv", so the format is inferable from the pattern's own extension. The validator
    // must not apply URL query-string semantics (truncation at '?') to object-store paths.

    public void testFormatAwareValidatorInfersFormatThroughQuestionMarkGlob() {
        // '?' is a glob metacharacter; every object this pattern matches ends in .csv.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/logs/day?.csv", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorInfersFormatThroughQuestionMarkGlobCompoundExtension() {
        // '?' glob + compound extension (.csv.gz): outer ext .gz triggers compression fallback,
        // inner ext .csv resolves the format. A naive strip at '?' would yield "day" (no extension).
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/logs/day?.csv.gz", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorInfersFormatThroughStarGlob() {
        // '*' glob: same extension guarantee, same fix must not regress it.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/logs/day*.csv", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorHashInObjectKeyInfersFormat() {
        // '#' is a legal object-store key character; it must not be treated as a URI fragment delimiter.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/report#1.csv", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorVersionIdQueryStringInfersFormat() {
        // '?' after the extension (e.g. S3 versionId URLs) must not break format inference.
        // FormatNameResolverTests pins this shape as supported at query time; CRUD must agree.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/file.csv?versionId=abc", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    public void testFormatAwareValidatorFormatFlipEdgeCaseDocumented() {
        // An S3 key literally named "data.parquet?x=.csv": last extension is ".csv", so the validator
        // resolves format=csv and accepts CSV settings. Pre-fix this was rejected (ext ".parquet" maps
        // to no format in this test resolver); after fix it is accepted because the last dot wins.
        var result = formatAwareValidator.validateDataset(Map.of(), "s3://bucket/data.parquet?x=.csv", Map.of("delimiter", ";"));
        assertEquals(";", result.get("delimiter"));
    }

    /** Validator configured as the plugin does: additional dataset key + deprecation hook for region. */
    private final FileDataSourceValidator pluginValidator = new FileDataSourceValidator(
        "s3",
        S3Configuration::fromMap,
        Set.of("s3", "s3a", "s3n")
    ).withAdditionalDatasetKeys(Set.of("region"))
        .withDeprecatedDatasourceKey(
            "region",
            "[region] on a data source is ignored; set it on the dataset ([sts_region] on a federated source) or omit it to auto-detect"
        );

    public void testValidateDatasetAcceptsRegion() {
        // region is an additional dataset key registered by the S3 plugin; a dataset PUT with region
        // must succeed without an "unknown field" error.
        var result = pluginValidator.validateDataset(Map.of(), "s3://bucket/data.parquet", Map.of("region", "eu-west-1"));
        assertEquals("eu-west-1", result.get("region"));
    }

    public void testValidateDatasourceRegionDeprecationWarningEmitted() {
        // Placing region on a data source is valid (backward compat) but deprecated.
        // The PUT must succeed, emit the expected deprecation warning, and store the value unchanged
        // so GET still returns it (the storage provider ignores it; only the dataset-level value is used).
        var stored = pluginValidator.validateDatasource(
            Map.of("access_key", "AKIAIOSFODNN7EXAMPLE", "secret_key", "secret", "region", "us-east-1")
        );
        assertEquals("us-east-1", stored.get("region").nonSecretValue());
        assertWarnings(
            "[region] on a data source is ignored; set it on the dataset ([sts_region] on a federated source) or omit it to auto-detect"
        );
    }

    public void testUnsupportedSchemeListsTheSchemesInAStableOrder() {
        // Nine schemes declared out of order. Set.of salts its iteration per JVM run; over nine elements the sorted
        // arrangement is not among the orderings it can produce, so with the renderer's sort removed this fails every
        // time. A three-element set does reach sorted order, which is why one is not a gate.
        DataSourceValidator manySchemes = new FileDataSourceValidator(
            "s3",
            S3Configuration::fromMap,
            Set.of("s3n", "s3a", "zs3", "ms3", "as3", "s3", "ks3", "bs3", "ys3")
        );

        var e = expectThrows(
            ValidationException.class,
            () -> manySchemes.validateDataset(Map.of(), "ftp://bucket/data/good.csv", Map.of())
        );

        assertThat(
            e.validationErrors(),
            hasItem(
                containsString(
                    "[resource] must use one of the supported URI schemes "
                        + "[as3://, bs3://, ks3://, ms3://, s3://, s3a://, s3n://, ys3://, zs3://]"
                )
            )
        );
    }
}
