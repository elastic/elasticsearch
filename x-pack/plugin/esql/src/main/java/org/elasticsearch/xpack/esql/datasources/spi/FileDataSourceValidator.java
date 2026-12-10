/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.DataSourceInventoryVocabulary;
import org.elasticsearch.xpack.esql.datasources.DatasetByteCache;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.PartitionConfig;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils.rejectUnknownFields;
import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils.validateEnum;
import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils.validateInt;
import static org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidationUtils.validateStringList;

/**
 * {@link DataSourceValidator} for file-based external sources (S3, GCS, Azure).
 *
 * <p>Plugins pass their {@code supportedSchemes()} (e.g. {@code Set.of("s3", "s3a", "s3n")})
 * directly to the constructor — the validator appends {@code "://"} internally when
 * matching resource URIs, so plugins do not need to duplicate the scheme list with
 * URI suffixes.
 *
 * <p>The {@code format} dataset setting selects a file format explicitly (any
 * registered format name, or {@link FormatNameResolver#FORMAT_AUTO} / absent to infer
 * from the resource extension). Format-specific dataset fields (e.g. CSV's
 * {@code delimiter}) are validated against the
 * <em>resolved</em> format: explicit {@code format} → registry extension lookup → unknown.
 * Extension inference delegates to {@link FormatNameResolver#resolveFormatName} via
 * {@link #withFormatReaderRegistry}; it does not walk suffixes itself.
 * A {@link FormatConfigKeyResolver} (via {@link #withFormatConfigKeyResolver}) supplies
 * per-format config keys and known format names. Without a resolver the validator cannot
 * know any format names, so {@code format} and all format-specific fields are rejected and
 * only the base dataset fields are accepted, preserving backward compatibility.
 */
public class FileDataSourceValidator implements DataSourceValidator {

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(FileDataSourceValidator.class);

    /**
     * Stable log key for the {@code hive_partitioning: false} deprecation warning. The value was the only one that
     * ever did anything (disabling detection); the canonical replacement is {@code partition_detection: none}.
     */
    public static final String HIVE_PARTITIONING_FALSE_DEPRECATION_KEY = "esql_dataset_hive_partitioning_false_deprecated";

    /** Deprecation message when {@code hive_partitioning} is {@code false}. */
    public static final String HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE =
        "[hive_partitioning: false] is ignored; use [partition_detection: none] to disable partition detection";

    /**
     * Stable log key for the {@code hive_partitioning: true} (or any non-false) deprecation warning. Those values
     * were always no-ops — the key should simply be removed.
     */
    public static final String HIVE_PARTITIONING_NOOP_DEPRECATION_KEY = "esql_dataset_hive_partitioning_noop_deprecated";

    /** Deprecation message when {@code hive_partitioning} is any value other than {@code false}. */
    public static final String HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE =
        "[hive_partitioning] is ignored and has never had any effect for this value; remove it";

    /**
     * Error shown when a data source is provisioned with federated authentication settings while the
     * {@code esql.external.federated_identity.enabled} cluster setting is disabled. The federated fields
     * themselves remain registered on each configuration regardless of the setting, so a PUT carrying them
     * produces this explicit message rather than an "unknown setting" error.
     */
    public static final String FEDERATED_IDENTITY_DISABLED_MESSAGE =
        "federated authentication settings require the [esql.external.federated_identity.enabled] cluster setting to be enabled; "
            + "it is disabled by default";

    // Dataset settings are plain values — no secrets. Credentials are inherited from the parent datasource.
    /**
     * The schema-sampling bound — format-specific vocabulary owned by the text formats (CSV/TSV and NDJSON
     * claim it; the self-describing Parquet does not). Public so the query path can tolerate it on datasets
     * stored before it became format-scoped; see {@code FileSourceFactory#LEGACY_VOCABULARY_KEYS}.
     */
    public static final String SCHEMA_SAMPLE_SIZE = "schema_sample_size";
    /**
     * Upper bound accepted for {@code schema_sample_size} at registration. It MUST NOT sit below any reader's own
     * default for the setting, or the validator forbids the value the reader uses when the user says nothing: the
     * bound was 1000 while both text readers default to 20000, so every value from 1001 up to and including the
     * default was rejected, and the setting was unconfigurable across its whole useful range.
     * {@code FileDataSourceValidatorSampleSizeBoundTests} pins it against the reader constant so the two cannot
     * drift apart again. Whether values ABOVE the default should be accepted is a separate question this does not
     * settle — it only makes the default reachable.
     * <p>
     * Raised from {@code 20_000} to {@code 40_000} alongside {@code CsvSchemaInferrer.DEFAULT_SAMPLE_SIZE}:
     * CSV/TSV merged a second, separate {@code 20_000}-row "widening window" into this one setting, so a user
     * who wants the row depth type inference already effectively sampled must be able to configure it directly.
     */
    private static final int SCHEMA_SAMPLE_SIZE_MAX = 40_000;

    /**
     * Upper bound accepted for {@code skip_rows} at registration. Preambles are a handful of lines;
     * a larger cap would outrun a 64MB first split and leak leftover preamble into split 1. Must stay
     * equal to {@code CsvFormatReader.SKIP_ROWS_MAX}; pinned by {@code FileDataSourceValidatorSkipRowsBoundTests}.
     */
    static final int SKIP_ROWS_MAX = 1000;
    static final String SKIP_ROWS = "skip_rows";

    /**
     * Coordinator-level data-shape keys accepted on a dataset, sourced from each owning component's
     * own {@code CONFIG_KEYS} plus the {@code format} selector. This is exactly
     * {@code FileSourceFactory.COORDINATOR_KEYS} minus the EXTERNAL-only knob ({@code reader}) and the
     * internal {@code _datasource} envelope, a relationship pinned by
     * {@code FileSourceFactoryValidationTests}. Keeping it sourced from the components' constants holds
     * the dataset vocabulary in lockstep with the query path, so a new coordinator key cannot silently
     * regress to EXTERNAL-only.
     */
    public static final Set<String> COORDINATOR_DATASET_KEYS;
    static {
        Set<String> fields = new HashSet<>();
        fields.add(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION);
        fields.add(FormatNameResolver.CONFIG_FORMAT);
        fields.addAll(ErrorPolicy.CONFIG_KEYS);
        fields.addAll(PartitionConfig.CONFIG_KEYS);
        fields.addAll(PartitionSpec.CONFIG_KEYS);
        fields.addAll(ExclusionConfig.CONFIG_KEYS);
        fields.addAll(FileOrderConfig.CONFIG_KEYS);
        fields.addAll(FileSplitProvider.CONFIG_KEYS);
        COORDINATOR_DATASET_KEYS = Set.copyOf(fields);
    }

    /**
     * Full set of base dataset fields accepted by every file-based source, independent of file format:
     * the {@link #COORDINATOR_DATASET_KEYS} (which includes the {@code format} selector) plus the
     * format-agnostic {@code schema_sample_size} sampling bound (which is consumed by the format
     * readers, not the coordinator). Format-specific fields are unioned on per-resource against the
     * resolved format in {@link #validateDataset}.
     */
    static final Set<String> DATASET_FIELDS;
    static {
        Set<String> fields = new HashSet<>(COORDINATOR_DATASET_KEYS);
        fields.add(SCHEMA_SAMPLE_SIZE);
        DATASET_FIELDS = Set.copyOf(fields);
    }

    /**
     * {@link #COORDINATOR_DATASET_KEYS} plus {@link #SCHEMA_SAMPLE_SIZE} minus the {@code format} selector,
     * used only by the no-resolver path: with no format names to validate against it rejects {@code format}
     * and every format-specific key, but keeps accepting {@code schema_sample_size} (bounded-int validated)
     * as it did before the key became format-scoped. Production always wires a resolver (see {@code EsqlPlugin}).
     */
    private static final Set<String> DATASET_FIELDS_WITHOUT_FORMAT;

    /**
     * Dataset setting that asks for the dataset's reads to go through the node's disk cache, when the node has one. Whether to cache
     * is a property of the data, not of the connection that reaches it, so it belongs to the dataset; no query option can turn it on.
     */
    public static final String CACHE_SETTING = "cache";

    /**
     * The key under which planning carries a dataset's {@link #CACHE_SETTING} to the storage layer. A framework key: the parser strips
     * keys starting with {@code _} from a query's options, so a query cannot turn the cache on, and flattening the storage
     * configuration keeps it.
     */
    public static final String CACHE_CONFIG_KEY = "_byte_cache";

    /** Whether the configuration planning passed on for a dataset asks for the cache. */
    public static boolean cacheRequested(Map<String, ?> config) {
        Object value = config == null ? null : config.get(CACHE_CONFIG_KEY);
        return Boolean.TRUE.equals(value) || (value instanceof String s && "true".equals(s.trim().toLowerCase(Locale.ROOT)));
    }

    static {
        Set<String> fields = new HashSet<>(COORDINATOR_DATASET_KEYS);
        fields.add(SCHEMA_SAMPLE_SIZE);
        fields.remove(FormatNameResolver.CONFIG_FORMAT);
        DATASET_FIELDS_WITHOUT_FORMAT = Set.copyOf(fields);
    }

    private final String type;
    private final BiFunction<Map<String, Object>, Set<String>, DataSourceConfiguration> configFactory;
    private final Set<String> supportedSchemes;
    @Nullable
    private final FormatConfigKeyResolver formatConfigKeyResolver;
    private final BooleanSupplier managedIdentityEnabled;
    private final BooleanSupplier federatedIdentityEnabled;
    @Nullable
    private final FormatReaderRegistry formatReaderRegistry;
    @Nullable
    private final FileDataSourceConfiguration.AuthMode fixedAuthMode;
    private final BiConsumer<String, ValidationException> resourceCheck;
    /** Per-type settings policy, run on a PUT only. A no-op unless the plugin supplies one. */
    private final BiConsumer<DataSourceConfiguration, ValidationException> datasourceCheck;
    /**
     * Storage-provider-specific keys accepted on a dataset PUT, beyond the shared {@link #DATASET_FIELDS}. Supplied
     * by the plugin via {@link #withAdditionalDatasetKeys} so that provider-specific keys (e.g. S3's {@code region})
     * are accepted without widening the base set that every file-based source shares.
     */
    private final Set<String> additionalDatasetKeys;
    /**
     * Datasource settings that are deprecated and should emit a warning when present on a PUT. Maps the setting name
     * to the human-readable deprecation message. Supplied by the plugin via {@link #withDeprecatedDatasourceKey}.
     */
    private final Map<String, String> deprecatedDatasourceKeys;

    public FileDataSourceValidator(
        String type,
        BiFunction<Map<String, Object>, Set<String>, DataSourceConfiguration> configFactory,
        Set<String> supportedSchemes
    ) {
        this(
            type,
            configFactory,
            supportedSchemes,
            null,
            () -> false,
            () -> false,
            null,
            null,
            (r, e) -> {},
            (c, e) -> {},
            Set.of(),
            Map.of()
        );
    }

    private FileDataSourceValidator(
        String type,
        BiFunction<Map<String, Object>, Set<String>, DataSourceConfiguration> configFactory,
        Set<String> supportedSchemes,
        @Nullable FormatConfigKeyResolver formatConfigKeyResolver,
        BooleanSupplier managedIdentityEnabled,
        BooleanSupplier federatedIdentityEnabled,
        @Nullable FormatReaderRegistry formatReaderRegistry,
        @Nullable FileDataSourceConfiguration.AuthMode fixedAuthMode,
        BiConsumer<String, ValidationException> resourceCheck,
        BiConsumer<DataSourceConfiguration, ValidationException> datasourceCheck,
        Set<String> additionalDatasetKeys,
        Map<String, String> deprecatedDatasourceKeys
    ) {
        this.type = type;
        this.configFactory = configFactory;
        this.supportedSchemes = Set.copyOf(supportedSchemes);
        this.formatConfigKeyResolver = formatConfigKeyResolver;
        this.managedIdentityEnabled = managedIdentityEnabled;
        this.federatedIdentityEnabled = federatedIdentityEnabled;
        this.formatReaderRegistry = formatReaderRegistry;
        this.fixedAuthMode = fixedAuthMode;
        this.resourceCheck = resourceCheck;
        this.datasourceCheck = datasourceCheck;
        this.additionalDatasetKeys = additionalDatasetKeys;
        this.deprecatedDatasourceKeys = deprecatedDatasourceKeys;
    }

    /**
     * Returns a new validator that resolves a dataset's file format (from an explicit {@code format}
     * setting or the resource extension) and validates format-specific fields against it. The resolver
     * maps a format name to its config keys and enumerates the known format names for error messages.
     * Compound-extension inference is performed by {@link FormatReaderRegistry} after
     * {@link #withFormatReaderRegistry}.
     */
    public FileDataSourceValidator withFormatConfigKeyResolver(FormatConfigKeyResolver resolver) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            resolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that infers a dataset's format from the resource pattern through
     * {@link FormatNameResolver#datasetFormat}. Production wiring in {@code EsqlPlugin} always
     * applies this; without it, pattern inference cannot run.
     */
    public FileDataSourceValidator withFormatReaderRegistry(FormatReaderRegistry registry) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            registry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that gates {@code auth=managed_identity} on the supplied boolean supplier.
     * The supplier is called on each validation. Pass a live supplier (e.g. backed by an
     * {@code AtomicBoolean} updated via {@code ClusterSettings.addSettingsUpdateConsumer}) so
     * that operator changes to {@code esql.external.managed_identity.enabled} take effect
     * without a node restart.
     */
    public FileDataSourceValidator withManagedIdentityEnabled(BooleanSupplier supplier) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            supplier,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that gates federated workload-identity authentication on the supplied boolean supplier.
     * The supplier is called on each validation. Wire it to {@code ExternalSourceSettings#FEDERATED_IDENTITY_ENABLED}
     * in production; tests pass a fixed supplier to exercise both states without depending on a live cluster setting.
     */
    public FileDataSourceValidator withFederatedIdentityEnabled(BooleanSupplier supplier) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            supplier,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that reports a fixed auth mode for inventory (http/local are not
     * {@link FileDataSourceConfiguration}s and have no credential fields to infer from).
     */
    public FileDataSourceValidator withFixedAuthMode(FileDataSourceConfiguration.AuthMode mode) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            mode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that runs {@code check} against the resource URI after the scheme check.
     * The check receives the raw resource string and the accumulating {@link ValidationException}; it
     * should call {@link ValidationException#addValidationError} for each problem it finds.
     * Precedent for the shape: {@link #withManagedIdentityEnabled(BooleanSupplier)}.
     */
    public FileDataSourceValidator withResourceCheck(BiConsumer<String, ValidationException> check) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            check,
            datasourceCheck,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Runs {@code check} against the parsed configuration on a PUT. The same rule in {@code validateSettings}
     * would run inside the constructor and so refuse a stored configuration on every read.
     *
     * <p>Connectors that must also enforce the same rule at read time (for example, to honour an operator
     * allowlist that was narrowed after registration) should apply the same check directly in their
     * {@link StorageProviderFactory} implementation.
     */
    public FileDataSourceValidator withDatasourceCheck(BiConsumer<DataSourceConfiguration, ValidationException> check) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            check,
            additionalDatasetKeys,
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that also accepts {@code keys} as valid dataset-level settings for this source type,
     * in addition to the shared {@link #DATASET_FIELDS}. Use this for storage-provider-specific keys (e.g. S3's
     * {@code region}) that must not be widened into the base set every file source shares.
     */
    public FileDataSourceValidator withAdditionalDatasetKeys(Set<String> keys) {
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            Set.copyOf(keys),
            deprecatedDatasourceKeys
        );
    }

    /**
     * Returns a new validator that emits a deprecation warning when the named datasource setting is present on a PUT.
     * {@code message} is the human-readable text shown in the {@code Warning} response header and the deprecation log.
     * Multiple calls chain: each call adds one entry.
     */
    public FileDataSourceValidator withDeprecatedDatasourceKey(String key, String message) {
        Map<String, String> merged = new HashMap<>(deprecatedDatasourceKeys);
        merged.put(key, message);
        return new FileDataSourceValidator(
            type,
            configFactory,
            supportedSchemes,
            formatConfigKeyResolver,
            managedIdentityEnabled,
            federatedIdentityEnabled,
            formatReaderRegistry,
            fixedAuthMode,
            resourceCheck,
            datasourceCheck,
            additionalDatasetKeys,
            Map.copyOf(merged)
        );
    }

    @Override
    public String type() {
        return type;
    }

    /** URI schemes this validator accepts on a dataset resource. */
    Set<String> supportedSchemes() {
        return supportedSchemes;
    }

    @Override
    public String authModeOrNull(Map<String, DataSourceSetting> stored) {
        if (fixedAuthMode != null) {
            return fixedAuthMode.name().toLowerCase(Locale.ROOT);
        }
        try {
            Map<String, Object> raw = new HashMap<>();
            Set<String> existingSecretKeys = new HashSet<>();
            if (stored != null) {
                for (var entry : stored.entrySet()) {
                    DataSourceSetting setting = entry.getValue();
                    if (setting.secret()) {
                        if (setting.presentationValue() != null) {
                            existingSecretKeys.add(entry.getKey());
                        }
                    } else {
                        raw.put(entry.getKey(), setting.nonSecretValue());
                    }
                }
            }
            // Same split as PUT-as-update: non-secret stored fields as {@code raw}, secret names as preexisting keys.
            DataSourceConfiguration config = configFactory.apply(raw, existingSecretKeys);
            if (config == null) {
                return existingSecretKeys.isEmpty()
                    ? null
                    : FileDataSourceConfiguration.AuthMode.STATIC_CREDENTIALS.name().toLowerCase(Locale.ROOT);
            }
            if (config instanceof FileDataSourceConfiguration file) {
                FileDataSourceConfiguration.AuthMode mode = file.resolveAuthModeOrNull();
                return mode == null ? null : mode.name().toLowerCase(Locale.ROOT);
            }
            return null;
        } catch (Exception e) {
            // The factory throws for stored settings that resolve no auth (for example a data source stored empty).
            return null;
        }
    }

    @Override
    public DatasetShape datasetShape(Map<String, Object> datasetSettings, String resource) {
        Map<String, Object> settings = datasetSettings == null ? Map.of() : datasetSettings;
        String format = explicitFormat(settings);
        if (format == null && resource != null) {
            try {
                format = impliedDatasetFormat(settings, resource);
            } catch (IllegalArgumentException e) {
                // mixed/unknown pattern, or a registry veto (e.g. parquet.gz); leave format unresolved
            }
        }
        return new DatasetShape(format, compressionNameFromResource(resource));
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
        return validateDatasource(datasourceSettings, Set.of());
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings, Set<String> existingSecretKeys) {
        Map<String, Object> settings = datasourceSettings == null ? Map.of() : datasourceSettings;
        DataSourceConfiguration config = configFactory.apply(settings, existingSecretKeys);
        if (config instanceof FileDataSourceConfiguration fc && fc.isManagedIdentity() && managedIdentityEnabled.getAsBoolean() == false) {
            throw new ValidationException().addValidationError(FileDataSourceConfiguration.MANAGED_IDENTITY_DISABLED_MESSAGE);
        }
        if (isFederatedIdentityUsed(config) && federatedIdentityEnabled.getAsBoolean() == false) {
            throw new ValidationException().addValidationError(FEDERATED_IDENTITY_DISABLED_MESSAGE);
        }
        if (config != null) {
            ValidationException errors = new ValidationException();
            datasourceCheck.accept(config, errors);
            errors.throwIfValidationErrorsExist();
        }
        warnDeprecatedDatasourceKeys(settings);
        return config != null ? config.toStoredSettings() : Map.of();
    }

    private Boolean parseCacheSetting(Object value) {
        return parseCacheSetting(value, DatasetByteCache.FEATURE_FLAG.isEnabled(), supportedSchemes, type);
    }

    /** The {@code cache} setting's value; refused with {@code featureFlag} off, as a setting no dataset knows. */
    static Boolean parseCacheSetting(Object value, boolean featureFlag, Set<String> supportedSchemes, String type) {
        if (featureFlag == false) {
            throw new ValidationException().addValidationError("unknown setting [" + CACHE_SETTING + "]");
        }
        if (supportedSchemes.contains("file")) {
            throw new ValidationException().addValidationError(
                "setting ["
                    + CACHE_SETTING
                    + "] is not supported by datasets of data sources of type ["
                    + type
                    + "]: their files are on local disk"
            );
        }
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof String s) {
            String normalized = s.trim().toLowerCase(Locale.ROOT);
            if (normalized.equals("true") || normalized.equals("false")) {
                return normalized.equals("true");
            }
        }
        throw new ValidationException().addValidationError(
            "setting [" + CACHE_SETTING + "] must be [true] or [false], but was [" + value + "]"
        );
    }

    private void warnDeprecatedDatasourceKeys(Map<String, Object> settings) {
        for (Map.Entry<String, String> entry : deprecatedDatasourceKeys.entrySet()) {
            if (settings.containsKey(entry.getKey())) {
                deprecationLogger.warn(DeprecationCategory.API, type + "_" + entry.getKey() + "_on_datasource", entry.getValue());
            }
        }
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        ValidationException errors = new ValidationException();

        boolean schemeCheckFailed = validateResource(resource, errors);

        // The format filter is per listing, so a list that mixes a folder with other resources would either skip the
        // filter on the folder or drop what the other segments name. Refuse it rather than pick one.
        if (GlobExpander.isMixedFolderList(resource)) {
            errors.addValidationError(GlobExpander.MIXED_FOLDER_LIST_MESSAGE + ", but was [" + resource + "]");
        }

        if (datasetSettings == null) {
            datasetSettings = Map.of();
        }

        // The cache choice is the dataset's own setting whatever the format, so it is taken out before the per-format checks.
        Boolean cache = null;
        if (datasetSettings.containsKey(CACHE_SETTING)) {
            try {
                cache = parseCacheSetting(datasetSettings.get(CACHE_SETTING));
            } catch (ValidationException e) {
                errors.addValidationErrors(e.validationErrors());
            }
            datasetSettings = new HashMap<>(datasetSettings);
            datasetSettings.remove(CACHE_SETTING);
        }

        Map<String, Object> settings = datasetSettings;

        Set<String> acceptedFields = resolveAcceptedFields(resource, settings, errors, schemeCheckFailed);
        if (acceptedFields == null) {
            // Bad explicit format: a single "unknown format" error is already recorded. Skip field
            // rejection, per-key parsing and storage so the PUT fails on that one clear reason.
            errors.throwIfValidationErrorsExist();
            return Map.of();
        }

        // Plugin-provided dataset keys (e.g. region) are accepted as raw values; validate here that
        // they are non-empty strings, since the rest of validateDataset trusts acceptedFields without
        // re-checking value types.
        for (String key : additionalDatasetKeys) {
            Object value = settings.get(key);
            if (value != null && (value instanceof String s ? s.isBlank() : true)) {
                errors.addValidationError("[" + key + "] must be a non-empty string");
            }
        }

        Map<String, Object> result = new HashMap<>();

        // Only validate schema_sample_size when the resolved format claims it (CSV/NDJSON do; Parquet does not).
        if (acceptedFields.contains(SCHEMA_SAMPLE_SIZE)) {
            validateInt(settings, result, SCHEMA_SAMPLE_SIZE, 1, SCHEMA_SAMPLE_SIZE_MAX, errors);
        }
        // skip_rows is CSV/TSV-only. Not in DATASET_FIELDS: Parquet/NDJSON get the existing
        // "not supported for format" rejection when the format claims the key.
        if (acceptedFields.contains(SKIP_ROWS)) {
            validateInt(settings, result, SKIP_ROWS, 0, SKIP_ROWS_MAX, errors);
        }

        // Strictly validate the data-shape coordinator keys by delegating to the very parsers the
        // query path uses, so a malformed setting is rejected at PUT time with the same message it
        // would produce at query time. Each parser reads the keys it owns from the settings map.
        // error_mode + max_errors + max_error_ratio (incl. mutual exclusion) via the owning policy parser.
        // Registration refuses a bare budget (max_errors/max_error_ratio without error_mode) — the query
        // path infers skip_row in that case but the inference must be made explicit at registration time.
        validate(() -> ErrorPolicy.validateRegistrationBudget(settings), errors);
        validate(() -> ErrorPolicy.fromConfig(settings, ErrorPolicy.STRICT), errors);
        // partition_detection enum, plus the combinations in which one of the two active partition settings
        // (partition_detection, partition_path) would be silently ignored, via the owning parser.
        // (hive_partitioning is accepted but a no-op — handled below.) Stricter than the query path deliberately:
        // PartitionConfig resolves stored datasets leniently so an upgrade cannot turn a working dataset into a
        // query-time error, which means a new registration is the only place a contradiction can still be caught.
        validateEnum(
            settings,
            result,
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            PartitionConfig.Strategy.values(),
            PartitionConfig.Strategy::parse,
            errors
        );
        validate(() -> PartitionConfig.validate(settings), errors);
        // partition_spec grammar plus none+spec / template-key contradictions.
        // Reads partition_detection and partition_path itself.
        validate(() -> PartitionSpec.validate(settings), errors);
        // hive_partitioning is accepted but ignored (deprecated no-op). Two warning sites:
        // (1) here, at CRUD time for stored datasets; (2) FileSourceFactory.validateConfig, at schema-resolution
        // time for inline FROM "..." WITH {...} queries that have no CRUD path (fires only on schema-cache misses,
        // not on every query). PartitionConfig.fromConfig is intentionally NOT a warning site — it runs on every
        // query against every stored dataset. The message is value-aware: false was the only value that ever did
        // anything (it disabled detection), so it names the replacement; any other value was always a no-op and
        // is told to simply remove the key.
        Object hivePartitioningValue = settings.get(PartitionConfig.CONFIG_PARTITIONING_HIVE);
        if (hivePartitioningValue != null) {
            if ("false".equalsIgnoreCase(hivePartitioningValue.toString())) {
                deprecationLogger.warn(
                    DeprecationCategory.API,
                    HIVE_PARTITIONING_FALSE_DEPRECATION_KEY,
                    HIVE_PARTITIONING_FALSE_DEPRECATION_MESSAGE
                );
            } else {
                deprecationLogger.warn(
                    DeprecationCategory.API,
                    HIVE_PARTITIONING_NOOP_DEPRECATION_KEY,
                    HIVE_PARTITIONING_NOOP_DEPRECATION_MESSAGE
                );
            }
        }
        // file_exclusions: array-of-strings shape here, pattern compilation via the owning parser. Stricter than the query path for the
        // same reason as the partition
        // settings above: ExclusionConfig.fromConfig degrades a malformed stored value to its default so an
        // upgrade cannot break a working dataset, which leaves registration as the only place to catch it.
        validateStringList(settings, result, ExclusionConfig.CONFIG_FILE_EXCLUSIONS, errors);
        validate(() -> ExclusionConfig.validate(settings), errors);
        Object schemaResolution = settings.get(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION);
        if (schemaResolution != null) {
            validate(() -> FormatReader.SchemaResolution.parse(schemaResolution.toString()), errors);
        }
        // file_sort_by + file_order: FFW-only, unknown values named. Same parser the query path uses so PUT and WITH
        // cannot diverge. Either key alone is legal under FFW (the other defaults).
        validate(() -> FileOrderConfig.validate(settings), errors);
        Object targetSplitSize = settings.get(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE);
        if (targetSplitSize != null) {
            String trimmedSplitSize = targetSplitSize.toString().trim();
            if (trimmedSplitSize.isEmpty() == false) {
                validate(() -> FileSplitProvider.validateTargetSplitSize(trimmedSplitSize), errors);
            }
        }
        int errorsBeforeProbeKeys = errors.validationErrors().size();
        Object splitProbeWindow = settings.get(FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW);
        if (splitProbeWindow != null) {
            String trimmedProbeWindow = splitProbeWindow.toString().trim();
            if (trimmedProbeWindow.isEmpty() == false) {
                validate(() -> FileSplitProvider.validateSplitProbeWindow(trimmedProbeWindow), errors);
            }
        }
        Object maxSplitProbes = settings.get(FileSplitProvider.CONFIG_MAX_SPLIT_PROBES);
        if (maxSplitProbes != null) {
            String trimmedMaxProbes = maxSplitProbes.toString().trim();
            if (trimmedMaxProbes.isEmpty() == false) {
                validate(() -> FileSplitProvider.validateMaxSplitProbes(trimmedMaxProbes), errors);
            }
        }
        // The two probe keys form one read budget, so the pair is checked against its own effective values
        // (defaulting whichever is absent) rather than by either key's parser. Only once both parse: a malformed
        // value is already reported above, and re-parsing it here would report it twice.
        if (errors.validationErrors().size() == errorsBeforeProbeKeys) {
            validate(() -> FileSplitProvider.validateProbeBudget(settings), errors);
        }

        // Normalize the format selector before raw storage so the representation in cluster state
        // is canonical (lowercase, trimmed) regardless of how the user typed it. This ensures that
        // format="CSV" and format="csv" produce identical cluster-state entries and the same
        // SchemaCacheKey string at query time.
        Object rawFormat = settings.get(FormatNameResolver.CONFIG_FORMAT);
        if (rawFormat != null && acceptedFields.contains(FormatNameResolver.CONFIG_FORMAT)) {
            String normalized = FormatNameResolver.normalizeFormatValue(rawFormat);
            if (normalized.isEmpty() == false) {
                result.put(FormatNameResolver.CONFIG_FORMAT, normalized);
            }
        }

        // Store every accepted setting that is present, as its raw value. Each query-time consumer
        // re-parses from value.toString(), so raw storage avoids type-coercion mismatches. Format-specific
        // fields pass through here; value-level validation runs below via the format's registered validator.
        // The parsed schema_sample_size and format selector placed above are left intact.
        for (Map.Entry<String, Object> entry : settings.entrySet()) {
            if (acceptedFields.contains(entry.getKey()) && result.containsKey(entry.getKey()) == false) {
                result.put(entry.getKey(), entry.getValue());
            }
        }

        // Value-validate format-specific keys: resolve the format (explicit setting > resource extension)
        // and call its registered validator. The validator is fail-fast within format-specific keys; its
        // single error accumulates into the shared ValidationException alongside any base-field errors.
        if (formatConfigKeyResolver != null) {
            String resolvedFormat = explicitFormat(settings);
            if (resolvedFormat == null && resource != null) {
                resolvedFormat = formatFromExtension(resource);
            }
            if (resolvedFormat != null) {
                FormatSpec.FormatConfigValidator fmtValidator = formatConfigKeyResolver.validatorForFormat(resolvedFormat);
                if (fmtValidator != null) {
                    Set<String> formatKeys = formatConfigKeyResolver.configKeysForFormat(resolvedFormat);
                    if (formatKeys != null) {
                        Map<String, Object> fmtSettings = new HashMap<>();
                        for (String key : formatKeys) {
                            // A reader may recognise a base field too (e.g. schema_sample_size), but base
                            // fields are owned by the dedicated checks above — forwarding one here would
                            // report the same bad value twice, with two different messages.
                            if (DATASET_FIELDS.contains(key) == false && settings.containsKey(key)) {
                                fmtSettings.put(key, settings.get(key));
                            }
                        }
                        if (fmtSettings.isEmpty() == false) {
                            validate(() -> fmtValidator.validate(fmtSettings), errors);
                        }
                    }
                }
            }
        }

        errors.throwIfValidationErrorsExist();
        if (cache != null) {
            result.put(CACHE_SETTING, cache);
        }
        // New PUTs that omit schema_resolution store the cluster default (first_file_wins) so GET
        // and a later no-op PUT of that same body see the same map. Re-PUT of a legacy document that
        // still omits the key is a full replace and also stores first_file_wins. Cluster-state
        // documents that predate this key hydrate as union_by_name at query time; that path does
        // not go through this validator.
        //
        // Stamped on every omit-key PUT, including single-file and declared-mapping datasets. GET
        // then shows the same default a later glob would use; the key is inert until
        // resolveMultiFile consults it.
        if (result.get(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION) == null) {
            result.put(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION, FormatReader.DEFAULT_SCHEMA_RESOLUTION.configName());
        }
        return result;
    }

    private boolean isFederatedIdentityUsed(DataSourceConfiguration config) {
        return config != null
            && ((config instanceof FileDataSourceConfiguration fc && fc.isFederatedIdentity()) || config.hasFederatedAuth());
    }

    /**
     * Runs an owning component's parser purely for its validation side effect, translating any
     * parse failure into an accumulated CRUD validation error. {@link IllegalArgumentException}
     * covers the enum/number/conflict parsers; {@link ElasticsearchException} covers
     * {@code ByteSizeValue} parse failures from {@link FileSplitProvider#validateTargetSplitSize}.
     */
    private static void validate(Runnable parser, ValidationException errors) {
        try {
            parser.run();
        } catch (IllegalArgumentException | ElasticsearchException e) {
            errors.addValidationError(e.getMessage());
        }
    }

    /**
     * Resolves the set of accepted dataset fields from the resolved file format and records any
     * field-level validation errors against {@code errors} (unknown fields, an unknown explicit
     * {@code format}, or format-specific settings on a resource whose format cannot be determined).
     *
     * <p>The format is resolved as: explicit {@code format} setting → unique format implied by the
     * resource pattern ({@link FormatNameResolver#datasetFormat}) → error. A known format accepts the
     * coordinator fields plus that format's keys, with rejections split by {@link #acceptForFormat}.
     * Without a resolver, {@code format} itself is rejected (see {@link #DATASET_FIELDS_WITHOUT_FORMAT}).
     * Registry vetoes (whole-file compression on parquet/ORC, a non-GA codec on release) are recorded
     * as validation errors and also return {@code null} so the PUT fails on that one reason.
     * A pattern that implies zero or two-plus formats is a validation error with the same wording as
     * query time.
     *
     * <p>Returns {@code null} to signal that field-level validation must stop: an explicit {@code format}
     * is not registered, the registry vetoed the resource, or the pattern does not imply exactly one
     * format. The caller short-circuits on the error already recorded rather than piling on per-key
     * messages.
     */
    @Nullable
    private Set<String> resolveAcceptedFields(
        @Nullable String resource,
        Map<String, Object> settings,
        ValidationException errors,
        boolean schemeCheckFailed
    ) {
        if (formatConfigKeyResolver == null) {
            // No registry to validate formats against: reject `format` and every format-specific key.
            Set<String> effective = effectiveDatasetKeys(DATASET_FIELDS_WITHOUT_FORMAT);
            rejectUnknownFields(settings, effective, errors);
            return effective;
        }

        String explicitFormat = explicitFormat(settings);
        if (explicitFormat != null) {
            Set<String> formatKeys = formatConfigKeyResolver.configKeysForFormat(explicitFormat);
            if (formatKeys == null) {
                errors.addValidationError(unknownFormatError(explicitFormat, formatConfigKeyResolver.knownFormats()));
                return null;
            }
            if (recordRegistryVeto(explicitFormat, resource, errors)) {
                return null;
            }
            return acceptForFormat(settings, explicitFormat, formatKeys, errors);
        }

        // No usable explicit format: the pattern must imply exactly one format. A missing resource
        // already recorded "[resource] is required"; do not pile on a format error naming null.
        if (resource == null) {
            Set<String> effective = effectiveDatasetKeys(COORDINATOR_DATASET_KEYS);
            rejectUnknownFields(settings, effective, errors);
            return effective;
        }
        // A resource whose URI scheme is not recognised cannot have its format inferred, so
        // format-specific keys must not be reported as unknown — they are only unresolvable because
        // the resource failed, and the scheme error is the one the user should act on. Genuinely
        // independent coordinator-level faults (e.g. a malformed error_mode) still accumulate.
        // Resources that pass the scheme check but fail the provider-level resourceCheck (empty
        // S3 authority, ARN, MRAP) are not suppressed here: their scheme is valid so the format
        // can still be inferred from the file extension.
        if (schemeCheckFailed) {
            Set<String> effective = effectiveDatasetKeys(COORDINATOR_DATASET_KEYS);
            Set<String> allFormatKeys = allFormatConfigKeys();
            Map<String, Object> nonFormatSettings = new HashMap<>();
            for (Map.Entry<String, Object> entry : settings.entrySet()) {
                if (allFormatKeys.contains(entry.getKey()) == false) {
                    nonFormatSettings.put(entry.getKey(), entry.getValue());
                }
            }
            rejectUnknownFields(nonFormatSettings, effective, errors);
            return effective;
        }
        // A folder names no object, so nothing in the resource implies a format: say so rather than report the
        // generic inference failure. Like that failure, it is a consequence of a broken resource when an earlier check
        // already refused it (an S3 location with no bucket also ends in a slash), so it is not reported on top.
        if (GlobExpander.isFoldersOnly(resource)) {
            if (errors.validationErrors().isEmpty()) {
                errors.addValidationError(
                    "["
                        + FormatNameResolver.CONFIG_FORMAT
                        + "] is required when [resource] names a folder (ends in '/') but was ["
                        + resource
                        + "]"
                );
            }
            return null;
        }
        try {
            String impliedFormat = impliedDatasetFormat(settings, resource);
            Set<String> formatKeys = formatConfigKeyResolver.configKeysForFormat(impliedFormat);
            return acceptForFormat(settings, impliedFormat, formatKeys != null ? formatKeys : Set.of(), errors);
        } catch (IllegalArgumentException e) {
            if (errors.validationErrors().isEmpty()) {
                // No prior error: the format-inference message stands alone and is informative.
                errors.addValidationError(e.getMessage());
            }
            // If prior errors exist (e.g. a resourceCheck failure already recorded), suppress the
            // format-inference error: "cannot determine format" is a consequence of the broken
            // resource, not an independent finding. The PUT fails on the already-recorded reason.
            return null;
        }
    }

    /**
     * Unique implied format for PUT/shape. Production always has a {@link FormatReaderRegistry};
     * tests that wire only {@link FormatConfigKeyResolver} map clean extensions through that map
     * so {@code *.parquet} still infers parquet without a live reader.
     */
    private String impliedDatasetFormat(Map<String, Object> settings, String resource) {
        if (formatReaderRegistry != null) {
            return FormatNameResolver.datasetFormat(settings, resource, formatReaderRegistry);
        }
        if (formatConfigKeyResolver == null) {
            throw new IllegalArgumentException(FormatNameResolver.ambiguousDatasetFormatMessage());
        }
        return FormatNameResolver.datasetFormat(settings, resource, candidate -> {
            String ext = FormatNameResolver.extractCleanExtension(candidate);
            if (ext == null) {
                return null;
            }
            return formatConfigKeyResolver.formatForExtension("." + ext);
        });
    }

    /** Returns a set that unions {@code base} with {@link #additionalDatasetKeys}. */
    private Set<String> effectiveDatasetKeys(Set<String> base) {
        if (additionalDatasetKeys.isEmpty()) {
            return base;
        }
        Set<String> merged = new HashSet<>(base);
        merged.addAll(additionalDatasetKeys);
        return Set.copyOf(merged);
    }

    /**
     * Union of every registered format's config keys. Used by the unknown-format branch to tell a
     * genuine typo apart from a real format-specific setting on a resource whose format cannot be
     * determined. Only called when {@link #formatConfigKeyResolver} is non-null.
     */
    private Set<String> allFormatConfigKeys() {
        Set<String> all = new HashSet<>();
        for (String format : formatConfigKeyResolver.knownFormats()) {
            Set<String> keys = formatConfigKeyResolver.configKeysForFormat(format);
            if (keys != null) {
                all.addAll(keys);
            }
        }
        return all;
    }

    /**
     * The validation error reported when an explicit {@code format} value is not a registered format.
     * Exposed so tests assert the exact message against the same literal production emits, rather than
     * a brittle substring. {@code knownFormats} is sorted for a deterministic message.
     */
    public static String unknownFormatError(String format, Set<String> knownFormats) {
        return "unknown format [" + format + "]; known formats: " + new TreeSet<>(knownFormats);
    }

    /**
     * The validation error reported when a format-specific setting is present but the resource's format
     * cannot be determined (no usable {@code format} value and an unknown or absent extension). Exposed so
     * tests assert the exact message against the same literal production emits. {@code formatSpecificKeys}
     * is sorted for a deterministic message.
     */
    public static String cannotDetermineFormatError(String resource, Set<String> formatSpecificKeys) {
        return "cannot determine the format of ["
            + resource
            + "] from its extension; set [format] to use "
            + new TreeSet<>(formatSpecificKeys);
    }

    /**
     * Reported when a setting is real format vocabulary — some registered format claims it — but the
     * resolved format does not: not a typo, so not an "unknown setting". Exposed so tests assert the
     * exact production message.
     */
    public static String notSupportedByFormatError(String setting, String format) {
        return "[" + setting + "] is not supported for format [" + format + "]";
    }

    /**
     * Accepts {@link #COORDINATOR_DATASET_KEYS} unioned with {@code formatKeys} and
     * {@link #additionalDatasetKeys}. Rejections are split: a key claimed by some other registered
     * format draws {@link #notSupportedByFormatError} naming the resolved format; anything else is a
     * typo reported as a generic unknown setting.
     */
    private Set<String> acceptForFormat(Map<String, Object> settings, String format, Set<String> formatKeys, ValidationException errors) {
        Set<String> accepted = new HashSet<>(COORDINATOR_DATASET_KEYS);
        accepted.addAll(formatKeys);
        accepted.addAll(additionalDatasetKeys);
        Set<String> allFormatKeys = allFormatConfigKeys();
        Map<String, Object> unknownKeys = new HashMap<>();
        for (Map.Entry<String, Object> entry : settings.entrySet()) {
            String key = entry.getKey();
            if (accepted.contains(key)) {
                continue;
            }
            if (allFormatKeys.contains(key)) {
                errors.addValidationError(notSupportedByFormatError(key, format));
            } else {
                unknownKeys.put(key, entry.getValue());
            }
        }
        rejectUnknownFields(unknownKeys, accepted, errors);
        return accepted;
    }

    /**
     * Returns the explicit, usable {@code format} value from the settings, or {@code null} when
     * {@code format} is absent, blank, or the {@link FormatNameResolver#FORMAT_AUTO} sentinel (all of
     * which mean "infer from the extension"). Delegates to
     * {@link FormatNameResolver#parseExplicitFormat} so normalization and sentinel handling are
     * single-sourced.
     */
    @Nullable
    private static String explicitFormat(Map<String, Object> settings) {
        return FormatNameResolver.parseExplicitFormat(settings.get(FormatNameResolver.CONFIG_FORMAT));
    }

    /**
     * Resolves the logical format name from a resource through
     * {@link FormatNameResolver#resolveFormatName}. Returns {@code null} when no registry is
     * attached or the name is unreadable (no extension, or an extension the registry cannot map).
     * Whole-file-compression vetoes from the registry propagate as {@link IllegalArgumentException}
     * so CRUD can surface them as validation errors. This method does not walk suffixes itself.
     */
    @Nullable
    String formatFromExtension(String resource) {
        if (formatReaderRegistry == null) {
            return null;
        }
        String objectName = objectNameForResolution(resource);
        if (objectName == null || objectName.isEmpty()) {
            return null;
        }
        try {
            return FormatNameResolver.resolveFormatName(null, objectName, formatReaderRegistry);
        } catch (FormatReaderRegistry.UnreadableObjectException e) {
            return null;
        }
    }

    /**
     * Runs the named format through {@link FormatReaderRegistry#byNameForObject} so an explicit
     * {@code format} cannot skip a wrapWithCodec veto (e.g. {@code format: parquet} on
     * {@code data.parquet.gz}). Returns {@code true} when a veto was recorded.
     */
    private boolean recordRegistryVeto(String formatName, @Nullable String resource, ValidationException errors) {
        if (formatReaderRegistry == null || resource == null) {
            return false;
        }
        String objectName = objectNameForResolution(resource);
        if (objectName == null || objectName.isEmpty()) {
            return false;
        }
        try {
            formatReaderRegistry.byNameForObject(formatName, objectName);
            return false;
        } catch (IllegalArgumentException e) {
            errors.addValidationError(e.getMessage());
            return true;
        }
    }

    /**
     * Object name the registry should see. {@link StoragePath} is scheme-aware: HTTP/HTTPS strip
     * query/fragment, object-store schemes keep {@code ?} and {@code #} as literal key characters.
     * Scheme-less names (the consistency pin) fall back to the raw string.
     */
    @Nullable
    private static String objectNameForResolution(String resource) {
        if (resource == null || resource.isEmpty()) {
            return null;
        }
        try {
            String objectName = StoragePath.of(resource).objectName();
            if (objectName.isEmpty() == false) {
                return objectName;
            }
        } catch (IllegalArgumentException e) {
            // bare names such as data.csv are not StoragePath URIs
        }
        return resource;
    }

    /**
     * Codec name for the resource's outer compression suffix, {@code uncompressed} when the object
     * name has no known compression suffix, or {@code null} when the resource cannot be resolved.
     */
    @Nullable
    private String compressionNameFromResource(String resource) {
        if (resource == null) {
            return null;
        }
        String objectName = objectNameForResolution(resource);
        if (objectName == null) {
            return null;
        }
        int lastDot = objectName.lastIndexOf('.');
        if (lastDot < 0 || lastDot == objectName.length() - 1) {
            return "uncompressed";
        }
        String ext = objectName.substring(lastDot).toLowerCase(Locale.ROOT);
        String name = DataSourceInventoryVocabulary.COMPRESSION_BY_EXTENSION.get(ext);
        return name != null ? name : "uncompressed";
    }

    /**
     * Validates the resource field. Returns {@code true} if and only if the resource was
     * non-null/non-blank and the scheme check specifically failed (no registered scheme prefix
     * matched). Returns {@code false} in all other cases: missing resource, or a resource whose
     * scheme matched but whose provider-level check ({@link #resourceCheck}) recorded an error.
     */
    private boolean validateResource(String resource, ValidationException errors) {
        if (resource == null || resource.isBlank()) {
            errors.addValidationError("[resource] is required");
            return false;
        }
        // Case-insensitive scheme match. Each plugin declares scheme names without "://" via supportedSchemes();
        // we append "://" here to ensure prefix matching is unambiguous (so e.g. "s3foo://" doesn't match "s3").
        boolean schemeMatch = false;
        for (String scheme : supportedSchemes) {
            String prefix = scheme + "://";
            if (resource.regionMatches(true, 0, prefix, 0, prefix.length())) {
                schemeMatch = true;
                break;
            }
        }
        if (schemeMatch == false) {
            StringBuilder sb = new StringBuilder("[");
            boolean first = true;
            for (String s : new TreeSet<>(supportedSchemes)) {
                if (first == false) {
                    sb.append(", ");
                }
                sb.append(s).append("://");
                first = false;
            }
            sb.append(']');
            errors.addValidationError("[resource] must use one of the supported URI schemes " + sb + " but was [" + resource + "]");
            return true;
        }
        resourceCheck.accept(resource, errors);
        return false;
    }

    /**
     * Resolves file-format metadata for dataset CRUD validation. Built from all registered
     * {@link FormatSpec} declarations at startup (see {@code EsqlPlugin}).
     */
    public interface FormatConfigKeyResolver {

        /**
         * Builds a resolver from a format-name → config-keys map, an extension → format-name map, and
         * an optional format-name → value-validator map.
         * Captures immutable copies so the result is safe for concurrent reads, and lowercases the
         * lookup arguments so callers need not normalize first. {@link #knownFormats()} is the
         * config-keys map's key set, so it stays consistent with {@link #configKeysForFormat} by
         * construction. This is the implementation used in production (see {@code EsqlPlugin}); tests
         * use it too rather than hand-rolling a stand-in.
         */
        static FormatConfigKeyResolver of(
            Map<String, Set<String>> formatConfigKeys,
            Map<String, String> formatByExtension,
            Map<String, FormatSpec.FormatConfigValidator> formatValidators
        ) {
            Map<String, Set<String>> keysByFormat = Map.copyOf(formatConfigKeys);
            Map<String, String> formatByExt = Map.copyOf(formatByExtension);
            Map<String, FormatSpec.FormatConfigValidator> validators = formatValidators.isEmpty() ? Map.of() : Map.copyOf(formatValidators);
            Set<String> formats = keysByFormat.keySet();
            return new FormatConfigKeyResolver() {
                @Override
                public Set<String> configKeysForFormat(String formatName) {
                    return keysByFormat.get(formatName.toLowerCase(Locale.ROOT));
                }

                @Override
                public String formatForExtension(String extension) {
                    return formatByExt.get(extension.toLowerCase(Locale.ROOT));
                }

                @Override
                public Set<String> knownFormats() {
                    return formats;
                }

                @Override
                public FormatSpec.FormatConfigValidator validatorForFormat(String formatName) {
                    return validators.get(formatName.toLowerCase(Locale.ROOT));
                }
            };
        }

        /**
         * Builds a resolver from a format-name → config-keys map and an extension → format-name map,
         * with no per-format value validators. Backward-compatible delegate.
         */
        static FormatConfigKeyResolver of(Map<String, Set<String>> formatConfigKeys, Map<String, String> formatByExtension) {
            return of(formatConfigKeys, formatByExtension, Map.of());
        }

        /**
         * Returns the set of per-dataset config keys the named format recognises (possibly empty for a
         * known format with no extra keys, e.g. {@code orc}), or {@code null} if the format name is not
         * registered.
         */
        @Nullable
        Set<String> configKeysForFormat(String formatName);

        /**
         * Returns the logical format name (e.g. {@code "ndjson"}) registered for the given file
         * extension (leading dot, lowercased), or {@code null} if the extension maps to no known format.
         */
        @Nullable
        String formatForExtension(String extension);

        /** Returns all registered format names (lowercased); used only for the unknown-format error message. */
        Set<String> knownFormats();

        /**
         * Returns the value validator for the named format, or {@code null} if the format has no value
         * validator (values are accepted as-is, validated at query time).
         */
        @Nullable
        FormatSpec.FormatConfigValidator validatorForFormat(String formatName);
    }
}
