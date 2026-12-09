/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan;

import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.MapParam;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.session.EsqlLicenseChecker;
import org.elasticsearch.xpack.esql.session.ExemplarsSettings;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The catalog of registered ES|QL query settings.
 *
 * <p>Each entry is one fluent declaration. {@link QuerySettingDef} carries the schema and the read API;
 * this class is a list of constants plus the entry points that use them — {@link #validate} for the in-query SET
 * pass, {@link #resolve} for the merge that produces a {@link ResolvedSettings}, and the cluster-setting
 * registration and warning.
 *
 * <h2>Adding a new setting</h2>
 *
 * <pre>{@code
 *   public static final QuerySettingDef<String> MY_SETTING = QuerySettingDef
 *       .string("my_setting")
 *       .withDefault("foo")
 *       .withRequestBody()       // accept under settings.{my_setting}
 *       .build();
 * }</pre>
 *
 * Then add the constant to {@link #ALL} to register it. Read anywhere via
 * {@code MY_SETTING.get(resolvedSettings)}.
 *
 * <p>The documentation section of the setting is generated from its {@code @Param} annotation, and the list of
 * places where it can also be set from its declaration, by running {@code QuerySettingsTests}. A setting that opts in with
 * {@code withRequestBody()} must also be added to {@code EsqlQuerySettings} in the
 * <a href="https://github.com/elastic/elasticsearch-specification">elasticsearch-specification</a> repository;
 * {@code QuerySettingsTests#testRequestBodyExposedSettings} fails as a reminder.
 */
public final class QuerySettings {

    private static final Logger logger = LogManager.getLogger(QuerySettings.class);

    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(QuerySettings.class);

    @Param(name = "project_routing", type = { "keyword" }, description = """
        Limits the scope of a [cross-project search (CPS)](/reference/query-languages/esql/esql-cross-serverless-projects.md) to \
        specific projects before query execution, based on a \
        [Lucene query expression](docs-content://explore-analyze/cross-project-search/cross-project-search-project-routing.md) \
        evaluated against project tags. Excluded projects are not queried, which can reduce cost and latency. \
        """)
    @Example(file = "from", tag = "project-routing", description = "Route a query to a specific project by alias:")
    public static final QuerySettingDef<String> PROJECT_ROUTING = QuerySettingDef.string("project_routing")
        .withServerlessOnly()
        .withValidator((value, ctx) -> ctx.crossProjectEnabled() ? null : "cross-project search not enabled")
        .withRequestBody()
        .withAliasAtRoot()
        .build();

    @Param(
        name = "time_zone",
        type = { "keyword" },
        since = "9.4+",
        description = "The default timezone to be used in the query. Defaults to UTC, and overrides the `time_zone` request parameter. "
            + "See [timezones](/reference/query-languages/esql/esql-rest.md#esql-timezones).\n\n"
            + "{applies_to}`{\"stack\": \"ga 9.6+\", \"serverless\": \"unavailable\"}` "
            + "The default itself is configurable. If a query does not specify a timezone, the "
            + "`esql.query.settings.time_zone` cluster setting supplies it. If that cluster setting is not configured "
            + "either, the timezone is UTC."
    )
    @Example(file = "tbucket", tag = "set-timezone-example")
    public static final QuerySettingDef<ZoneId> TIME_ZONE = QuerySettingDef.string("time_zone", QuerySettings::parseZoneId)
        .withDefault(ZoneOffset.UTC)
        .withClusterDefault()
        .withRequestBody()
        .withAliasAtRoot()
        .canonicalize(ZoneId::normalized)
        .build();

    @Param(name = "unmapped_fields", type = { "keyword" }, since = "preview 9.3-9.4, ga 9.5+", description = """
        Determines how unmapped fields are treated.
        For a conceptual overview and use cases, including performance considerations, refer to
        [Unmapped fields](/reference/query-languages/esql/esql-unmapped-fields.md).

        An unmapped field is present in documents but not defined in the index mapping. Across the queried indices, a field is:

        - *fully unmapped* if none of the queried indices map it.
        - *partially mapped* (also called *partially unmapped*) if some of the queried indices map it and others don't.
          In the indices that don't map it, its values are `null` unless they are loaded with `LOAD`.

        Possible values are:

        - `DEFAULT` : Standard ESQL queries fail when referencing fully unmapped fields.
        - `NULLIFY` : Treats referenced unmapped fields as null values. Fully unmapped fields that are never mentioned do not
          appear in the output.
        - `LOAD` : Loads referenced fully unmapped fields from the stored
          [`_source`](/reference/elasticsearch/mapping-reference/mapping-source-field.md) with type `keyword`. Or nullifies them if
          absent from `_source`. Also loads partially mapped fields from `_source` in the indices where they are unmapped,
          even if the query doesn't reference them.
        {applies_to}`stack: preview =9.4, ga 9.5+`
        - `LOAD_ALL` : Does everything `LOAD` does, and also returns all unmapped fields in a
          single `_unmapped_fields` column. That column holds, for each row, a JSON object of the row's unmapped `_source` fields.
          Refer to [Load all unmapped fields](/reference/query-languages/esql/esql-unmapped-fields.md#esql-unmapped-fields-load-all).
          {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview`

        [`PROMQL`](/reference/query-languages/esql/commands/promql.md) queries have their own specific semantics for unmapped fields.

        Special notes about the `LOAD` and `LOAD_ALL` options:
        - [`PROMQL`](/reference/query-languages/esql/commands/promql.md) is not supported with `LOAD` or `LOAD_ALL`.
        - Referencing subfields of `flattened` parents is not supported.
        - `LOAD_ALL` supports a subset of commands.
          Other commands fail with an error that lists the supported ones.
          {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview`
        - `LOAD_ALL` is not supported in a view definition, and the setting stops at a view's boundary.
          Refer to [Limitations specific to
          `LOAD_ALL`](/reference/query-languages/esql/esql-unmapped-fields.md#esql-unmapped-fields-load-all-limitations).
          {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview`
        - `_unmapped_fields` is not a reserved name. If the query already has a column named `_unmapped_fields`, because the query
          refers to or creates it, or because a view outputs it, that column is used instead and the unmapped fields are not
          returned in it.
          {applies_to}`stack: preview 9.6+` {applies_to}`serverless: preview`
        - [Full-text search functions](/reference/query-languages/esql/functions-operators/search-functions.md) are supported,
          although unmapped fields cannot be loaded without an explicit invocation of `to_text`.
          {applies_to}`stack: ga 9.5+`
          - Full-text search functions are not supported anywhere in the query. {applies_to}`stack: preview =9.4`
        - Partially unmapped non-`keyword` fields can be used in expressions. If the field is mapped to a single type and there's an
          available conversion from `keyword` to that type, the implicit conversion is applied. If there's no available conversion
          (for example `text`, `aggregate_metric_double`, or `dense_vector`), and an explicit one has not been provided by the user,
          values retain the mapped type but are `null` for rows from indices where the field is unmapped.
          {applies_to}`stack: ga 9.5+`
          - Partially unmapped non-`keyword` fields must be referenced inside a cast or conversion function (e.g. `::TYPE` or
            `TO_TYPE`), unless referenced in `KEEP` or `DROP`. {applies_to}`stack: preview =9.4`

        {applies_to}`{"stack": "ga 9.6+", "serverless": "unavailable"}`
        The default itself is configurable. If a query does not specify a value, the
        `esql.query.settings.unmapped_fields` cluster setting supplies it. If that cluster setting is not configured
        either, the value is `DEFAULT`.
        """)
    @Example(file = "unmapped-nullify", tag = "unmapped-nullify-simple-keep", description = """
        Field `unmapped_message` is not mapped; it doesn't appear in the mapping of index `partial_mapping_sample_data`. It appears,
        however, in the stored `_source` of all documents in this index.

        The `NULLIFY` option will treat this field as `null`.
        """)
    @Example(file = "unmapped-load", tag = "unmapped-load-sample", description = """
        Field `unmapped_message` is not mapped; it doesn't appear in the mapping of index `partial_mapping_sample_data`. It appears,
        however, in the stored `_source` of all documents in this index.

        The `LOAD` option will load this field from `_source` and treat it like a `keyword` type field.
        """)
    public static final QuerySettingDef<UnmappedResolution> UNMAPPED_FIELDS = QuerySettingDef.string(
        "unmapped_fields",
        QuerySettings::parseUnmappedResolution
    )
        .withDefault(UnmappedResolution.DEFAULT)
        .withClusterDefault()
        .withRequestBody()
        .withTelemetryLabels(
            Arrays.stream(UnmappedResolution.values()).map(UnmappedResolution::settingValue).toList(),
            UnmappedResolution::settingValue
        )
        .build();

    @Param(
        name = "column_metadata",
        type = { "boolean" },
        since = "9.5.0",
        description = "When enabled, column metadata is added to the `_query` response as additional `_meta` properties."
            + " Defaults to `false`. `_meta.bucket` is added for columns corresponding to the `BUCKET` function"
            + " and contains bucket interval and unit for queries where it can be determined.\n\n"
            + "{applies_to}`{\"stack\": \"preview 9.7+\", \"serverless\": \"preview\"}` "
            + "Every column also reports what `DESCRIBE` reports about it, other than what the column already reports (its"
            + " name, type, `original_types` and `suggested_cast`), under the same names:"
            + " `role`, `field`, `origin`, `metric_type`, `unit`, `interval`, `time_zone` and `description`. Values that are not"
            + " known are left out, and a value with several entries is a list.\n\n"
            + "{applies_to}`{\"stack\": \"ga 9.6+\", \"serverless\": \"unavailable\"}` "
            + "The default itself is configurable. If a query does not specify a value, the "
            + "`esql.query.settings.column_metadata` cluster setting supplies it. If that cluster setting is not "
            + "configured either, the value is `false`."
    )
    public static final QuerySettingDef<Boolean> COLUMN_METADATA = QuerySettingDef.bool("column_metadata")
        .withDefault(Boolean.FALSE)
        .withClusterDefault()
        .withPreview()
        .withRequestBody()
        .build();

    @Param(
        name = "wildcards_match_datasets",
        type = { "boolean" },
        // Stated rather than derived, and therefore without `since`: this setting belongs to Data Federation, so its
        // applies_to follows the Data Federation pages rather than the setting's own lifecycle.
        // applies_to carries the version, so declaring since too is rejected by the renderer.
        applies_to = "serverless: preview\nstack: preview 9.6+",
        description = "When enabled, a wildcard in `FROM` also matches registered datasets."
            + " Defaults to `false`, so a wildcard does not match a dataset and a dataset is reached by its"
            + " exact name. Other abstractions a wildcard matches are unaffected.\n\n"
            + "{applies_to}`{\"serverless\": \"unavailable\"}` "
            + "The default itself is configurable. If a query does not specify a value, the "
            + "`esql.query.settings.wildcards_match_datasets` cluster setting supplies it. If that cluster setting is not "
            + "configured either, the value is `false`."
    )
    public static final QuerySettingDef<Boolean> WILDCARDS_MATCH_DATASETS = QuerySettingDef.bool("wildcards_match_datasets")
        .withDefault(Boolean.FALSE)
        .withClusterDefault()
        .withPreview()
        .withRequestBody()
        .build();

    @Param(
        name = "wildcards_match_views",
        type = { "boolean" },
        since = "9.6+",
        description = "When enabled, a wildcard in `FROM` also matches registered views."
            + " Defaults to `false`, so a wildcard does not match a view and a view is reached by its"
            + " exact name. Other abstractions a wildcard matches are unaffected.\n\n"
            + "{applies_to}`{\"serverless\": \"unavailable\"}` "
            + "The default itself is configurable. If a query does not specify a value, the "
            + "`esql.query.settings.wildcards_match_views` cluster setting supplies it. If that cluster setting is not "
            + "configured either, the value is `false`."
    )
    public static final QuerySettingDef<Boolean> WILDCARDS_MATCH_VIEWS = QuerySettingDef.bool("wildcards_match_views")
        .withDefault(Boolean.FALSE)
        .withClusterDefault()
        .withRequestBody()
        .build();

    @Param(
        name = "approximation",
        type = { "boolean", "map_param" },
        since = "9.5+, preview =9.4",
        description = "Enables [query approximation](/reference/query-languages/esql/esql-query-approximation.md) if possible for the "
            + "query. A boolean value `false` (default) disables query approximation and `true` enables it with "
            + "default settings. Map values enable query approximation with custom settings.\n\n"
            + "When `approximation` is set in more than one place, for example in the request body and with `SET`, `rows` "
            + "falls back to the less specific place if the more specific one doesn't set it. `confidence_level` always "
            + "comes from the most specific place, so it resets to `0.90` when that place doesn't set it. A `false` value "
            + "discards the values of the less specific places, so if a more specific place enables approximation "
            + "again without setting `rows`, `rows` is the system default.\n\n"
            + "{applies_to}`{\"stack\": \"ga 9.6+\", \"serverless\": \"unavailable\"}` "
            + "The default itself is configurable. If a query does not specify a value, the "
            + "`esql.query.settings.approximation` cluster setting supplies it. If that cluster setting is not "
            + "configured either, query approximation is off. Enabling it cluster-wide requires an Enterprise "
            + "license; without one the cluster default does not apply and queries run exactly."
    )
    @MapParam(
        name = "approximation",
        params = {
            @MapParam.MapParamEntry(
                name = "rows",
                type = { "integer" },
                description = "Number of sampled rows used for approximating the query. "
                    + "Must be at least 10,000. Null uses the system default."
            ),
            @MapParam.MapParamEntry(
                name = "confidence_level",
                type = { "double" },
                description = "Confidence level of the computed confidence intervals. "
                    + "Default is 0.90. Null disables computing confidence intervals."
            ) }
    )
    @Example(file = "approximation", tag = "approximationBooleanForDocs", description = "Approximate the sum using default settings.")
    @Example(file = "approximation", tag = "approximationMapForDocs", description = "Approximate the median based on 10,000 rows.")
    public static final QuerySettingDef<ApproximationSettings> APPROXIMATION = QuerySettingDef.object(
        "approximation",
        ApproximationSettings::fromXContent,
        ApproximationSettings::parse
    )
        .withRequestBody()
        .withAliasAtRoot()
        .withReconciler((previous, current) -> new ApproximationSettings.Builder(false).merge(previous).merge(current).build())
        .withClusterDefault("false")
        .withTelemetryLabels(List.of("false", "true", "map"), value -> {
            if (ApproximationSettings.isOn(value) == false) {
                return "false";
            }
            return ApproximationSettings.DEFAULT.equals(value) ? "true" : "map";
        })
        .streamFormat((out, value) -> value.writeTo(out), ApproximationSettings::new)
        .build();

    @Param(
        name = "time_series_reduce_per_index",
        type = { "boolean" },
        description = "When enabled, eligible time-series aggregates are reduced separately in each index before results are combined. "
            + "This uses less memory and can improve query performance, but results may be approximate for time buckets that overlap index "
            + "rollover boundaries. This setting applies only to aggregations without a window. Defaults to `false`."
    )
    public static final QuerySettingDef<Boolean> TIME_SERIES_REDUCE_PER_INDEX = QuerySettingDef.bool("time_series_reduce_per_index")
        .withTelemetryLabels(List.of("false", "true"), value -> Boolean.toString(Boolean.TRUE.equals(value)))
        .build();

    @Param(
        name = "doc_partitioning_for_wide_rows",
        type = { "boolean" },
        since = "9.7+",
        description = "When enabled, a scan with a costly filter (a terms filter, a wildcard or a range) that reads wide rows, many "
            + "fields per matching document, is split into finer slices that run on more cores. This can speed up queries whose "
            + "matches sit in a few segments, but it uses several times more CPU and can be slower when the matches already spread "
            + "over many segments. Defaults to `false`."
    )
    public static final QuerySettingDef<Boolean> DOC_PARTITIONING_FOR_WIDE_ROWS = QuerySettingDef.bool("doc_partitioning_for_wide_rows")
        .withPreview()
        .withTelemetryLabels(List.of("false", "true"), value -> Boolean.toString(Boolean.TRUE.equals(value)))
        .build();

    @Param(
        name = "exemplars",
        type = { "boolean", "map_param" },
        since = "9.7+",
        description = "When enabled, the provided `TS ... | STATS` or `PROMQL` query is not executed. Instead, exemplars considered"
            + " relevant to the query are returned based on heuristics that take the selected metrics and series into account."
            + " For details, refer to [Query exemplars](/reference/query-languages/esql/commands/ts.md#esql-ts-exemplars)."
    )
    @MapParam(
        name = "exemplars",
        params = {
            @MapParam.MapParamEntry(
                name = "limit",
                type = { "integer" },
                description = "Maximum number of exemplars to return. Without it the default limit of a regular query applies."
            ),
            @MapParam.MapParamEntry(
                name = "include_timeseries",
                type = { "boolean" },
                description = "When enabled, a `_timeseries` column is returned, holding the dimensions that identify the series each"
                    + " exemplar belongs to. Defaults to `false`."
            ) }
    )
    public static final QuerySettingDef<ExemplarsSettings> EXEMPLARS = QuerySettingDef.object(
        "exemplars",
        ExemplarsSettings::fromXContent,
        ExemplarsSettings::parse
    )
        .withRequestBody()
        .withDefault(ExemplarsSettings.DISABLED)
        .withPreview()
        .streamFormat((out, value) -> value.writeTo(out), ExemplarsSettings::new)
        .build();

    /** The value of {@link #PARAM_ANY_VALUE} when no request or {@code SET} supplies one. */
    public static final String PARAM_ANY_VALUE_DEFAULT = "__ANY__";

    /**
     * The reserved parameter value that stands for "Any": a parameter holding exactly this string, or a one-element list
     * holding it, is not a value to compare with but a request to match everything. Snapshot-only for now: the default
     * resolves on every build, so the parser decides whether to use it, see {@code EsqlParser}.
     */
    @Param(
        name = "param_any_value",
        type = { "keyword" },
        description = "The value of a query parameter that stands for \"Any\", meaning that the parameter matches everything. "
            + "Defaults to `__ANY__`."
    )
    public static final QuerySettingDef<String> PARAM_ANY_VALUE = QuerySettingDef.string("param_any_value")
        .withDefault(PARAM_ANY_VALUE_DEFAULT)
        .withValidator((value, ctx) -> value.isEmpty() ? "must not be empty" : null)
        .withRequestBody()
        .withSnapshotOnly()
        .build();

    /**
     * The canonical, explicitly-enumerated set of all query settings. This is the single source of truth — the
     * request parser, the resolver, and telemetry all iterate this list. Add a new setting's constant here when
     * you declare it. Referencing this field initializes the class, so there is no load-order hazard.
     */
    public static final List<QuerySettingDef<?>> ALL = List.of(
        APPROXIMATION,
        COLUMN_METADATA,
        DOC_PARTITIONING_FOR_WIDE_ROWS,
        EXEMPLARS,
        WILDCARDS_MATCH_DATASETS,
        WILDCARDS_MATCH_VIEWS,
        PARAM_ANY_VALUE,
        PROJECT_ROUTING,
        TIME_ZONE,
        TIME_SERIES_REDUCE_PER_INDEX,
        UNMAPPED_FIELDS
    );

    private static final Map<String, QuerySettingDef<?>> BY_NAME = byName(ALL);

    // Package-private + parameterized so the duplicate-name guard is unit-testable without a JVM-global registry.
    static Map<String, QuerySettingDef<?>> byName(List<QuerySettingDef<?>> all) {
        Map<String, QuerySettingDef<?>> map = new HashMap<>();
        for (QuerySettingDef<?> def : all) {
            if (map.putIfAbsent(def.name(), def) != null) {
                throw new IllegalStateException("Duplicate query setting [" + def.name() + "]");
            }
        }
        return Map.copyOf(map);
    }

    /** All declared settings. */
    public static List<QuerySettingDef<?>> all() {
        return ALL;
    }

    /**
     * The cluster settings derived from the registry — what {@code EsqlPlugin.getSettings()} registers, and what
     * {@link #watchClusterDefaults} watches. A setting without an operator default contributes nothing, so its key
     * stays unknown and a typo is rejected. Public only because the plugin is in another package.
     */
    public static List<Setting<?>> clusterSettings() {
        List<Setting<?>> out = new ArrayList<>();
        for (QuerySettingDef<?> def : all()) {
            Setting<?> clusterSetting = def.clusterSetting();
            if (clusterSetting != null) {
                out.add(clusterSetting);
            }
        }
        return out;
    }

    /** The setting with this name, or {@code null} if no such setting is declared. */
    @Nullable
    public static QuerySettingDef<?> lookup(String name) {
        return BY_NAME.get(name);
    }

    private QuerySettings() {}

    private static ZoneId parseZoneId(String tz) {
        try {
            // Normalize so a fixed-offset zone (e.g. "UTC", "+00:00", "Z") collapses to its ZoneOffset. TIME_ZONE's
            // canonicalizer normalizes again on every write into a resolved view; this call normalizes the value at
            // the request level, before resolution, so the top-level-vs-settings{} duplicate check compares canonical
            // forms ("UTC" and "Z" are the same zone). Non-fixed zones (e.g. "Europe/Madrid") are returned unchanged.
            return ZoneId.of(tz).normalized();
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid time zone [" + tz + "]");
        }
    }

    private static UnmappedResolution parseUnmappedResolution(String value) {
        try {
            return UnmappedResolution.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (Exception e) {
            throw new IllegalArgumentException(
                "Invalid unmapped_fields resolution [" + value + "], must be one of " + Arrays.toString(UnmappedResolution.values())
            );
        }
    }

    /**
     * Validates the in-query SETs. An unknown key is a typo the user can act on, so it fails loudly with a
     * {@link ParsingException} — same as the request-body surface. A known-but-deprecated key is accepted with
     * a deprecation warning (see {@link #warnIfDeprecated}). Type and availability failures also throw early.
     */
    public static void validate(EsqlStatement statement, SettingsValidationContext ctx) {
        if (statement.settings() == null) {
            return;
        }
        for (QuerySetting setting : statement.settings()) {
            QuerySettingDef<?> def = lookup(setting.name());
            if (def == null) {
                throw new ParsingException(setting.source(), "Unknown setting [" + setting.name() + "]");
            }
            warnIfDeprecated(def);
            if (def.snapshotOnly() && ctx.isSnapshot() == false) {
                throw new ParsingException(setting.source(), "Setting [" + setting.name() + "] is only available in snapshot builds");
            }
            if (def.type() != null && setting.value().dataType() != def.type()) {
                throw new ParsingException(setting.source(), "Setting [" + setting.name() + "] must be of type " + def.type());
            }
            if (def.type() != null && setting.value().foldable() == false) {
                throw new ParsingException(setting.source(), "Setting [" + setting.name() + "] must be a constant");
            }
            runTypedValidator(def, setting, ctx);
        }
    }

    /**
     * Emits a deprecation warning if {@code def} is deprecated. Called from every settings surface (in-query
     * {@code SET}, the request body, and the legacy root aliases) so a deprecated setting warns wherever it is
     * supplied, while still being resolved and applied. Routed through {@link DeprecationLogger} (not a bare
     * response header) so it also lands in the throttled operator-facing deprecation trail, matching how the rest
     * of the module deprecates user-supplied knobs (e.g. the datasource {@code auth} aliases).
     */
    public static void warnIfDeprecated(QuerySettingDef<?> def) {
        if (def.deprecationMessage() != null) {
            deprecationLogger.warn(
                DeprecationCategory.API,
                "esql_setting_" + def.name(),
                "Setting [{}] is deprecated: {}",
                def.name(),
                def.deprecationMessage()
            );
        }
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static void runTypedValidator(QuerySettingDef def, QuerySetting setting, SettingsValidationContext ctx) {
        Object parsed;
        try {
            parsed = def.readFromExpression(setting.value());
        } catch (Exception e) {
            throw new ParsingException(setting.source(), "Error validating setting [" + setting.name() + "]: " + e.getMessage());
        }
        String error;
        try {
            error = def.runValidator(parsed, ctx);
        } catch (Exception e) {
            throw new ParsingException(setting.source(), "Error validating setting [" + setting.name() + "]: " + e.getMessage());
        }
        if (error != null) {
            throw new ParsingException(setting.source(), "Error validating setting [" + setting.name() + "]: " + error);
        }
    }

    /**
     * Folds {@code registry default < cluster < request body < in-query SET} into a single {@link ResolvedSettings},
     * applying each setting's {@link QuerySettingDef#reconciler()} at every step. The chain is ordered by whose
     * decision a value is: the product's, the operator's, the calling application's, the query author's.
     *
     * @param clusterState the cluster-state settings, {@link Settings#EMPTY} for a caller with no cluster context
     * @param nodeSettings this node's settings, which carry any {@code elasticsearch.yml} value
     */
    public static ResolvedSettings resolve(
        Settings clusterState,
        Settings nodeSettings,
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        SettingsValidationContext ctx
    ) {
        return resolve(all(), clusterState, nodeSettings, requestParams, statement, ctx);
    }

    /**
     * {@link #resolve(Settings, Settings, Map, EsqlStatement, SettingsValidationContext)}, then the overrides that the state of
     * the node resolving the settings forces on its result. This is what a query resolves its settings with; the overload
     * above is only the fold, without those overrides.
     *
     * @param licenseState the license of the cluster, which decides what an operator's default for approximation means
     */
    public static ResolvedSettings resolve(
        Settings clusterState,
        Settings nodeSettings,
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        SettingsValidationContext ctx,
        @Nullable XPackLicenseState licenseState
    ) {
        ResolvedSettings resolved = resolve(clusterState, nodeSettings, requestParams, statement, ctx);
        return applyApproximationLicense(resolved, requestParams, statement, licenseState);
    }

    /**
     * Decide what an unlicensed cluster does about approximation, which depends on who asked for it.
     * <p>
     * A user who asked - in the request body or with {@code SET} - gets today's licensing error, unchanged: they
     * requested a paid feature this cluster does not have. An operator's cluster-wide default is different. The
     * operator is not in the request path, so failing would break every query on the cluster for people who never
     * asked and cannot turn it off. Instead the default simply does not apply and the query runs exactly.
     * <p>
     * The operator learns of it from {@link #watchApproximationLicense}, which logs once when the license transitions.
     * It cannot be logged here: this runs on every query.
     * <p>
     * Licenses change under a running cluster, so this cannot be settled when the setting is written: the value is
     * valid, and it is the entitlement that comes and goes.
     */
    private static ResolvedSettings applyApproximationLicense(
        ResolvedSettings resolved,
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        @Nullable XPackLicenseState licenseState
    ) {
        if (ApproximationSettings.isOn(APPROXIMATION.get(resolved)) == false) {
            return resolved;
        }
        boolean userSupplied = requestParams.containsKey(APPROXIMATION)
            || (statement != null && statement.setting(APPROXIMATION.name()) != null);
        if (userSupplied) {
            EsqlLicenseChecker.checkQueryApproximation(licenseState);
            return resolved;
        }
        if (EsqlLicenseChecker.isQueryApproximationAllowed(licenseState)) {
            return resolved;
        }
        return resolved.withOverride(APPROXIMATION, null);
    }

    /**
     * Log any operator default this node cannot use. Resolution falls back to the built-in default for such a value
     * rather than failing queries, so without this the operator would have no signal at all.
     *
     * @param effectiveSettings the settings to read operator values from — node and cluster-state already merged and
     *     filtered to these keys on the settings-update path, or cluster-state alone on the license-listener path
     * @param nodeSettings the {@code elasticsearch.yml} layer, or {@link Settings#EMPTY} when {@code effectiveSettings}
     *     already contains it. Both arms read the same view, so they cannot report different sets.
     * @param approximationLicensed whether approximation is licensed; supplied as a predicate rather than by importing
     *     the license checker, so this package keeps knowing only about settings. Must not record feature usage.
     */
    public static void warnUnusableClusterDefaults(
        Settings effectiveSettings,
        Settings nodeSettings,
        BooleanSupplier approximationLicensed
    ) {
        for (QuerySettingDef<?> def : all()) {
            String error = def.clusterValueError(effectiveSettings, nodeSettings);
            if (error != null) {
                logger.warn(
                    "Cluster setting [{}{}] is configured but not usable on this cluster and is being ignored; "
                        + "queries fall back to the built-in default. Reason: {}",
                    QuerySettingDef.CLUSTER_SETTING_PREFIX,
                    def.name(),
                    error
                );
            }
        }
        // The license is a second way an operator default becomes unusable, and it is invisible to clusterValueError:
        // the value is valid, it is the entitlement that comes and goes. Checked here so both the settings-update path
        // and the license-transition path report the same set of unusable defaults through one implementation.
        if (approximationLicensed.getAsBoolean() == false
            && ApproximationSettings.isOn(APPROXIMATION.effectiveDefault(effectiveSettings, nodeSettings))) {
            logger.warn(
                "Cluster setting [{}{}] is configured but this cluster's license does not permit approximation; "
                    + "queries that did not ask for it run exactly. A query that asks for it explicitly still fails.",
                QuerySettingDef.CLUSTER_SETTING_PREFIX,
                APPROXIMATION.name()
            );
        }
    }

    /**
     * {@link #resolve(Settings, Settings, Map, EsqlStatement, SettingsValidationContext)} over {@code defs} only; every other
     * setting reads as its registry default. A view definition resolves the settings it may {@code SET} with this, so that
     * its body sees them folded exactly as a query would. Parameterized over the registry also so the fold is testable
     * against a purpose-built setting, as byName(List) is.
     */
    public static ResolvedSettings resolve(
        List<QuerySettingDef<?>> defs,
        Settings clusterState,
        Settings nodeSettings,
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        SettingsValidationContext ctx
    ) {
        Map<QuerySettingDef<?>, Object> resolved = new HashMap<>();
        for (QuerySettingDef<?> def : defs) {
            resolveSingle(def, clusterState, nodeSettings, requestParams, statement, ctx, resolved);
        }
        return new ResolvedSettings(resolved);
    }

    /**
     * Register {@link #warnUnusableClusterDefaults} on the settings-update path. A value {@code elasticsearch.yml}
     * cannot parse or that fails its validator already stops the node starting, and cluster state does not exist yet
     * when components are constructed, so this covers the updates that happen afterwards.
     * <p>
     * Pair it with {@link #watchApproximationLicense}: between them the two registrations cover both ways an operator
     * default becomes unusable — the value changing, and the entitlement changing underneath it.
     */
    public static void watchClusterDefaults(ClusterSettings clusterSettings, BooleanSupplier approximationLicensed) {
        clusterSettings.addSettingsUpdateConsumer(
            updated -> warnUnusableClusterDefaults(updated, Settings.EMPTY, approximationLicensed),
            QuerySettings.clusterSettings()
        );
    }

    /**
     * Warn the operator when a cluster-wide {@code approximation} default stops applying because the license no
     * longer permits it.
     * <p>
     * The settings-update registration cannot cover this on its own: it runs only when a setting is updated, and a
     * license expiring updates no setting. Both paths call {@link #warnUnusableClusterDefaults}, so they report the
     * same set of unusable defaults rather than two drifting subsets. The per-query drop site cannot log it either:
     * it runs on every query, and a misconfigured cluster would flood the log. A license listener fires once per
     * transition, which is the granularity the operator needs, and costs the query path nothing.
     * <p>
     * The license is supplied as a predicate rather than by importing the checker, so this package keeps knowing
     * only about settings.
     */
    public static void watchApproximationLicense(
        @Nullable XPackLicenseState licenseState,
        BooleanSupplier approximationLicensed,
        Supplier<Settings> clusterStateSettings,
        Settings nodeSettings
    ) {
        if (licenseState == null) {
            // XPackPlugin publishes the shared license state through a SetOnce, so a harness that builds this plugin
            // without XPackPlugin sees null. That is test-only: PlanExecutor captures the same state eagerly for its
            // query-time license checks, so a null in a real node would fail every query long before this mattered.
            // No license state means no license transitions, so there is nothing to report.
            return;
        }
        licenseState.addListener(() -> { warnUnusableClusterDefaults(clusterStateSettings.get(), nodeSettings, approximationLicensed); });
    }

    /** Resolve with no operator defaults in play. */
    public static ResolvedSettings resolve(
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        SettingsValidationContext ctx
    ) {
        return resolve(Settings.EMPTY, Settings.EMPTY, requestParams, statement, ctx);
    }

    @SuppressWarnings("unchecked")
    private static <T> void resolveSingle(
        QuerySettingDef<T> def,
        Settings clusterState,
        Settings nodeSettings,
        Map<QuerySettingDef<?>, Object> requestParams,
        @Nullable EsqlStatement statement,
        SettingsValidationContext ctx,
        Map<QuerySettingDef<?>, Object> resolved
    ) {
        // Never userSupplied: an operator's value was checked where the operator could see the failure, and must
        // not be revalidated under the query-time context.
        T value = def.effectiveDefault(clusterState, nodeSettings);
        boolean userSupplied = false;

        if (requestParams.containsKey(def)) {
            T requestValue = (T) requestParams.get(def);
            if (requestValue != null) {
                value = def.reconciler().reconcile(value, requestValue);
                userSupplied = true;
            }
        }

        if (statement != null) {
            Expression querySetExpression = statement.setting(def.name());
            if (querySetExpression != null) {
                T querySetValue = def.readFromExpression(querySetExpression);
                value = def.reconciler().reconcile(value, querySetValue);
                userSupplied = true;
            }
        }

        // Body-supplied snapshot-only settings bypass the parse-time gate in validate() (which only sees SET).
        // SET-supplied ones can't reach here in non-snapshot — validate() rejected them with a ParsingException.
        if (def.snapshotOnly() && ctx.isSnapshot() == false && userSupplied) {
            throw new VerificationException("Setting [" + def.name() + "] is only available in snapshot builds");
        }

        // A snapshot-only setting doesn't exist on a release build, and nobody supplied it here: its default is not resolved either,
        // so it doesn't show up in the query log or in the settings sent to other nodes.
        if (def.snapshotOnly() && ctx.isSnapshot() == false) {
            return;
        }

        if (value != null) {
            // Validate only a value the user actually supplied — a registry default must never fail a query, and an
            // environment-gated validator (e.g. project_routing's cross-project check) would otherwise reject every
            // query in the wrong environment. Wrap a throwing validator as a 400, matching the SET path (runTypedValidator).
            if (userSupplied) {
                String error;
                try {
                    error = def.runValidator(value, ctx);
                } catch (Exception e) {
                    throw new VerificationException("Error validating setting [" + def.name() + "]: " + e.getMessage());
                }
                if (error != null) {
                    throw new VerificationException("Error validating setting [" + def.name() + "]: " + error);
                }
            }
            resolved.put(def, def.canonicalize(value));
        }
    }

    /**
     * The registered settings whose availability matches the supplied snapshot/serverless environment.
     */
    public static List<QuerySettingDef<?>> applicableIn(boolean isSnapshot, boolean isServerless) {
        List<QuerySettingDef<?>> out = new ArrayList<>();
        for (QuerySettingDef<?> def : all()) {
            if (def.snapshotOnly() && isSnapshot == false) {
                continue;
            }
            if (def.serverlessOnly() && isServerless == false) {
                continue;
            }
            out.add(def);
        }
        return out;
    }
}
